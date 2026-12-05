"""Replay market_features_1m through the mover engine. Dry-run unless --apply.

Operational replay, not a schema backfill. The migration round trip must not
execute this script. It refuses 13:30–21:00 UTC unless --allow-us-hours is set.
--end defaults to the latest settled minute + 1 and cannot pass it. Apply
holds the movers session lock across the replay and the write. It sets the
watermark when that value is empty or older, and refuses a re-run that
would move it backward.
"""

import argparse
import asyncio
import os
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone

import asyncpg

from backend.features.rolling import MINUTE, minute_time
from backend.movers.engine import LOOKBACK, Bar, State, fold
from backend.movers.live import (
    OPEN_SQL,
    STATE_SQL,
    _event,
    _write,
    latest_settled_end,
)
from backend.storage.collection_modes import QUERY as MODES_QUERY

US_START = 13 * 60 + 30
US_END = 21 * 60
READ_SQL = (
    "SELECT time, symbol, price_high, price_low, price_close, is_final "
    "FROM market_features_1m WHERE time >= $1 AND time < $2"
)
EXISTING_SQL = "SELECT symbol, opened_at, case_id FROM mover_events"
DELETE_SQL = (
    "DELETE FROM mover_events WHERE case_id IS NULL "
    "AND opened_at >= $3 AND opened_at < $4 "
    "AND (symbol, opened_at) IN ("
    "SELECT * FROM unnest($1::text[], $2::timestamptz[]))"
)
SEED_SQL = OPEN_SQL + " AND opened_at < $1"
# Same key as the live movers job. The session lock is held from before
# the seed read until the write commits, so pg_try_advisory_xact_lock in
# the live job skips ticks and catches up after unlock.
LOCK_SQL = "SELECT pg_advisory_lock(420214)"
UNLOCK_SQL = "SELECT pg_advisory_unlock(420214)"
LOCK_TIMEOUT_SQL = "SET lock_timeout = '30s'"
RESET_LOCK_TIMEOUT_SQL = "SET lock_timeout = DEFAULT"
# SET, not advance-only, so the first apply can fill a NULL watermark.
# A stored watermark ahead of this run is refused before the write.
SET_WATERMARK_SQL = "UPDATE mover_engine_state SET processed_through=$1 WHERE id"


def in_us_hours(now):
    now = now.astimezone(timezone.utc)
    minute = now.hour * 60 + now.minute
    return US_START <= minute < US_END


def validate(
    start,
    end,
    *,
    allow_us_hours=False,
    now=None,
    chunk_hours=6,
    timeout_seconds=120,
):
    start = minute_time(start)
    if end is not None:
        end = minute_time(end)
        if start >= end:
            raise ValueError("start must precede end")
    if chunk_hours <= 0 or timeout_seconds < 1:
        raise ValueError("chunk hours and statement timeout must be positive")
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    if not allow_us_hours and in_us_hours(now):
        raise ValueError(
            "refusing to run during 13:30–21:00 UTC; pass --allow-us-hours"
        )
    return start, end


def _bars(rows):
    return [
        Bar(
            row["time"],
            row["symbol"],
            row["price_high"],
            row["price_low"],
            row["price_close"],
            row["is_final"] is True,
        )
        for row in rows
    ]


def _day_counts(events, start, end):
    counts = Counter(
        event.opened_at.astimezone(timezone.utc).date().isoformat()
        for event in events
        if start <= event.opened_at < end
    )
    day = start.astimezone(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    rows = []
    while day < end:
        key = day.date().isoformat()
        rows.append((key, counts.get(key, 0)))
        day += timedelta(days=1)
    return rows


async def replay(db, start, end, *, chunk, timeout_seconds):
    """6h chunks. The first read includes the lookback; later reads do not.

    The trailing 36h of bars stays in memory. fold() then sees the same
    window a fresh read of [cursor - LOOKBACK, stop) would have returned.
    The lower bound is inclusive, matching READ_SQL.
    """
    modes = await db.fetch(MODES_QUERY)
    seed = await db.fetch(SEED_SQL, start)
    state = State([_event(row) for row in seed])
    timeout = f"SET LOCAL statement_timeout = '{int(timeout_seconds)}s'"
    cursor = start
    carried = []
    first = True
    while cursor < end:
        stop = min(end, cursor + chunk)
        read_from = cursor - LOOKBACK if first else cursor
        async with db.transaction(readonly=True):
            await db.execute(timeout)
            rows = await db.fetch(READ_SQL, read_from, stop)
        first = False
        window = carried + _bars(rows)
        state = fold(
            window,
            modes,
            state=state,
            process_from=cursor,
            process_until=stop,
        )
        cursor = stop
        carried = [bar for bar in window if bar.time >= cursor - LOOKBACK]
    return state


def _dropped(existing, produced, start, end):
    return [
        row
        for row in existing
        if row["case_id"] is None
        and start <= row["opened_at"] < end
        and (row["symbol"], row["opened_at"]) not in produced
    ]


async def _refuse_rewind(db, end):
    """A stored watermark may move forward, never backward."""
    row = await db.fetchrow(STATE_SQL)
    if row is None:
        raise RuntimeError("mover_engine_state has no row")
    stored = row["processed_through"]
    through = end - MINUTE
    if stored is not None and through < stored:
        raise ValueError(
            "re-run must end at the latest settled minute "
            f"({through.isoformat()} is before {stored.isoformat()})"
        )


async def _bounded_end(db, end, now):
    cap = await latest_settled_end(db, now)
    if end is None:
        return cap
    end = minute_time(end)
    if end > cap:
        raise ValueError(
            f"end {end.isoformat()} is after the latest settled minute + 1 "
            f"({cap.isoformat()})"
        )
    return end


async def backfill(
    db,
    start,
    end,
    *,
    apply=False,
    allow_us_hours=False,
    now=None,
    chunk_hours=6,
    timeout_seconds=120,
    emit=print,
):
    now = now or datetime.now(timezone.utc)
    start, end = validate(
        start,
        end,
        allow_us_hours=allow_us_hours,
        now=now,
        chunk_hours=chunk_hours,
        timeout_seconds=timeout_seconds,
    )
    end = await _bounded_end(db, end, now)
    if start >= end:
        raise ValueError("start must precede end")
    held = False
    try:
        if apply:
            await db.execute(LOCK_TIMEOUT_SQL)
            try:
                await db.execute(LOCK_SQL)
                held = True
            except Exception as error:
                raise RuntimeError(
                    "could not take the movers advisory lock within 30s"
                ) from error
            finally:
                await db.execute(RESET_LOCK_TIMEOUT_SQL)
            await _refuse_rewind(db, end)
        state = await replay(
            db,
            start,
            end,
            chunk=timedelta(hours=chunk_hours),
            timeout_seconds=timeout_seconds,
        )
        existing = await db.fetch(EXISTING_SQL)
        produced = {(event.symbol, event.opened_at) for event in state.events}
        dropped = _dropped(existing, produced, start, end)
        known = {(row["symbol"], row["opened_at"]) for row in existing}
        days = _day_counts(state.events, start, end)
        for day, count in days:
            emit(f"{day} {count}")
        emit(
            f"events={sum(count for _, count in days)} deleted={len(dropped)} "
            f"apply={str(apply).lower()} "
            f"through={state.processed_through.isoformat()}"
        )
        if apply:
            timeout = f"SET LOCAL statement_timeout = '{int(timeout_seconds)}s'"
            async with db.transaction():
                await db.execute(timeout)
                await db.execute("SET LOCAL lock_timeout = '5s'")
                if dropped:
                    await db.execute(
                        DELETE_SQL,
                        [row["symbol"] for row in dropped],
                        [row["opened_at"] for row in dropped],
                        start,
                        end,
                    )
                for event in state.events:
                    event.persisted = (event.symbol, event.opened_at) in known
                await _write(db, state)
                await db.execute(SET_WATERMARK_SQL, state.processed_through)
        return {
            "days": dict(days),
            "events": sum(count for _, count in days),
            "deleted": len(dropped),
            "apply": apply,
            "through": state.processed_through,
            "opened": [
                (event.symbol, event.opened_at, event.status, event.low_price)
                for event in state.events
                if start <= event.opened_at < end
            ],
        }
    finally:
        if held:
            await db.execute(UNLOCK_SQL)


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=datetime.fromisoformat, required=True)
    parser.add_argument(
        "--end",
        type=datetime.fromisoformat,
        help="Exclusive end. Defaults to the latest settled minute + 1, "
        "and cannot pass it.",
    )
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--allow-us-hours", action="store_true")
    parser.add_argument("--chunk-hours", type=float, default=6)
    parser.add_argument("--statement-timeout-seconds", type=int, default=120)
    args = parser.parse_args(argv)
    try:
        validate(
            args.start,
            args.end,
            allow_us_hours=args.allow_us_hours,
            chunk_hours=args.chunk_hours,
            timeout_seconds=args.statement_timeout_seconds,
        )
    except (ValueError, TypeError) as error:
        parser.error(str(error))
    return args


async def main(args):
    # Yield to the live feature writer. Callers can still pass --allow-us-hours.
    os.nice(10)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "backfill_mover_events"},
    )
    try:
        await backfill(
            db,
            args.start,
            args.end,
            apply=args.apply,
            allow_us_hours=args.allow_us_hours,
            chunk_hours=args.chunk_hours,
            timeout_seconds=args.statement_timeout_seconds,
        )
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        # These messages are ours. Driver exceptions can contain DSNs.
        print(f"Backfill stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Backfill stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None

"""Resumable online backfill. All collectors must maintain the rollup first."""

import argparse
import asyncio
import json
import math
import os
from datetime import datetime, timedelta, timezone
from time import monotonic

import asyncpg

REBUILD = """
WITH deleted AS (
 DELETE FROM trade_notional_1m WHERE symbol=$1 AND time >= $2 AND time < $3
 RETURNING 1
), minutes AS (
 SELECT time_bucket('1 minute',time) AS time,symbol,
 sum(CASE WHEN side='buy' THEN price*quantity ELSE -price*quantity END) AS notional,
 sum(trade_count) AS n FROM trades
 CROSS JOIN (SELECT count(*) FROM deleted) barrier
 WHERE symbol=$1 AND time >= $2 AND time < $3 GROUP BY 1,2
)
INSERT INTO trade_notional_1m SELECT * FROM minutes m
WHERE NOT EXISTS (SELECT 1 FROM collection_modes cm WHERE cm.symbol=m.symbol
    AND cm.valid_from<=m.time AND (cm.valid_to IS NULL OR m.time<cm.valid_to))
"""


async def rebuild_slice(conn, symbol, start, end, *, day=None):
    """READ COMMITTED after acquiring the same lock as writer/repair."""
    async with conn.transaction():
        await conn.execute("SET LOCAL lock_timeout='2s'")
        await conn.execute("SET LOCAL statement_timeout='5s'")
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", symbol)
        locked = monotonic()
        await conn.execute(REBUILD, symbol, start, end)
        if day is not None:
            await conn.execute(
                "UPDATE cvd_backfill_progress SET next_time=greatest(next_time,$3) "
                "WHERE day=$1 AND symbol=$2",
                day,
                symbol,
                end,
            )
    return monotonic() - locked


async def slice_minute(conn, symbol, minute):
    """Convenience for targeted reconciliation/tests."""
    return await rebuild_slice(conn, symbol, minute, minute + timedelta(minutes=1))


async def backfill_day(conn, day, *, minutes=2, duty_cycle=0.5):
    """Enumerate once, checkpoint each slice atomically, publish whole days only."""
    began = monotonic()
    span_minutes = min(
        1440, max(1, math.ceil((datetime.now(timezone.utc) - day).total_seconds() / 60))
    )
    async with conn.transaction():
        # Serialize job creation/publication only, never acquire a symbol lock here.
        await conn.execute("SELECT pg_advisory_xact_lock(420213)")
        job = await conn.fetchrow("SELECT * FROM cvd_backfill_days WHERE day=$1", day)
        if job is None:
            await conn.execute("INSERT INTO cvd_backfill_days(day) VALUES($1)", day)
            await conn.execute(
                "INSERT INTO cvd_backfill_progress(day,symbol,next_time,slice_minutes) "
                "SELECT $1,symbol,$1,greatest($3,least(60,"
                "(2500*$4::bigint/greatest(n,1))::int)) FROM ("
                "SELECT symbol,count(*) n FROM trades "
                "WHERE time >= $1 AND time < $2 GROUP BY symbol "
                "UNION ALL SELECT symbol,0 FROM trade_notional_1m "
                "WHERE time >= $1 AND time < $2 AND NOT EXISTS ("
                "SELECT 1 FROM trades t WHERE t.symbol=trade_notional_1m.symbol "
                "AND t.time >= $1 AND t.time < $2) GROUP BY symbol) symbols",
                day,
                day + timedelta(days=1),
                minutes,
                span_minutes,
            )
        elif job["completed"]:
            return dict(day=day.isoformat(), resumed_complete=True)
    stop = day + timedelta(days=1)
    rows = await conn.fetch(
        "SELECT symbol,next_time,slice_minutes FROM cvd_backfill_progress "
        "WHERE day=$1 AND next_time < $2 ORDER BY symbol",
        day,
        stop,
    )
    slices, worst, active = 0, 0.0, 0.0
    enumeration_seconds = monotonic() - began
    for row in rows:
        cursor = row["next_time"]
        while cursor < stop:
            end = min(stop, cursor + timedelta(minutes=row["slice_minutes"]))
            held = await rebuild_slice(conn, row["symbol"], cursor, end, day=day)
            slices += 1
            active += held
            worst = max(worst, held)
            cursor = end
            # Pace to measured DB work, rather than multiplying a fixed sleep by
            # hundreds of thousands of empty symbol-minutes.
            await asyncio.sleep(held * (1 / duty_cycle - 1))
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(420213)")
        pending = await conn.fetchval(
            "SELECT count(*) FROM cvd_backfill_progress WHERE day=$1 AND next_time<$2",
            day,
            stop,
        )
        if pending:
            raise RuntimeError("Backfill still has unfinished slices")
        await conn.execute(
            "UPDATE cvd_backfill_days SET completed=true WHERE day=$1", day
        )
        # A historical day cannot bridge a gap. Today alone enables today onward;
        # yesterday later extends the contiguous ready suffix back by one day.
        await conn.execute(
            "WITH RECURSIVE suffix(day) AS ("
            "SELECT $1::timestamptz WHERE "
            "$1 >= date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' "
            "OR EXISTS (SELECT 1 FROM cvd_rollup_ready WHERE ready_from <= $2) "
            "UNION ALL SELECT d.day FROM cvd_backfill_days d JOIN suffix s "
            "ON d.day=s.day-interval '1 day' WHERE d.completed) "
            "INSERT INTO cvd_rollup_ready SELECT true,min(day) FROM suffix "
            "HAVING count(*)>0 ON CONFLICT(singleton) DO UPDATE SET "
            "ready_from=least(cvd_rollup_ready.ready_from,excluded.ready_from)",
            day,
            stop,
        )
    return dict(
        day=day.isoformat(),
        slices=slices,
        seconds=monotonic() - began,
        active_seconds=active,
        enumeration_seconds=enumeration_seconds,
        max_lock_ms=worst * 1000,
    )


async def run(args):
    conn = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        today = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        days = {
            "today": [today],
            "yesterday": [today - timedelta(days=1)],
            "both": [today, today - timedelta(days=1)],
        }[args.days]
        for day in days:
            print(
                json.dumps(
                    await backfill_day(
                        conn,
                        day,
                        minutes=args.slice_minutes,
                        duty_cycle=args.duty_cycle,
                    )
                ),
                flush=True,
            )
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--days", choices=["today", "yesterday", "both"], default="both"
    )
    parser.add_argument("--slice-minutes", type=int, default=2)
    parser.add_argument("--duty-cycle", type=float, default=0.5)
    args = parser.parse_args()
    if args.slice_minutes < 1 or not 0 < args.duty_cycle <= 1:
        parser.error("positive slice minutes and duty cycle in (0,1] required")
    asyncio.run(run(args))

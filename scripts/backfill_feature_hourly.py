"""Backfill feature_hourly from market_features_1m. Dry-run unless --apply.

Per UTC day, oldest first, from the earliest minute through the last
complete hour. --start and --end shrink that range. A second apply writes
nothing when the minute rows have not changed.

The api image does not include scripts/. Copy this file and run it with
the working directory and PYTHONPATH set to the app root:

    python /tmp/backfill_feature_hourly.py
    python /tmp/backfill_feature_hourly.py --apply
"""

import argparse
import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

import asyncpg

from backend.features.hourly import (
    HOURLY_LOCK,
    align_hour,
    floor_hour,
    plan_hours,
    upsert_hours,
)

PAUSE_SECONDS = 0.5
APPLY_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '30s'"
LOCK_SQL = "SELECT pg_advisory_xact_lock($1)"
EARLIEST_SQL = "SELECT min(time) FROM market_features_1m"


def emit_line(line):
    print(line, flush=True)


def day_chunks(start, end):
    """UTC midnight bounds, oldest first. The last chunk stops at ``end``."""
    cursor = start
    while cursor < end:
        midnight = datetime(cursor.year, cursor.month, cursor.day, tzinfo=timezone.utc)
        stop = min(end, midnight + timedelta(days=1))
        if stop <= cursor:
            raise RuntimeError("day chunk did not advance")
        yield cursor, stop
        cursor = stop


def resolve_window(earliest, now, start=None, end=None):
    """Complete hours from the first minute through the hour that contains now.

    ``start`` and ``end`` only shrink that range. The current hour is excluded.
    """
    if earliest is None:
        return None
    data_start = floor_hour(earliest)
    data_end = floor_hour(now)
    if data_start >= data_end:
        return None
    if start is not None:
        data_start = max(data_start, align_hour(start, "start"))
    if end is not None:
        data_end = min(data_end, align_hour(end, "end"))
    if data_start >= data_end:
        raise ValueError("start must precede end")
    return data_start, data_end


def _line(start, end, **counts):
    body = " ".join(f"{key}={value}" for key, value in counts.items())
    return f"{start.isoformat()} {end.isoformat()} {body}"


async def backfill(
    db,
    *,
    apply=False,
    start=None,
    end=None,
    now=None,
    pause=PAUSE_SECONDS,
    emit=emit_line,
):
    now = now or datetime.now(timezone.utc)
    window = resolve_window(await db.fetchval(EARLIEST_SQL), now, start, end)
    if window is None:
        emit("feature_hourly backfill: no complete hours")
        return []
    spans = list(day_chunks(*window))
    reports = []
    for index, (day_start, day_end) in enumerate(spans):
        if apply:
            async with db.transaction():
                await db.execute(APPLY_LOCK_TIMEOUT_SQL)
                await db.execute(LOCK_SQL, HOURLY_LOCK)
                stats = await upsert_hours(db, day_start, day_end)
            line = _line(
                day_start,
                day_end,
                rows=stats["rows"],
                rows_written=stats["rows_written"],
                rows_unchanged=stats["rows_unchanged"],
            )
        else:
            stats = await plan_hours(db, day_start, day_end)
            line = _line(
                day_start,
                day_end,
                rows=stats["rows"],
                would_write=stats["would_write"],
            )
        emit(line)
        reports.append({"start": day_start, "end": day_end, **stats})
        if pause and index + 1 < len(spans):
            await asyncio.sleep(pause)
    return reports


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--start", type=datetime.fromisoformat)
    parser.add_argument("--end", type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    try:
        if args.start is not None:
            align_hour(args.start, "start")
        if args.end is not None:
            align_hour(args.end, "end")
        if args.start is not None and args.end is not None and args.start >= args.end:
            raise ValueError("start must precede end")
    except (TypeError, ValueError) as error:
        parser.error(str(error))
    return args


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "backfill_feature_hourly"},
    )
    try:
        await backfill(db, apply=args.apply, start=args.start, end=args.end)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        print(f"Backfill stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Backfill stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None

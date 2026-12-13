"""Fill missing pre-collection hourly top-position ratios from public OKX."""

import argparse
import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import NamedTuple

import asyncpg
from aiohttp import ClientError, ClientSession, ClientTimeout

from backend.features.hourly import HOUR, TOP_POSITION_START, floor_hour
from backend.opportunities.top_warning import from_ms, positive
from backend.opportunities.top_warning_job import PublicOKX

log = logging.getLogger(__name__)
PATH = "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader"
MISSING_SQL = """
SELECT symbol, hour FROM feature_hourly
WHERE hour >= $1 AND hour < $2 AND top_position_ls_last IS NULL
ORDER BY symbol, hour
"""
UPDATE_SQL = """
UPDATE feature_hourly SET top_position_ls_last = $3
WHERE symbol = $1 AND hour = $2 AND top_position_ls_last IS NULL
"""


class SeedResult(NamedTuple):
    symbols_ok: int
    symbols_skipped: int
    rows_matched: int
    rows_written: int


async def snapshots(client, symbol, start, end):
    # The API labels the close snapshot with the opening hour T. The hourly
    # row uses that same key, representing the interval [T, T + 1 hour).
    cursor = int(end.timestamp() * 1000)
    while True:
        page = await client.get(
            PATH, instId=symbol, period="1H", end=str(cursor), limit="100"
        )
        if not page:
            return
        oldest = min(int(stamp) for stamp, _ in page)
        for raw_stamp, raw_value in page:
            stamp = from_ms(raw_stamp)
            if start <= stamp < end and stamp == floor_hour(stamp):
                yield stamp, positive(raw_value)
        if from_ms(oldest) <= start:
            return
        if oldest > cursor:
            raise ValueError("OKX hourly pagination did not advance")
        cursor = oldest - 1


async def seed(db, client, now, days, *, apply=False):
    end = min(floor_hour(now), floor_hour(TOP_POSITION_START))
    start = end - timedelta(days=days)
    missing = {}
    for row in await db.fetch(MISSING_SQL, start, end):
        missing.setdefault(row["symbol"], set()).add(row["hour"])
    ok = skipped = matched = written = 0
    for symbol, hours in missing.items():
        try:
            rows = [
                (symbol, hour, value)
                async for hour, value in snapshots(
                    client, symbol, min(hours), max(hours) + HOUR
                )
                if hour in hours
            ]
        except (
            ClientError,
            TimeoutError,
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
        ) as exc:
            log.warning("Skipping %s: %s: %s", symbol, type(exc).__name__, exc)
            skipped += 1
            continue
        ok += 1
        matched += len(rows)
        if apply:
            async with db.transaction():
                for row in rows:
                    written += (await db.execute(UPDATE_SQL, *row)) == "UPDATE 1"
    return SeedResult(ok, skipped, matched, written)


async def main(args):
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        async with ClientSession(timeout=ClientTimeout(total=20)) as session:
            result = await seed(
                db,
                PublicOKX(session, "https://www.okx.com"),
                datetime.now(timezone.utc),
                args.days,
                apply=args.apply,
            )
        print(
            f"symbols_ok={result.symbols_ok} symbols_skipped={result.symbols_skipped} "
            f"rows_matched={result.rows_matched} rows_written={result.rows_written} "
            f"dry_run={not args.apply}"
        )
    finally:
        await db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=12)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be positive")
    asyncio.run(main(args))

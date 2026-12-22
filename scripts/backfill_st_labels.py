"""Backfill hindsight rise_type / top_type / st_type_basis on completed library_cycles.

Dry-run unless --apply. Idempotent by default (skips rows that already have
st_type_basis; pass --recompute to recalculate all completed cycles).

The api image does not include scripts/. Copy this file and run it with
the working directory and PYTHONPATH set to the app root:

    python /tmp/backfill_st_labels.py
    python /tmp/backfill_st_labels.py --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections import Counter

import asyncpg

from backend.binance.features import is_pre_live_cycle
from backend.library.st_labels import (
    FORCE_CUSTOM_PLAN_SQL,
    HINDSIGHT_RISE_TYPES,
    HINDSIGHT_TOP_TYPES,
    ST_BASIS,
    ST_HOURLY_SQL,
    ST_TIMEOUT_SQL,
    UPDATE_ST_LABELS_IF_NULL_SQL,
    UPDATE_ST_LABELS_SQL,
    classify_st,
)
from backend.opportunities.cycle_watch import EXCLUDED_SYMBOLS

DEFAULT_BATCH_SIZE = 25
DEFAULT_SLEEP_SECONDS = 0.1

CANDIDATES_SQL = """
SELECT id, symbol, status, start_at, start_price, extreme_at, extreme_price,
       st_type_basis
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND symbol <> ALL($4::text[])
  AND id > $1
  AND ($2::boolean OR st_type_basis IS NULL)
ORDER BY id
LIMIT $3
"""


async def backfill_st_labels(
    db,
    *,
    apply: bool = False,
    recompute: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    venue: str = "okx",
) -> dict[str, object]:
    """Classify completed cycles in small batches with a pause between cycles."""
    if venue == "binance":
        schemas = list(await db.fetchval("SELECT current_schemas(false)"))
        if not schemas or schemas[0] != "bn":
            raise RuntimeError(
                f"Binance S/T backfill requires bn search_path, got {schemas}"
            )
    by_rise: Counter[str] = Counter()
    by_top: Counter[str] = Counter()
    by_basis: Counter[str] = Counter()
    scanned = 0
    classified = 0
    updated = 0
    skipped = 0
    skipped_pre_live = 0
    batches = 0
    last_id = 0
    excluded = list(EXCLUDED_SYMBOLS)

    while True:
        rows = await db.fetch(CANDIDATES_SQL, last_id, recompute, batch_size, excluded)
        if not rows:
            break
        batches += 1
        for row in rows:
            last_id = row["id"]
            scanned += 1
            start_at = row["start_at"]
            if is_pre_live_cycle(start_at, venue=venue):
                skipped += 1
                skipped_pre_live += 1
                continue
            extreme_at = row["extreme_at"]
            start_price = row["start_price"]
            extreme_price = row["extreme_price"]
            if (
                start_at is None
                or extreme_at is None
                or extreme_at < start_at
                or start_price is None
                or extreme_price is None
            ):
                skipped += 1
                continue

            async with db.transaction():
                await db.execute(ST_TIMEOUT_SQL)
                await db.execute(FORCE_CUSTOM_PLAN_SQL)
                bars = await db.fetch(
                    ST_HOURLY_SQL, row["symbol"], start_at, extreme_at
                )
                result = classify_st(
                    bars,
                    symbol=row["symbol"],
                    start_at=start_at,
                    start_price=start_price,
                    extreme_at=extreme_at,
                    extreme_price=extreme_price,
                )
                if result is None:
                    skipped += 1
                else:
                    classified += 1
                    by_basis[result.st_type_basis] += 1
                    if result.rise_type is not None:
                        by_rise[result.rise_type] += 1
                    if result.top_type is not None:
                        by_top[result.top_type] += 1
                    if apply:
                        sql = (
                            UPDATE_ST_LABELS_SQL
                            if recompute
                            else UPDATE_ST_LABELS_IF_NULL_SQL
                        )
                        status = await db.execute(
                            sql,
                            row["id"],
                            result.rise_type,
                            result.top_type,
                            result.st_type_basis,
                        )
                        if status == "UPDATE 1":
                            updated += 1

            if sleep_seconds > 0:
                await asyncio.sleep(sleep_seconds)

    return {
        "mode": "apply" if apply else "dry-run",
        "venue": venue,
        "recompute": recompute,
        "batches": batches,
        "scanned": scanned,
        "classified": classified,
        "updated": updated,
        "skipped": skipped,
        "skipped_pre_live": skipped_pre_live,
        "by_rise_type": {key: by_rise.get(key, 0) for key in HINDSIGHT_RISE_TYPES},
        "by_top_type": {key: by_top.get(key, 0) for key in HINDSIGHT_TOP_TYPES},
        "by_basis": {key: by_basis.get(key, 0) for key in ST_BASIS},
    }


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="Write updates.")
    parser.add_argument(
        "--venue",
        choices=("okx", "binance"),
        default="okx",
        help="Target venue schema (okx=public, binance=bn).",
    )
    parser.add_argument(
        "--recompute",
        action="store_true",
        help="Recompute cycles that already have st_type_basis.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Cycles per batch (default {DEFAULT_BATCH_SIZE}).",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Seconds to pause between cycles (default {DEFAULT_SLEEP_SECONDS}).",
    )
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")
    if args.sleep < 0:
        parser.error("--sleep must be >= 0")
    return args


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    server_settings = {"application_name": f"backfill_st_labels_{args.venue}"}
    if args.venue == "binance":
        server_settings["search_path"] = "bn,public"
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings=server_settings,
    )
    try:
        summary = await backfill_st_labels(
            db,
            apply=args.apply,
            recompute=args.recompute,
            batch_size=args.batch_size,
            sleep_seconds=args.sleep,
            venue=args.venue,
        )
        print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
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

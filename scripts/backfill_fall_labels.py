"""Backfill fall_type / fall_type_basis / fall_metrics on completed library_cycles.

Dry-run unless --apply. Idempotent by default (skips rows that already have a
fall_type; pass --recompute to recalculate all completed cycles).

The api image does not include scripts/. Copy this file and run it with
the working directory and PYTHONPATH set to the app root:

    python /tmp/backfill_fall_labels.py
    python /tmp/backfill_fall_labels.py --apply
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
from backend.library.fall_labels import (
    FALL_BASIS,
    FALL_HOURLY_SQL,
    FALL_TIMEOUT_SQL,
    FALL_TYPES,
    FORCE_CUSTOM_PLAN_SQL,
    UPDATE_FALL_LABEL_IF_NULL_SQL,
    UPDATE_FALL_LABEL_SQL,
    classify_fall,
)

DEFAULT_BATCH_SIZE = 25
DEFAULT_SLEEP_SECONDS = 0.1

CANDIDATES_SQL = """
SELECT id, symbol, status, start_at, extreme_at, extreme_price,
       low_at, low_price, fall_type
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND id > $1
  AND ($2::boolean OR fall_type IS NULL)
ORDER BY id
LIMIT $3
"""


async def backfill_fall_labels(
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
                f"Binance fall-label backfill requires bn search_path, got {schemas}"
            )
    by_type: Counter[str] = Counter()
    by_basis: Counter[str] = Counter()
    scanned = 0
    classified = 0
    updated = 0
    skipped = 0
    skipped_pre_live = 0
    batches = 0
    last_id = 0

    while True:
        rows = await db.fetch(CANDIDATES_SQL, last_id, recompute, batch_size)
        if not rows:
            break
        batches += 1
        for row in rows:
            last_id = row["id"]
            scanned += 1
            if is_pre_live_cycle(row["start_at"], venue=venue):
                skipped += 1
                skipped_pre_live += 1
                continue
            extreme_at = row["extreme_at"]
            low_at = row["low_at"]
            extreme_price = row["extreme_price"]
            low_price = row["low_price"]
            if (
                extreme_at is None
                or low_at is None
                or low_at <= extreme_at
                or extreme_price is None
                or low_price is None
            ):
                skipped += 1
                continue

            async with db.transaction():
                await db.execute(FALL_TIMEOUT_SQL)
                await db.execute(FORCE_CUSTOM_PLAN_SQL)
                bars = await db.fetch(
                    FALL_HOURLY_SQL, row["symbol"], extreme_at, low_at
                )
                result = classify_fall(
                    bars,
                    extreme_at=extreme_at,
                    extreme_price=extreme_price,
                    low_at=low_at,
                    low_price=low_price,
                )
                if result is None:
                    skipped += 1
                else:
                    classified += 1
                    by_type[result.fall_type] += 1
                    by_basis[result.fall_type_basis] += 1
                    if apply:
                        sql = (
                            UPDATE_FALL_LABEL_SQL
                            if recompute
                            else UPDATE_FALL_LABEL_IF_NULL_SQL
                        )
                        status = await db.execute(
                            sql,
                            row["id"],
                            result.fall_type,
                            result.fall_type_basis,
                            json.dumps(result.fall_metrics, allow_nan=False),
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
        "by_fall_type": {key: by_type.get(key, 0) for key in FALL_TYPES},
        "by_basis": {key: by_basis.get(key, 0) for key in FALL_BASIS},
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
        help="Recompute cycles that already have a fall_type.",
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
    server_settings = {"application_name": f"backfill_fall_labels_{args.venue}"}
    if args.venue == "binance":
        server_settings["search_path"] = "bn,public"
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings=server_settings,
    )
    try:
        summary = await backfill_fall_labels(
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

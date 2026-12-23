"""Undo applied AI cycle reviews on Binance (decision 63).

Usage:
    python3 scripts/undo_cycle_review.py --review-id 123 [--dry-run]
    python3 scripts/undo_cycle_review.py --all [--dry-run]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

import asyncpg

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.library.cycle_review import undo_review  # noqa: E402


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--review-id",
        type=int,
        help="undo a single applied review row by id",
    )
    group.add_argument(
        "--all",
        action="store_true",
        help="undo all applied reviews in reverse order",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print reviews that would be undone without modifying the DB",
    )
    return parser.parse_args(argv)


async def run_undo(
    db,
    *,
    review_id: int | None = None,
    undo_all: bool = False,
    dry_run: bool = False,
    now=None,
) -> dict:
    undone = []
    if review_id is not None:
        res = await undo_review(db, review_id, now=now, dry_run=dry_run)
        if res is not None:
            undone.append(res)
    elif undo_all:
        rows = await db.fetch(
            "SELECT id FROM library_cycle_reviews "
            "WHERE applied IS TRUE ORDER BY id DESC"
        )
        for row in rows:
            res = await undo_review(db, int(row["id"]), now=now, dry_run=dry_run)
            if res is not None:
                undone.append(res)
    return {
        "mode": "dry-run" if dry_run else "apply",
        "undone_count": len(undone),
        "undone": undone,
    }


async def main(argv=None) -> int:
    args = arguments(argv)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={
            "application_name": "undo_cycle_review",
            "search_path": "bn,public",
        },
    )
    try:
        report = await run_undo(
            db,
            review_id=args.review_id,
            undo_all=args.all,
            dry_run=args.dry_run,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
    finally:
        await db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

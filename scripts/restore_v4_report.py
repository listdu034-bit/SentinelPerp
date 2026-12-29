#!/usr/bin/env python3
"""Restore archived v4 cycle reports from library_cycle_reports_v4_archive.

Usage (inside api container):
  python scripts/restore_v4_report.py --cycle-id 525
  python scripts/restore_v4_report.py --cycle-ids 525,561
  python scripts/restore_v4_report.py --all
  python scripts/restore_v4_report.py --all --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections.abc import Sequence
from contextlib import asynccontextmanager
from typing import Any

import asyncpg

from backend.library.cycle_reports import LOCK, parse_cycle_ids


@asynccontextmanager
async def _acquire(db: Any):
    if hasattr(db, "acquire"):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


LATEST_ARCHIVED_SQL = """
SELECT DISTINCT ON (cycle_id)
    cycle_id,
    version,
    status,
    mode,
    pack,
    report,
    markdown,
    audit,
    writer_model,
    auditor_model,
    prompt_version,
    last_cycle_extreme_price,
    last_cycle_low_price,
    last_cycle_status,
    created_at,
    updated_at,
    user_feedback,
    archived_at
FROM library_cycle_reports_v4_archive
WHERE ($1::bigint[] IS NULL OR cycle_id = ANY($1::bigint[]))
ORDER BY cycle_id, archived_at DESC, version DESC
"""

RESTORE_UPSERT_SQL = """
INSERT INTO library_cycle_reports (
    cycle_id,
    version,
    status,
    mode,
    pack,
    report,
    markdown,
    audit,
    writer_model,
    auditor_model,
    prompt_version,
    attempts,
    rewrite_count,
    claimed_until,
    next_at,
    last_cycle_extreme_price,
    last_cycle_low_price,
    last_cycle_status,
    created_at,
    updated_at,
    user_feedback,
    generated_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
    0, 0, NULL, $16,
    $12, $13, $14, $15, $16, $17, NULL
)
ON CONFLICT (cycle_id) DO UPDATE
SET version = EXCLUDED.version,
    status = EXCLUDED.status,
    mode = EXCLUDED.mode,
    pack = EXCLUDED.pack,
    report = EXCLUDED.report,
    markdown = EXCLUDED.markdown,
    audit = EXCLUDED.audit,
    writer_model = EXCLUDED.writer_model,
    auditor_model = EXCLUDED.auditor_model,
    prompt_version = EXCLUDED.prompt_version,
    attempts = 0,
    rewrite_count = 0,
    claimed_until = NULL,
    next_at = EXCLUDED.updated_at,
    last_cycle_extreme_price = EXCLUDED.last_cycle_extreme_price,
    last_cycle_low_price = EXCLUDED.last_cycle_low_price,
    last_cycle_status = EXCLUDED.last_cycle_status,
    created_at = EXCLUDED.created_at,
    updated_at = EXCLUDED.updated_at,
    user_feedback = EXCLUDED.user_feedback,
    generated_at = NULL
"""


async def restore_v4_reports(
    db: Any,
    *,
    cycle_ids: Sequence[int] | None = None,
    restore_all: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Restore archived v4 report rows back into library_cycle_reports.

    Archive rows are never deleted.
    """
    if not restore_all and not cycle_ids:
        raise ValueError("specify cycle_ids or restore_all=True")
    target_ids = None if restore_all else [int(cid) for cid in (cycle_ids or ())]

    restored: list[dict[str, Any]] = []
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(LATEST_ARCHIVED_SQL, target_ids)
            for row in rows:
                entry = {
                    "cycle_id": int(row["cycle_id"]),
                    "version": int(row["version"]),
                    "prompt_version": str(row["prompt_version"]),
                    "status": str(row["status"]),
                }
                if not dry_run:
                    await conn.execute(
                        RESTORE_UPSERT_SQL,
                        row["cycle_id"],
                        row["version"],
                        row["status"],
                        row["mode"],
                        row["pack"],
                        row["report"],
                        row["markdown"],
                        row["audit"],
                        row["writer_model"],
                        row["auditor_model"],
                        row["prompt_version"],
                        row["last_cycle_extreme_price"],
                        row["last_cycle_low_price"],
                        row["last_cycle_status"],
                        row["created_at"],
                        row["updated_at"],
                        row["user_feedback"],
                    )
                restored.append(entry)

    found_ids = {item["cycle_id"] for item in restored}
    missing = [cid for cid in (target_ids or ()) if cid not in found_ids]
    return {
        "dry_run": bool(dry_run),
        "restored": len(restored),
        "cycle_ids": [item["cycle_id"] for item in restored],
        "missing": missing,
        "details": restored,
    }


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--cycle-id",
        type=int,
        default=None,
        help="restore archived v4 report for a single cycle ID",
    )
    group.add_argument(
        "--cycle-ids",
        default=None,
        help="comma-separated cycle IDs to restore from v4 archive",
    )
    group.add_argument(
        "--all",
        action="store_true",
        dest="restore_all",
        help="restore all archived v4 reports",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="show which rows would be restored without modifying the database",
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    if args.cycle_id is not None:
        if args.cycle_id <= 0:
            raise ValueError(f"cycle id must be positive: {args.cycle_id}")
        target_ids: list[int] | None = [int(args.cycle_id)]
    elif args.cycle_ids is not None:
        target_ids = parse_cycle_ids(args.cycle_ids)
    else:
        target_ids = None

    pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=1,
        max_size=2,
        server_settings={
            "application_name": "restore_v4_report",
            "search_path": "bn,public",
        },
    )
    try:
        res = await restore_v4_reports(
            pool,
            cycle_ids=target_ids,
            restore_all=bool(args.restore_all),
            dry_run=bool(args.dry_run),
        )
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0
    finally:
        await pool.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

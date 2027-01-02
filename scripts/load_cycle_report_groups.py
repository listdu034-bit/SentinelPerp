"""Idempotent loader for agreed cycle report groups into bn.cycle_report_groups (R9 #5)."""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
from pathlib import Path

import asyncpg

UPSERT_GROUP_SQL = """
INSERT INTO bn.cycle_report_groups (cycle_id, coin, report_group, fit, updated_at)
VALUES ($1, $2, $3, $4, now())
ON CONFLICT (cycle_id) DO UPDATE SET
    coin = EXCLUDED.coin,
    report_group = EXCLUDED.report_group,
    fit = EXCLUDED.fit,
    updated_at = now()
"""


async def load_groups(csv_path: Path, database_url: str) -> int:
    rows: list[tuple[int, str, str, str | None]] = []
    with open(csv_path, encoding="utf-8") as f:
        for rec in csv.DictReader(f):
            cid_s = (rec.get("id") or "").strip()
            coin = (rec.get("coin") or "").strip()
            grp = (rec.get("group") or "").strip()
            fit = (rec.get("fit") or "").strip() or None
            if cid_s and coin and grp:
                rows.append((int(cid_s), coin, grp, fit))

    conn = await asyncpg.connect(database_url)
    try:
        async with conn.transaction():
            await conn.executemany(UPSERT_GROUP_SQL, rows)
    finally:
        await conn.close()
    return len(rows)


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Load agreed cycle report groups CSV into bn.cycle_report_groups."
    )
    ap.add_argument(
        "--csv",
        type=Path,
        default=Path("/root/research/regroup/agreed/groups.csv"),
    )
    args = ap.parse_args()
    n = asyncio.run(load_groups(args.csv, os.environ["DATABASE_URL"]))
    print(f"Loaded {n} cycle report groups into bn.cycle_report_groups.", flush=True)


if __name__ == "__main__":
    main()

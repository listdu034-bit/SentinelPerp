"""Recompute directional cycle profiles to populate the whole-pump window."""

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict
from itertools import batched

import asyncpg

from backend.library.cycle_profiles import profile
from backend.library.cycle_types import CYCLE_TYPE_SQL
from backend.library.cycles import LOCK

BATCH_SIZE = 25
STATEMENT_TIMEOUT = "60s"

SCOPE_SQL = """
SELECT *
FROM library_cycles
WHERE direction='up' AND status IN ('complete','open')
ORDER BY id
"""

TYPE_DIFF_SQL = f"""
SELECT (SELECT {CYCLE_TYPE_SQL}
        FROM (SELECT CASE
                         WHEN jsonb_typeof($1::jsonb -> 'pump') = 'object'
                             THEN $1::jsonb
                         ELSE jsonb_build_object('pump', $1::jsonb -> 'rise')
                     END AS profile) c) AS old_type,
       (SELECT {CYCLE_TYPE_SQL}
        FROM (SELECT $2::jsonb AS profile) c) AS new_type
"""

UPDATE_SQL = """
UPDATE library_cycles
SET profile=$2::jsonb, updated_at=now()
WHERE id=$1
  AND (profile IS NULL
       OR jsonb_typeof(profile->'pump') IS DISTINCT FROM 'object')
"""


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


def has_pump(existing):
    return isinstance(existing, dict) and isinstance(existing.get("pump"), dict)


def encode_existing(raw):
    if raw is None:
        return None
    return raw if isinstance(raw, str) else json.dumps(raw, allow_nan=False)


async def write_batch(db, updates):
    updated = 0
    async with db.transaction():
        await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
        for cycle_id, payload in updates:
            status = await db.execute(UPDATE_SQL, cycle_id, payload)
            updated += int(status.rsplit(" ", 1)[1])
    return updated


async def refresh(db, *, apply=False, batch_size=BATCH_SIZE):
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    rows = await db.fetch(SCOPE_SQL)
    pending = [row for row in rows if not has_pump(decode(row["profile"]))]
    transitions = Counter()
    transitions_by_status = defaultdict(Counter)
    updated = 0
    batches = 0
    for batch in batched(pending, batch_size):
        updates = []
        for row in batch:
            new_payload = json.dumps(await profile(db, row), allow_nan=False)
            diff = await db.fetchrow(
                TYPE_DIFF_SQL, encode_existing(row["profile"]), new_payload
            )
            key = f"{diff['old_type']}->{diff['new_type']}"
            transitions[key] += 1
            transitions_by_status[row["status"]][key] += 1
            updates.append((row["id"], new_payload))
        if apply:
            updated += await write_batch(db, updates)
            batches += 1
    return {
        "mode": "apply" if apply else "dry-run",
        "scanned": len(rows),
        "missing_pump": len(pending),
        "skipped": len(rows) - len(pending),
        "updated": updated,
        "batches": batches,
        "type_transitions": dict(sorted(transitions.items())),
        "type_transitions_by_status": {
            status: dict(sorted(counts.items()))
            for status, counts in sorted(transitions_by_status.items())
        },
    }


async def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="write refreshed profiles to library_cycles",
    )
    parser.add_argument(
        "--batch",
        type=int,
        default=BATCH_SIZE,
        help="cycles to update per write transaction",
    )
    args = parser.parse_args(argv)
    if args.batch <= 0:
        parser.error("--batch must be positive")
    server_settings = {"statement_timeout": STATEMENT_TIMEOUT}
    if not args.apply:
        server_settings["default_transaction_read_only"] = "on"
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"], server_settings=server_settings
    )
    try:
        print(json.dumps(await refresh(db, apply=args.apply, batch_size=args.batch)))
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())

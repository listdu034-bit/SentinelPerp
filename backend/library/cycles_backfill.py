"""Backfill the permanent cycle library from local hourly features and legacy cases."""

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import batched, groupby

import asyncpg

from backend.features.hourly import floor_hour
from backend.library.cases import MINUTE, feature_columns
from backend.library.cycle_detector import DAY, detect, price
from backend.library.cycle_profiles import REFERENCES
from backend.library.cycles import (
    HOURS_SQL,
    LOCK,
    copy_references,
    coverage,
    final_minute,
    link,
    merged_windows,
    minute_columns,
    save,
    snapshot,
)

LEGACY_SQL = """
SELECT c.id, c.symbol, c.bottom_at, c.top_at, c.end_bottom_at,
       coalesce(bottom.price_close,
                (c.summary->>'bottom_close')::float8) AS start_price,
       coalesce(top.price_close, (c.summary->>'top_close')::float8) AS extreme_price
FROM library_cases c
LEFT JOIN library_case_minutes bottom
    ON bottom.case_id=c.id AND bottom.symbol=c.symbol AND bottom.time=c.bottom_at
LEFT JOIN library_case_minutes top
    ON top.case_id=c.id AND top.symbol=c.symbol AND top.time=c.top_at
ORDER BY c.bottom_at, c.id
"""


async def history(db, end):
    oldest = await db.fetchval("SELECT min(hour) FROM feature_hourly")
    if oldest is None:
        return
    names = await db.fetch("SELECT DISTINCT symbol FROM feature_hourly ORDER BY symbol")
    # Bound memory by one symbol, even when the permanent history grows.
    for batch in batched((row["symbol"] for row in names), 1):
        hours = await db.fetch(HOURS_SQL, batch, oldest, end)
        for symbol, rows in groupby(hours, key=lambda row: row["symbol"]):
            for cycle in detect(symbol, rows):
                yield cycle


def detector_values(cycle):
    return {
        "symbol": cycle.symbol,
        "direction": cycle.direction,
        "kind": cycle.kind,
        "status": cycle.status,
        "start_at": cycle.start_at,
        "start_price": cycle.start_price,
        "trigger_at": cycle.trigger_at,
        "extreme_at": cycle.extreme_at,
        "extreme_price": cycle.extreme_price,
        "end_at": cycle.end_at,
        "move_pct": cycle.move_pct,
    }


def adopt_start(record, stamp, value):
    if stamp < record["start_at"]:
        record.update(start_at=stamp, start_price=value)
    start, extreme = record["start_price"], record["extreme_price"]
    record["move_pct"] = (
        extreme / start - 1 if price(start) and price(extreme) else None
    )
    record["kind"] = (
        "fast" if record["extreme_at"] - record["start_at"] <= DAY else "multi"
    )


async def plan(db, end):
    stored = [dict(row) for row in await db.fetch("SELECT * FROM library_cycles")]
    exact = {
        (row["symbol"], row["direction"], row["trigger_at"]): row
        for row in stored
        if "detector" in row["sources"]
    }
    open_cycles = {
        (row["symbol"], row["direction"]): row
        for row in stored
        if row["status"] == "open"
    }
    matched = set()
    detected_up = defaultdict(list)
    plans = []
    async for cycle in history(db, end):
        record = detector_values(cycle)
        prior = exact.get((cycle.symbol, cycle.direction, cycle.trigger_at))
        if prior is None:
            running = open_cycles.get((cycle.symbol, cycle.direction))
            if (
                running is not None
                and running["id"] not in matched
                and (
                    cycle.end_at is None
                    or cycle.trigger_at <= running["trigger_at"] <= cycle.end_at
                )
            ):
                prior = running
        if prior is not None:
            cycle.id = prior["id"]
            matched.add(cycle.id)
            if "legacy" in prior["sources"]:
                adopt_start(record, prior["start_at"], prior["start_price"])
        entry = (record, cycle, [])
        plans.append(entry)
        if cycle.direction == "up":
            detected_up[cycle.symbol].append((cycle.start_at, entry))

    by_id = {cycle.id: entry for entry in plans if (cycle := entry[1]).id is not None}
    for row in stored:
        if row["id"] in matched:
            continue
        entry = (row, None, [])
        plans.append(entry)
        by_id[row["id"]] = entry
        if "detector" in row["sources"] and row["direction"] == "up":
            detected_up[row["symbol"]].append((row["start_at"], entry))

    saved_legacy = {
        row["case_id"]: row["cycle_id"]
        for row in await db.fetch(
            "SELECT case_id, cycle_id FROM library_cycle_legacy_cases"
        )
    }
    for case in await db.fetch(LEGACY_SQL):
        entry = by_id.get(saved_legacy.get(case["id"]))
        if entry is None:
            candidates = [
                (abs(stamp - case["bottom_at"]), record["trigger_at"], candidate)
                for stamp, candidate in detected_up[case["symbol"]]
                if abs(stamp - case["bottom_at"]) <= DAY
                for record in (candidate[0],)
            ]
            if candidates:
                entry = min(candidates, key=lambda item: item[:2])[2]
            else:
                record = {
                    "symbol": case["symbol"],
                    "direction": "up",
                    "status": "closed",
                    "start_at": case["bottom_at"],
                    "start_price": case["start_price"],
                    "trigger_at": case["top_at"],
                    "extreme_at": case["top_at"],
                    "extreme_price": case["extreme_price"],
                    "end_at": case["end_bottom_at"],
                }
                entry = (record, None, [])
                plans.append(entry)
        record, _, cases = entry
        adopt_start(record, case["bottom_at"], case["start_price"])
        cases.append(case["id"])
    return plans


async def legacy_columns(db):
    market = await feature_columns(db, "market_features_1m")
    legacy = {
        col["attname"] for col in await feature_columns(db, "library_case_minutes")
    }
    return ", ".join(col["ident"] for col in market if col["attname"] in legacy)


async def save_entry(db, record, cycle, cases):
    if cycle is not None:
        # Persist the detector's measurements, then apply the imported start.
        row = await save(db, cycle)
    elif "id" in record:
        row = record
    else:
        cols = tuple(record)
        binds = ", ".join(f"${i}" for i in range(1, len(cols) + 1))
        row = await db.fetchrow(
            f"INSERT INTO library_cycles ({', '.join(cols)}, sources) "
            f"VALUES ({binds}, ARRAY['legacy']) RETURNING *",
            *record.values(),
        )
    if not cases and cycle is None:
        return row

    for case_id in cases:
        await db.execute(
            "INSERT INTO library_cycle_legacy_cases (case_id, cycle_id) "
            "VALUES ($1, $2) "
            "ON CONFLICT (case_id) DO NOTHING",
            case_id,
            row["id"],
        )
    return await db.fetchrow(
        """UPDATE library_cycles SET start_at=$2, start_price=$3, kind=$4, move_pct=$5,
           sources=CASE WHEN $6 AND NOT ('legacy'=ANY(sources))
                        THEN array_append(sources, 'legacy') ELSE sources END,
           legacy_case_ids=ARRAY(SELECT id FROM library_cycle_legacy_cases
                                 WHERE cycle_id=$1 ORDER BY id), updated_at=now()
           WHERE id=$1 RETURNING *""",
        row["id"],
        record["start_at"],
        record["start_price"],
        record["kind"],
        record["move_pct"],
        bool(cases),
    )


OWN_COUNT = """
SELECT count(*) FROM (
    SELECT time FROM market_features_1m
    WHERE symbol=$1 AND time BETWEEN $2 AND $3 AND is_final IS TRUE
    UNION
    SELECT time FROM library_case_minutes
    WHERE case_id=ANY($4::uuid[]) AND symbol=$1
      AND time BETWEEN $2 AND $3 AND is_final IS TRUE
) candidates
WHERE NOT EXISTS (
    SELECT FROM library_cycle_minutes c WHERE c.cycle_id=$5
    AND c.symbol=$1 AND c.time=candidates.time
)
"""
REFERENCE_COUNT = """
SELECT count(*) FROM market_features_1m m
WHERE m.symbol=ANY($1::text[]) AND m.time BETWEEN $2 AND $3 AND m.is_final IS TRUE
AND NOT EXISTS (
    SELECT FROM library_reference_minutes r WHERE (r.symbol, r.time)=(m.symbol, m.time)
)
"""
LEGACY_REFERENCE_COUNT = """
SELECT count(*) FROM (
    SELECT DISTINCT c.symbol, c.time
    FROM unnest($1::uuid[], $2::timestamptz[], $3::timestamptz[]) w(case_id, lo, hi)
    JOIN library_case_minutes c USING (case_id)
    WHERE c.symbol=ANY($4::text[]) AND c.time BETWEEN w.lo AND w.hi
      AND c.is_final IS TRUE
) candidates
WHERE NOT EXISTS (
    SELECT FROM library_reference_minutes r
    WHERE (r.symbol, r.time)=(candidates.symbol, candidates.time)
) AND NOT EXISTS (
    SELECT FROM market_features_1m m
    WHERE (m.symbol, m.time)=(candidates.symbol, candidates.time) AND m.is_final IS TRUE
)
"""


async def estimate(db, plans, through):
    own = reference = 0
    windows, legacy = [], []
    for record, cycle, cases in plans:
        start, end, snapshot_end = coverage(record, through)
        if record["symbol"] not in REFERENCES:
            own += await db.fetchval(
                OWN_COUNT,
                record["symbol"],
                start,
                snapshot_end,
                cases,
                cycle.id if cycle is not None else record.get("id"),
            )
        windows.append((start, end))
        legacy.extend((case_id, start, end) for case_id in cases)
    for start, end in merged_windows(windows):
        reference += await db.fetchval(REFERENCE_COUNT, REFERENCES, start, end)
    if legacy:
        reference += await db.fetchval(
            LEGACY_REFERENCE_COUNT, *zip(*legacy, strict=True), REFERENCES
        )
    return {
        "cycle_symbol_rows": own,
        "shared_reference_rows": reference,
        "total_rows": own + reference,
    }


async def copy_legacy(db, saved, columns, cases, through):
    start, end, snapshot_end = coverage(saved, through)
    if saved["symbol"] not in REFERENCES:
        await db.execute(
            f"INSERT INTO library_cycle_minutes (cycle_id, {columns}) "
            f"SELECT $1, {columns} FROM library_case_minutes "
            "WHERE case_id=ANY($2::uuid[]) AND symbol=$3 "
            "AND time BETWEEN $4 AND $5 AND is_final IS TRUE ON CONFLICT DO NOTHING",
            saved["id"],
            cases,
            saved["symbol"],
            start,
            snapshot_end,
        )
    await db.execute(
        f"INSERT INTO library_reference_minutes ({columns}) "
        f"SELECT {columns} FROM library_case_minutes "
        "WHERE case_id=ANY($1::uuid[]) AND symbol=ANY($2::text[]) "
        "AND time BETWEEN $3 AND $4 AND is_final IS TRUE ON CONFLICT DO NOTHING",
        cases,
        REFERENCES,
        start,
        end,
    )


async def apply_plan(db, plans, through):
    columns = await minute_columns(db)
    old_columns = await legacy_columns(db)
    entries = []
    for record, cycle, cases in plans:
        saved = await save_entry(db, record, cycle, cases)
        entries.append((saved, cycle, cases))
    await copy_references(
        db, (entry[0] for entry in entries), columns, through, full=True
    )
    for saved, cycle, cases in entries:
        if cases:
            await copy_legacy(db, saved, old_columns, cases, through)
        await snapshot(
            db,
            saved,
            columns,
            through,
            full=True,
            refresh=saved["status"] == "open"
            or saved["profile"] is None
            or bool(cases),
        )
    await link(db, [saved for saved, cycle, _ in entries if cycle is not None])


async def backfill(db, now, *, apply=False):
    """Use a read-only transaction for plans and the job lock for writes."""
    async with db.transaction(isolation="repeatable_read", readonly=not apply):
        if apply and not await db.fetchval(
            "SELECT pg_try_advisory_xact_lock($1)", LOCK
        ):
            raise RuntimeError("Cycle library job is already running")
        through = final_minute(now)
        plans = await plan(db, floor_hour(through + MINUTE))
        counts = Counter(
            (record["direction"], record["kind"], record["status"])
            for record, _, _ in plans
        )
        minutes = await estimate(db, plans, through)
        if apply:
            await apply_plan(db, plans, through)
    return {
        "mode": "apply" if apply else "dry-run",
        "total": sum(counts.values()),
        "counts": [
            {"direction": direction, "kind": kind, "status": status, "count": count}
            for (direction, kind, status), count in sorted(counts.items())
        ],
        "minutes_to_copy": minutes,
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="persist the backfill")
    args = parser.parse_args()
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        print(
            json.dumps(await backfill(db, datetime.now(timezone.utc), apply=args.apply))
        )
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())

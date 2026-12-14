"""Backfill the permanent cycle library from local hourly features and legacy cases."""

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import batched, groupby
from time import perf_counter

import asyncpg

from backend.features.hourly import floor_hour
from backend.library.cases import MINUTE, feature_columns
from backend.library.cycle_detector import DAY, detect, price
from backend.library.cycle_profiles import REFERENCES
from backend.library.cycles import (
    HOURS_SQL,
    LOCK,
    copy_minutes,
    copy_reference_windows,
    coverage,
    final_minute,
    finish_snapshot,
    link,
    merged_windows,
    minute_columns,
    save,
    snapshot_windows,
)

BATCH_SIZE = 25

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
    return sorted(plans, key=lambda entry: (entry[0]["trigger_at"], entry[0]["symbol"]))


async def legacy_columns(db):
    market = await feature_columns(db, "market_features_1m")
    legacy = {
        col["attname"] for col in await feature_columns(db, "library_case_minutes")
    }
    return ", ".join(col["ident"] for col in market if col["attname"] in legacy)


async def save_entry(db, record, cycle, cases, prior):
    if cycle is not None:
        # Persist the detector's measurements, then apply the imported start.
        row = await save(db, cycle)
    elif prior is not None:
        row = prior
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
        start, _, snapshot_end = coverage(record, through)
        if record["symbol"] not in REFERENCES:
            own += await db.fetchval(
                OWN_COUNT,
                record["symbol"],
                start,
                snapshot_end,
                cases,
                cycle.id if cycle is not None else record.get("id"),
            )
        windows.append((start, snapshot_end))
        legacy.extend((case_id, start, snapshot_end) for case_id in cases)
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
    start, _, snapshot_end = coverage(saved, through)
    own = "INSERT 0 0"
    if saved["symbol"] not in REFERENCES:
        own = await db.execute(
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
    references = await db.execute(
        f"INSERT INTO library_reference_minutes ({columns}) "
        f"SELECT {columns} FROM library_case_minutes "
        "WHERE case_id=ANY($1::uuid[]) AND symbol=ANY($2::text[]) "
        "AND time BETWEEN $3 AND $4 AND is_final IS TRUE ON CONFLICT DO NOTHING",
        cases,
        REFERENCES,
        start,
        snapshot_end,
    )
    return int(own.rsplit(" ", 1)[1]), int(references.rsplit(" ", 1)[1])


def uncovered_windows(windows, covered):
    pending = []
    for start, end in merged_windows(windows):
        for left, right in covered:
            if right < start:
                continue
            if left > end:
                break
            if start < left:
                pending.append((start, left - MINUTE))
            start = max(start, right + MINUTE)
            if start > end:
                break
        if start <= end:
            pending.append((start, end))
    return pending


async def existing_entry(db, record, cycle, cases):
    stored_id = cycle.id if cycle is not None else record.get("id")
    if stored_id is not None:
        return await db.fetchrow("SELECT * FROM library_cycles WHERE id=$1", stored_id)
    if cycle is not None:
        return await db.fetchrow(
            """SELECT * FROM library_cycles WHERE symbol=$1 AND direction=$2
               AND 'detector'=ANY(sources)
               AND (trigger_at=$3 OR ($4 AND status='open'))
               ORDER BY (trigger_at=$3) DESC LIMIT 1""",
            cycle.symbol,
            cycle.direction,
            cycle.trigger_at,
            cycle.end_at is None,
        )
    return await db.fetchrow(
        """SELECT c.* FROM library_cycles c JOIN library_cycle_legacy_cases l
           ON l.cycle_id=c.id WHERE l.case_id=ANY($1::uuid[]) LIMIT 1""",
        cases,
    )


def unchanged(prior, record, cycle, cases, through):
    if prior is None or prior["snapshot_through"] is None:
        return False
    start, end, snapshot_end = coverage(record, through)
    return (
        prior["start_at"] - DAY == start
        and prior["copied_through"] == end
        and prior["snapshot_through"] == snapshot_end
        and all(
            prior[key] == value
            for key, value in record.items()
            if key in ("trigger_at", "extreme_at", "extreme_price", "status")
        )
        and not cases
        and (cycle is None or prior["evaluated_at"] == cycle.evaluated_at)
    )


async def apply_batch(db, entries, through, columns, old_columns, reference_coverage):
    own_count = reference_count = 0
    pending, to_link, reference_windows = [], [], []
    for record, cycle, cases in entries:
        prior = await existing_entry(db, record, cycle, cases)
        if prior is not None and prior["copied_through"] is not None:
            # Do not overwrite a cycle advanced by the hourly job between batches.
            if prior["copied_through"] > through:
                continue
        known_cases = (
            await db.fetch(
                "SELECT case_id FROM library_cycle_legacy_cases WHERE cycle_id=$1",
                prior["id"],
            )
            if cases and prior is not None
            else ()
        )
        linked_cases = {row["case_id"] for row in known_cases}
        new_cases = [case_id for case_id in cases if case_id not in linked_cases]
        if unchanged(prior, record, cycle, new_cases, through):
            if cycle is not None:
                to_link.append(prior)
            continue
        if prior is not None and cycle is not None:
            cycle.id = prior["id"]
            if "legacy" in prior["sources"]:
                adopt_start(record, prior["start_at"], prior["start_price"])
        saved = await save_entry(db, record, cycle, new_cases, prior)
        previous_start = prior["start_at"] - DAY if prior is not None else None
        windows = snapshot_windows(saved, through, previous_start=previous_start)
        reference_windows.extend(windows)
        if saved["symbol"] not in REFERENCES:
            own, _ = await copy_minutes(
                db,
                [(saved["id"], saved["symbol"], lo, hi) for lo, hi in windows],
                columns,
                references=False,
            )
            own_count += own
        pending.append((saved, cases if windows else new_cases, previous_start))
        if cycle is not None:
            to_link.append(saved)

    # Shared reference intervals are copied once across all committed batches.
    # Read bounded chunks rather than materializing an entire retention window.
    copied, _ = await copy_reference_windows(
        db,
        uncovered_windows(reference_windows, reference_coverage),
        columns,
    )
    reference_count += copied
    for saved, cases, previous_start in pending:
        if cases:
            own, refs = await copy_legacy(db, saved, old_columns, cases, through)
            own_count += own
            reference_count += refs
        await finish_snapshot(db, saved, through, previous_start=previous_start)
    await link(db, to_link)
    return (
        own_count,
        reference_count,
        merged_windows([*reference_coverage, *reference_windows]),
    )


async def apply_plan(db, plans, through, *, batch_size):
    began = perf_counter()
    columns = await minute_columns(db)
    old_columns = await legacy_columns(db)
    reference_coverage = [
        (row["start_at"] - DAY, row["snapshot_through"])
        for row in await db.fetch(
            "SELECT start_at, snapshot_through FROM library_cycles "
            "WHERE snapshot_through IS NOT NULL"
        )
    ]
    reference_coverage = merged_windows(reference_coverage)
    own = refs = batches = 0
    for batch in batched(plans, batch_size):
        async with db.transaction():
            await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            new_own, new_refs, covered = await apply_batch(
                db,
                batch,
                through,
                columns,
                old_columns,
                reference_coverage,
            )
        own += new_own
        refs += new_refs
        reference_coverage = covered
        batches += 1
    seconds = perf_counter() - began
    return (
        {
            "cycle_symbol_rows": own,
            "shared_reference_rows": refs,
            "total_rows": own + refs,
        },
        {
            "batches": batches,
            "seconds": seconds,
            "seconds_per_cycle": seconds / len(plans) if plans else 0,
        },
    )


async def backfill(db, now, *, apply=False, batch_size=BATCH_SIZE):
    """Plan read-only; write and release the scheduler lock after each batch."""
    through = final_minute(now)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        plans = await plan(db, floor_hour(through + MINUTE))
        counts = Counter(
            (record["direction"], record["kind"], record["status"])
            for record, _, _ in plans
        )
        if not apply:
            minutes = await estimate(db, plans, through)
    result = {
        "mode": "apply" if apply else "dry-run",
        "total": sum(counts.values()),
        "counts": [
            {"direction": direction, "kind": kind, "status": status, "count": count}
            for (direction, kind, status), count in sorted(counts.items())
        ],
    }
    if apply:
        minutes, timing = await apply_plan(db, plans, through, batch_size=batch_size)
        result.update(minutes_copied=minutes, apply_timing=timing)
    else:
        result["minutes_to_copy"] = minutes
    return result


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

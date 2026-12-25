"""Backfill the permanent cycle library from local hourly features and legacy cases.

Operational note for ``--venue binance --replace --apply``: pause the ``api``
scheduler (or set ``M2_SCHEDULER_ENABLED=false``) for the duration of the
replace run so live jobs such as ``cycle_watch`` never read an empty or
half-rebuilt ``bn.library_cycles``.
"""

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict, deque
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from itertools import batched, groupby
from time import perf_counter

import asyncpg

from backend.binance.features import is_pre_live_cycle
from backend.features.hourly import HOUR, floor_hour
from backend.library.cycle_detector import BASE_HOURS, DAY, ROUND_TRIP_TAIL, detect
from backend.library.cycle_profiles import REFERENCES
from backend.library.cycle_review import reapply_stored_reviews
from backend.library.cycles import (
    HOURS_SQL,
    LOCK,
    MINUTE,
    REBOUND_LOOKBACK,
    UPDATE_REBOUND_GATE_SQL,
    case_window,
    compute_rebound_gate,
    copy_minutes,
    copy_reference_windows,
    coverage,
    earliest_hours,
    feature_columns,
    final_minute,
    finish_snapshot,
    is_rebound_gated_out,
    merged_windows,
    minute_columns,
    save,
    snapshot_windows,
    supersede_cycle,
)

BATCH_SIZE = 25
BINANCE_DEFAULT_START = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)
STATUS_ORDER = ("open", "complete", "abandoned", "rejected", "superseded")
BINANCE_REPLACE_TABLES = (
    "case_signals",
    "case_anchors",
    "cycle_type_events",
    "cycle_watch_rocket",
    "cycle_watch_squeeze",
    "library_cycle_analyses",
    "library_cycle_matches",
    "library_cycle_minutes",
    "library_cycle_legacy_cases",
    "library_reference_minutes",
    "library_cycle_review_claims",
    "library_cycles",
)


def _parse_iso_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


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


async def history(db, end, *, start=None, venue: str = "okx", symbols=None):
    oldest = await db.fetchval("SELECT min(hour) FROM feature_hourly")
    if oldest is None:
        return
    read_from = (
        max(oldest, start - BASE_HOURS * MINUTE * 60) if start is not None else oldest
    )
    if symbols is not None:
        symbol_list = sorted(set(symbols))
        names = (
            await db.fetch(
                "SELECT DISTINCT symbol FROM feature_hourly "
                "WHERE symbol = ANY($1::text[]) ORDER BY symbol",
                symbol_list,
            )
            if symbol_list
            else []
        )
    else:
        names = await db.fetch(
            "SELECT DISTINCT symbol FROM feature_hourly ORDER BY symbol"
        )
    # Bound memory by one symbol, even when the permanent history grows.
    for batch in batched((row["symbol"] for row in names), 1):
        hours = await db.fetch(HOURS_SQL, batch, read_from, end)
        for symbol, rows in groupby(hours, key=lambda row: row["symbol"]):
            for cycle in detect(
                symbol,
                rows,
                start=start,
                use_base_trigger=(venue != "binance"),
                rt_tail=ROUND_TRIP_TAIL if venue == "binance" else None,
                split_on_new_high=(venue == "binance"),
            ):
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


async def plan(db, end, *, replace=False, start=None, venue: str = "okx"):
    stored = (
        []
        if replace
        else await db.fetch(
            "SELECT * FROM library_cycles "
            "WHERE direction='up' AND 'detector'=ANY(sources) "
            "AND status <> 'superseded'"
        )
    )
    exact = {(row["symbol"], row["trigger_at"]): row for row in stored}
    open_by_symbol = {row["symbol"]: row for row in stored if row["status"] == "open"}
    used = set()
    candidates = defaultdict(list)
    plans = []
    detected = [cycle async for cycle in history(db, end, start=start, venue=venue)]
    replayed_triggers = {(cycle.symbol, cycle.trigger_at) for cycle in detected}
    for cycle in detected:
        record = detector_values(cycle)
        prior = exact.get((cycle.symbol, cycle.trigger_at))
        if prior is None:
            running = open_by_symbol.get(cycle.symbol)
            if (
                running is not None
                and running["id"] not in used
                and (cycle.trigger_at <= running["trigger_at"] <= cycle.evaluated_at)
                and (cycle.symbol, running["trigger_at"]) not in replayed_triggers
            ):
                prior = running
        if prior is not None:
            cycle.id = prior["id"]
            used.add(cycle.id)
        entry = (record, cycle, [])
        plans.append(entry)
        if cycle.status == "complete":
            candidates[cycle.symbol].append(entry)

    if not replace:
        for case in await db.fetch(LEGACY_SQL):
            nearby = [
                entry
                for entry in candidates[case["symbol"]]
                if abs(entry[0]["start_at"] - case["bottom_at"]) <= DAY
                and entry[0]["start_at"] <= case["top_at"] <= entry[0]["end_at"]
            ]
            if nearby:
                entry = min(
                    nearby,
                    key=lambda entry: abs(entry[0]["start_at"] - case["bottom_at"]),
                )
                entry[2].append(case["id"])
    return sorted(plans, key=lambda entry: (entry[0]["trigger_at"], entry[0]["symbol"]))


async def legacy_columns(db):
    market = await feature_columns(db, "market_features_1m")
    legacy = {
        col["attname"] for col in await feature_columns(db, "library_case_minutes")
    }
    return ", ".join(col["ident"] for col in market if col["attname"] in legacy)


async def save_entry(db, record, cycle, cases, prior, *, venue: str = "okx"):
    if cycle is not None:
        # Persist the detector's measurements, then apply the imported start.
        row = await save(db, cycle, venue=venue)
        if row is None:
            return None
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
            "ON CONFLICT (case_id) DO UPDATE SET cycle_id=EXCLUDED.cycle_id",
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
OWN_COUNT_NO_LEGACY = """
SELECT count(*) FROM market_features_1m m
WHERE m.symbol=$1 AND m.time BETWEEN $2 AND $3 AND m.is_final IS TRUE
AND NOT EXISTS (
    SELECT FROM library_cycle_minutes c WHERE c.cycle_id=$4
    AND c.symbol=$1 AND c.time=m.time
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


async def estimate(db, plans, through, *, venue: str = "okx", earliest_by_symbol=None):
    own = reference = 0
    windows, legacy = [], []
    for record, cycle, cases in plans:
        earliest = (
            earliest_by_symbol.get(record["symbol"])
            if earliest_by_symbol is not None
            else None
        )
        start, _, snapshot_end = coverage(
            record, through, venue=venue, earliest=earliest
        )
        if record["symbol"] not in REFERENCES:
            cycle_id = cycle.id if cycle is not None else record.get("id")
            if cases:
                own += await db.fetchval(
                    OWN_COUNT,
                    record["symbol"],
                    start,
                    snapshot_end,
                    cases,
                    cycle_id,
                )
            else:
                own += await db.fetchval(
                    OWN_COUNT_NO_LEGACY,
                    record["symbol"],
                    start,
                    snapshot_end,
                    cycle_id,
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


async def copy_legacy(
    db, saved, columns, cases, through, *, venue: str = "okx", earliest=None
):
    start, _, snapshot_end = coverage(saved, through, venue=venue, earliest=earliest)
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


def unchanged(
    prior, record, cycle, cases, through, *, venue: str = "okx", earliest=None
):
    if prior is None or prior["snapshot_through"] is None:
        return False
    start, end, snapshot_end = coverage(record, through, venue=venue, earliest=earliest)
    prior_start = coverage(prior, through, venue=venue, earliest=earliest)[0]
    return (
        prior_start == start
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


async def apply_batch(
    db,
    entries,
    through,
    columns,
    old_columns,
    reference_coverage,
    *,
    venue="okx",
    earliest_by_symbol=None,
):
    own_count = reference_count = 0
    pending, reference_windows = [], []
    for record, cycle, cases in entries:
        prior = await existing_entry(db, record, cycle, cases)
        if prior is not None and prior["copied_through"] is not None:
            # Do not overwrite a cycle advanced by the hourly job between batches.
            if prior["copied_through"] > through:
                continue
        earliest = (
            earliest_by_symbol.get(record["symbol"])
            if earliest_by_symbol is not None
            else None
        )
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
        if unchanged(
            prior,
            record,
            cycle,
            new_cases,
            through,
            venue=venue,
            earliest=earliest,
        ):
            continue
        if prior is not None and cycle is not None:
            cycle.id = prior["id"]
        saved = await save_entry(db, record, cycle, new_cases, prior, venue=venue)
        if saved is None:
            continue
        previous_start = (
            coverage(prior, through, venue=venue, earliest=earliest)[0]
            if prior is not None
            else None
        )
        windows = snapshot_windows(
            saved,
            through,
            previous_start=previous_start,
            venue=venue,
            earliest=earliest,
        )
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

    if venue == "binance" and pending:
        updated_by_id = await _populate_rebound_gate(db, [s for s, _, _ in pending])
        pending = [
            (updated_by_id.get(s["id"], s), cases, prev_start)
            for s, cases, prev_start in pending
        ]

    # Shared reference intervals are copied once across all committed batches.
    # Read bounded chunks rather than materializing an entire retention window.
    copied, _ = await copy_reference_windows(
        db,
        uncovered_windows(reference_windows, reference_coverage),
        columns,
    )
    reference_count += copied
    for saved, cases, previous_start in pending:
        earliest = (
            earliest_by_symbol.get(saved["symbol"])
            if earliest_by_symbol is not None
            else None
        )
        if cases:
            own, refs = await copy_legacy(
                db,
                saved,
                old_columns,
                cases,
                through,
                venue=venue,
                earliest=earliest,
            )
            own_count += own
            reference_count += refs
        await finish_snapshot(
            db,
            saved,
            through,
            previous_start=previous_start,
            venue=venue,
            earliest=earliest,
        )
    return (
        own_count,
        reference_count,
        merged_windows([*reference_coverage, *reference_windows]),
    )


async def _populate_rebound_gate(db, cycle_rows):
    """Compute and persist causal prior_high_close + breakout_at for saved rows."""
    by_symbol = defaultdict(list)
    for row in cycle_rows:
        by_symbol[row["symbol"]].append(row)
    updated = {}
    for symbol, sym_rows in by_symbol.items():
        lo = min(r["start_at"] for r in sym_rows) - REBOUND_LOOKBACK
        hi = max(r["extreme_at"] for r in sym_rows) + HOUR
        bars = await db.fetch(HOURS_SQL, [symbol], lo, hi)
        for row in sym_rows:
            prior_hi, breakout_at = compute_rebound_gate(
                row["start_at"],
                row["extreme_at"],
                bars,
                recompute_prior=True,
            )
            if row["prior_high_close"] != prior_hi or row["breakout_at"] != breakout_at:
                row = await db.fetchrow(
                    UPDATE_REBOUND_GATE_SQL,
                    row["id"],
                    prior_hi,
                    breakout_at,
                )
            updated[row["id"]] = row
    return updated


async def backfill_rebound_gate(
    db, *, apply: bool = False, venue: str = "binance", batch_size: int = 50
):
    """One-off backfill of prior_high_close and breakout_at for Binance cycles."""
    if venue != "binance":
        raise ValueError("backfill_rebound_gate only supports venue='binance'")
    await _assert_binance_schema(db)
    began = perf_counter()
    rows = await db.fetch(
        """
        SELECT id, symbol, status, start_at, extreme_at,
               prior_high_close, breakout_at
        FROM library_cycles
        WHERE direction = 'up'
          AND status <> 'superseded'
        ORDER BY symbol, id
        """
    )
    changes = []
    open_total = 0
    open_gated_out = 0
    open_passed = 0
    open_new_listing_exempt = 0
    complete_total = 0

    for symbol, group in groupby(rows, key=lambda r: r["symbol"]):
        sym_rows = list(group)
        lo = min(r["start_at"] for r in sym_rows) - REBOUND_LOOKBACK
        hi = max(r["extreme_at"] for r in sym_rows) + HOUR
        bars = await db.fetch(HOURS_SQL, [symbol], lo, hi)
        for row in sym_rows:
            prior_hi, breakout_at = compute_rebound_gate(
                row["start_at"],
                row["extreme_at"],
                bars,
                recompute_prior=True,
            )
            if row["status"] == "open":
                open_total += 1
                if prior_hi is None:
                    open_new_listing_exempt += 1
                elif breakout_at is None:
                    open_gated_out += 1
                else:
                    open_passed += 1
            elif row["status"] == "complete":
                complete_total += 1
            if row["prior_high_close"] != prior_hi or row["breakout_at"] != breakout_at:
                changes.append((row["id"], prior_hi, breakout_at))

    if apply and changes:
        for chunk in batched(changes, batch_size):
            async with db.transaction():
                await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                await db.executemany(
                    "UPDATE library_cycles "
                    "SET prior_high_close = $2, breakout_at = $3 "
                    "WHERE id = $1",
                    chunk,
                )

    return {
        "mode": "apply" if apply else "dry-run",
        "venue": venue,
        "total": len(rows),
        "updated": len(changes),
        "open_total": open_total,
        "open_gated_out": open_gated_out,
        "open_passed": open_passed,
        "open_new_listing_exempt": open_new_listing_exempt,
        "complete_total": complete_total,
        "seconds": round(perf_counter() - began, 3),
    }


async def _assert_binance_schema(db):
    schemas = list(await db.fetchval("SELECT current_schemas(false)"))
    if not schemas or schemas[0] != "bn":
        raise RuntimeError(
            f"Binance backfill requires search_path starting with 'bn', got {schemas}"
        )


async def _clear_binance_tables(db):
    """Replace only bn.* cycle-library tables; never touch public (OKX) rows."""
    await _assert_binance_schema(db)
    deleted = {}
    async with db.transaction():
        await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
        for table in BINANCE_REPLACE_TABLES:
            if await db.fetchval("SELECT to_regclass($1) IS NOT NULL", f"bn.{table}"):
                status = await db.execute(f"DELETE FROM bn.{table}")
                deleted[table] = int(status.rsplit(" ", 1)[1])
    return deleted


async def apply_plan(
    db, plans, through, *, batch_size, venue="okx", earliest_by_symbol=None
):
    began = perf_counter()
    columns = await minute_columns(db)
    old_columns = (
        await legacy_columns(db) if any(cases for _, _, cases in plans) else ""
    )
    if venue == "binance":
        existing_ref_rows = await db.fetch(
            "SELECT symbol, status, start_at, end_at, extreme_at, snapshot_through "
            "FROM library_cycles WHERE snapshot_through IS NOT NULL"
        )
        known_earliest = dict(earliest_by_symbol or {})
        missing_syms = {
            r["symbol"] for r in existing_ref_rows if r["symbol"] not in known_earliest
        }
        if missing_syms:
            known_earliest.update(await earliest_hours(db, missing_syms))
        reference_coverage = [
            (
                coverage(
                    row,
                    row["snapshot_through"],
                    venue=venue,
                    earliest=known_earliest.get(row["symbol"]),
                )[0],
                row["snapshot_through"],
            )
            for row in existing_ref_rows
        ]
    else:
        known_earliest = earliest_by_symbol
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
            batch_kwargs = {"venue": venue}
            if venue == "binance":
                batch_kwargs["earliest_by_symbol"] = known_earliest
            new_own, new_refs, covered = await apply_batch(
                db,
                batch,
                through,
                columns,
                old_columns,
                reference_coverage,
                **batch_kwargs,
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


async def backfill(
    db,
    now,
    *,
    apply=False,
    batch_size=BATCH_SIZE,
    venue="okx",
    replace=False,
    start=None,
):
    """Plan read-only; write and release the scheduler lock after each batch."""
    if replace and venue != "binance":
        raise ValueError("replace=True is only allowed for venue='binance'")
    if venue == "binance":
        await _assert_binance_schema(db)
    through = final_minute(now)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        existing_cycles = await db.fetchval("SELECT count(*) FROM library_cycles")
        plans = await plan(
            db, floor_hour(through + MINUTE), replace=replace, start=start, venue=venue
        )
        earliest_by_symbol = (
            await earliest_hours(db, {record["symbol"] for record, _, _ in plans})
            if venue == "binance"
            else {}
        )
        counts = Counter(
            (record["direction"], record["kind"], record["status"])
            for record, _, _ in plans
        )
        if not apply:
            minutes = await estimate(
                db, plans, through, venue=venue, earliest_by_symbol=earliest_by_symbol
            )
    pre_live_count = sum(
        1
        for record, _, _ in plans
        if is_pre_live_cycle(record["start_at"], venue=venue)
    )
    result = {
        "mode": "apply" if apply else "dry-run",
        "venue": venue,
        "replace": replace,
        "start": start.isoformat() if start is not None else None,
        "existing_cycles": existing_cycles,
        "total": sum(counts.values()),
        "pre_live_count": pre_live_count,
        "live_count": sum(counts.values()) - pre_live_count,
        "counts_by_status": {
            status: sum(
                count for (_, _, state), count in counts.items() if state == status
            )
            for status in STATUS_ORDER
        },
        "counts": [
            {"direction": direction, "kind": kind, "status": status, "count": count}
            for (direction, kind, status), count in sorted(counts.items())
        ],
    }
    if apply:
        if replace:
            result["replaced_deleted"] = await _clear_binance_tables(db)
        minutes, timing = await apply_plan(
            db,
            plans,
            through,
            batch_size=batch_size,
            venue=venue,
            earliest_by_symbol=earliest_by_symbol,
        )
        result.update(minutes_copied=minutes, apply_timing=timing)
        if venue == "binance":
            result["reviews_reapplied"] = await reapply_stored_reviews(
                db, through, venue=venue
            )
            db_counts = await db.fetch(
                "SELECT status, count(*) AS cnt FROM library_cycles "
                "WHERE direction='up' GROUP BY status"
            )
            by_status = {row["status"]: int(row["cnt"]) for row in db_counts}
            result["counts_by_status"] = {
                status: by_status.get(status, 0) for status in STATUS_ORDER
            }
    else:
        result["minutes_to_copy"] = minutes
        result["preview"] = [
            {
                "symbol": record["symbol"],
                "status": record["status"],
                "start_at": record["start_at"].isoformat(),
                "start_price": record["start_price"],
                "trigger_at": record["trigger_at"].isoformat(),
                "extreme_at": record["extreme_at"].isoformat(),
                "extreme_price": record["extreme_price"],
                "end_at": (
                    record["end_at"].isoformat()
                    if record["end_at"] is not None
                    else None
                ),
                "pre_live": is_pre_live_cycle(record["start_at"], venue=venue),
            }
            for record, _, _ in plans[:25]
        ]
        reviewed_eligible: set[tuple[str, datetime]] = set()
        if venue == "binance":
            rev_rows = await db.fetch(
                "SELECT DISTINCT ON (symbol, trigger_at) symbol, trigger_at, verdict "
                "FROM library_cycle_reviews WHERE applied IS TRUE "
                "ORDER BY symbol, trigger_at, id DESC"
            )
            reviewed_eligible = {
                (r["symbol"], r["trigger_at"])
                for r in rev_rows
                if r["verdict"] in ("keep", "adjust")
            }
        complete = sum(
            1
            for record, _, _ in plans
            if record["status"] == "complete"
            and not is_pre_live_cycle(record["start_at"], venue=venue)
            and (
                venue != "binance"
                or (
                    (record["symbol"], record["trigger_at"]) in reviewed_eligible
                    and record["end_at"] is not None
                    and through
                    >= case_window(
                        record["start_at"],
                        record["end_at"],
                        earliest=earliest_by_symbol.get(record["symbol"]),
                    )[1]
                )
            )
        )
        result["analysis_estimate"] = {
            "maximum_new_jobs": complete,
            "input_tokens_assumed_per_job": 3000,
            "output_tokens_assumed_per_job": 1000,
            "estimated_usd": round(
                complete * (3000 * 0.30 + 1000 * 0.60) / 1_000_000, 4
            ),
            "assumed_usd_per_million_input_tokens": 0.30,
            "assumed_usd_per_million_output_tokens": 0.60,
        }
    return result


def parse_symbols(raw: str | None) -> list[str] | None:
    """Parse comma-separated symbol list preserving order without duplicates."""
    if raw is None:
        return None
    symbols: list[str] = []
    seen: set[str] = set()
    for part in raw.split(","):
        sym = part.strip()
        if not sym:
            continue
        if sym not in seen:
            seen.add(sym)
            symbols.append(sym)
    if not symbols:
        raise ValueError("at least one symbol is required for --symbols")
    return symbols


def _cycle_key(item):
    if isinstance(item, Mapping):
        return (
            item["trigger_at"],
            item["start_at"],
            item["extreme_at"],
            item["end_at"],
        )
    return (item.trigger_at, item.start_at, item.extreme_at, item.end_at)


def _decode_json_map(value) -> dict | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return dict(value) if isinstance(value, Mapping) else None


def _parse_bound_ts(value, fallback):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return _parse_iso_utc(value)
    return fallback


def _bounds_triple(bounds: Mapping | None) -> tuple | None:
    if not bounds or not bounds.get("start_at") or not bounds.get("extreme_at"):
        return None
    start_at = _parse_bound_ts(bounds.get("start_at"), None)
    extreme_at = _parse_bound_ts(bounds.get("extreme_at"), None)
    end_at = _parse_bound_ts(bounds.get("end_at"), None) if "end_at" in bounds else None
    if start_at is None or extreme_at is None:
        return None
    return (start_at, extreme_at, end_at)


def _stored_detector_key(row: Mapping, reviews: Sequence[Mapping] = ()) -> tuple:
    """Return raw detector (trigger_at, start_at, extreme_at, end_at) for a stored row.

    When the row has applied review(s), use old_bounds of its earliest applied review
    (walking back any contiguous prior adjust chain superseded by re-review) instead
    of the current reviewed/adjusted bounds.
    """
    applied_reviews = [r for r in reviews if r.get("applied")]
    if applied_reviews:
        applied_reviews.sort(key=lambda r: int(r["id"]))
        earliest_applied = next(
            (r for r in applied_reviews if _decode_json_map(r.get("old_bounds"))),
            None,
        )
        if earliest_applied is not None:
            cur_old = _decode_json_map(earliest_applied.get("old_bounds"))
            cur_id = int(earliest_applied["id"])
            prior_adjusts = sorted(
                (
                    r
                    for r in reviews
                    if int(r["id"]) < cur_id and r.get("verdict") == "adjust"
                ),
                key=lambda r: int(r["id"]),
                reverse=True,
            )
            for prev in prior_adjusts:
                prev_new = _decode_json_map(prev.get("new_bounds"))
                prev_old = _decode_json_map(prev.get("old_bounds"))
                if (
                    prev_new is not None
                    and prev_old is not None
                    and _bounds_triple(prev_new) is not None
                    and _bounds_triple(prev_new) == _bounds_triple(cur_old)
                ):
                    cur_old = prev_old
            if cur_old is not None:
                start_at = (
                    _parse_bound_ts(cur_old.get("start_at"), row["start_at"])
                    if "start_at" in cur_old
                    else row["start_at"]
                )
                extreme_at = (
                    _parse_bound_ts(cur_old.get("extreme_at"), row["extreme_at"])
                    if "extreme_at" in cur_old
                    else row["extreme_at"]
                )
                end_at = (
                    _parse_bound_ts(cur_old.get("end_at"), row["end_at"])
                    if "end_at" in cur_old
                    else row["end_at"]
                )
                return (row["trigger_at"], start_at, extreme_at, end_at)
    return _cycle_key(row)


def _cycle_summary(item) -> dict:
    if isinstance(item, Mapping):
        return {
            "id": int(item["id"]) if item.get("id") is not None else None,
            "symbol": item["symbol"],
            "status": item["status"],
            "start_at": item["start_at"].isoformat(),
            "start_price": float(item["start_price"]),
            "trigger_at": item["trigger_at"].isoformat(),
            "extreme_at": item["extreme_at"].isoformat(),
            "extreme_price": float(item["extreme_price"]),
            "end_at": (
                item["end_at"].isoformat() if item["end_at"] is not None else None
            ),
            "end_reason": item.get("end_reason"),
        }
    return {
        "id": item.id,
        "symbol": item.symbol,
        "status": item.status,
        "start_at": item.start_at.isoformat(),
        "start_price": float(item.start_price),
        "trigger_at": item.trigger_at.isoformat(),
        "extreme_at": item.extreme_at.isoformat(),
        "extreme_price": float(item.extreme_price),
        "end_at": item.end_at.isoformat() if item.end_at is not None else None,
        "end_reason": item.end_reason,
    }


async def redetect_symbols(
    db,
    now,
    symbols: Sequence[str],
    *,
    apply: bool = False,
    venue: str = "binance",
    start=None,
) -> dict:
    """Targeted Binance re-detection for specific symbols, superseding changed rows.

    A new cycle with identical (trigger_at, start_at, extreme_at, end_at) keeps its
    existing row id, reviews, and feedback. Any changed/removed old row is marked
    status='superseded' (not deleted) and new rows are inserted with minute copies,
    rebound gate, and profile. Does NOT reapply stored reviews to changed cycles.
    """
    if venue != "binance":
        raise ValueError("redetect_symbols is only allowed for venue='binance'")
    await _assert_binance_schema(db)
    symbol_list = list(dict.fromkeys(s.strip() for s in symbols if s.strip()))
    if not symbol_list:
        raise ValueError("at least one symbol is required")

    began = perf_counter()
    through = final_minute(now)
    end = floor_hour(through + MINUTE)

    per_symbol_plans = []
    async with db.transaction(isolation="repeatable_read", readonly=True):
        oldest = await db.fetchval("SELECT min(hour) FROM feature_hourly")
        read_from = (
            max(oldest, start - BASE_HOURS * HOUR)
            if (oldest is not None and start is not None)
            else oldest
        )
        for sym in symbol_list:
            old_rows = [
                dict(r)
                for r in await db.fetch(
                    "SELECT * FROM library_cycles "
                    "WHERE symbol = $1 AND direction = 'up' "
                    "AND 'detector' = ANY(sources) "
                    "AND status <> 'superseded' "
                    "ORDER BY trigger_at, id",
                    sym,
                )
            ]
            detected = []
            if read_from is not None:
                hours = await db.fetch(HOURS_SQL, [sym], read_from, end)
                detected = list(
                    detect(
                        sym,
                        hours,
                        start=start,
                        use_base_trigger=False,
                        rt_tail=ROUND_TRIP_TAIL,
                        split_on_new_high=True,
                    )
                )
            reviews_by_cycle: dict[int, list[dict]] = defaultdict(list)
            if old_rows and await db.fetchval(
                "SELECT to_regclass('library_cycle_reviews') IS NOT NULL"
            ):
                rev_rows = await db.fetch(
                    "SELECT id, cycle_id, verdict, applied, old_bounds, new_bounds "
                    "FROM library_cycle_reviews "
                    "WHERE cycle_id = ANY($1::bigint[]) "
                    "ORDER BY id ASC",
                    [int(r["id"]) for r in old_rows],
                )
                for rev in rev_rows:
                    reviews_by_cycle[int(rev["cycle_id"])].append(dict(rev))

            existing_by_key: dict[tuple, deque[dict]] = defaultdict(deque)
            for row in old_rows:
                revs = reviews_by_cycle.get(int(row["id"]), ())
                existing_by_key[_stored_detector_key(row, revs)].append(row)

            kept_rows = []
            new_to_insert = []
            for cycle in detected:
                bucket = existing_by_key.get(_cycle_key(cycle))
                if bucket:
                    kept_rows.append(bucket.popleft())
                else:
                    new_to_insert.append(cycle)

            old_to_supersede = sorted(
                (row for bucket in existing_by_key.values() for row in bucket),
                key=lambda r: (r["trigger_at"], r["id"]),
            )
            per_symbol_plans.append(
                {
                    "symbol": sym,
                    "old_rows": old_rows,
                    "detected": detected,
                    "kept_rows": kept_rows,
                    "old_to_supersede": old_to_supersede,
                    "new_to_insert": new_to_insert,
                }
            )

    own_copied = 0
    refs_copied = 0
    per_symbol_report = []

    if apply:
        columns = await minute_columns(db)
        earliest_by_symbol = await earliest_hours(db, symbol_list)
        existing_ref_rows = await db.fetch(
            "SELECT symbol, status, start_at, end_at, extreme_at, snapshot_through "
            "FROM library_cycles WHERE snapshot_through IS NOT NULL"
        )
        known_earliest = dict(earliest_by_symbol)
        missing_syms = {
            r["symbol"] for r in existing_ref_rows if r["symbol"] not in known_earliest
        }
        if missing_syms:
            known_earliest.update(await earliest_hours(db, missing_syms))
        reference_coverage = merged_windows(
            [
                (
                    coverage(
                        row,
                        row["snapshot_through"],
                        venue=venue,
                        earliest=known_earliest.get(row["symbol"]),
                    )[0],
                    row["snapshot_through"],
                )
                for row in existing_ref_rows
            ]
        )

        for sym_plan in per_symbol_plans:
            sym = sym_plan["symbol"]
            to_supersede = sym_plan["old_to_supersede"]
            to_insert = sym_plan["new_to_insert"]
            superseded_ids: list[int] = []
            inserted_ids: list[int] = []

            if to_supersede or to_insert:
                async with db.transaction():
                    await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                    for old_row in to_supersede:
                        await supersede_cycle(
                            db,
                            int(old_row["id"]),
                            reason="superseded by re-detection",
                            now=now,
                        )
                        superseded_ids.append(int(old_row["id"]))

                    saved_rows = []
                    for cycle in to_insert:
                        cycle.id = None
                        saved = await save(db, cycle, venue=venue)
                        if saved is not None:
                            saved_rows.append(saved)

                    if saved_rows:
                        updated_by_id = await _populate_rebound_gate(db, saved_rows)
                        saved_rows = [updated_by_id.get(s["id"], s) for s in saved_rows]
                        earliest = known_earliest.get(sym)
                        ref_windows = []
                        for saved in saved_rows:
                            inserted_ids.append(int(saved["id"]))
                            windows = snapshot_windows(
                                saved,
                                through,
                                venue=venue,
                                earliest=earliest,
                            )
                            ref_windows.extend(windows)
                            if saved["symbol"] not in REFERENCES and windows:
                                own, _ = await copy_minutes(
                                    db,
                                    [
                                        (saved["id"], saved["symbol"], lo, hi)
                                        for lo, hi in windows
                                    ],
                                    columns,
                                    references=False,
                                )
                                own_copied += own
                        if ref_windows:
                            copied, _ = await copy_reference_windows(
                                db,
                                uncovered_windows(ref_windows, reference_coverage),
                                columns,
                            )
                            refs_copied += copied
                            reference_coverage = merged_windows(
                                [*reference_coverage, *ref_windows]
                            )
                        for saved in saved_rows:
                            open_profile = (
                                saved["status"] == "open"
                                and saved["top_at"] >= through - 7 * DAY
                                and not is_rebound_gated_out(saved, venue=venue)
                            )
                            await finish_snapshot(
                                db,
                                saved,
                                through,
                                open_profile=open_profile,
                                venue=venue,
                                earliest=earliest,
                            )

            per_symbol_report.append(
                {
                    "symbol": sym,
                    "changed": bool(to_supersede or to_insert),
                    "kept": [_cycle_summary(r) for r in sym_plan["kept_rows"]],
                    "old_to_supersede": [_cycle_summary(r) for r in to_supersede],
                    "new_to_insert": [_cycle_summary(c) for c in to_insert],
                    "superseded_ids": superseded_ids,
                    "inserted_ids": inserted_ids,
                }
            )
    else:
        for sym_plan in per_symbol_plans:
            to_supersede = sym_plan["old_to_supersede"]
            to_insert = sym_plan["new_to_insert"]
            per_symbol_report.append(
                {
                    "symbol": sym_plan["symbol"],
                    "changed": bool(to_supersede or to_insert),
                    "kept": [_cycle_summary(r) for r in sym_plan["kept_rows"]],
                    "old_to_supersede": [_cycle_summary(r) for r in to_supersede],
                    "new_to_insert": [_cycle_summary(c) for c in to_insert],
                }
            )

    db_counts = await db.fetch(
        "SELECT status, count(*) AS cnt FROM library_cycles "
        "WHERE direction='up' GROUP BY status"
    )
    by_status = {row["status"]: int(row["cnt"]) for row in db_counts}

    return {
        "mode": "apply" if apply else "dry-run",
        "venue": venue,
        "start": start.isoformat() if start is not None else None,
        "symbols": symbol_list,
        "totals": {
            "kept": sum(len(s["kept"]) for s in per_symbol_report),
            "superseded": sum(len(s["old_to_supersede"]) for s in per_symbol_report),
            "inserted": sum(len(s["new_to_insert"]) for s in per_symbol_report),
            "changed_symbols": sum(1 for s in per_symbol_report if s["changed"]),
        },
        "per_symbol": per_symbol_report,
        "counts_by_status": {
            status: by_status.get(status, 0) for status in STATUS_ORDER
        },
        **(
            {
                "minutes_copied": {
                    "cycle_symbol_rows": own_copied,
                    "shared_reference_rows": refs_copied,
                    "total_rows": own_copied + refs_copied,
                }
            }
            if apply
            else {}
        ),
        "seconds": round(perf_counter() - began, 3),
    }


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="persist the backfill")
    parser.add_argument(
        "--venue",
        choices=("okx", "binance"),
        default="okx",
        help="target venue schema (okx=public, binance=bn)",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        default=None,
        help="replace bn.* cycles before rebuilding (default on --venue binance; "
        "forbidden on --venue okx). Pause the api scheduler (or set "
        "M2_SCHEDULER_ENABLED=false) while --replace runs.",
    )
    parser.add_argument(
        "--no-replace",
        action="store_false",
        dest="replace",
        help="disable replace mode on --venue binance",
    )
    parser.add_argument(
        "--start",
        default=None,
        help="UTC ISO start for cycle replay (defaults to 2026-11-05T00:00:00Z on "
        "binance, oldest available hour on okx)",
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="comma-separated Binance symbols for targeted re-detection "
        "(supersedes changed rows and keeps identical rows; dry-run unless --apply)",
    )
    parser.add_argument(
        "--backfill-rebound-gate",
        action="store_true",
        help="backfill prior_high_close and breakout_at on existing Binance "
        "library_cycles without rebuilding cycles (dry-run unless --apply)",
    )
    args = parser.parse_args(argv)
    if args.backfill_rebound_gate:
        if args.venue != "binance":
            parser.error("--backfill-rebound-gate is only allowed with --venue binance")
        if args.symbols is not None:
            parser.error("--backfill-rebound-gate cannot be combined with --symbols")
        args.replace = False
        args.start_dt = None
        args.symbol_list = None
        return args
    if args.symbols is not None:
        if args.venue != "binance":
            parser.error("--symbols is only allowed with --venue binance")
        if args.replace is True:
            parser.error("--symbols cannot be combined with --replace")
        try:
            args.symbol_list = parse_symbols(args.symbols)
        except ValueError as exc:
            parser.error(str(exc))
        args.replace = False
    else:
        args.symbol_list = None
    if args.replace is None:
        args.replace = args.venue == "binance"
    if args.replace and args.venue != "binance":
        parser.error("--replace is only allowed with --venue binance")
    if args.start is not None:
        args.start_dt = _parse_iso_utc(args.start)
    elif args.venue == "binance":
        args.start_dt = BINANCE_DEFAULT_START
    else:
        args.start_dt = None
    return args


async def main(argv=None):
    args = arguments(argv)
    server_settings = {"application_name": f"cycles_backfill_{args.venue}"}
    if args.venue == "binance":
        server_settings["search_path"] = "bn,public"
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"], server_settings=server_settings
    )
    try:
        if args.backfill_rebound_gate:
            payload = await backfill_rebound_gate(
                db, apply=args.apply, venue=args.venue
            )
        elif args.symbol_list is not None:
            payload = await redetect_symbols(
                db,
                datetime.now(timezone.utc),
                args.symbol_list,
                apply=args.apply,
                venue=args.venue,
                start=args.start_dt,
            )
        else:
            payload = await backfill(
                db,
                datetime.now(timezone.utc),
                apply=args.apply,
                venue=args.venue,
                replace=args.replace,
                start=args.start_dt,
            )
        print(json.dumps(payload, indent=2))
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())

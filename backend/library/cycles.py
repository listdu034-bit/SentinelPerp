"""Persist directional cycles and maintain permanent snapshots of final minutes."""

import json
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from itertools import batched, chain, groupby
from time import perf_counter

from backend.binance.features import LIVE_HOURLY_START, is_pre_live_cycle
from backend.features.hourly import CYCLE_HISTORY_SQL, HOUR, floor_hour
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.library.cycle_detector import BASE_HOURS, DAY, Cycle, detect, ready_before
from backend.library.cycle_matches import record_matches
from backend.library.cycle_profiles import REFERENCES, profile
from backend.library.fall_labels import compute_and_store_fall_label
from backend.library.st_labels import compute_and_store_st_labels

LOCK = 420223
MINUTE = timedelta(minutes=1)
SNAPSHOT_TAIL = 48 * HOUR
FIELDS = tuple(field.name for field in fields(Cycle) if field.name != "id")
VALUE_COLUMNS = (
    *FIELDS,
    "kind",
    "status",
    "move_pct",
    "fall_pct",
    "hours_up",
    "hours_down",
)
NAMES = ", ".join(VALUE_COLUMNS)
BINDINGS = ", ".join(f"${index}" for index in range(1, len(VALUE_COLUMNS) + 1))
UPDATE = ", ".join(f"{col}=EXCLUDED.{col}" for col in VALUE_COLUMNS)
UPSERT = f"""
INSERT INTO library_cycles ({NAMES}, sources)
VALUES ({BINDINGS}, ARRAY['detector'])
ON CONFLICT (symbol, direction, trigger_at) WHERE 'detector' = ANY(sources)
DO UPDATE SET {UPDATE}, updated_at=now()
RETURNING *
"""
UPDATE_CYCLE = f"""
UPDATE library_cycles SET ({NAMES}) = ({BINDINGS}), updated_at=now()
WHERE id=${len(VALUE_COLUMNS) + 1}
RETURNING *
"""
HOURS_SQL = """
SELECT symbol, hour, close, high, low FROM feature_hourly
WHERE symbol=ANY($1::text[]) AND hour >= $2 AND hour < $3
ORDER BY symbol, hour
"""


def final_minute(now):
    return (now - FEATURE_FINAL_DELAY).replace(second=0, microsecond=0)


def coverage(cycle, through):
    start = cycle["start_at"] - DAY
    end = min(cycle["end_at"] or through, through)
    return start, end, min(end, cycle["extreme_at"] + SNAPSHOT_TAIL)


def merged_windows(windows):
    """Coalesce intersecting minute windows before reading the reference series."""
    merged = []
    for start, end in sorted(windows):
        if start > end:
            continue
        if merged and start <= merged[-1][1] + MINUTE:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


# Ordinary appends share one time-major scan per two-hour slice. The
# materialized source prevents the planner from doing a heap read per cycle.
COPY_BATCH_WINDOW = 2 * HOUR


def snapshot_windows(cycle, through, *, previous_start=None):
    start, _, end = coverage(cycle, through)
    if start > end:
        return []
    cursor = cycle["snapshot_through"]
    if cursor is None:
        return [(start, end)]
    windows = []
    if previous_start is not None and start < previous_start:
        windows.append((start, min(end, previous_start - MINUTE)))
    if end > cursor:
        windows.append((max(start, cursor + MINUTE), end))
    return merged_windows(windows)


def _project_columns(columns, alias):
    return ", ".join(f"{alias}.{column}" for column in columns)


async def copy_minutes(db, windows, columns, *, time_major=False, references=True):
    """Copy both destinations from one market read and return inserted counts."""
    if not windows:
        return (0, 0)
    ids, symbols, starts, ends = zip(*windows, strict=True)
    target_symbols = sorted(set(symbols).union(REFERENCES if references else ()))
    names = ", ".join(columns)
    selected = _project_columns(columns, "m")
    # The live append path should use the time index even when the batch
    # contains a small number of symbols. Backfills can use the symbol index.
    predicate = (
        "array_position($7::text[], m.symbol) IS NOT NULL"
        if time_major
        else "m.symbol=ANY($7::text[])"
    )
    row = await db.fetchrow(
        f"""
        WITH windows AS MATERIALIZED (
            SELECT * FROM unnest($1::bigint[], $2::text[],
                                 $3::timestamptz[], $4::timestamptz[])
            AS w(id, symbol, lo, hi)
        ), source AS MATERIALIZED (
            SELECT {selected}
            FROM market_features_1m m
            WHERE m.time BETWEEN $5 AND $6 AND m.is_final IS TRUE AND {predicate}
        ), own AS (
            INSERT INTO library_cycle_minutes (cycle_id, {names})
            SELECT w.id, {selected}
            FROM source m JOIN windows w ON w.symbol=m.symbol
                AND m.time BETWEEN w.lo AND w.hi
            WHERE w.id IS NOT NULL AND NOT (m.symbol=ANY($8::text[]))
            ON CONFLICT DO NOTHING RETURNING 1
        ), refs AS (
            INSERT INTO library_reference_minutes ({names})
            SELECT {selected} FROM source m
            WHERE $9::bool AND m.symbol=ANY($8::text[])
              AND EXISTS (SELECT FROM windows w WHERE m.time BETWEEN w.lo AND w.hi)
            ON CONFLICT DO NOTHING RETURNING 1
        )
        SELECT (SELECT count(*) FROM own) AS own, (SELECT count(*) FROM refs) AS refs
        """,
        ids,
        symbols,
        starts,
        ends,
        min(starts),
        max(ends),
        target_symbols,
        REFERENCES,
        references,
    )
    return row["own"], row["refs"]


async def copy_reference_windows(db, windows, columns):
    rows = statements = 0
    for start, end in merged_windows(windows):
        while start <= end:
            stop = min(end, start + DAY - MINUTE)
            _, copied = await copy_minutes(
                db, [(None, REFERENCES[0], start, stop)], columns
            )
            rows += copied
            statements += 1
            start = stop + MINUTE
    return rows, statements


async def append_snapshots(db, cycles, columns, through):
    now_start = through - COPY_BATCH_WINDOW + MINUTE
    recent, historical_refs = [], []
    statements = 0
    for cycle in cycles:
        for start, end in snapshot_windows(cycle, through):
            # New cycles, missed jobs, and an expanding extreme can need
            # older minutes. Read that prefix once, separately from the hot scan.
            if start < now_start:
                stop = min(end, now_start - MINUTE)
                historical_refs.append((start, stop))
                if cycle["symbol"] not in REFERENCES:
                    await copy_minutes(
                        db,
                        [(cycle["id"], cycle["symbol"], start, stop)],
                        columns,
                        references=False,
                    )
                    statements += 1
            if end >= now_start:
                recent.append(
                    (cycle["id"], cycle["symbol"], max(start, now_start), end)
                )
    _, ref_statements = await copy_reference_windows(db, historical_refs, columns)
    if recent:
        await copy_minutes(db, recent, columns, time_major=True)
        statements += 1
    return statements + ref_statements


async def save(db, cycle):
    values = tuple(getattr(cycle, column) for column in VALUE_COLUMNS)
    if cycle.id is not None:
        return await db.fetchrow(UPDATE_CYCLE, *values, cycle.id)
    return await db.fetchrow(UPSERT, *values)


async def finish_snapshot(
    db, cycle, through, *, previous_start=None, open_profile=False, venue: str = "okx"
):
    start, end, snapshot_end = coverage(cycle, through)
    own_reference = cycle["symbol"] in REFERENCES
    cursor = cycle["snapshot_through"]
    if not own_reference and cursor is not None:
        if snapshot_end < cursor:
            await db.execute(
                "DELETE FROM library_cycle_minutes WHERE cycle_id=$1 AND symbol=$2 "
                "AND time > $3",
                cycle["id"],
                cycle["symbol"],
                snapshot_end,
            )
        if previous_start is not None and start > previous_start:
            await db.execute(
                "DELETE FROM library_cycle_minutes WHERE cycle_id=$1 AND symbol=$2 "
                "AND time < $3",
                cycle["id"],
                cycle["symbol"],
                start,
            )
    if own_reference:
        has_minutes = await db.fetchval(
            "SELECT EXISTS(SELECT FROM library_reference_minutes "
            "WHERE symbol=$1 AND time BETWEEN $2 AND $3)",
            cycle["symbol"],
            start,
            snapshot_end,
        )
    else:
        has_minutes = await db.fetchval(
            "SELECT EXISTS(SELECT FROM library_cycle_minutes "
            "WHERE cycle_id=$1 AND symbol=$2)",
            cycle["id"],
            cycle["symbol"],
        )
    payload = cycle["profile"] if cycle["status"] == "open" else None
    if cycle["status"] == "complete":
        await db.execute(
            CYCLE_HISTORY_SQL,
            cycle["start_at"] - 7 * DAY,
            cycle["start_at"],
            cycle["symbol"],
        )
    profile_seconds = 0.0
    if open_profile or cycle["status"] == "complete":
        began = perf_counter()
        payload = json.dumps(await profile(db, cycle), allow_nan=False)
    await db.execute(
        """UPDATE library_cycles SET profile=$2, minutes_missing=$3, copied_through=$4,
           snapshot_through=$5, updated_at=now()
           WHERE id=$1 AND (profile, minutes_missing, copied_through, snapshot_through)
               IS DISTINCT FROM
               ($2::jsonb, $3::bool, $4::timestamptz, $5::timestamptz)""",
        cycle["id"],
        payload,
        not has_minutes,
        end,
        snapshot_end,
    )
    if open_profile:
        profile_seconds = perf_counter() - began
    if cycle["status"] == "complete":
        if not is_pre_live_cycle(cycle["start_at"], venue=venue):
            if dict(cycle).get("fall_type") is None:
                await compute_and_store_fall_label(db, cycle, venue=venue)
            if dict(cycle).get("st_type_basis") is None:
                await compute_and_store_st_labels(db, cycle, venue=venue)
        await db.execute(
            "INSERT INTO library_cycle_analyses (cycle_id) VALUES ($1) "
            "ON CONFLICT (cycle_id) DO NOTHING",
            cycle["id"],
        )
    return profile_seconds


async def feature_columns(db, table):
    return await db.fetch(
        "SELECT attname, quote_ident(attname) AS ident FROM pg_attribute "
        "WHERE attrelid=$1::text::regclass AND attnum>0 AND NOT attisdropped "
        "ORDER BY attnum",
        table,
    )


async def minute_columns(db):
    return [
        column["ident"] for column in await feature_columns(db, "market_features_1m")
    ]


async def run(db, now, *, venue: str = "okx"):
    """Run under the scheduler's transaction lock."""
    began = perf_counter()
    min_trigger_at = LIVE_HOURLY_START if venue == "binance" else None
    through = final_minute(now)
    end = floor_hour(through + MINUTE)
    start = end - 48 * HOUR
    names = await db.fetch(
        "SELECT DISTINCT symbol FROM feature_hourly WHERE hour >= $1 AND hour < $2",
        start,
        end,
    )
    stored = await db.fetch(
        "SELECT * FROM library_cycles WHERE direction='up' AND "
        "(status='open' OR (coalesce(evaluated_at,end_at) >= $1 "
        "AND end_reason <> 'unverified')) ORDER BY trigger_at, id",
        start,
    )
    existing = {}
    pending = {}
    changed = set()
    for row in stored:
        if min_trigger_at is not None and row["trigger_at"] < min_trigger_at:
            continue
        existing.setdefault(row["symbol"], []).append(
            Cycle(**{key: row[key] for key in (*FIELDS, "id")})
        )
        if row["status"] == "open":
            pending[row["id"]] = row

    start = min(
        [
            start,
            *(
                row["evaluated_at"] + HOUR
                for row in pending.values()
                if row["evaluated_at"] is not None
            ),
        ]
    )
    read_start = start - BASE_HOURS * HOUR - 7 * DAY
    complete_from = read_start + BASE_HOURS * HOUR
    for batch in batched(sorted({row["symbol"] for row in names}), 30):
        data = await db.fetch(HOURS_SQL, batch, read_start, end)
        for symbol, group in groupby(data, key=lambda row: row["symbol"]):
            rows = list(group)
            complete = complete_from
            # A long outage can put the previous ready observation outside the
            # warm-up. Read older history only for symbols missing a comparator.
            if not ready_before(rows, start, complete_from):
                older = await db.fetch(
                    HOURS_SQL,
                    [symbol],
                    datetime.min.replace(tzinfo=timezone.utc),
                    read_start,
                )
                rows = chain(older, rows)
                complete = None
            for cycle in detect(
                symbol,
                rows,
                start=start,
                existing=existing.get(symbol, ()),
                complete_from=complete,
                use_base_trigger=(venue != "binance"),
            ):
                if min_trigger_at is not None and cycle.trigger_at < min_trigger_at:
                    continue
                prior = pending.get(cycle.id)
                if prior is not None and prior["evaluated_at"] == cycle.evaluated_at:
                    continue
                saved = await save(db, cycle)
                pending[saved["id"]] = saved
                changed.add(saved["id"])

    columns = await minute_columns(db)
    copy_statements = await append_snapshots(db, pending.values(), columns, through)
    open_ids = []
    open_profile_seconds = 0.0
    for cycle in pending.values():
        open_profile = (
            cycle["id"] in changed
            and cycle["status"] == "open"
            and cycle["top_at"] >= through - 7 * DAY
        )
        seconds = await finish_snapshot(
            db, cycle, through, open_profile=open_profile, venue=venue
        )
        if open_profile:
            if not is_pre_live_cycle(cycle["start_at"], venue=venue):
                open_ids.append(cycle["id"])
            open_profile_seconds += seconds
    matching_began = perf_counter()
    if venue == "binance":
        await record_matches(db, open_ids, end - HOUR, venue=venue)
    else:
        await record_matches(db, open_ids, end - HOUR)
    return {
        "symbols": len(names),
        "cycles": len(pending),
        "copy_statements": copy_statements,
        "open_profiles": len(open_ids),
        "open_profile_seconds": open_profile_seconds,
        "match_seconds": perf_counter() - matching_began,
        "seconds": perf_counter() - began,
    }

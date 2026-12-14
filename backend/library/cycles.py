"""Persist directional cycles and maintain permanent snapshots of final minutes."""

import json
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from itertools import batched, chain, groupby
from time import perf_counter

from backend.features.hourly import HOUR, floor_hour
from backend.library.cases import MINUTE, feature_columns
from backend.library.cycle_detector import BASE_HOURS, DAY, Cycle, detect, ready_before
from backend.library.cycle_profiles import REFERENCES, profile

LOCK = 420223
FINAL_DELAY = timedelta(minutes=6)
SNAPSHOT_TAIL = 48 * HOUR
FIELDS = tuple(field.name for field in fields(Cycle) if field.name != "id")
VALUE_COLUMNS = (*FIELDS, "kind", "status", "move_pct")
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
LINK_SQL = """
SELECT id FROM library_cycles
WHERE symbol=$1 AND direction<>$2 AND linked_cycle_id IS NULL
  AND 'detector' = ANY(sources)
  AND start_at <= coalesce($5, 'infinity'::timestamptz)
  AND (end_at IS NULL OR end_at >= $3)
  AND (trigger_at, id) < ($4, $6)
ORDER BY trigger_at DESC, id DESC LIMIT 1
"""


def final_minute(now):
    return (now - FINAL_DELAY).replace(second=0, microsecond=0)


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


async def copy_references(db, cycles, columns, through, *, full=False):
    windows = []
    for cycle in cycles:
        start, end, _ = coverage(cycle, through)
        if not full and cycle["copied_through"] is not None:
            start = max(start, cycle["copied_through"] + MINUTE)
        windows.append((start, end))
    for start, end in merged_windows(windows):
        await db.execute(
            f"INSERT INTO library_reference_minutes ({columns}) "
            f"SELECT {columns} FROM market_features_1m "
            "WHERE symbol=ANY($1::text[]) AND time >= $2 AND time <= $3 "
            "AND is_final IS TRUE ON CONFLICT DO NOTHING",
            REFERENCES,
            start,
            end,
        )


async def save(db, cycle):
    values = tuple(getattr(cycle, column) for column in VALUE_COLUMNS)
    if cycle.id is not None:
        return await db.fetchrow(UPDATE_CYCLE, *values, cycle.id)
    return await db.fetchrow(UPSERT, *values)


async def link(db, cycles):
    for cycle in sorted(cycles, key=lambda row: (row["trigger_at"], row["id"])):
        if (
            await db.fetchval(
                "SELECT linked_cycle_id FROM library_cycles WHERE id=$1", cycle["id"]
            )
            is not None
        ):
            continue
        other = await db.fetchval(
            LINK_SQL,
            cycle["symbol"],
            cycle["direction"],
            cycle["start_at"],
            cycle["trigger_at"],
            cycle["end_at"],
            cycle["id"],
        )
        if other is not None:
            await db.execute(
                "UPDATE library_cycles SET linked_cycle_id=CASE WHEN id=$1 THEN $2 "
                "ELSE $1 END, updated_at=now() WHERE id IN ($1, $2)",
                cycle["id"],
                other,
            )


async def snapshot(db, cycle, columns, through, *, full=False, refresh=True):
    start, end, snapshot_end = coverage(cycle, through)
    copy_start = start
    if not full and cycle["snapshot_through"] is not None:
        copy_start = max(start, cycle["snapshot_through"] + MINUTE)
    own_reference = cycle["symbol"] in REFERENCES
    if not own_reference and copy_start <= snapshot_end:
        await db.execute(
            f"INSERT INTO library_cycle_minutes (cycle_id, {columns}) "
            f"SELECT $1, {columns} FROM market_features_1m "
            "WHERE symbol=$2 AND time >= $3 AND time <= $4 "
            "AND is_final IS TRUE ON CONFLICT DO NOTHING",
            cycle["id"],
            cycle["symbol"],
            copy_start,
            snapshot_end,
        )
    await db.execute(
        "DELETE FROM library_cycle_minutes WHERE cycle_id=$1 "
        "AND (time < $2 OR time > $3)",
        cycle["id"],
        start,
        snapshot_end,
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
    metrics = await profile(db, cycle, end) if refresh else None
    # A closed profile can outlive its source retention. Preserve it on retry.
    payload = (
        json.dumps(metrics, allow_nan=False)
        if metrics is not None
        else cycle["profile"]
    )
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


async def minute_columns(db):
    return ", ".join(
        column["ident"] for column in await feature_columns(db, "market_features_1m")
    )


async def run(db, now):
    """Run under the scheduler's transaction lock."""
    began = perf_counter()
    through = final_minute(now)
    end = floor_hour(through + MINUTE)
    start = end - 48 * HOUR
    names = await db.fetch(
        "SELECT DISTINCT symbol FROM feature_hourly WHERE hour >= $1 AND hour < $2",
        start,
        end,
    )
    stored = await db.fetch(
        "SELECT * FROM library_cycles WHERE status='open' OR "
        "(end_at >= $1 AND 'detector' = ANY(sources)) ORDER BY trigger_at, id",
        start,
    )
    existing = {}
    pending = {}
    for row in stored:
        existing.setdefault(row["symbol"], []).append(
            Cycle(**{key: row[key] for key in (*FIELDS, "id")})
        )
        if row["status"] == "open":
            pending[row["id"]] = row

    new = []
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
            ):
                prior = pending.get(cycle.id)
                if prior is not None and prior["evaluated_at"] == cycle.evaluated_at:
                    continue
                saved = await save(db, cycle)
                pending[saved["id"]] = saved
                if cycle.id is None:
                    new.append(saved)

    await link(db, new)
    columns = await minute_columns(db)
    await copy_references(db, pending.values(), columns, through)
    for cycle in pending.values():
        await snapshot(db, cycle, columns, through)
    return {
        "symbols": len(names),
        "cycles": len(pending),
        "seconds": perf_counter() - began,
    }

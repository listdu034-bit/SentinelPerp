"""Persist directional cycles and maintain permanent snapshots of final minutes."""

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from itertools import batched, chain, groupby
from time import perf_counter
from typing import Any

from backend.binance.features import is_pre_live_cycle
from backend.features.hourly import CYCLE_HISTORY_SQL, HOUR, floor_hour
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.library.cycle_detector import (
    BASE_HOURS,
    DAY,
    ROUND_TRIP_TAIL,
    Cycle,
    detect,
    ready_before,
)
from backend.library.cycle_matches import record_matches
from backend.library.cycle_profiles import REFERENCES, profile
from backend.library.fall_labels import compute_and_store_fall_label
from backend.library.st_labels import compute_and_store_st_labels

LOCK = 420223
MINUTE = timedelta(minutes=1)
SNAPSHOT_TAIL = 48 * HOUR
CASE_MIN_WINDOW = 7 * DAY
REBOUND_LOOKBACK = 7 * DAY
REBOUND_MIN_PRIOR_BARS = 72
FIELDS = tuple(
    field.name for field in fields(Cycle) if field.name not in ("id", "below_count")
)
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
_BINANCE_REVIEW_GUARD = (
    "(library_cycles.status = 'open' "
    "OR (library_cycles.status NOT IN ('rejected', 'superseded') "
    "AND NOT EXISTS ("
    "SELECT 1 FROM library_cycle_reviews r "
    "WHERE r.cycle_id = library_cycles.id AND r.applied IS TRUE"
    ")))"
)
BINANCE_UPSERT = f"""
INSERT INTO library_cycles ({NAMES}, sources)
VALUES ({BINDINGS}, ARRAY['detector'])
ON CONFLICT (symbol, direction, trigger_at) WHERE 'detector' = ANY(sources)
DO UPDATE SET {UPDATE}, updated_at=now()
WHERE {_BINANCE_REVIEW_GUARD}
RETURNING *
"""
BINANCE_UPDATE_CYCLE = f"""
UPDATE library_cycles SET ({NAMES}) = ({BINDINGS}), updated_at=now()
WHERE id=${len(VALUE_COLUMNS) + 1} AND {_BINANCE_REVIEW_GUARD}
RETURNING *
"""
HOURS_SQL = """
SELECT symbol, hour, close, high, low FROM feature_hourly
WHERE symbol=ANY($1::text[]) AND hour >= $2 AND hour < $3
ORDER BY symbol, hour
"""
UPDATE_REBOUND_GATE_SQL = """
UPDATE library_cycles
SET prior_high_close = $2, breakout_at = $3
WHERE id = $1
RETURNING *
"""
EARLIEST_HOURS_SQL = """
SELECT s.symbol, h.earliest
FROM unnest($1::text[]) AS s(symbol)
CROSS JOIN LATERAL (
    SELECT hour AS earliest
    FROM feature_hourly
    WHERE symbol = s.symbol
    ORDER BY hour ASC
    LIMIT 1
) h
"""
BINANCE_TAIL_CYCLES_SQL = """
SELECT * FROM library_cycles
WHERE direction='up'
  AND status='complete'
  AND end_at IS NOT NULL
  AND end_reason <> 'unverified'
  AND end_at >= $1
  AND (copied_through IS NULL OR copied_through < end_at + interval '7 days')
ORDER BY trigger_at, id
"""
BINANCE_EARLIEST_CTE_SQL = """
earliest_by_sym AS (
    SELECT s.symbol, fh.earliest
    FROM (
        SELECT DISTINCT symbol
        FROM library_cycles
        WHERE direction = 'up' AND status <> 'superseded'
    ) s
    LEFT JOIN LATERAL (
        SELECT min(hour) AS earliest
        FROM feature_hourly
        WHERE symbol = s.symbol
    ) fh ON true
)
"""


def binance_case_window_joins(earliest_expr: str = "e.earliest") -> str:
    """SQL LATERAL joins computing (win_start, win_end) matching case_window()."""
    return f"""
CROSS JOIN LATERAL (
    SELECT CASE
        WHEN c.end_at IS NULL THEN NULL
        ELSE GREATEST(
            0,
            ceil(
                extract(epoch FROM (
                    interval '7 days' - GREATEST(interval '0', c.end_at - c.start_at)
                )) / 3600.0
            )::int
        )
    END AS missing_h
) mw
CROSS JOIN LATERAL (
    SELECT
        (mw.missing_h / 2) * interval '1 hour' AS pad_before,
        (mw.missing_h - (mw.missing_h / 2)) * interval '1 hour' AS pad_after,
        CASE
            WHEN {earliest_expr} IS NULL THEN NULL
            ELSE LEAST({earliest_expr}, c.start_at)
        END AS eff_earliest
) pad
CROSS JOIN LATERAL (
    SELECT
        CASE
            WHEN mw.missing_h IS NULL THEN NULL
            WHEN mw.missing_h <= 0 THEN c.start_at
            WHEN pad.eff_earliest IS NOT NULL
                 AND c.start_at - pad.pad_before < pad.eff_earliest
                THEN pad.eff_earliest
            ELSE c.start_at - pad.pad_before
        END AS win_start,
        CASE
            WHEN mw.missing_h IS NULL THEN NULL
            WHEN mw.missing_h <= 0 THEN c.end_at
            WHEN pad.eff_earliest IS NOT NULL
                 AND c.start_at - pad.pad_before < pad.eff_earliest
                THEN c.end_at + pad.pad_after
                     + (pad.eff_earliest - (c.start_at - pad.pad_before))
            ELSE c.end_at + pad.pad_after
        END AS win_end
) win
"""


def case_window(start_at, end_at, *, earliest=None):
    """Return the >=7-day padded (win_start, win_end) for a completed cycle."""
    duration = max(timedelta(0), end_at - start_at)
    missing = CASE_MIN_WINDOW - duration
    if missing <= timedelta(0):
        return start_at, end_at
    missing_h = int((missing + HOUR - timedelta(microseconds=1)) // HOUR)
    pad_before = (missing_h // 2) * HOUR
    pad_after = (missing_h - missing_h // 2) * HOUR
    win_start = start_at - pad_before
    win_end = end_at + pad_after
    if earliest is not None:
        eff_earliest = min(earliest, start_at)
        if win_start < eff_earliest:
            shortfall = eff_earliest - win_start
            win_start = eff_earliest
            win_end = win_end + shortfall
    return win_start, win_end


async def earliest_hours(db, symbols) -> dict[str, datetime]:
    unique = sorted(set(symbols))
    if not unique:
        return {}
    rows = await db.fetch(EARLIEST_HOURS_SQL, unique)
    return {row["symbol"]: row["earliest"] for row in rows}


def final_minute(now):
    return (now - FEATURE_FINAL_DELAY).replace(second=0, microsecond=0)


def coverage(cycle, through, *, venue: str = "okx", earliest=None):
    if (
        venue == "binance"
        and cycle["status"] == "complete"
        and cycle["end_at"] is not None
    ):
        win_start, win_end = case_window(
            cycle["start_at"], cycle["end_at"], earliest=earliest
        )
        start = min(cycle["start_at"] - DAY, win_start)
        end = min(win_end, through)
        return start, end, end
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


def snapshot_windows(
    cycle, through, *, previous_start=None, venue: str = "okx", earliest=None
):
    start, _, end = coverage(cycle, through, venue=venue, earliest=earliest)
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


async def append_snapshots(
    db,
    cycles,
    columns,
    through,
    *,
    venue: str = "okx",
    earliest_by_symbol=None,
    previous_starts=None,
):
    now_start = through - COPY_BATCH_WINDOW + MINUTE
    recent, historical_refs = [], []
    statements = 0
    for cycle in cycles:
        earliest = (
            earliest_by_symbol.get(cycle["symbol"])
            if earliest_by_symbol is not None
            else None
        )
        previous_start = (
            previous_starts.get(cycle["id"]) if previous_starts is not None else None
        )
        for start, end in snapshot_windows(
            cycle,
            through,
            previous_start=previous_start,
            venue=venue,
            earliest=earliest,
        ):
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


async def supersede_cycle(
    db,
    cycle_id: int,
    *,
    reason: str = "superseded by re-detection",
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Mark a cycle superseded without deleting it, cancelling active side effects."""
    as_of = now or datetime.now(timezone.utc)
    row = await db.fetchrow(
        """
        UPDATE library_cycles
        SET status = 'superseded',
            sources = array_replace(sources, 'detector', 'superseded_detector'),
            end_at = coalesce(end_at, evaluated_at, trigger_at),
            updated_at = now()
        WHERE id = $1
        RETURNING *
        """,
        cycle_id,
    )
    if row is None:
        return None

    reviews_unapplied = 0
    if await db.fetchval("SELECT to_regclass('library_cycle_reviews') IS NOT NULL"):
        res = await db.execute(
            "UPDATE library_cycle_reviews SET applied = FALSE "
            "WHERE cycle_id = $1 AND applied IS TRUE",
            cycle_id,
        )
        reviews_unapplied = int(res.rsplit(" ", 1)[1])

    if await db.fetchval(
        "SELECT to_regclass('library_cycle_review_claims') IS NOT NULL"
    ):
        await db.execute(
            "DELETE FROM library_cycle_review_claims WHERE cycle_id = $1",
            cycle_id,
        )

    analyses_cancelled = 0
    if await db.fetchval("SELECT to_regclass('library_cycle_analyses') IS NOT NULL"):
        res = await db.execute(
            "DELETE FROM library_cycle_analyses "
            "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
            cycle_id,
        )
        analyses_cancelled = int(res.rsplit(" ", 1)[1])

    if await db.fetchval("SELECT to_regclass('cycle_watch_squeeze') IS NOT NULL"):
        await db.execute(
            "UPDATE cycle_watch_squeeze "
            "SET off_at = coalesce(off_at, $2), updated_at = $2 "
            "WHERE cycle_id = $1 AND off_at IS NULL",
            cycle_id,
            as_of,
        )

    if await db.fetchval("SELECT to_regclass('cycle_watch_rocket') IS NOT NULL"):
        await db.execute(
            "DELETE FROM cycle_watch_rocket "
            "WHERE cycle_id = $1 AND status = 'pending'",
            cycle_id,
        )

    if await db.fetchval("SELECT to_regclass('cycle_type_events') IS NOT NULL"):
        await db.execute(
            "UPDATE cycle_type_events "
            "SET cleared_at = coalesce(cleared_at, $2), "
            "    clear_reason = coalesce(clear_reason, 'cycle_end') "
            "WHERE cycle_id = $1 AND cleared_at IS NULL",
            cycle_id,
            as_of,
        )

    resolved_feedback_ids: list[int] = []
    if await db.fetchval("SELECT to_regclass('library_cycle_feedback') IS NOT NULL"):
        fb_rows = await db.fetch(
            """
            UPDATE library_cycle_feedback
            SET resolved_at = $2,
                resolved_review_id = NULL,
                resolution_note = $3
            WHERE cycle_id = $1
              AND source = 'user'
              AND resolved_at IS NULL
            RETURNING id
            """,
            cycle_id,
            as_of,
            reason,
        )
        resolved_feedback_ids = [int(r["id"]) for r in fb_rows]

    return {
        "cycle_id": int(cycle_id),
        "reviews_unapplied": reviews_unapplied,
        "analyses_cancelled": analyses_cancelled,
        "resolved_feedback_ids": resolved_feedback_ids,
    }


async def save(db, cycle, *, venue: str = "okx"):
    values = tuple(getattr(cycle, column) for column in VALUE_COLUMNS)
    if cycle.id is not None:
        query = BINANCE_UPDATE_CYCLE if venue == "binance" else UPDATE_CYCLE
        return await db.fetchrow(query, *values, cycle.id)
    query = BINANCE_UPSERT if venue == "binance" else UPSERT
    return await db.fetchrow(query, *values)


async def finish_snapshot(
    db,
    cycle,
    through,
    *,
    previous_start=None,
    open_profile=False,
    venue: str = "okx",
    earliest=None,
):
    start, end, snapshot_end = coverage(cycle, through, venue=venue, earliest=earliest)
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
            if venue != "binance":
                analysis_ready = True
            else:
                analysis_ready = (
                    cycle["end_at"] is not None
                    and through
                    >= case_window(
                        cycle["start_at"], cycle["end_at"], earliest=earliest
                    )[1]
                    and bool(
                        await db.fetchval(
                            "SELECT EXISTS("
                            "SELECT 1 FROM library_cycle_reviews r "
                            "WHERE r.cycle_id = $1 AND r.applied IS TRUE "
                            "AND (r.verdict IN ('keep', 'adjust') "
                            "OR (r.verdict = 'merge_next' "
                            "AND (r.new_bounds->>'end_at') IS NOT NULL))"
                            ")",
                            cycle["id"],
                        )
                    )
                )
            if analysis_ready:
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


def _finite_pos(value: Any) -> bool:
    if value is None:
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num) and num > 0


def compute_rebound_gate(
    start_at: datetime,
    extreme_at: datetime,
    bars: Sequence[Mapping[str, Any]],
    *,
    prior_high_close: float | None = None,
    breakout_at: datetime | None = None,
    recompute_prior: bool = False,
) -> tuple[float | None, datetime | None]:
    """Compute causal (prior_high_close, breakout_at) matching _check_rebound_rule.

    - prior_high_close: max finite positive hourly close in [start_at - 7d, start_at),
      or None when fewer than 72 valid hourly bars exist in that window (new listing).
    - breakout_at: earliest finalized hourly bar in [start_at, extreme_at] whose close
      is strictly greater than prior_high_close, or None until then (or new listings).
    """
    if recompute_prior:
        prior_lo = start_at - REBOUND_LOOKBACK
        prior_closes = [
            float(bar["close"])
            for bar in bars
            if prior_lo <= bar["hour"] < start_at and _finite_pos(bar["close"])
        ]
        prior_hi = (
            None if len(prior_closes) < REBOUND_MIN_PRIOR_BARS else max(prior_closes)
        )
    else:
        prior_hi = float(prior_high_close) if prior_high_close is not None else None

    if prior_hi is None:
        return None, None

    if (
        not recompute_prior
        and breakout_at is not None
        and start_at <= breakout_at <= extreme_at
    ):
        return prior_hi, breakout_at

    rise_bars = [
        bar
        for bar in bars
        if start_at <= bar["hour"] <= extreme_at and _finite_pos(bar["close"])
    ]
    rise_bars.sort(key=lambda bar: bar["hour"])
    for bar in rise_bars:
        if float(bar["close"]) > prior_hi:
            return prior_hi, bar["hour"]
    return prior_hi, None


def is_rebound_gated_out(cycle: Mapping[str, Any], *, venue: str = "okx") -> bool:
    """True when a Binance cycle has a prior 7d high close and has not broken out."""
    if venue != "binance":
        return False
    prior_hi = cycle["prior_high_close"] if "prior_high_close" in cycle else None
    breakout_at = cycle["breakout_at"] if "breakout_at" in cycle else None
    return prior_hi is not None and breakout_at is None


async def _sync_rebound_gate(
    db,
    saved,
    rows: Sequence[Mapping[str, Any]],
    *,
    prior=None,
    loaded_from: datetime | None = None,
):
    """Persist causal prior_high_close and breakout_at for a Binance cycle."""
    prior_lo = saved["start_at"] - REBOUND_LOOKBACK
    recompute_prior = (
        prior is None
        or prior["start_at"] != saved["start_at"]
        or saved["prior_high_close"] is None
    )
    bars_for_gate: Sequence[Mapping[str, Any]] = rows
    if recompute_prior and loaded_from is not None and prior_lo < loaded_from:
        extra = await db.fetch(HOURS_SQL, [saved["symbol"]], prior_lo, loaded_from)
        bars_for_gate = [*extra, *rows]

    prior_hi, breakout_at = compute_rebound_gate(
        saved["start_at"],
        saved["extreme_at"],
        bars_for_gate,
        prior_high_close=saved["prior_high_close"],
        breakout_at=saved["breakout_at"],
        recompute_prior=recompute_prior,
    )
    if saved["prior_high_close"] != prior_hi or saved["breakout_at"] != breakout_at:
        saved = await db.fetchrow(
            UPDATE_REBOUND_GATE_SQL,
            saved["id"],
            prior_hi,
            breakout_at,
        )
    return saved


async def run(db, now, *, venue: str = "okx"):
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
    open_rows = await db.fetch(
        "SELECT * FROM library_cycles WHERE direction='up' AND status='open' "
        "ORDER BY trigger_at, id"
    )
    pending = {row["id"]: row for row in open_rows}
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
    closed_rows = await db.fetch(
        "SELECT * FROM library_cycles WHERE direction='up' "
        "AND status NOT IN ('open', 'superseded') "
        "AND coalesce(evaluated_at,end_at) >= $1 "
        "AND (status='rejected' OR end_reason IS DISTINCT FROM 'unverified') "
        "ORDER BY trigger_at, id",
        start,
    )
    stored = sorted(
        [*open_rows, *closed_rows],
        key=lambda row: (row["trigger_at"], row["id"]),
    )
    existing = {}
    priors = {}
    changed = set()
    for row in stored:
        existing.setdefault(row["symbol"], []).append(
            Cycle(**{key: row[key] for key in (*FIELDS, "id")})
        )
    read_start = min(
        [
            start - BASE_HOURS * HOUR - 7 * DAY,
            *(row["extreme_at"] for row in pending.values()),
            *(
                (row["start_at"] - REBOUND_LOOKBACK for row in pending.values())
                if venue == "binance"
                else ()
            ),
        ]
    )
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
                rows = [*older, *rows] if venue == "binance" else chain(older, rows)
                complete = None
            for cycle in detect(
                symbol,
                rows,
                start=start,
                existing=existing.get(symbol, ()),
                complete_from=complete,
                use_base_trigger=(venue != "binance"),
                rt_tail=ROUND_TRIP_TAIL if venue == "binance" else None,
                split_on_new_high=(venue == "binance"),
            ):
                prior = pending.get(cycle.id)
                if prior is not None and prior["evaluated_at"] == cycle.evaluated_at:
                    continue
                saved = await save(db, cycle, venue=venue)
                if saved is None:
                    if cycle.id is not None:
                        pending.pop(cycle.id, None)
                    continue
                if venue == "binance":
                    saved = await _sync_rebound_gate(
                        db,
                        saved,
                        rows,
                        prior=prior,
                        loaded_from=None if complete is None else read_start,
                    )
                if prior is not None:
                    priors[saved["id"]] = prior
                pending[saved["id"]] = saved
                changed.add(saved["id"])

    earliest_by_symbol: dict[str, datetime] = {}
    previous_starts: dict[int, datetime] = {}
    if venue == "binance":
        tail_rows = await db.fetch(BINANCE_TAIL_CYCLES_SQL, through - 10 * DAY)
        candidate_symbols = {c["symbol"] for c in pending.values()} | {
            r["symbol"] for r in tail_rows if r["id"] not in pending
        }
        earliest_by_symbol = await earliest_hours(db, candidate_symbols)
        for cid, prior in priors.items():
            previous_starts[cid] = coverage(
                prior,
                through,
                venue=venue,
                earliest=earliest_by_symbol.get(prior["symbol"]),
            )[0]
        for row in tail_rows:
            if row["id"] in pending:
                continue
            _, target_end, target_snap_end = coverage(
                row,
                through,
                venue=venue,
                earliest=earliest_by_symbol.get(row["symbol"]),
            )
            if (
                row["copied_through"] is None
                or row["copied_through"] < target_end
                or row["snapshot_through"] is None
                or row["snapshot_through"] < target_snap_end
            ):
                pending[row["id"]] = row

    columns = await minute_columns(db)
    copy_statements = await (
        append_snapshots(
            db,
            pending.values(),
            columns,
            through,
            venue=venue,
            earliest_by_symbol=earliest_by_symbol,
            previous_starts=previous_starts,
        )
        if venue == "binance"
        else append_snapshots(db, pending.values(), columns, through)
    )
    open_ids = []
    open_profile_seconds = 0.0
    for cycle in pending.values():
        open_profile = (
            cycle["id"] in changed
            and cycle["status"] == "open"
            and cycle["top_at"] >= through - 7 * DAY
            and not is_rebound_gated_out(cycle, venue=venue)
        )
        seconds = await finish_snapshot(
            db,
            cycle,
            through,
            previous_start=previous_starts.get(cycle["id"]),
            open_profile=open_profile,
            venue=venue,
            earliest=earliest_by_symbol.get(cycle["symbol"]),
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

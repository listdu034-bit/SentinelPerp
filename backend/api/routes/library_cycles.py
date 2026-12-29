"""Read complete pump-to-dump documents."""

import json
import logging
from datetime import datetime, timezone
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel
from redis.exceptions import RedisError

from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import request_venue
from backend.binance.features import LIVE_HOURLY_START, is_pre_live_cycle
from backend.config.settings import venue_cache_key
from backend.library.cycle_bars import BarTf, read_cycle_bars
from backend.library.cycle_detector import DAY
from backend.library.cycle_feedback import (
    INSERT_FEEDBACK_SQL,
    MAX_USER_NOTE_LEN,
    build_pivots_summary,
    compute_cycle_signature,
    sanitize_user_note,
)
from backend.library.cycle_matches import RISE_BUCKETS, latest_match
from backend.library.cycle_profiles import first_hour, segments
from backend.library.cycle_reports import (
    build_api_report_payload,
    submit_report_feedback,
)
from backend.library.cycle_review import (
    BARS_SQL as REVIEW_BARS_SQL,
)
from backend.library.cycle_review import (
    REBOUND_LOOKBACK,
    WINDOW_PAD,
    _bar_tuples,
    snapshot_bounds,
    zigzag,
)
from backend.library.cycle_types import CYCLE_TYPE_SQL
from backend.library.cycles import (
    BINANCE_EARLIEST_CTE_SQL,
    binance_case_window_joins,
)
from backend.library.open_cycles import (
    OPEN_CYCLES_CACHE_KEY,
    OPEN_CYCLES_CACHE_TTL,
    filter_open_cycles,
    read_open_cycles,
)
from backend.library.rules_registry import (
    LIBRARY_RULES_CACHE_KEY,
    LIBRARY_RULES_CACHE_TTL,
    read_library_rules,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/library/cycles")
DB = Annotated[object, Depends(get_db)]
Redis = Annotated[object | None, Depends(get_redis)]
CycleType = Literal["squeeze", "new_money", "other"]
RiseType = Literal[
    "s1_slow",
    "s2_rocket",
    "s3_retail_long",
    "s4_build",
    "s5_other",
]
TopType = Literal[
    "t1_blowoff",
    "t2_post_short",
    "t3_platform",
    "t4_long_crowd",
    "t5_other",
]
FallType = Literal[
    "f1_waterfall",
    "f2_stairstep",
    "f3_squeeze_bounce",
    "f4_sideways",
    "f5_other",
]
COMPLETE = "c.direction='up' AND c.status='complete'"
COLUMNS = """
c.id, c.symbol, c.status, c.start_at, c.start_price, c.trigger_at, c.top_at,
c.top_price, c.low_at, c.low_price, c.rise_pct, c.fall_pct, c.hours_up, c.hours_down,
c.st_type_basis, c.fall_type, c.fall_type_basis, c.fall_metrics
"""
ST_SELECT_COLUMNS = """
COALESCE(rise_ev.rise_type, c.rise_type) AS rise_type,
CASE
    WHEN rise_ev.rise_type IS NOT NULL THEN 'live'
    WHEN c.rise_type IS NOT NULL THEN 'hindsight'
    ELSE NULL
END AS rise_type_source,
COALESCE(top_ev.top_type, c.top_type) AS top_type,
CASE
    WHEN top_ev.top_type IS NOT NULL THEN 'live'
    WHEN c.top_type IS NOT NULL THEN 'hindsight'
    ELSE NULL
END AS top_type_source,
CASE
    WHEN top_ev.top_type IS NOT NULL THEN top_ev.top_clear_reason
    ELSE NULL
END AS top_clear_reason
"""
RISE_EVENT_JOIN = """
LEFT JOIN LATERAL (
    SELECT e.type AS rise_type
    FROM cycle_type_events e
    WHERE e.cycle_id = c.id AND e.kind = 'rise'
    ORDER BY CASE e.type
        WHEN 's2_rocket' THEN 1
        WHEN 's1_slow' THEN 2
        WHEN 's3_retail_long' THEN 3
        WHEN 's4_build' THEN 4
        ELSE 9
    END, e.first_at DESC, e.id DESC
    LIMIT 1
) rise_ev ON true
"""
TOP_EVENT_JOIN = """
LEFT JOIN LATERAL (
    SELECT e.type AS top_type, e.clear_reason AS top_clear_reason
    FROM cycle_type_events e
    WHERE e.cycle_id = c.id
      AND e.kind = 'top'
      AND e.ref_high_at <= c.extreme_at
    ORDER BY CASE WHEN e.ref_high_at = c.extreme_at THEN 0 ELSE 1 END,
             e.ref_high_at DESC,
             CASE e.type
                 WHEN 't1_blowoff' THEN 1
                 WHEN 't2_post_short' THEN 2
                 WHEN 't3_platform' THEN 3
                 WHEN 't4_long_crowd' THEN 4
                 ELSE 9
             END,
             e.first_at DESC, e.id DESC
    LIMIT 1
) top_ev ON true
"""
LEGACY = """
LEFT JOIN LATERAL (
    SELECT a.result
    FROM library_cycle_legacy_cases l JOIN library_case_analyses a USING (case_id)
    WHERE l.cycle_id=c.id AND a.status='completed'
    ORDER BY a.updated_at DESC LIMIT 1
) old ON true
"""
SERIES = """
SELECT hour, open, high, low, close, volume_usd, oi_usd,
       funding_avg * 10000 AS funding_bps,
       account_ls_last, top_position_ls_last, top_account_ls_last,
       long_liq_usd, short_liq_usd
FROM feature_hourly
WHERE symbol=$1 AND hour BETWEEN $2 AND $3 ORDER BY hour
"""


ROUND_TRIP_PCT = """
100.0 * count(*) FILTER (WHERE end_reason='round_trip') / nullif(count(*), 0)
"""
BUCKET_VALUES = ", ".join(
    f"('{label}', {rank}, {lo if lo is not None else 'NULL'}::float8, "
    f"{hi if hi is not None else 'NULL'}::float8)"
    for rank, (label, lo, hi) in enumerate(RISE_BUCKETS)
)


def _build_stats_sql(type_expr: str) -> str:
    return f"""
WITH completed AS (
    SELECT rise_pct, fall_pct, hours_up, hours_down, end_reason,
           {type_expr} AS type
    FROM library_cycles c WHERE {COMPLETE}
), overall AS (
    SELECT count(*) AS total,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) AS median_hours_up,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down,
           {ROUND_TRIP_PCT} AS round_trip_pct
    FROM completed
), rise_groups AS (
    SELECT bucket, rank, summary.*
    FROM (VALUES {BUCKET_VALUES}) AS b(bucket, rank, lo, hi)
    CROSS JOIN LATERAL (
        SELECT count(*) AS count,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down
        FROM completed WHERE rise_pct IS NOT NULL
          AND (lo IS NULL OR rise_pct >= lo) AND (hi IS NULL OR rise_pct < hi)
    ) summary
), type_groups AS (
    SELECT t.type, rank, summary.*
    FROM (VALUES ('squeeze', 1), ('new_money', 2), ('other', 3)) AS t(type, rank)
    CROSS JOIN LATERAL (
        SELECT count(*) AS count,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down,
               {ROUND_TRIP_PCT} AS round_trip_pct
        FROM completed c WHERE c.type=t.type
    ) summary
), tracking AS (
    SELECT count(*) FILTER (WHERE status='open') AS total,
           count(*) FILTER (
               WHERE status='open' AND top_at < now() - interval '72 hours'
           ) AS topped_over_72h,
           count(*) FILTER (WHERE end_reason='stale') AS stale
    FROM library_cycles WHERE direction='up' AND status <> 'superseded'
)
SELECT to_jsonb(overall) || jsonb_build_object(
    'by_rise', (SELECT jsonb_agg(to_jsonb(g) - 'rank' ORDER BY rank)
                FROM rise_groups g),
    'by_type', (SELECT jsonb_agg(to_jsonb(g) - 'rank' ORDER BY rank)
                FROM type_groups g),
    'open', to_jsonb(tracking) - 'stale',
    'stale', tracking.stale,
    'as_of', now()
)
FROM overall CROSS JOIN tracking
"""


STATS = _build_stats_sql(CYCLE_TYPE_SQL)
_BINANCE_WIN_JOINS = binance_case_window_joins("e.earliest")
_BINANCE_SINGLE_WIN_JOINS = (
    "LEFT JOIN LATERAL ("
    "SELECT min(hour) AS earliest FROM feature_hourly WHERE symbol = c.symbol"
    ") e ON true\n" + _BINANCE_WIN_JOINS
)
_BINANCE_REVIEWED_SQL = (
    "EXISTS ("
    "SELECT 1 FROM library_cycle_reviews r "
    "WHERE r.cycle_id = c.id "
    "AND r.applied IS TRUE "
    "AND ("
    "r.verdict IN ('keep', 'adjust') "
    "OR (r.verdict = 'merge_next' AND (r.new_bounds->>'end_at') IS NOT NULL)"
    ")"
    ")"
)
_BINANCE_NOT_USER_FLAGGED_SQL = (
    "NOT EXISTS ("
    "SELECT 1 FROM library_cycle_feedback f "
    "WHERE f.cycle_id = c.id "
    "AND f.source = 'user' "
    "AND f.resolved_at IS NULL"
    ")"
)
BINANCE_STATS = f"""
WITH {BINANCE_EARLIEST_CTE_SQL},
windowed AS (
    SELECT c.status, c.top_at, c.end_at, c.end_reason, c.copied_through,
           c.prior_high_close, c.breakout_at,
           c.rise_pct, c.fall_pct, c.hours_up, c.hours_down,
           win.win_end,
           {_BINANCE_REVIEWED_SQL} AS reviewed,
           {_BINANCE_NOT_USER_FLAGGED_SQL} AS not_user_flagged,
           CASE WHEN c.start_at < $1::timestamptz THEN NULL
                ELSE {CYCLE_TYPE_SQL} END AS type
    FROM library_cycles c
    LEFT JOIN earliest_by_sym e ON e.symbol = c.symbol
    {_BINANCE_WIN_JOINS}
    WHERE c.direction = 'up'
      AND c.status <> 'superseded'
), completed AS (
    SELECT rise_pct, fall_pct, hours_up, hours_down, end_reason, type
    FROM windowed
    WHERE status = 'complete'
      AND end_at IS NOT NULL
      AND copied_through >= win_end
      AND reviewed
      AND not_user_flagged
), overall AS (
    SELECT count(*) AS total,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) AS median_hours_up,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down,
           {ROUND_TRIP_PCT} AS round_trip_pct
    FROM completed
), rise_groups AS (
    SELECT bucket, rank, summary.*
    FROM (VALUES {BUCKET_VALUES}) AS b(bucket, rank, lo, hi)
    CROSS JOIN LATERAL (
        SELECT count(*) AS count,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down
        FROM completed WHERE rise_pct IS NOT NULL
          AND (lo IS NULL OR rise_pct >= lo) AND (hi IS NULL OR rise_pct < hi)
    ) summary
), type_groups AS (
    SELECT t.type, rank, summary.*
    FROM (VALUES ('squeeze', 1), ('new_money', 2), ('other', 3)) AS t(type, rank)
    CROSS JOIN LATERAL (
        SELECT count(*) AS count,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                   AS median_hours_down,
               {ROUND_TRIP_PCT} AS round_trip_pct
        FROM completed c WHERE c.type=t.type
    ) summary
), tracking AS (
    SELECT count(*) FILTER (
               WHERE (prior_high_close IS NULL OR breakout_at IS NOT NULL)
                 AND (
                     status='open'
                     OR (
                         status='complete'
                         AND end_at IS NOT NULL
                         AND (copied_through IS NULL OR copied_through < win_end)
                     )
                 )
           ) AS total,
           count(*) FILTER (
               WHERE status='open'
                 AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)
                 AND top_at < now() - interval '72 hours'
           ) AS topped_over_72h,
           count(*) FILTER (WHERE end_reason='stale') AS stale
    FROM windowed
)
SELECT to_jsonb(overall) || jsonb_build_object(
    'by_rise', (SELECT jsonb_agg(to_jsonb(g) - 'rank' ORDER BY rank)
                FROM rise_groups g),
    'by_type', (SELECT jsonb_agg(to_jsonb(g) - 'rank' ORDER BY rank)
                FROM type_groups g),
    'open', to_jsonb(tracking) - 'stale',
    'stale', tracking.stale,
    'as_of', now()
)
FROM overall CROSS JOIN tracking
"""


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


def _apply_pre_live_type_guard(item: dict, *, venue: str) -> dict:
    pre_live = is_pre_live_cycle(item.get("start_at"), venue=venue)
    item["type_insufficient"] = pre_live
    if pre_live:
        for key in (
            "type",
            "rise_type",
            "rise_type_source",
            "top_type",
            "top_type_source",
            "top_clear_reason",
            "hindsight_rise_type",
            "hindsight_top_type",
            "fall_type",
            "fall_type_basis",
            "fall_metrics",
        ):
            if key in item:
                item[key] = None
    return item


@router.get("")
async def list_cycles(
    db: DB,
    symbol: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    cycle_type: Annotated[CycleType | None, Query(alias="type")] = None,
    rise_type: Annotated[RiseType | None, Query()] = None,
    top_type: Annotated[TopType | None, Query()] = None,
    fall_type: Annotated[FallType | None, Query()] = None,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    pre_live_cutoff = LIVE_HOURLY_START if venue == "binance" else None
    if venue == "binance":
        classified_cte = f"""WITH {BINANCE_EARLIEST_CTE_SQL},
            classified AS (
                SELECT c.*,
                       CASE
                           WHEN $8::timestamptz IS NOT NULL
                            AND c.start_at < $8::timestamptz THEN NULL
                           ELSE {CYCLE_TYPE_SQL}
                       END AS type
                FROM library_cycles c
                LEFT JOIN earliest_by_sym e ON e.symbol = c.symbol
                {_BINANCE_WIN_JOINS}
                WHERE {COMPLETE}
                  AND c.end_at IS NOT NULL
                  AND c.copied_through >= win.win_end
                  AND {_BINANCE_REVIEWED_SQL}
                  AND {_BINANCE_NOT_USER_FLAGGED_SQL}
                  AND ($1::text IS NULL OR position(upper($1) in upper(c.symbol)) > 0)
            )"""
    else:
        classified_cte = f"""WITH classified AS (
                SELECT c.*,
                       CASE
                           WHEN $8::timestamptz IS NOT NULL
                            AND c.start_at < $8::timestamptz THEN NULL
                           ELSE {CYCLE_TYPE_SQL}
                       END AS type
                FROM library_cycles c WHERE {COMPLETE}
                AND ($1::text IS NULL OR position(upper($1) in upper(c.symbol)) > 0)
            )"""
    rows = await db.fetch(
        f"""{classified_cte}, filtered AS (
                SELECT * FROM classified
                WHERE ($4::text IS NULL OR type=$4)
                  AND ($5::text IS NULL OR fall_type=$5)
                  AND ($6::text IS NULL OR rise_type=$6)
                  AND ($7::text IS NULL OR top_type=$7)
            ), page AS (
                SELECT * FROM filtered ORDER BY top_at DESC, id DESC LIMIT $2 OFFSET $3
            )
            SELECT {COLUMNS}, c.type,
                   {ST_SELECT_COLUMNS},
                   a.status AS analysis_status,
                   old.result IS NOT NULL AS has_legacy, totals.total
            FROM (SELECT count(*) AS total FROM filtered) totals
            LEFT JOIN page c ON true
            LEFT JOIN library_cycle_analyses a ON a.cycle_id=c.id
            {RISE_EVENT_JOIN}
            {TOP_EVENT_JOIN}
            {LEGACY}
            ORDER BY c.top_at DESC, c.id DESC""",
        symbol,
        limit,
        offset,
        cycle_type,
        fall_type,
        rise_type,
        top_type,
        pre_live_cutoff,
    )
    cycles = []
    for row in rows:
        if row["id"] is None:
            continue
        item = {key: value for key, value in dict(row).items() if key != "total"}
        item["fall_metrics"] = decode(item.get("fall_metrics"))
        _apply_pre_live_type_guard(item, venue=venue)
        cycles.append(item)
    return {
        "cycles": cycles,
        "limit": limit,
        "offset": offset,
        "total": rows[0]["total"],
    }


@router.get("/stats")
async def cycle_stats(
    db: DB,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    async with db.transaction(readonly=True):
        await db.execute("SET LOCAL statement_timeout = '5s'")
        if venue == "binance":
            return decode(await db.fetchval(BINANCE_STATS, LIVE_HOURLY_START))
        return decode(await db.fetchval(STATS))


@router.get("/open")
async def open_cycles(
    request: Request,
    db: DB,
    redis: Redis,
    symbol: Annotated[str | None, Query(max_length=100)] = None,
):
    venue = request_venue(request)
    cache_key = venue_cache_key(OPEN_CYCLES_CACHE_KEY, venue)
    payload = None
    if redis is not None:
        try:
            cached = await redis.get(cache_key)
            if cached:
                payload = decode(cached)
        except (RedisError, OSError):
            log.warning("open_cycles redis get failed; falling back to DB")
    if payload is None:
        payload = await (
            read_open_cycles(db, venue="binance")
            if venue == "binance"
            else read_open_cycles(db)
        )
        if redis is not None:
            try:
                await redis.set(
                    cache_key,
                    json.dumps(payload, allow_nan=False),
                    ex=OPEN_CYCLES_CACHE_TTL,
                )
            except (RedisError, OSError):
                log.warning("open_cycles redis set failed; serving uncached response")
    return filter_open_cycles(payload, symbol)


@router.get("/rules")
async def library_rules(request: Request, db: DB, redis: Redis):
    venue = request_venue(request)
    cache_key = venue_cache_key(LIBRARY_RULES_CACHE_KEY, venue)
    payload = None
    if redis is not None:
        try:
            cached = await redis.get(cache_key)
            if cached:
                payload = decode(cached)
        except (RedisError, OSError):
            log.warning("library_rules redis get failed; falling back to DB")
    if payload is None:
        payload = (
            await read_library_rules(db, venue="binance")
            if venue == "binance"
            else await read_library_rules(db)
        )
        if venue == "binance" and isinstance(payload, dict):
            payload = {**payload, "venue": "binance"}
        if redis is not None:
            try:
                await redis.set(
                    cache_key,
                    json.dumps(payload, allow_nan=False),
                    ex=LIBRARY_RULES_CACHE_TTL,
                )
            except (RedisError, OSError):
                log.warning("library_rules redis set failed; serving uncached response")
    return payload


@router.get("/by-case/{case_id}")
async def cycle_by_case(case_id: UUID, db: DB):
    cycle_id = await db.fetchval(
        f"""SELECT c.id FROM library_cycle_legacy_cases l
            JOIN library_cycles c ON c.id=l.cycle_id WHERE case_id=$1 AND {COMPLETE}""",
        case_id,
    )
    if cycle_id is None:
        raise HTTPException(404, "Cycle not found")
    return {"id": cycle_id}


@router.get("/{cycle_id}/match")
async def cycle_match(
    cycle_id: int,
    db: DB,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    async with db.transaction(isolation="repeatable_read", readonly=True):
        comparison = (
            await latest_match(db, cycle_id, venue="binance")
            if venue == "binance"
            else await latest_match(db, cycle_id)
        )
    if comparison is None:
        raise HTTPException(404, "Cycle match not found")
    return comparison


@router.get("/{cycle_id}/bars")
async def cycle_bars(
    cycle_id: int,
    db: DB,
    tf: Annotated[BarTf, Query()] = "1h",
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue != "binance":
        raise HTTPException(404, "Cycle not found")
    payload = await read_cycle_bars(db, cycle_id, tf=tf)
    if payload is None:
        raise HTTPException(404, "Cycle not found")
    return payload


@router.get("/{cycle_id}")
async def cycle_detail(
    cycle_id: int,
    db: DB,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue == "binance":
        row = await db.fetchrow(
            f"""SELECT {COLUMNS}, {CYCLE_TYPE_SQL} AS type, c.profile,
                       {ST_SELECT_COLUMNS},
                       c.rise_type AS hindsight_rise_type,
                       c.top_type AS hindsight_top_type,
                       a.status AS analysis_status,
                       a.text AS analysis_text, a.error AS analysis_error,
                       old.result AS legacy_analysis,
                       win.win_start AS window_start,
                       win.win_end AS window_end,
                       uf.id IS NOT NULL AS user_flagged,
                       uf.note AS user_feedback_note
                FROM library_cycles c
                LEFT JOIN library_cycle_analyses a ON a.cycle_id=c.id
                LEFT JOIN LATERAL (
                    SELECT f.id, f.note
                    FROM library_cycle_feedback f
                    WHERE f.cycle_id = c.id
                      AND f.source = 'user'
                      AND f.resolved_at IS NULL
                    ORDER BY f.id DESC
                    LIMIT 1
                ) uf ON true
                {_BINANCE_SINGLE_WIN_JOINS}
                {RISE_EVENT_JOIN}
                {TOP_EVENT_JOIN}
                {LEGACY}
                WHERE c.id=$1 AND {COMPLETE}
                  AND c.end_at IS NOT NULL
                  AND c.copied_through >= win.win_end
                  AND {_BINANCE_REVIEWED_SQL}""",
            cycle_id,
        )
    else:
        row = await db.fetchrow(
            f"""SELECT {COLUMNS}, {CYCLE_TYPE_SQL} AS type, c.profile,
                       {ST_SELECT_COLUMNS},
                       c.rise_type AS hindsight_rise_type,
                       c.top_type AS hindsight_top_type,
                       a.status AS analysis_status,
                       a.text AS analysis_text, a.error AS analysis_error,
                       old.result AS legacy_analysis
                FROM library_cycles c
                LEFT JOIN library_cycle_analyses a ON a.cycle_id=c.id
                {RISE_EVENT_JOIN}
                {TOP_EVENT_JOIN}
                {LEGACY} WHERE c.id=$1 AND {COMPLETE}""",
            cycle_id,
        )
    if row is None:
        raise HTTPException(404, "Cycle not found")
    cycle = dict(row)
    cycle["fall_metrics"] = decode(cycle.get("fall_metrics"))
    _apply_pre_live_type_guard(cycle, venue=venue)
    cycle["profile"] = decode(cycle["profile"])
    cycle["legacy_analysis"] = decode(cycle["legacy_analysis"])
    cycle["segments"] = segments(cycle, await first_hour(db, cycle))
    series_lo = cycle["segments"]["pre"][0]
    series_hi = cycle["low_at"] + DAY
    if venue == "binance":
        cycle["venue"] = "binance"
        cycle["user_flagged"] = bool(cycle.get("user_flagged"))
        if cycle.get("window_start") is not None:
            series_lo = min(series_lo, cycle["window_start"])
        if cycle.get("window_end") is not None:
            series_hi = max(series_hi, cycle["window_end"])
        deep_report = None
        deep_report_status = None
        if cycle.get("status") == "complete" and await db.fetchval(
            "SELECT to_regclass('library_cycle_reports') IS NOT NULL"
        ):
            rep_row = await db.fetchrow(
                "SELECT * FROM library_cycle_reports WHERE cycle_id = $1",
                cycle_id,
            )
            if rep_row is not None:
                deep_report_status = str(rep_row["status"])
                has_archived_v4 = False
                if await db.fetchval(
                    "SELECT to_regclass('library_cycle_reports_v4_archive') IS NOT NULL"
                ):
                    has_archived_v4 = bool(
                        await db.fetchval(
                            "SELECT EXISTS ("
                            "SELECT 1 FROM library_cycle_reports_v4_archive "
                            "WHERE cycle_id = $1)",
                            cycle_id,
                        )
                    )
                deep_report = build_api_report_payload(
                    dict(rep_row), has_archived_v4=has_archived_v4
                )
        cycle["deep_report"] = deep_report
        cycle["deep_report_status"] = deep_report_status
    cycle["hourly"] = [
        dict(bar)
        for bar in await db.fetch(
            SERIES,
            cycle["symbol"],
            series_lo,
            series_hi,
        )
    ]
    return cycle


class CycleFeedbackRequest(BaseModel):
    note: str | None = None


@router.post("/{cycle_id}/feedback")
async def submit_cycle_feedback(
    cycle_id: int,
    db: DB,
    redis: Redis,
    body: CycleFeedbackRequest | None = None,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue != "binance":
        raise HTTPException(404, "Cycle not found")
    raw_note = body.note if body is not None else None
    if raw_note is not None and len(raw_note.strip()) > MAX_USER_NOTE_LEN:
        raise HTTPException(422, f"补充说明最多 {MAX_USER_NOTE_LEN} 字")
    clean_note = sanitize_user_note(raw_note)
    note_val = clean_note or None

    async with db.transaction():
        cycle_row = await db.fetchrow(
            f"""SELECT c.*
                FROM library_cycles c
                {_BINANCE_SINGLE_WIN_JOINS}
                WHERE c.id = $1 AND {COMPLETE}
                  AND c.end_at IS NOT NULL
                  AND c.copied_through >= win.win_end
                FOR UPDATE OF c""",
            cycle_id,
        )
        if cycle_row is None:
            raise HTTPException(404, "Cycle not found")

        existing = await db.fetchrow(
            "SELECT id, note FROM library_cycle_feedback "
            "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL "
            "ORDER BY id DESC LIMIT 1 FOR UPDATE",
            cycle_id,
        )
        if existing is not None:
            updated_row = await db.fetchrow(
                "UPDATE library_cycle_feedback SET note = $2 WHERE id = $1 "
                "RETURNING id, note",
                existing["id"],
                note_val,
            )
            fb_id = int(updated_row["id"])
            stored_note = updated_row["note"]
            updated = True
        else:
            cycle = dict(cycle_row)
            bar_lo = cycle["start_at"] - REBOUND_LOOKBACK
            bar_hi = cycle["end_at"] + WINDOW_PAD
            bar_rows = await db.fetch(REVIEW_BARS_SQL, cycle["symbol"], bar_lo, bar_hi)
            bars = _bar_tuples(bar_rows)
            sig = compute_cycle_signature(cycle, bars)
            piv_sum = build_pivots_summary(
                zigzag(bars), cycle["start_at"], cycle.get("end_at")
            )
            prev_rev = await db.fetchrow(
                "SELECT verdict, reason FROM library_cycle_reviews "
                "WHERE cycle_id = $1 AND verdict <> 'error' "
                "ORDER BY id DESC LIMIT 1",
                cycle_id,
            )
            inserted = await db.fetchrow(
                INSERT_FEEDBACK_SQL,
                cycle_id,
                cycle["symbol"],
                cycle["trigger_at"],
                "user",
                "wrong",
                note_val,
                json.dumps(snapshot_bounds(cycle), allow_nan=False),
                json.dumps(sig, allow_nan=False),
                piv_sum or None,
                prev_rev["verdict"] if prev_rev is not None else None,
                prev_rev["reason"] if prev_rev is not None else None,
            )
            fb_id = int(inserted["id"])
            stored_note = inserted["note"]
            updated = False

    if redis is not None:
        try:
            await redis.delete(venue_cache_key(LIBRARY_RULES_CACHE_KEY, venue))
        except (RedisError, OSError):
            log.warning("library_rules redis delete failed after feedback")

    return {
        "id": fb_id,
        "cycle_id": cycle_id,
        "user_flagged": True,
        "note": stored_note,
        "updated": updated,
    }


@router.get("/{cycle_id}/archived-report")
async def get_archived_v4_report(
    cycle_id: int,
    db: DB,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue != "binance":
        raise HTTPException(404, "Archived report not found")
    if not await db.fetchval(
        "SELECT to_regclass('library_cycle_reports_v4_archive') IS NOT NULL"
    ):
        raise HTTPException(404, "Archived report not found")
    arch_row = await db.fetchrow(
        "SELECT * FROM library_cycle_reports_v4_archive "
        "WHERE cycle_id = $1 "
        "ORDER BY archived_at DESC, version DESC "
        "LIMIT 1",
        cycle_id,
    )
    if arch_row is None:
        raise HTTPException(404, "Archived report not found")
    payload = build_api_report_payload(dict(arch_row), has_archived_v4=False)
    if payload is None:
        raise HTTPException(404, "Archived report not found")
    archived_at = arch_row.get("archived_at")
    payload["archived_at"] = (
        archived_at.astimezone(timezone.utc).isoformat()
        if isinstance(archived_at, datetime)
        else archived_at
    )
    return payload


@router.post("/{cycle_id}/report-feedback")
async def submit_cycle_report_feedback(
    cycle_id: int,
    db: DB,
    body: CycleFeedbackRequest | None = None,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue != "binance":
        raise HTTPException(404, "Report not found")
    raw_note = body.note if body is not None else None
    if raw_note is not None and len(raw_note.strip()) > MAX_USER_NOTE_LEN:
        raise HTTPException(422, f"补充说明最多 {MAX_USER_NOTE_LEN} 字")
    if not await db.fetchval("SELECT to_regclass('library_cycle_reports') IS NOT NULL"):
        raise HTTPException(404, "Report not found")
    result = await submit_report_feedback(db, cycle_id, raw_note)
    if result is None:
        raise HTTPException(404, "Report not found")
    return result


@router.post("/{cycle_id}/analysis", status_code=202)
async def regenerate(
    cycle_id: int,
    db: DB,
    request: Request = None,  # type: ignore[assignment]
):
    venue = request_venue(request) if request is not None else "okx"
    if venue == "binance":
        exists = await db.fetchval(
            f"""SELECT EXISTS(
                    SELECT FROM library_cycles c
                    {_BINANCE_SINGLE_WIN_JOINS}
                    WHERE c.id=$1 AND {COMPLETE}
                      AND c.end_at IS NOT NULL
                      AND c.copied_through >= win.win_end
                      AND {_BINANCE_REVIEWED_SQL}
                )""",
            cycle_id,
        )
    else:
        exists = await db.fetchval(
            f"SELECT EXISTS(SELECT FROM library_cycles c WHERE c.id=$1 AND {COMPLETE})",
            cycle_id,
        )
    if not exists:
        raise HTTPException(404, "Cycle not found")
    await db.execute(
        """INSERT INTO library_cycle_analyses (cycle_id) VALUES ($1)
           ON CONFLICT (cycle_id) DO UPDATE SET status='pending', attempts=0,
               next_at=now(), error=NULL
           WHERE library_cycle_analyses.status IN ('completed','failed')""",
        cycle_id,
    )
    return Response(status_code=202)

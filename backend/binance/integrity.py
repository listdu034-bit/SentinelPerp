"""Read-only periodic data integrity checks for Binance tables."""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import asyncpg
import structlog

from backend.binance.features import (
    _CO_MODES_SQL,
    LIVE_MINUTE_START,
    MINUTE,
    TOP_ACCOUNT_LIVE_START,
    build_feature_row,
    ceil_minute,
    floor_minute,
    get_top_account_live_start,
    load_minute,
)
from backend.binance.features_proof import compare_feature_rows
from backend.config.settings import venue_cache_key
from backend.storage.collection_modes import (
    QUERY as _PUBLIC_MODES_BASE_SQL,
)
from backend.storage.collection_modes import candles_only, index_by_symbol

log = structlog.get_logger(__name__)

INTEGRITY_REDIS_KEY = "integrity:runs"
INTEGRITY_MAX_RUNS = 96
INTEGRITY_SCHEDULE_MINUTES = frozenset({2, 17, 32, 47})
INTEGRITY_TOTAL_TIMEOUT_SECONDS = 25.0
BINANCE_INTEGRITY_CHECKS = (
    "missing_candles",
    "missing_features",
    "bad_ohlc",
    "late_final",
    "missing_book",
    "missing_oi",
    "missing_ratio",
    "recompute",
)
LS_RATIO_TO_STATUS: Mapping[str, str] = {
    "account_ls_ratio": "account_ls_status",
    "top_position_ls_ratio": "top_position_ls_status",
    "top_account_ls_ratio": "top_account_ls_status",
}
LS_STATUS_COLUMNS = frozenset(LS_RATIO_TO_STATUS.values())
_TIER_FLIP_STATUSES = frozenset({"VALID", "STALE"})
VALID_FUNDING_INTERVALS = frozenset({1, 2, 4, 8})
_CVD_MODE_FLIP_STATUSES = frozenset({None, "INCOMPLETE_DAY"})
_RECOMPUTE_YIELD_EVERY = 25
TIER_CHANGE_TOLERANCE = timedelta(minutes=20)
NEW_ACTIVE_GRACE = timedelta(minutes=10)
MAX_SYMBOLS = 20
MAX_MINUTES = 10
MAX_SOURCE_GAP_EXAMPLES = 10

_WINDOW_LAG = timedelta(minutes=8)
_WINDOW_LOOKBACK = timedelta(hours=2)
_LATE_FINAL_LAG = timedelta(minutes=10)
_RATIO_LAG = timedelta(minutes=25)
_SOURCE_GAP_LOOKAHEAD = timedelta(minutes=60)
_RECOMPUTE_MIN_AGE = timedelta(minutes=15)
_RECOMPUTE_MAX_AGE = timedelta(minutes=75)
_REDIS_PERSIST_TIMEOUT_SECONDS = 2.0

_ACTIVE_SYMBOLS_SQL = (
    "SELECT symbol, onboard_at, first_seen_at "
    "FROM public.bn_symbols "
    "WHERE status = 'active' "
    "ORDER BY symbol"
)

_MISSING_CANDLES_COUNTS_SQL = (
    "SELECT symbol, count(*)::int AS cnt "
    "FROM public.bn_kline_1m "
    "WHERE time >= $1::timestamptz AND time < $2::timestamptz "
    "AND symbol = ANY($3::text[]) "
    "GROUP BY symbol"
)

_MISSING_CANDLES_DETAIL_SQL = f"""
WITH violations AS (
    SELECT u.symbol, m AS minute
    FROM unnest($3::text[], $4::timestamptz[]) AS u(symbol, coin_start)
    CROSS JOIN LATERAL generate_series(
        u.coin_start,
        $2::timestamptz - interval '1 minute',
        interval '1 minute'
    ) AS m
    WHERE NOT EXISTS (
        SELECT 1 FROM public.bn_kline_1m k
        WHERE k.symbol = u.symbol
          AND k.time = m
          AND k.time >= $1::timestamptz AND k.time < $2::timestamptz
    )
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_MISSING_FEATURES_SQL = f"""
WITH violations AS (
    SELECT k.symbol, k.time AS minute
    FROM public.bn_kline_1m k
    JOIN unnest($3::text[], $4::timestamptz[]) AS u(symbol, coin_start)
      ON u.symbol = k.symbol AND k.time >= u.coin_start
    WHERE k.time >= $1::timestamptz AND k.time < $2::timestamptz
      AND NOT EXISTS (
          SELECT 1 FROM bn.market_features_1m f
          WHERE f.symbol = k.symbol
            AND f.time = k.time
            AND f.time >= $1::timestamptz AND f.time < $2::timestamptz
      )
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_BAD_OHLC_SQL = f"""
WITH violations AS (
    SELECT symbol, time AS minute
    FROM public.bn_kline_1m
    WHERE time >= $1::timestamptz AND time < $2::timestamptz
      AND (
          open <= 0
          OR high <= 0
          OR low <= 0
          OR close <= 0
          OR high < greatest(open, close)
          OR low > least(open, close)
          OR low > high
          OR volume < 0
          OR quote_volume < 0
          OR taker_buy_volume < 0
          OR taker_buy_volume > volume
          OR taker_buy_quote_volume < 0
          OR taker_buy_quote_volume > quote_volume
      )
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_LATE_FINAL_SQL = f"""
WITH violations AS (
    SELECT f.symbol, f.time AS minute
    FROM bn.market_features_1m f
    JOIN unnest($3::text[], $4::timestamptz[]) AS u(symbol, coin_start)
      ON u.symbol = f.symbol AND f.time >= u.coin_start
    WHERE f.time >= $1::timestamptz AND f.time < $2::timestamptz
      AND f.is_final IS NOT TRUE
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_MISSING_BOOK_COUNTS_SQL = (
    "SELECT symbol, count(*)::int AS cnt "
    "FROM public.bn_book_1m "
    "WHERE time >= $1::timestamptz AND time < $2::timestamptz "
    "AND symbol = ANY($3::text[]) "
    "GROUP BY symbol"
)

_MISSING_BOOK_DETAIL_SQL = f"""
WITH violations AS (
    SELECT u.symbol, m AS minute
    FROM unnest($3::text[], $4::timestamptz[]) AS u(symbol, coin_start)
    CROSS JOIN LATERAL generate_series(
        u.coin_start,
        $2::timestamptz - interval '1 minute',
        interval '1 minute'
    ) AS m
    WHERE NOT EXISTS (
        SELECT 1 FROM public.collection_modes cm
        WHERE cm.symbol = u.symbol
          AND cm.mode = 'candles_only'
          AND cm.valid_from <= m
          AND (cm.valid_to IS NULL OR m < cm.valid_to)
    )
    AND NOT EXISTS (
        SELECT 1 FROM public.bn_book_1m b
        WHERE b.symbol = u.symbol
          AND b.time = m
          AND b.time >= $1::timestamptz AND b.time < $2::timestamptz
    )
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_MISSING_OI_COUNTS_SQL = (
    "SELECT symbol, count(*)::int AS cnt "
    "FROM public.bn_open_interest "
    "WHERE time >= $1::timestamptz AND time < $2::timestamptz "
    "AND symbol = ANY($3::text[]) "
    "GROUP BY symbol"
)

_MISSING_OI_DETAIL_SQL = f"""
WITH violations AS (
    SELECT u.symbol, m AS minute
    FROM unnest($3::text[], $4::timestamptz[]) AS u(symbol, coin_start)
    CROSS JOIN LATERAL generate_series(
        u.coin_start,
        $2::timestamptz - interval '1 minute',
        interval '1 minute'
    ) AS m
    WHERE NOT EXISTS (
        SELECT 1 FROM public.collection_modes cm
        WHERE cm.symbol = u.symbol
          AND cm.mode = 'candles_only'
          AND cm.valid_from <= m
          AND (cm.valid_to IS NULL OR m < cm.valid_to)
    )
    AND NOT EXISTS (
        SELECT 1 FROM public.bn_open_interest oi
        WHERE oi.symbol = u.symbol
          AND oi.time = m
          AND oi.time >= $1::timestamptz AND oi.time < $2::timestamptz
    )
)
SELECT
    count(*)::int AS count,
    count(DISTINCT minute)::int AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes
FROM violations
"""

_MISSING_RATIO_COUNTS_SQL = """
SELECT symbol, count(*)::int AS cnt
FROM (
    SELECT symbol, time
    FROM public.bn_ratios_5m
    WHERE time >= $1::timestamptz AND time < $2::timestamptz
      AND symbol = ANY($3::text[])
      AND (
          metric IN ('global_account', 'top_position')
          OR (metric = 'top_account' AND time >= $4::timestamptz)
      )
    GROUP BY symbol, time
    HAVING count(DISTINCT metric) = CASE
        WHEN time >= $4::timestamptz THEN 3
        ELSE 2
    END
) complete_slots
GROUP BY symbol
"""

_MISSING_RATIO_DETAIL_SQL = f"""
WITH missing_metrics AS (
    SELECT
        u.symbol,
        m AS minute,
        EXISTS (
            SELECT 1 FROM public.bn_ratios_5m r
            WHERE r.symbol = u.symbol
              AND r.metric = mt.metric
              AND r.time > m
              AND r.time <= m + interval '60 minutes'
              AND r.time > $1::timestamptz
              AND r.time <= $6::timestamptz
        ) AS is_source_gap
    FROM unnest($3::text[], $4::timestamptz[]) AS u(symbol, slot_start)
    CROSS JOIN LATERAL generate_series(
        u.slot_start,
        $5::timestamptz,
        interval '5 minutes'
    ) AS m
    CROSS JOIN (
        VALUES
            ('global_account'::text),
            ('top_position'::text),
            ('top_account'::text)
    ) AS mt(metric)
    WHERE (mt.metric <> 'top_account' OR m >= $7::timestamptz)
      AND NOT EXISTS (
          SELECT 1 FROM public.collection_modes cm
          WHERE cm.symbol = u.symbol
            AND cm.mode = 'candles_only'
            AND cm.valid_from <= m
            AND (cm.valid_to IS NULL OR m < cm.valid_to)
      )
      AND NOT EXISTS (
          SELECT 1 FROM public.bn_ratios_5m r
          WHERE r.symbol = u.symbol
            AND r.metric = mt.metric
            AND r.time = m
            AND r.time >= $1::timestamptz AND r.time < $2::timestamptz
      )
),
classified_slots AS (
    SELECT
        symbol,
        minute,
        bool_and(is_source_gap) AS all_source_gaps
    FROM missing_metrics
    GROUP BY symbol, minute
),
violations AS (
    SELECT symbol, minute
    FROM classified_slots
    WHERE NOT all_source_gaps
),
source_gaps AS (
    SELECT symbol, minute
    FROM classified_slots
    WHERE all_source_gaps
),
source_gap_sample AS (
    SELECT symbol, minute
    FROM source_gaps
    ORDER BY minute, symbol
    LIMIT {MAX_SOURCE_GAP_EXAMPLES}
)
SELECT
    (SELECT count(*)::int FROM violations) AS count,
    (SELECT count(DISTINCT minute)::int FROM violations) AS minute_count,
    ARRAY(
        SELECT DISTINCT symbol FROM violations ORDER BY symbol LIMIT {MAX_SYMBOLS}
    ) AS symbols,
    ARRAY(
        SELECT DISTINCT minute FROM violations ORDER BY minute LIMIT {MAX_MINUTES}
    ) AS minutes,
    (SELECT count(*)::int FROM source_gaps) AS source_gap_count,
    ARRAY(
        SELECT symbol FROM source_gap_sample ORDER BY minute, symbol
    ) AS source_gap_symbols,
    ARRAY(
        SELECT minute FROM source_gap_sample ORDER BY minute, symbol
    ) AS source_gap_minutes
"""

_RECOMPUTE_CANDIDATES_SQL = (
    "SELECT DISTINCT time FROM bn.market_features_1m "
    "WHERE is_final IS TRUE AND data_source = 'live' "
    "AND time >= $1::timestamptz AND time <= $2::timestamptz "
    "ORDER BY time"
)

_RECOMPUTE_STORED_SQL = (
    "SELECT * FROM bn.market_features_1m "
    "WHERE time = $1::timestamptz AND is_final IS TRUE AND data_source = 'live'"
)

_TIER_CHANGES_SQL = (
    "SELECT DISTINCT symbol FROM public.bn_symbol_tier_changes "
    "WHERE symbol = ANY($1::text[]) "
    "AND changed_at >= $2::timestamptz AND changed_at <= $3::timestamptz"
)

_FUNDING_INTERVAL_CHANGES_SQL = (
    "SELECT symbol, funding_interval_changed_at FROM public.bn_symbols "
    "WHERE symbol = ANY($1::text[]) "
    "AND funding_interval_changed_at IS NOT NULL "
    "AND funding_interval_changed_at > $2::timestamptz"
)

_ALL_COLLECTION_MODES_SQL = _PUBLIC_MODES_BASE_SQL.replace(
    "FROM collection_modes", "FROM public.collection_modes"
)


@dataclass(frozen=True)
class _IntegrityScope:
    now_utc: datetime
    now_min: datetime
    start: datetime
    end: datetime
    coin_starts: dict[str, datetime]
    co_modes: dict[str, list[dict[str, Any]]]


def _as_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _floor_5m(ts: datetime) -> datetime:
    m = floor_minute(ts)
    return m - timedelta(minutes=m.minute % 5)


def _ceil_5m(ts: datetime) -> datetime:
    m = ceil_minute(ts)
    rem = m.minute % 5
    return m if rem == 0 else m + timedelta(minutes=5 - rem)


def _format_failure(
    count: int,
    symbols: list[str] | tuple[str, ...],
    minutes: list[datetime] | tuple[datetime, ...],
    *,
    minute_count: int | None = None,
) -> dict[str, Any] | None:
    if count <= 0:
        return None
    unique_symbols = sorted({str(s) for s in symbols})[:MAX_SYMBOLS]
    all_unique_minutes = sorted({_as_utc(m) for m in minutes})
    unique_minutes = all_unique_minutes[:MAX_MINUTES]
    resolved_minute_count = (
        int(minute_count) if minute_count is not None else len(all_unique_minutes)
    )
    return {
        "count": int(count),
        "minute_count": resolved_minute_count,
        "symbols": unique_symbols,
        "minutes": [m.isoformat() for m in unique_minutes],
    }


def _failure_from_row(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if row is None or not row["count"]:
        return None
    raw_mc = row.get("minute_count") if hasattr(row, "get") else None
    if raw_mc is None and "minute_count" in row:
        raw_mc = row["minute_count"]
    return _format_failure(
        int(row["count"]),
        list(row["symbols"] or ()),
        list(row["minutes"] or ()),
        minute_count=int(raw_mc) if raw_mc is not None else None,
    )


def _format_source_gaps(
    count: int,
    symbols: list[str] | tuple[str, ...],
    minutes: list[datetime] | tuple[datetime, ...],
) -> dict[str, Any]:
    if count <= 0:
        return {"count": 0, "examples": []}
    pairs = sorted(
        {(_as_utc(m), str(s)) for s, m in zip(symbols, minutes, strict=False)},
        key=lambda item: (item[0], item[1]),
    )[:MAX_SOURCE_GAP_EXAMPLES]
    return {
        "count": int(count),
        "examples": [
            {"symbol": sym, "time": minute.isoformat()} for minute, sym in pairs
        ],
    }


def _source_gaps_from_row(row: Mapping[str, Any] | None) -> dict[str, Any]:
    if row is None:
        return {"count": 0, "examples": []}
    raw_count = row.get("source_gap_count") if hasattr(row, "get") else None
    if raw_count is None and "source_gap_count" in row:
        raw_count = row["source_gap_count"]
    count = int(raw_count or 0)
    if count <= 0:
        return {"count": 0, "examples": []}
    raw_syms = (
        row.get("source_gap_symbols")
        if hasattr(row, "get")
        else row["source_gap_symbols"]
        if "source_gap_symbols" in row
        else None
    )
    raw_mins = (
        row.get("source_gap_minutes")
        if hasattr(row, "get")
        else row["source_gap_minutes"]
        if "source_gap_minutes" in row
        else None
    )
    return _format_source_gaps(
        count,
        list(raw_syms or ()),
        list(raw_mins or ()),
    )


@asynccontextmanager
async def _readonly_tx(
    pool: Any,
    *,
    timeout_seconds: float,
    repeatable_read: bool = False,
):
    timeout_ms = max(1, int(timeout_seconds * 1000))
    async with pool.acquire() as conn:
        tx_kwargs: dict[str, Any] = {"readonly": True}
        if repeatable_read:
            tx_kwargs["isolation"] = "repeatable_read"
        async with conn.transaction(**tx_kwargs):
            await conn.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
            yield conn


def _build_scope(
    now_utc: datetime,
    sym_rows: list[Mapping[str, Any]],
    co_rows: list[Mapping[str, Any]],
) -> _IntegrityScope:
    now_min = floor_minute(now_utc)
    end = now_min - _WINDOW_LAG
    start = max(LIVE_MINUTE_START, end - _WINDOW_LOOKBACK)
    active_grace_cutoff = now_utc - NEW_ACTIVE_GRACE

    coin_starts: dict[str, datetime] = {}
    if start < end:
        for row in sym_rows:
            first_seen = row["first_seen_at"]
            if first_seen is not None and _as_utc(first_seen) > active_grace_cutoff:
                continue
            coin_start = start
            onboard_at = row["onboard_at"]
            if onboard_at is not None:
                coin_start = max(coin_start, ceil_minute(_as_utc(onboard_at)))
            if first_seen is not None:
                coin_start = max(coin_start, ceil_minute(_as_utc(first_seen)))
            if coin_start < end:
                coin_starts[str(row["symbol"])] = coin_start

    co_modes = index_by_symbol([dict(r) for r in co_rows])
    return _IntegrityScope(
        now_utc=now_utc,
        now_min=now_min,
        start=start,
        end=end,
        coin_starts=coin_starts,
        co_modes=co_modes,
    )


async def _load_scope(
    pool: Any, now_utc: datetime, *, timeout_seconds: float
) -> _IntegrityScope:
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        sym_rows = await conn.fetch(_ACTIVE_SYMBOLS_SQL)
        co_rows = await conn.fetch(_CO_MODES_SQL)
    return _build_scope(now_utc, sym_rows, co_rows)


def _collected_slot_plan(
    scope: _IntegrityScope,
    *,
    window_end: datetime,
    step_minutes: int,
    exclude_candles_only: bool,
) -> tuple[datetime, datetime, dict[str, datetime], dict[str, int], set[str]] | None:
    if scope.start >= window_end or not scope.coin_starts:
        return None
    step = timedelta(minutes=step_minutes)
    align_ceil = _ceil_5m if step_minutes == 5 else ceil_minute
    align_floor = _floor_5m if step_minutes == 5 else floor_minute
    first_window_slot = align_ceil(scope.start)
    last_slot = align_floor(window_end - MINUTE)
    if first_window_slot > last_slot:
        return None

    slot_starts: dict[str, datetime] = {}
    expected: dict[str, int] = {}
    force_detail: set[str] = set()
    step_seconds = step_minutes * 60

    for sym, coin_start in scope.coin_starts.items():
        slot_start = align_ceil(coin_start)
        if slot_start > last_slot:
            continue
        total_slots = int((last_slot - slot_start).total_seconds() // step_seconds) + 1
        if exclude_candles_only and sym in scope.co_modes:
            collected = 0
            cur = slot_start
            while cur <= last_slot:
                if not candles_only(scope.co_modes, sym, cur):
                    collected += 1
                cur += step
            if collected == 0:
                continue
            slot_starts[sym] = slot_start
            expected[sym] = collected
            if collected < total_slots or slot_start > first_window_slot:
                force_detail.add(sym)
        else:
            slot_starts[sym] = slot_start
            expected[sym] = total_slots
            if slot_start > first_window_slot:
                force_detail.add(sym)

    if not slot_starts:
        return None
    return first_window_slot, last_slot, slot_starts, expected, force_detail


async def _check_two_step_1m(
    pool: Any,
    scope: _IntegrityScope,
    *,
    timeout_seconds: float,
    counts_sql: str,
    detail_sql: str,
    exclude_candles_only: bool,
) -> dict[str, Any] | None:
    plan = _collected_slot_plan(
        scope,
        window_end=scope.end,
        step_minutes=1,
        exclude_candles_only=exclude_candles_only,
    )
    if plan is None:
        return None
    _, _, slot_starts, expected, force_detail = plan
    symbols = list(slot_starts)
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        count_rows = await conn.fetch(counts_sql, scope.start, scope.end, symbols)
        counts = {str(r["symbol"]): int(r["cnt"]) for r in count_rows}
        deficient = [
            sym
            for sym in symbols
            if counts.get(sym, 0) < expected[sym] or sym in force_detail
        ]
        if not deficient:
            return None
        row = await conn.fetchrow(
            detail_sql,
            scope.start,
            scope.end,
            deficient,
            [slot_starts[s] for s in deficient],
        )
    return _failure_from_row(row)


async def _check_missing_candles(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    return await _check_two_step_1m(
        pool,
        scope,
        timeout_seconds=timeout_seconds,
        counts_sql=_MISSING_CANDLES_COUNTS_SQL,
        detail_sql=_MISSING_CANDLES_DETAIL_SQL,
        exclude_candles_only=False,
    )


async def _check_missing_features(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    if scope.start >= scope.end or not scope.coin_starts:
        return None
    symbols = list(scope.coin_starts)
    starts = [scope.coin_starts[s] for s in symbols]
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        row = await conn.fetchrow(
            _MISSING_FEATURES_SQL, scope.start, scope.end, symbols, starts
        )
    return _failure_from_row(row)


async def _check_bad_ohlc(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    if scope.start >= scope.end:
        return None
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        row = await conn.fetchrow(_BAD_OHLC_SQL, scope.start, scope.end)
    return _failure_from_row(row)


async def _check_late_final(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    late_end = min(scope.end, scope.now_min - _LATE_FINAL_LAG)
    if scope.start >= late_end or not scope.coin_starts:
        return None
    eligible = [
        (sym, c_start)
        for sym, c_start in scope.coin_starts.items()
        if c_start < late_end
    ]
    if not eligible:
        return None
    symbols = [sym for sym, _ in eligible]
    starts = [c_start for _, c_start in eligible]
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        row = await conn.fetchrow(
            _LATE_FINAL_SQL, scope.start, late_end, symbols, starts
        )
    return _failure_from_row(row)


async def _check_missing_book(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    return await _check_two_step_1m(
        pool,
        scope,
        timeout_seconds=timeout_seconds,
        counts_sql=_MISSING_BOOK_COUNTS_SQL,
        detail_sql=_MISSING_BOOK_DETAIL_SQL,
        exclude_candles_only=True,
    )


async def _check_missing_oi(
    pool: Any, scope: _IntegrityScope, *, timeout_seconds: float
) -> dict[str, Any] | None:
    return await _check_two_step_1m(
        pool,
        scope,
        timeout_seconds=timeout_seconds,
        counts_sql=_MISSING_OI_COUNTS_SQL,
        detail_sql=_MISSING_OI_DETAIL_SQL,
        exclude_candles_only=True,
    )


def _effective_top_account_live_start(override: datetime | None = None) -> datetime:
    if override is not None:
        return _as_utc(override)
    env_start = get_top_account_live_start()
    if env_start != TOP_ACCOUNT_LIVE_START:
        return _as_utc(env_start)
    return _as_utc(TOP_ACCOUNT_LIVE_START)


async def _check_missing_ratio(
    pool: Any,
    scope: _IntegrityScope,
    *,
    timeout_seconds: float,
    meta: dict[str, Any] | None = None,
    top_account_live_start: datetime | None = None,
) -> dict[str, Any] | None:
    if meta is not None:
        meta["source_gaps"] = {"count": 0, "examples": []}
    ratio_end = min(scope.end, scope.now_min - _RATIO_LAG)
    plan = _collected_slot_plan(
        scope,
        window_end=ratio_end,
        step_minutes=5,
        exclude_candles_only=True,
    )
    if plan is None:
        return None
    first_window_slot, last_slot, slot_starts, expected, force_detail = plan
    symbols = list(slot_starts)
    ta_live_start = _effective_top_account_live_start(top_account_live_start)
    async with _readonly_tx(pool, timeout_seconds=timeout_seconds) as conn:
        count_rows = await conn.fetch(
            _MISSING_RATIO_COUNTS_SQL,
            first_window_slot,
            ratio_end,
            symbols,
            ta_live_start,
        )
        counts = {str(r["symbol"]): int(r["cnt"]) for r in count_rows}
        deficient = [
            sym
            for sym in symbols
            if counts.get(sym, 0) < expected[sym] or sym in force_detail
        ]
        if not deficient:
            return None
        row = await conn.fetchrow(
            _MISSING_RATIO_DETAIL_SQL,
            first_window_slot,
            ratio_end,
            deficient,
            [slot_starts[s] for s in deficient],
            last_slot,
            last_slot + _SOURCE_GAP_LOOKAHEAD,
            ta_live_start,
        )
    if meta is not None:
        meta["source_gaps"] = _source_gaps_from_row(row)
    return _failure_from_row(row)


def _row_get(row: Mapping[str, Any], key: str) -> Any:
    return row[key] if key in row else None


def _had_recent_tier_change(
    symbol: str,
    minute: datetime,
    now_utc: datetime,
    tier_change_symbols: set[str],
    tier_since: datetime | None,
) -> bool:
    if symbol in tier_change_symbols:
        return True
    if tier_since is not None:
        changed = _as_utc(tier_since)
        m = _as_utc(minute)
        upper = max(_as_utc(now_utc), m + TIER_CHANGE_TOLERANCE)
        return (m - TIER_CHANGE_TOLERANCE) <= changed <= upper
    return False


def _had_same_day_mode_change(
    symbol: str,
    minute: datetime,
    modes_by_symbol: Mapping[str, list[dict[str, Any]]],
) -> bool:
    rows = modes_by_symbol.get(symbol)
    if not rows:
        return False
    m = _as_utc(minute)
    day_end = m.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    for row in rows:
        for field in ("valid_from", "valid_to", "created_at"):
            ts = _row_get(row, field)
            if ts is not None:
                ts_utc = _as_utc(ts)
                if m < ts_utc < day_end:
                    return True
    return False


def _is_valid_stale_flip(diff: Any) -> bool:
    if not isinstance(diff, Mapping):
        return False
    return {diff.get("stored"), diff.get("recomputed")} == _TIER_FLIP_STATUSES


def _is_valid_funding_interval(value: Any) -> bool:
    return not isinstance(value, bool) and value in VALID_FUNDING_INTERVALS


def _is_valid_funding_interval_diff(diff: Any) -> bool:
    if not isinstance(diff, Mapping):
        return False
    return _is_valid_funding_interval(diff.get("stored")) and (
        _is_valid_funding_interval(diff.get("recomputed"))
    )


def _is_valid_cvd_mode_flip(diff: Any) -> bool:
    if not isinstance(diff, Mapping):
        return False
    return {diff.get("stored"), diff.get("recomputed")} == _CVD_MODE_FLIP_STATUSES


def _should_ignore_recompute_diff(
    diffs: Mapping[str, Any],
    *,
    had_recent_tier_change: bool,
    had_later_funding_interval_change: bool = False,
    had_same_day_mode_change: bool = False,
) -> bool:
    if not diffs:
        return False
    for col, diff in diffs.items():
        if col == "funding_interval_hours":
            if not (
                had_later_funding_interval_change
                and _is_valid_funding_interval_diff(diff)
            ):
                return False
            continue
        if col == "cvd_status":
            if not (had_same_day_mode_change and _is_valid_cvd_mode_flip(diff)):
                return False
            continue
        if col == "cvd":
            if not had_same_day_mode_change or "cvd_status" not in diffs:
                return False
            cvd_status_diff = diffs["cvd_status"]
            if not _is_valid_cvd_mode_flip(cvd_status_diff) or not isinstance(
                diff, Mapping
            ):
                return False
            stored_cvd, fresh_cvd = diff.get("stored"), diff.get("recomputed")
            if cvd_status_diff["stored"] == "INCOMPLETE_DAY":
                if stored_cvd is not None or fresh_cvd is None:
                    return False
            elif fresh_cvd is not None or stored_cvd is None:
                return False
            continue
        if not had_recent_tier_change:
            return False
        if col in LS_STATUS_COLUMNS:
            if not _is_valid_stale_flip(diff):
                return False
            continue
        status_col = LS_RATIO_TO_STATUS.get(col)
        if status_col is None or status_col not in diffs:
            return False
        status_diff = diffs[status_col]
        if not _is_valid_stale_flip(status_diff) or not isinstance(diff, Mapping):
            return False
        stored_ratio, fresh_ratio = diff.get("stored"), diff.get("recomputed")
        if status_diff["stored"] == "STALE":
            if stored_ratio is not None or fresh_ratio is None:
                return False
        elif fresh_ratio is not None or stored_ratio is None:
            return False
    return True


async def _check_recompute(
    pool: Any,
    scope: _IntegrityScope,
    *,
    timeout_seconds: float,
    seed: int | None = None,
    meta: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    recompute_start = max(LIVE_MINUTE_START, scope.now_min - _RECOMPUTE_MAX_AGE)
    recompute_end = scope.now_min - _RECOMPUTE_MIN_AGE
    if recompute_start > recompute_end:
        return None

    async with _readonly_tx(
        pool, timeout_seconds=timeout_seconds, repeatable_read=True
    ) as conn:
        cand_rows = await conn.fetch(
            _RECOMPUTE_CANDIDATES_SQL, recompute_start, recompute_end
        )
        if not cand_rows:
            return None
        minute = _as_utc(random.Random(seed).choice([r["time"] for r in cand_rows]))
        stored_rows = await conn.fetch(_RECOMPUTE_STORED_SQL, minute)
        if not stored_rows:
            return None
        if meta is not None:
            meta["recompute_minute"] = minute.isoformat()
            meta["recompute_rows"] = len(stored_rows)
        stored = {str(r["symbol"]): dict(r) for r in stored_rows}
        symbols = list(stored)
        sources = await load_minute(conn, minute, symbols=symbols)
        tier_rows = await conn.fetch(
            _TIER_CHANGES_SQL,
            symbols,
            minute - TIER_CHANGE_TOLERANCE,
            max(scope.now_utc, minute + TIER_CHANGE_TOLERANCE),
        )
        tier_change_symbols = {str(r["symbol"]) for r in tier_rows}
        interval_rows = await conn.fetch(
            _FUNDING_INTERVAL_CHANGES_SQL,
            symbols,
            minute,
        )
        funding_interval_changed_symbols = {
            str(r["symbol"])
            for r in interval_rows
            if (changed_at := _row_get(r, "funding_interval_changed_at")) is not None
            and _as_utc(changed_at) > minute
        }
        mode_rows = await conn.fetch(_ALL_COLLECTION_MODES_SQL)
        modes_by_symbol = index_by_symbol([dict(r) for r in mode_rows])

    diff_symbols: list[str] = []
    for idx, (sym, st) in enumerate(stored.items(), start=1):
        if idx % _RECOMPUTE_YIELD_EVERY == 0:
            await asyncio.sleep(0)
        src = sources.get(sym)
        if src is None:
            diff_symbols.append(sym)
            continue
        fresh = build_feature_row(sym, minute, src, is_final=True)
        diffs = compare_feature_rows(st, fresh)
        if not diffs:
            continue
        if _should_ignore_recompute_diff(
            diffs,
            had_recent_tier_change=_had_recent_tier_change(
                sym, minute, scope.now_utc, tier_change_symbols, src.get("tier_since")
            ),
            had_later_funding_interval_change=sym in funding_interval_changed_symbols,
            had_same_day_mode_change=_had_same_day_mode_change(
                sym, minute, modes_by_symbol
            ),
        ):
            continue
        diff_symbols.append(sym)

    if not diff_symbols:
        return None
    return _format_failure(len(diff_symbols), diff_symbols, [minute], minute_count=1)


async def _run_single_check(
    name: str,
    pool: Any,
    scope: _IntegrityScope,
    *,
    timeout_seconds: float,
    seed: int | None,
    meta: dict[str, Any] | None = None,
    top_account_live_start: datetime | None = None,
) -> dict[str, Any] | None:
    if name == "missing_candles":
        return await _check_missing_candles(
            pool, scope, timeout_seconds=timeout_seconds
        )
    if name == "missing_features":
        return await _check_missing_features(
            pool, scope, timeout_seconds=timeout_seconds
        )
    if name == "bad_ohlc":
        return await _check_bad_ohlc(pool, scope, timeout_seconds=timeout_seconds)
    if name == "late_final":
        return await _check_late_final(pool, scope, timeout_seconds=timeout_seconds)
    if name == "missing_book":
        return await _check_missing_book(pool, scope, timeout_seconds=timeout_seconds)
    if name == "missing_oi":
        return await _check_missing_oi(pool, scope, timeout_seconds=timeout_seconds)
    if name == "missing_ratio":
        return await _check_missing_ratio(
            pool,
            scope,
            timeout_seconds=timeout_seconds,
            meta=meta,
            top_account_live_start=top_account_live_start,
        )
    if name == "recompute":
        return await _check_recompute(
            pool, scope, timeout_seconds=timeout_seconds, seed=seed, meta=meta
        )
    raise ValueError(f"Unknown Binance integrity check: {name}")


def _redis_conn(redis: Any) -> Any:
    if redis is None:
        return None
    if hasattr(redis, "lpush"):
        return redis
    conn_fn = getattr(redis, "connection", None)
    return conn_fn() if callable(conn_fn) else None


async def _persist_integrity_run(redis: Any, record: Mapping[str, Any]) -> None:
    key = venue_cache_key(INTEGRITY_REDIS_KEY, "binance")
    try:
        conn = _redis_conn(redis)
        if conn is None:
            return
        payload = json.dumps(record, default=lambda value: value.isoformat())
        async with asyncio.timeout(_REDIS_PERSIST_TIMEOUT_SECONDS):
            await conn.lpush(key, payload)
            await conn.ltrim(key, 0, INTEGRITY_MAX_RUNS - 1)
    except Exception:
        log.warning("binance_integrity_redis_persist_failed", key=key, exc_info=True)


async def run_binance_integrity(
    pool: Any,
    *,
    now: datetime | None = None,
    total_timeout: float = INTEGRITY_TOTAL_TIMEOUT_SECONDS,
    seed: int | None = None,
    clock: Callable[[], float] = monotonic,
    top_account_live_start: datetime | None = None,
) -> dict[str, Any]:
    """Run all Binance read-only integrity checks within a bounded total timeout."""
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    t0 = clock()
    deadline = t0 + total_timeout
    failures: dict[str, dict[str, Any]] = {}
    errors: dict[str, str] = {}
    durations_ms: dict[str, float] = {}
    recompute_meta: dict[str, Any] = {
        "recompute_minute": None,
        "recompute_rows": None,
    }
    source_gaps_meta: dict[str, Any] = {
        "source_gaps": {"count": 0, "examples": []},
    }

    remaining = deadline - clock()
    if remaining <= 0:
        for name in BINANCE_INTEGRITY_CHECKS:
            errors[name] = "TimeoutError"
            durations_ms[name] = 0.0
        return {
            "failures": failures,
            "errors": errors,
            "durations_ms": durations_ms,
            "recompute_minute": None,
            "recompute_rows": None,
            "source_gaps": source_gaps_meta["source_gaps"],
        }

    try:
        async with asyncio.timeout(remaining):
            scope = await _load_scope(pool, now_utc, timeout_seconds=remaining)
    except (TimeoutError, asyncpg.exceptions.QueryCanceledError):
        log.warning("binance_integrity_scope_timeout")
        for name in BINANCE_INTEGRITY_CHECKS:
            errors[name] = "TimeoutError"
            durations_ms[name] = 0.0
        return {
            "failures": failures,
            "errors": errors,
            "durations_ms": durations_ms,
            "recompute_minute": None,
            "recompute_rows": None,
            "source_gaps": source_gaps_meta["source_gaps"],
        }
    except Exception as exc:
        err_name = type(exc).__name__
        log.warning("binance_integrity_scope_failed", error=err_name, exc_info=True)
        for name in BINANCE_INTEGRITY_CHECKS:
            errors[name] = err_name
            durations_ms[name] = 0.0
        return {
            "failures": failures,
            "errors": errors,
            "durations_ms": durations_ms,
            "recompute_minute": None,
            "recompute_rows": None,
            "source_gaps": source_gaps_meta["source_gaps"],
        }

    for name in BINANCE_INTEGRITY_CHECKS:
        remaining = deadline - clock()
        if remaining <= 0:
            errors[name] = "TimeoutError"
            durations_ms[name] = 0.0
            continue
        check_t0 = clock()
        try:
            async with asyncio.timeout(remaining):
                check_kwargs: dict[str, Any] = {
                    "timeout_seconds": remaining,
                    "seed": seed,
                }
                if name == "missing_ratio":
                    check_kwargs["meta"] = source_gaps_meta
                    if top_account_live_start is not None:
                        check_kwargs["top_account_live_start"] = top_account_live_start
                elif name == "recompute":
                    check_kwargs["meta"] = recompute_meta
                failure = await _run_single_check(
                    name,
                    pool,
                    scope,
                    **check_kwargs,
                )
            if failure is not None:
                failures[name] = failure
        except (TimeoutError, asyncpg.exceptions.QueryCanceledError):
            errors[name] = "TimeoutError"
            log.warning("binance_integrity_check_timeout", check=name)
        except Exception as exc:
            err_name = type(exc).__name__
            errors[name] = err_name
            log.warning(
                "binance_integrity_check_failed",
                check=name,
                error=err_name,
                exc_info=True,
            )
        durations_ms[name] = round(max(0.0, (clock() - check_t0) * 1000.0), 1)

    source_gaps = source_gaps_meta["source_gaps"]
    log.info(
        "binance_integrity_summary",
        failures={k: v["count"] for k, v in failures.items()},
        errors=errors,
        durations_ms=durations_ms,
        recompute_minute=recompute_meta["recompute_minute"],
        recompute_rows=recompute_meta["recompute_rows"],
        source_gaps=source_gaps["count"],
        source_gap_examples=source_gaps["examples"],
    )
    return {
        "failures": failures,
        "errors": errors,
        "durations_ms": durations_ms,
        "recompute_minute": recompute_meta["recompute_minute"],
        "recompute_rows": recompute_meta["recompute_rows"],
        "source_gaps": source_gaps,
    }


async def run_and_record_binance_integrity(
    pool: Any,
    redis: Any,
    *,
    now: datetime | None = None,
    total_timeout: float = INTEGRITY_TOTAL_TIMEOUT_SECONDS,
    seed: int | None = None,
    clock: Callable[[], float] = monotonic,
    top_account_live_start: datetime | None = None,
) -> dict[str, Any]:
    """Run Binance integrity checks and persist the OKX-compatible run record."""
    began = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    t0 = clock()
    result = await run_binance_integrity(
        pool,
        now=began,
        total_timeout=total_timeout,
        seed=seed,
        clock=clock,
        top_account_live_start=top_account_live_start,
    )
    elapsed = max(0.0, clock() - t0)
    finished = (
        began + timedelta(seconds=elapsed)
        if now is not None
        else datetime.now(timezone.utc)
    )
    record: dict[str, Any] = {
        "time": began.isoformat(),
        "finished": finished.isoformat(),
        "failures": result["failures"],
        "errors": result["errors"],
        "durations_ms": result["durations_ms"],
        "checks": list(BINANCE_INTEGRITY_CHECKS),
        "queue": None,
        "recompute_minute": result["recompute_minute"],
        "recompute_rows": result["recompute_rows"],
        "source_gaps": result["source_gaps"],
    }
    await _persist_integrity_run(redis, record)
    return record

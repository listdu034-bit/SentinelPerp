"""Read-only cold-neon desk snapshots and chart series using local market data."""

import asyncio
import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from math import isfinite
from statistics import median
from typing import Any, Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.api.desk_ai import DeskAIStatusResponse, read_desk_ai_status
from backend.api.desk_balance import (
    BalanceRange,
    DeskBalanceResponse,
    read_desk_balance,
)
from backend.api.pipeline import pipeline_status, request_venue
from backend.api.schemas import PipelineStatusResponse
from backend.binance.features import LIVE_HOURLY_START, LIVE_MINUTE_START
from backend.config.settings import venue_cache_key, venue_exchange
from backend.features.hourly import floor_hour
from backend.library.open_cycles import derive_open_cycle_stage, read_open_cycles
from backend.opportunities.exit_signals import FORCE_CUSTOM_PLAN_SQL

router = APIRouter(prefix="/desk")
Bar = Literal["1H", "4H", "1D"]
STEPS = {"1H": timedelta(hours=1), "4H": timedelta(hours=4), "1D": timedelta(days=1)}
BAR_BUCKETS = {"1H": 36, "4H": 36, "1D": 36}

STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
LIVE_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '2s'"
DESK_DEFAULT_TIMEOUT_SECONDS = 4
DESK_WARMUP_TIMEOUT_SECONDS = 60
DESK_CACHE_KEY = "api:desk:v16"
DESK_CACHE_TTL = 10
DESK_STALE_CACHE_KEY = "api:desk:stale:v16"
DESK_STALE_CACHE_TTL = 900
DESK_SLOW_CACHE_KEY = "api:desk:slow:v4"
DESK_SLOW_CACHE_TTL = 60
DESK_LIVE_CACHE_TTL = 2
logger = logging.getLogger(__name__)


def _statement_timeout_sql(seconds: int) -> str:
    bounded = max(1, int(seconds))
    return f"SET LOCAL statement_timeout = '{bounded}s'"


BINANCE_QUOTES_KEY = "collector:binance:quotes"
BINANCE_QUOTE_MAX_AGE = timedelta(minutes=15)
BINANCE_DATA_SINCE = LIVE_MINUTE_START.strftime("%Y-%m-%dT%H:%M:%SZ")
BINANCE_TRADING_DISABLED_REASON = "当前数据源为币安，OKX 下单已停用"
FIRST_HOUR_SQL = "SELECT min(hour) FROM feature_hourly"
BREADTH_EXCLUDED_MAJORS = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})
SIGNAL_LOOKBACK = timedelta(days=7)
SIGNAL_TAG_LOOKBACK = timedelta(hours=24)
SIGNAL_MAX_ROWS = 30
SIGNAL_RULE_LABELS: Mapping[str, tuple[Literal["R1", "R2", "R3"], str]] = {
    "A": ("R1", "R1 做多进场"),
    "B": ("R2", "R2 做多离场"),
    "C": ("R3", "R3 溢价转空"),
}

CANDLES_ONLY_MODES_SQL = """
SELECT DISTINCT symbol
FROM public.collection_modes
WHERE mode = 'candles_only'
  AND valid_from <= $1
  AND (valid_to IS NULL OR $1 < valid_to)
"""

SHADOW_EVENTS_VISIBLE_SQL = """
SELECT 1
FROM pg_class
WHERE relname = 'shadow_signal_events'
  AND pg_table_is_visible(oid)
LIMIT 1
"""

RECENT_SIGNALS_SQL = """
SELECT id, signal, signal_group, side, symbol, t,
       coalesce(entry_price, price_c) AS trigger_price,
       paired_entry_price, paired_exit_reason, paired_done_at,
       snapshot
FROM shadow_signal_events
WHERE t >= $1::timestamptz
  AND t <= $2::timestamptz
  AND (
      (signal = 'A' AND signal_group = 'short_keg' AND side = 1)
      OR (signal = 'B' AND signal_group = 'crowded')
      OR (signal = 'C' AND signal_group = 'premium_flip' AND side = 1)
  )
ORDER BY t DESC, id DESC
LIMIT 200
"""

SIGNAL_HOURLY_MAX_SQL = """
SELECT max(s.max_hour) AS max_hour
FROM unnest($1::text[]) AS u(symbol)
LEFT JOIN LATERAL (
    SELECT max(h.hour) AS max_hour
    FROM feature_hourly h
    WHERE h.symbol = u.symbol
      AND h.hour >= $2::timestamptz
      AND h.hour <= $3::timestamptz
) s ON TRUE
"""

SIGNAL_LIVE_STATS_SQL = """
WITH evs AS (
    SELECT id, symbol, t
    FROM unnest($1::bigint[], $2::text[], $3::timestamptz[])
         AS u(id, symbol, t)
)
SELECT
    e.id,
    coalesce(
        tail.latest_price, mid.latest_price, head.latest_price
    ) AS latest_price,
    GREATEST(head.max_high, mid.max_high, tail.max_high) AS max_high,
    LEAST(head.min_low, mid.min_low, tail.min_low) AS min_low
FROM evs e
LEFT JOIN LATERAL (
    SELECT
        last(m.price_close, m.time) FILTER (
            WHERE m.price_close IS NOT NULL AND m.price_close > 0
        ) AS latest_price,
        max(coalesce(m.price_high, m.price_close)) FILTER (
            WHERE coalesce(m.price_high, m.price_close) > 0
        ) AS max_high,
        min(coalesce(m.price_low, m.price_close)) FILTER (
            WHERE coalesce(m.price_low, m.price_close) > 0
        ) AS min_low
    FROM market_features_1m m
    WHERE e.t < $6::timestamptz
      AND m.symbol = e.symbol
      AND m.time > $5::timestamptz
      AND m.time < $6::timestamptz
      AND m.time > e.t
      AND m.time < date_trunc('hour', e.t, 'UTC') + interval '1 hour'
) head ON TRUE
LEFT JOIN LATERAL (
    SELECT
        last(h.close, h.hour) FILTER (
            WHERE h.close IS NOT NULL AND h.close > 0
        ) AS latest_price,
        max(coalesce(h.high, h.close)) FILTER (
            WHERE coalesce(h.high, h.close) > 0
        ) AS max_high,
        min(coalesce(h.low, h.close)) FILTER (
            WHERE coalesce(h.low, h.close) > 0
        ) AS min_low
    FROM feature_hourly h
    WHERE h.symbol = e.symbol
      AND h.hour >= date_trunc('hour', e.t, 'UTC') + interval '1 hour'
      AND h.hour < $6::timestamptz
) mid ON TRUE
LEFT JOIN LATERAL (
    SELECT
        last(m.price_close, m.time) FILTER (
            WHERE m.price_close IS NOT NULL AND m.price_close > 0
        ) AS latest_price,
        max(coalesce(m.price_high, m.price_close)) FILTER (
            WHERE coalesce(m.price_high, m.price_close) > 0
        ) AS max_high,
        min(coalesce(m.price_low, m.price_close)) FILTER (
            WHERE coalesce(m.price_low, m.price_close) > 0
        ) AS min_low
    FROM market_features_1m m
    WHERE m.symbol = e.symbol
      AND m.time >= $6::timestamptz
      AND m.time <= $4::timestamptz
      AND m.time > e.t
) tail ON TRUE
"""


def signal_live_stats_lower_bound(times: Sequence[datetime], now: datetime) -> datetime:
    """Constant lower bound for plan-time chunk exclusion: max(min(t), now - 7d)."""
    floor = now - SIGNAL_LOOKBACK
    if not times:
        return floor
    return max(min(times), floor)


def signal_live_stats_tail_start(
    now: datetime,
    max_hourly: datetime | None,
    min_t: datetime,
) -> datetime:
    """Constant 1m tail cutoff: least(floor_hour(now) - 1h, max_hourly + 1h)."""
    default_tail = floor_hour(now) - timedelta(hours=1)
    if max_hourly is None:
        return min_t
    return max(min_t, min(default_tail, max_hourly + timedelta(hours=1)))


async def fetch_signal_live_stats(
    db,
    ids: Sequence[int],
    symbols: Sequence[str],
    times: Sequence[datetime],
    now: datetime,
    *,
    timeout: int = DESK_DEFAULT_TIMEOUT_SECONDS,
) -> list[Any]:
    """Read live signal price stats via feature_hourly + bounded 1m head/tail."""
    if not ids:
        return []
    min_t = signal_live_stats_lower_bound(times, now)
    end_hour = floor_hour(now)
    fetchval = getattr(db, "fetchval", None)
    max_hourly = (
        await fetchval(
            SIGNAL_HOURLY_MAX_SQL,
            sorted(set(symbols)),
            floor_hour(min_t),
            end_hour,
            timeout=timeout,
        )
        if fetchval is not None
        else None
    )
    tail_start = signal_live_stats_tail_start(now, max_hourly, min_t)
    return await db.fetch(
        SIGNAL_LIVE_STATS_SQL,
        list(ids),
        list(symbols),
        list(times),
        now,
        min_t,
        tail_start,
        timeout=timeout,
    )


BOT_STATUS_SQL = (
    "SELECT jev_enabled, allow_long, allow_short, disarm_reason "
    "FROM trade_bot_settings WHERE exchange = 'okx' AND env = 'live'"
)

MINUTE_STATS_SQL = """
SELECT DISTINCT ON (symbol) symbol, time, price_close AS price,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
    CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp,
    CASE WHEN top_account_ls_status = 'VALID' THEN top_account_ls_ratio END AS ta,
    CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding,
    CASE WHEN oi_status = 'VALID' THEN oi_usd END AS oi
FROM market_features_1m
WHERE time >= $1::timestamptz - interval '5 minutes' AND time <= $1
ORDER BY symbol, time DESC
"""

HOURLY_CONTEXT_SQL = """
WITH recent AS (
    SELECT symbol, hour, close, volume_usd
    FROM feature_hourly
    WHERE hour >= $1 AND hour <= $2
), latest AS (
    SELECT DISTINCT ON (symbol) symbol, volume_usd AS latest_vol
    FROM recent
    WHERE volume_usd IS NOT NULL
    ORDER BY symbol, hour DESC
), prev24 AS (
    SELECT DISTINCT ON (symbol) symbol, close AS price_24h
    FROM recent
    WHERE hour >= $2 - interval '26 hours' AND hour <= $2 - interval '24 hours'
      AND close IS NOT NULL AND close > 0
    ORDER BY symbol, hour DESC
), med AS (
    SELECT symbol,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY volume_usd) AS med_vol
    FROM recent
    WHERE volume_usd IS NOT NULL AND volume_usd > 0
    GROUP BY symbol
)
SELECT coalesce(l.symbol, p.symbol) AS symbol,
       p.price_24h,
       CASE WHEN l.latest_vol IS NOT NULL AND m.med_vol > 0
            THEN l.latest_vol / m.med_vol END AS vol_x
FROM latest l
FULL OUTER JOIN prev24 p ON p.symbol = l.symbol
LEFT JOIN med m ON m.symbol = coalesce(l.symbol, p.symbol)
"""

LIQ_HEAT_TOP16_SQL = """
WITH mins AS (
    SELECT symbol, time,
           coalesce(short_liq_usd, 0) + coalesce(long_liq_usd, 0) AS total_liq
    FROM market_features_1m
    WHERE time >= $1 AND time <= $2
), top16 AS (
    SELECT symbol, sum(total_liq) AS total
    FROM mins
    GROUP BY symbol
    HAVING sum(total_liq) > 0
    ORDER BY total DESC, symbol ASC
    LIMIT 16
)
SELECT m.symbol, m.time, m.total_liq, t.total
FROM mins m
JOIN top16 t ON t.symbol = m.symbol
ORDER BY t.total DESC, m.symbol ASC, m.time ASC
"""

LIVE_TRADE_SQL = """
SELECT price, time
FROM trades
WHERE symbol = $1 AND time >= $2 AND time <= $3
ORDER BY time DESC
LIMIT 1
"""

LIVE_MINUTE_PRICE_SQL = """
SELECT price_close AS price, time
FROM market_features_1m
WHERE symbol = $1 AND time >= $2 AND time <= $3
  AND price_close IS NOT NULL AND price_close > 0
ORDER BY time DESC
LIMIT 1
"""

LIVE_FUNDING_SQL = """
SELECT funding_rate, time
FROM funding_rates
WHERE symbol = $1 AND time >= $2 AND time <= $3
ORDER BY time DESC
LIMIT 1
"""

LIVE_LS_SQL = """
SELECT ratio, time
FROM long_short_ratios
WHERE symbol = $1 AND metric = $2 AND period = '5m'
  AND time >= $3 AND time <= $4
ORDER BY time DESC
LIMIT 1
"""

KNOWN_SYMBOL_SQL = """
SELECT EXISTS (
    SELECT 1 FROM market_features_1m WHERE symbol = $1 AND time >= $2
) OR EXISTS (
    SELECT 1 FROM trades WHERE symbol = $1 AND time >= $3
) OR EXISTS (
    SELECT 1 FROM candles WHERE symbol = $1 AND exchange = $4 AND time >= $2
) OR EXISTS (
    SELECT 1 FROM feature_hourly WHERE symbol = $1
)
"""

CHART_MINUTE_SQL = """
SELECT time_bucket($2::interval, time) AS time,
    first(price_open, time) FILTER (WHERE price_open IS NOT NULL) AS open,
    max(price_high) AS high, min(price_low) AS low,
    last(price_close, time) FILTER (WHERE price_close IS NOT NULL) AS close,
    last(oi_usd, time) FILTER (
        WHERE oi_status = 'VALID' AND oi_usd IS NOT NULL
    ) AS oi,
    last(oi_usd, time) FILTER (
        WHERE oi_status = 'VALID' AND oi_usd IS NOT NULL
    ) / nullif(
        last(price_close, time) FILTER (WHERE price_close IS NOT NULL), 0
    ) AS oi_coins,
    avg(funding_rate) FILTER (
        WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL
    ) AS funding
FROM market_features_1m
WHERE symbol = $1 AND time >= $3 AND time <= $4 AND is_final
GROUP BY 1 ORDER BY 1
"""

CHART_DAILY_SQL = """
SELECT time_bucket(interval '1 day', hour) AS time,
    first(open, hour) FILTER (WHERE open IS NOT NULL) AS open,
    max(high) AS high, min(low) AS low,
    last(close, hour) FILTER (WHERE close IS NOT NULL) AS close,
    last(oi_usd, hour) FILTER (WHERE oi_usd IS NOT NULL) AS oi,
    last(oi_usd, hour) FILTER (WHERE oi_usd IS NOT NULL) / nullif(
        last(close, hour) FILTER (WHERE close IS NOT NULL), 0
    ) AS oi_coins,
    avg(funding_avg) FILTER (WHERE funding_avg IS NOT NULL) AS funding
FROM feature_hourly
WHERE symbol = $1 AND hour >= $2 AND hour <= $3
GROUP BY 1 ORDER BY 1
"""


class Stats(BaseModel):
    time: datetime | None = None
    price: float | None = None
    ls: float | None = None
    tp: float | None = None
    ta: float | None = None
    funding: float | None = None
    oi: float | None = None


class SignalRecord(BaseModel):
    id: int
    rule: Literal["R1", "R2", "R3"]
    rule_label: str
    symbol: str
    triggered_at: datetime
    trigger_price: float | None = None
    current_price: float | None = None
    now_pct: float | None = None
    max_pct: float | None = None
    min_pct: float | None = None
    hours_elapsed: float
    paper_status: Literal["open", "closed", "pending"] | None = None
    paper_exit_reason: str | None = None
    version_a: bool | None = None


class SlowSnapshot(BaseModel):
    cached_at: datetime
    hourly_ctx: dict[str, tuple[float | None, float | None]]
    first_hour: datetime | None = None
    candles_only_symbols: list[str] = []
    open_cycle_stages: dict[str, str] = {}
    r1_symbols_24h: list[str] = []
    r2_symbols_24h: list[str] = []
    r3_symbols_24h: list[str] = []
    signals: list[SignalRecord] = []


BotState = Literal["running", "paused", "disarmed"]
BotDirections = Literal["多空", "只做多", "只做空"]


def derive_bot_header_status(
    row: Any,
) -> tuple[BotState, BotDirections | None, str | None]:
    """Derive desk header bot status from the OKX live trade_bot_settings row."""
    if not row:
        return "paused", None, None
    data = dict(row)
    jev_enabled = bool(data.get("jev_enabled"))
    allow_long = bool(data.get("allow_long"))
    allow_short = bool(data.get("allow_short"))
    raw_reason = data.get("disarm_reason")
    reason = str(raw_reason).strip() if raw_reason is not None else ""
    disarm_reason = reason or None

    directions: BotDirections | None
    if allow_long and allow_short:
        directions = "多空"
    elif allow_long:
        directions = "只做多"
    elif allow_short:
        directions = "只做空"
    else:
        directions = None

    if jev_enabled and (allow_long or allow_short) and disarm_reason is None:
        return "running", directions, None
    if disarm_reason is not None and disarm_reason != "user_stop":
        return "disarmed", directions, disarm_reason
    return "paused", directions, None


class Header(BaseModel):
    contracts: int
    latest_final_minute: datetime | None
    bot_enabled: bool
    bot_paused: bool
    bot_state: BotState = "paused"
    bot_directions: BotDirections | None = None
    bot_disarm_reason: str | None = None
    venue: Literal["okx", "binance"] = "okx"
    data_since: str | None = None
    history_hours: float | None = None
    trading_disabled_reason: str | None = None
    breadth_up: int = 0
    breadth_down: int = 0
    breadth_median_24h: float | None = None
    btc_change_24h: float | None = None
    pipeline: PipelineStatusResponse


DeskHeader = Header


class StarCoin(BaseModel):
    symbol: str
    vol_x: float | None = None
    price: float | None = None
    change_24h: float | None = None
    ls: float | None = None
    tp: float | None = None
    ta: float | None = None
    funding: float | None = None
    oi: float | None = None
    oi_coins: float | None = None
    tags: list[str] = []


class HeatRow(BaseModel):
    symbol: str
    cells: list[float]
    total: float


class DeskResponse(BaseModel):
    header: Header
    generated_at: datetime | None = None
    market_minute_at: datetime | None = None
    slow_cached_at: datetime | None = None
    stale: bool = False
    default_symbol: str | None = None
    stars: list[StarCoin]
    extra_coins: dict[str, StarCoin] = {}
    heat_mode: Literal["top_liq"] = "top_liq"
    heat_end: datetime
    heat: list[HeatRow]
    signals: list[SignalRecord] = []


class LiveCoinResponse(BaseModel):
    symbol: str
    as_of: datetime
    price: float | None = None
    price_at: datetime | None = None
    price_age_seconds: int | None = None
    price_source: Literal["trade", "minute"] | None = None
    funding: float | None = None
    funding_at: datetime | None = None
    funding_age_seconds: int | None = None
    ls: float | None = None
    ls_at: datetime | None = None
    ls_age_seconds: int | None = None
    tp: float | None = None
    tp_at: datetime | None = None
    tp_age_seconds: int | None = None
    ta: float | None = None
    ta_at: datetime | None = None
    ta_age_seconds: int | None = None


class Bucket(BaseModel):
    time: datetime
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    oi: float | None = None
    oi_coins: float | None = None
    funding: float | None = None


class ChartResponse(BaseModel):
    symbol: str
    bar: Bar
    buckets: list[Bucket]


def _finite(value: float | None) -> float | None:
    if value is None:
        return None
    num = float(value)
    return num if isfinite(num) else None


def choose_default_symbol(stars: list[StarCoin]) -> str | None:
    """Default symbol: BTC-USDT-SWAP if present, else highest vol_x, else first."""
    if not stars:
        return None
    for coin in stars:
        if coin.symbol == "BTC-USDT-SWAP":
            return coin.symbol
    with_vol = [coin for coin in stars if coin.vol_x is not None]
    if with_vol:
        return min(with_vol, key=lambda coin: (-coin.vol_x, coin.symbol)).symbol
    return stars[0].symbol


async def latest_stats(db, latest, *, timeout: int = DESK_DEFAULT_TIMEOUT_SECONDS):
    if latest is None:
        return {}
    return {
        row["symbol"]: Stats.model_validate(dict(row))
        for row in await db.fetch(MINUTE_STATS_SQL, latest, timeout=timeout)
    }


def compute_market_breadth(
    stars: Sequence[StarCoin],
    candles_only_symbols: Iterable[str] = (),
) -> tuple[int, int, float | None, float | None]:
    """Compute altcoin 24h breadth (excluding BTC/ETH & candles_only) + BTC 24h."""
    excluded = BREADTH_EXCLUDED_MAJORS | set(candles_only_symbols)
    up = 0
    down = 0
    alt_changes: list[float] = []
    btc_change: float | None = None

    for coin in stars:
        chg = _finite(coin.change_24h)
        if coin.symbol == "BTC-USDT-SWAP":
            btc_change = chg
        if coin.symbol in excluded or chg is None:
            continue
        alt_changes.append(chg)
        if chg > 0:
            up += 1
        elif chg < 0:
            down += 1

    med = float(median(alt_changes)) if alt_changes else None
    return up, down, med, btc_change


def build_coin_tags(
    symbol: str,
    *,
    open_cycle_stages: Mapping[str, str],
    r1_symbols_24h: set[str] | frozenset[str],
    r2_symbols_24h: set[str] | frozenset[str],
    r3_symbols_24h: set[str] | frozenset[str] = frozenset(),
) -> list[str]:
    """Assemble state tags for one coin: cycle:<stage>, r1, r2, r3."""
    tags: list[str] = []
    stage = open_cycle_stages.get(symbol)
    if stage:
        tags.append(f"cycle:{stage}")
    if symbol in r1_symbols_24h:
        tags.append("r1")
    if symbol in r2_symbols_24h:
        tags.append("r2")
    if symbol in r3_symbols_24h:
        tags.append("r3")
    return tags


def _snapshot_version_a(raw: Any) -> bool | None:
    if isinstance(raw, Mapping):
        val = raw.get("version_a")
        return bool(val) if isinstance(val, bool) else None
    if isinstance(raw, str) and raw.strip():
        try:
            doc = json.loads(raw)
        except ValueError:
            return None
        if isinstance(doc, Mapping) and isinstance(doc.get("version_a"), bool):
            return bool(doc["version_a"])
    return None


def build_signal_records(
    signal_rows: Sequence[Mapping[str, Any]],
    stats_by_id: Mapping[int, Mapping[str, Any]],
    now: datetime,
) -> list[SignalRecord]:
    """Format recent R1/R2/R3 trigger rows with live since-trigger performance."""
    records: list[SignalRecord] = []
    for row in signal_rows[:SIGNAL_MAX_ROWS]:
        sig_code = str(row["signal"])
        meta = SIGNAL_RULE_LABELS.get(sig_code)
        if meta is None:
            continue
        rule, rule_label = meta
        ev_id = int(row["id"])
        triggered_at = row["t"]
        trigger_px = _finite(row.get("trigger_price"))
        st = stats_by_id.get(ev_id) or {}
        cur_px = _finite(st.get("latest_price"))
        max_hi = _finite(st.get("max_high"))
        min_lo = _finite(st.get("min_low"))

        if trigger_px is not None and trigger_px > 0:
            now_pct = cur_px / trigger_px - 1.0 if cur_px is not None else None
            max_pct = max_hi / trigger_px - 1.0 if max_hi is not None else None
            min_pct = min_lo / trigger_px - 1.0 if min_lo is not None else None
        else:
            now_pct = max_pct = min_pct = None

        hours_elapsed = round(
            max(0.0, (now - triggered_at).total_seconds() / 3600.0), 1
        )
        paper_status: Literal["open", "closed", "pending"] | None = None
        paper_exit_reason: str | None = None
        if rule == "R1":
            if row.get("paired_done_at") is not None:
                paper_status = "closed"
                raw_reason = row.get("paired_exit_reason")
                paper_exit_reason = str(raw_reason) if raw_reason else None
            elif row.get("paired_entry_price") is not None:
                paper_status = "open"
        version_a = _snapshot_version_a(row.get("snapshot")) if rule == "R3" else None

        records.append(
            SignalRecord(
                id=ev_id,
                rule=rule,
                rule_label=rule_label,
                symbol=str(row["symbol"]),
                triggered_at=triggered_at,
                trigger_price=trigger_px,
                current_price=cur_px,
                now_pct=now_pct,
                max_pct=max_pct,
                min_pct=min_pct,
                hours_elapsed=hours_elapsed,
                paper_status=paper_status,
                paper_exit_reason=paper_exit_reason,
                version_a=version_a,
            )
        )
    return records


def _build_coin(
    symbol: str,
    *,
    stats_map: dict[str, Stats],
    hourly_ctx: dict[str, tuple[float | None, float | None]],
    tags: list[str] | None = None,
) -> StarCoin:
    st = stats_map.get(symbol, Stats())
    price = _finite(st.price)
    ls = _finite(st.ls)
    tp = _finite(st.tp)
    ta = _finite(st.ta)
    funding = _finite(st.funding)
    oi = _finite(st.oi)
    oi_coins = oi / price if oi is not None and price and price > 0 else None

    price_24h, hourly_vol_x = hourly_ctx.get(symbol, (None, None))
    vol_x = _finite(hourly_vol_x)
    change_24h = (
        price / price_24h - 1.0
        if price is not None and price_24h is not None and price_24h > 0
        else None
    )

    return StarCoin(
        symbol=symbol,
        vol_x=vol_x,
        price=price,
        change_24h=change_24h,
        ls=ls,
        tp=tp,
        ta=ta,
        funding=funding,
        oi=oi,
        oi_coins=oi_coins,
        tags=list(tags) if tags else [],
    )


def _build_heat_rows(
    ordered_symbols: list[str], rows: list, start_min: datetime
) -> list[HeatRow]:
    by_sym: dict[str, list[float]] = {sym: [0.0] * 30 for sym in ordered_symbols}
    for row in rows:
        sym = row["symbol"]
        if sym not in by_sym:
            by_sym[sym] = [0.0] * 30
        idx = int((row["time"] - start_min).total_seconds() // 60)
        if 0 <= idx < 30:
            val = _finite(row["total_liq"])
            if val is not None and val > 0:
                by_sym[sym][idx] = val
    result = []
    for sym in ordered_symbols:
        cells = by_sym.get(sym, [0.0] * 30)
        result.append(HeatRow(symbol=sym, cells=cells, total=sum(cells)))
    return result


async def _read_slow_snapshot(
    db,
    redis,
    now,
    *,
    venue: Literal["okx", "binance"] = "okx",
    statement_timeout_seconds: int = DESK_DEFAULT_TIMEOUT_SECONDS,
) -> SlowSnapshot:
    slow_key = venue_cache_key(DESK_SLOW_CACHE_KEY, venue)
    if redis is not None:
        cached = await redis.get(slow_key)
        if cached:
            return SlowSnapshot.model_validate_json(cached)

    end_hour = floor_hour(now)
    timeout_s = max(1, int(statement_timeout_seconds))

    signal_rows: list[Any] = []
    stats_by_id: dict[int, Mapping[str, Any]] = {}
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(_statement_timeout_sql(timeout_s))
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        hourly_rows = await db.fetch(
            HOURLY_CONTEXT_SQL,
            end_hour - timedelta(days=7),
            end_hour,
            timeout=timeout_s,
        )
        fetchval = getattr(db, "fetchval", None)
        first_hour = (
            await fetchval(FIRST_HOUR_SQL, timeout=timeout_s)
            if fetchval is not None
            else None
        )
        co_rows = await db.fetch(CANDLES_ONLY_MODES_SQL, now, timeout=timeout_s)
        candles_only_symbols = sorted(
            {str(row["symbol"]) for row in co_rows if row["symbol"]}
        )
        has_signals = await db.fetch(SHADOW_EVENTS_VISIBLE_SQL, timeout=timeout_s)
        if has_signals:
            signal_rows = await db.fetch(
                RECENT_SIGNALS_SQL, now - SIGNAL_LOOKBACK, now, timeout=timeout_s
            )
            top_rows = signal_rows[:SIGNAL_MAX_ROWS]
            if top_rows:
                stat_rows = await fetch_signal_live_stats(
                    db,
                    [int(r["id"]) for r in top_rows],
                    [str(r["symbol"]) for r in top_rows],
                    [r["t"] for r in top_rows],
                    now,
                    timeout=timeout_s,
                )
                stats_by_id = {int(r["id"]): dict(r) for r in stat_rows}

    open_cycle_stages: dict[str, str] = {}
    open_payload = await read_open_cycles(
        db, now, venue=venue, statement_timeout_seconds=timeout_s
    )
    for cyc in open_payload.get("cycles") or ():
        if cyc.get("padding_until") is not None:
            continue
        sym = str(cyc.get("symbol") or "")
        if sym and sym not in open_cycle_stages:
            open_cycle_stages[sym] = derive_open_cycle_stage(cyc)

    tag_cutoff = now - SIGNAL_TAG_LOOKBACK
    r1_syms_24h = sorted(
        {
            str(r["symbol"])
            for r in signal_rows
            if r["t"] >= tag_cutoff and str(r["signal"]) == "A"
        }
    )
    r2_syms_24h = sorted(
        {
            str(r["symbol"])
            for r in signal_rows
            if r["t"] >= tag_cutoff and str(r["signal"]) == "B"
        }
    )
    r3_syms_24h = sorted(
        {
            str(r["symbol"])
            for r in signal_rows
            if r["t"] >= tag_cutoff and str(r["signal"]) == "C"
        }
    )
    signals = build_signal_records([dict(r) for r in signal_rows], stats_by_id, now)

    snapshot = SlowSnapshot(
        cached_at=now,
        hourly_ctx={
            row["symbol"]: (_finite(row["price_24h"]), _finite(row["vol_x"]))
            for row in hourly_rows
        },
        first_hour=first_hour,
        candles_only_symbols=candles_only_symbols,
        open_cycle_stages=open_cycle_stages,
        r1_symbols_24h=r1_syms_24h,
        r2_symbols_24h=r2_syms_24h,
        r3_symbols_24h=r3_syms_24h,
        signals=signals,
    )
    if redis is not None:
        await redis.set(slow_key, snapshot.model_dump_json(), ex=DESK_SLOW_CACHE_TTL)
    return snapshot


async def read_desk(
    db,
    redis,
    now,
    *,
    venue: Literal["okx", "binance"] = "okx",
    statement_timeout_seconds: int = DESK_DEFAULT_TIMEOUT_SECONDS,
):
    timeout_s = max(1, int(statement_timeout_seconds))
    pipeline = (
        await pipeline_status(db, redis, now, venue="binance")
        if venue == "binance"
        else await pipeline_status(db, redis, now)
    )
    slow = await _read_slow_snapshot(
        db, redis, now, venue=venue, statement_timeout_seconds=timeout_s
    )

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(_statement_timeout_sql(timeout_s))
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        stats = await latest_stats(db, now, timeout=timeout_s)
        bot_row = await db.fetchrow(BOT_STATUS_SQL, timeout=timeout_s)

        market_minute_at = (
            max((st.time for st in stats.values() if st.time is not None), default=None)
            or pipeline.latest_minute
        )
        heat_end = (market_minute_at or now).replace(second=0, microsecond=0)
        heat_start = heat_end - timedelta(minutes=29)

        heat_rows = await db.fetch(
            LIQ_HEAT_TOP16_SQL, heat_start, heat_end, timeout=timeout_s
        )
        heat_syms = list(dict.fromkeys(row["symbol"] for row in heat_rows))

    hourly_ctx = slow.hourly_ctx
    r1_set = frozenset(slow.r1_symbols_24h)
    r2_set = frozenset(slow.r2_symbols_24h)
    r3_set = frozenset(slow.r3_symbols_24h)
    stars = [
        _build_coin(
            sym,
            stats_map=stats,
            hourly_ctx=hourly_ctx,
            tags=build_coin_tags(
                sym,
                open_cycle_stages=slow.open_cycle_stages,
                r1_symbols_24h=r1_set,
                r2_symbols_24h=r2_set,
                r3_symbols_24h=r3_set,
            ),
        )
        for sym in stats
    ]
    stars.sort(
        key=lambda coin: (
            coin.vol_x is None,
            -(coin.vol_x or 0.0),
            coin.change_24h is None,
            -abs(coin.change_24h or 0.0),
            coin.symbol,
        )
    )
    heat = _build_heat_rows(heat_syms, heat_rows, heat_start)

    signal_syms = {s.symbol for s in slow.signals}
    extra_syms = ({row.symbol for row in heat} | signal_syms) - set(stats)
    extra_coins = {
        sym: _build_coin(
            sym,
            stats_map=stats,
            hourly_ctx=hourly_ctx,
            tags=build_coin_tags(
                sym,
                open_cycle_stages=slow.open_cycle_stages,
                r1_symbols_24h=r1_set,
                r2_symbols_24h=r2_set,
                r3_symbols_24h=r3_set,
            ),
        )
        for sym in sorted(extra_syms)
    }

    breadth_up, breadth_down, breadth_median_24h, btc_change_24h = (
        compute_market_breadth(stars, slow.candles_only_symbols)
    )
    default_symbol = choose_default_symbol(stars)

    if venue == "binance":
        bot_state, bot_directions, bot_disarm_reason = "paused", None, None
        bot_running = False
    else:
        bot_state, bot_directions, bot_disarm_reason = derive_bot_header_status(bot_row)
        bot_running = bot_state == "running"
    if venue == "binance":
        first_hour = slow.first_hour
        if first_hour is not None:
            first_utc = (
                first_hour.replace(tzinfo=timezone.utc)
                if first_hour.tzinfo is None
                else first_hour.astimezone(timezone.utc)
            )
        else:
            first_utc = None
        if first_utc is not None and first_utc < LIVE_HOURLY_START:
            data_since = first_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            history_hours = round(
                max(0.0, (now - first_utc).total_seconds() / 3600.0), 1
            )
        else:
            data_since = BINANCE_DATA_SINCE
            history_hours = round(
                max(0.0, (now - LIVE_MINUTE_START).total_seconds() / 3600.0), 1
            )
    else:
        data_since = None
        history_hours = None
    trading_disabled_reason = (
        BINANCE_TRADING_DISABLED_REASON if venue == "binance" else None
    )

    return DeskResponse(
        header=Header(
            contracts=len(stats),
            latest_final_minute=pipeline.latest_final_minute,
            bot_enabled=bot_running,
            bot_paused=not bot_running,
            bot_state=bot_state,
            bot_directions=bot_directions,
            bot_disarm_reason=bot_disarm_reason,
            venue=venue,
            data_since=data_since,
            history_hours=history_hours,
            trading_disabled_reason=trading_disabled_reason,
            breadth_up=breadth_up,
            breadth_down=breadth_down,
            breadth_median_24h=breadth_median_24h,
            btc_change_24h=btc_change_24h,
            pipeline=pipeline.model_copy(update={"minutes": None, "hours": None}),
        ),
        generated_at=now,
        market_minute_at=market_minute_at,
        slow_cached_at=slow.cached_at,
        default_symbol=default_symbol,
        stars=stars,
        extra_coins=extra_coins,
        heat_mode="top_liq",
        heat_end=heat_end,
        heat=heat,
        signals=slow.signals,
    )


def _age_seconds(ts: datetime | None, now: datetime) -> int | None:
    if ts is None:
        return None
    return max(0, int((now - ts).total_seconds()))


async def _is_known_symbol(request: Request, db, redis, symbol: str, now: datetime):
    venue = request_venue(request)
    runtime = getattr(request.app.state, "m2", None)
    if runtime is not None and getattr(runtime, "catalog", None):
        return symbol in runtime.catalog
    if redis is not None:
        try:
            cached = await redis.get(venue_cache_key("api:instruments", venue))
            if cached:
                rows = json.loads(cached)
                if isinstance(rows, list) and rows:
                    return any(row.get("symbol") == symbol for row in rows)
        except (AttributeError, ValueError, KeyError, TypeError, TimeoutError):
            pass
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(LIVE_STATEMENT_TIMEOUT_SQL)
        return bool(
            await db.fetchval(
                KNOWN_SYMBOL_SQL,
                symbol,
                now - timedelta(days=1),
                now - timedelta(minutes=15),
                venue_exchange(venue),
                timeout=2,
            )
        )


async def _read_binance_quote(
    redis, symbol: str, now: datetime
) -> tuple[float, datetime] | None:
    if redis is None:
        return None
    try:
        async with asyncio.timeout(1):
            raw = await redis.get(BINANCE_QUOTES_KEY)
    except Exception:
        return None
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except (ValueError, TypeError):
        return None
    quotes = payload.get("quotes") if isinstance(payload, dict) else None
    entry = quotes.get(symbol) if isinstance(quotes, dict) else None
    if not isinstance(entry, (list, tuple)) or len(entry) < 2:
        return None
    price = _finite(entry[0])
    if price is None or price <= 0:
        return None
    raw_ts = entry[1]
    if not isinstance(raw_ts, str):
        return None
    try:
        ev_time = datetime.fromisoformat(raw_ts)
    except ValueError:
        return None
    ev_time = (
        ev_time.replace(tzinfo=timezone.utc)
        if ev_time.tzinfo is None
        else ev_time.astimezone(timezone.utc)
    )
    if ev_time < now - BINANCE_QUOTE_MAX_AGE or ev_time > now + timedelta(minutes=1):
        return None
    return price, ev_time


async def read_live_coin(
    db,
    symbol: str,
    now: datetime,
    *,
    redis=None,
    venue: Literal["okx", "binance"] = "okx",
) -> LiveCoinResponse:
    """Single-coin real-time probe on raw tables (no raw open_interest)."""
    trade_since = now - timedelta(minutes=15)
    sample_since = now - timedelta(minutes=30)

    bn_quote = (
        await _read_binance_quote(redis, symbol, now) if venue == "binance" else None
    )

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(LIVE_STATEMENT_TIMEOUT_SQL)
        price: float | None = None
        price_at: datetime | None = None
        price_source: Literal["trade", "minute"] | None = None
        if venue == "binance":
            if bn_quote is not None:
                price, price_at = bn_quote
                price_source = "trade"
        else:
            trade_row = await db.fetchrow(
                LIVE_TRADE_SQL, symbol, trade_since, now, timeout=2
            )
            price = _finite(trade_row["price"]) if trade_row is not None else None
            price_at = trade_row["time"] if price is not None else None
            price_source = "trade" if price is not None else None
        if price is None:
            min_row = await db.fetchrow(
                LIVE_MINUTE_PRICE_SQL, symbol, sample_since, now, timeout=2
            )
            if min_row is not None:
                price = _finite(min_row["price"])
                price_at = min_row["time"] if price is not None else None
                price_source = "minute" if price is not None else None

        fund_row = await db.fetchrow(
            LIVE_FUNDING_SQL, symbol, sample_since, now, timeout=2
        )
        ls_row = await db.fetchrow(
            LIVE_LS_SQL, symbol, "all_accounts", sample_since, now, timeout=2
        )
        tp_row = await db.fetchrow(
            LIVE_LS_SQL, symbol, "top_positions", sample_since, now, timeout=2
        )
        ta_row = await db.fetchrow(
            LIVE_LS_SQL, symbol, "top_accounts", sample_since, now, timeout=2
        )

    funding = _finite(fund_row["funding_rate"]) if fund_row is not None else None
    funding_at = fund_row["time"] if funding is not None else None
    ls = _finite(ls_row["ratio"]) if ls_row is not None else None
    ls_at = ls_row["time"] if ls is not None else None
    tp = _finite(tp_row["ratio"]) if tp_row is not None else None
    tp_at = tp_row["time"] if tp is not None else None
    ta = _finite(ta_row["ratio"]) if ta_row is not None else None
    ta_at = ta_row["time"] if ta is not None else None

    return LiveCoinResponse(
        symbol=symbol,
        as_of=now,
        price=price,
        price_at=price_at,
        price_age_seconds=_age_seconds(price_at, now),
        price_source=price_source,
        funding=funding,
        funding_at=funding_at,
        funding_age_seconds=_age_seconds(funding_at, now),
        ls=ls,
        ls_at=ls_at,
        ls_age_seconds=_age_seconds(ls_at, now),
        tp=tp,
        tp_at=tp_at,
        tp_age_seconds=_age_seconds(tp_at, now),
        ta=ta,
        ta_at=ta_at,
        ta_age_seconds=_age_seconds(ta_at, now),
    )


async def read_chart(db, symbol, bar, now):
    step = STEPS[bar]
    count = BAR_BUCKETS[bar]
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    last = epoch + ((now - epoch) // step) * step
    start = last - (count - 1) * step

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        if bar == "1D":
            rows = await db.fetch(CHART_DAILY_SQL, symbol, start, now, timeout=4)
        else:
            rows = await db.fetch(CHART_MINUTE_SQL, symbol, step, start, now, timeout=4)

    buckets: list[Bucket] = []
    if rows:
        by_time = {row["time"]: Bucket.model_validate(dict(row)) for row in rows}
        first = rows[0]["time"]
        for index in range((rows[-1]["time"] - first) // step + 1):
            time = first + index * step
            buckets.append(by_time.get(time) or Bucket(time=time))

    return ChartResponse(
        symbol=symbol,
        bar=bar,
        buckets=buckets,
    )


async def _store_desk_cache(
    redis, venue: Literal["okx", "binance"], result: DeskResponse
) -> None:
    payload = result.model_dump_json()
    await redis.set(venue_cache_key(DESK_CACHE_KEY, venue), payload, ex=DESK_CACHE_TTL)
    await redis.set(
        venue_cache_key(DESK_STALE_CACHE_KEY, venue),
        payload,
        ex=DESK_STALE_CACHE_TTL,
    )


async def warmup_desk_cache(
    app,
    *,
    timeout_seconds: int = DESK_WARMUP_TIMEOUT_SECONDS,
) -> bool:
    """Build and cache the desk snapshot once in the background at startup."""
    settings = getattr(app.state, "settings", None)
    venue: Literal["okx", "binance"] = (
        "binance" if bool(getattr(settings, "is_binance_venue", False)) else "okx"
    )
    database = getattr(app.state, "database", None)
    redis_client = getattr(app.state, "redis", None)
    pool = getattr(database, "pool", None)
    if getattr(pool, "acquire", None) is None or redis_client is None:
        return False
    redis_conn = redis_client.connection()
    if redis_conn is None:
        return False
    try:
        now = datetime.now(timezone.utc)
        async with pool.acquire() as conn:
            result = await read_desk(
                conn,
                redis_conn,
                now,
                venue=venue,
                statement_timeout_seconds=timeout_seconds,
            )
        await _store_desk_cache(redis_conn, venue, result)
        logger.info("desk startup warmup populated %s cache", venue)
        return True
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.warning("desk startup warmup failed for %s", venue, exc_info=True)
        return False


@router.get("", response_model=DeskResponse)
async def desk(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    venue = request_venue(request)
    cache_key = venue_cache_key(DESK_CACHE_KEY, venue)
    cached = await redis.get(cache_key)
    if cached:
        return DeskResponse.model_validate_json(cached)
    now = datetime.now(timezone.utc)
    try:
        result = (
            await read_desk(db, redis, now, venue="binance")
            if venue == "binance"
            else await read_desk(db, redis, now)
        )
    except (asyncpg.PostgresError, TimeoutError, OSError) as exc:
        stale_key = venue_cache_key(DESK_STALE_CACHE_KEY, venue)
        stale_raw = None
        try:
            stale_raw = await redis.get(stale_key)
        except Exception:
            stale_raw = None
        if stale_raw:
            logger.warning(
                "read_desk failed (%s); serving stale %s snapshot",
                type(exc).__name__,
                venue,
            )
            return DeskResponse.model_validate_json(stale_raw).model_copy(
                update={"stale": True}
            )
        raise
    await _store_desk_cache(redis, venue, result)
    return result


@router.get("/live/{symbol}", response_model=LiveCoinResponse)
async def live_coin(
    symbol: Symbol, request: Request, db=Depends(get_db), redis=Depends(get_redis)
):
    venue = request_venue(request)
    key = venue_cache_key(f"api:desk:live:v1:{symbol}", venue)
    cached = await redis.get(key)
    if cached:
        return LiveCoinResponse.model_validate_json(cached)
    now = datetime.now(timezone.utc)
    if not await _is_known_symbol(request, db, redis, symbol, now):
        raise HTTPException(404, "未知合约。")
    result = (
        await read_live_coin(db, symbol, now, redis=redis, venue="binance")
        if venue == "binance"
        else await read_live_coin(db, symbol, now)
    )
    await redis.set(key, result.model_dump_json(), ex=DESK_LIVE_CACHE_TTL)
    return result


@router.get("/chart/{symbol}", response_model=ChartResponse)
async def chart(
    symbol: Symbol,
    request: Request,
    bar: Bar = "1H",
    db=Depends(get_db),
    redis=Depends(get_redis),
):
    venue = request_venue(request)
    key = venue_cache_key(f"api:desk:chart:v5:{symbol}:{bar}", venue)
    cached = await redis.get(key)
    if cached:
        return ChartResponse.model_validate_json(cached)
    now = datetime.now(timezone.utc)
    result = await read_chart(db, symbol, bar, now)
    await redis.set(key, result.model_dump_json(), ex=60)
    return result


@router.get("/balance", response_model=DeskBalanceResponse)
async def desk_balance(
    request: Request,
    range: BalanceRange = "24h",
    db=Depends(get_db),
    redis=Depends(get_redis),
):
    now = datetime.now(timezone.utc)
    return await read_desk_balance(
        request.app.state.settings, db, redis, range, now=now
    )


@router.get("/ai-status", response_model=DeskAIStatusResponse)
async def desk_ai_status(request: Request, redis=Depends(get_redis)):
    now = datetime.now(timezone.utc)
    return await read_desk_ai_status(request.app.state.settings, redis, now=now)

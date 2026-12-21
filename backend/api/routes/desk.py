"""Read-only cold-neon desk snapshots and chart series using local market data."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.api.pipeline import pipeline_status, request_venue
from backend.api.schemas import PipelineStatusResponse
from backend.binance.features import LIVE_HOURLY_START, LIVE_MINUTE_START
from backend.config.settings import venue_cache_key, venue_exchange
from backend.features.hourly import floor_hour
from backend.opportunities.cycle_watch import latest_published_hour
from backend.opportunities.cycle_watch_read import (
    ActiveCycleType,
    RiseType,
    RocketSignal,
    RocketTally,
    SqueezeKind,
    SqueezeType,
    TopType,
    read_active_cycle_types,
    read_active_squeeze,
    read_rockets,
)
from backend.opportunities.phase_live import LivePhase
from backend.opportunities.phase_read import PhaseRow, attach_live, latest_phase_rows
from backend.opportunities.reference_high import (
    HighSource,
    ReferenceHigh,
    read_low30_highs,
    read_open_cycle_highs,
)
from backend.opportunities.top_warning_live import FRESHNESS as WARNING_FRESHNESS
from backend.opportunities.top_warning_read import Lit, read_top_warnings
from backend.opportunities.top_watch_read import TopWatch, read_top_watch

router = APIRouter(prefix="/desk")
Bar = Literal["1H", "4H", "1D"]
STEPS = {"1H": timedelta(hours=1), "4H": timedelta(hours=4), "1D": timedelta(days=1)}
BAR_BUCKETS = {"1H": 36, "4H": 36, "1D": 36}
StarColor = Literal[
    "lit",
    "top_signal",
    "squeeze",
    "squeeze_rocket",
    "squeeze_s3",
    "avoid",
    "squeeze_fall",
    "top_watch",
    "rally",
    "other",
]
# Descriptive hint from decision 12/13, 2026-12-16, audit ~12-31.
AVOID_EXCLUDED_SYMBOLS = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})
AVOID_MAX_FUNDING_RATE = -0.0010
AVOID_MIN_RETAIL_LS = 1.2
FeedKind = Literal[
    "lit",
    "cleared",
    "top_watch",
    "squeeze_on",
    "squeeze_off",
    "fall_on",
    "fall_off",
    "rocket",
    "rocket_blocked",
    "liq_burst",
]
PhaseSegment = Literal["pre", "rise", "after_top"]

STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
LIVE_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '2s'"
DESK_CACHE_KEY = "api:desk:v14"
DESK_CACHE_TTL = 10
DESK_SLOW_CACHE_KEY = "api:desk:slow:v2"
DESK_SLOW_CACHE_TTL = 60
DESK_LIVE_CACHE_TTL = 2
BINANCE_QUOTES_KEY = "collector:binance:quotes"
BINANCE_QUOTE_MAX_AGE = timedelta(minutes=15)
BINANCE_DATA_SINCE = LIVE_MINUTE_START.strftime("%Y-%m-%dT%H:%M:%SZ")
BINANCE_TRADING_DISABLED_REASON = "当前数据源为币安，OKX 下单已停用"
FIRST_HOUR_SQL = "SELECT min(hour) FROM feature_hourly"

BOT_STATUS_SQL = (
    "SELECT jev_enabled, allow_long, allow_short, disarm_reason "
    "FROM trade_bot_settings WHERE exchange = 'okx' AND env = 'live'"
)

MINUTE_STATS_SQL = """
SELECT DISTINCT ON (symbol) symbol, time, price_close AS price,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
    CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp,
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

OPEN_CYCLES_SQL = """
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at, c.top_at,
       c.top_price, c.rise_pct,
       CASE WHEN fh.close > 0 AND fh.oi_usd IS NOT NULL
            THEN fh.oi_usd / fh.close END AS start_oi_coins,
       fstats.pump_funding_bps,
       fstats.fall_funding_bps
FROM library_cycles c
LEFT JOIN LATERAL (
    SELECT close, oi_usd FROM feature_hourly
    WHERE symbol = c.symbol
      AND hour >= date_trunc('hour', c.start_at, 'UTC')
      AND hour <= date_trunc('hour', c.start_at, 'UTC') + interval '1 hour'
      AND close > 0 AND oi_usd IS NOT NULL
    ORDER BY hour ASC
    LIMIT 1
) fh ON true
LEFT JOIN LATERAL (
    SELECT
        sum(funding_avg * 10000.0 * funding_minutes)
            FILTER (WHERE hour <= c.top_at AND funding_avg IS NOT NULL
                    AND funding_minutes > 0)
        / nullif(
            sum(funding_minutes)
                FILTER (WHERE hour <= c.top_at AND funding_avg IS NOT NULL
                        AND funding_minutes > 0), 0
        ) AS pump_funding_bps,
        sum(funding_avg * 10000.0 * funding_minutes)
            FILTER (WHERE hour > c.top_at AND funding_avg IS NOT NULL
                    AND funding_minutes > 0)
        / nullif(
            sum(funding_minutes)
                FILTER (WHERE hour > c.top_at AND funding_avg IS NOT NULL
                        AND funding_minutes > 0), 0
        ) AS fall_funding_bps
    FROM feature_hourly
    WHERE symbol = c.symbol
      AND hour >= greatest(c.start_at, $1::timestamptz - interval '30 days')
      AND hour <= $1::timestamptz
) fstats ON true
WHERE c.status = 'open'
  AND c.direction = 'up'
  AND c.end_at IS NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.trigger_at <= $2
"""

PAST_TOP_SQL = """
SELECT symbol FROM top_warning_live
WHERE updated_at >= $1 AND minute_at >= $1 AND state = 'past_top'
"""

SQUEEZE_EVENTS_SQL = """
SELECT id, symbol, cycle_id, kind, squeeze_type, metrics, on_at, off_at,
       funding_bps_on, retail_ls_on, basis_bps_on,
       funding_bps_last, retail_ls_last, basis_bps_last
FROM cycle_watch_squeeze
WHERE on_at >= $1 OR off_at >= $1
ORDER BY coalesce(off_at, on_at) DESC, id DESC
LIMIT 100
"""

WARNING_EVENTS_SQL = """
SELECT symbol, lit_at, cleared_at, price, ls, tp, ls_min, tp_max
FROM top_warning_events
WHERE lit_at >= $1 OR cleared_at >= $1
ORDER BY coalesce(cleared_at, lit_at) DESC
LIMIT 100
"""

LIQ_BURSTS_SQL = """
SELECT time, symbol,
       coalesce(short_liq_usd, 0) AS short_liq,
       coalesce(long_liq_usd, 0) AS long_liq
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2 AND time <= $3
  AND coalesce(short_liq_usd, 0) + coalesce(long_liq_usd, 0) >= 1000
ORDER BY time DESC, (coalesce(short_liq_usd, 0) + coalesce(long_liq_usd, 0)) DESC
LIMIT 30
"""

LIQ_HEAT_SQUEEZE_SQL = """
SELECT symbol, time,
       coalesce(short_liq_usd, 0) + coalesce(long_liq_usd, 0) AS total_liq
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2 AND time <= $3
ORDER BY symbol, time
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

PHASE_CYCLE_SQL = """
SELECT id, status, start_at, trigger_at, top_at, end_at
FROM library_cycles
WHERE symbol = $1
  AND direction = 'up'
  AND (
      status = 'open'
      OR (status = 'complete' AND end_at >= $2)
  )
ORDER BY (status = 'open') DESC, start_at DESC, id DESC
LIMIT 1
"""

PHASE_SERIES_SQL = """
SELECT hour, close,
       CASE WHEN close > 0 AND oi_usd IS NOT NULL
            THEN oi_usd / close END AS oi_coins
FROM feature_hourly
WHERE symbol = $1
  AND hour >= greatest($2::timestamptz, $3::timestamptz - interval '30 days')
  AND hour <= $4::timestamptz
  AND close IS NOT NULL AND close > 0
  AND oi_usd IS NOT NULL AND oi_usd > 0
ORDER BY hour ASC
"""


class Stats(BaseModel):
    time: datetime | None = None
    price: float | None = None
    ls: float | None = None
    tp: float | None = None
    funding: float | None = None
    oi: float | None = None


class OpenCycleCache(BaseModel):
    id: int
    symbol: str
    start_at: datetime
    start_price: float | None = None
    trigger_at: datetime | None = None
    top_at: datetime | None = None
    top_price: float | None = None
    rise_pct: float | None = None
    start_oi_coins: float | None = None
    pump_funding_bps: float | None = None
    fall_funding_bps: float | None = None


class RankItem(BaseModel):
    symbol: str
    rank: int


class SlowSnapshot(BaseModel):
    cached_at: datetime
    hourly_ctx: dict[str, tuple[float | None, float | None]]
    open_cycles: dict[str, OpenCycleCache]
    top_watch: TopWatch
    rockets: list[RocketSignal]
    rocket_tally: RocketTally
    rocket_blocked_tally: RocketTally
    ranks: list[RankItem] = []
    phase_base: list[PhaseRow]
    first_hour: datetime | None = None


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
    open_up_cycles: int
    squeeze_count: int
    fall_squeeze_count: int = 0
    avoid_count: int = 0
    lit_count: int
    top_watch_24h_count: int
    bot_enabled: bool
    bot_paused: bool
    bot_state: BotState = "paused"
    bot_directions: BotDirections | None = None
    bot_disarm_reason: str | None = None
    venue: Literal["okx", "binance"] = "okx"
    data_since: str | None = None
    history_hours: float | None = None
    trading_disabled_reason: str | None = None
    pipeline: PipelineStatusResponse


DeskHeader = Header


class StarCoin(BaseModel):
    symbol: str
    live_phase: LivePhase = "unknown"
    color_band: StarColor = "other"
    vol_x: float | None = None
    rank: int | None = None
    price: float | None = None
    change_24h: float | None = None
    cycle_rise: float | None = None
    drawdown_from_high: float | None = None
    high_source: HighSource | None = None
    oi_coins_multiple: float | None = None
    ls: float | None = None
    tp: float | None = None
    funding: float | None = None
    oi: float | None = None
    oi_coins: float | None = None
    squeeze_kind: SqueezeKind | None = None
    squeeze_type: SqueezeType | None = None
    squeeze_metrics: dict | None = None
    rise_type: RiseType | None = None
    rise_metrics: dict | None = None
    top_type: TopType | None = None
    top_metrics: dict | None = None
    squeeze_funding_bps: float | None = None
    pump_funding_bps: float | None = None
    fall_funding_bps: float | None = None
    top_watch_at: datetime | None = None
    is_lit: bool = False
    is_past_top: bool = False
    hint_avoid: bool = False
    has_open_cycle: bool = False


class FeedItem(BaseModel):
    id: str
    time: datetime
    symbol: str
    kind: FeedKind
    fact: str


class HeatRow(BaseModel):
    symbol: str
    cells: list[float]
    total: float


class TopWatchPaper(BaseModel):
    window_days: int = 30
    n: int
    settled: int
    win: int
    lose: int
    neither: int
    mean_short_return_24h: float | None


class RocketPaper(BaseModel):
    window_days: int = 60
    n: int
    settled: int
    blocked_n: int
    mean_x1: float | None
    mean_x2: float | None
    mean_rand_x1: float | None
    mean_rand_x2: float | None
    win_share_x1: float | None


class PaperResults(BaseModel):
    top_watch: TopWatchPaper
    rocket: RocketPaper


class DeskResponse(BaseModel):
    header: Header
    generated_at: datetime | None = None
    market_minute_at: datetime | None = None
    slow_cached_at: datetime | None = None
    default_symbol: str | None = None
    stars: list[StarCoin]
    extra_coins: dict[str, StarCoin] = {}
    feed: list[FeedItem]
    heat_mode: Literal["squeeze", "top_liq"]
    heat_end: datetime
    heat: list[HeatRow]
    paper: PaperResults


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


class Bucket(BaseModel):
    time: datetime
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    oi: float | None = None
    oi_coins: float | None = None
    funding: float | None = None


class PhasePoint(BaseModel):
    hour: datetime
    close: float
    oi_coins: float
    segment: PhaseSegment


class PhasePortrait(BaseModel):
    cycle_id: int
    status: Literal["open", "complete"]
    start_at: datetime
    trigger_at: datetime
    top_at: datetime
    points: list[PhasePoint]


class ChartResponse(BaseModel):
    symbol: str
    bar: Bar
    buckets: list[Bucket]
    watch_line: float | None
    phase_portrait: PhasePortrait | None = None


def _finite(value: float | None) -> float | None:
    if value is None:
        return None
    num = float(value)
    return num if isfinite(num) else None


def _fmt_bps_pct(bps: float, digits: int = 2) -> str:
    pct = bps / 100.0
    sign = "−" if pct < 0 else ("+" if pct > 0 else "")
    return f"{sign}{abs(pct):.{digits}f}%"


def _fmt_ret_pct(ret: float, digits: int = 1) -> str:
    pct = ret * 100.0
    sign = "−" if pct < 0 else ("+" if pct > 0 else "")
    return f"{sign}{abs(pct):.{digits}f}%"


def _fmt_usd(amount: float) -> str:
    if amount >= 1_000_000:
        return f"${amount / 1_000_000:.2f}M"
    return f"${amount / 1_000:.1f}k"


def is_hint_avoid(
    symbol: str,
    *,
    is_past_top: bool,
    funding: float | None,
    ls: float | None,
) -> bool:
    """Descriptive avoid hint: past_top + funding <= -0.10% + retail L/S >= 1.2."""
    if symbol in AVOID_EXCLUDED_SYMBOLS or not is_past_top:
        return False
    if funding is None or ls is None:
        return False
    return funding <= AVOID_MAX_FUNDING_RATE and ls >= AVOID_MIN_RETAIL_LS


def star_color_band(
    *,
    is_lit: bool,
    top_type: TopType | None = None,
    is_pump_squeeze: bool = False,
    pump_squeeze_type: SqueezeType | None = None,
    is_avoid: bool = False,
    is_fall_squeeze: bool = False,
    has_top_watch_24h: bool,
    live_phase: str,
) -> StarColor:
    """Dot priority: lit > top_signal (non-avoid) > pump > avoid > fall > watch."""
    if is_lit:
        return "lit"
    if top_type is not None and not is_avoid:
        return "top_signal"
    if is_pump_squeeze:
        if pump_squeeze_type == "s2_rocket":
            return "squeeze_rocket"
        if pump_squeeze_type == "s3_retail_long":
            return "squeeze_s3"
        return "squeeze"
    if is_avoid:
        return "avoid"
    if is_fall_squeeze:
        return "squeeze_fall"
    if has_top_watch_24h:
        return "top_watch"
    if live_phase in ("launch", "rally"):
        return "rally"
    return "other"


def choose_default_symbol(
    *,
    lit: list[Lit],
    pump_squeeze,
    avoid_coins=(),
    fall_squeeze=(),
    stars: list[StarCoin],
) -> str | None:
    """Default selection: lit > pump > avoid > fall > star."""
    if lit:
        return lit[0].symbol
    if pump_squeeze:
        strongest = min(pump_squeeze, key=lambda row: (row.funding_bps, -row.id))
        return strongest.symbol
    if avoid_coins:
        strongest = min(
            avoid_coins,
            key=lambda row: (
                row.funding if row.funding is not None else 0.0,
                row.symbol,
            ),
        )
        return strongest.symbol
    if fall_squeeze:
        strongest = min(fall_squeeze, key=lambda row: (row.funding_bps, -row.id))
        return strongest.symbol
    if stars:
        return stars[0].symbol
    return None


async def latest_stats(db, latest):
    if latest is None:
        return {}
    return {
        row["symbol"]: Stats.model_validate(dict(row))
        for row in await db.fetch(MINUTE_STATS_SQL, latest, timeout=4)
    }


def _build_coin(
    symbol: str,
    *,
    stats_map: dict[str, Stats],
    phases: dict,
    hourly_ctx: dict[str, tuple[float | None, float | None]],
    open_cycles: dict[str, dict],
    ref_highs: dict[str, ReferenceHigh],
    pump_squeeze_by_sym: dict,
    fall_squeeze_by_sym: dict,
    lit_by_sym: dict[str, Lit],
    past_top_syms: set[str],
    top_watch_latest_48h: dict[str, datetime],
    top_watch_24h_syms: set[str],
    active_top_by_sym: dict[str, ActiveCycleType] | None = None,
    active_rise_by_sym: dict[str, ActiveCycleType] | None = None,
) -> StarCoin:
    st = stats_map.get(symbol, Stats())
    lit_row = lit_by_sym.get(symbol)
    price = _finite(st.price)
    ls = _finite(st.ls)
    tp = _finite(st.tp)
    if lit_row is not None:
        if price is None:
            price = _finite(lit_row.close)
        if ls is None:
            ls = _finite(lit_row.ls)
        if tp is None:
            tp = _finite(lit_row.tp)
    funding = _finite(st.funding)
    oi = _finite(st.oi)
    oi_coins = oi / price if oi is not None and price and price > 0 else None

    phase_row = phases.get(symbol)
    if phase_row is not None and phase_row.live is not None:
        live_phase: LivePhase = phase_row.live.phase
    elif phase_row is not None and phase_row.phase is not None:
        live_phase = phase_row.phase
    else:
        live_phase = "unknown"

    price_24h, hourly_vol_x = hourly_ctx.get(symbol, (None, None))
    vol_x = _finite(hourly_vol_x)
    if vol_x is None and phase_row is not None:
        vol_x = _finite(phase_row.vol_x)
    change_24h = (
        price / price_24h - 1.0
        if price is not None and price_24h is not None and price_24h > 0
        else None
    )

    cycle = open_cycles.get(symbol)
    cycle_rise = None
    drawdown_from_high = None
    high_source: HighSource | None = None
    oi_coins_multiple = None
    pump_funding_bps = None
    fall_funding_bps = None
    if cycle is not None:
        start_price = _finite(cycle["start_price"])
        if price is not None and start_price and start_price > 0:
            cycle_rise = price / start_price - 1.0
        elif cycle["rise_pct"] is not None:
            cycle_rise = _finite(cycle["rise_pct"] / 100.0)
        start_oi = _finite(cycle["start_oi_coins"])
        if oi_coins is not None and start_oi and start_oi > 0:
            oi_coins_multiple = oi_coins / start_oi
        pump_funding_bps = _finite(cycle.get("pump_funding_bps"))
        fall_funding_bps = _finite(cycle.get("fall_funding_bps"))
    ref_high = ref_highs.get(symbol)
    if ref_high is not None and ref_high.high is not None and ref_high.high > 0:
        high_source = ref_high.source
        if price is not None:
            drawdown_from_high = min(0.0, price / ref_high.high - 1.0)

    pump_sq = pump_squeeze_by_sym.get(symbol)
    fall_sq = fall_squeeze_by_sym.get(symbol)
    squeeze_kind: SqueezeKind | None = None
    squeeze_type: SqueezeType | None = None
    squeeze_metrics: dict | None = None
    squeeze_funding_bps = None
    if pump_sq is not None:
        squeeze_kind = "pump"
        squeeze_type = pump_sq.squeeze_type
        squeeze_metrics = pump_sq.metrics
        squeeze_funding_bps = _finite(pump_sq.funding_bps)
        if pump_funding_bps is None:
            pump_funding_bps = squeeze_funding_bps
    elif fall_sq is not None:
        squeeze_kind = "fall"
        squeeze_funding_bps = _finite(fall_sq.funding_bps)
        if fall_funding_bps is None:
            fall_funding_bps = squeeze_funding_bps

    top_ev = (active_top_by_sym or {}).get(symbol)
    rise_ev = (active_rise_by_sym or {}).get(symbol)
    top_type = top_ev.type if top_ev is not None else None
    top_metrics = top_ev.metrics if top_ev is not None else None
    rise_type = None
    rise_metrics = None
    if pump_sq is not None and pump_sq.squeeze_type is not None:
        rise_type = pump_sq.squeeze_type
        rise_metrics = pump_sq.metrics
    elif rise_ev is not None:
        rise_type = rise_ev.type
        rise_metrics = rise_ev.metrics

    is_lit = lit_row is not None
    is_past_top = (not is_lit) and (symbol in past_top_syms)
    hint_avoid = is_hint_avoid(symbol, is_past_top=is_past_top, funding=funding, ls=ls)
    color = star_color_band(
        is_lit=is_lit,
        top_type=top_type,
        is_pump_squeeze=pump_sq is not None,
        pump_squeeze_type=squeeze_type,
        is_avoid=hint_avoid,
        is_fall_squeeze=fall_sq is not None,
        has_top_watch_24h=symbol in top_watch_24h_syms,
        live_phase=live_phase,
    )
    return StarCoin(
        symbol=symbol,
        live_phase=live_phase,
        color_band=color,
        vol_x=vol_x,
        rank=None,
        price=price,
        change_24h=change_24h,
        cycle_rise=cycle_rise,
        drawdown_from_high=drawdown_from_high,
        high_source=high_source,
        oi_coins_multiple=oi_coins_multiple,
        ls=ls,
        tp=tp,
        funding=funding,
        oi=oi,
        oi_coins=oi_coins,
        squeeze_kind=squeeze_kind,
        squeeze_type=squeeze_type,
        squeeze_metrics=squeeze_metrics,
        rise_type=rise_type,
        rise_metrics=rise_metrics,
        top_type=top_type,
        top_metrics=top_metrics,
        squeeze_funding_bps=squeeze_funding_bps,
        pump_funding_bps=pump_funding_bps,
        fall_funding_bps=fall_funding_bps,
        top_watch_at=top_watch_latest_48h.get(symbol),
        is_lit=is_lit,
        is_past_top=is_past_top,
        hint_avoid=hint_avoid,
        has_open_cycle=cycle is not None,
    )


def _build_feed(
    *,
    now: datetime,
    warning_events: list,
    top_watch_signals: list,
    squeeze_events: list,
    rockets: list,
    liq_bursts: list,
) -> list[FeedItem]:
    since_7d = now - timedelta(days=7)
    items: list[FeedItem] = []

    for row in warning_events:
        sym = row["symbol"]
        lit_at = row["lit_at"]
        cleared_at = row["cleared_at"]
        if lit_at is not None and lit_at >= since_7d:
            fact = (
                f"散户 {row['ls_min']:.2f}→{row['ls']:.2f} · "
                f"大户 {row['tp_max']:.2f}→{row['tp']:.2f}"
            )
            items.append(
                FeedItem(
                    id=f"lit:{sym}:{int(lit_at.timestamp())}",
                    time=lit_at,
                    symbol=sym,
                    kind="lit",
                    fact=fact,
                )
            )
        if cleared_at is not None and cleared_at >= since_7d:
            mins = max(1, round((cleared_at - lit_at).total_seconds() / 60))
            dur = f"{mins} 分钟" if mins < 120 else f"{mins / 60:.1f} 小时"
            items.append(
                FeedItem(
                    id=f"cleared:{sym}:{int(cleared_at.timestamp())}",
                    time=cleared_at,
                    symbol=sym,
                    kind="cleared",
                    fact=f"亮 {dur}",
                )
            )

    for sig in top_watch_signals:
        if sig.signal_at < since_7d:
            continue
        if sig.resolved_at is not None:
            if sig.ret_24h is not None:
                fact = f"24h 做空 {_fmt_ret_pct(-sig.ret_24h)} · 已结算"
            else:
                fact = "24h 做空 已结算"
        else:
            fact = f"涨幅 +{sig.rise * 100:.0f}% · 成交 ×{sig.vol_x:.1f}"
        items.append(
            FeedItem(
                id=f"tw:{sig.id}",
                time=sig.signal_at,
                symbol=sig.symbol,
                kind="top_watch",
                fact=fact,
            )
        )

    for row in squeeze_events:
        sym = row["symbol"]
        sq_kind = row.get("kind") or "pump"
        sq_type = row.get("squeeze_type")
        raw_m = row.get("metrics")
        if isinstance(raw_m, str):
            sq_metrics = json.loads(raw_m)
        elif isinstance(raw_m, dict):
            sq_metrics = raw_m
        else:
            sq_metrics = {}
        is_fall = sq_kind == "fall"
        on_at = row["on_at"]
        off_at = row["off_at"]
        if on_at is not None and on_at >= since_7d:
            bps = row["funding_bps_last"] if off_at is None else row["funding_bps_on"]
            retail = row["retail_ls_last"] if off_at is None else row["retail_ls_on"]
            if not is_fall and sq_type == "s2_rocket":
                parts = ["逼空·火箭", "爆空占优"]
                rise_m = _finite(sq_metrics.get("rise_pct"))
                hrs_m = _finite(sq_metrics.get("hours_up"))
                if rise_m is not None:
                    parts.append(f"涨 +{rise_m:.0f}%")
                if hrs_m is not None:
                    parts.append(f"用时 {hrs_m:.0f}h")
            else:
                prefix = "高点后资金费" if is_fall else "资金费"
                parts = []
                if not is_fall and sq_type == "s1_slow":
                    parts.append("逼空·慢(BICO型)")
                elif not is_fall and sq_type == "s3_retail_long":
                    parts.append("负费率·散户偏多")
                parts.append(f"{prefix} {_fmt_bps_pct(bps)}")
                if retail is not None:
                    parts.append(f"散户 {retail:.2f}")
            items.append(
                FeedItem(
                    id=f"sq-on:{row['id']}",
                    time=on_at,
                    symbol=sym,
                    kind="fall_on" if is_fall else "squeeze_on",
                    fact=" · ".join(parts),
                )
            )
        if off_at is not None and off_at >= since_7d:
            bps = row["funding_bps_last"]
            prefix = "高点后资金费" if is_fall else "资金费"
            items.append(
                FeedItem(
                    id=f"sq-off:{row['id']}",
                    time=off_at,
                    symbol=sym,
                    kind="fall_off" if is_fall else "squeeze_off",
                    fact=f"解除 · {prefix} {_fmt_bps_pct(bps)}",
                )
            )

    status_labels = {
        "pending": "等待成交",
        "no_fill": "未成交",
        "censored": "数据不足",
    }
    for sig in rockets:
        if sig.blocked:
            event_time = sig.anchor_at
            kind: FeedKind = "rocket_blocked"
            fact = f"涨幅 +{sig.rise_pct:.0f}% · 逼空中拦截"
        elif sig.status == "scored" and sig.scored_at is not None:
            event_time = sig.scored_at
            kind = "rocket"
            if sig.x1_ret is not None:
                fact = f"已结算 · 止损/72h {_fmt_ret_pct(sig.x1_ret)}"
            else:
                fact = "已结算"
        elif sig.status == "filled" and sig.fill_at is not None:
            event_time = sig.fill_at
            kind = "rocket"
            fact = f"持有中 · 涨幅 +{sig.rise_pct:.0f}%"
        else:
            event_time = sig.anchor_at
            kind = "rocket"
            label = status_labels.get(sig.status, sig.status)
            fact = f"{label} · 涨幅 +{sig.rise_pct:.0f}%"
        if event_time < since_7d:
            continue
        items.append(
            FeedItem(
                id=f"rk:{sig.id}",
                time=event_time,
                symbol=sig.symbol,
                kind=kind,
                fact=fact,
            )
        )

    for row in liq_bursts:
        ts = row["time"]
        sym = row["symbol"]
        short_liq = float(row["short_liq"] or 0.0)
        long_liq = float(row["long_liq"] or 0.0)
        total = short_liq + long_liq
        if short_liq >= long_liq * 2:
            side = "空单"
        elif long_liq >= short_liq * 2:
            side = "多单"
        else:
            side = "多空"
        items.append(
            FeedItem(
                id=f"liq:{sym}:{int(ts.timestamp())}",
                time=ts,
                symbol=sym,
                kind="liq_burst",
                fact=f"{side} {_fmt_usd(total)} · 1 分钟内",
            )
        )

    items.sort(key=lambda item: (item.time, item.symbol, item.kind), reverse=True)
    return items[:50]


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
    db, redis, now, *, venue: Literal["okx", "binance"] = "okx"
) -> SlowSnapshot:
    slow_key = venue_cache_key(DESK_SLOW_CACHE_KEY, venue)
    if redis is not None:
        cached = await redis.get(slow_key)
        if cached:
            return SlowSnapshot.model_validate_json(cached)

    end_hour = floor_hour(now)
    latest_pub = latest_published_hour(now)

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        phase_base = await latest_phase_rows(db, now)
        rockets, rocket_tally, rocket_blocked_tally = await read_rockets(db, now)
        top_watch = await read_top_watch(db, now)
        hourly_rows = await db.fetch(
            HOURLY_CONTEXT_SQL, end_hour - timedelta(days=7), end_hour, timeout=4
        )
        open_cycle_rows = await db.fetch(OPEN_CYCLES_SQL, latest_pub, now, timeout=4)
        fetchval = getattr(db, "fetchval", None)
        first_hour = (
            await fetchval(FIRST_HOUR_SQL, timeout=4) if fetchval is not None else None
        )

    snapshot = SlowSnapshot(
        cached_at=now,
        hourly_ctx={
            row["symbol"]: (_finite(row["price_24h"]), _finite(row["vol_x"]))
            for row in hourly_rows
        },
        open_cycles={
            row["symbol"]: OpenCycleCache.model_validate(dict(row))
            for row in open_cycle_rows
        },
        top_watch=top_watch,
        rockets=rockets,
        rocket_tally=rocket_tally,
        rocket_blocked_tally=rocket_blocked_tally,
        ranks=[],
        phase_base=phase_base,
        first_hour=first_hour,
    )
    if redis is not None:
        await redis.set(slow_key, snapshot.model_dump_json(), ex=DESK_SLOW_CACHE_TTL)
    return snapshot


async def read_desk(db, redis, now, *, venue: Literal["okx", "binance"] = "okx"):
    pipeline = (
        await pipeline_status(db, redis, now, venue="binance")
        if venue == "binance"
        else await pipeline_status(db, redis, now)
    )
    warnings = await read_top_warnings(db, now, include_history=False)
    slow = await _read_slow_snapshot(db, redis, now, venue=venue)

    since_7d = now - timedelta(days=7)

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        stats = await latest_stats(db, now)
        phase_rows = [row.model_copy() for row in slow.phase_base]
        await attach_live(db, phase_rows, now)
        phases = {row.symbol: row for row in phase_rows}
        active_squeeze = await read_active_squeeze(db)
        active_cycle_types = await read_active_cycle_types(db)
        past_top_rows = await db.fetch(PAST_TOP_SQL, now - WARNING_FRESHNESS, timeout=4)
        past_top_syms = {row["symbol"] for row in past_top_rows}
        # Shared rule v2.1 reference high (live open-cycle highs + 30d fallback for
        # non-cycle past_top coins) on the 10s fast path.
        ref_highs = await read_open_cycle_highs(db, now, timeout=4)
        fallback_syms = sorted(past_top_syms - ref_highs.keys())
        if fallback_syms:
            ref_highs.update(
                await read_low30_highs(db, now, fallback_syms, timeout=4, venue=venue)
            )
        squeeze_events = await db.fetch(SQUEEZE_EVENTS_SQL, since_7d, timeout=4)
        warning_events = await db.fetch(WARNING_EVENTS_SQL, since_7d, timeout=4)
        bot_row = await db.fetchrow(BOT_STATUS_SQL, timeout=4)

        market_minute_at = (
            max((st.time for st in stats.values() if st.time is not None), default=None)
            or pipeline.latest_minute
        )
        heat_end = (market_minute_at or now).replace(second=0, microsecond=0)
        heat_start = heat_end - timedelta(minutes=29)
        burst_end = heat_end
        burst_start = burst_end - timedelta(minutes=60)

        pump_squeeze = sorted(
            (row for row in active_squeeze if row.kind == "pump"),
            key=lambda row: (row.funding_bps, -row.id),
        )
        fall_squeeze = sorted(
            (row for row in active_squeeze if row.kind == "fall"),
            key=lambda row: (row.funding_bps, -row.id),
        )
        squeeze_syms = list(
            dict.fromkeys(row.symbol for row in (*pump_squeeze, *fall_squeeze))
        )
        if squeeze_syms:
            heat_mode: Literal["squeeze", "top_liq"] = "squeeze"
            heat_syms = squeeze_syms[:16]
            heat_rows = await db.fetch(
                LIQ_HEAT_SQUEEZE_SQL, heat_syms, heat_start, heat_end, timeout=4
            )
            liq_bursts = await db.fetch(
                LIQ_BURSTS_SQL, squeeze_syms, burst_start, burst_end, timeout=4
            )
        else:
            heat_mode = "top_liq"
            heat_rows = await db.fetch(
                LIQ_HEAT_TOP16_SQL, heat_start, heat_end, timeout=4
            )
            heat_syms = list(dict.fromkeys(row["symbol"] for row in heat_rows))
            liq_bursts = []

    hourly_ctx = slow.hourly_ctx
    open_cycles = {sym: item.model_dump() for sym, item in slow.open_cycles.items()}
    pump_squeeze_by_sym = {row.symbol: row for row in pump_squeeze}
    fall_squeeze_by_sym = {row.symbol: row for row in fall_squeeze}
    active_top_by_sym: dict[str, ActiveCycleType] = {}
    active_rise_by_sym: dict[str, ActiveCycleType] = {}
    for ev in active_cycle_types:
        if ev.kind == "top" and ev.symbol not in active_top_by_sym:
            active_top_by_sym[ev.symbol] = ev
        elif ev.kind == "rise" and ev.symbol not in active_rise_by_sym:
            active_rise_by_sym[ev.symbol] = ev
    lit_by_sym = {row.symbol: row for row in warnings.lit}
    top_watch = slow.top_watch

    cutoff_24h = now - timedelta(hours=24)
    cutoff_48h = now - timedelta(hours=48)
    top_watch_24h_syms: set[str] = set()
    top_watch_latest_48h: dict[str, datetime] = {}
    top_watch_24h_count = 0
    for sig in top_watch.signals:
        if sig.signal_at >= cutoff_24h:
            top_watch_24h_syms.add(sig.symbol)
            top_watch_24h_count += 1
        if sig.signal_at >= cutoff_48h and sig.symbol not in top_watch_latest_48h:
            top_watch_latest_48h[sig.symbol] = sig.signal_at

    coin_kwargs = dict(
        stats_map=stats,
        phases=phases,
        hourly_ctx=hourly_ctx,
        open_cycles=open_cycles,
        ref_highs=ref_highs,
        pump_squeeze_by_sym=pump_squeeze_by_sym,
        fall_squeeze_by_sym=fall_squeeze_by_sym,
        lit_by_sym=lit_by_sym,
        past_top_syms=past_top_syms,
        top_watch_latest_48h=top_watch_latest_48h,
        top_watch_24h_syms=top_watch_24h_syms,
        active_top_by_sym=active_top_by_sym,
        active_rise_by_sym=active_rise_by_sym,
    )
    stars = [_build_coin(sym, **coin_kwargs) for sym in stats]
    feed = _build_feed(
        now=now,
        warning_events=warning_events,
        top_watch_signals=top_watch.signals,
        squeeze_events=squeeze_events,
        rockets=slow.rockets,
        liq_bursts=liq_bursts,
    )
    heat = _build_heat_rows(heat_syms, heat_rows, heat_start)

    extra_syms = (
        {item.symbol for item in feed}
        | {row.symbol for row in heat}
        | set(pump_squeeze_by_sym)
        | set(fall_squeeze_by_sym)
        | set(active_top_by_sym)
        | set(lit_by_sym)
    ) - set(stats)
    extra_coins = {sym: _build_coin(sym, **coin_kwargs) for sym in sorted(extra_syms)}

    avoid_coins = [coin for coin in stars if coin.hint_avoid]
    default_symbol = choose_default_symbol(
        lit=warnings.lit,
        pump_squeeze=pump_squeeze,
        avoid_coins=avoid_coins,
        fall_squeeze=fall_squeeze,
        stars=stars,
    )
    tw_tally = top_watch.tally
    rk_tally = slow.rocket_tally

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
            open_up_cycles=len(open_cycles),
            squeeze_count=len(pump_squeeze),
            fall_squeeze_count=len(fall_squeeze),
            avoid_count=len(avoid_coins),
            lit_count=len(warnings.lit),
            top_watch_24h_count=top_watch_24h_count,
            bot_enabled=bot_running,
            bot_paused=not bot_running,
            bot_state=bot_state,
            bot_directions=bot_directions,
            bot_disarm_reason=bot_disarm_reason,
            venue=venue,
            data_since=data_since,
            history_hours=history_hours,
            trading_disabled_reason=trading_disabled_reason,
            pipeline=pipeline.model_copy(update={"minutes": None, "hours": None}),
        ),
        generated_at=now,
        market_minute_at=market_minute_at,
        slow_cached_at=slow.cached_at,
        default_symbol=default_symbol,
        stars=stars,
        extra_coins=extra_coins,
        feed=feed,
        heat_mode=heat_mode,
        heat_end=heat_end,
        heat=heat,
        paper=PaperResults(
            top_watch=TopWatchPaper(
                window_days=30,
                n=tw_tally.n,
                settled=tw_tally.resolved,
                win=tw_tally.win,
                lose=tw_tally.lose,
                neither=tw_tally.neither,
                mean_short_return_24h=tw_tally.mean_short_return_24h,
            ),
            rocket=RocketPaper(
                window_days=60,
                n=rk_tally.n,
                settled=rk_tally.scored,
                blocked_n=slow.rocket_blocked_tally.n,
                mean_x1=rk_tally.mean_x1,
                mean_x2=rk_tally.mean_x2,
                mean_rand_x1=rk_tally.mean_rand_x1,
                mean_rand_x2=rk_tally.mean_rand_x2,
                win_share_x1=rk_tally.win_share_x1,
            ),
        ),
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

    funding = _finite(fund_row["funding_rate"]) if fund_row is not None else None
    funding_at = fund_row["time"] if funding is not None else None
    ls = _finite(ls_row["ratio"]) if ls_row is not None else None
    ls_at = ls_row["time"] if ls is not None else None
    tp = _finite(tp_row["ratio"]) if tp_row is not None else None
    tp_at = tp_row["time"] if tp is not None else None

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
    )


async def read_chart(db, symbol, bar, now, watch_line):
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
        cycle = await db.fetchrow(
            PHASE_CYCLE_SQL, symbol, now - timedelta(days=7), timeout=4
        )
        phase_rows = (
            await db.fetch(
                PHASE_SERIES_SQL,
                symbol,
                cycle["start_at"],
                now,
                cycle["end_at"] or now,
                timeout=4,
            )
            if cycle is not None
            else []
        )

    buckets: list[Bucket] = []
    if rows:
        by_time = {row["time"]: Bucket.model_validate(dict(row)) for row in rows}
        first = rows[0]["time"]
        for index in range((rows[-1]["time"] - first) // step + 1):
            time = first + index * step
            buckets.append(by_time.get(time) or Bucket(time=time))

    portrait = None
    if cycle is not None and phase_rows:
        trigger_at = cycle["trigger_at"]
        top_at = cycle["top_at"]
        points: list[PhasePoint] = []
        for row in phase_rows:
            hr = row["hour"]
            close = _finite(row["close"])
            oi_coins = _finite(row["oi_coins"])
            if close is None or oi_coins is None:
                continue
            if hr < trigger_at:
                seg: PhaseSegment = "pre"
            elif hr <= top_at:
                seg = "rise"
            else:
                seg = "after_top"
            points.append(
                PhasePoint(hour=hr, close=close, oi_coins=oi_coins, segment=seg)
            )
        if points:
            portrait = PhasePortrait(
                cycle_id=cycle["id"],
                status=cycle["status"],
                start_at=cycle["start_at"],
                trigger_at=trigger_at,
                top_at=top_at,
                points=points,
            )

    return ChartResponse(
        symbol=symbol,
        bar=bar,
        buckets=buckets,
        watch_line=watch_line,
        phase_portrait=portrait,
    )


@router.get("", response_model=DeskResponse)
async def desk(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    venue = request_venue(request)
    cache_key = venue_cache_key(DESK_CACHE_KEY, venue)
    cached = await redis.get(cache_key)
    if cached:
        return DeskResponse.model_validate_json(cached)
    now = datetime.now(timezone.utc)
    result = (
        await read_desk(db, redis, now, venue="binance")
        if venue == "binance"
        else await read_desk(db, redis, now)
    )
    await redis.set(cache_key, result.model_dump_json(), ex=DESK_CACHE_TTL)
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
    key = venue_cache_key(f"api:desk:chart:v4:{symbol}:{bar}", venue)
    cached = await redis.get(key)
    if cached:
        return ChartResponse.model_validate_json(cached)
    now = datetime.now(timezone.utc)
    warnings = await read_top_warnings(db, now, include_history=False)
    row = next(
        (item for item in [*warnings.lit, *warnings.watch] if item.symbol == symbol),
        None,
    )
    line = 2 * row.close / (1 + row.rise) if row else None
    result = await read_chart(db, symbol, bar, now, line)
    await redis.set(key, result.model_dump_json(), ex=60)
    return result

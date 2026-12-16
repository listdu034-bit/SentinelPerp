"""Read-only cold-neon desk snapshots and chart series using local market data."""

from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Literal

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.api.pipeline import pipeline_status
from backend.api.schemas import PipelineStatusResponse
from backend.features.hourly import floor_hour
from backend.opportunities.cycle_watch import latest_published_hour
from backend.opportunities.cycle_watch_read import SqueezeKind, read_cycle_watch
from backend.opportunities.phase_live import LivePhase
from backend.opportunities.phase_read import latest_phases
from backend.opportunities.ranking import read_latest_up
from backend.opportunities.top_warning_live import FRESHNESS as WARNING_FRESHNESS
from backend.opportunities.top_warning_read import Lit, read_top_warnings
from backend.opportunities.top_watch_read import read_top_watch

router = APIRouter(prefix="/desk")
Bar = Literal["1H", "4H", "1D"]
STEPS = {"1H": timedelta(hours=1), "4H": timedelta(hours=4), "1D": timedelta(days=1)}
BAR_BUCKETS = {"1H": 36, "4H": 36, "1D": 36}
StarColor = Literal[
    "lit", "squeeze", "avoid", "squeeze_fall", "top_watch", "rally", "other"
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
BOT_ENABLED_SQL = (
    "SELECT enabled FROM trade_bot_settings WHERE exchange='okx' AND env='demo'"
)

MINUTE_STATS_SQL = """
SELECT DISTINCT ON (symbol) symbol, price_close AS price,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
    CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp,
    CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding,
    CASE WHEN oi_status = 'VALID' THEN oi_usd END AS oi
FROM market_features_1m
WHERE time >= $1::timestamptz - interval '5 minutes' AND time <= $1 AND is_final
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
WHERE c.status = 'open' AND c.direction = 'up'
"""

PAST_TOP_SQL = """
SELECT symbol FROM top_warning_live
WHERE updated_at >= $1 AND minute_at >= $1 AND state = 'past_top'
"""

SQUEEZE_EVENTS_SQL = """
SELECT id, symbol, cycle_id, kind, on_at, off_at,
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
  AND is_final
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
  AND is_final
ORDER BY symbol, time
"""

LIQ_HEAT_TOP16_SQL = """
WITH mins AS (
    SELECT symbol, time,
           coalesce(short_liq_usd, 0) + coalesce(long_liq_usd, 0) AS total_liq
    FROM market_features_1m
    WHERE time >= $1 AND time <= $2 AND is_final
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
    price: float | None = None
    ls: float | None = None
    tp: float | None = None
    funding: float | None = None
    oi: float | None = None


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
    pipeline: PipelineStatusResponse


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
    oi_coins_multiple: float | None = None
    ls: float | None = None
    tp: float | None = None
    funding: float | None = None
    oi: float | None = None
    oi_coins: float | None = None
    squeeze_kind: SqueezeKind | None = None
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
    default_symbol: str | None = None
    stars: list[StarCoin]
    extra_coins: dict[str, StarCoin] = {}
    feed: list[FeedItem]
    heat_mode: Literal["squeeze", "top_liq"]
    heat_end: datetime
    heat: list[HeatRow]
    paper: PaperResults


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
    is_pump_squeeze: bool = False,
    is_avoid: bool = False,
    is_fall_squeeze: bool = False,
    has_top_watch_24h: bool,
    live_phase: str,
) -> StarColor:
    """Dot priority: lit > pump > avoid > fall > top_watch > rally > other."""
    if is_lit:
        return "lit"
    if is_pump_squeeze:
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
    ranks: list,
    stars: list[StarCoin],
) -> str | None:
    """Default selection: lit > pump > avoid > fall > top up > star."""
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
    if ranks:
        return ranks[0]["symbol"]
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
    pump_squeeze_by_sym: dict,
    fall_squeeze_by_sym: dict,
    lit_by_sym: dict[str, Lit],
    past_top_syms: set[str],
    top_watch_latest_48h: dict[str, datetime],
    top_watch_24h_syms: set[str],
    rank_by_sym: dict[str, int],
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
    oi_coins_multiple = None
    pump_funding_bps = None
    fall_funding_bps = None
    if cycle is not None:
        start_price = _finite(cycle["start_price"])
        if price is not None and start_price and start_price > 0:
            cycle_rise = price / start_price - 1.0
        elif cycle["rise_pct"] is not None:
            cycle_rise = _finite(cycle["rise_pct"] / 100.0)
        top_price = _finite(cycle.get("top_price"))
        if price is not None and top_price and top_price > 0:
            drawdown_from_high = min(0.0, price / top_price - 1.0)
        start_oi = _finite(cycle["start_oi_coins"])
        if oi_coins is not None and start_oi and start_oi > 0:
            oi_coins_multiple = oi_coins / start_oi
        pump_funding_bps = _finite(cycle.get("pump_funding_bps"))
        fall_funding_bps = _finite(cycle.get("fall_funding_bps"))

    pump_sq = pump_squeeze_by_sym.get(symbol)
    fall_sq = fall_squeeze_by_sym.get(symbol)
    squeeze_kind: SqueezeKind | None = None
    squeeze_funding_bps = None
    if pump_sq is not None:
        squeeze_kind = "pump"
        squeeze_funding_bps = _finite(pump_sq.funding_bps)
        if pump_funding_bps is None:
            pump_funding_bps = squeeze_funding_bps
    elif fall_sq is not None:
        squeeze_kind = "fall"
        squeeze_funding_bps = _finite(fall_sq.funding_bps)
        if fall_funding_bps is None:
            fall_funding_bps = squeeze_funding_bps

    is_lit = lit_row is not None
    is_past_top = (not is_lit) and (symbol in past_top_syms)
    hint_avoid = is_hint_avoid(symbol, is_past_top=is_past_top, funding=funding, ls=ls)
    color = star_color_band(
        is_lit=is_lit,
        is_pump_squeeze=pump_sq is not None,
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
        rank=rank_by_sym.get(symbol),
        price=price,
        change_24h=change_24h,
        cycle_rise=cycle_rise,
        drawdown_from_high=drawdown_from_high,
        oi_coins_multiple=oi_coins_multiple,
        ls=ls,
        tp=tp,
        funding=funding,
        oi=oi,
        oi_coins=oi_coins,
        squeeze_kind=squeeze_kind,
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
        is_fall = sq_kind == "fall"
        on_at = row["on_at"]
        off_at = row["off_at"]
        if on_at is not None and on_at >= since_7d:
            bps = row["funding_bps_last"] if off_at is None else row["funding_bps_on"]
            retail = row["retail_ls_last"] if off_at is None else row["retail_ls_on"]
            prefix = "高点后资金费" if is_fall else "资金费"
            parts = [f"{prefix} {_fmt_bps_pct(bps)}"]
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


async def read_desk(db, redis, now, *, bot_paused: bool = True):
    pipeline = await pipeline_status(db, redis, now)
    warnings = await read_top_warnings(db, now, include_history=False)
    _, ranks, _ = await read_latest_up(db)

    since_7d = now - timedelta(days=7)
    end_hour = floor_hour(now)
    latest_pub = latest_published_hour(now)
    heat_end = (now - timedelta(minutes=3)).replace(second=0, microsecond=0)
    heat_start = heat_end - timedelta(minutes=29)
    burst_start = now - timedelta(minutes=63)
    burst_end = now - timedelta(minutes=3)

    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        stats = await latest_stats(db, pipeline.latest_final_minute)
        phases = {row.symbol: row for row in await latest_phases(db, now)}
        cycle_watch = await read_cycle_watch(db, now)
        top_watch = await read_top_watch(db, now)
        hourly_rows = await db.fetch(
            HOURLY_CONTEXT_SQL, end_hour - timedelta(days=7), end_hour, timeout=4
        )
        open_cycle_rows = await db.fetch(OPEN_CYCLES_SQL, latest_pub, timeout=4)
        past_top_rows = await db.fetch(PAST_TOP_SQL, now - WARNING_FRESHNESS, timeout=4)
        squeeze_events = await db.fetch(SQUEEZE_EVENTS_SQL, since_7d, timeout=4)
        warning_events = await db.fetch(WARNING_EVENTS_SQL, since_7d, timeout=4)
        enabled = await db.fetchval(BOT_ENABLED_SQL, timeout=4)

        pump_squeeze = sorted(
            (row for row in cycle_watch.active_squeeze if row.kind == "pump"),
            key=lambda row: (row.funding_bps, -row.id),
        )
        fall_squeeze = sorted(
            (row for row in cycle_watch.active_squeeze if row.kind == "fall"),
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

    hourly_ctx = {
        row["symbol"]: (_finite(row["price_24h"]), _finite(row["vol_x"]))
        for row in hourly_rows
    }
    open_cycles = {row["symbol"]: dict(row) for row in open_cycle_rows}
    past_top_syms = {row["symbol"] for row in past_top_rows}
    pump_squeeze_by_sym = {row.symbol: row for row in pump_squeeze}
    fall_squeeze_by_sym = {row.symbol: row for row in fall_squeeze}
    lit_by_sym = {row.symbol: row for row in warnings.lit}
    rank_by_sym = {row["symbol"]: int(row["rank"]) for row in ranks}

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
        pump_squeeze_by_sym=pump_squeeze_by_sym,
        fall_squeeze_by_sym=fall_squeeze_by_sym,
        lit_by_sym=lit_by_sym,
        past_top_syms=past_top_syms,
        top_watch_latest_48h=top_watch_latest_48h,
        top_watch_24h_syms=top_watch_24h_syms,
        rank_by_sym=rank_by_sym,
    )
    stars = [_build_coin(sym, **coin_kwargs) for sym in stats]
    feed = _build_feed(
        now=now,
        warning_events=warning_events,
        top_watch_signals=top_watch.signals,
        squeeze_events=squeeze_events,
        rockets=cycle_watch.rockets,
        liq_bursts=liq_bursts,
    )
    heat = _build_heat_rows(heat_syms, heat_rows, heat_start)

    extra_syms = (
        {item.symbol for item in feed}
        | {row.symbol for row in heat}
        | set(pump_squeeze_by_sym)
        | set(fall_squeeze_by_sym)
        | set(lit_by_sym)
    ) - set(stats)
    extra_coins = {sym: _build_coin(sym, **coin_kwargs) for sym in sorted(extra_syms)}

    avoid_coins = [coin for coin in stars if coin.hint_avoid]
    default_symbol = choose_default_symbol(
        lit=warnings.lit,
        pump_squeeze=pump_squeeze,
        avoid_coins=avoid_coins,
        fall_squeeze=fall_squeeze,
        ranks=ranks,
        stars=stars,
    )
    tw_tally = top_watch.tally
    rk_tally = cycle_watch.tally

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
            bot_enabled=bool(enabled) and not bot_paused,
            bot_paused=bot_paused,
            pipeline=pipeline.model_copy(update={"minutes": None, "hours": None}),
        ),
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
                blocked_n=cycle_watch.blocked_tally.n,
                mean_x1=rk_tally.mean_x1,
                mean_x2=rk_tally.mean_x2,
                mean_rand_x1=rk_tally.mean_rand_x1,
                mean_rand_x2=rk_tally.mean_rand_x2,
                win_share_x1=rk_tally.win_share_x1,
            ),
        ),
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
    key = "api:desk:v9"
    cached = await redis.get(key)
    if cached:
        return DeskResponse.model_validate_json(cached)
    settings = getattr(request.app.state, "settings", None)
    bot_paused = not bool(getattr(settings, "legacy_library_enabled", False))
    result = await read_desk(
        db, redis, datetime.now(timezone.utc), bot_paused=bot_paused
    )
    await redis.set(key, result.model_dump_json(), ex=30)
    return result


@router.get("/chart/{symbol}", response_model=ChartResponse)
async def chart(
    symbol: Symbol, bar: Bar = "1H", db=Depends(get_db), redis=Depends(get_redis)
):
    key = f"api:desk:chart:v4:{symbol}:{bar}"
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

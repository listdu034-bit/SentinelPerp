"""Read-only desk snapshots using local market and bot data."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from itertools import accumulate
from typing import Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.api.pipeline import pipeline_status
from backend.api.routes.exchange import BOT_SIGNAL_JOIN, read_bot_trades
from backend.api.schemas import PipelineStatusResponse
from backend.opportunities.phase_read import PhaseRow, latest_phases
from backend.opportunities.ranking import read_latest_up
from backend.opportunities.report import PrecisionSlice
from backend.opportunities.top_warning_read import Lit, read_top_warnings

router = APIRouter(prefix="/desk")
Bar = Literal["1H", "4H", "1D"]
STEPS = {"1H": timedelta(hours=1), "4H": timedelta(hours=4), "1D": timedelta(days=1)}
WATCH_BAND = Literal["lit", "watch"]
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
OPPORTUNITY_LOWS_SQL = """
SELECT symbol, min(low) AS low
FROM candles_1h
WHERE exchange = 'OKX' AND symbol = ANY($1::text[])
    AND time >= $2::timestamptz - interval '30 days' AND time < $2
GROUP BY symbol
HAVING min(low) > 0
"""
CHART_SQL = """
SELECT time_bucket($2::interval, time) AS time,
    first(price_open, time) FILTER (WHERE price_open IS NOT NULL) AS open,
    max(price_high) AS high, min(price_low) AS low,
    last(price_close, time) FILTER (WHERE price_close IS NOT NULL) AS close,
    last(account_ls_ratio, time) FILTER (
        WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
    ) AS ls,
    last(top_position_ls_ratio, time) FILTER (
        WHERE top_position_ls_status = 'VALID' AND top_position_ls_ratio IS NOT NULL
    ) AS tp,
    last(oi_usd, time) FILTER (
        WHERE oi_status = 'VALID' AND oi_usd IS NOT NULL
    ) AS oi
FROM market_features_1m
WHERE symbol = $1 AND time >= $3 AND time <= $4 AND is_final
GROUP BY 1 ORDER BY 1
"""
SETTLEMENT_SQL = f"""
SELECT t.symbol, t.status,
    CASE WHEN t.status IN ('skipped', 'failed') THEN s.trade_ret ELSE t.real_ret END
        AS coin_ret,
    CASE WHEN s.trade_kind IS NOT NULL THEN s.trade_ret END AS signal_ret
FROM trade_bot_trades t
{BOT_SIGNAL_JOIN}
WHERE t.exchange = 'okx' AND t.env = 'demo'
ORDER BY t.signal_hour, t.id
"""
MARKER_SQL = """
SELECT event.kind, event.time, event.price, event.real_kind, t.side
FROM trade_bot_trades t
CROSS JOIN LATERAL (VALUES
    ('entry', t.opened_at, t.entry_px, NULL),
    ('exit', t.real_at, t.real_px, t.real_kind)
) AS event(kind, time, price, real_kind)
WHERE t.exchange = 'okx' AND t.env = 'demo' AND t.symbol = $1
    AND t.status IN ('open', 'closed') AND t.entry_px IS NOT NULL
    AND event.time >= $2 AND event.time <= $3 AND event.price IS NOT NULL
ORDER BY event.time, t.id, event.kind
"""


class Stats(BaseModel):
    price: float | None = None
    ls: float | None = None
    tp: float | None = None
    funding: float | None = None
    oi: float | None = None


class WatchRow(BaseModel):
    symbol: str
    phase: PhaseRow | None = None
    band: WATCH_BAND
    multiple: float
    low30: float
    ls_min: float | None
    tp_max: float | None
    stats: Stats


class RadarPoint(BaseModel):
    symbol: str
    phase: PhaseRow | None = None
    band: Literal["lit", "watch", "up", "other"]
    score: float


class Opportunity(BaseModel):
    symbol: str
    phase: PhaseRow | None = None
    rank: int
    stats: Stats
    multiple: float | None = None


class Outcomes(BaseModel):
    n: int
    avg_ret: float | None
    tp: int
    sl: int
    time: int


class BotSummary(BaseModel):
    total_pnl: float
    signals: Outcomes
    real: Outcomes
    ordered: int
    skipped: int
    failed: int


class LogRow(BaseModel):
    id: int
    time: datetime
    symbol: str
    side: str
    status: str
    reason: str
    exit_reason: str | None
    exit_px: float | None
    entry_px: float | None
    trigger_kind: str | None
    tp_px: float | None
    sl_px: float | None
    pnl_usdt: float | None
    real_kind: str | None
    real_ret: float | None
    sig_trade_kind: str | None
    sig_trade_ret: float | None


class CoinResult(BaseModel):
    symbol: str
    real_ret: float


class Header(BaseModel):
    contracts: int
    latest_final_minute: datetime | None
    bot_enabled: bool
    pipeline: PipelineStatusResponse


class DeskResponse(BaseModel):
    header: Header
    watch: list[WatchRow]
    radar: list[RadarPoint]
    up: list[Opportunity]
    up_hour: datetime | None
    backtest: PrecisionSlice
    bot: BotSummary
    log: list[LogRow]
    coins: list[CoinResult]
    curve: list[float]


class Bucket(BaseModel):
    time: datetime
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    ls: float | None = None
    tp: float | None = None
    oi: float | None = None


class Marker(BaseModel):
    kind: Literal["entry", "exit"]
    time: datetime
    price: float
    side: str
    real_kind: Literal["tp", "sl", "time"] | None = None


class ChartResponse(BaseModel):
    symbol: str
    bar: Bar
    buckets: list[Bucket]
    watch_line: float | None
    markers: list[Marker]


async def latest_stats(db, latest):
    if latest is None:
        return {}
    return {
        row["symbol"]: Stats.model_validate(dict(row))
        for row in await db.fetch(MINUTE_STATS_SQL, latest, timeout=4)
    }


def warning_rows(warnings, stats):
    by_symbol = {}
    for row in [*warnings.lit, *warnings.watch]:
        if row.symbol in by_symbol:
            continue
        values = stats.get(row.symbol, Stats())
        low30 = row.close / (1 + row.rise)
        by_symbol[row.symbol] = WatchRow(
            symbol=row.symbol,
            band="lit" if isinstance(row, Lit) else "watch",
            multiple=(values.price if values.price is not None else row.close) / low30,
            low30=low30,
            ls_min=row.ls_min,
            tp_max=row.tp_max,
            stats=values,
        )
    return by_symbol


def radar_points(stats, watch, ranks):
    by_symbol = {row["symbol"]: row["rank"] for row in ranks}
    for symbol in stats:
        row, rank = watch.get(symbol), by_symbol.get(symbol)
        if row is not None:
            ls, tp = row.stats.ls, row.stats.tp
            retail = (
                min(1, ls, ls / row.ls_min / 2) if ls is not None and row.ls_min else 0
            )
            top = (
                min(1, max(0, 1 - tp / row.tp_max) / 0.3)
                if tp is not None and row.tp_max
                else 0
            )
            yield RadarPoint(symbol=symbol, band=row.band, score=(retail + top) / 2)
        elif rank is not None and rank <= 10:
            yield RadarPoint(symbol=symbol, band="up", score=1 - (rank - 1) / 10)
        else:
            percentile = 1 - (rank - 1) / len(ranks) if rank is not None else 0
            yield RadarPoint(symbol=symbol, band="other", score=percentile)


def log_rows(rows):
    for row in rows:
        yield LogRow.model_validate(
            {
                **row,
                "time": row["closed_at"] or row["opened_at"] or row["created_at"],
                "reason": row["skip_reason"] or row["error"] or "",
            }
        )


async def read_desk(db, redis, now):
    pipeline = await pipeline_status(db, redis, now)
    stats = await latest_stats(db, pipeline.latest_final_minute)
    warnings = await read_top_warnings(db, now, include_history=False)
    watch = warning_rows(warnings, stats)
    phases = {row.symbol: row for row in await latest_phases(db, now)}
    hour, ranks, backtest = await read_latest_up(db)
    top = ranks[:8]
    opportunity_prices = {
        row["symbol"]: stats[row["symbol"]].price
        for row in top
        if row["symbol"] not in watch
        and row["symbol"] in stats
        and stats[row["symbol"]].price is not None
    }
    multiples = {symbol: row.multiple for symbol, row in watch.items()}
    if opportunity_prices:
        # The warning job uses completed Beijing calendar days.
        boundary = now.replace(hour=16, minute=0, second=0, microsecond=0)
        if boundary > now:
            boundary -= timedelta(days=1)
        lows = await db.fetch(
            OPPORTUNITY_LOWS_SQL, list(opportunity_prices), boundary, timeout=4
        )
        multiples.update(
            (row["symbol"], opportunity_prices[row["symbol"]] / float(row["low"]))
            for row in lows
        )
    enabled = await db.fetchval(
        "SELECT enabled FROM trade_bot_settings WHERE exchange='okx' AND env='demo'"
    )
    async with db.transaction(isolation="repeatable_read", readonly=True):
        bot = await read_bot_trades(db, 20, newest=True)
        settlements = await db.fetch(SETTLEMENT_SQL, timeout=4)
    coins = defaultdict(float)
    counts = dict(ordered=0, skipped=0, failed=0)
    signal_returns = []
    for row in settlements:
        status = row["status"]
        counts[status if status in ("skipped", "failed") else "ordered"] += 1
        if row["coin_ret"] is not None:
            coins[row["symbol"]] += float(row["coin_ret"])
        if row["signal_ret"] is not None:
            signal_returns.append(float(row["signal_ret"]))
    return DeskResponse(
        header=Header(
            contracts=len(stats),
            latest_final_minute=pipeline.latest_final_minute,
            bot_enabled=bool(enabled),
            pipeline=pipeline.model_copy(update={"minutes": None, "hours": None}),
        ),
        watch=[
            row.model_copy(update={"phase": phases.get(row.symbol)})
            for row in watch.values()
        ],
        radar=[
            row.model_copy(update={"phase": phases.get(row.symbol)})
            for row in radar_points(stats, watch, ranks)
        ],
        up=[
            Opportunity(
                symbol=row["symbol"],
                rank=row["rank"],
                stats=stats.get(row["symbol"], Stats()),
                multiple=multiples.get(row["symbol"]),
                phase=phases.get(row["symbol"]),
            )
            for row in top
        ],
        up_hour=hour,
        backtest=backtest,
        bot=BotSummary(**bot["summary"], **counts),
        log=list(log_rows(bot["trades"])),
        coins=[
            CoinResult(symbol=symbol, real_ret=ret)
            for symbol, ret in sorted(
                coins.items(), key=lambda pair: (-abs(pair[1]), pair[0])
            )
        ],
        curve=list(accumulate(signal_returns, initial=0.0)) if signal_returns else [],
    )


async def read_chart(db, symbol, bar, now, watch_line):
    step = STEPS[bar]
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    last = epoch + ((now - epoch) // step) * step
    rows = await db.fetch(CHART_SQL, symbol, step, last - 55 * step, now, timeout=6)
    buckets = []
    if rows:
        by_time = {row["time"]: Bucket.model_validate(dict(row)) for row in rows}
        first = rows[0]["time"]
        for index in range((rows[-1]["time"] - first) // step + 1):
            time = first + index * step
            buckets.append(by_time.get(time) or Bucket(time=time))
    markers = (
        await db.fetch(MARKER_SQL, symbol, buckets[0].time, now, timeout=4)
        if buckets
        else []
    )
    return ChartResponse(
        symbol=symbol,
        bar=bar,
        buckets=buckets,
        watch_line=watch_line,
        markers=[Marker.model_validate(dict(row)) for row in markers],
    )


@router.get("", response_model=DeskResponse)
async def desk(db=Depends(get_db), redis=Depends(get_redis)):
    key = "api:desk:v4"
    cached = await redis.get(key)
    if cached:
        return DeskResponse.model_validate_json(cached)
    result = await read_desk(db, redis, datetime.now(timezone.utc))
    await redis.set(key, result.model_dump_json(), ex=30)
    return result


@router.get("/chart/{symbol}", response_model=ChartResponse)
async def chart(
    symbol: Symbol, bar: Bar = "1H", db=Depends(get_db), redis=Depends(get_redis)
):
    key = f"api:desk:chart:v2:{symbol}:{bar}"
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

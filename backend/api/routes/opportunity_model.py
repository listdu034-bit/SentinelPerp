"""Backtest cards, the live window, and the hourly opportunity ranking."""

import json
from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from redis.exceptions import RedisError

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.features.hourly import align_hour
from backend.library.consensus_signals import ConsensusSignalsResponse, read_signals
from backend.opportunities.cycle_watch_read import CycleWatch, read_cycle_watch
from backend.opportunities.phase_read import (
    Cycles,
    PhaseHistory,
    Phases,
    read_cycles,
    read_history,
    read_phases,
)
from backend.opportunities.ranking import (
    LookbackResponse,
    RankingResponse,
    SymbolResponse,
    cache_ttl,
    read_lookback,
    read_ranking,
    read_symbol,
)
from backend.opportunities.report import (
    ALLOWED_DAYS,
    LiveResponse,
    ModelView,
    read_live,
    read_models,
)
from backend.opportunities.top_warning_read import TopWarnings, read_top_warnings
from backend.opportunities.top_watch_read import TopWatch, read_top_watch

router = APIRouter(prefix="/opportunity-model")
DB = Annotated[object, Depends(get_db)]
CACHE_TTL = 60
CACHE_KEY = "api:opportunity-model:live:v1:"
RANKING_KEY = "api:opportunity-model:ranking:v1:"
DAY_MESSAGE = "天数只接受 7、14 或 30。"
KIND_MESSAGE = "kind 只接受 up 或 move。"
HOUR_MESSAGE = "hour 必须是对齐到整点的 UTC 时间。"
LIMIT_MESSAGE = "limit 只接受 30 或 all。"
MISSING_SYMBOL = "这个小时没有该合约的评分。"


def parse_days(value):
    """Query values arrive as strings. ``Literal`` ints do not coerce them."""
    if isinstance(value, bool):
        raise HTTPException(422, DAY_MESSAGE)
    if isinstance(value, int):
        days = value
    else:
        try:
            days = int(str(value).strip())
        except (TypeError, ValueError):
            raise HTTPException(422, DAY_MESSAGE) from None
    if days not in ALLOWED_DAYS:
        raise HTTPException(422, DAY_MESSAGE)
    return days


async def _cache_get(redis, days):
    try:
        value = await redis.get(CACHE_KEY + str(days))
    except (RedisError, TimeoutError, AttributeError):
        return None
    if not value:
        return None
    if isinstance(value, bytes):
        value = value.decode()
    try:
        return LiveResponse.model_validate_json(value)
    except ValueError:
        return None


async def _cache_put(redis, days, payload):
    try:
        await redis.set(
            CACHE_KEY + str(days),
            payload.model_dump_json(),
            ex=CACHE_TTL,
        )
    except (RedisError, TimeoutError, AttributeError):
        return None


def parse_kind(value):
    """``up`` or ``move``. Query values stay strings; anything else is 422."""
    if isinstance(value, str) and value.strip() in ("up", "move"):
        return value.strip()
    raise HTTPException(422, KIND_MESSAGE)


def parse_hour(value):
    """Omitted hour is None. A present value must be an aware UTC hour."""
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise HTTPException(422, HOUR_MESSAGE)
    text = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise HTTPException(422, HOUR_MESSAGE) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise HTTPException(422, HOUR_MESSAGE)
    try:
        return align_hour(parsed, "hour")
    except (TypeError, ValueError):
        raise HTTPException(422, HOUR_MESSAGE) from None


def parse_limit(value):
    """``30`` or ``all``. The string form is what the query string carries."""
    if isinstance(value, str):
        text = value.strip()
        if text == "30":
            return 30
        if text == "all":
            return None
    raise HTTPException(422, LIMIT_MESSAGE)


def _ranking_key(kind, hour, limit):
    cap = "all" if limit is None else str(limit)
    stamp = hour.astimezone(timezone.utc).isoformat()
    return f"{RANKING_KEY}{kind}:{stamp}:{cap}"


async def _ranking_get(redis, key, model=RankingResponse):
    try:
        value = await redis.get(key)
    except (RedisError, TimeoutError, AttributeError):
        return None
    if not value:
        return None
    if isinstance(value, bytes):
        value = value.decode()
    try:
        return model.model_validate_json(value)
    except ValueError:
        return None


async def _ranking_put(redis, key, payload, ttl):
    try:
        await redis.set(key, payload.model_dump_json(), ex=ttl)
    except (RedisError, TimeoutError, AttributeError):
        return None


@router.get("/models", response_model=list[ModelView])
async def list_models(db: DB):
    return await read_models(db)


@router.get("/live", response_model=LiveResponse)
async def live_report(db: DB, redis=Depends(get_redis), days: str = "7"):
    window = parse_days(days)
    cached = await _cache_get(redis, window)
    if cached is not None:
        return cached
    payload = await read_live(db, now=datetime.now(timezone.utc), days=window)
    await _cache_put(redis, window, payload)
    return payload


@router.get("/ranking", response_model=RankingResponse)
async def ranking(
    db: DB,
    redis=Depends(get_redis),
    kind: str = "up",
    hour: str | None = None,
    limit: str = "30",
):
    parsed_kind = parse_kind(kind)
    parsed_hour = parse_hour(hour)
    parsed_limit = parse_limit(limit)
    now = datetime.now(timezone.utc)
    key = None
    if parsed_hour is not None:
        key = _ranking_key(parsed_kind, parsed_hour, parsed_limit)
    if key is not None:
        cached = await _ranking_get(redis, key)
        if cached is not None:
            return cached
    payload, latest = await read_ranking(
        db,
        kind=parsed_kind,
        hour=parsed_hour,
        limit=parsed_limit,
        now=now,
    )
    if payload.hour is not None:
        await _ranking_put(
            redis,
            _ranking_key(parsed_kind, payload.hour, parsed_limit),
            payload,
            cache_ttl(payload.hour, latest),
        )
    return payload


@router.get("/symbols/{symbol}", response_model=SymbolResponse)
async def symbol_detail(
    symbol: Symbol,
    db: DB,
    kind: str = "up",
    hour: str | None = None,
    future_hours: int = 24,
):
    if future_hours not in (24, 48):
        raise HTTPException(422, "future_hours must be 24 or 48")
    payload = await read_symbol(
        db,
        kind=parse_kind(kind),
        symbol=symbol,
        hour=parse_hour(hour),
        future_hours=future_hours,
    )
    if payload is None:
        raise HTTPException(404, MISSING_SYMBOL)
    return payload


@router.get("/consensus-signals", response_model=ConsensusSignalsResponse)
async def consensus_signals(db: DB, hour: str | None = None):
    return await read_signals(db, parse_hour(hour))


@router.get("/lookback", response_model=LookbackResponse)
async def lookback(
    db: DB,
    kind: str = "up",
    hour: str | None = None,
):
    return await read_lookback(
        db,
        kind=parse_kind(kind),
        hour=parse_hour(hour),
        now=datetime.now(timezone.utc),
    )


@router.get("/top-warnings", response_model=TopWarnings)
async def top_warnings(db: DB, redis=Depends(get_redis)):
    key = "api:opportunity-model:top-warnings:v3"
    try:
        value = await redis.get(key)
        if value:
            return TopWarnings.model_validate_json(value)
    except (RedisError, TimeoutError, AttributeError, ValueError):
        pass
    payload = await read_top_warnings(db, datetime.now(timezone.utc))
    await _ranking_put(redis, key, payload, 30)
    return payload


@router.get("/top-watch", response_model=TopWatch)
async def top_watch(db: DB, redis=Depends(get_redis)):
    key = "api:opportunity-model:top-watch:v1"
    cached = await _ranking_get(redis, key, TopWatch)
    if cached is not None:
        return cached
    payload = await read_top_watch(db, datetime.now(timezone.utc))
    await _ranking_put(redis, key, payload, 60)
    return payload


@router.get("/cycle-watch", response_model=CycleWatch)
async def cycle_watch(db: DB, redis=Depends(get_redis)):
    key = "api:opportunity-model:cycle-watch:v1"
    cached = await _ranking_get(redis, key, CycleWatch)
    if cached is not None:
        return cached
    payload = await read_cycle_watch(db, datetime.now(timezone.utc))
    await _ranking_put(redis, key, payload, 60)
    return payload


@router.get("/phases", response_model=Phases)
async def phases(db: DB, redis=Depends(get_redis)):
    key = "api:opportunity-model:phases:v5"
    cached = await _ranking_get(redis, key, Phases)
    if cached is not None:
        return cached
    payload = await read_phases(db)
    await _ranking_put(redis, key, payload, 60)
    return payload


async def _known_phase_symbol(request, db, redis, symbol):
    runtime = getattr(request.app.state, "m2", None)
    if runtime is not None and symbol in runtime.catalog:
        return True
    try:
        cached = await redis.get("api:instruments")
        if cached and any(row["symbol"] == symbol for row in json.loads(cached)):
            return True
    except (RedisError, TimeoutError, AttributeError, ValueError, KeyError, TypeError):
        pass
    return await db.fetchval(
        "SELECT EXISTS (SELECT 1 FROM candles WHERE symbol=$1 AND exchange='OKX')",
        symbol,
        timeout=4,
    )


@router.get("/phases/{symbol}", response_model=PhaseHistory)
async def phase_history(
    symbol: Symbol,
    request: Request,
    db: DB,
    days: Annotated[int, Query(ge=30, le=60)] = 60,
    redis=Depends(get_redis),
):
    key = f"api:opportunity-model:phases:v5:{symbol}:{days}"
    cached = await _ranking_get(redis, key, PhaseHistory)
    if cached is not None:
        return cached
    payload = await read_history(db, symbol, days)
    if not payload.rows and not await _known_phase_symbol(request, db, redis, symbol):
        raise HTTPException(404, "未知合约。")
    await _ranking_put(redis, key, payload, 60)
    return payload


@router.get("/cycles", response_model=Cycles)
async def cycles(
    db: DB,
    status: Literal["open", "closed"] | None = None,
    doubled: bool | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 1000,
    redis=Depends(get_redis),
):
    key = f"api:opportunity-model:cycles:v4:{status}:{doubled}:{limit}"
    cached = await _ranking_get(redis, key, Cycles)
    if cached is not None:
        return cached
    payload = await read_cycles(db, status, doubled, limit)
    await _ranking_put(redis, key, payload, 60)
    return payload

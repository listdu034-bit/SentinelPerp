"""Per-symbol phase history endpoint."""

import json
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from redis.exceptions import RedisError

from backend.api.dependencies import Symbol, get_db, get_redis
from backend.config.settings import venue_cache_key, venue_exchange
from backend.opportunities.phase_read import PhaseHistory, read_history

router = APIRouter(prefix="/opportunity-model")
DB = Annotated[object, Depends(get_db)]


def _request_venue(request: Request) -> str:
    settings = getattr(request.app.state, "settings", None)
    return getattr(settings, "venue", "okx")


async def _cache_get(redis, key, model):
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


async def _cache_put(redis, key, payload, ttl):
    try:
        await redis.set(key, payload.model_dump_json(), ex=ttl)
    except (RedisError, TimeoutError, AttributeError):
        return None


async def _known_phase_symbol(request, db, redis, symbol):
    venue = _request_venue(request)
    runtime = getattr(request.app.state, "m2", None)
    if runtime is not None and symbol in runtime.catalog:
        return True
    try:
        cached = await redis.get(venue_cache_key("api:instruments", venue))
        if cached and any(row["symbol"] == symbol for row in json.loads(cached)):
            return True
    except (RedisError, TimeoutError, AttributeError, ValueError, KeyError, TypeError):
        pass
    return await db.fetchval(
        "SELECT EXISTS (SELECT 1 FROM candles WHERE symbol=$1 AND exchange=$2)",
        symbol,
        venue_exchange(venue),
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
    venue = _request_venue(request)
    key = venue_cache_key(f"api:opportunity-model:phases:v5:{symbol}:{days}", venue)
    cached = await _cache_get(redis, key, PhaseHistory)
    if cached is not None:
        return cached
    payload = await read_history(db, symbol, days)
    if not payload.rows and not await _known_phase_symbol(request, db, redis, symbol):
        raise HTTPException(404, "未知合约。")
    await _cache_put(redis, key, payload, 60)
    return payload

"""Backtest cards and the live score window for the active opportunity models."""

from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from redis.exceptions import RedisError

from backend.api.dependencies import get_db, get_redis
from backend.opportunities.report import (
    ALLOWED_DAYS,
    LiveResponse,
    ModelView,
    read_live,
    read_models,
)

router = APIRouter(prefix="/opportunity-model")
DB = Annotated[object, Depends(get_db)]
CACHE_TTL = 60
CACHE_KEY = "api:opportunity-model:live:v1:"
DAY_MESSAGE = "天数只接受 7、14 或 30。"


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

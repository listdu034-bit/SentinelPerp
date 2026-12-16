"""Read-only HTTP routes for the coin pick agent journal."""

from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends

from backend.api.dependencies import get_db, get_redis
from backend.opportunities.picks import (
    CurrentPicksResponse,
    HistoryPicksResponse,
    read_current_picks,
    read_history_picks,
)

router = APIRouter(prefix="/picks")
CURRENT_CACHE_KEY = "api:picks:current:v1"
CURRENT_CACHE_TTL = 30


@router.get("/current", response_model=CurrentPicksResponse)
async def current_picks(db=Depends(get_db), redis=Depends(get_redis)):
    cached = await redis.get(CURRENT_CACHE_KEY)
    if cached:
        return CurrentPicksResponse.model_validate_json(cached)
    result = await read_current_picks(db, datetime.now(timezone.utc))
    await redis.set(CURRENT_CACHE_KEY, result.model_dump_json(), ex=CURRENT_CACHE_TTL)
    return result


@router.get("/history", response_model=HistoryPicksResponse)
async def history_picks(days: Literal[7, 14, 30] = 7, db=Depends(get_db)):
    return await read_history_picks(db, datetime.now(timezone.utc), days)

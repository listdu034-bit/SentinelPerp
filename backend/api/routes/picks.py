"""Read-only HTTP routes for the coin pick agent journal."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from backend.api.dependencies import get_db, get_redis
from backend.api.routes.opportunity_model import parse_days
from backend.opportunities.picks import (
    CurrentPicksResponse,
    HistoryPicksResponse,
    Track,
    read_current_picks,
    read_history_picks,
)

router = APIRouter(prefix="/picks")
CURRENT_CACHE_PREFIX = "api:picks:current:v4"
CURRENT_CACHE_TTL = 30


@router.get("/current", response_model=CurrentPicksResponse)
async def current_picks(
    track: Track = "r1", db=Depends(get_db), redis=Depends(get_redis)
):
    cache_key = f"{CURRENT_CACHE_PREFIX}:{track}"
    cached = await redis.get(cache_key)
    if cached:
        return CurrentPicksResponse.model_validate_json(cached)
    result = await read_current_picks(db, datetime.now(timezone.utc), track)
    await redis.set(cache_key, result.model_dump_json(), ex=CURRENT_CACHE_TTL)
    return result


@router.get("/history", response_model=HistoryPicksResponse)
async def history_picks(days: str = "7", track: Track = "r1", db=Depends(get_db)):
    window = parse_days(days)
    return await read_history_picks(db, datetime.now(timezone.utc), window, track)

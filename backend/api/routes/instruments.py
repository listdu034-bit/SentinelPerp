"""Cached active perpetual catalog (OKX via CCXT, Binance via public.bn_symbols)."""

import asyncio
import json
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from fastapi_pagination import paginate

from backend.api.dependencies import get_db, get_redis
from backend.api.pagination import Page, Params
from backend.api.schemas import InstrumentResponse
from backend.config.settings import venue_cache_key, venue_exchange

router = APIRouter()


@router.get("/instruments", response_model=Page[InstrumentResponse])
async def instruments(
    request: Request,
    symbol: str | None = None,
    params: Params = Depends(),
    db=Depends(get_db),
    redis=Depends(get_redis),
):
    """Search active symbols by case-insensitive substring; catalog TTL is 300s."""
    settings = getattr(request.app.state, "settings", None)
    venue = getattr(settings, "venue", "okx")
    is_binance = bool(getattr(settings, "is_binance_venue", False))
    cache_key = venue_cache_key("api:instruments", venue)
    exchange = venue_exchange(venue)

    async with request.app.state.catalog_lock:
        cached = await redis.get(cache_key)
        if cached:
            rows = json.loads(cached)
        else:
            if is_binance:
                records = await db.fetch(
                    "SELECT symbol FROM public.bn_symbols "
                    "WHERE status = 'active' ORDER BY symbol"
                )
                symbols = [row["symbol"] for row in records]
            else:
                symbols = sorted(
                    await asyncio.wait_for(
                        request.app.state.discovery.discover_instruments(), timeout=15
                    )
                )
            now = datetime.now(timezone.utc).isoformat()
            rows = [{"time": now, "symbol": s, "exchange": exchange} for s in symbols]
            await redis.set(cache_key, json.dumps(rows), ex=300)
    if symbol:
        rows = [row for row in rows if symbol.upper() in row["symbol"]]
    return paginate(rows, params)

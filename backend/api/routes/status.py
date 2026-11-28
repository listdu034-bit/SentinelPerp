"""Short-lived cached operational statistics."""

import asyncio
import json
from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import (
    book_status_source,
    pipeline_status,
    read_book_status,
    read_trade_status,
)
from backend.api.schemas import PipelineStatusResponse, SystemStatusResponse

router = APIRouter()
STATUS_CACHE_KEY = "api:status:v3"
TABLES = (
    "trades",
    "candles",
    "funding_rates",
    "mark_index_prices",
    "open_interest",
    "liquidations",
    "orderbook_snapshots",
    "quality_logs",
    "market_features_1m",
)


async def system_status(db, redis):
    """Use catalog estimates, never scan retained event tables."""
    result = SystemStatusResponse(
        time=datetime.now(timezone.utc),
        collection={},
        redis={},
        database={"table_bytes": {}, "counts_estimated": True},
        quality_score=None,
        quality_window="unavailable",
    )
    try:
        async with asyncio.timeout(1.5):
            cached = await redis.get(STATUS_CACHE_KEY)
            if cached:
                return SystemStatusResponse.model_validate_json(cached)
            collector = await redis.get("collector:status")
            state = json.loads(collector) if collector else {}
            books, books_ttl = await read_book_status(redis, state)
            if collector or books is not None:
                source, process = book_status_source(state, books, books_ttl)
                result.collector = {
                    "source": "rest-separate"
                    if process.mode == "separate"
                    else state.get("orderbook_source"),
                    "last_message": (source.get("last_message") or {}).get("orderbook"),
                    **(source.get("book_rest") or {}),
                }
                if books is not None or "book_sampler_process" in state:
                    result.collector["book_process"] = process.model_dump()
                if "event_loop" in state:
                    result.collector["event_loop"] = state["event_loop"]
                if "trade_process" in state:
                    result.collector["trade_process"] = state["trade_process"]
                trades = await read_trade_status(redis, state)
                if trades is not None:
                    result.collector["trade_shards"] = [s.model_dump() for s in trades]
            rows = await db.fetch(
                "WITH relations AS ("
                "SELECT hypertable_name AS name, "
                "chunk_schema AS schema, chunk_name AS rel "
                "FROM timescaledb_information.chunks UNION ALL "
                "SELECT name, 'public', name FROM unnest($1::text[]) AS name) "
                "SELECT r.name, sum(greatest(c.reltuples, 0))::bigint AS count, "
                "sum(c.relpages::bigint * "
                "current_setting('block_size')::bigint) AS bytes "
                "FROM relations r JOIN pg_namespace n ON n.nspname=r.schema "
                "JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=r.rel "
                "WHERE r.name=ANY($1::text[]) GROUP BY r.name",
                list(TABLES),
                timeout=0.6,
            )
            for row in rows:
                result.collection[row["name"]] = {
                    "count": row["count"],
                    "latest_time": None,
                    "estimated": True,
                }
                result.database["table_bytes"][row["name"]] = int(row["bytes"])
            result.database["connections"] = await db.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname=current_database()",
                timeout=0.3,
            )
            memory = await redis.info("memory")
            result.redis = {
                "keys": await redis.dbsize(),
                "used_memory": memory["used_memory"],
            }
            await redis.set(STATUS_CACHE_KEY, result.model_dump_json(), ex=30)
    except TimeoutError:
        result.database["degraded"] = True
    return result


@router.get("/status", response_model=SystemStatusResponse)
async def status(db=Depends(get_db), redis=Depends(get_redis)):
    """Catalog estimates with a 1.5 second statistics budget."""
    return await system_status(db, redis)


@router.get("/status/pipeline", response_model=PipelineStatusResponse)
async def pipeline(db=Depends(get_db), redis=Depends(get_redis)):
    """Cached final-minute health, four-second build and bounded hourly reads."""
    return await pipeline_status(db, redis)


@router.get("/market/snapshot")
@router.get("/market")
async def market(db=Depends(get_db), redis=Depends(get_redis)):
    """Observed 24h candle changes, top 20 in each direction."""
    return await market_snapshot(db, redis)


async def market_snapshot(db, redis):
    """Rank 24h changes with latest close and volume in contracts (not USD)."""
    cached = await redis.get("api:market:v4")
    if cached:
        snapshot = json.loads(cached)
        snapshot["status"] = (await system_status(db, redis)).model_dump(mode="json")
        return snapshot
    async with db.transaction():
        await db.execute("SET LOCAL jit = off", timeout=0.3)
        await db.execute("SET LOCAL max_parallel_workers_per_gather = 0", timeout=0.3)
        rows = await db.fetch(
            "WITH changes AS (SELECT symbol, "
            "100 * (last(close,time) / NULLIF(first(open,time),0) - 1) "
            "AS change_percent, last(close,time) AS last_price, "
            "sum(volume) AS volume_24h "
            "FROM candles WHERE interval='1m' AND time >= now() - interval '24 hours' "
            "GROUP BY symbol HAVING first(open,time) > 0) "
            "(SELECT *, 'gainer' AS ranking FROM changes "
            "ORDER BY change_percent DESC NULLS LAST, symbol LIMIT 20) "
            "UNION ALL "
            "(SELECT *, 'loser' AS ranking FROM changes "
            "ORDER BY change_percent NULLS LAST, symbol LIMIT 20)",
            timeout=5,
        )
    snapshot = {
        "type": "market",
        "time": datetime.now(timezone.utc).isoformat(),
        "gainers": [
            {
                **dict(r),
                **{
                    key: float(r[key]) if r[key] is not None else None
                    for key in ("change_percent", "last_price", "volume_24h")
                },
            }
            for r in rows
            if r["ranking"] == "gainer"
        ],
        "losers": [
            {
                **dict(r),
                **{
                    key: float(r[key]) if r[key] is not None else None
                    for key in ("change_percent", "last_price", "volume_24h")
                },
            }
            for r in rows
            if r["ranking"] == "loser"
        ],
        "status": (await system_status(db, redis)).model_dump(mode="json"),
    }

    await redis.set("api:market:v4", json.dumps(snapshot, default=str), ex=30)
    return snapshot

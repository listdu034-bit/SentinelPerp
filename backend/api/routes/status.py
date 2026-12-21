"""Short-lived cached operational statistics."""

import asyncio
import json
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Request

from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import (
    BINANCE_FEATURES_STATUS_KEY,
    BINANCE_STATUS_KEY,
    book_status_source,
    pipeline_status,
    read_book_status,
    read_trade_status,
    request_venue,
)
from backend.api.schemas import PipelineStatusResponse, SystemStatusResponse
from backend.config.settings import venue_cache_key

router = APIRouter()
STATUS_CACHE_KEY = "api:status:v3"
MARKET_CACHE_KEY = "api:market:v4"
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
BINANCE_TABLE_MAP: dict[str, str] = {
    "trades": "bn.trades",
    "candles": "public.bn_kline_1m",
    "funding_rates": "public.bn_funding",
    "mark_index_prices": "public.bn_mark_1m",
    "open_interest": "public.bn_open_interest",
    "liquidations": "public.bn_liquidations",
    "orderbook_snapshots": "public.bn_book_1m",
    "long_short_ratios": "public.bn_ratios_5m",
    "quality_logs": "bn.quality_logs",
    "market_features_1m": "bn.market_features_1m",
    "feature_hourly": "bn.feature_hourly",
}
CATALOG_STATS_SQL = (
    "WITH targets AS ("
    "SELECT t.display_name AS name, n.nspname AS schema, c.relname AS rel "
    "FROM unnest($1::text[], $2::text[]) AS t(display_name, target_rel) "
    "JOIN pg_class c ON c.oid = to_regclass(t.target_rel) "
    "JOIN pg_namespace n ON n.oid = c.relnamespace), "
    "relations AS ("
    "SELECT t.name, ch.chunk_schema AS schema, ch.chunk_name AS rel "
    "FROM targets t "
    "JOIN timescaledb_information.chunks ch "
    "ON ch.hypertable_schema = t.schema AND ch.hypertable_name = t.rel "
    "UNION ALL "
    "SELECT t.name, t.schema, t.rel FROM targets t) "
    "SELECT r.name, sum(greatest(c.reltuples, 0))::bigint AS count, "
    "sum(c.relpages::bigint * "
    "current_setting('block_size')::bigint) AS bytes "
    "FROM relations r JOIN pg_namespace n ON n.nspname=r.schema "
    "JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=r.rel "
    "GROUP BY r.name"
)


def _catalog_targets(venue: Literal["okx", "binance"]) -> tuple[list[str], list[str]]:
    if venue == "binance":
        return list(BINANCE_TABLE_MAP.keys()), list(BINANCE_TABLE_MAP.values())
    return list(TABLES), [f"public.{name}" for name in TABLES]


async def system_status(db, redis, *, venue: Literal["okx", "binance"] = "okx"):
    """Use catalog estimates, never scan retained event tables."""
    cache_key = venue_cache_key(STATUS_CACHE_KEY, venue)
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
            cached = await redis.get(cache_key)
            if cached:
                return SystemStatusResponse.model_validate_json(cached)
            if venue == "binance":
                raw_bn = await redis.get(BINANCE_STATUS_KEY)
                raw_feat = await redis.get(BINANCE_FEATURES_STATUS_KEY)
                bn_state = json.loads(raw_bn) if raw_bn else None
                feat_state = json.loads(raw_feat) if raw_feat else None
                if bn_state is not None or feat_state is not None:
                    collector_info: dict = {"venue": "binance", "source": "binance"}
                    if isinstance(bn_state, dict):
                        for field in (
                            "owner",
                            "active_symbols",
                            "observation_symbols",
                            "used_weight_1m",
                            "liquidation_silence_warning",
                            "datasets",
                            "last_error",
                            "last_error_at",
                        ):
                            if field in bn_state:
                                collector_info[field] = bn_state[field]
                    if isinstance(feat_state, dict):
                        collector_info["features"] = {
                            field: feat_state.get(field)
                            for field in (
                                "last_minute",
                                "final_minute",
                                "coins",
                                "seconds_per_tick",
                                "backlog_minutes",
                                "oi_stale_event_coins",
                                "last_error",
                                "last_error_at",
                            )
                        }
                    result.collector = collector_info
            else:
                collector = await redis.get("collector:status")
                state = json.loads(collector) if collector else {}
                books, books_ttl = await read_book_status(redis, state)
                if collector or books is not None:
                    source, process = book_status_source(state, books, books_ttl)
                    result.collector = {
                        "source": "rest-separate"
                        if process.mode == "separate"
                        else state.get("orderbook_source"),
                        "last_message": (source.get("last_message") or {}).get(
                            "orderbook"
                        ),
                        **(source.get("book_rest") or {}),
                    }
                    if books is not None or "book_sampler_process" in state:
                        result.collector["book_process"] = process.model_dump()
                    for field in ("event_loop", "trade_ingest_mode", "trade_process"):
                        if field in state:
                            result.collector[field] = state[field]
                    trades = await read_trade_status(redis, state)
                    if trades is not None:
                        result.collector["trade_shards"] = [
                            s.model_dump() for s in trades
                        ]
            names, target_rels = _catalog_targets(venue)
            rows = await db.fetch(
                CATALOG_STATS_SQL,
                names,
                target_rels,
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
            await redis.set(cache_key, result.model_dump_json(), ex=30)
    except TimeoutError:
        result.database["degraded"] = True
    return result


@router.get("/status", response_model=SystemStatusResponse)
async def status(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    """Catalog estimates with a 1.5 second statistics budget."""
    venue = request_venue(request)
    if venue == "binance":
        return await system_status(db, redis, venue="binance")
    return await system_status(db, redis)


@router.get("/status/pipeline", response_model=PipelineStatusResponse)
async def pipeline(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    """Cached final-minute health, four-second build and bounded hourly reads."""
    venue = request_venue(request)
    if venue == "binance":
        return await pipeline_status(db, redis, venue="binance")
    return await pipeline_status(db, redis)


@router.get("/market/snapshot")
@router.get("/market")
async def market(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    """Observed 24h candle changes, top 20 in each direction."""
    venue = request_venue(request)
    if venue == "binance":
        return await market_snapshot(db, redis, venue="binance")
    return await market_snapshot(db, redis)


async def market_snapshot(db, redis, *, venue: Literal["okx", "binance"] = "okx"):
    """Rank 24h changes with latest close and volume in contracts (not USD)."""
    cache_key = venue_cache_key(MARKET_CACHE_KEY, venue)
    cached = await redis.get(cache_key)
    if cached:
        snapshot = json.loads(cached)
        sys_status = (
            await system_status(db, redis, venue="binance")
            if venue == "binance"
            else await system_status(db, redis)
        )
        snapshot["status"] = sys_status.model_dump(mode="json")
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
    sys_status = (
        await system_status(db, redis, venue="binance")
        if venue == "binance"
        else await system_status(db, redis)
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
        "status": sys_status.model_dump(mode="json"),
    }

    await redis.set(cache_key, json.dumps(snapshot, default=str), ex=30)
    return snapshot

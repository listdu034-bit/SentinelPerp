"""Budgeted quality event aggregation and Redis integrity run history."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Literal

from redis.exceptions import RedisError

from backend.api.schemas import (
    IntegrityRun,
    QualityEvents,
    QualityOverview,
    RecomputeQueue,
)
from backend.config.settings import venue_cache_key
from backend.features.quality_state import queue_snapshot

CACHE_KEY = "api:quality:overview:v2"
BUILD_SECONDS = 4
GROUP_FIELDS = ("data_type", "issue_type", "kind", "severity")
HOUR = timedelta(hours=1)
EVENT_SQL = """
SELECT data_type,issue_type,
CASE WHEN data_type='trade' AND issue_type='staleness'
     THEN CASE WHEN details ? 'silence_seconds' THEN 'silence' ELSE 'late' END
END AS kind,severity,count(*) AS count,
coalesce(sum((details->>'suppressed')::bigint),0)::bigint AS suppressed,
array_agg(DISTINCT symbol) AS symbols,max(time) AS last_time
FROM quality_logs WHERE time >= $1 AND time < $2 AND data_type <> 'integrity'
GROUP BY data_type,issue_type,kind,severity
"""


def iso(value):
    return value.isoformat()


async def cache_read(redis, key, result):
    try:
        return await redis.get(key)
    except (RedisError, TimeoutError):
        result.degraded = True
        return None


async def cache_write(redis, key, value, ttl, result):
    try:
        await redis.set(key, value, ex=ttl)
    except (RedisError, TimeoutError):
        result.degraded = True


async def collect_events(db, redis, result, now, *, venue: str = "okx"):
    current = now.replace(minute=0, second=0, microsecond=0)
    start = current - 23 * HOUR
    groups = {}
    for i in range(24):
        hour = start + i * HOUR
        end = min(hour + HOUR, now)
        cacheable = hour + HOUR <= now
        key = venue_cache_key("api:quality:hour:" + hour.isoformat(), venue)
        cached = await cache_read(redis, key, result) if cacheable else None
        rows = json.loads(cached) if cached else None
        if rows is None:
            values = await db.fetch(EVENT_SQL, hour, end, timeout=1)
            rows = [dict(row) for row in values]
            if cacheable:
                await cache_write(
                    redis, key, json.dumps(rows, default=iso), 90000, result
                )
        for row in rows:
            identity = tuple(row[k] for k in GROUP_FIELDS)
            if identity not in groups:
                groups[identity] = {
                    **dict(zip(GROUP_FIELDS, identity)),
                    "count": 0,
                    "suppressed": 0,
                    "symbols": set(),
                    "last_time": None,
                    "hours": [0] * 24,
                }
            group = groups[identity]
            group["count"] += row["count"]
            group["suppressed"] += row["suppressed"]
            group["symbols"].update(row["symbols"])
            stamp = row["last_time"]
            if isinstance(stamp, str):
                stamp = datetime.fromisoformat(stamp)
            group["last_time"] = (
                max(group["last_time"], stamp) if group["last_time"] else stamp
            )
            group["hours"][i] = row["count"]
    result.events = QualityEvents(
        start=start,
        end=now,
        groups=[
            {**group, "symbols": len(group["symbols"])} for group in groups.values()
        ],
    )


async def quality_overview(
    db, redis, now=None, *, venue: Literal["okx", "binance"] = "okx"
):
    now = now or datetime.now(timezone.utc)
    result = QualityOverview(time=now)
    cache_key = venue_cache_key(CACHE_KEY, venue)
    try:
        async with asyncio.timeout(BUILD_SECONDS):
            cached = await cache_read(redis, cache_key, result)
            if cached:
                return QualityOverview.model_validate_json(cached)
            if venue == "binance":
                result.integrity.runs = []
                result.integrity.latest = None
            else:
                try:
                    records = await redis.lrange("integrity:runs", 0, 95)
                    result.integrity.runs = [
                        IntegrityRun.model_validate_json(record) for record in records
                    ]
                    result.integrity.latest = next(iter(result.integrity.runs), None)
                except (RedisError, TimeoutError, ValueError):
                    result.degraded = True
            try:
                result.queue = RecomputeQueue.model_validate(await queue_snapshot(db))
            except TimeoutError:
                result.degraded = True
            try:
                result.trade_not_collected = await db.fetchval(
                    "SELECT count(*) FROM market_features_1m WHERE time >= $1 "
                    "AND time < $2 AND trade_status='NOT_COLLECTED'",
                    now - timedelta(hours=1),
                    now,
                    timeout=1,
                )
                await collect_events(db, redis, result, now, venue=venue)
            except TimeoutError:
                result.degraded = True
            if not result.degraded:
                await cache_write(
                    redis, cache_key, result.model_dump_json(), 30, result
                )
    except TimeoutError:
        result.degraded = True
    return result

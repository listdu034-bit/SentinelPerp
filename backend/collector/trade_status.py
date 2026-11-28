"""Shared shard heartbeat keys and bounded pressure reads."""

import asyncio
import json
from math import isfinite
from time import time

import structlog

TRADE_STATUS_TTL = 120
TRADE_HEARTBEAT_STALE_SECONDS = 120
TRADE_PRESSURE_STALE_SECONDS = 15
log = structlog.get_logger(__name__)


def trade_status_key(index):
    return f"collector:trades:{index}:status"


def trade_heartbeat_age(status):
    stamp = status.get("heartbeat_at")
    if type(stamp) not in (int, float) or not isfinite(stamp):
        return None
    return max(0, time() - stamp)


async def read_trade_shards(redis, count):
    if type(count) is not int or not 1 <= count <= 8:
        return []
    values = await redis.mget([trade_status_key(index) for index in range(count)])
    shards = []
    for index, raw in enumerate(values):
        try:
            status = json.loads(raw) if raw else {}
        except (ValueError, TypeError):
            status = {}
        if (
            not isinstance(status, dict)
            or status.get("shard_index") != index
            or status.get("shard_count") != count
        ):
            status = {}
        shards.append(status)
    return shards


class TradeShardPressure:
    def __init__(self, redis, count):
        self.redis = redis
        self.count = count
        self.statuses = [{} for _ in range(count)]

    def summary(self):
        result = []
        for index, status in enumerate(self.statuses):
            age = trade_heartbeat_age(status)
            result.append(
                {
                    "shard_index": index,
                    "heartbeat_age_seconds": age,
                    "stale": age is None or age > TRADE_HEARTBEAT_STALE_SECONDS,
                    "write_backpressure": status.get("write_backpressure"),
                }
            )
        return result

    def pressures(self):
        for status in self.statuses:
            age = trade_heartbeat_age(status)
            write = status.get("write_backpressure")
            if age is None or age > TRADE_PRESSURE_STALE_SECONDS:
                continue
            if not isinstance(write, dict):
                continue
            pressure, capacity = write.get("pressure"), write.get("queue_capacity")
            if type(pressure) is int and type(capacity) is int and capacity > 0:
                yield pressure, capacity

    async def refresh(self):
        try:
            async with asyncio.timeout(0.8):
                self.statuses = await read_trade_shards(
                    self.redis.connection(), self.count
                )
        except Exception:
            log.warning("trade_shard_pressure_read_failed", exc_info=True)

    async def run(self):
        while True:
            await asyncio.sleep(1)
            await self.refresh()

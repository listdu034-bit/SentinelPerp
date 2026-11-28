"""Redis connection pool, latest market state, and dedup primitives."""

import asyncio
import json
from collections import deque
from collections.abc import Iterable
from datetime import timezone
from typing import Any

from redis.asyncio import BlockingConnectionPool, Redis

from backend.config.settings import Settings
from backend.storage.models import MarketEvent
from backend.utils.retry import io_retry

# Prevent delayed/replayed events from moving the latest state backwards.
LATEST_SCRIPT = """
local old = redis.call('GET', KEYS[1])
if old then
    local previous = cjson.decode(old)
    if previous.time > ARGV[1] then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
if ARGV[5] == '1' then redis.call('PUBLISH', ARGV[4], ARGV[2]) end
return 1
"""


class RedisClient:
    """Async Redis operations, with TTLs on every cache key."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.client: Redis | None = None
        self.latest = {}
        self.latest_worker = None
        self.latest_lock = asyncio.Lock()
        self.batches = {"exists": [], "set": []}
        self.batch_tasks = set()
        self.trade_publications = deque()
        self.trade_worker = None
        self.trade_lock = asyncio.Lock()
        self.trade_publish_dropped = 0
        self.trade_publish_failures = 0

    async def connect(self) -> None:
        """Verify connectivity; queue up to 10s when the connection pool is full."""
        pool = BlockingConnectionPool.from_url(
            self.settings.redis_url.get_secret_value(),
            max_connections=self.settings.redis_max_connections,
            timeout=10,
            decode_responses=True,
            socket_timeout=10,
            socket_connect_timeout=3,
        )
        self.client = Redis.from_pool(pool)
        async for attempt in io_retry(self.settings):
            with attempt:
                await self.client.ping()

    def connection(self) -> Redis:
        """Return the initialized client."""
        if self.client is None:
            raise RuntimeError("Redis is not connected")
        return self.client

    async def close(self) -> None:
        """Close the client and its owned connection pool."""
        if self.latest_worker is not None:
            self.latest_worker.cancel()
            await asyncio.gather(self.latest_worker, return_exceptions=True)
        if self.trade_worker is not None:
            self.trade_worker.cancel()
            await asyncio.gather(self.trade_worker, return_exceptions=True)
        try:
            await self.flush_trades()
            await self.flush_latest()
            await asyncio.gather(*self.batch_tasks)
        finally:
            if self.client is not None:
                await self.client.aclose()
                self.client = None

    async def set_latest(self, kind: str, event: MarketEvent) -> None:
        """Coalesce cache updates by stream; durable events live in PostgreSQL."""
        if kind == "trade":
            if len(self.trade_publications) >= self.settings.buffer_max_size:
                self.trade_publish_dropped += 1
            else:
                self.trade_publications.append((event.symbol, event.model_dump_json()))
            if self.trade_worker is None:
                self.trade_worker = asyncio.create_task(self._trade_loop())
        key = kind, event.symbol
        if key not in self.latest and len(self.latest) >= self.settings.buffer_max_size:
            await self.flush_latest()
        previous = self.latest.get(key)
        if previous is None or event.time >= previous.time:
            self.latest[key] = event
        if self.latest_worker is None:
            self.latest_worker = asyncio.create_task(self._latest_loop())

    async def _trade_loop(self):
        while True:
            await asyncio.sleep(0.1)
            await self.flush_trades()

    async def flush_trades(self):
        """Ordered live stream with a bounded background command budget.

        Pub/sub has no acknowledgement. A failed/ambiguous batch is counted as
        dropped and is not retried, so it cannot reorder or duplicate later trades.
        PostgreSQL durability is independent of this best-effort live stream.
        """
        async with self.trade_lock:
            batch = list(self.trade_publications)
            self.trade_publications.clear()
            if not batch:
                return
            try:
                async with asyncio.timeout(self.settings.redis_publish_timeout_seconds):
                    async with self.connection().pipeline(transaction=False) as pipe:
                        for symbol, payload in batch:
                            pipe.publish(f"events:trade:{symbol}", payload)
                        await pipe.execute()
            except BaseException as error:
                self.trade_publish_dropped += len(batch)
                self.trade_publish_failures += 1
                if not isinstance(error, Exception):
                    raise

    async def _latest_loop(self):
        while True:
            await asyncio.sleep(1)
            try:
                await self.flush_latest()
            except Exception:
                # Retain the coalesced values and retry next tick.
                continue

    async def flush_latest(self):
        """Flush one pipeline; remove only values that were actually sent."""
        async with self.latest_lock:
            snapshot = dict(self.latest)
            if not snapshot:
                return
            async for attempt in io_retry(self.settings):
                with attempt:
                    async with self.connection().pipeline(transaction=False) as pipe:
                        for (kind, symbol), event in snapshot.items():
                            payload = event.model_dump(mode="json")
                            payload["time"] = event.time.astimezone(
                                timezone.utc
                            ).isoformat(timespec="microseconds")
                            pipe.eval(
                                LATEST_SCRIPT,
                                1,
                                f"latest:{kind}:{symbol}",
                                payload["time"],
                                json.dumps(payload),
                                self.settings.redis_latest_ttl,
                                f"events:{kind}:{symbol}",
                                "0" if kind == "trade" else "1",
                            )
                        await pipe.execute()
            for key, event in snapshot.items():
                if self.latest.get(key) is event:
                    del self.latest[key]

    async def _batched(self, operation, key, ttl=None):
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(
            lambda done: done.exception() if not done.cancelled() else None
        )
        batch = self.batches[operation]
        batch.append((key, ttl, future))
        if len(batch) == 1:
            task = asyncio.create_task(self._flush_batch(operation))
            self.batch_tasks.add(task)
            task.add_done_callback(self.batch_tasks.discard)
        return await asyncio.shield(future)

    async def _flush_batch(self, operation):
        await asyncio.sleep(0.005)
        batch, self.batches[operation] = self.batches[operation], []
        try:
            async with asyncio.timeout(self.settings.redis_dedup_timeout_seconds):
                async for attempt in io_retry(self.settings):
                    with attempt:
                        async with self.connection().pipeline(
                            transaction=False
                        ) as pipe:
                            for key, ttl, _ in batch:
                                if operation == "exists":
                                    pipe.exists(key)
                                else:
                                    pipe.set(key, "1", ex=ttl)
                            results = await pipe.execute()
            for (_, _, future), result in zip(batch, results, strict=True):
                future.set_result(result)
        except Exception as error:
            for _, _, future in batch:
                future.set_exception(error)

    async def get_latest(self, kind: str, symbol: str) -> dict | None:
        """Read the latest normalized market event."""
        value = await self.connection().get(f"latest:{kind}:{symbol}")
        return json.loads(value) if value else None

    async def seen(self, key: str) -> bool:
        """Check a dedup marker without refreshing its TTL."""
        return bool(await self._batched("exists", key))

    async def mark_seen(self, key: str, ttl: int) -> None:
        """Pipeline durable markers with other completed database writes."""
        await self._batched("set", key, ttl)

    async def set_quality(
        self, symbol: str, metrics: dict[str, Any], *, key_prefix: str = "quality:"
    ) -> None:
        """Cache current quality counters with a bounded lifetime."""
        async for attempt in io_retry(self.settings):
            with attempt:
                await self.connection().set(
                    f"{key_prefix}{symbol}",
                    json.dumps(metrics),
                    ex=self.settings.redis_quality_ttl,
                )

    async def set_quality_many(
        self, items: Iterable[tuple[str, dict[str, Any]]], key_prefix: str = "quality:"
    ) -> None:
        """Cache one snapshot with a single bounded, non-transactional pipeline."""
        async with asyncio.timeout(self.settings.redis_publish_timeout_seconds):
            async with self.connection().pipeline(transaction=False) as pipe:
                for symbol, metrics in items:
                    pipe.set(
                        f"{key_prefix}{symbol}",
                        json.dumps(metrics),
                        ex=self.settings.redis_quality_ttl,
                    )
                await pipe.execute()

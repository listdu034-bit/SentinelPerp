"""Shared REST book construction, lease, and durable publication."""

import asyncio
import json
import os
import socket
from time import time

import structlog

from backend.collector.book_rest import BookPacer, BookRestSampler
from backend.collector.diagnostics import BOOK_WRITE, WriteTiming
from backend.collector.rest import RestClient
from backend.storage.timescale_client import BOOK_WRITE_CAPACITY

log = structlog.get_logger(__name__)

OWNER_KEY = "collector:books:owner"
STATUS_KEY = "collector:books:status"
SYMBOLS_KEY = "collector:symbols"
OWNER_TTL = 30
SYMBOLS_TTL = 300
STATUS_TTL = 120


async def publish_symbols(redis, symbols, timeout):
    try:
        async with asyncio.timeout(timeout):
            await redis.connection().set(
                SYMBOLS_KEY,
                json.dumps({"symbols": sorted(symbols), "updated_at": time()}),
                ex=SYMBOLS_TTL,
            )
    except Exception as error:
        log.warning("collector_symbols_cache_failed", error_type=type(error).__name__)


class CollectorLease:
    """Renew and release a Redis lease only while its value matches."""

    def __init__(self, redis, process, key=OWNER_KEY):
        self.redis = redis
        self.key = key
        self.holder = None
        self.owner = False
        self.ready = asyncio.Event()
        self.identity = {
            "process": process,
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "started_at": time(),
        }
        self.value = json.dumps(self.identity)

    async def refresh(self, *, reacquire=True):
        redis = self.redis.connection()
        async with asyncio.timeout(2):
            owned = self.owner
            owner = False
            if owned or await redis.get(self.key) == self.value:
                owner = bool(
                    await redis.eval(
                        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                        "return redis.call('EXPIRE', KEYS[1], ARGV[2]) end return 0",
                        1,
                        self.key,
                        self.value,
                        OWNER_TTL,
                    )
                )
            if not owner and (reacquire or not owned):
                owner = bool(
                    await redis.set(self.key, self.value, nx=True, ex=OWNER_TTL)
                )
            if owner:
                holder = self.identity
            elif owned and not reacquire:
                # A rejected renewal is definitive even if Redis fails again.
                holder = None
            else:
                value = await redis.get(self.key)
                holder = json.loads(value) if value else None
            self.owner, self.holder = owner, holder
        self.ready.set()

    async def close(self):
        try:
            async with asyncio.timeout(2):
                await self.redis.connection().eval(
                    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    "return redis.call('DEL', KEYS[1]) end return 0",
                    1,
                    self.key,
                    self.value,
                )
        except Exception:
            log.warning("collector_lease_release_failed", key=self.key, exc_info=True)


class BookOwner(CollectorLease):
    """Own a renewable lease and claim each close at most once across handoffs."""

    async def run(self):
        while True:
            try:
                await self.refresh()
            except Exception:
                self.owner = False
                self.holder = None
                log.warning("books_owner_refresh_failed", exc_info=True)
            self.ready.set()
            await asyncio.sleep(10 if self.owner else 5)

    async def claim_sweep(self, close):
        await self.ready.wait()
        if not self.owner:
            return False
        try:
            async with asyncio.timeout(2):
                result = await self.redis.connection().eval(
                    "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end "
                    "if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'EX', ARGV[2]) "
                    "then return 1 end return 0",
                    2,
                    self.key,
                    f"collector:books:close:{int(close)}",
                    self.value,
                    STATUS_TTL,
                )
        except Exception:
            self.owner = False
            self.holder = None
            log.warning("books_sweep_claim_failed", exc_info=True)
            return False
        if result == -1:
            self.owner = False
            self.holder = None
        return result == 1

    async def close_after_writes(self, sampler, publisher):
        try:
            await sampler.close()
            await publisher.close()
        finally:
            await self.close()


class BookPublisher:
    def __init__(self, database, redis, quality, last_message, failure, writes=None):
        self.database, self.redis, self.quality = database, redis, quality
        self.last_message, self.failure = last_message, failure
        self.writes = set() if writes is None else writes
        self.book_slots = asyncio.Semaphore(BOOK_WRITE_CAPACITY)

    async def close(self):
        await asyncio.gather(*self.writes)

    async def publish_rest_book(self, event) -> None:
        """REST-only reserved lane; latest is still gated on the commit."""
        observation = BOOK_WRITE.get()
        write = WriteTiming(observation) if observation is not None else None
        queue = getattr(self.database, "book_queue", None)
        waited = self.book_slots.locked() or (queue is not None and queue.full())
        if write is not None and waited:
            write.sweep.write_waiting[write.endpoint] += 1
        try:
            await self.book_slots.acquire()
        except BaseException as error:
            if write is not None:
                write.finish()
            if not self.failure.done():
                self.failure.set_result(error)
            raise
        try:
            if write is not None and not waited and queue is not None and queue.full():
                write.sweep.write_waiting[write.endpoint] += 1
            durability = await self.database.submit_book(event)
            if write is not None:
                write.admitted()
        except BaseException as error:
            if write is not None:
                write.finish()
            self.book_slots.release()
            if not self.failure.done():
                self.failure.set_result(error)
            raise

        async def finish():
            try:
                try:
                    await asyncio.shield(durability)
                    if write is not None:
                        write.committed()
                finally:
                    if write is not None:
                        write.finish()
                self.last_message["orderbook"] = event.receipt_timestamp.timestamp()
                await self.redis.set_latest("orderbook", event)
            except BaseException as error:
                if not self.failure.done():
                    self.failure.set_result(error)
            finally:
                self.book_slots.release()
            # Quality alerts can use the shared queue. They must not hold a
            # book admission slot or delay book durability/latest publication.
            try:
                await self.quality.check("orderbook", event)
            except BaseException as error:
                if not self.failure.done():
                    self.failure.set_result(error)

        # The sweep deadline cancels HTTP work, never an admitted writer future.
        task = asyncio.create_task(finish())
        self.writes.add(task)
        task.add_done_callback(self.writes.discard)


def start_book_runtime(
    stack, settings, database, symbols, publish, diagnostics, before_sweep
):
    book_pacer = BookPacer()
    book_rest = RestClient(settings.okx_rest_url, book_pacer, observe_http=True)
    stack.push_async_callback(book_pacer.close)
    stack.push_async_callback(book_rest.close)

    full_book_rest = None
    if settings.book_full_enabled:
        full_book_pacer = BookPacer(interval=1.1)
        full_book_rest = RestClient(
            settings.okx_rest_url, full_book_pacer, observe_http=True
        )
        stack.push_async_callback(full_book_pacer.close)
        stack.push_async_callback(full_book_rest.close)

    hedge_rest = full_hedge_rest = None
    if settings.book_hedge_enabled:
        hedge_rest = RestClient(
            settings.okx_rest_url,
            book_pacer,
            observe_http=True,
            keepalive_seconds=180,
        )
        stack.push_async_callback(hedge_rest.close)
        if full_book_rest is not None:
            full_hedge_rest = RestClient(
                settings.okx_rest_url,
                full_book_pacer,
                observe_http=True,
                keepalive_seconds=180,
            )
            stack.push_async_callback(full_hedge_rest.close)

    async def rank_books():
        # Existing minute features contain traded USD notional.
        async with database.transaction() as db:
            rows = await db.fetch(
                "SELECT symbol,sum(volume_usd) AS notional "
                "FROM market_features_1m "
                "WHERE time >= now()-interval '1 hour' "
                "GROUP BY symbol",
                timeout=3,
            )
        return {r["symbol"]: float(r["notional"] or 0) for r in rows}

    sampler = BookRestSampler(
        book_rest,
        symbols,
        publish,
        rank_books,
        full_rest=full_book_rest,
        depth_sz=settings.book_depth_sz,
        full_enabled=settings.book_full_enabled,
        loop_health=diagnostics,
        hedge_rest=hedge_rest,
        full_hedge_rest=full_hedge_rest,
        hedge_enabled=settings.book_hedge_enabled,
        hedge_after=settings.book_hedge_after_seconds,
        hedge_max=settings.book_hedge_max_per_sweep,
        full_hedge_after=settings.book_full_hedge_after_seconds,
    )
    tasks = [
        asyncio.create_task(sampler.run(before_sweep=before_sweep), name="book-rest"),
        asyncio.create_task(sampler.refresh_priority(), name="book-rank"),
    ]
    return sampler, tasks

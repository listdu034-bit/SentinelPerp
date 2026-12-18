"""Run only the REST orderbook collector in an independent process."""

import asyncio
import json
import signal
from contextlib import AsyncExitStack
from datetime import datetime, timezone
from time import time

import structlog

from backend.collector.book_runtime import (
    STATUS_KEY,
    STATUS_TTL,
    SYMBOLS_KEY,
    SYMBOLS_TTL,
    BookOwner,
    BookPublisher,
    start_book_runtime,
)
from backend.collector.diagnostics import LoopHealth
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import get_settings
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import active_symbols
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient
from backend.utils.logger import StatusLogThrottle, configure_logging

log = structlog.get_logger(__name__)
POLL_SECONDS = 5


class BookModes:
    """Candles-only symbols for this process. Fail closed until the first read."""

    def __init__(self, database):
        self.database = database
        self.candles_only = set()
        self.ready = False

    async def refresh(self):
        try:
            async with asyncio.timeout(2):
                async with self.database.transaction() as db:
                    rows = await db.fetch(MODES_QUERY)
        except Exception:
            log.warning("books_modes_read_failed", exc_info=True)
            return
        now = datetime.now(timezone.utc)
        self.candles_only = {
            row["symbol"] for row in active_symbols(rows, now, mode="candles_only")
        }
        self.ready = True

    def sampled(self, symbols):
        if not self.ready:
            return set()
        return set(symbols) - self.candles_only


def books_can_sweep(modes, symbols):
    return modes.ready and bool(symbols.sampled_symbols())


class PublishedSymbols:
    def __init__(self, redis, quality=None, process="books", modes=None):
        self.redis, self.quality = redis, quality
        self.process = process
        self.modes = modes
        self.symbols = set()
        self._watched = None
        self.updated_at = None
        self.state = "waiting_symbols"

    def sampled_symbols(self):
        if self.modes is None:
            return set(self.symbols)
        return self.modes.sampled(self.symbols)

    def _sync_watches(self):
        sampled = self.sampled_symbols()
        if sampled == self._watched:
            return
        if self.quality is not None:
            self.quality.retain_symbols(sampled)
            for symbol in sampled:
                self.quality.watch("orderbook", symbol)
        self._watched = set(sampled)

    async def refresh(self):
        if self.modes is not None:
            await self.modes.refresh()
        stale = True
        try:
            async with asyncio.timeout(2):
                raw = await self.redis.connection().get(SYMBOLS_KEY)
            if raw:
                payload = json.loads(raw)
                symbols = set(payload["symbols"])
                updated_at = float(payload["updated_at"])
                stale = time() - updated_at > SYMBOLS_TTL
                if not stale or self.updated_at is None:
                    self.symbols = symbols
                    self.updated_at = updated_at
                    self._sync_watches()
        except Exception:
            log.warning(f"{self.process}_symbols_read_failed", exc_info=True)
            stale = True
        if self.updated_at is None:
            return
        if self.modes is not None:
            self._sync_watches()
        state = "symbols_stale" if stale else "ok"
        if state == "symbols_stale" and self.state != state:
            log.warning(
                f"{self.process}_symbols_stale", symbols_updated_at=self.updated_at
            )
        self.state = state

    async def run(self):
        while True:
            await self.refresh()
            await asyncio.sleep(POLL_SECONDS)


BookSymbols = PublishedSymbols


async def heartbeat(redis, sampler, publisher, diagnostics, owner, symbols):
    status_log = StatusLogThrottle()
    while True:
        diagnostics.snapshot_interval()
        status = {
            "book_rest": sampler.status(),
            "last_message": {"orderbook": publisher.last_message.get("orderbook")},
            "loop_health": diagnostics.status(),
            "owner": owner.owner,
            "owner_holder": owner.holder,
            "symbols_state": symbols.state,
            "symbols_count": len(symbols.symbols),
            "symbols_updated_at": symbols.updated_at,
            "started_at": owner.identity["started_at"],
        }
        try:
            async with asyncio.timeout(2):
                await redis.connection().set(
                    STATUS_KEY, json.dumps(status), ex=STATUS_TTL
                )
        except Exception:
            log.warning("books_status_cache_failed", exc_info=True)
        if status_log.should_log(status):
            log.info("books_status", **status)
        await asyncio.sleep(POLL_SECONDS)


async def run():
    settings = get_settings()
    configure_logging(settings.log_level)
    if settings.book_sampler_process != "separate":
        log.error(
            "books_start_refused",
            required_mode="BOOK_SAMPLER_PROCESS=separate",
        )
        raise SystemExit(1)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    for sig in signals:
        loop.add_signal_handler(sig, stop.set)
    try:
        async with AsyncExitStack() as stack:
            redis, database = RedisClient(settings), TimescaleClient(settings)
            stack.push_async_callback(redis.close)
            stack.push_async_callback(database.close)
            async with asyncio.TaskGroup() as startup:
                startup.create_task(redis.connect())
                startup.create_task(database.connect())
            quality = QualityMonitor(
                settings,
                database,
                redis,
                key_prefix="quality:orderbook:",
                process="books",
            )
            owner = BookOwner(redis, "separate")
            modes = BookModes(database)
            symbols = BookSymbols(redis, quality, modes=modes)
            await symbols.refresh()
            diagnostics = LoopHealth()
            failure = loop.create_future()
            publisher = BookPublisher(database, redis, quality, {}, failure)

            async def before_sweep(close):
                return books_can_sweep(modes, symbols) and await owner.claim_sweep(
                    close
                )

            async def quality_loop():
                while True:
                    await quality.check_silence()
                    await asyncio.sleep(settings.quality_check_seconds)

            sampler, tasks = start_book_runtime(
                stack,
                settings,
                database,
                lambda: symbols.sampled_symbols(),
                publisher.publish_rest_book,
                diagnostics,
                before_sweep,
            )
            stack.push_async_callback(owner.close_after_writes, sampler, publisher)
            tasks += [
                asyncio.create_task(owner.run(), name="book-owner"),
                asyncio.create_task(symbols.run(), name="book-symbols"),
                asyncio.create_task(diagnostics.run(), name="loop-health"),
                asyncio.create_task(quality_loop(), name="quality"),
                asyncio.create_task(stop.wait(), name="shutdown-signal"),
                asyncio.create_task(
                    heartbeat(redis, sampler, publisher, diagnostics, owner, symbols),
                    name="books-heartbeat",
                ),
            ]
            try:
                done, _ = await asyncio.wait(
                    [*tasks, database.worker, database.book_worker, failure],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if task is failure:
                        raise RuntimeError(
                            "book publisher failed"
                        ) from failure.result()
                    await task
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                log.info("books_stopping")
        if failure.done():
            raise RuntimeError("book publisher failed") from failure.result()
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


if __name__ == "__main__":
    asyncio.run(run())

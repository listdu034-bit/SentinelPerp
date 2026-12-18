"""Run one independent live trade shard."""

import asyncio
import json
import signal
from contextlib import AsyncExitStack
from time import monotonic, time
from zlib import crc32

import structlog

from backend.collector.book_runtime import OWNER_TTL, CollectorLease
from backend.collector.books import PublishedSymbols
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.main import run_in_event_loop
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.rest import RestClient, RestPacer
from backend.collector.trade_status import TRADE_STATUS_TTL, trade_status_key
from backend.config.settings import get_settings
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient
from backend.utils.logger import StatusLogThrottle, configure_logging

log = structlog.get_logger(__name__)
POLL_SECONDS = 5


def shard_symbols(symbols, index, count):
    return {symbol for symbol in symbols if crc32(symbol.encode()) % count == index}


class TradeOwner(CollectorLease):
    def __init__(self, redis, index):
        super().__init__(redis, f"trades-{index}", f"collector:trades:owner:{index}")
        self.valid_until = 0

    def holds_lease(self):
        return self.owner and monotonic() < self.valid_until

    async def run(self):
        while True:
            started = monotonic()
            if self.owner and not self.holds_lease():
                raise RuntimeError("Trade shard lease expired")
            owned = self.owner
            try:
                await self.refresh(reacquire=False)
            except Exception:
                log.warning("trade_shard_owner_refresh_failed", exc_info=True)
            else:
                if owned and not self.owner:
                    raise RuntimeError("Trade shard lease lost")
                if self.owner:
                    self.valid_until = started + OWNER_TTL
            delay = POLL_SECONDS
            if self.owner:
                remaining = self.valid_until - monotonic()
                if remaining <= 0:
                    raise RuntimeError("Trade shard lease expired")
                delay = min(delay, remaining)
            await asyncio.sleep(delay)


async def follow_symbols(wrapper, owner, symbols, index, count):
    while True:
        if owner.holds_lease():
            await symbols.refresh()
            assigned = shard_symbols(symbols.symbols, index, count)
            if assigned != wrapper.symbols:
                try:
                    await wrapper.setup_feeds(assigned)
                except Exception:
                    log.warning("trade_shard_switch_failed", exc_info=True)
            await wrapper.maintain_feed()
        await asyncio.sleep(POLL_SECONDS)


async def heartbeat(redis, wrapper, owner, symbols, index, count):
    key = trade_status_key(index)
    status_log = StatusLogThrottle()
    while True:
        wrapper.diagnostics.snapshot_interval()
        state = wrapper.connection_status()
        status = {
            field: state[field]
            for field in (
                "event_loop",
                "loop_health",
                "trade_ingest_mode",
                "pending_writes",
                "write_backpressure",
                "trade_dedup",
                "source_rows_inserted",
                "source_rows_duplicate",
                "feed_connections",
                "feed_episodes_written",
                "feed_episode_write_failures",
                "feed_episodes_dropped",
            )
        }
        status.update(
            heartbeat_at=time(),
            shard_index=index,
            shard_count=count,
            symbols_count=len(wrapper.symbols - wrapper.subscribed_reference_symbols),
            symbols_state=symbols.state,
            symbols_updated_at=symbols.updated_at,
            last_message={"trade": wrapper.last_message.get("trade")},
            owner=owner.holds_lease(),
            owner_holder=owner.holder,
            started_at=owner.identity["started_at"],
        )
        if status["owner"]:
            try:
                async with asyncio.timeout(2):
                    await redis.connection().eval(
                        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                        "return redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3]) end",
                        2,
                        owner.key,
                        key,
                        owner.value,
                        json.dumps(status),
                        TRADE_STATUS_TTL,
                    )
            except Exception:
                log.warning("trade_shard_status_cache_failed", exc_info=True)
        if status_log.should_log(status):
            log.info("trade_shard_status", **status)
        await asyncio.sleep(POLL_SECONDS)


async def run():
    settings = get_settings()
    configure_logging(settings.log_level)
    index, count = settings.trade_shard_index, settings.trade_shards
    if settings.trade_process != "separate" or index is None or not 0 <= index < count:
        log.error(
            "trade_shard_start_refused",
            required_mode="TRADE_PROCESS=separate",
            shard_index=index,
            shard_count=count,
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

            owner = TradeOwner(redis, index)
            stack.push_async_callback(owner.close)
            pacer = RestPacer()
            rest = RestClient(settings.okx_rest_url, pacer)
            stack.push_async_callback(pacer.close)
            stack.push_async_callback(rest.close)
            quality = QualityMonitor(
                settings,
                database,
                redis,
                key_prefix="quality:trade:",
                process=f"trades-{index}",
            )
            wrapper = CryptofeedWrapper(
                settings,
                database,
                redis,
                DeduplicationEngine(settings, redis),
                quality,
                trade_only=True,
                can_start_feed=owner.holds_lease,
            )
            wrapper.rest = rest
            stack.push_async_callback(wrapper.close)
            symbols = PublishedSymbols(redis, process="trade_shard")

            async def quality_loop():
                while True:
                    await quality.check_silence()
                    await asyncio.sleep(settings.quality_check_seconds)

            tasks = [
                asyncio.create_task(owner.run(), name="trade-shard-owner"),
                asyncio.create_task(
                    follow_symbols(wrapper, owner, symbols, index, count),
                    name="trade-shard-feed",
                ),
                asyncio.create_task(
                    heartbeat(redis, wrapper, owner, symbols, index, count),
                    name="trade-shard-heartbeat",
                ),
                asyncio.create_task(wrapper.diagnostics.run(), name="loop-health"),
                asyncio.create_task(quality_loop(), name="quality"),
                asyncio.create_task(stop.wait(), name="shutdown-signal"),
            ]
            try:
                done, _ = await asyncio.wait(
                    [*tasks, database.worker, database.book_worker, wrapper.failure],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if task is wrapper.failure:
                        raise task.result()
                    await task
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                log.info("trade_shard_stopping", shard_index=index)
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


def main() -> None:
    """Run the trade shard in the configured collector event loop."""
    run_in_event_loop(run, get_settings().collector_event_loop)


if __name__ == "__main__":
    main()

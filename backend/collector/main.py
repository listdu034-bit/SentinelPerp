"""Collector service lifecycle and signal handling."""

import asyncio
import signal
from contextlib import AsyncExitStack

import structlog

from backend.collector.book_runtime import BookOwner, start_book_runtime
from backend.collector.completeness import Completeness
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.collector.long_short import LongShortCollector, LongShortPacer
from backend.collector.mark_index_candles import (
    ENDPOINTS,
    HISTORY,
    MarkIndexCandleCollector,
    endpoint_pacer,
)
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.rest import RestClient, RestPacer
from backend.collector.trade_status import TradeShardPressure
from backend.config.settings import get_settings
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient
from backend.utils.logger import configure_logging


async def run() -> None:
    """Start dependencies and fail loudly on unrecoverable storage failure."""
    settings = get_settings()
    configure_logging(settings.log_level)
    log = structlog.get_logger(__name__)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        async with AsyncExitStack() as stack:
            redis = RedisClient(settings)
            database = TimescaleClient(settings)
            # Register cleanup before connect so partial startup is cleaned too.
            stack.push_async_callback(redis.close)
            stack.push_async_callback(database.close)
            async with asyncio.TaskGroup() as startup:
                startup.create_task(redis.connect())
                startup.create_task(database.connect())
            quality = QualityMonitor(settings, database, redis)
            dedup = DeduplicationEngine(settings, redis)
            wrapper = CryptofeedWrapper(settings, database, redis, dedup, quality)
            pressure = None
            if settings.trade_process == "separate":
                pressure = TradeShardPressure(redis, settings.trade_shards)
                await pressure.refresh()
                database.remote_write_pressures = pressure.pressures
                wrapper.trade_shard_pressure = pressure
            pacer = RestPacer()
            rest = RestClient(settings.okx_rest_url, pacer)
            stack.push_async_callback(pacer.close)
            stack.push_async_callback(rest.close)
            stack.push_async_callback(wrapper.close)
            wrapper.rest = rest
            completeness = Completeness(
                database,
                rest,
                quality,
                lambda: wrapper.symbols,
                listing_times=lambda: discovery.listing_times,
                redis=redis,
                live_trades_local=settings.trade_process == "inline",
            )
            wrapper.completeness = completeness
            discovery = InstrumentDiscovery(settings, wrapper.setup_feeds, pacer)
            wrapper.discovery = discovery
            stack.push_async_callback(discovery.close)
            await discovery.refresh_subscriptions()

            async def quality_loop() -> None:
                while True:
                    await quality.check_silence()
                    await asyncio.sleep(settings.quality_check_seconds)

            book_tasks = []
            if (
                settings.orderbook_rest_enabled
                and settings.book_sampler_process == "inline"
            ):
                owner = BookOwner(redis, "inline")
                wrapper.book_owner = owner
                wrapper.book_sampler, book_tasks = start_book_runtime(
                    stack,
                    settings,
                    database,
                    lambda: wrapper.symbols - wrapper.candles_only_symbols,
                    wrapper.publish_rest_book,
                    wrapper.diagnostics,
                    owner.claim_sweep,
                )
                book_tasks.append(asyncio.create_task(owner.run(), name="book-owner"))
                stack.push_async_callback(
                    owner.close_after_writes,
                    wrapper.book_sampler,
                    wrapper.book_publisher,
                )

            long_short_tasks = []
            if settings.long_short_enabled:
                ratio_pacer = LongShortPacer()
                ratio_rest = RestClient(settings.okx_rest_url, ratio_pacer)
                stack.push_async_callback(ratio_pacer.close)
                stack.push_async_callback(ratio_rest.close)
                wrapper.long_short = LongShortCollector(
                    database,
                    ratio_rest,
                    lambda: wrapper.symbols - wrapper.candles_only_symbols,
                    lambda: wrapper.collection_modes,
                )
                long_short_tasks = [
                    asyncio.create_task(wrapper.long_short.run(), name="long-short")
                ]

            candle_tasks = []
            if settings.mark_index_candles_enabled:
                candle_clients = {}
                for endpoint in [*ENDPOINTS.values(), *HISTORY.values()]:
                    pacer_for_endpoint = endpoint_pacer(endpoint)
                    endpoint_rest = RestClient(
                        settings.okx_rest_url, pacer_for_endpoint
                    )
                    stack.push_async_callback(pacer_for_endpoint.close)
                    stack.push_async_callback(endpoint_rest.close)
                    candle_clients[endpoint] = endpoint_rest
                wrapper.mark_index_candles = MarkIndexCandleCollector(
                    database,
                    candle_clients,
                    lambda: wrapper.symbols - wrapper.candles_only_symbols,
                    listing_times=lambda: discovery.listing_times,
                    modes=lambda: wrapper.collection_modes,
                )
                candle_tasks = [
                    asyncio.create_task(
                        wrapper.mark_index_candles.run(), name="mark-index-candles"
                    )
                ]

            tasks = [
                *candle_tasks,
                *long_short_tasks,
                *book_tasks,
                asyncio.create_task(discovery.run(), name="discovery"),
                *completeness.start_tasks(),
                asyncio.create_task(wrapper.monitor(), name="feed-monitor"),
                asyncio.create_task(wrapper.diagnostics.run(), name="loop-health"),
                asyncio.create_task(quality_loop(), name="quality"),
                asyncio.create_task(stop.wait(), name="shutdown-signal"),
            ]
            if pressure is not None:
                tasks.append(
                    asyncio.create_task(pressure.run(), name="trade-shard-pressure")
                )
            watched = [*tasks, database.worker, database.book_worker]
            failure = None
            if settings.trade_ingest_mode == "batch":
                failure = wrapper.failure
                watched.append(failure)
            try:
                done, _ = await asyncio.wait(
                    watched,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if task is failure:
                        raise task.result()
                    await task
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                log.info("collector_stopping")
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def run_in_event_loop(run, event_loop) -> None:
    """Run a collector coroutine in the selected event loop."""
    if event_loop == "uvloop":
        import uvloop

        asyncio.run(run(), loop_factory=uvloop.new_event_loop)
    else:
        asyncio.run(run())


def main() -> None:
    """Run the collector in its configured event loop."""
    run_in_event_loop(run, get_settings().collector_event_loop)


if __name__ == "__main__":
    main()

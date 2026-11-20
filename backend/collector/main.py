"""Collector service lifecycle and signal handling."""

import asyncio
import signal
from contextlib import AsyncExitStack

import structlog

from backend.collector.book_rest import BookPacer, BookRestSampler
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
            if settings.orderbook_rest_enabled:
                book_pacer = BookPacer()
                book_rest = RestClient(
                    settings.okx_rest_url, book_pacer, observe_http=True
                )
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

                wrapper.book_sampler = BookRestSampler(
                    book_rest,
                    lambda: wrapper.symbols,
                    wrapper.publish_rest_book,
                    rank_books,
                    full_rest=full_book_rest,
                    depth_sz=settings.book_depth_sz,
                    full_enabled=settings.book_full_enabled,
                    loop_health=wrapper.diagnostics,
                    hedge_rest=hedge_rest,
                    full_hedge_rest=full_hedge_rest,
                    hedge_enabled=settings.book_hedge_enabled,
                    hedge_after=settings.book_hedge_after_seconds,
                    hedge_max=settings.book_hedge_max_per_sweep,
                    full_hedge_after=settings.book_full_hedge_after_seconds,
                )
                book_tasks = [
                    asyncio.create_task(wrapper.book_sampler.run(), name="book-rest"),
                    asyncio.create_task(
                        wrapper.book_sampler.refresh_priority(), name="book-rank"
                    ),
                ]

            long_short_tasks = []
            if settings.long_short_enabled:
                ratio_pacer = LongShortPacer()
                ratio_rest = RestClient(settings.okx_rest_url, ratio_pacer)
                stack.push_async_callback(ratio_pacer.close)
                stack.push_async_callback(ratio_rest.close)
                wrapper.long_short = LongShortCollector(
                    database, ratio_rest, lambda: wrapper.symbols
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
                    lambda: wrapper.symbols,
                    listing_times=lambda: discovery.listing_times,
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
            try:
                done, _ = await asyncio.wait(
                    [*tasks, database.worker, database.book_worker],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    await task
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                log.info("collector_stopping")
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main() -> None:
    """Run the collector in an owned asyncio loop."""
    asyncio.run(run())


if __name__ == "__main__":
    main()

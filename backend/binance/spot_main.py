"""Standalone Binance SPOT collector entrypoint (`python -m backend.binance.spot_main`).

Runs completely independently from `backend.binance.main` (perp collector) in
its own container/process with:
- Own DB pool and Redis client.
- Own single-instance owner lease (`collector:binance:spot:owner`).
- Own status key (`binance:spot:status`, TTL 60s).
- Own spot REST clients (spot 6000/min RateLimitLatch) and a small-budget
  futures client (<= ~60 req/min, skips when futures used_weight_1m > 1200)
  for `/fapi/v1/constituents` and new-candidate overlap checks only.
"""

from __future__ import annotations

import asyncio
import json
import signal
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, suppress
from datetime import datetime, timezone
from time import monotonic
from typing import Any

import asyncpg
import structlog

from backend.binance.rest import BinanceRestClient, make_spot_rest_clients
from backend.binance.spot_service import SpotCollector
from backend.config.settings import Settings, get_settings
from backend.storage.lease import OWNER_TTL, CollectorLease
from backend.storage.redis_client import RedisClient
from backend.utils.logger import configure_logging
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

SPOT_OWNER_KEY = "collector:binance:spot:owner"
SPOT_STATUS_KEY = "binance:spot:status"
SPOT_STATUS_TTL = 60
SPOT_HEARTBEAT_SECONDS = 5.0
SPOT_STATUS_LOG_INTERVAL_SECONDS = 60.0
SPOT_FUTURES_RATE_LIMIT_MS = 1000


class BinanceSpotOwner(CollectorLease):
    """Single-instance lease for the standalone Binance spot collector."""

    def __init__(
        self,
        redis: Any,
        *,
        clock: Callable[[], float] = monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        super().__init__(redis, "binance-spot", SPOT_OWNER_KEY)
        self._clock = clock
        self._sleep = sleep
        self.valid_until = 0.0

    def holds_lease(self) -> bool:
        return self.owner and self._clock() < self.valid_until

    async def acquire_or_wait(
        self, stop_event: asyncio.Event | None = None, *, poll_seconds: float = 5.0
    ) -> bool:
        while not (stop_event and stop_event.is_set()):
            started = self._clock()
            try:
                await self.refresh(reacquire=True)
            except Exception as exc:
                log.warning(
                    "binance_spot_lease_acquire_failed", error_type=type(exc).__name__
                )
            else:
                if self.owner:
                    self.valid_until = started + OWNER_TTL
                    return True
                log.info("binance_spot_lease_waiting", key=self.key, holder=self.holder)
            if stop_event is not None and self._sleep is asyncio.sleep:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), poll_seconds)
            else:
                await self._sleep(poll_seconds)
        return False

    async def run(self, *, renew_seconds: float = 10.0) -> None:
        while True:
            if self.owner and not self.holds_lease():
                raise RuntimeError("Binance spot collector lease expired")
            await self._sleep(
                min(renew_seconds, max(0.1, self.valid_until - self._clock()))
            )
            started, owned = self._clock(), self.owner
            try:
                await self.refresh(reacquire=False)
            except Exception as exc:
                if owned and not self.holds_lease():
                    raise RuntimeError("Binance spot collector lease expired") from exc
                log.warning(
                    "binance_spot_lease_refresh_failed", error_type=type(exc).__name__
                )
                continue
            if owned and not self.owner:
                raise RuntimeError("Binance spot collector lease lost")
            if self.owner:
                self.valid_until = started + OWNER_TTL


class SpotServiceRunner:
    """Own-process lifecycle wrapper: lease + SpotCollector + Redis status."""

    def __init__(
        self,
        settings: Settings,
        redis: Any,
        spot_collector: SpotCollector,
        *,
        lease: BinanceSpotOwner | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.settings = settings
        self.redis = redis
        self.spot_collector = spot_collector
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.lease = lease or BinanceSpotOwner(redis, clock=clock, sleep=sleep)
        self._last_status_log: float | None = None

    def build_status(self) -> dict[str, Any]:
        spot = self.spot_collector.status()
        return {
            "owner": self.lease.owner,
            "owner_holder": self.lease.holder,
            "started_at": self.lease.identity["started_at"],
            **spot,
        }

    @staticmethod
    def build_status_summary(status: dict[str, Any]) -> dict[str, Any]:
        conns = status.get("connections") or {}
        open_conns = sum(1 for c in conns.values() if c.get("open"))
        return {
            "pairs": status.get("pairs"),
            "connections": f"{open_conns}/{len(conns)}",
            "last_minute": status.get("last_closed_minute"),
            "rows": status.get("rows", 0),
            "refill_backlog": status.get("refill_backlog", 0),
            "used_weight_1m": status.get("used_weight_1m"),
            "last_error": status.get("last_error"),
        }

    async def publish_status_once(self) -> dict[str, Any]:
        status = self.build_status()
        try:
            async with asyncio.timeout(2):
                await self.redis.connection().set(
                    SPOT_STATUS_KEY, json.dumps(status), ex=SPOT_STATUS_TTL
                )
        except Exception:
            log.warning("binance_spot_status_cache_failed", exc_info=True)
        now = self._clock()
        if (
            self._last_status_log is None
            or (now - self._last_status_log) >= SPOT_STATUS_LOG_INTERVAL_SECONDS
        ):
            self._last_status_log = now
            log.info("binance_spot_status", **self.build_status_summary(status))
        return status

    async def _heartbeat_loop(self) -> None:
        while True:
            await self.publish_status_once()
            await self._sleep(SPOT_HEARTBEAT_SECONDS)

    async def run(self, stop_event: asyncio.Event) -> None:
        if not await self.lease.acquire_or_wait(stop_event):
            log.info("binance_spot_stopped_before_lease")
            return
        spot_stop = asyncio.Event()
        lease_task = asyncio.create_task(self.lease.run(), name="binance-spot-lease")
        stop_task = asyncio.create_task(stop_event.wait(), name="binance-spot-shutdown")
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(), name="binance-spot-heartbeat"
        )
        spot_task = asyncio.create_task(
            self.spot_collector.run(spot_stop), name="binance-spot-collector"
        )
        try:
            done, _ = await asyncio.wait(
                [lease_task, stop_task, heartbeat_task, spot_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                if task is not stop_task:
                    await task
        finally:
            spot_stop.set()
            if not spot_task.done():
                _, pending = await asyncio.wait([spot_task], timeout=15.0)
                for pt in pending:
                    pt.cancel()
                await asyncio.gather(spot_task, return_exceptions=True)
            for task in (lease_task, stop_task, heartbeat_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                lease_task, stop_task, heartbeat_task, return_exceptions=True
            )
            log.info("binance_spot_collector_stopped")


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    stop, loop = asyncio.Event(), asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    for sig in signals:
        loop.add_signal_handler(sig, stop.set)
    try:
        async with AsyncExitStack() as stack:
            pool = None
            async for attempt in io_retry(settings):
                with attempt:
                    pool = await asyncpg.create_pool(
                        settings.database_url.get_secret_value(),
                        min_size=settings.db_pool_min_size,
                        max_size=settings.db_pool_size,
                        command_timeout=settings.db_command_timeout,
                    )
            assert pool is not None
            stack.push_async_callback(pool.close)
            redis = RedisClient(settings)
            stack.push_async_callback(redis.close)
            await redis.connect()

            # Small-budget futures client exclusively for constituents + overlap checks.
            futures_client = BinanceRestClient(
                settings.binance_rest_url,
                rate_limit_ms=SPOT_FUTURES_RATE_LIMIT_MS,
                max_retries_on_failure=0,
            )
            stack.push_async_callback(futures_client.close)

            spot_live_client, spot_backfill_client = make_spot_rest_clients(
                settings.binance_spot_rest_url,
                backfill_rate_limit_ms=settings.binance_spot_backfill_rate_limit_ms,
            )
            stack.push_async_callback(spot_live_client.close)
            stack.push_async_callback(spot_backfill_client.close)

            spot_collector = SpotCollector(
                pool,
                futures_client,
                spot_live_client,
                spot_backfill_client,
                per_connection_limit=settings.binance_spot_per_connection_limit,
                writer_queue_size=settings.binance_writer_queue_size,
                constituents_delay_seconds=(
                    settings.binance_spot_constituents_delay_seconds
                ),
                futures_weight_cap=settings.binance_spot_futures_weight_cap,
                recheck_days=settings.binance_spot_recheck_days,
            )
            runner = SpotServiceRunner(settings, redis, spot_collector)
            stack.push_async_callback(runner.lease.close)
            await runner.run(stop)
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


def main() -> None:
    try:
        import uvloop

        asyncio.run(run(), loop_factory=uvloop.new_event_loop)
    except ImportError:
        asyncio.run(run())


if __name__ == "__main__":
    main()

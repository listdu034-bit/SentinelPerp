"""Discover active linear USDT perpetual instruments using async CCXT."""

import asyncio
from datetime import datetime, timedelta, timezone
from fnmatch import fnmatchcase
from time import monotonic
from typing import Awaitable, Callable

import ccxt.async_support as ccxt
import structlog
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from backend.config.settings import Settings

OKX_CRYPTO_INST_CATEGORY = "1"

log = structlog.get_logger(__name__)


class InstrumentDiscovery:
    """Refresh markets every 300s and notify the subscription owner."""

    def __init__(
        self,
        settings: Settings,
        on_change: Callable[[set[str]], Awaitable[None]],
        pacer=None,
    ):
        self.settings, self.on_change = settings, on_change
        self.pacer = pacer
        self.exchange = self._create_exchange()
        self.symbols: set[str] = set()
        self.catalog: set[str] = set()
        self.initialized = False
        self.listing_times = {}
        self.last_attempt = None
        self.last_success = None
        self.last_error = None
        self.last_change = None
        self.failures = self.timeouts = 0

    def _create_exchange(self):
        exchange = ccxt.okx({"enableRateLimit": True})
        exchange.urls["api"]["rest"] = self.settings.okx_rest_url
        if self.pacer is not None:
            original_fetch = exchange.fetch

            async def paced_fetch(*args, **kwargs):
                await self.pacer.acquire(1)
                try:
                    return await original_fetch(*args, **kwargs)
                except Exception as error:
                    self.pacer.counts["failures"] += 1
                    if isinstance(error, ccxt.RateLimitExceeded):
                        self.pacer.backoff()
                    raise

            exchange.fetch = paced_fetch
        return exchange

    async def _reset_exchange(self):
        old = self.exchange
        self.exchange = self._create_exchange()
        try:
            async with asyncio.timeout(
                min(5, self.settings.instrument_refresh_timeout_seconds)
            ):
                await old.close()
        except Exception as error:
            log.warning("instrument_exchange_close_failed", type=type(error).__name__)

    @staticmethod
    def _delta(added, removed):
        return {
            "added": sorted(added)[:20],
            "added_count": len(added),
            "removed": sorted(removed)[:20],
            "removed_count": len(removed),
        }

    def status(self, subscribed=None):
        subscribed = self.symbols if subscribed is None else subscribed
        pending = self._delta(self.catalog - subscribed, subscribed - self.catalog)
        return {
            "last_attempt": self.last_attempt,
            "last_success": self.last_success,
            "catalog": len(self.catalog),
            "subscribed": len(subscribed),
            "pending_added": pending["added"],
            "pending_added_count": pending["added_count"],
            "pending_removed": pending["removed"],
            "pending_removed_count": pending["removed_count"],
            "failures": self.failures,
            "timeouts": self.timeouts,
            "last_error": self.last_error,
            "last_change": self.last_change,
        }

    async def discover_instruments(self) -> set[str]:
        """Fetch markets; filter on OKX native IDs, not CCXT symbols."""
        markets = await self.exchange.load_markets(reload=True)
        self.listing_times = {}
        for market in markets.values():
            stamp = (market.get("info") or {}).get("listTime")
            if stamp:
                value = datetime.fromtimestamp(int(stamp) / 1000, timezone.utc)
                self.listing_times[market["id"]] = (
                    value + timedelta(seconds=59, microseconds=999999)
                ).replace(second=0, microsecond=0)
        return {
            market["id"]
            for market in markets.values()
            if market.get("swap")
            and (market.get("info") or {}).get("instCategory")
            == OKX_CRYPTO_INST_CATEGORY
            and market.get("linear")
            and market.get("quote") == "USDT"
            and market.get("settle") == "USDT"
            and market.get("active") is not False
            and fnmatchcase(market["id"], self.settings.okx_market_filter)
            and market["id"].endswith("-USDT-SWAP")
        }

    async def refresh_subscriptions(self) -> None:
        """Bound discovery/retries; acknowledge only a completed feed switch."""
        began = monotonic()
        self.last_attempt = datetime.now(timezone.utc).isoformat()
        stage, outcome = "discover", "failed"
        added, removed = set(), set()
        try:
            async with asyncio.timeout(
                self.settings.instrument_refresh_timeout_seconds
            ):
                async for attempt in AsyncRetrying(
                    retry=retry_if_exception_type(ccxt.NetworkError),
                    stop=stop_after_attempt(self.settings.write_retry_attempts),
                    wait=wait_exponential(max=self.settings.retry_max_seconds),
                    reraise=True,
                ):
                    with attempt:
                        symbols = await self.discover_instruments()
                if not symbols:
                    raise RuntimeError("OKX returned no eligible active instruments")
            self.catalog = set(symbols)
            added, removed = symbols - self.symbols, self.symbols - symbols
            if not self.initialized or symbols != self.symbols:
                stage = "prepare"
                await self.on_change(symbols)
                stamp = datetime.now(timezone.utc).isoformat()
                self.last_change = {"time": stamp, **self._delta(added, removed)}
                log.info(
                    "instruments_changed", added=sorted(added), removed=sorted(removed)
                )
                self.symbols, self.initialized = set(symbols), True
                outcome = "applied"
            else:
                outcome = "unchanged"
            self.last_success = datetime.now(timezone.utc).isoformat()
            self.last_error = None
        except Exception as error:
            self.failures += 1
            self.timeouts += int(isinstance(error, TimeoutError))
            self.last_error = {
                "stage": stage,
                "type": type(error).__name__,
                "time": datetime.now(timezone.utc).isoformat(),
            }
            log.exception(
                "instrument_refresh_failed", stage=stage, type=type(error).__name__
            )
            if stage == "discover":
                await self._reset_exchange()
            raise
        finally:
            log.info(
                "instrument_refresh",
                catalog=len(self.catalog),
                subscribed=len(self.symbols),
                added=sorted(added),
                removed=sorted(removed),
                duration_seconds=monotonic() - began,
                outcome=outcome,
            )

    async def run(self) -> None:
        """Retry failed refreshes without discarding working subscriptions."""
        while True:
            try:
                await self.refresh_subscriptions()
            except Exception:
                # refresh_subscriptions records the failure and resets discovery.
                pass
            await asyncio.sleep(self.settings.instrument_refresh_seconds)

    async def close(self) -> None:
        """Close CCXT's HTTP session."""
        await self.exchange.close()

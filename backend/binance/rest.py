"""Thin ccxt.async_support.binanceusdm REST wrapper with shared 429/418/403 latch."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from math import isfinite
from time import monotonic
from typing import Any

import ccxt.async_support as ccxt
import structlog

log = structlog.get_logger(__name__)

DEFAULT_BASE_URL = "https://fapi.binance.com"
DEFAULT_SPOT_BASE_URL = "https://api.binance.com"
DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_LIVE_RATE_LIMIT_MS = 20
DEFAULT_LIVE_BURST_CAPACITY = 16.0
DEFAULT_BOOK_RATE_LIMIT_MS = 5
DEFAULT_BOOK_BURST_CAPACITY = 64.0
DEFAULT_429_RETRY_AFTER = 60.0
DEFAULT_403_RETRY_AFTER = 60.0
MIN_418_RETRY_AFTER = 120.0
RATE_LIMIT_STATUSES = frozenset({403, 418, 429})
WEIGHT_HEADER = "X-MBX-USED-WEIGHT-1M"


class RateLimited(RuntimeError):
    """Raised on 429/418/403 and while latched. Not a ccxt error so ccxt won't retry."""

    def __init__(
        self,
        status: int,
        endpoint: str,
        *,
        retry_after: float,
        until: float,
        latched: bool = False,
    ):
        self.status = status
        self.endpoint = endpoint
        self.retry_after = retry_after
        self.until = until
        self.latched = latched
        super().__init__(
            f"Binance HTTP {status} on {endpoint} (retry_after={retry_after:.1f}s)"
        )


def _header(headers: Mapping[str, str] | None, name: str) -> str | None:
    if not headers:
        return None
    if name in headers:
        return headers[name]
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return None


def parse_retry_after(
    value: str | None,
    *,
    default: float,
    wall_clock: Callable[[], datetime],
) -> float:
    """Parse Retry-After as finite seconds or HTTP-date; fall back to default."""
    if value is None:
        return default
    raw = str(value).strip()
    if not raw:
        return default
    try:
        seconds = float(raw)
        if isfinite(seconds) and seconds >= 0:
            return seconds
        return default
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(raw)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        delta = (parsed.astimezone(timezone.utc) - wall_clock()).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError, OverflowError):
        return default


class RateLimitLatch:
    """Shared used-weight tracker and 429/418/403 fail-fast latch across clients."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
    ):
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.used_weight_1m: int | None = None
        self.weight_minute: int | None = None
        self.latched_until: float = 0.0
        self.latched_status: int | None = None

    def _response_minute(self, headers: Mapping[str, str] | None) -> int:
        raw_date = _header(headers, "Date")
        if raw_date:
            try:
                parsed = parsedate_to_datetime(str(raw_date).strip())
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return int(parsed.astimezone(timezone.utc).timestamp()) // 60
            except (TypeError, ValueError, OverflowError):
                pass
        return int(self._wall_clock().timestamp()) // 60

    def record_weight(self, headers: Mapping[str, str] | None) -> None:
        raw = _header(headers, WEIGHT_HEADER)
        if raw is None:
            return
        try:
            weight = int(str(raw).strip())
        except ValueError:
            return
        resp_min = self._response_minute(headers)
        if self.weight_minute is not None and resp_min < self.weight_minute:
            return
        if self.weight_minute == resp_min and self.used_weight_1m is not None:
            self.used_weight_1m = max(self.used_weight_1m, weight)
        else:
            self.used_weight_1m = weight
            self.weight_minute = resp_min

    def current_minute_weight(self, now: datetime | None = None) -> int:
        """Return used_weight_1m for the current UTC minute, or 0 if stale."""
        cur_min = int((now or self._wall_clock()).timestamp()) // 60
        if self.used_weight_1m is None or self.weight_minute != cur_min:
            return 0
        return self.used_weight_1m

    def check(self, endpoint: str) -> None:
        now = self._clock()
        if now < self.latched_until:
            raise RateLimited(
                self.latched_status or 429,
                endpoint,
                retry_after=self.latched_until - now,
                until=self.latched_until,
                latched=True,
            )

    def trip(
        self,
        status: int,
        endpoint: str,
        headers: Mapping[str, str] | None,
    ) -> RateLimited:
        default_wait = (
            MIN_418_RETRY_AFTER
            if status == 418
            else DEFAULT_403_RETRY_AFTER
            if status == 403
            else DEFAULT_429_RETRY_AFTER
        )
        retry_after = parse_retry_after(
            _header(headers, "Retry-After"),
            default=default_wait,
            wall_clock=self._wall_clock,
        )
        until = self._clock() + retry_after
        if until > self.latched_until:
            self.latched_until = until
            self.latched_status = status
        log.warning(
            "binance_rest_rate_limited",
            endpoint=endpoint,
            status=status,
            retry_after=retry_after,
            used_weight_1m=self.used_weight_1m,
        )
        return RateLimited(
            status,
            endpoint,
            retry_after=retry_after,
            until=self.latched_until,
            latched=False,
        )


def _rewrite_base_url(
    exchange: Any, base_url: str, default_url: str = DEFAULT_BASE_URL
) -> None:
    normalized = base_url.rstrip("/")
    if normalized == default_url:
        return
    api = (getattr(exchange, "urls", None) or {}).get("api")
    if isinstance(api, dict):
        for key, value in list(api.items()):
            if isinstance(value, str) and value.startswith(default_url):
                api[key] = normalized + value[len(default_url) :]


class _BinanceUsdm(ccxt.binanceusdm):
    """ccxt binanceusdm subclass hooking on_rest_response for weight and latch."""

    def __init__(self, config: dict[str, Any], latch: RateLimitLatch):
        self._latch = latch
        super().__init__(config)

    def on_rest_response(
        self,
        code: int,
        reason: str,
        url: str,
        method: str,
        response_headers: Mapping[str, str] | None,
        response_body: Any,
        request_headers: Any,
        request_body: Any,
    ) -> Any:
        status = int(code)
        self._latch.record_weight(response_headers)
        if status in RATE_LIMIT_STATUSES:
            raise self._latch.trip(status, url, response_headers)
        return super().on_rest_response(
            code,
            reason,
            url,
            method,
            response_headers,
            response_body,
            request_headers,
            request_body,
        )


class BurstTokenBucket:
    """Async token bucket that keeps refill credit across event-loop freezes.

    Replaces ccxt's default 1-token leaky bucket (capacity=1.0, 1ms polling loop)
    on bursty high-concurrency clients so host pauses do not discard refill credit
    and waiting callers sleep exact deficits instead of waking every millisecond.
    """

    def __init__(
        self,
        *,
        rate_limit_ms: float,
        capacity: float,
        clock: Callable[[], float] = monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if rate_limit_ms <= 0:
            raise ValueError("rate_limit_ms must be positive")
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.rate_limit_ms = float(rate_limit_ms)
        self.refill_rate = 1000.0 / self.rate_limit_ms
        self.capacity = float(capacity)
        self._clock = clock
        self._sleep = sleep
        self._tokens = self.capacity
        self._last_refill: float | None = None

    async def __call__(self, cost: float | None = 1.0) -> None:
        need = 1.0 if cost is None else float(cost)
        if need <= 0:
            return
        now = self._clock()
        if self._last_refill is None:
            self._last_refill = now
        else:
            elapsed = max(0.0, now - self._last_refill)
            self._tokens = min(self.capacity, self._tokens + elapsed * self.refill_rate)
            self._last_refill = now
        self._tokens -= need
        if -1e-9 < self._tokens < 0.0:
            self._tokens = 0.0
        if self._tokens < 0.0:
            wait_s = (-self._tokens) / self.refill_rate
            try:
                await self._sleep(wait_s)
            except BaseException:
                self._tokens = min(self.capacity, self._tokens + need)
                raise


class BinanceRestClient:
    """Thin ccxt.binanceusdm implicit-GET client using ccxt throttling and retries."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        rate_limit_ms: int | None = None,
        burst_capacity: float | None = None,
        latch: RateLimitLatch | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session: Any = None,
        max_retries_on_failure: int = 2,
        retry_delay_ms: int = 500,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self.latch = latch or RateLimitLatch(clock=clock, wall_clock=wall_clock)

        config: dict[str, Any] = {
            "enableRateLimit": True,
            "timeout": int(self.timeout * 1000),
            "options": {
                "maxRetriesOnFailure": int(max_retries_on_failure),
                "maxRetriesOnFailureDelay": int(retry_delay_ms),
            },
        }
        if rate_limit_ms is not None:
            config["rateLimit"] = int(rate_limit_ms)
        if session is not None:
            config["session"] = session
        self.exchange = _BinanceUsdm(config, self.latch)
        if burst_capacity is not None:
            effective_rate_ms = (
                float(rate_limit_ms)
                if rate_limit_ms is not None
                else float(self.exchange.rateLimit)
            )
            self.exchange.throttler = BurstTokenBucket(
                rate_limit_ms=effective_rate_ms,
                capacity=burst_capacity,
                clock=clock,
                sleep=sleep,
            )
        _rewrite_base_url(self.exchange, self.base_url)

    @property
    def used_weight_1m(self) -> int | None:
        return self.latch.used_weight_1m

    def current_minute_weight(self, now: datetime | None = None) -> int:
        return self.latch.current_minute_weight(now)

    @property
    def latched_until(self) -> float:
        return self.latch.latched_until

    @property
    def latched_status(self) -> int | None:
        return self.latch.latched_status

    async def __aenter__(self) -> BinanceRestClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self.exchange.close()

    async def call(
        self,
        method_name: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        """Invoke a ccxt binanceusdm implicit GET method; reject non-JSON 200."""
        self.latch.check(method_name)
        method = getattr(self.exchange, method_name)
        clean_params = (
            {str(k): v for k, v in params.items() if v is not None} if params else {}
        )
        result = await method(clean_params)
        if not isinstance(result, (dict, list)):
            raise ccxt.BadResponse(f"invalid JSON response on {method_name}")
        return result

    async def exchange_info(self) -> Any:
        return await self.call("fapiPublicGetExchangeInfo")

    async def funding_info(self) -> Any:
        return await self.call("fapiPublicGetFundingInfo")

    async def ticker_24hr(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol} if symbol is not None else None
        return await self.call("fapiPublicGetTicker24hr", params)

    async def premium_index(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol} if symbol is not None else None
        return await self.call("fapiPublicGetPremiumIndex", params)

    async def klines(
        self,
        symbol: str,
        interval: str = "1m",
        *,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
    ) -> Any:
        return await self.call(
            "fapiPublicGetKlines",
            {
                "symbol": symbol,
                "interval": interval,
                "startTime": start_time,
                "endTime": end_time,
                "limit": limit,
            },
        )

    async def funding_rate(
        self,
        *,
        symbol: str | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
    ) -> Any:
        return await self.call(
            "fapiPublicGetFundingRate",
            {
                "symbol": symbol,
                "startTime": start_time,
                "endTime": end_time,
                "limit": limit,
            },
        )

    async def open_interest(self, symbol: str) -> Any:
        return await self.call(
            "fapiPublicGetOpenInterest",
            {"symbol": symbol, "maxRetriesOnFailure": 0},
        )

    async def global_long_short_account_ratio(
        self, symbol: str, *, period: str = "5m", limit: int = 12
    ) -> Any:
        return await self.call(
            "fapiDataGetGlobalLongShortAccountRatio",
            {"symbol": symbol, "period": period, "limit": limit},
        )

    async def top_long_short_position_ratio(
        self, symbol: str, *, period: str = "5m", limit: int = 12
    ) -> Any:
        return await self.call(
            "fapiDataGetTopLongShortPositionRatio",
            {"symbol": symbol, "period": period, "limit": limit},
        )

    async def top_long_short_account_ratio(
        self, symbol: str, *, period: str = "5m", limit: int = 12
    ) -> Any:
        return await self.call(
            "fapiDataGetTopLongShortAccountRatio",
            {"symbol": symbol, "period": period, "limit": limit},
        )

    async def depth(self, symbol: str, *, limit: int = 50) -> Any:
        return await self.call("fapiPublicGetDepth", {"symbol": symbol, "limit": limit})

    async def constituents(self, symbol: str) -> Any:
        return await self.call("fapiPublicGetConstituents", {"symbol": symbol})


class _BinanceSpot(ccxt.binance):
    """ccxt binance (spot) subclass hooking on_rest_response for weight and latch."""

    def __init__(self, config: dict[str, Any], latch: RateLimitLatch):
        self._latch = latch
        super().__init__(config)

    def on_rest_response(
        self,
        code: int,
        reason: str,
        url: str,
        method: str,
        response_headers: Mapping[str, str] | None,
        response_body: Any,
        request_headers: Any,
        request_body: Any,
    ) -> Any:
        status = int(code)
        self._latch.record_weight(response_headers)
        if status in RATE_LIMIT_STATUSES:
            raise self._latch.trip(status, url, response_headers)
        return super().on_rest_response(
            code,
            reason,
            url,
            method,
            response_headers,
            response_body,
            request_headers,
            request_body,
        )


class BinanceSpotRestClient:
    """Thin ccxt.binance (spot) implicit-GET client with its own RateLimitLatch."""

    def __init__(
        self,
        base_url: str = DEFAULT_SPOT_BASE_URL,
        *,
        rate_limit_ms: int | None = None,
        latch: RateLimitLatch | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session: Any = None,
        max_retries_on_failure: int = 2,
        retry_delay_ms: int = 500,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
    ):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self.latch = latch or RateLimitLatch(clock=clock, wall_clock=wall_clock)

        config: dict[str, Any] = {
            "enableRateLimit": True,
            "timeout": int(self.timeout * 1000),
            "options": {
                "defaultType": "spot",
                "maxRetriesOnFailure": int(max_retries_on_failure),
                "maxRetriesOnFailureDelay": int(retry_delay_ms),
            },
        }
        if rate_limit_ms is not None:
            config["rateLimit"] = int(rate_limit_ms)
        if session is not None:
            config["session"] = session
        self.exchange = _BinanceSpot(config, self.latch)
        _rewrite_base_url(self.exchange, self.base_url, DEFAULT_SPOT_BASE_URL)

    @property
    def used_weight_1m(self) -> int | None:
        return self.latch.used_weight_1m

    def current_minute_weight(self, now: datetime | None = None) -> int:
        return self.latch.current_minute_weight(now)

    @property
    def latched_until(self) -> float:
        return self.latch.latched_until

    @property
    def latched_status(self) -> int | None:
        return self.latch.latched_status

    async def __aenter__(self) -> BinanceSpotRestClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self.exchange.close()

    async def call(
        self,
        method_name: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        """Invoke a ccxt binance spot implicit GET method; reject non-JSON 200."""
        self.latch.check(method_name)
        method = getattr(self.exchange, method_name)
        clean_params = (
            {str(k): v for k, v in params.items() if v is not None} if params else {}
        )
        result = await method(clean_params)
        if not isinstance(result, (dict, list)):
            raise ccxt.BadResponse(f"invalid JSON response on {method_name}")
        return result

    async def exchange_info(self) -> Any:
        return await self.call("publicGetExchangeInfo")

    async def klines(
        self,
        symbol: str,
        interval: str = "1m",
        *,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
    ) -> Any:
        return await self.call(
            "publicGetKlines",
            {
                "symbol": symbol,
                "interval": interval,
                "startTime": start_time,
                "endTime": end_time,
                "limit": limit,
            },
        )


def make_spot_rest_clients(
    base_url: str = DEFAULT_SPOT_BASE_URL,
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    backfill_rate_limit_ms: int = 100,
    session: Any = None,
    clock: Callable[[], float] = monotonic,
    wall_clock: Callable[[], datetime] | None = None,
) -> tuple[BinanceSpotRestClient, BinanceSpotRestClient]:
    """Create (spot_live, spot_backfill) clients sharing ONE spot RateLimitLatch."""
    latch = RateLimitLatch(clock=clock, wall_clock=wall_clock)
    live = BinanceSpotRestClient(
        base_url, timeout=timeout, latch=latch, session=session
    )
    backfill = BinanceSpotRestClient(
        base_url,
        rate_limit_ms=backfill_rate_limit_ms,
        timeout=timeout,
        latch=latch,
        session=session,
    )
    return live, backfill


def make_rest_clients(
    base_url: str = DEFAULT_BASE_URL,
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    live_rate_limit_ms: int = DEFAULT_LIVE_RATE_LIMIT_MS,
    live_burst_capacity: float = DEFAULT_LIVE_BURST_CAPACITY,
    backfill_rate_limit_ms: int = 250,
    data_rate_limit_ms: int = 50,
    book_rate_limit_ms: int = DEFAULT_BOOK_RATE_LIMIT_MS,
    book_burst_capacity: float = DEFAULT_BOOK_BURST_CAPACITY,
    session: Any = None,
    clock: Callable[[], float] = monotonic,
    wall_clock: Callable[[], datetime] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> tuple[BinanceRestClient, BinanceRestClient, BinanceRestClient, BinanceRestClient]:
    """Create (live, backfill, data, book) clients sharing one RateLimitLatch."""
    latch = RateLimitLatch(clock=clock, wall_clock=wall_clock)
    live = BinanceRestClient(
        base_url,
        rate_limit_ms=live_rate_limit_ms,
        burst_capacity=live_burst_capacity,
        timeout=timeout,
        latch=latch,
        session=session,
        clock=clock,
        wall_clock=wall_clock,
        sleep=sleep,
    )
    backfill = BinanceRestClient(
        base_url,
        rate_limit_ms=backfill_rate_limit_ms,
        timeout=timeout,
        latch=latch,
        session=session,
        clock=clock,
        wall_clock=wall_clock,
    )
    data = BinanceRestClient(
        base_url,
        rate_limit_ms=data_rate_limit_ms,
        timeout=timeout,
        latch=latch,
        session=session,
        max_retries_on_failure=0,
        clock=clock,
        wall_clock=wall_clock,
    )
    book = BinanceRestClient(
        base_url,
        rate_limit_ms=book_rate_limit_ms,
        burst_capacity=book_burst_capacity,
        timeout=timeout,
        latch=latch,
        session=session,
        max_retries_on_failure=0,
        clock=clock,
        wall_clock=wall_clock,
        sleep=sleep,
    )
    return live, backfill, data, book

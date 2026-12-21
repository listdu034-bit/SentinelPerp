"""Thin ccxt.async_support.binanceusdm REST wrapper with weight budget and latch."""

from __future__ import annotations

import asyncio
import json
import re
from collections import deque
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
DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_429_RETRY_AFTER = 60.0
DEFAULT_403_RETRY_AFTER = 60.0
MIN_418_RETRY_AFTER = 120.0
DEFAULT_NETWORK_RETRIES = 2
DEFAULT_RETRY_BACKOFF_SECONDS = 0.5
RATE_LIMIT_STATUSES = frozenset({403, 418, 429})
WEIGHT_HEADER = "X-MBX-USED-WEIGHT-1M"
_HTTP_STATUS_RE = re.compile(r"\b([45]\d{2})\b")


class BinanceRestError(RuntimeError):
    """Non-2xx or malformed response from Binance REST."""

    def __init__(
        self,
        status: int | None,
        endpoint: str,
        *,
        code: int | None = None,
        message: str | None = None,
    ):
        self.status = status
        self.endpoint = endpoint
        self.code = code
        self.message = message
        status_label = str(status) if status is not None else "error"
        detail = f"Binance HTTP {status_label} on {endpoint}"
        if code is not None:
            detail += f" (code={code})"
        if message:
            detail += f": {message}"
        super().__init__(detail)


class RateLimited(BinanceRestError):
    """Raised on HTTP 429/418/403 and while the rate-limit latch is active."""

    def __init__(
        self,
        status: int,
        endpoint: str,
        *,
        retry_after: float,
        until: float,
        latched: bool = False,
    ):
        self.retry_after = retry_after
        self.until = until
        self.latched = latched
        super().__init__(status, endpoint)


class BudgetExceeded(RuntimeError):
    """Raised when a budgeted call exceeds our local or exchange weight ceiling."""


def kline_request_weight(limit: int) -> int:
    """Binance /fapi/v1/klines tiered weight by requested limit."""
    if limit <= 99:
        return 1
    if limit <= 499:
        return 2
    if limit <= 1000:
        return 5
    return 10


class WeightBudget:
    """Sliding 60-second request-weight cap plus exchange used-weight ceiling."""

    def __init__(
        self,
        *,
        max_weight_per_minute: int = 300,
        pause_used_weight: int = 1800,
        window_seconds: float = 60.0,
        clock: Callable[[], float] = monotonic,
    ):
        if max_weight_per_minute <= 0 or pause_used_weight <= 0:
            raise ValueError("weight limits must be positive")
        self.max_weight_per_minute = int(max_weight_per_minute)
        self.pause_used_weight = int(pause_used_weight)
        self.window_seconds = float(window_seconds)
        self._clock = clock
        self._entries: deque[tuple[float, int]] = deque()
        self._spent = 0

    def _evict(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._entries and self._entries[0][0] <= cutoff:
            _, weight = self._entries.popleft()
            self._spent -= weight

    def current_weight(self) -> int:
        self._evict(self._clock())
        return self._spent

    def can_spend(self, weight: int, used_weight_1m: int | None = None) -> bool:
        if used_weight_1m is not None and used_weight_1m > self.pause_used_weight:
            return False
        now = self._clock()
        self._evict(now)
        return self._spent + weight <= self.max_weight_per_minute

    def record(self, weight: int) -> None:
        now = self._clock()
        self._evict(now)
        self._entries.append((now, int(weight)))
        self._spent += int(weight)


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


def _extract_http_status(exc: Exception, exchange: Any) -> int | None:
    raw_status = getattr(exc, "status", None)
    if isinstance(raw_status, int):
        return raw_status
    match = _HTTP_STATUS_RE.search(str(exc))
    if match:
        return int(match.group(1))
    last_status = getattr(exchange, "last_response_status", None)
    if isinstance(last_status, int) and last_status >= 400:
        return last_status
    return None


def _is_retryable_network_error(exc: Exception, status: int | None) -> bool:
    if isinstance(
        exc,
        (
            RateLimited,
            BinanceRestError,
            ccxt.RateLimitExceeded,
            ccxt.DDoSProtection,
            ccxt.BadResponse,
            ccxt.InvalidNonce,
        ),
    ):
        return False
    if status is not None and 400 <= status < 500:
        return False
    return isinstance(
        exc, (ccxt.RequestTimeout, ccxt.NetworkError, OSError, TimeoutError)
    )


def _rewrite_base_url(exchange: Any, base_url: str) -> None:
    normalized = base_url.rstrip("/")
    if normalized == DEFAULT_BASE_URL:
        return
    urls = getattr(exchange, "urls", None)
    if not isinstance(urls, dict):
        return
    api = urls.get("api")
    if isinstance(api, dict):
        for key, value in list(api.items()):
            if isinstance(value, str) and value.startswith(DEFAULT_BASE_URL):
                api[key] = normalized + value[len(DEFAULT_BASE_URL) :]


class BinanceRestClient:
    """Thin wrapper around ccxt.async_support.binanceusdm implicit GET methods."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        exchange: Any = None,
        fetch_transport: Callable[..., Awaitable[Any]] | None = None,
        budget: WeightBudget | None = None,
        network_retries: int = DEFAULT_NETWORK_RETRIES,
        retry_backoff_seconds: float = DEFAULT_RETRY_BACKOFF_SECONDS,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self.budget = budget
        self.network_retries = max(0, int(network_retries))
        self.retry_backoff_seconds = float(retry_backoff_seconds)
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.used_weight_1m: int | None = None
        self.latched_until: float = 0.0
        self.latched_status: int | None = None

        self._owns_exchange = exchange is None
        if exchange is None:
            exchange = ccxt.binanceusdm(
                {
                    "enableRateLimit": False,
                    "timeout": int(self.timeout * 1000),
                }
            )
            _rewrite_base_url(exchange, self.base_url)
        self.exchange = exchange
        if fetch_transport is not None:
            self.exchange.fetch = fetch_transport
        self._wrap_fetch(self.exchange)

    async def __aenter__(self) -> BinanceRestClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_exchange and self.exchange is not None:
            close_fn = getattr(self.exchange, "close", None)
            if callable(close_fn):
                await close_fn()

    def _record_weight(self, headers: Mapping[str, str] | None) -> None:
        raw = _header(headers, WEIGHT_HEADER)
        if raw is None:
            return
        try:
            self.used_weight_1m = int(str(raw).strip())
        except ValueError:
            pass

    def _latch(
        self,
        status: int,
        endpoint: str,
        headers: Mapping[str, str] | None,
    ) -> RateLimited:
        if status == 418:
            default_wait = MIN_418_RETRY_AFTER
        elif status == 403:
            default_wait = DEFAULT_403_RETRY_AFTER
        else:
            default_wait = DEFAULT_429_RETRY_AFTER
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

    def _map_exception(
        self,
        endpoint: str,
        exc: Exception,
        headers: Mapping[str, str] | None,
    ) -> Exception:
        if isinstance(exc, (RateLimited, BinanceRestError)):
            return exc
        status = _extract_http_status(exc, self.exchange)
        if isinstance(exc, (ccxt.RateLimitExceeded, ccxt.DDoSProtection)) or (
            status in RATE_LIMIT_STATUSES
        ):
            effective_status = (
                status
                if status in RATE_LIMIT_STATUSES
                else 418
                if "418" in str(exc)
                else 403
                if "403" in str(exc)
                else 429
            )
            return self._latch(effective_status, endpoint, headers)
        if isinstance(exc, (ccxt.BadResponse, json.JSONDecodeError, ValueError)):
            log.warning(
                "binance_rest_invalid_json",
                endpoint=endpoint,
                status=status,
                used_weight_1m=self.used_weight_1m,
            )
            return BinanceRestError(status, endpoint, message="invalid JSON response")
        if _is_retryable_network_error(exc, status):
            return exc
        msg = str(exc)[:120] if str(exc) else None
        log.warning(
            "binance_rest_error",
            endpoint=endpoint,
            status=status,
            used_weight_1m=self.used_weight_1m,
        )
        return BinanceRestError(status, endpoint, message=msg)

    def _wrap_fetch(self, exchange: Any) -> None:
        original_fetch = getattr(exchange, "fetch", None)
        if not callable(original_fetch):
            return

        async def wrapped_fetch(url, method="GET", headers=None, body=None):
            try:
                result = await original_fetch(url, method, headers, body)
            except Exception as exc:
                # Read shared last_response_headers synchronously before any await.
                resp_headers = getattr(exchange, "last_response_headers", None)
                self._record_weight(resp_headers)
                mapped = self._map_exception(str(url), exc, resp_headers)
                if mapped is exc:
                    raise
                raise mapped from exc
            resp_headers = getattr(exchange, "last_response_headers", None)
            self._record_weight(resp_headers)
            return result

        exchange.fetch = wrapped_fetch

    def _check_latch(self, endpoint: str) -> None:
        now = self._clock()
        if now < self.latched_until:
            remaining = self.latched_until - now
            raise RateLimited(
                self.latched_status or 429,
                endpoint,
                retry_after=remaining,
                until=self.latched_until,
                latched=True,
            )

    async def call(
        self,
        method_name: str,
        params: Mapping[str, Any] | None = None,
        *,
        weight: int = 1,
        enforce_budget: bool = False,
    ) -> Any:
        """Invoke a ccxt binanceusdm implicit GET method with latch/budget/retry."""
        self._check_latch(method_name)
        if enforce_budget and self.budget is not None:
            if not self.budget.can_spend(weight, self.used_weight_1m):
                raise BudgetExceeded(
                    f"Binance REST weight budget paused (weight={weight}, "
                    f"used_weight_1m={self.used_weight_1m})"
                )

        method = getattr(self.exchange, method_name)
        clean_params = (
            {str(k): v for k, v in params.items() if v is not None} if params else {}
        )

        attempts = self.network_retries + 1
        for attempt in range(attempts):
            self._check_latch(method_name)
            try:
                if enforce_budget and self.budget is not None:
                    self.budget.record(weight)
                return await method(clean_params)
            except (RateLimited, BinanceRestError):
                raise
            except Exception as exc:
                resp_headers = getattr(self.exchange, "last_response_headers", None)
                mapped = self._map_exception(method_name, exc, resp_headers)
                status = _extract_http_status(exc, self.exchange)
                if mapped is not exc:
                    raise mapped from exc
                if _is_retryable_network_error(exc, status) and attempt + 1 < attempts:
                    delay = self.retry_backoff_seconds * (2**attempt)
                    log.warning(
                        "binance_rest_network_retry",
                        endpoint=method_name,
                        attempt=attempt + 1,
                        delay_seconds=delay,
                        error_type=type(exc).__name__,
                    )
                    await self._sleep(delay)
                    continue
                raise BinanceRestError(
                    status,
                    method_name,
                    message=str(exc)[:120] if str(exc) else type(exc).__name__,
                ) from exc

    async def exchange_info(self) -> Any:
        return await self.call("fapiPublicGetExchangeInfo", weight=1)

    async def funding_info(self) -> Any:
        return await self.call("fapiPublicGetFundingInfo", weight=1)

    async def ticker_24hr(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol} if symbol is not None else None
        return await self.call(
            "fapiPublicGetTicker24hr", params, weight=1 if symbol else 40
        )

    async def premium_index(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol} if symbol is not None else None
        return await self.call(
            "fapiPublicGetPremiumIndex", params, weight=1 if symbol else 10
        )

    async def klines(
        self,
        symbol: str,
        interval: str = "1m",
        *,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
        enforce_budget: bool = False,
    ) -> Any:
        effective_limit = 500 if limit is None else int(limit)
        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": start_time,
            "endTime": end_time,
            "limit": limit,
        }
        return await self.call(
            "fapiPublicGetKlines",
            params,
            weight=kline_request_weight(effective_limit),
            enforce_budget=enforce_budget,
        )

    async def funding_rate(
        self,
        *,
        symbol: str | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
        limit: int | None = None,
        enforce_budget: bool = False,
    ) -> Any:
        params = {
            "symbol": symbol,
            "startTime": start_time,
            "endTime": end_time,
            "limit": limit,
        }
        return await self.call(
            "fapiPublicGetFundingRate",
            params,
            weight=1,
            enforce_budget=enforce_budget,
        )

"""Thin ccxt.async_support.binanceusdm REST wrapper with weight budget and latch."""

from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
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

_call_http_status: ContextVar[list[int | None] | None] = ContextVar(
    "binance_rest_call_http_status", default=None
)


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
        self._evict(self._clock())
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


def _rewrite_base_url(exchange: Any, base_url: str) -> None:
    normalized = base_url.rstrip("/")
    if normalized == DEFAULT_BASE_URL:
        return
    api = (getattr(exchange, "urls", None) or {}).get("api")
    if isinstance(api, dict):
        for key, value in list(api.items()):
            if isinstance(value, str) and value.startswith(DEFAULT_BASE_URL):
                api[key] = normalized + value[len(DEFAULT_BASE_URL) :]


class _BinanceUsdm(ccxt.binanceusdm):
    """ccxt binanceusdm subclass hooking on_rest_response per response."""

    def __init__(self, config: dict[str, Any], owner: BinanceRestClient):
        self._owner = owner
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
        slot = _call_http_status.get()
        if slot is not None:
            slot[0] = status
        self._owner._record_weight(response_headers)
        if status in RATE_LIMIT_STATUSES:
            raise self._owner._latch(status, url, response_headers)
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


class BinanceRestClient:
    """Thin wrapper around ccxt.async_support.binanceusdm implicit GET methods."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session: Any = None,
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

        config: dict[str, Any] = {
            "enableRateLimit": False,
            "timeout": int(self.timeout * 1000),
        }
        if session is not None:
            config["session"] = session
        self.exchange = _BinanceUsdm(config, self)
        _rewrite_base_url(self.exchange, self.base_url)

    async def __aenter__(self) -> BinanceRestClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self.exchange.close()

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
        slot: list[int | None] = [None]
        token = _call_http_status.set(slot)
        attempts = self.network_retries + 1
        try:
            for attempt in range(attempts):
                self._check_latch(method_name)
                slot[0] = None
                try:
                    if enforce_budget and self.budget is not None:
                        self.budget.record(weight)
                    result = await method(clean_params)
                except (RateLimited, BinanceRestError):
                    raise
                except (ccxt.BadResponse, json.JSONDecodeError, ValueError) as exc:
                    log.warning(
                        "binance_rest_invalid_json",
                        endpoint=method_name,
                        status=slot[0],
                        used_weight_1m=self.used_weight_1m,
                    )
                    raise BinanceRestError(
                        slot[0], method_name, message="invalid JSON response"
                    ) from exc
                except (ccxt.NetworkError, OSError, TimeoutError) as exc:
                    status = slot[0]
                    if status is not None and 400 <= status < 500:
                        log.warning(
                            "binance_rest_error",
                            endpoint=method_name,
                            status=status,
                            used_weight_1m=self.used_weight_1m,
                        )
                        raise BinanceRestError(
                            status, method_name, message=str(exc)[:120] or None
                        ) from exc
                    if attempt + 1 < attempts:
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
                        message=str(exc)[:120] or type(exc).__name__,
                    ) from exc
                except Exception as exc:
                    log.warning(
                        "binance_rest_error",
                        endpoint=method_name,
                        status=slot[0],
                        used_weight_1m=self.used_weight_1m,
                    )
                    raise BinanceRestError(
                        slot[0], method_name, message=str(exc)[:120] or None
                    ) from exc

                if not isinstance(result, (dict, list)):
                    log.warning(
                        "binance_rest_invalid_json",
                        endpoint=method_name,
                        status=slot[0],
                        used_weight_1m=self.used_weight_1m,
                    )
                    raise BinanceRestError(
                        slot[0], method_name, message="invalid JSON response"
                    )
                return result
        finally:
            _call_http_status.reset(token)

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

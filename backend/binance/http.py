"""Thin GET-only aiohttp client for Binance public REST endpoints."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from math import isfinite
from time import monotonic
from typing import Any

import aiohttp
import structlog

log = structlog.get_logger(__name__)

DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_429_RETRY_AFTER = 60.0
DEFAULT_403_RETRY_AFTER = 60.0
MIN_418_RETRY_AFTER = 120.0
RATE_LIMIT_STATUSES = frozenset({403, 418, 429})
WEIGHT_HEADER = "X-MBX-USED-WEIGHT-1M"


class BinanceHttpError(RuntimeError):
    """Non-2xx response from Binance REST."""

    def __init__(
        self,
        status: int,
        path: str,
        *,
        code: int | None = None,
        message: str | None = None,
    ):
        self.status = status
        self.path = path
        self.code = code
        self.message = message
        detail = f"Binance HTTP {status} on {path}"
        if code is not None:
            detail += f" (code={code})"
        if message:
            detail += f": {message}"
        super().__init__(detail)


class RateLimited(BinanceHttpError):
    """Raised on HTTP 429/418 and while the client rate-limit latch is active."""

    def __init__(
        self,
        status: int,
        path: str,
        *,
        retry_after: float,
        until: float,
        latched: bool = False,
    ):
        self.retry_after = retry_after
        self.until = until
        self.latched = latched
        super().__init__(status, path)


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
    """Parse Retry-After as seconds or HTTP-date; fall back to default."""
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


async def _read_json_body(response: Any) -> tuple[Any, bool]:
    """Decode JSON without logging full bodies; return (value, ok)."""
    if hasattr(response, "json") and callable(response.json):
        try:
            try:
                data = response.json(content_type=None)
            except TypeError:
                data = response.json()
            if isinstance(data, Awaitable):
                data = await data
            return data, True
        except (ValueError, TypeError, aiohttp.ClientError):
            return None, False
    if hasattr(response, "text") and callable(response.text):
        try:
            raw = response.text()
            if isinstance(raw, Awaitable):
                raw = await raw
            return json.loads(raw), True
        except (TypeError, ValueError, aiohttp.ClientError):
            return None, False
    return None, False


class BinanceHttpClient:
    """GET-only JSON client with weight tracking and a 429/418 fail-fast latch."""

    def __init__(
        self,
        base_url: str = "https://fapi.binance.com",
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session: aiohttp.ClientSession | None = None,
        transport: Callable[..., Awaitable[Any]] | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
    ):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self._session = session
        self._owns_session = session is None and transport is None
        self._transport = transport
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.used_weight_1m: int | None = None
        self.latched_until: float = 0.0
        self.latched_status: int | None = None

    async def __aenter__(self) -> BinanceHttpClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    def _record_weight(self, headers: Mapping[str, str] | None) -> None:
        raw = _header(headers, WEIGHT_HEADER)
        if raw is None:
            return
        try:
            self.used_weight_1m = int(str(raw).strip())
        except ValueError:
            pass

    async def _handle_response(self, path: str, response: Any) -> Any:
        status = int(response.status)
        headers = getattr(response, "headers", None)
        self._record_weight(headers)

        if status in RATE_LIMIT_STATUSES:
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
                "binance_http_rate_limited",
                path=path,
                status=status,
                retry_after=retry_after,
                used_weight_1m=self.used_weight_1m,
            )
            raise RateLimited(
                status,
                path,
                retry_after=retry_after,
                until=self.latched_until,
                latched=False,
            )

        if status >= 400:
            code: int | None = None
            message: str | None = None
            try:
                body, ok = await _read_json_body(response)
            except Exception:
                body, ok = None, False
            if ok and isinstance(body, Mapping):
                raw_code = body.get("code")
                if isinstance(raw_code, int):
                    code = raw_code
                raw_msg = body.get("msg")
                if isinstance(raw_msg, str):
                    message = raw_msg[:120]
            log.warning(
                "binance_http_error",
                path=path,
                status=status,
                code=code,
                used_weight_1m=self.used_weight_1m,
            )
            raise BinanceHttpError(status, path, code=code, message=message)

        data, ok = await _read_json_body(response)
        if not ok:
            log.warning(
                "binance_http_invalid_json",
                path=path,
                status=status,
                used_weight_1m=self.used_weight_1m,
            )
            raise BinanceHttpError(status, path, message="invalid JSON response")
        return data

    async def get(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Issue a GET request and return decoded JSON. Never retries 4xx."""
        now = self._clock()
        if now < self.latched_until:
            remaining = self.latched_until - now
            raise RateLimited(
                self.latched_status or 429,
                path,
                retry_after=remaining,
                until=self.latched_until,
                latched=True,
            )

        effective_timeout = self.timeout if timeout is None else float(timeout)
        if effective_timeout <= 0:
            raise ValueError("timeout must be positive")
        url = f"{self.base_url}/{path.lstrip('/')}"
        clean_params = (
            {str(k): str(v) for k, v in params.items() if v is not None}
            if params
            else None
        )

        if self._transport is not None:
            response = await self._transport(
                url, params=clean_params, timeout=effective_timeout
            )
            if isinstance(response, AbstractAsyncContextManager):
                async with response as managed:
                    return await self._handle_response(path, managed)
            return await self._handle_response(path, response)

        session = self._get_session()
        client_timeout = aiohttp.ClientTimeout(total=effective_timeout)
        async with session.get(
            url, params=clean_params, timeout=client_timeout
        ) as response:
            return await self._handle_response(path, response)

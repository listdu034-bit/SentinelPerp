"""Shared fake aiohttp session/response helpers for Binance ccxt REST tests."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping
from typing import Any


class FakeHttpResponse:
    """Minimal aiohttp ClientResponse double compatible with ccxt async_support."""

    def __init__(
        self,
        status: int,
        body: str,
        *,
        headers: Mapping[str, str] | None = None,
        reason: str = "OK",
    ) -> None:
        self.status = status
        self._body = body
        self.content = body.encode("utf-8")
        self.headers: dict[str, str] = dict(headers or {})
        self.reason = reason

    async def __aenter__(self) -> FakeHttpResponse:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def text(self, encoding: str | None = None, errors: str = "strict") -> str:
        return self._body

    async def read(self) -> bytes:
        return self._body.encode("utf-8")


class _FakeRequestCM:
    def __init__(
        self,
        handler: Callable[[str, str, dict[str, Any]], Any],
        method: str,
        url: str,
        kwargs: dict[str, Any],
    ) -> None:
        self._handler = handler
        self._method = method
        self._url = url
        self._kwargs = kwargs

    async def __aenter__(self) -> FakeHttpResponse:
        res = self._handler(self._method, self._url, self._kwargs)
        if asyncio.iscoroutine(res):
            res = await res
        return res

    async def __aexit__(self, *args: object) -> None:
        return None


class FakeHttpSession:
    """Minimal aiohttp ClientSession double with .headers required by ccxt."""

    def __init__(
        self,
        handler: Callable[[str, str, dict[str, Any]], Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        self._handler = handler
        self.headers: dict[str, str] = dict(headers or {})
        self.closed = False

    def request(self, method: str, url: str, **kwargs: Any) -> _FakeRequestCM:
        return _FakeRequestCM(self._handler, method, str(url), kwargs)

    def get(self, url: str, **kwargs: Any) -> _FakeRequestCM:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> _FakeRequestCM:
        return self.request("POST", url, **kwargs)

    def put(self, url: str, **kwargs: Any) -> _FakeRequestCM:
        return self.request("PUT", url, **kwargs)

    def delete(self, url: str, **kwargs: Any) -> _FakeRequestCM:
        return self.request("DELETE", url, **kwargs)

    async def close(self) -> None:
        self.closed = True


def json_response(
    status: int,
    payload: Any,
    *,
    headers: Mapping[str, str] | None = None,
    reason: str = "OK",
) -> FakeHttpResponse:
    return FakeHttpResponse(status, json.dumps(payload), headers=headers, reason=reason)


def route_session(payloads: Mapping[str, Any]) -> FakeHttpSession:
    """Return a FakeHttpSession that serves JSON payloads by URL suffix."""

    def _handler(method: str, url: str, kwargs: dict[str, Any]) -> FakeHttpResponse:
        for path, body_val in payloads.items():
            if url.endswith(path):
                return json_response(200, body_val)
        raise AssertionError(f"Unexpected URL {url}")

    return FakeHttpSession(_handler)

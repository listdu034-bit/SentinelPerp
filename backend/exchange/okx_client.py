"""Signed, read-only OKX account requests."""

import base64
import hashlib
import hmac
import logging
import re
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import httpx

from backend.exchange.contracts import ExchangeError, ExchangeUnavailable
from backend.exchange.okx_keys import OkxEnv, OkxKeys

_signed_request = ContextVar("okx_signed_request", default=False)
_AUTH_CODES = {str(code) for code in range(50100, 50120)}


class _SignedRequestFilter(logging.Filter):
    def filter(self, record):
        return not _signed_request.get()


# HTTPX logs full URLs at INFO. HTTPCore traces can include headers at DEBUG.
for _logger in (
    "httpx",
    "httpcore.connection",
    "httpcore.http11",
    "httpcore.http2",
    "httpcore.proxy",
    "httpcore.socks",
):
    logging.getLogger(_logger).addFilter(_SignedRequestFilter())


class OkxError(ExchangeError):
    def __init__(self, code: str, msg: str):
        self.code = code
        self.msg = msg
        auth_error = code in _AUTH_CODES
        super().__init__(
            f"OKX 拒绝了这个密钥：{msg}" if auth_error else msg,
            auth_error=auth_error,
        )


class OkxUnavailable(ExchangeUnavailable):
    pass


class OkxClient:
    def __init__(self, base_url: str, keys: OkxKeys, env: OkxEnv, *, transport=None):
        self._base_url = base_url
        self._keys = keys
        self._env = env
        self._transport = transport

    def _headers(self, path: str, timestamp: str) -> dict[str, str]:
        signature = hmac.new(
            self._keys.secret_key.get_secret_value().encode(),
            (timestamp + "GET" + path).encode(),
            hashlib.sha256,
        ).digest()
        headers = {
            "OK-ACCESS-KEY": self._keys.api_key.get_secret_value(),
            "OK-ACCESS-PASSPHRASE": self._keys.passphrase.get_secret_value(),
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-SIGN": base64.b64encode(signature).decode(),
        }
        if self._env == "demo":
            headers["x-simulated-trading"] = "1"
        return headers

    def _redact(self, value: str, signature: str) -> str:
        secrets = [
            self._keys.api_key.get_secret_value(),
            self._keys.passphrase.get_secret_value(),
            self._keys.secret_key.get_secret_value(),
            signature,
        ]
        pattern = "|".join(map(re.escape, sorted(secrets, key=len, reverse=True)))
        return re.sub(pattern, "••••", value)

    async def _get(self, path: str) -> list[dict]:
        timestamp = (
            datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        )
        headers = self._headers(path, timestamp)
        token = _signed_request.set(True)
        try:
            async with httpx.AsyncClient(
                base_url=self._base_url, timeout=10, transport=self._transport
            ) as client:
                response = await client.get(path, headers=headers)
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            pass
        else:
            if isinstance(payload, dict):
                code = payload.get("code")
                if isinstance(code, str):
                    signature = headers["OK-ACCESS-SIGN"]
                    if code != "0":
                        msg = payload.get("msg")
                        safe_msg = (
                            self._redact(msg, signature) if isinstance(msg, str) else ""
                        )
                        safe_code = (
                            code
                            if code in _AUTH_CODES
                            else self._redact(code, signature)
                        )
                        raise OkxError(safe_code, safe_msg or "OKX 请求失败")
                    data = payload.get("data")
                    if (
                        response.is_success
                        and isinstance(data, list)
                        and all(isinstance(row, dict) for row in data)
                    ):
                        for row in data:
                            if isinstance(row.get("label"), str):
                                row["label"] = self._redact(row["label"], signature)
                        return data
        finally:
            _signed_request.reset(token)
        raise OkxUnavailable("无法读取 OKX 响应")

    async def account_config(self) -> dict:
        rows = await self._get("/api/v5/account/config")
        if not rows:
            raise OkxUnavailable("OKX 未返回账户配置")
        return rows[0]

    async def balance(self) -> dict:
        rows = await self._get("/api/v5/account/balance")
        if not rows:
            raise OkxUnavailable("OKX 未返回账户余额")
        return rows[0]

    async def positions(self) -> list[dict]:
        return await self._get("/api/v5/account/positions?instType=SWAP")

    async def pending_orders(self) -> list[dict]:
        return await self._get("/api/v5/trade/orders-pending?instType=SWAP")

    async def fills(self, days: int = 7) -> list[dict]:
        begin = int((datetime.now(UTC) - timedelta(days=days)).timestamp() * 1000)
        params = {"instType": "SWAP", "begin": str(begin), "limit": "100"}
        fills = []
        for _ in range(5):
            page = await self._get("/api/v5/trade/fills-history?" + urlencode(params))
            fills.extend(page)
            if len(page) < 100:
                break
            cursor = page[-1].get("billId")
            if (
                not isinstance(cursor, str)
                or not cursor
                or cursor == params.get("after")
            ):
                break
            params["after"] = cursor
        return fills

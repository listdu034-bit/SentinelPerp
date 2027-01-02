"""Signed OKX account requests with environment-specific write allowlists."""

import base64
import hashlib
import hmac
import json
import logging
import re
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode

import httpx

from backend.config.settings import get_settings
from backend.exchange.contracts import ExchangeError, ExchangeUnavailable
from backend.exchange.okx_keys import OkxEnv, OkxKeys

BINANCE_TRADING_DISABLED_MSG = "当前数据源为币安，OKX 下单已停用"

_signed_request = ContextVar("okx_signed_request", default=False)
_AMBIGUOUS_POST_CODES = {"50001", "50004", "50013", "50026"}
_AUTH_CODES = {str(code) for code in range(50100, 50120)}
WRITE_ENDPOINTS = frozenset(
    {
        "/api/v5/account/set-leverage",
        "/api/v5/trade/order",
        "/api/v5/trade/close-position",
    }
)
V8_WRITE_ENDPOINTS = WRITE_ENDPOINTS | frozenset(
    {
        "/api/v5/trade/cancel-order",
        "/api/v5/trade/cancel-algos",
    }
)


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
    def __init__(self, message: str, *, code: str | None = None):
        self.code = code
        super().__init__(message)


def _order_number(value):
    fixed = format(value, "f")
    return fixed.rstrip("0").rstrip(".") if "." in fixed else fixed


def _parse_book_levels(raw_levels, *, reverse: bool) -> list[tuple[Decimal, Decimal]]:
    levels: list[tuple[Decimal, Decimal]] = []
    if not isinstance(raw_levels, list):
        return levels
    for entry in raw_levels:
        if not isinstance(entry, (list, tuple)) or len(entry) < 2:
            continue
        try:
            px = Decimal(str(entry[0]))
            sz = Decimal(str(entry[1]))
        except (InvalidOperation, ValueError, TypeError):
            continue
        if px > 0 and sz > 0:
            levels.append((px, sz))
    levels.sort(key=lambda item: item[0], reverse=reverse)
    return levels


class OkxClient:
    def __init__(
        self,
        base_url: str,
        keys: OkxKeys,
        env: OkxEnv = "live",
        *,
        transport=None,
        allow_live_writes=False,
        venue: str | None = None,
    ):
        if env != "live":
            raise ValueError("Invalid OKX environment")
        self._base_url = base_url
        self._keys = keys
        self._env = env
        self._transport = transport
        self._venue = venue
        self._write_endpoints = (
            WRITE_ENDPOINTS if allow_live_writes is True else frozenset()
        )

    def _assert_writes_allowed(self) -> None:
        venue = self._venue if self._venue is not None else get_settings().venue
        if venue == "binance":
            raise RuntimeError(BINANCE_TRADING_DISABLED_MSG)

    def _headers(
        self, path: str, timestamp: str, method="GET", body=""
    ) -> dict[str, str]:
        signature = hmac.new(
            self._keys.secret_key.get_secret_value().encode(),
            (timestamp + method + path + body).encode(),
            hashlib.sha256,
        ).digest()
        return {
            "OK-ACCESS-KEY": self._keys.api_key.get_secret_value(),
            "OK-ACCESS-PASSPHRASE": self._keys.passphrase.get_secret_value(),
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-SIGN": base64.b64encode(signature).decode(),
        }

    def _redact(self, value: str, signature: str) -> str:
        secrets = [
            secret
            for secret in (
                self._keys.api_key.get_secret_value(),
                self._keys.passphrase.get_secret_value(),
                self._keys.secret_key.get_secret_value(),
                signature,
            )
            if secret
        ]
        if not secrets:
            return value
        pattern = "|".join(map(re.escape, sorted(secrets, key=len, reverse=True)))
        return re.sub(pattern, "••••", value)

    async def _get(self, path: str) -> list[dict]:
        return await self._request("GET", path)

    async def _post(self, path: str, body: dict | list[dict]) -> list[dict]:
        return await self._request(
            "POST", path, json.dumps(body, separators=(",", ":"))
        )

    async def _get_public(self, path: str, *, timeout: float = 2.0) -> list[dict]:
        """Execute an unauthenticated public GET with an explicit timeout."""
        try:
            async with httpx.AsyncClient(
                base_url=self._base_url, timeout=timeout, transport=self._transport
            ) as client:
                response = await client.request("GET", path)
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            pass
        else:
            if isinstance(payload, dict):
                code = payload.get("code")
                if isinstance(code, str):
                    data = payload.get("data")
                    if code != "0":
                        msg = payload.get("msg")
                        safe_msg = self._redact(msg, "") if isinstance(msg, str) else ""
                        safe_code = (
                            code if code in _AUTH_CODES else self._redact(code, "")
                        )
                        raise OkxError(safe_code, safe_msg or "OKX 请求失败")
                    if (
                        response.is_success
                        and isinstance(data, list)
                        and all(isinstance(row, dict) for row in data)
                    ):
                        return data
        raise OkxUnavailable("无法读取 OKX 响应")

    async def _request(self, method: str, path: str, body="") -> list[dict]:
        if method != "GET" or path in WRITE_ENDPOINTS:
            self._assert_writes_allowed()
        if method != "GET" and (method != "POST" or path not in self._write_endpoints):
            raise ValueError(
                "OKX write is restricted to approved endpoints for this client"
            )
        timestamp = (
            datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        )
        headers = self._headers(path, timestamp, method, body)
        if method == "POST":
            headers["Content-Type"] = "application/json"
        token = _signed_request.set(True)
        try:
            async with httpx.AsyncClient(
                base_url=self._base_url, timeout=10, transport=self._transport
            ) as client:
                response = await client.request(
                    method, path, headers=headers, content=body or None
                )
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            pass
        else:
            if isinstance(payload, dict):
                code = payload.get("code")
                if isinstance(code, str):
                    signature = headers["OK-ACCESS-SIGN"]
                    data = payload.get("data")
                    if method == "POST":
                        self._check_post_availability(
                            response, code, payload, signature
                        )
                    if code != "0":
                        msg = payload.get("msg")
                        if (
                            method == "POST"
                            and isinstance(data, list)
                            and data
                            and isinstance(data[0], dict)
                        ):
                            row_code = data[0].get("sCode")
                            row_msg = data[0].get("sMsg")
                            if isinstance(row_code, str) and row_code not in {"", "0"}:
                                code = row_code
                            if isinstance(row_msg, str) and row_msg:
                                msg = row_msg
                        safe_msg = (
                            self._redact(msg, signature) if isinstance(msg, str) else ""
                        )
                        safe_code = (
                            code
                            if code in _AUTH_CODES
                            else self._redact(code, signature)
                        )
                        raise OkxError(safe_code, safe_msg or "OKX 请求失败")
                    if (
                        response.is_success
                        and isinstance(data, list)
                        and all(isinstance(row, dict) for row in data)
                    ):
                        for row in data:
                            if method == "POST" and row.get("sCode", "0") != "0":
                                raise OkxError(
                                    self._redact(str(row["sCode"]), signature),
                                    self._redact(
                                        str(row.get("sMsg") or "OKX 拒绝请求"),
                                        signature,
                                    ),
                                )
                            if isinstance(row.get("label"), str):
                                row["label"] = self._redact(row["label"], signature)
                        return data
        finally:
            _signed_request.reset(token)
        raise OkxUnavailable("无法读取 OKX 响应")

    def _check_post_availability(self, response, code, payload, signature):
        data = payload.get("data")
        row = (
            data[0]
            if isinstance(data, list) and data and isinstance(data[0], dict)
            else {}
        )
        row_code = row.get("sCode")
        if isinstance(row_code, str) and row_code in _AMBIGUOUS_POST_CODES:
            ambiguous_code, message = row_code, row.get("sMsg") or payload.get("msg")
        elif code in _AMBIGUOUS_POST_CODES or response.status_code >= 500:
            ambiguous_code, message = code, payload.get("msg") or row.get("sMsg")
        else:
            return
        safe_code = (
            self._redact(ambiguous_code, signature) if ambiguous_code != "0" else None
        )
        safe_message = (
            self._redact(message, signature) if isinstance(message, str) else ""
        )
        raise OkxUnavailable(safe_message or "无法读取 OKX 响应", code=safe_code)

    async def instruments(self):
        return await self._get("/api/v5/public/instruments?instType=SWAP")

    async def account_instruments(self) -> list[dict]:
        return await self._get("/api/v5/account/instruments?instType=SWAP")

    async def ticker(self, inst_id):
        rows = await self._get(
            "/api/v5/market/ticker?" + urlencode({"instId": inst_id})
        )
        if not rows:
            raise OkxUnavailable("OKX 未返回最新价格")
        return rows[0]

    async def mark_price(self, inst_id: str) -> dict:
        rows = await self._get(
            "/api/v5/public/mark-price?"
            + urlencode({"instType": "SWAP", "instId": inst_id})
        )
        if not rows:
            raise OkxUnavailable("OKX 未返回标记价格")
        return rows[0]

    async def position_tiers(
        self, inst_id: str, *, td_mode: str = "isolated"
    ) -> list[dict]:
        inst_family = inst_id.removesuffix("-SWAP")
        return await self._get(
            "/api/v5/public/position-tiers?"
            + urlencode(
                {
                    "instType": "SWAP",
                    "tdMode": td_mode,
                    "instFamily": inst_family,
                }
            )
        )

    async def pending_algo_orders(
        self, inst_id: str | None = None, *, ord_type: str = "conditional"
    ) -> list[dict]:
        params = {"instType": "SWAP", "ordType": ord_type}
        if inst_id is not None:
            params["instId"] = inst_id
        return await self._get("/api/v5/trade/orders-algo-pending?" + urlencode(params))

    async def books(self, inst_id: str, sz: int = 50) -> dict:
        """Fetch public L2 order book (read-only, no auth, 2s timeout)."""
        rows = await self._get_public(
            "/api/v5/market/books?" + urlencode({"instId": inst_id, "sz": str(sz)}),
            timeout=2.0,
        )
        if not rows:
            raise OkxUnavailable("OKX 未返回盘口深度")
        row = rows[0]
        bids = _parse_book_levels(row.get("bids"), reverse=True)
        asks = _parse_book_levels(row.get("asks"), reverse=False)
        return {
            "inst_id": inst_id,
            "best_bid": bids[0][0] if bids else None,
            "best_ask": asks[0][0] if asks else None,
            "bids": bids,
            "asks": asks,
            "ts": row.get("ts"),
        }

    async def order(self, inst_id, cl_ord_id=None, *, ord_id=None):
        reference = {"ordId": ord_id} if ord_id is not None else {"clOrdId": cl_ord_id}
        query = urlencode({"instId": inst_id, **reference})
        try:
            rows = await self._get("/api/v5/trade/order?" + query)
        except OkxError as exc:
            if exc.code == "51603":
                return None
            raise
        return rows[0] if rows else None

    async def positions_history(self, inst_id=None):
        params = {"instType": "SWAP"}
        if inst_id is not None:
            params["instId"] = inst_id
        return await self._get("/api/v5/account/positions-history?" + urlencode(params))

    async def algo_history(
        self,
        inst_id: str,
        *,
        ord_type: str = "oco",
        state: str = "effective",
        algo_cl_ord_id: str | None = None,
        algo_id: str | None = None,
    ):
        params: dict[str, str] = {
            "ordType": ord_type,
            "instType": "SWAP",
            "instId": inst_id,
            "state": state,
        }
        if algo_cl_ord_id is not None:
            params["algoClOrdId"] = algo_cl_ord_id
        if algo_id is not None:
            params["algoId"] = algo_id
        return await self._get("/api/v5/trade/orders-algo-history?" + urlencode(params))

    async def set_leverage(self, inst_id, pos_side=None, lever: int = 1):
        self._assert_writes_allowed()
        if isinstance(lever, bool) or not isinstance(lever, int) or lever < 1:
            raise ValueError("Invalid leverage")
        body = {"instId": inst_id, "lever": str(lever), "mgnMode": "isolated"}
        if pos_side is not None:
            body["posSide"] = pos_side
        return await self._post("/api/v5/account/set-leverage", body)

    async def place_order(
        self,
        inst_id,
        side,
        pos_side,
        size,
        cl_ord_id,
        tp,
        sl,
        *,
        sl_trigger_px_type: str = "last",
        attach_algo_cl_ord_id: str | None = None,
    ):
        self._assert_writes_allowed()
        if sl is None:
            raise ValueError("SL trigger price is required")
        algo: dict[str, str] = {}
        if attach_algo_cl_ord_id is not None:
            algo["attachAlgoClOrdId"] = attach_algo_cl_ord_id
        if tp is not None:
            algo["tpTriggerPx"] = _order_number(tp)
            algo["tpOrdPx"] = "-1"
        algo["slTriggerPx"] = _order_number(sl)
        algo["slOrdPx"] = "-1"
        if tp is not None:
            algo["tpTriggerPxType"] = "last"
        algo["slTriggerPxType"] = sl_trigger_px_type
        body = {
            "instId": inst_id,
            "tdMode": "isolated",
            "side": side,
            "ordType": "market",
            "sz": _order_number(size),
            "clOrdId": cl_ord_id,
            "attachAlgoOrds": [algo],
        }
        if pos_side is not None:
            body["posSide"] = pos_side
        rows = await self._post("/api/v5/trade/order", body)
        if not rows:
            raise OkxUnavailable("OKX 未返回订单确认")
        return rows[0]

    async def place_market_close(
        self,
        inst_id: str,
        side: str,
        pos_side: str | None,
        size: Decimal,
        cl_ord_id: str,
        *,
        reduce_only: bool = False,
    ) -> dict:
        self._assert_writes_allowed()
        body: dict[str, object] = {
            "instId": inst_id,
            "tdMode": "isolated",
            "side": side,
            "ordType": "market",
            "sz": _order_number(size),
            "clOrdId": cl_ord_id,
        }
        if pos_side is not None:
            body["posSide"] = pos_side
        if reduce_only:
            body["reduceOnly"] = True
        rows = await self._post("/api/v5/trade/order", body)
        if not rows:
            raise OkxUnavailable("OKX 未返回平仓订单确认")
        return rows[0]

    async def cancel_order(
        self,
        inst_id: str,
        *,
        cl_ord_id: str | None = None,
        ord_id: str | None = None,
    ) -> dict | None:
        self._assert_writes_allowed()
        body: dict[str, str] = {"instId": inst_id}
        if ord_id is not None:
            body["ordId"] = ord_id
        elif cl_ord_id is not None:
            body["clOrdId"] = cl_ord_id
        else:
            raise ValueError("ord_id or cl_ord_id is required")
        rows = await self._post("/api/v5/trade/cancel-order", body)
        return rows[0] if rows else None

    async def cancel_algos(self, algos: list[dict[str, str]]) -> list[dict]:
        self._assert_writes_allowed()
        if not algos:
            return []
        return await self._post("/api/v5/trade/cancel-algos", algos)

    async def close_position(self, inst_id, pos_side=None):
        self._assert_writes_allowed()
        body = {"instId": inst_id, "mgnMode": "isolated", "autoCxl": True}
        if pos_side is not None:
            body["posSide"] = pos_side
        rows = await self._post("/api/v5/trade/close-position", body)
        if not rows:
            raise OkxUnavailable("OKX 未返回平仓确认")
        return rows[0]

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

"""Normalize OKX responses for the shared exchange account API."""

import math

from backend.exchange.contracts import AccountBalance, AccountConfig
from backend.exchange.key_store import Credentials
from backend.exchange.okx_client import V8_WRITE_ENDPOINTS, OkxClient
from backend.exchange.okx_keys import OkxKeys


def _string(value) -> str | None:
    return (value.strip() or None) if isinstance(value, str) else None


def _number(value) -> float | None:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _fields(row, *, strings, numbers):
    return {
        **{key: _string(row.get(source)) for key, source in strings.items()},
        **{key: _number(row.get(source)) for key, source in numbers.items()},
    }


def _position(row):
    position = _fields(
        row,
        strings={"inst_id": "instId", "side": "posSide", "margin_mode": "mgnMode"},
        numbers={
            "size": "pos",
            "notional_usd": "notionalUsd",
            "avg_px": "avgPx",
            "mark_px": "markPx",
            "upl": "upl",
            "upl_ratio": "uplRatio",
            "lever": "lever",
            "liq_px": "liqPx",
        },
    )
    size = position["size"]
    if size is not None:
        position["size"] = abs(size)
        if position["side"] == "net" and size != 0:
            position["side"] = "long" if size > 0 else "short"
    return position


def _order(row):
    order = _fields(
        row,
        strings={
            "inst_id": "instId",
            "side": "side",
            "pos_side": "posSide",
            "ord_type": "ordType",
            "state": "state",
        },
        numbers={"px": "px", "sz": "sz", "filled": "accFillSz", "created_at": "cTime"},
    )
    order_id = row.get("ordId")
    if isinstance(order_id, str) and order_id.isascii() and order_id.isdigit():
        order["ord_id"] = order_id
        side, pos_side = order["side"], order["pos_side"]
        reduce = row.get("reduceOnly")
        order["entry"] = (
            side in {"buy", "sell"}
            and reduce not in (True, "true")
            and (
                (pos_side == "long" and side == "buy")
                or (pos_side == "short" and side == "sell")
                or (pos_side in (None, "net") and reduce in (False, "false"))
            )
        )
    return order


def _fill(row):
    return _fields(
        row,
        strings={
            "inst_id": "instId",
            "side": "side",
            "pos_side": "posSide",
            "fee_ccy": "feeCcy",
        },
        numbers={"px": "fillPx", "sz": "fillSz", "fee": "fee", "ts": "ts"},
    )


class OkxAdapter(OkxClient):
    async def account_config(self) -> AccountConfig:
        row = await super().account_config()
        return {
            "uid": _string(row.get("uid")),
            "acct_lv": _string(row.get("acctLv")),
            "pos_mode": _string(row.get("posMode")),
            "perm": _string(row.get("perm")),
            "ip": _string(row.get("ip")),
            "label": _string(row.get("label")),
        }

    async def balance(self) -> AccountBalance:
        row = await super().balance()
        details = row.get("details")
        usdt = (
            next(
                (
                    detail
                    for detail in details
                    if isinstance(detail, dict) and detail.get("ccy") == "USDT"
                ),
                {},
            )
            if isinstance(details, list)
            else {}
        )
        return {
            "total_eq": _number(row.get("totalEq")),
            "avail_usdt": _number(usdt.get("availBal")),
            "upl": _number(row.get("upl")),
        }

    async def positions(self) -> list[dict]:
        return [_position(row) for row in await super().positions()]

    async def pending_orders(self) -> list[dict]:
        return [_order(row) for row in await super().pending_orders()]

    async def raw_pending_orders(self) -> list[dict]:
        return await super().pending_orders()

    async def fills(self, days: int = 7) -> list[dict]:
        return [_fill(row) for row in await super().fills(days)]


def create_okx_client(settings, keys: Credentials, env: str = "live") -> OkxAdapter:
    if env != "live":
        raise ValueError("Invalid OKX environment")
    return OkxAdapter(settings.okx_rest_url, OkxKeys(**keys), env)


def create_v8_okx_client(settings, keys: Credentials, *, transport=None) -> OkxAdapter:
    """Build a live-write OkxAdapter exclusively for the V8 order service."""
    client = OkxAdapter(
        settings.okx_rest_url,
        OkxKeys(**keys),
        "live",
        transport=transport,
        allow_live_writes=True,
        venue="okx",
    )
    client._write_endpoints = V8_WRITE_ENDPOINTS
    return client

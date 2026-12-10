"""Authenticated, read-only access to the OKX demo account."""

import asyncio
import math
from datetime import UTC, datetime
from time import monotonic

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from backend.api.auth import current_user
from backend.exchange.okx_client import OkxClient, OkxError, OkxUnavailable
from backend.exchange.okx_keys import OkxEnv, OkxKeys, OkxKeyStore, SavedOkxKeys

router = APIRouter(prefix="/exchange/okx", dependencies=[Depends(current_user)])
_LIVE_DISABLED = "实盘密钥在后续步骤开放"
_EMPTY_STATUS = {
    "configured": False,
    "masked_api_key": None,
    "perm": None,
    "ip_bound": None,
    "label": None,
    "saved_at": None,
}


class _AccountCache:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.entries: dict[OkxEnv, tuple[float, dict]] = {}


def _cache(request: Request) -> _AccountCache:
    state = request.app.state
    if not hasattr(state, "okx_account_cache"):
        state.okx_account_cache = _AccountCache()
    return state.okx_account_cache


def _env(value: str) -> OkxEnv:
    if value == "demo" or value == "live":
        return value
    raise HTTPException(422, "请选择模拟盘或实盘")


def _store(request: Request) -> OkxKeyStore:
    return OkxKeyStore(request.app.state.settings.ai_store())


def _client(request: Request, keys: OkxKeys, env: OkxEnv) -> OkxClient:
    return OkxClient(request.app.state.settings.okx_rest_url, keys, env)


@router.get("/keys")
async def key_status(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    store = _store(request)
    demo, live = store.load("demo"), store.load("live")
    return {
        "demo": demo.status() if demo else _EMPTY_STATUS,
        "live": live.status() if live else _EMPTY_STATUS,
    }


@router.put("/keys/{env}")
async def save_keys(env: str, request: Request, response: Response):
    slot = _env(env)
    if slot == "live":
        raise HTTPException(403, _LIVE_DISABLED)
    try:
        keys = OkxKeys.model_validate_json(await request.body())
    except ValidationError:
        raise HTTPException(
            422, "请填写 API Key、Secret Key 和 Passphrase，每项 1–128 个字符"
        ) from None

    try:
        config = await _client(request, keys, slot).account_config()
    except OkxError as exc:
        raise HTTPException(400 if exc.auth_error else 502, str(exc)) from None
    except OkxUnavailable as exc:
        raise HTTPException(502, str(exc)) from None

    perm = _string(config.get("perm"))
    if perm and "withdraw" in perm.lower():
        raise HTTPException(
            400, "这个密钥带提现权限，不能保存。请重新创建只有读取和交易权限的密钥。"
        )
    record = SavedOkxKeys(
        keys=keys,
        perm=perm,
        ip=_string(config.get("ip")),
        label=_string(config.get("label")),
        uid=_string(config.get("uid")),
        saved_at=datetime.now(UTC),
    )
    cache = _cache(request)
    async with cache.lock:
        _store(request).save(slot, record)
        cache.entries.pop(slot, None)
    response.headers["Cache-Control"] = "no-store"
    return record.status()


@router.delete("/keys/{env}", status_code=204)
async def delete_keys(env: str, request: Request):
    slot = _env(env)
    cache = _cache(request)
    async with cache.lock:
        _store(request).delete(slot)
        cache.entries.pop(slot, None)
    return Response(status_code=204)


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
    return _fields(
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


async def _read_account(client: OkxClient, env: OkxEnv):
    reads = {
        "账户配置": client.account_config(),
        "余额": client.balance(),
        "持仓": client.positions(),
        "挂单": client.pending_orders(),
        "成交": client.fills(),
    }
    results = await asyncio.gather(*reads.values(), return_exceptions=True)
    for part, result in zip(reads, results):
        if isinstance(result, (OkxError, OkxUnavailable)):
            raise HTTPException(502, f"{part}读取失败：{result}")
        if isinstance(result, BaseException):
            raise result

    config, balance, positions, orders, fills = results
    uid = _string(config.get("uid"))
    details = balance.get("details")
    usdt = (
        next(
            (
                row
                for row in details
                if isinstance(row, dict) and row.get("ccy") == "USDT"
            ),
            {},
        )
        if isinstance(details, list)
        else {}
    )
    return {
        "env": env,
        "fetched_at": datetime.now(UTC).isoformat(),
        "config": {
            "uid_tail": uid[-4:] if uid else None,
            "acct_lv": _string(config.get("acctLv")),
            "pos_mode": _string(config.get("posMode")),
        },
        "balance": {
            "total_eq": _number(balance.get("totalEq")),
            "avail_usdt": _number(usdt.get("availBal")),
            "upl": _number(balance.get("upl")),
        },
        "positions": [_position(row) for row in positions],
        "orders": [_order(row) for row in orders],
        "fills": [_fill(row) for row in fills],
    }


@router.get("/account")
async def account(request: Request, response: Response, env: str = "demo"):
    slot = _env(env)
    if slot == "live":
        raise HTTPException(403, _LIVE_DISABLED)
    cache = _cache(request)
    async with cache.lock:
        cached = cache.entries.get(slot)
        response.headers["Cache-Control"] = "no-store"
        if cached and monotonic() < cached[0]:
            return cached[1]
        record = _store(request).load(slot)
        if record is None:
            return JSONResponse(
                {"detail": "还没有保存模拟盘密钥"},
                status_code=404,
                headers={"Cache-Control": "no-store"},
            )
        data = await _read_account(_client(request, record.keys, slot), slot)
        cache.entries[slot] = (monotonic() + 10, data)
        return data

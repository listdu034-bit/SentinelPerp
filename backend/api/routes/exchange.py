"""Authenticated exchange connections and read-only account snapshots."""

import asyncio
from collections import defaultdict
from datetime import UTC, datetime
from time import monotonic

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from backend.api.auth import current_user
from backend.exchange.contracts import (
    ExchangeClient,
    ExchangeError,
    ExchangeUnavailable,
)
from backend.exchange.key_store import (
    Credentials,
    ExchangeKeyStore,
    SavedExchangeKeys,
    credentials_json,
)
from backend.exchange.registry import EXCHANGES, ExchangeAdapter

router = APIRouter(prefix="/exchanges", dependencies=[Depends(current_user)])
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
        self.locks: dict[tuple[str, str], asyncio.Lock] = defaultdict(asyncio.Lock)
        self.entries: dict[tuple[str, str], tuple[float, dict]] = {}


def _cache(request: Request) -> _AccountCache:
    state = request.app.state
    if not hasattr(state, "exchange_account_cache"):
        state.exchange_account_cache = _AccountCache()
    return state.exchange_account_cache


def _connection(exchange: str, env: str) -> ExchangeAdapter:
    adapter = EXCHANGES.get(exchange)
    if adapter is None:
        raise HTTPException(404, "不支持这个交易所")
    if not adapter.supported:
        raise HTTPException(400, f"暂未支持 {adapter.name}")
    if env not in adapter.envs:
        raise HTTPException(422, "请选择有效的交易环境")
    return adapter


def _store(request: Request) -> ExchangeKeyStore:
    return ExchangeKeyStore(request.app.state.settings.ai_store())


def _client(
    request: Request, adapter: ExchangeAdapter, keys: Credentials, env: str
) -> ExchangeClient:
    assert adapter.factory is not None
    return adapter.factory(request.app.state.settings, keys, env)


@router.get("")
async def list_exchanges(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    store = _store(request)
    exchanges = []
    for adapter in EXCHANGES.values():
        statuses = {}
        for env in adapter.envs:
            record = store.load(adapter.id, env) if adapter.supported else None
            statuses[env] = (
                record.status(adapter.fields[0].id) if record else _EMPTY_STATUS
            )
        exchanges.append(
            {
                "id": adapter.id,
                "name": adapter.name,
                "supported": adapter.supported,
                "envs": adapter.envs,
                "fields": adapter.fields,
                "status": statuses,
            }
        )
    return exchanges


@router.put("/{exchange}/keys/{env}")
async def save_keys(exchange: str, env: str, request: Request, response: Response):
    adapter = _connection(exchange, env)
    if env == "live":
        raise HTTPException(403, _LIVE_DISABLED)
    try:
        keys = credentials_json.validate_json(await request.body())
    except ValidationError:
        raise HTTPException(422, "请填写密钥表单，每项 1–128 个字符") from None
    if keys.keys() != {field.id for field in adapter.fields}:
        raise HTTPException(422, "请填写交易所要求的所有密钥字段")

    try:
        config = await _client(request, adapter, keys, env).account_config()
    except ExchangeError as exc:
        raise HTTPException(400 if exc.auth_error else 502, str(exc)) from None
    except ExchangeUnavailable as exc:
        raise HTTPException(502, str(exc)) from None

    perm = config["perm"]
    if perm and "withdraw" in perm.lower():
        raise HTTPException(
            400, "这个密钥带提现权限，不能保存。请重新创建只有读取和交易权限的密钥。"
        )
    record = SavedExchangeKeys(
        keys=keys,
        perm=perm,
        ip=config["ip"],
        label=config["label"],
        uid=config["uid"],
        saved_at=datetime.now(UTC),
    )
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot]:
        _store(request).save(exchange, env, record)
        cache.entries.pop(slot, None)
    response.headers["Cache-Control"] = "no-store"
    return record.status(adapter.fields[0].id)


@router.delete("/{exchange}/keys/{env}", status_code=204)
async def delete_keys(exchange: str, env: str, request: Request):
    _connection(exchange, env)
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot]:
        _store(request).delete(exchange, env)
        cache.entries.pop(slot, None)
    return Response(status_code=204)


async def _read_account(client: ExchangeClient, env: str):
    reads = {
        "账户配置": client.account_config(),
        "余额": client.balance(),
        "持仓": client.positions(),
        "挂单": client.pending_orders(),
        "成交": client.fills(),
    }
    results = await asyncio.gather(*reads.values(), return_exceptions=True)
    for part, result in zip(reads, results):
        if isinstance(result, (ExchangeError, ExchangeUnavailable)):
            raise HTTPException(502, f"{part}读取失败：{result}")
        if isinstance(result, BaseException):
            raise result

    config, balance, positions, orders, fills = results
    uid = config["uid"]
    return {
        "env": env,
        "fetched_at": datetime.now(UTC).isoformat(),
        "config": {
            "uid_tail": uid[-4:] if uid else None,
            "acct_lv": config["acct_lv"],
            "pos_mode": config["pos_mode"],
        },
        "balance": balance,
        "positions": positions,
        "orders": orders,
        "fills": fills,
    }


@router.get("/{exchange}/account")
async def account(
    exchange: str, request: Request, response: Response, env: str = "demo"
):
    adapter = _connection(exchange, env)
    if env == "live":
        raise HTTPException(403, _LIVE_DISABLED)
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot]:
        cached = cache.entries.get(slot)
        response.headers["Cache-Control"] = "no-store"
        if cached and monotonic() < cached[0]:
            return cached[1]
        record = _store(request).load(exchange, env)
        if record is None:
            detail = "还没有保存模拟盘密钥" if env == "demo" else "还没有保存密钥"
            return JSONResponse(
                {"detail": detail},
                status_code=404,
                headers={"Cache-Control": "no-store"},
            )
        data = await _read_account(_client(request, adapter, record.keys, env), env)
        cache.entries[slot] = (monotonic() + 10, data)
        return data

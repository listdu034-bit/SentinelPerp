"""Authenticated exchange connections and read-only account snapshots."""

import asyncio
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import Annotated
from uuid import UUID

from asyncpg import LockNotAvailableError, PostgresError
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from backend.api.auth import current_user
from backend.api.dependencies import get_db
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
from backend.trading.executor import (
    ACTIVE,
    LOCK,
    SETTINGS,
    SLOT,
    TODAY_PNL,
    day_start,
    matches_position,
)
from backend.trading.manual import ManualTrading
from backend.trading.manual_models import (
    Action,
    Env,
    ManualModel,
    ManualSettings,
    Symbol,
)
from backend.trading.manual_orders import ManualRejected

router = APIRouter(prefix="/exchanges", dependencies=[Depends(current_user)])
# Consensus scans use feature_hourly. Use a recent window so a late hourly
# feature row doesn't drop a tracked contract from the comparison.
_TRACKED_CONTRACTS = """
    SELECT DISTINCT f.symbol
    FROM feature_hourly f
    WHERE f.hour >= $1 AND f.hour < $2
      AND NOT EXISTS (
          SELECT 1 FROM collection_modes m
          WHERE m.symbol = f.symbol AND m.mode IN ('reference', 'candles_only')
            AND m.valid_from <= $2 AND (m.valid_to IS NULL OR $2 < m.valid_to)
      )
"""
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
        self.contract_locks: dict[tuple[str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        self.entries: dict[tuple[str, str], tuple[float, dict]] = {}
        self.contracts: dict[tuple[str, str], tuple[float, dict]] = {}

    def invalidate(self, slot: tuple[str, str]):
        self.entries.pop(slot, None)
        self.contracts.pop(slot, None)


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
    if env == "live":
        if not perm:
            raise HTTPException(400, "读不到这个密钥的权限，无法确认安全，未保存。")
        if not config["ip"]:
            raise HTTPException(
                400, "实盘密钥必须绑定服务器 IP 162.35.36.135，请在 OKX 绑定后重试。"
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
    async with cache.locks[slot], cache.contract_locks[slot]:
        _store(request).save(exchange, env, record)
        cache.invalidate(slot)
    response.headers["Cache-Control"] = "no-store"
    return record.status(adapter.fields[0].id)


@router.delete("/{exchange}/keys/{env}", status_code=204)
async def delete_keys(exchange: str, env: str, request: Request):
    _connection(exchange, env)
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot], cache.contract_locks[slot]:
        _store(request).delete(exchange, env)
        cache.invalidate(slot)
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
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot]:
        cached = cache.entries.get(slot)
        response.headers["Cache-Control"] = "no-store"
        if cached and monotonic() < cached[0]:
            return cached[1]
        record = _store(request).load(exchange, env)
        if record is None:
            return _missing_keys(env)
        data = await _read_account(_client(request, adapter, record.keys, env), env)
        cache.entries[slot] = (monotonic() + 10, data)
        return data


def _missing_keys(env: str):
    label = {"demo": "模拟盘", "live": "实盘"}.get(env, "")
    return JSONResponse(
        {"detail": f"还没有保存{label}密钥"},
        status_code=404,
        headers={"Cache-Control": "no-store"},
    )


@router.get("/{exchange}/contracts")
async def contracts(
    exchange: str, request: Request, response: Response, env: str = "demo"
):
    adapter = _connection(exchange, env)
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.contract_locks[slot]:
        response.headers["Cache-Control"] = "no-store"
        cached = cache.contracts.get(slot)
        if cached and monotonic() < cached[0]:
            return cached[1]
        record = _store(request).load(exchange, env)
        if record is None:
            return _missing_keys(env)
        try:
            client = _client(request, adapter, record.keys, env)
            instruments = await client.account_instruments()
        except (ExchangeError, ExchangeUnavailable) as exc:
            raise HTTPException(502, f"可交易合约读取失败：{exc}") from None

        now = datetime.now(UTC)
        pool = request.app.state.database.pool
        if pool is None:
            raise HTTPException(502, "暂时读不到已追踪的合约")
        try:
            async with pool.acquire(timeout=2) as db:
                symbols = await db.fetch(
                    _TRACKED_CONTRACTS, now - timedelta(days=1), now, timeout=2
                )
        except (PostgresError, TimeoutError):
            raise HTTPException(502, "暂时读不到已追踪的合约") from None
        tracked = {row["symbol"] for row in symbols}
        available = {
            row["instId"]
            for row in instruments
            if row.get("state") == "live" and isinstance(row.get("instId"), str)
        }
        missing = sorted(tracked - available)
        data = {
            "env": env,
            "fetched_at": datetime.now(UTC).isoformat(),
            "tracked": len(tracked),
            "tradable": len(tracked) - len(missing),
            "missing": missing,
        }
        cache.contracts[slot] = (monotonic() + 3600, data)
        return data


def _bot_connection(exchange: str, env: str = "demo"):
    adapter = _connection(exchange, env)
    if adapter.id != "okx":
        raise HTTPException(400, f"暂未支持 {adapter.name}")
    if env == "live":
        raise HTTPException(403, "实盘交易在后续步骤开放")
    return adapter


BotConnection = Annotated[ExchangeAdapter, Depends(_bot_connection)]
DB = Annotated[object, Depends(get_db)]


class BotSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: Annotated[bool, Field(strict=True)] = False
    pct: Decimal = Field(default=Decimal("0.10"), gt=0, le=Decimal("0.25"))
    max_positions: int = Field(default=5, strict=True, ge=1, le=10)
    daily_loss_pct: Decimal = Field(default=Decimal("0.03"), gt=0, le=Decimal("0.2"))


@router.get("/{exchange}/bot")
async def bot_status(
    adapter: BotConnection, db: DB, request: Request, response: Response
):
    response.headers["Cache-Control"] = "no-store"
    now = datetime.now(UTC)
    stored = await db.fetchrow(SETTINGS)
    active = await db.fetch(ACTIVE)
    saved = _store(request).load(adapter.id, "demo")
    non_bot = []
    if saved:
        try:
            positions = await _client(request, adapter, saved.keys, "demo").positions()
            non_bot = [
                position
                for position in positions
                if position["size"]
                and not any(
                    trade["account_uid"] in (None, saved.uid)
                    and matches_position(trade, position)
                    for trade in active
                )
            ]
        except (ExchangeError, ExchangeUnavailable):
            non_bot = None
    reason = stored["stopped_reason"] if stored else None
    if reason == "daily_stop" and stored["stopped_day"] != now.date():
        reason = None
    return {
        **(dict(stored) if stored else BotSettings().model_dump()),
        "paused": not request.app.state.settings.legacy_library_enabled,
        "stopped_reason": reason,
        "last_run": stored["last_run"] if stored else None,
        "open_count": sum(trade["status"] == "open" for trade in active),
        "today_pnl": await db.fetchval(TODAY_PNL, day_start(now)),
        "non_bot_positions": non_bot,
    }


@router.put("/{exchange}/bot")
async def save_bot_settings(
    adapter: BotConnection, db: DB, settings: BotSettings, request: Request
):
    if settings.enabled and not request.app.state.settings.legacy_library_enabled:
        return JSONResponse(
            {"detail": "模拟盘机器人已暂停：等待新的信号来源"}, status_code=409
        )
    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LOCK)
        row = await db.fetchrow(
            """INSERT INTO trade_bot_settings AS s
                    (exchange, env, enabled, pct, max_positions, daily_loss_pct)
                VALUES ('okx', 'demo', $1, $2, $3, $4)
                ON CONFLICT (exchange, env) DO UPDATE SET enabled = EXCLUDED.enabled,
                    pct = EXCLUDED.pct, max_positions = EXCLUDED.max_positions,
                    daily_loss_pct = EXCLUDED.daily_loss_pct,
                    stopped_reason = CASE
                        WHEN EXCLUDED.enabled AND s.stopped_day =
                            (now() AT TIME ZONE 'UTC')::date THEN 'daily_stop'
                        WHEN EXCLUDED.enabled AND s.stopped_reason = 'manual' THEN NULL
                        ELSE s.stopped_reason END, updated_at = now()
                RETURNING enabled, pct, max_positions, daily_loss_pct, stopped_reason
            """,
            settings.enabled,
            settings.pct,
            settings.max_positions,
            settings.daily_loss_pct,
        )
    return dict(row)


@router.post("/{exchange}/bot/stop")
async def stop_bot(adapter: BotConnection, db: DB):
    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LOCK)
        await db.execute(
            """INSERT INTO trade_bot_settings (exchange, env, enabled, stopped_reason)
               VALUES ('okx', 'demo', FALSE, 'manual')
               ON CONFLICT (exchange, env) DO UPDATE SET enabled = FALSE,
                   stopped_reason = 'manual', updated_at = now()"""
        )
    return {"enabled": False, "stopped_reason": "manual"}


@router.get("/{exchange}/bot/trades")
async def bot_trades(
    adapter: BotConnection,
    db: DB,
    request: Request,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
):
    return {
        **await read_bot_trades(db, limit),
        "paused": not request.app.state.settings.legacy_library_enabled,
    }


BOT_SIGNAL_JOIN = """LEFT JOIN consensus_signals s
    ON s.condition_id = t.condition_id AND s.symbol = t.symbol
    AND s.hour = t.signal_hour"""


async def read_bot_trades(db, limit, *, newest=False):
    order = (
        "coalesce(t.closed_at, t.opened_at, t.created_at)"
        if newest
        else "t.signal_hour"
    )
    rows = await db.fetch(
        f"""SELECT t.id, t.signal_hour, t.symbol, t.condition_id, t.side, t.status,
                  t.skip_reason,
                  t.size, t.ct_val, t.ref_px, t.entry_px, t.tp_px, t.sl_px, t.opened_at,
                  t.exit_px, t.closed_at, t.exit_reason, t.pnl_usdt, t.fee_usdt,
                  t.trigger_kind, t.trigger_px, t.funding_usdt,
                  t.real_kind, t.real_px, t.real_at, t.real_ret,
                  s.trade_kind AS sig_trade_kind, s.trade_ret AS sig_trade_ret,
                  t.error, t.created_at, t.updated_at, t.cl_ord_id,
                  c.name AS condition_name, (c.stats->>'ev')::float8 AS ev,
                  (c.stats->>'tp_rate')::float8 AS tp_rate,
                  t.pnl_usdt / nullif(t.size * t.ct_val * t.ref_px, 0) AS return_pct
           FROM trade_bot_trades t
           LEFT JOIN consensus_conditions c ON c.id = t.condition_id
           {BOT_SIGNAL_JOIN}
           WHERE t.exchange = 'okx' AND t.env = 'demo'
           ORDER BY {order} DESC, t.id DESC LIMIT $1""",
        limit,
    )
    summary = await db.fetchrow(
        f"""SELECT count(*) AS n, avg((pnl_usdt > 0)::int) AS win_rate,
                   avg(pnl_usdt / nullif(size * ct_val * ref_px, 0)) AS avg_return,
                   coalesce(sum(pnl_usdt), 0) AS total_pnl,
                   count(*) FILTER (WHERE exit_reason = 'tp') AS tp,
                   count(*) FILTER (WHERE exit_reason = 'sl') AS sl,
                   count(*) FILTER (WHERE exit_reason = 'time') AS time
            FROM trade_bot_trades WHERE {SLOT} AND status = 'closed'"""
    )
    comparisons = await db.fetch(
        f"""SELECT comparison, count(kind) AS n,
                  avg(ret) FILTER (WHERE kind IS NOT NULL) AS avg_ret,
                  count(*) FILTER (WHERE kind = 'tp') AS tp,
                  count(*) FILTER (WHERE kind = 'sl') AS sl,
                  count(*) FILTER (WHERE kind = 'time') AS time
           FROM (VALUES ('real'), ('signals')) AS groups(comparison)
           LEFT JOIN (
               SELECT result.*
               FROM trade_bot_trades t
               {BOT_SIGNAL_JOIN}
               CROSS JOIN LATERAL (VALUES ('real', t.real_kind, t.real_ret),
                                          ('signals', s.trade_kind, s.trade_ret))
                   AS result(source, kind, ret)
               WHERE t.exchange = 'okx' AND t.env = 'demo'
           ) AS outcomes ON source = comparison
           GROUP BY comparison"""
    )
    totals = dict(summary)
    for row in comparisons:
        block = dict(row)
        totals[block.pop("comparison")] = block
    return {"trades": [dict(row) for row in rows], "summary": totals}


async def _manual_service(
    exchange: str, env: Env, db: DB, request: Request, response: Response
):
    _connection(exchange, env)
    if exchange != "okx":
        raise HTTPException(400, "暂未支持此交易所的手动交易")
    response.headers["Cache-Control"] = "no-store"

    async def invalidate_account():
        cache = _cache(request)
        slot = (exchange, env)
        async with cache.locks[slot]:
            cache.entries.pop(slot, None)

    return ManualTrading(db, request.app.state.settings, env, invalidate_account)


ManualService = Annotated[ManualTrading, Depends(_manual_service)]


async def _manual_call(operation):
    try:
        return await operation
    except (TimeoutError, LockNotAvailableError):
        raise HTTPException(409, "上一笔操作还在处理，请稍后查看记录") from None
    except ManualRejected as exc:
        raise HTTPException(400, str(exc)) from None
    except ExchangeError as exc:
        raise HTTPException(400 if exc.auth_error else 502, str(exc)) from None
    except ExchangeUnavailable as exc:
        raise HTTPException(502, str(exc)) from None


class ManualConfirmation(ManualModel):
    id: UUID


@router.get("/{exchange}/manual/settings")
async def manual_settings(service: ManualService):
    return await service.read_settings()


@router.put("/{exchange}/manual/settings")
async def update_manual_settings(service: ManualService, settings: ManualSettings):
    return await _manual_call(service.save_settings(settings))


@router.post("/{exchange}/manual/stop")
async def manual_stop(service: ManualService):
    return await _manual_call(service.stop())


@router.get("/{exchange}/manual/contract")
async def manual_contract(service: ManualService, symbol: Annotated[Symbol, Query()]):
    return await _manual_call(service.contract(symbol))


@router.post("/{exchange}/manual/preview")
async def manual_preview(service: ManualService, action: Action):
    return await _manual_call(service.preview(action))


@router.post("/{exchange}/manual/confirm")
async def manual_confirm(service: ManualService, confirmation: ManualConfirmation):
    result = await _manual_call(service.confirm(confirmation.id))
    if result is None:
        raise HTTPException(404, "找不到此交易环境的订单预览")
    return result


@router.get("/{exchange}/manual/actions")
async def manual_actions(
    service: ManualService, limit: Annotated[int, Query(ge=1, le=100)] = 30
):
    return await service.actions(limit)


@router.get("/{exchange}/manual/tpsl")
async def manual_tpsl(service: ManualService):
    return await _manual_call(service.tpsl())

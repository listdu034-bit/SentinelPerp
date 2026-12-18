"""Authenticated exchange connections and read-only account snapshots."""

import asyncio
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import Annotated, Literal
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
from backend.opportunities.chooser import LATEST_DECISION_SQL, read_jev_scoreboard
from backend.opportunities.exit_signals import (
    evaluate_live_exit_signals,
    exit_signal_label,
    pick_highest_priority_exit,
)
from backend.trading.executor import (
    ACTIVE,
    ACTIVE_AUTO,
    DEFAULT_ORDER_SOURCE,
    JEV_MAX_POSITIONS,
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
                400, "实盘密钥必须绑定服务器出口 IP，请在 OKX 绑定后重试。"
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


class JevBotSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: Annotated[bool, Field(strict=True)] = False
    order_source: Literal["rule_top2", "jev"] = DEFAULT_ORDER_SOURCE
    pct: Decimal = Field(default=Decimal("0.10"), gt=0, le=Decimal("0.25"))
    max_positions: int = Field(default=2, strict=True, ge=1, le=2)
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


JEV_CLOSED_TRADES_SQL = f"""
SELECT id, symbol, side, status, size, ct_val, ref_px, entry_px, tp_px, sl_px,
       opened_at, exit_px, closed_at, exit_reason, exit_signal, exit_signal_at,
       pnl_usdt, fee_usdt, funding_usdt, real_kind, real_px, real_at, real_ret,
       source, decision_id, pnl_usdt / nullif(size * ct_val * ref_px, 0) AS return_pct
FROM trade_bot_trades
WHERE {SLOT} AND source IN ('jev', 'rule_top2') AND status = 'closed'
ORDER BY closed_at DESC, id DESC
LIMIT 5
"""

DEMO_BOT_LABEL = "模拟盘联调（策略未验证）"
DEMO_BOT_EXITS_NOTE = (
    "多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈"
)

JEV_LIVE_PRICES_SQL = """
SELECT DISTINCT ON (symbol) symbol, price_close AS price
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND price_close > 0 AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""


def _float_or_none(value):
    return float(value) if value is not None else None


@router.get("/{exchange}/bot/jev")
async def jev_bot_status(
    adapter: BotConnection, db: DB, request: Request, response: Response
):
    """Demo-only Jev bot status, 2 active positions, last 5 closed trades & scores."""
    response.headers["Cache-Control"] = "no-store"
    now = datetime.now(UTC)
    stored = await db.fetchrow(SETTINGS)
    active = await db.fetch(ACTIVE_AUTO)
    closed = await db.fetch(JEV_CLOSED_TRADES_SQL)
    latest_dec = await db.fetchrow(LATEST_DECISION_SQL)
    scoreboard = await read_jev_scoreboard(db)

    jev_cfg = request.app.state.settings.jev_config()
    key_configured = jev_cfg is not None
    saved = _store(request).load(adapter.id, "demo")
    demo_key_configured = saved is not None

    demo_pos_map: dict[tuple[str, str], dict] = {}
    if saved and active:
        try:
            for pos in await _client(request, adapter, saved.keys, "demo").positions():
                if pos["size"] and pos.get("margin_mode") == "isolated":
                    demo_pos_map[(pos["inst_id"], pos["side"])] = pos
        except (ExchangeError, ExchangeUnavailable):
            pass

    live_prices: dict[str, float] = {}
    live_exits = {}
    if active:
        syms = sorted({t["symbol"] for t in active})
        for row in await db.fetch(JEV_LIVE_PRICES_SQL, syms, now - timedelta(hours=1)):
            live_prices[row["symbol"]] = float(row["price"])
        long_syms = sorted({t["symbol"] for t in active if t["side"] == "long"})
        if long_syms:
            live_exits = await evaluate_live_exit_signals(db, long_syms, now)

    positions_out = []
    for trade in active[:JEV_MAX_POSITIONS]:
        sym = trade["symbol"]
        side = trade["side"]
        entry_px = _float_or_none(trade["entry_px"] or trade["ref_px"])
        cur_px = live_prices.get(sym)
        real_ret = None
        if entry_px and cur_px and entry_px > 0:
            sign = 1.0 if side == "long" else -1.0
            real_ret = sign * (cur_px / entry_px - 1.0)
        ex_pos = demo_pos_map.get((sym, side))
        demo_pnl = _float_or_none(ex_pos.get("upl")) if ex_pos else None
        demo_ret = _float_or_none(ex_pos.get("upl_ratio")) if ex_pos else None
        opened_at = trade["opened_at"] or trade["created_at"]
        held_min = (
            max(0, int((now - opened_at).total_seconds() // 60)) if opened_at else 0
        )
        exit_state = live_exits.get(sym) if side == "long" else None
        trig = (
            pick_highest_priority_exit(exit_state.triggers, after=opened_at)
            if exit_state and opened_at
            else None
        )
        trade_map = dict(trade)
        recorded_sig = trade_map.get("exit_signal")
        if recorded_sig:
            exit_status = "triggered"
            exit_sig = recorded_sig
            exit_sig_label = exit_signal_label(recorded_sig)
        elif trig is not None:
            exit_status = "triggered"
            exit_sig = trig.signal
            exit_sig_label = trig.label
        elif exit_state and exit_state.t3_platform_warning:
            exit_status = "warning"
            exit_sig = "t3_platform"
            exit_sig_label = exit_signal_label("t3_platform")
        else:
            exit_status = "none"
            exit_sig = None
            exit_sig_label = None

        positions_out.append(
            {
                "id": int(trade["id"]),
                "symbol": sym,
                "direction": side,
                "status": trade["status"],
                "entry_time": opened_at.isoformat() if opened_at else None,
                "entry_price": entry_px,
                "current_price": cur_px,
                "size": _float_or_none(trade["size"]),
                "tp_price": _float_or_none(trade["tp_px"]),
                "sl_price": _float_or_none(trade["sl_px"]),
                "real_ret": real_ret,
                "demo_pnl_usdt": demo_pnl,
                "demo_ret": demo_ret,
                "held_minutes": held_min,
                "source": trade_map.get("source") or "jev",
                "decision_id": trade["decision_id"],
                "exit_status": exit_status,
                "exit_signal": exit_sig,
                "exit_signal_label": exit_sig_label,
            }
        )

    closed_out = [
        {
            "id": int(r["id"]),
            "symbol": r["symbol"],
            "direction": r["side"],
            "entry_time": r["opened_at"].isoformat() if r["opened_at"] else None,
            "closed_at": r["closed_at"].isoformat() if r["closed_at"] else None,
            "entry_price": _float_or_none(r["entry_px"] or r["ref_px"]),
            "exit_price": _float_or_none(r["exit_px"]),
            "exit_reason": r["exit_reason"],
            "exit_signal": dict(r).get("exit_signal"),
            "exit_signal_label": exit_signal_label(dict(r).get("exit_signal")),
            "real_ret": _float_or_none(r["real_ret"]),
            "real_kind": r["real_kind"],
            "demo_pnl_usdt": _float_or_none(r["pnl_usdt"]),
            "demo_ret": _float_or_none(r["return_pct"]),
        }
        for r in closed
    ]

    stored_map = dict(stored) if stored else {}
    enabled = bool(stored_map.get("jev_enabled"))
    order_source = stored_map.get("order_source") or DEFAULT_ORDER_SOURCE
    max_positions = min(
        JEV_MAX_POSITIONS,
        int(stored_map.get("jev_max_positions") or JEV_MAX_POSITIONS),
    )
    reason = stored_map.get("stopped_reason")
    if reason == "daily_stop" and stored_map.get("stopped_day") != now.date():
        reason = None

    if positions_out:
        empty_reason = None
    elif order_source == "jev" and not key_configured:
        empty_reason = "no_jev_key"
    elif not enabled:
        empty_reason = "bot_disabled"
    else:
        empty_reason = "below_threshold"

    last_run = (
        stored_map["last_run"].isoformat() if stored_map.get("last_run") else None
    )
    today_pnl = _float_or_none(await db.fetchval(TODAY_PNL, day_start(now))) or 0.0
    last_dec_at = (
        latest_dec["decided_at"].isoformat()
        if latest_dec and latest_dec["decided_at"]
        else None
    )

    return {
        "enabled": enabled,
        "order_source": order_source,
        "label": DEMO_BOT_LABEL,
        "exits_note": DEMO_BOT_EXITS_NOTE,
        "env": "demo",
        "pct": _float_or_none(stored_map.get("pct"))
        if stored_map.get("pct") is not None
        else 0.10,
        "max_positions": max_positions,
        "daily_loss_pct": _float_or_none(stored_map.get("daily_loss_pct"))
        if stored_map.get("daily_loss_pct") is not None
        else 0.03,
        "stopped_reason": reason,
        "last_run": last_run,
        "open_count": len(positions_out),
        "today_pnl": today_pnl,
        "key_configured": key_configured,
        "demo_key_configured": demo_key_configured,
        "empty_reason": empty_reason,
        "last_decision_status": latest_dec["status"] if latest_dec else None,
        "last_decision_at": last_dec_at,
        "positions": positions_out,
        "closed_trades": closed_out,
        "scoreboard": scoreboard.model_dump(),
    }


@router.put("/{exchange}/bot/jev")
async def save_jev_bot_settings(
    adapter: BotConnection, db: DB, settings: JevBotSettings, response: Response
):
    response.headers["Cache-Control"] = "no-store"
    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LOCK)
        row = await db.fetchrow(
            """INSERT INTO trade_bot_settings AS s
                    (exchange, env, jev_enabled, order_source, pct,
                     jev_max_positions, daily_loss_pct)
                VALUES ('okx', 'demo', $1, $2, $3, $4, $5)
                ON CONFLICT (exchange, env) DO UPDATE SET
                    jev_enabled = EXCLUDED.jev_enabled,
                    order_source = EXCLUDED.order_source,
                    pct = EXCLUDED.pct,
                    jev_max_positions = EXCLUDED.jev_max_positions,
                    daily_loss_pct = EXCLUDED.daily_loss_pct,
                    stopped_reason = CASE
                        WHEN EXCLUDED.jev_enabled AND s.stopped_day =
                            (now() AT TIME ZONE 'UTC')::date THEN 'daily_stop'
                        WHEN EXCLUDED.jev_enabled AND s.stopped_reason = 'manual'
                            THEN NULL
                        ELSE s.stopped_reason END,
                    updated_at = now()
                RETURNING jev_enabled AS enabled, order_source, pct,
                          jev_max_positions AS max_positions,
                          daily_loss_pct, stopped_reason
            """,
            settings.enabled,
            settings.order_source,
            settings.pct,
            settings.max_positions,
            settings.daily_loss_pct,
        )
    return dict(row)


@router.post("/{exchange}/bot/jev/stop")
async def stop_jev_bot(adapter: BotConnection, db: DB, response: Response):
    response.headers["Cache-Control"] = "no-store"
    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LOCK)
        await db.execute(
            """INSERT INTO trade_bot_settings
                   (exchange, env, jev_enabled, stopped_reason)
               VALUES ('okx', 'demo', FALSE, 'manual')
               ON CONFLICT (exchange, env) DO UPDATE SET jev_enabled = FALSE,
                   stopped_reason = 'manual', updated_at = now()"""
        )
    return {"enabled": False, "stopped_reason": "manual"}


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

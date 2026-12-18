"""Authenticated exchange connections and read-only account snapshots."""

import asyncio
import logging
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
    ACTIVE_AUTO_ENV,
    DEFAULT_ORDER_SOURCE,
    JEV_MAX_POSITIONS,
    LIVE_LOCK,
    LIVE_MAX_NOTIONAL_CEILING,
    LOCK,
    SETTINGS,
    SETTINGS_ENV,
    SLOT,
    TODAY_AUTO_PNL_ENV,
    TODAY_PNL,
    compute_live_auto_unrealized,
    day_start,
    matches_position,
    validate_live_key_config,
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

log = logging.getLogger(__name__)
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


async def _disarm_live_on_key_change(request: Request, exchange: str) -> None:
    if exchange != "okx":
        return
    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)
    if pool is None:
        return
    try:
        async with pool.acquire(timeout=2) as db:
            if not hasattr(db, "transaction") or not hasattr(db, "execute"):
                return
            async with db.transaction():
                await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LIVE_LOCK)
                await db.execute(
                    """UPDATE trade_bot_settings
                       SET jev_enabled = FALSE,
                           disarmed_at = now(),
                           disarm_reason = 'key_changed',
                           updated_at = now()
                       WHERE exchange = 'okx' AND env = 'live'
                         AND jev_enabled = TRUE"""
                )
    except (PostgresError, TimeoutError):
        log.warning("Failed to disarm live auto bot after key change", exc_info=True)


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
        if env == "live":
            await _disarm_live_on_key_change(request, exchange)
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
        if env == "live":
            await _disarm_live_on_key_change(request, exchange)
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
    if env == "live":
        raise HTTPException(403, "实盘交易在后续步骤开放")
    adapter = _connection(exchange, env)
    if adapter.id != "okx":
        raise HTTPException(400, f"暂未支持 {adapter.name}")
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


LIVE_ARM_CONFIRM_PHRASE = "开启实盘自动交易"
LIVE_AUTO_CLOSED_TRADES_SQL = """
SELECT id, symbol, side, status, size, ct_val, ref_px, entry_px, tp_px, sl_px,
       opened_at, exit_px, closed_at, exit_reason, exit_signal, exit_signal_at,
       pnl_usdt, fee_usdt, funding_usdt, source, decision_id,
       pnl_usdt / nullif(size * ct_val * ref_px, 0) AS return_pct
FROM trade_bot_trades
WHERE exchange = 'okx' AND env = 'live'
  AND source IN ('jev', 'rule_top2') AND status = 'closed'
ORDER BY closed_at DESC, id DESC
LIMIT 10
"""


def _live_auto_connection(exchange: str) -> ExchangeAdapter:
    adapter = _connection(exchange, "live")
    if adapter.id != "okx":
        raise HTTPException(400, f"暂未支持 {adapter.name}")
    return adapter


LiveAutoConnection = Annotated[ExchangeAdapter, Depends(_live_auto_connection)]


class LiveAutoSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: Annotated[bool, Field(strict=True)] = False
    allow_long: Annotated[bool, Field(strict=True)] = False
    allow_short: Annotated[bool, Field(strict=True)] = False
    order_source: Literal["rule_top2", "jev"] = DEFAULT_ORDER_SOURCE
    confirm: str | None = None


def _iso_or_none(value) -> str | None:
    return value.isoformat() if value is not None else None


@router.get("/{exchange}/bot/live-auto")
async def live_auto_status(
    adapter: LiveAutoConnection, db: DB, request: Request, response: Response
):
    """Live OKX auto-trading status, active positions, and last 10 closed trades."""
    response.headers["Cache-Control"] = "no-store"
    now = datetime.now(UTC)
    stored = await db.fetchrow(SETTINGS_ENV, "live")
    active = await db.fetch(ACTIVE_AUTO_ENV, "live")
    closed = await db.fetch(LIVE_AUTO_CLOSED_TRADES_SQL)
    today_realized = (
        _float_or_none(await db.fetchval(TODAY_AUTO_PNL_ENV, day_start(now), "live"))
        or 0.0
    )

    saved = _store(request).load(adapter.id, "live")
    key_configured = saved is not None
    jev_key_configured = request.app.state.settings.jev_config() is not None

    live_pos_map: dict[tuple[str, str], dict] = {}
    unrealized_pnl: float | None = 0.0 if not active else None
    if saved and active:
        try:
            raw_positions = await _client(
                request, adapter, saved.keys, "live"
            ).positions()
            open_pos = [p for p in raw_positions if p["size"]]
            for pos in open_pos:
                if pos.get("margin_mode") == "isolated":
                    live_pos_map[(pos["inst_id"], pos["side"])] = pos
            unrealized_pnl = float(compute_live_auto_unrealized(active, open_pos))
        except (ExchangeError, ExchangeUnavailable):
            unrealized_pnl = None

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
        ex_pos = live_pos_map.get((sym, side))
        upl_usdt = _float_or_none(ex_pos.get("upl")) if ex_pos else None
        upl_ratio = _float_or_none(ex_pos.get("upl_ratio")) if ex_pos else None
        opened_at = trade["opened_at"] or trade["created_at"]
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
                "side": side,
                "status": trade["status"],
                "entry_time": _iso_or_none(opened_at),
                "entry_px": entry_px,
                "current_px": cur_px,
                "size": _float_or_none(trade["size"]),
                "sl_px": _float_or_none(trade["sl_px"]),
                "pnl_usdt": upl_usdt,
                "return_pct": upl_ratio,
                "source": trade_map.get("source") or DEFAULT_ORDER_SOURCE,
                "exit_status": exit_status,
                "exit_signal": exit_sig,
                "exit_signal_label": exit_sig_label,
            }
        )

    closed_out = [
        {
            "id": int(r["id"]),
            "symbol": r["symbol"],
            "side": r["side"],
            "entry_time": _iso_or_none(r["opened_at"]),
            "closed_at": _iso_or_none(r["closed_at"]),
            "entry_px": _float_or_none(r["entry_px"] or r["ref_px"]),
            "exit_px": _float_or_none(r["exit_px"]),
            "sl_px": _float_or_none(r["sl_px"]),
            "exit_reason": r["exit_reason"],
            "exit_signal": dict(r).get("exit_signal"),
            "exit_signal_label": exit_signal_label(dict(r).get("exit_signal")),
            "pnl_usdt": _float_or_none(r["pnl_usdt"]),
            "return_pct": _float_or_none(r["return_pct"]),
            "source": dict(r).get("source") or DEFAULT_ORDER_SOURCE,
        }
        for r in closed
    ]

    stored_map = dict(stored) if stored else {}
    order_source = stored_map.get("order_source") or DEFAULT_ORDER_SOURCE
    max_positions = min(
        JEV_MAX_POSITIONS,
        int(stored_map.get("jev_max_positions") or JEV_MAX_POSITIONS),
    )
    pct_val = _float_or_none(stored_map.get("pct"))
    cap_val = _float_or_none(stored_map.get("max_notional_usdt"))
    daily_val = _float_or_none(stored_map.get("daily_loss_pct"))
    return {
        "armed": bool(stored_map.get("jev_enabled")),
        "allow_long": bool(stored_map.get("allow_long")),
        "allow_short": bool(stored_map.get("allow_short")),
        "order_source": order_source,
        "pct": pct_val if pct_val is not None else 0.05,
        "max_notional_usdt": cap_val if cap_val is not None else 100.0,
        "max_positions": max_positions,
        "daily_loss_pct": daily_val if daily_val is not None else 0.03,
        "consecutive_errors": int(stored_map.get("consecutive_errors") or 0),
        "disarm_reason": stored_map.get("disarm_reason"),
        "armed_at": _iso_or_none(stored_map.get("armed_at")),
        "disarmed_at": _iso_or_none(stored_map.get("disarmed_at")),
        "last_run": _iso_or_none(stored_map.get("last_run")),
        "key_configured": key_configured,
        "jev_key_configured": jev_key_configured,
        "open_count": len(positions_out),
        "today_realized": today_realized,
        "unrealized_pnl": unrealized_pnl,
        "positions": positions_out,
        "closed_trades": closed_out,
    }


@router.put("/{exchange}/bot/live-auto")
async def save_live_auto_settings(
    adapter: LiveAutoConnection,
    db: DB,
    settings: LiveAutoSettings,
    request: Request,
    response: Response,
):
    response.headers["Cache-Control"] = "no-store"
    now = datetime.now(UTC)
    existing = await db.fetchrow(SETTINGS_ENV, "live")
    existing_map = dict(existing) if existing else {}
    currently_armed = bool(existing_map.get("jev_enabled"))

    if settings.enabled:
        if not settings.allow_long and not settings.allow_short:
            raise HTTPException(400, "请至少开启做多或做空中的一个方向")
        if (
            settings.order_source == "jev"
            and request.app.state.settings.jev_config() is None
        ):
            raise HTTPException(400, "请先配置 Jev API Key，或选择规则前 2 来源")
        if not currently_armed:
            if settings.confirm != LIVE_ARM_CONFIRM_PHRASE:
                raise HTTPException(400, f"请输入确认口令：{LIVE_ARM_CONFIRM_PHRASE}")
        else:
            prev_long = bool(existing_map.get("allow_long"))
            prev_short = bool(existing_map.get("allow_short"))
            prev_src = existing_map.get("order_source") or DEFAULT_ORDER_SOURCE
            enabling_new_side = (settings.allow_long and not prev_long) or (
                settings.allow_short and not prev_short
            )
            changing_source = settings.order_source != prev_src
            if (
                enabling_new_side or changing_source
            ) and settings.confirm != LIVE_ARM_CONFIRM_PHRASE:
                raise HTTPException(
                    400, "运行中新增方向或切换来源需先停止或重新输入确认口令"
                )

        # Run OKX key and daily-stop checks strictly outside any DB transaction.
        saved = _store(request).load(adapter.id, "live")
        if saved is None:
            raise HTTPException(400, "请先保存实盘 OKX 密钥")
        client = _client(request, adapter, saved.keys, "live")
        try:
            config = await client.account_config()
        except ExchangeError as exc:
            raise HTTPException(400 if exc.auth_error else 502, str(exc)) from None
        except ExchangeUnavailable as exc:
            raise HTTPException(502, str(exc)) from None
        key_err = validate_live_key_config(saved, config)
        if key_err is not None:
            raise HTTPException(400, key_err)

        if not currently_armed:
            active = await db.fetch(ACTIVE_AUTO_ENV, "live")
            try:
                balance = await client.balance()
                raw_eq = balance.get("total_eq")
                equity = Decimal(str(raw_eq)) if raw_eq is not None else None
                if equity is None or equity <= 0:
                    raise HTTPException(502, "OKX 未返回有效账户权益")
                unrealized = Decimal("0")
                if active:
                    raw_pos = await client.positions()
                    open_pos = [p for p in raw_pos if p["size"]]
                    unrealized = compute_live_auto_unrealized(active, open_pos)
            except HTTPException:
                raise
            except (ExchangeError, ExchangeUnavailable) as exc:
                raise HTTPException(502, f"实盘账户余额或持仓读取失败：{exc}") from None
            realized = Decimal(
                str(await db.fetchval(TODAY_AUTO_PNL_ENV, day_start(now), "live") or 0)
            )
            raw_daily = existing_map.get("daily_loss_pct")
            daily_pct = (
                Decimal(str(raw_daily)) if raw_daily is not None else Decimal("0.03")
            )
            if realized + unrealized <= -daily_pct * equity:
                raise HTTPException(
                    400,
                    "今日实盘自动交易亏损（含浮亏）已触及日内止损上限，"
                    "今日暂不可重新开启",
                )

    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LIVE_LOCK)
        row = await db.fetchrow(
            """INSERT INTO trade_bot_settings AS s (
                   exchange, env, enabled, jev_enabled, pct, max_positions,
                   jev_max_positions, daily_loss_pct, order_source,
                   allow_long, allow_short, max_notional_usdt,
                   consecutive_errors, armed_at, disarmed_at, disarm_reason
               )
               VALUES (
                   'okx', 'live', FALSE, $1, 0.05, 2,
                   2, 0.03, $4,
                   $2, $3, $5,
                   0,
                   CASE WHEN $1 THEN now() ELSE NULL END,
                   NULL,
                   NULL
               )
               ON CONFLICT (exchange, env) DO UPDATE SET
                   jev_enabled = EXCLUDED.jev_enabled,
                   allow_long = EXCLUDED.allow_long,
                   allow_short = EXCLUDED.allow_short,
                   order_source = EXCLUDED.order_source,
                   armed_at = CASE
                       WHEN EXCLUDED.jev_enabled AND NOT s.jev_enabled THEN now()
                       ELSE s.armed_at END,
                   disarmed_at = CASE
                       WHEN NOT EXCLUDED.jev_enabled AND s.jev_enabled THEN now()
                       ELSE s.disarmed_at END,
                   disarm_reason = CASE
                       WHEN EXCLUDED.jev_enabled AND NOT s.jev_enabled THEN NULL
                       WHEN NOT EXCLUDED.jev_enabled AND s.jev_enabled THEN 'user_stop'
                       ELSE s.disarm_reason END,
                   consecutive_errors = CASE
                       WHEN EXCLUDED.jev_enabled AND NOT s.jev_enabled THEN 0
                       ELSE s.consecutive_errors END,
                   updated_at = now()
               RETURNING jev_enabled AS armed, allow_long, allow_short, order_source,
                         pct, max_notional_usdt, jev_max_positions AS max_positions,
                         daily_loss_pct, consecutive_errors, disarm_reason,
                         armed_at, disarmed_at""",
            settings.enabled,
            settings.allow_long,
            settings.allow_short,
            settings.order_source,
            LIVE_MAX_NOTIONAL_CEILING,
        )
    out = dict(row)
    out["pct"] = _float_or_none(out.get("pct"))
    out["max_notional_usdt"] = _float_or_none(out.get("max_notional_usdt"))
    out["daily_loss_pct"] = _float_or_none(out.get("daily_loss_pct"))
    out["armed_at"] = _iso_or_none(out.get("armed_at"))
    out["disarmed_at"] = _iso_or_none(out.get("disarmed_at"))
    return out


@router.post("/{exchange}/bot/live-auto/stop")
async def stop_live_auto(adapter: LiveAutoConnection, db: DB, response: Response):
    response.headers["Cache-Control"] = "no-store"
    async with db.transaction():
        await db.fetchval("SELECT pg_advisory_xact_lock($1::bigint)", LIVE_LOCK)
        await db.execute(
            """INSERT INTO trade_bot_settings (
                   exchange, env, enabled, jev_enabled, pct, max_positions,
                   jev_max_positions, daily_loss_pct, order_source,
                   allow_long, allow_short, max_notional_usdt,
                   disarmed_at, disarm_reason
               )
               VALUES (
                   'okx', 'live', FALSE, FALSE, 0.05, 2,
                   2, 0.03, 'rule_top2',
                   FALSE, FALSE, 100,
                   now(), 'user_stop'
               )
               ON CONFLICT (exchange, env) DO UPDATE SET
                   jev_enabled = FALSE,
                   disarmed_at = now(),
                   disarm_reason = 'user_stop',
                   updated_at = now()"""
        )
    return {"armed": False, "disarm_reason": "user_stop"}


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

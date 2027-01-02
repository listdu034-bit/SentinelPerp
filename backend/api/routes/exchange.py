"""Authenticated exchange connections and read-only account snapshots."""

import asyncio
import json
import logging
import math
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from time import monotonic
from typing import Annotated, Literal

from asyncpg import PostgresError
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    ValidationError,
    field_validator,
    model_validator,
)

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.desk_balance import clear_exchange_balance_status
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
    ACTIVE_AUTO_ENV,
    AUTO_PCT_MAX,
    AUTO_PCT_MIN,
    BINANCE_TRADING_DISABLED_MSG,
    DEFAULT_ORDER_SOURCE,
    JEV_COOLDOWN_HOURS,
    JEV_MAX_POSITIONS,
    LIVE_COOLDOWN_HOURS_MAX,
    LIVE_COOLDOWN_HOURS_MIN,
    LIVE_DAILY_LOSS_PCT_DEFAULT,
    LIVE_DAILY_LOSS_PCT_MAX,
    LIVE_DAILY_LOSS_PCT_MIN,
    LIVE_LOCK,
    LIVE_MAX_LEVERAGE,
    LIVE_MIN_LEVERAGE,
    LIVE_MIN_POSITIONS,
    LIVE_SAFE_LEVERAGE,
    LIVE_SIZING_MODE,
    SETTINGS_ENV,
    TODAY_AUTO_PNL_ENV,
    compute_live_auto_unrealized,
    day_start,
    validate_live_key_config,
)
from backend.trading.v8_orders import (
    format_failed_order_reason,
    format_leverage_reason,
    format_skip_reason,
)

log = logging.getLogger(__name__)
router = APIRouter(prefix="/exchanges", dependencies=[Depends(current_user)])
# Tracked contracts come from feature_hourly. Use a recent window so a late
# hourly feature row doesn't drop a tracked contract from the comparison.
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


LIVE_AUTO_EXCHANGE_TTL = 5.0
LIVE_AUTO_PERF_TIMEOUT = 4


class _AccountCache:
    def __init__(self):
        self.locks: dict[tuple[str, str], asyncio.Lock] = defaultdict(asyncio.Lock)
        self.contract_locks: dict[tuple[str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        self.live_auto_locks: dict[tuple[str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        self.entries: dict[tuple[str, str], tuple[float, dict]] = {}
        self.contracts: dict[tuple[str, str], tuple[float, dict]] = {}
        self.live_auto: dict[tuple[str, str], tuple[float, dict]] = {}

    def invalidate(self, slot: tuple[str, str]):
        self.entries.pop(slot, None)
        self.contracts.pop(slot, None)
        self.live_auto.pop(slot, None)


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


ORDER_MAX_ORDERS_MIN = 1
ORDER_MAX_ORDERS_MAX = 100
ORDER_USDT_MAX = Decimal("1000000")
ORDER_LEVERAGE_MIN = 1
ORDER_LEVERAGE_MAX = 125
ORDERS_HEARTBEAT_REDIS_KEY = "bn:orders:heartbeat:v1"
ORDERS_HEARTBEAT_MAX_AGE_SECONDS = 60
ORDERS_HEARTBEAT_MAX_FUTURE_SECONDS = 5
LIVE_AUTO_RETIRED_MSG = "旧实盘开关已停用，请到设置页使用交易所的自动下单开关"
KEY_CHANGE_DISARM_FAILED_MSG = "没能先关掉自动下单，密钥没有改动"
SETTINGS_CHANGED_CONFLICT_MSG = "下单设置刚被改过，请重新确认"
SERVICE_OFFLINE_MSG = "下单程序没在运行"

_SELECT_ORDER_SETTINGS_SQL = """
SELECT exchange, env, max_orders, order_usdt, leverage, updated_at,
       auto_enabled, auto_enabled_at, auto_disabled_at, auto_disabled_reason
FROM exchange_order_settings
"""

_SELECT_ONE_ORDER_SETTINGS_SQL = """
SELECT exchange, env, max_orders, order_usdt, leverage, updated_at,
       auto_enabled, auto_enabled_at, auto_disabled_at, auto_disabled_reason
FROM exchange_order_settings
WHERE exchange = $1 AND env = $2
"""

_UPSERT_ORDER_SETTINGS_SQL = """
INSERT INTO exchange_order_settings (
    exchange, env, max_orders, order_usdt, leverage, updated_at
)
VALUES ($1, $2, $3, $4, $5, now())
ON CONFLICT (exchange, env) DO UPDATE SET
    max_orders = EXCLUDED.max_orders,
    order_usdt = EXCLUDED.order_usdt,
    leverage = EXCLUDED.leverage,
    updated_at = now()
RETURNING max_orders, order_usdt, leverage, updated_at
"""

_ENABLE_AUTO_ORDER_SQL = """
UPDATE exchange_order_settings
SET auto_enabled = TRUE,
    auto_enabled_at = CASE
        WHEN auto_enabled THEN coalesce(auto_enabled_at, now())
        ELSE now()
    END,
    auto_disabled_at = NULL,
    auto_disabled_reason = NULL,
    auto_consecutive_errors = 0
WHERE exchange = $1
  AND env = $2
  AND max_orders = $3
  AND order_usdt = $4
  AND leverage = $5
RETURNING auto_enabled, auto_enabled_at, auto_disabled_at, auto_disabled_reason
"""

_SELECT_V8_OPEN_ORDERS_SQL = """
SELECT id, symbol, binance_symbol, status, size, filled_sz,
       entry_px, ref_px, sl_px, liq_px, margin_usdt,
       requested_leverage, used_leverage, leverage_reason,
       opened_at, created_at
FROM trade_bot_trades
WHERE exchange = $1 AND env = $2
  AND source = 'v8'
  AND status IN ('submitting', 'pending', 'open')
ORDER BY coalesce(opened_at, created_at) DESC, id DESC
LIMIT 20
"""

_SELECT_V8_RECENT_SKIPS_SQL = """
SELECT id, symbol, binance_symbol, status, skip_reason, error, created_at
FROM trade_bot_trades
WHERE exchange = $1 AND env = $2
  AND source = 'v8'
  AND status IN ('skipped', 'failed')
ORDER BY created_at DESC, id DESC
LIMIT 5
"""

_DISABLE_AUTO_ORDER_SQL = """
UPDATE exchange_order_settings
SET auto_enabled = FALSE,
    auto_disabled_at = CASE
        WHEN auto_enabled THEN now()
        ELSE auto_disabled_at
    END,
    auto_disabled_reason = CASE
        WHEN auto_enabled THEN $3
        ELSE auto_disabled_reason
    END
WHERE exchange = $1 AND env = $2
RETURNING auto_enabled, auto_enabled_at, auto_disabled_at, auto_disabled_reason
"""

_DISABLE_AUTO_ORDER_ON_KEY_CHANGE_SQL = """
UPDATE exchange_order_settings
SET auto_enabled = FALSE,
    auto_disabled_at = now(),
    auto_disabled_reason = 'key_changed'
WHERE exchange = $1 AND env = $2
  AND auto_enabled = TRUE
"""


def _serialize_order_settings(row) -> dict:
    return {
        "max_orders": int(row["max_orders"]),
        "order_usdt": float(row["order_usdt"]),
        "leverage": int(row["leverage"]),
        "updated_at": row["updated_at"].isoformat(),
    }


def _parse_heartbeat_timestamp(raw: object) -> datetime | None:
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="ignore")
    candidate = raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = text
        if isinstance(parsed, dict):
            candidate = (
                parsed.get("ts") or parsed.get("last_seen") or parsed.get("updated_at")
            )
        else:
            candidate = parsed
    if isinstance(candidate, (int, float)) and not isinstance(candidate, bool):
        if math.isfinite(candidate) and candidate > 0:
            return datetime.fromtimestamp(float(candidate), UTC)
        return None
    if isinstance(candidate, str) and candidate.strip():
        try:
            dt = datetime.fromisoformat(candidate.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return None


async def _read_orders_heartbeat(
    request: Request, *, now: datetime | None = None
) -> tuple[bool, str | None]:
    redis_client = getattr(request.app.state, "redis", None)
    if redis_client is None:
        return False, None
    try:
        conn = (
            redis_client.connection()
            if hasattr(redis_client, "connection")
            else redis_client
        )
        if conn is None or not hasattr(conn, "get"):
            return False, None
        raw = await conn.get(ORDERS_HEARTBEAT_REDIS_KEY)
    except Exception:
        log.debug("Failed to read orders service heartbeat", exc_info=True)
        return False, None
    hb_dt = _parse_heartbeat_timestamp(raw)
    if hb_dt is None:
        return False, None
    as_of = (now or datetime.now(UTC)).astimezone(UTC)
    age_sec = (as_of - hb_dt).total_seconds()
    service_ok = (
        -float(ORDERS_HEARTBEAT_MAX_FUTURE_SECONDS)
        <= age_sec
        <= float(ORDERS_HEARTBEAT_MAX_AGE_SECONDS)
    )
    return service_ok, hb_dt.isoformat()


async def _load_v8_auto_order_activity(
    request: Request, exchange: str, env: str
) -> tuple[bool, list[dict], list[dict]]:
    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)
    if pool is None:
        return False, [], []
    try:
        async with pool.acquire(timeout=2) as db:
            open_rows = await db.fetch(
                _SELECT_V8_OPEN_ORDERS_SQL, exchange, env, timeout=2
            )
            skip_rows = await db.fetch(
                _SELECT_V8_RECENT_SKIPS_SQL, exchange, env, timeout=2
            )
    except (PostgresError, TimeoutError, OSError):
        log.warning(
            "Failed to load V8 auto-order activity for %s/%s",
            exchange,
            env,
            exc_info=True,
        )
        return False, [], []

    open_orders = [
        {
            "id": int(r["id"]),
            "symbol": r["symbol"],
            "binance_symbol": r["binance_symbol"],
            "status": r["status"],
            "size": _float_or_none(r["size"]),
            "filled_sz": _float_or_none(r["filled_sz"]),
            "entry_px": _float_or_none(r["entry_px"] or r["ref_px"]),
            "sl_px": _float_or_none(r["sl_px"]),
            "liq_px": _float_or_none(r["liq_px"]),
            "margin_usdt": _float_or_none(r["margin_usdt"]),
            "requested_leverage": (
                int(r["requested_leverage"])
                if r["requested_leverage"] is not None
                else None
            ),
            "used_leverage": (
                int(r["used_leverage"]) if r["used_leverage"] is not None else None
            ),
            "leverage_reason": r["leverage_reason"],
            "leverage_reason_text": format_leverage_reason(r["leverage_reason"]),
            "opened_at": _iso_or_none(r["opened_at"] or r["created_at"]),
        }
        for r in open_rows
    ]
    recent_skips = []
    for r in skip_rows:
        row_map = dict(r)
        is_failed = row_map.get("status") == "failed"
        recent_skips.append(
            {
                "id": int(row_map["id"]),
                "symbol": row_map["symbol"],
                "binance_symbol": row_map.get("binance_symbol"),
                "status": "failed" if is_failed else "skipped",
                "skip_reason": row_map.get("skip_reason"),
                "skip_reason_text": (
                    format_failed_order_reason(row_map.get("error"))
                    if is_failed
                    else format_skip_reason(row_map.get("skip_reason"))
                ),
                "created_at": _iso_or_none(row_map.get("created_at")),
            }
        )
    return True, open_orders, recent_skips


def _build_auto_order_state(
    adapter: ExchangeAdapter,
    env: str,
    *,
    order_settings_available: bool,
    row: dict | None,
    service_ok: bool,
    last_seen: str | None,
    activity_ok: bool = True,
    open_orders: list[dict] | None = None,
    recent_skips: list[dict] | None = None,
) -> dict:
    has_adapter = adapter.supports_auto_order(env)
    available = has_adapter and order_settings_available
    if not has_adapter:
        if adapter.order_unavailable_reason:
            unavailable_reason = adapter.order_unavailable_reason
        elif not adapter.supported:
            unavailable_reason = "暂未支持"
        elif env != "live":
            unavailable_reason = "仅实盘支持自动下单"
        else:
            unavailable_reason = f"{adapter.name}下单还没接上"
    elif not order_settings_available:
        unavailable_reason = "暂无法读取下单设置"
    else:
        unavailable_reason = None
    enabled = (
        bool(row.get("auto_enabled"))
        if (row is not None and order_settings_available)
        else False
    )
    enabled_at = _iso_or_none(row.get("auto_enabled_at")) if row else None
    disabled_reason = row.get("auto_disabled_reason") if row else None
    return {
        "enabled": enabled,
        "available": available,
        "unavailable_reason": unavailable_reason,
        "enabled_at": enabled_at,
        "disabled_reason": disabled_reason,
        "service_ok": bool(service_ok) if has_adapter else False,
        "last_seen": last_seen if has_adapter else None,
        "activity_ok": bool(activity_ok) if has_adapter else True,
        "open_orders": list(open_orders) if (has_adapter and open_orders) else [],
        "recent_skips": list(recent_skips) if (has_adapter and recent_skips) else [],
    }


class ExpectedOrderSettingsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_orders: Annotated[
        int, Field(strict=True, ge=ORDER_MAX_ORDERS_MIN, le=ORDER_MAX_ORDERS_MAX)
    ]
    order_usdt: Decimal
    leverage: Annotated[
        int, Field(strict=True, ge=ORDER_LEVERAGE_MIN, le=ORDER_LEVERAGE_MAX)
    ]

    @field_validator("order_usdt", mode="before")
    @classmethod
    def _check_order_usdt(cls, value: object) -> Decimal:
        return _validate_order_usdt(value)


class AutoOrderSwitchInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: StrictBool
    confirm: StrictBool = False
    expected: ExpectedOrderSettingsInput | None = None


def _validate_order_usdt(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise ValueError("每单金额必须为数字")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("每单金额必须为有效数字")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("每单金额格式无效") from exc
    if not dec.is_finite() or dec <= 0 or dec > ORDER_USDT_MAX:
        raise ValueError("每单金额须大于 0 且不超过 1000000")
    return dec


class ExchangeOrderSettingsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_orders: Annotated[
        int, Field(strict=True, ge=ORDER_MAX_ORDERS_MIN, le=ORDER_MAX_ORDERS_MAX)
    ]
    order_usdt: Decimal
    leverage: Annotated[
        int, Field(strict=True, ge=ORDER_LEVERAGE_MIN, le=ORDER_LEVERAGE_MAX)
    ]

    @field_validator("order_usdt", mode="before")
    @classmethod
    def _check_order_usdt(cls, value: object) -> Decimal:
        return _validate_order_usdt(value)


def _order_settings_connection(exchange: str, env: str) -> tuple[ExchangeAdapter, str]:
    adapter = EXCHANGES.get(exchange)
    if adapter is None or not adapter.supported or env not in adapter.envs:
        raise HTTPException(404, "不支持这个交易所或交易环境")
    return adapter, env


OrderSettingsConnection = Annotated[
    tuple[ExchangeAdapter, str], Depends(_order_settings_connection)
]


async def _load_order_settings(
    request: Request,
) -> tuple[bool, dict[tuple[str, str], dict]]:
    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)
    if pool is None:
        return False, {}
    try:
        async with pool.acquire(timeout=2) as db:
            rows = await db.fetch(_SELECT_ORDER_SETTINGS_SQL, timeout=2)
    except (PostgresError, TimeoutError, OSError):
        log.warning("Failed to load exchange order settings", exc_info=True)
        return False, {}
    result: dict[tuple[str, str], dict] = {}
    for row in rows:
        result[(row["exchange"], row["env"])] = dict(row)
    return True, result


@router.get("")
async def list_exchanges(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    store = _store(request)
    order_settings_available, saved_rows = await _load_order_settings(request)
    service_ok, last_seen = await _read_orders_heartbeat(request)
    exchanges = []
    for adapter in EXCHANGES.values():
        statuses = {}
        order_settings = {}
        auto_order = {}
        for env in adapter.envs:
            record = store.load(adapter.id, env) if adapter.supported else None
            statuses[env] = (
                record.status(adapter.fields[0].id) if record else _EMPTY_STATUS
            )
            raw_row = (
                saved_rows.get((adapter.id, env))
                if adapter.supported and order_settings_available
                else None
            )
            order_settings[env] = (
                _serialize_order_settings(raw_row) if raw_row is not None else None
            )
            activity_ok, open_orders, recent_skips = (
                await _load_v8_auto_order_activity(request, adapter.id, env)
                if adapter.supports_auto_order(env)
                else (True, [], [])
            )
            auto_order[env] = _build_auto_order_state(
                adapter,
                env,
                order_settings_available=order_settings_available,
                row=raw_row,
                service_ok=service_ok,
                last_seen=last_seen,
                activity_ok=activity_ok,
                open_orders=open_orders,
                recent_skips=recent_skips,
            )
        exchanges.append(
            {
                "id": adapter.id,
                "name": adapter.name,
                "supported": adapter.supported,
                "envs": adapter.envs,
                "fields": adapter.fields,
                "status": statuses,
                "order_settings": order_settings,
                "order_settings_available": order_settings_available,
                "auto_order": auto_order,
            }
        )
    return exchanges


@router.put("/{exchange}/auto-order/{env}")
async def set_auto_order_switch(
    connection: OrderSettingsConnection,
    payload: AutoOrderSwitchInput,
    request: Request,
    response: Response,
):
    adapter, env = connection
    response.headers["Cache-Control"] = "no-store"
    service_ok, last_seen = await _read_orders_heartbeat(request)

    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)

    if not payload.enabled:
        if pool is None:
            raise HTTPException(503, "Database unavailable")
        try:
            async with pool.acquire(timeout=2) as db:
                row = await db.fetchrow(
                    _DISABLE_AUTO_ORDER_SQL,
                    adapter.id,
                    env,
                    "user_stop",
                    timeout=2,
                )
        except TimeoutError:
            raise HTTPException(503, "Database request timed out") from None
        except (PostgresError, OSError):
            log.warning("Failed to disable auto-order switch", exc_info=True)
            raise HTTPException(503, "Database unavailable") from None
        activity_ok, open_orders, recent_skips = (
            await _load_v8_auto_order_activity(request, adapter.id, env)
            if adapter.supports_auto_order(env)
            else (True, [], [])
        )
        return _build_auto_order_state(
            adapter,
            env,
            order_settings_available=True,
            row=dict(row) if row is not None else None,
            service_ok=service_ok,
            last_seen=last_seen,
            activity_ok=activity_ok,
            open_orders=open_orders,
            recent_skips=recent_skips,
        )

    # Enabling ON requires adapter, trade-only key, order settings, and confirm=True.
    if not adapter.supports_auto_order(env):
        if adapter.order_unavailable_reason:
            reason = adapter.order_unavailable_reason
        elif env != "live":
            reason = "仅实盘支持自动下单"
        else:
            reason = f"{adapter.name}下单还没接上"
        raise HTTPException(409, reason)

    record = _store(request).load(adapter.id, env)
    if record is None:
        raise HTTPException(409, "请先保存带交易权限的实盘密钥")
    perm = record.perm or ""
    if "withdraw" in perm.lower():
        raise HTTPException(409, "当前密钥包含提现权限，不能开启自动下单")
    perm_tokens = {tok.strip().lower() for tok in perm.split(",") if tok.strip()}
    if "trade" not in perm_tokens:
        raise HTTPException(409, "当前密钥没有交易权限，不能开启自动下单")

    if pool is None:
        raise HTTPException(503, "Database unavailable")

    try:
        async with pool.acquire(timeout=2) as db:
            existing = await db.fetchrow(
                _SELECT_ONE_ORDER_SETTINGS_SQL,
                adapter.id,
                env,
                timeout=2,
            )
            if existing is None:
                raise HTTPException(
                    409, "请先保存下单设置（同时下几单、每单金额、杠杆倍数）"
                )
            if not service_ok:
                raise HTTPException(409, SERVICE_OFFLINE_MSG)
            if not payload.confirm:
                raise HTTPException(409, "开启自动下单需要二次确认")
            if payload.expected is None:
                raise HTTPException(409, SETTINGS_CHANGED_CONFLICT_MSG)
            updated = await db.fetchrow(
                _ENABLE_AUTO_ORDER_SQL,
                adapter.id,
                env,
                payload.expected.max_orders,
                payload.expected.order_usdt,
                payload.expected.leverage,
                timeout=2,
            )
            if updated is None:
                raise HTTPException(409, SETTINGS_CHANGED_CONFLICT_MSG)
    except HTTPException:
        raise
    except TimeoutError:
        raise HTTPException(503, "Database request timed out") from None
    except (PostgresError, OSError):
        log.warning("Failed to enable auto-order switch", exc_info=True)
        raise HTTPException(503, "Database unavailable") from None

    activity_ok, open_orders, recent_skips = await _load_v8_auto_order_activity(
        request, adapter.id, env
    )
    return _build_auto_order_state(
        adapter,
        env,
        order_settings_available=True,
        row=dict(updated) if updated is not None else None,
        service_ok=service_ok,
        last_seen=last_seen,
        activity_ok=activity_ok,
        open_orders=open_orders,
        recent_skips=recent_skips,
    )


@router.put("/{exchange}/order-settings/{env}")
async def save_order_settings(
    connection: OrderSettingsConnection,
    payload: ExchangeOrderSettingsInput,
    request: Request,
    response: Response,
):
    adapter, env = connection
    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)
    if pool is None:
        raise HTTPException(503, "Database unavailable")
    try:
        async with pool.acquire(timeout=2) as db:
            row = await db.fetchrow(
                _UPSERT_ORDER_SETTINGS_SQL,
                adapter.id,
                env,
                payload.max_orders,
                payload.order_usdt,
                payload.leverage,
                timeout=2,
            )
    except TimeoutError:
        raise HTTPException(503, "Database request timed out") from None
    except (PostgresError, OSError):
        log.warning("Failed to save exchange order settings", exc_info=True)
        raise HTTPException(503, "Database unavailable") from None
    response.headers["Cache-Control"] = "no-store"
    return _serialize_order_settings(row)


async def _disarm_live_on_key_change(
    request: Request, exchange: str, env: str = "live"
) -> None:
    database = getattr(request.app.state, "database", None)
    pool = getattr(database, "pool", None)
    if pool is None:
        raise HTTPException(503, KEY_CHANGE_DISARM_FAILED_MSG)
    try:
        async with pool.acquire(timeout=2) as db:
            if not hasattr(db, "transaction") or not hasattr(db, "execute"):
                raise HTTPException(503, KEY_CHANGE_DISARM_FAILED_MSG)
            async with db.transaction():
                await asyncio.wait_for(
                    db.execute(
                        _DISABLE_AUTO_ORDER_ON_KEY_CHANGE_SQL,
                        exchange,
                        env,
                    ),
                    timeout=2,
                )
            if exchange == "okx" and env == "live":
                try:
                    async with db.transaction():
                        await asyncio.wait_for(
                            db.fetchval(
                                "SELECT pg_advisory_xact_lock($1::bigint)", LIVE_LOCK
                            ),
                            timeout=2,
                        )
                        await asyncio.wait_for(
                            db.execute(
                                """UPDATE trade_bot_settings
                                   SET jev_enabled = FALSE,
                                       disarmed_at = now(),
                                       disarm_reason = 'key_changed',
                                       updated_at = now()
                                   WHERE exchange = 'okx' AND env = 'live'
                                     AND jev_enabled = TRUE"""
                            ),
                            timeout=2,
                        )
                except (PostgresError, TimeoutError, OSError):
                    log.debug(
                        "Best-effort trade_bot_settings key_changed update skipped",
                        exc_info=True,
                    )
    except HTTPException:
        raise
    except (PostgresError, TimeoutError, OSError):
        log.warning(
            "Failed to disable auto_enabled before key change for %s/%s",
            exchange,
            env,
            exc_info=True,
        )
        raise HTTPException(503, KEY_CHANGE_DISARM_FAILED_MSG) from None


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
        if exchange != "binance" and not config["ip"]:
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
        if env == "live":
            await _clear_balance_status_cache(request, exchange)
    response.headers["Cache-Control"] = "no-store"
    return record.status(adapter.fields[0].id)


async def _clear_balance_status_cache(request: Request, exchange_id: str) -> None:
    redis_client = getattr(request.app.state, "redis", None)
    if redis_client is None or not hasattr(redis_client, "connection"):
        return
    try:
        conn = redis_client.connection()
        await clear_exchange_balance_status(conn, exchange_id)
    except Exception:
        log.debug(
            "Failed to clear balance status cache for %s", exchange_id, exc_info=True
        )


@router.delete("/{exchange}/keys/{env}", status_code=204)
async def delete_keys(exchange: str, env: str, request: Request):
    _connection(exchange, env)
    cache = _cache(request)
    slot = (exchange, env)
    async with cache.locks[slot], cache.contract_locks[slot]:
        if env == "live":
            await _disarm_live_on_key_change(request, exchange)
        _store(request).delete(exchange, env)
        cache.invalidate(slot)
        if env == "live":
            await _clear_balance_status_cache(request, exchange)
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
    exchange: str, request: Request, response: Response, env: str = "live"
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
    label = "实盘" if env == "live" else ""
    return JSONResponse(
        {"detail": f"还没有保存{label}密钥"},
        status_code=404,
        headers={"Cache-Control": "no-store"},
    )


@router.get("/{exchange}/contracts")
async def contracts(
    exchange: str, request: Request, response: Response, env: str = "live"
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


DB = Annotated[object, Depends(get_db)]

AUTO_PCT_SCALE = Decimal("10000")
DEFAULT_LIVE_AUTO_PCT = Decimal("0.05")


def _validate_auto_pct(value: object) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("pct must be a number")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("pct must be finite")
        dec = Decimal(str(value))
    elif isinstance(value, (int, str, Decimal)):
        try:
            dec = value if isinstance(value, Decimal) else Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("invalid pct") from exc
        if not dec.is_finite():
            raise ValueError("pct must be finite")
    else:
        raise ValueError("pct must be a number")
    if dec < AUTO_PCT_MIN or dec > AUTO_PCT_MAX:
        raise ValueError("pct must be between 0.01 and 0.25")
    scaled = dec * AUTO_PCT_SCALE
    if scaled != scaled.to_integral_value():
        raise ValueError("pct may have at most 2 decimals of percent")
    return dec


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
# OKX positions-history realizedPnl (stored in pnl_usdt by
# executor._close_from_history) already includes fees, funding, and liquidation
# penalties, so pnl_usdt is already NET of fee_usdt and funding_usdt.
# fees_funding is summed separately for display and must not be subtracted
# again from total_realized.
LIVE_AUTO_PERF_SQL = """
SELECT
    coalesce(sum(pnl_usdt) FILTER (WHERE status = 'closed'), 0) AS total_realized,
    count(*) FILTER (WHERE status = 'closed') AS closed_count,
    count(*) FILTER (WHERE status = 'closed' AND pnl_usdt > 0) AS wins,
    count(*) FILTER (WHERE status = 'closed' AND pnl_usdt < 0) AS losses,
    coalesce(
        sum(coalesce(fee_usdt, 0) + coalesce(funding_usdt, 0))
        FILTER (WHERE status = 'closed'),
        0
    ) AS fees_funding,
    min(opened_at) FILTER (WHERE status IN ('open', 'closed')) AS since
FROM trade_bot_trades
WHERE exchange = 'okx' AND env = $1 AND source IN ('jev', 'rule_top2')
"""


async def _read_live_auto_exchange(
    request: Request, adapter: ExchangeAdapter, keys: Credentials
) -> dict:
    """Fetch OKX positions and total equity with a 5 s in-process cache."""
    cache = _cache(request)
    slot = (adapter.id, "live")
    cached = cache.live_auto.get(slot)
    if cached is not None and monotonic() - cached[0] < LIVE_AUTO_EXCHANGE_TTL:
        return cached[1]
    async with cache.live_auto_locks[slot]:
        cached = cache.live_auto.get(slot)
        if cached is not None and monotonic() - cached[0] < LIVE_AUTO_EXCHANGE_TTL:
            return cached[1]
        client = _client(request, adapter, keys, "live")
        pos_res, bal_res = await asyncio.gather(
            client.positions(), client.balance(), return_exceptions=True
        )
        if isinstance(pos_res, BaseException) and not isinstance(
            pos_res, (ExchangeError, ExchangeUnavailable)
        ):
            raise pos_res
        if isinstance(bal_res, BaseException) and not isinstance(
            bal_res, (ExchangeError, ExchangeUnavailable)
        ):
            raise bal_res
        raw_positions = None if isinstance(pos_res, BaseException) else pos_res
        equity = (
            None
            if isinstance(bal_res, BaseException)
            else _float_or_none(bal_res.get("total_eq"))
        )
        snapshot = {"positions": raw_positions, "equity": equity}
        if raw_positions is not None and equity is not None:
            cache.live_auto[slot] = (monotonic(), snapshot)
        return snapshot


def _live_auto_connection(exchange: str) -> ExchangeAdapter:
    adapter = _connection(exchange, "live")
    if adapter.id != "okx":
        raise HTTPException(400, f"暂未支持 {adapter.name}")
    return adapter


LiveAutoConnection = Annotated[ExchangeAdapter, Depends(_live_auto_connection)]


def _validate_daily_loss_pct(value: object) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise ValueError("日亏停机比例格式无效")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("日亏停机比例格式无效")
    try:
        dec = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("日亏停机比例格式无效") from exc
    if dec < LIVE_DAILY_LOSS_PCT_MIN or dec > LIVE_DAILY_LOSS_PCT_MAX:
        raise ValueError("日亏停机比例须在 1%–20% 之间")
    pct_scaled = dec * Decimal("100")
    if pct_scaled != pct_scaled.quantize(Decimal("0.01")):
        raise ValueError("日亏停机比例最多两位小数")
    return dec.quantize(Decimal("0.0001"))


LiveLeverageInt = Annotated[
    int, Field(strict=True, ge=LIVE_MIN_LEVERAGE, le=LIVE_MAX_LEVERAGE)
]
LivePositionsInt = Annotated[
    int, Field(strict=True, ge=LIVE_MIN_POSITIONS, le=JEV_MAX_POSITIONS)
]
LiveCooldownInt = Annotated[
    int, Field(strict=True, ge=LIVE_COOLDOWN_HOURS_MIN, le=LIVE_COOLDOWN_HOURS_MAX)
]


class LiveAutoSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: Annotated[bool, Field(strict=True)] = False
    allow_long: Annotated[bool, Field(strict=True)] = False
    allow_short: Annotated[bool, Field(strict=True)] = False
    order_source: Literal["rule_top2", "jev"] = DEFAULT_ORDER_SOURCE
    auto_leverage: LiveLeverageInt | None = None
    long_leverage: LiveLeverageInt | None = None
    short_leverage: LiveLeverageInt | None = None
    jev_max_positions: LivePositionsInt | None = None
    daily_loss_pct: Decimal | None = None
    cooldown_hours: LiveCooldownInt | None = None
    pct: Decimal | None = None
    confirm: str | None = None

    @field_validator("pct", mode="before")
    @classmethod
    def _check_pct(cls, value: object) -> Decimal | None:
        return _validate_auto_pct(value)

    @field_validator("daily_loss_pct", mode="before")
    @classmethod
    def _check_daily_loss_pct(cls, value: object) -> Decimal | None:
        return _validate_daily_loss_pct(value)

    @model_validator(mode="after")
    def _reject_explicit_null_risk_fields(self) -> "LiveAutoSettings":
        for name in (
            "auto_leverage",
            "long_leverage",
            "short_leverage",
            "jev_max_positions",
            "daily_loss_pct",
            "cooldown_hours",
        ):
            if name in self.model_fields_set and getattr(self, name) is None:
                raise ValueError(f"{name} cannot be null")
        return self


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
    perf_row = await db.fetchrow(
        LIVE_AUTO_PERF_SQL, "live", timeout=LIVE_AUTO_PERF_TIMEOUT
    )
    today_realized = (
        _float_or_none(await db.fetchval(TODAY_AUTO_PNL_ENV, day_start(now), "live"))
        or 0.0
    )

    saved = _store(request).load(adapter.id, "live")
    key_configured = saved is not None
    req_settings = getattr(request.app.state, "settings", None)
    jev_key_configured = False
    is_binance = bool(getattr(req_settings, "is_binance_venue", False))
    venue = getattr(req_settings, "venue", "okx")

    live_pos_map: dict[tuple[str, str], dict] = {}
    unrealized_pnl: float | None = 0.0 if not active else None
    equity: float | None = None
    if saved:
        ex_snap = await _read_live_auto_exchange(request, adapter, saved.keys)
        equity = ex_snap["equity"]
        raw_positions = ex_snap["positions"]
        if active and raw_positions is not None:
            open_pos = [p for p in raw_positions if p["size"]]
            for pos in open_pos:
                if pos.get("margin_mode") == "isolated":
                    live_pos_map[(pos["inst_id"], pos["side"])] = pos
            try:
                unrealized_pnl = float(compute_live_auto_unrealized(active, open_pos))
            except (ExchangeError, ExchangeUnavailable):
                unrealized_pnl = None

    live_prices: dict[str, float] = {}
    if active and not is_binance:
        syms = sorted({t["symbol"] for t in active})
        for row in await db.fetch(JEV_LIVE_PRICES_SQL, syms, now - timedelta(hours=1)):
            live_prices[row["symbol"]] = float(row["price"])

    positions_out = []
    for trade in active[:JEV_MAX_POSITIONS]:
        sym = trade["symbol"]
        side = trade["side"]
        entry_px = _float_or_none(trade["entry_px"] or trade["ref_px"])
        ex_pos = live_pos_map.get((sym, side))
        cur_px = (
            _float_or_none(ex_pos.get("mark_px"))
            if is_binance and ex_pos is not None
            else live_prices.get(sym)
        )
        upl_usdt = _float_or_none(ex_pos.get("upl")) if ex_pos else None
        upl_ratio = _float_or_none(ex_pos.get("upl_ratio")) if ex_pos else None
        opened_at = trade["opened_at"] or trade["created_at"]
        trade_map = dict(trade)
        recorded_sig = trade_map.get("exit_signal")
        if recorded_sig:
            exit_status = "triggered"
            exit_sig = recorded_sig
            exit_sig_label = recorded_sig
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
            "exit_signal_label": dict(r).get("exit_signal"),
            "pnl_usdt": _float_or_none(r["pnl_usdt"]),
            "return_pct": _float_or_none(r["return_pct"]),
            "source": dict(r).get("source") or DEFAULT_ORDER_SOURCE,
        }
        for r in closed
    ]

    perf_map = dict(perf_row) if perf_row else {}
    total_realized = _float_or_none(perf_map.get("total_realized")) or 0.0
    closed_count = int(perf_map.get("closed_count") or 0)
    wins = int(perf_map.get("wins") or 0)
    losses = int(perf_map.get("losses") or 0)
    win_rate = (wins / closed_count) if closed_count > 0 else None
    fees_funding = _float_or_none(perf_map.get("fees_funding")) or 0.0
    total_pnl = total_realized + unrealized_pnl if unrealized_pnl is not None else None
    total_pct: float | None = None
    if equity is not None and total_pnl is not None:
        base_equity = equity - total_pnl
        if base_equity > 0:
            total_pct = total_pnl / base_equity
    performance = {
        "total_realized": total_realized,
        "closed_count": closed_count,
        "wins": wins,
        "losses": losses,
        "win_rate": win_rate,
        "unrealized": unrealized_pnl,
        "total": total_pnl,
        "today_realized": today_realized,
        "fees_funding": fees_funding,
        "since": _iso_or_none(perf_map.get("since")),
        "equity": equity,
        "total_pct": total_pct,
    }

    stored_map = dict(stored) if stored else {}
    order_source = stored_map.get("order_source") or DEFAULT_ORDER_SOURCE
    max_positions = min(
        JEV_MAX_POSITIONS,
        max(
            LIVE_MIN_POSITIONS,
            int(stored_map.get("jev_max_positions") or JEV_MAX_POSITIONS),
        ),
    )
    pct_val = _float_or_none(stored_map.get("pct"))
    cap_val = _float_or_none(stored_map.get("max_notional_usdt"))
    daily_val = _float_or_none(stored_map.get("daily_loss_pct"))
    raw_lev = stored_map.get("auto_leverage")
    fallback_lev = int(raw_lev) if raw_lev is not None else LIVE_MIN_LEVERAGE
    raw_long_lev = stored_map.get("long_leverage")
    raw_short_lev = stored_map.get("short_leverage")
    long_leverage = int(raw_long_lev) if raw_long_lev is not None else fallback_lev
    short_leverage = int(raw_short_lev) if raw_short_lev is not None else fallback_lev
    raw_cd = stored_map.get("cooldown_hours")
    cooldown_hours = (
        min(
            LIVE_COOLDOWN_HOURS_MAX,
            max(LIVE_COOLDOWN_HOURS_MIN, int(raw_cd)),
        )
        if raw_cd is not None
        else JEV_COOLDOWN_HOURS
    )
    return {
        "armed": bool(stored_map.get("jev_enabled")),
        "allow_long": bool(stored_map.get("allow_long")),
        "allow_short": bool(stored_map.get("allow_short")),
        "order_source": order_source,
        "auto_leverage": long_leverage,
        "long_leverage": long_leverage,
        "short_leverage": short_leverage,
        "max_leverage": LIVE_MAX_LEVERAGE,
        "safe_leverage": dict(LIVE_SAFE_LEVERAGE),
        "sizing_mode": LIVE_SIZING_MODE,
        "pct": pct_val if pct_val is not None else 0.05,
        "max_notional_usdt": cap_val if cap_val is not None else 100.0,
        "max_positions": max_positions,
        "jev_max_positions": max_positions,
        "daily_loss_pct": (
            daily_val if daily_val is not None else float(LIVE_DAILY_LOSS_PCT_DEFAULT)
        ),
        "cooldown_hours": cooldown_hours,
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
        "performance": performance,
        "positions": positions_out,
        "closed_trades": closed_out,
        "venue": venue,
        "trading_disabled": is_binance,
        "trading_disabled_reason": (
            BINANCE_TRADING_DISABLED_MSG if is_binance else None
        ),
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
    req_settings = getattr(request.app.state, "settings", None)
    is_binance = bool(getattr(req_settings, "is_binance_venue", False))
    if is_binance:
        if settings.enabled:
            raise HTTPException(403, BINANCE_TRADING_DISABLED_MSG)
        modifying_config = (
            settings.allow_long
            or settings.allow_short
            or bool(
                settings.model_fields_set
                - {"enabled", "allow_long", "allow_short", "confirm"}
            )
        )
        if modifying_config:
            raise HTTPException(403, BINANCE_TRADING_DISABLED_MSG)
    if settings.enabled:
        raise HTTPException(410, LIVE_AUTO_RETIRED_MSG)
    now = datetime.now(UTC)
    existing = await db.fetchrow(SETTINGS_ENV, "live")
    existing_map = dict(existing) if existing else {}
    currently_armed = bool(existing_map.get("jev_enabled"))
    raw_prev_pct = existing_map.get("pct")
    prev_pct = (
        Decimal(str(raw_prev_pct))
        if raw_prev_pct is not None
        else DEFAULT_LIVE_AUTO_PCT
    )
    effective_pct = settings.pct if settings.pct is not None else prev_pct

    raw_prev_auto = existing_map.get("auto_leverage")
    prev_fallback_lev = (
        int(raw_prev_auto) if raw_prev_auto is not None else LIVE_MIN_LEVERAGE
    )
    prev_long_lev = (
        int(existing_map["long_leverage"])
        if existing_map.get("long_leverage") is not None
        else prev_fallback_lev
    )
    prev_short_lev = (
        int(existing_map["short_leverage"])
        if existing_map.get("short_leverage") is not None
        else prev_fallback_lev
    )
    prev_max_pos = min(
        JEV_MAX_POSITIONS,
        max(
            LIVE_MIN_POSITIONS,
            int(existing_map.get("jev_max_positions") or JEV_MAX_POSITIONS),
        ),
    )
    raw_prev_daily = existing_map.get("daily_loss_pct")
    prev_daily_loss = (
        Decimal(str(raw_prev_daily))
        if raw_prev_daily is not None
        else LIVE_DAILY_LOSS_PCT_DEFAULT
    )
    raw_prev_cd = existing_map.get("cooldown_hours")
    prev_cooldown_hours = (
        int(raw_prev_cd) if raw_prev_cd is not None else JEV_COOLDOWN_HOURS
    )

    eff_long_lev = (
        settings.long_leverage
        if settings.long_leverage is not None
        else (
            settings.auto_leverage
            if settings.auto_leverage is not None
            else prev_long_lev
        )
    )
    eff_short_lev = (
        settings.short_leverage
        if settings.short_leverage is not None
        else (
            settings.auto_leverage
            if settings.auto_leverage is not None
            else prev_short_lev
        )
    )
    eff_max_pos = (
        settings.jev_max_positions
        if settings.jev_max_positions is not None
        else prev_max_pos
    )
    eff_daily_loss = (
        settings.daily_loss_pct
        if settings.daily_loss_pct is not None
        else prev_daily_loss
    )
    eff_cooldown_hours = (
        settings.cooldown_hours
        if settings.cooldown_hours is not None
        else prev_cooldown_hours
    )

    if settings.enabled:
        if not settings.allow_long and not settings.allow_short:
            raise HTTPException(400, "请至少开启做多或做空中的一个方向")
        if settings.order_source == "jev":
            raise HTTPException(400, "旧选币规则已移除，无法使用 Jev 下单来源")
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
            risk_increased = (
                enabling_new_side
                or changing_source
                or eff_long_lev > prev_long_lev
                or eff_short_lev > prev_short_lev
                or eff_max_pos > prev_max_pos
                or eff_daily_loss > prev_daily_loss
                or eff_cooldown_hours < prev_cooldown_hours
            )
            if risk_increased and settings.confirm != LIVE_ARM_CONFIRM_PHRASE:
                raise HTTPException(
                    400,
                    "运行中提高风险（新增方向、切换来源、提高杠杆/持仓数/"
                    "日亏上限或缩短冷却）需先停止或重新输入确认口令",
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
            if realized + unrealized <= -eff_daily_loss * equity:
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
                   jev_max_positions, daily_loss_pct, cooldown_hours, order_source,
                   allow_long, allow_short, max_notional_usdt,
                   auto_leverage, long_leverage, short_leverage,
                   consecutive_errors, armed_at, disarmed_at, disarm_reason
               )
               VALUES (
                   'okx', 'live', FALSE, $1, $8, $9,
                   $9, $10, $11, $4,
                   $2, $3, 100,
                   $5, $6, $7,
                   0,
                   CASE WHEN $1 THEN now() ELSE NULL END,
                   NULL,
                   NULL
               )
               ON CONFLICT (exchange, env) DO UPDATE SET
                   jev_enabled = EXCLUDED.jev_enabled,
                   pct = EXCLUDED.pct,
                   max_positions = EXCLUDED.max_positions,
                   jev_max_positions = EXCLUDED.jev_max_positions,
                   daily_loss_pct = EXCLUDED.daily_loss_pct,
                   cooldown_hours = EXCLUDED.cooldown_hours,
                   allow_long = EXCLUDED.allow_long,
                   allow_short = EXCLUDED.allow_short,
                   order_source = EXCLUDED.order_source,
                   auto_leverage = EXCLUDED.auto_leverage,
                   long_leverage = EXCLUDED.long_leverage,
                   short_leverage = EXCLUDED.short_leverage,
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
                         auto_leverage, long_leverage, short_leverage, pct,
                         max_notional_usdt,
                         jev_max_positions AS max_positions,
                         jev_max_positions,
                         daily_loss_pct, cooldown_hours, consecutive_errors,
                         disarm_reason, armed_at, disarmed_at""",
            settings.enabled,
            settings.allow_long,
            settings.allow_short,
            settings.order_source,
            eff_long_lev,
            eff_long_lev,
            eff_short_lev,
            effective_pct,
            eff_max_pos,
            eff_daily_loss,
            eff_cooldown_hours,
        )
    out = dict(row)
    long_lev_out = int(
        out.get("long_leverage") or out.get("auto_leverage") or LIVE_MIN_LEVERAGE
    )
    short_lev_out = int(out.get("short_leverage") or long_lev_out)
    out["auto_leverage"] = long_lev_out
    out["long_leverage"] = long_lev_out
    out["short_leverage"] = short_lev_out
    out["jev_max_positions"] = int(
        out.get("jev_max_positions") or out.get("max_positions") or JEV_MAX_POSITIONS
    )
    out["max_positions"] = out["jev_max_positions"]
    out["cooldown_hours"] = int(out.get("cooldown_hours") or JEV_COOLDOWN_HOURS)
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
                   'okx', 'live', FALSE, FALSE, 0.05, $1,
                   $1, 0.03, 'jev',
                   FALSE, FALSE, 100,
                   now(), 'user_stop'
               )
               ON CONFLICT (exchange, env) DO UPDATE SET
                   jev_enabled = FALSE,
                   disarmed_at = now(),
                   disarm_reason = 'user_stop',
                   updated_at = now()""",
            JEV_MAX_POSITIONS,
        )
    return {"armed": False, "disarm_reason": "user_stop"}

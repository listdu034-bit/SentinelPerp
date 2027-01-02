"""V8 automated OKX short-order engine (bn-orders).

Reads ``bn.v8_trades`` (read-only; NEVER writes to ``bn.v8_trades``) and executes
real OKX isolated-margin short orders strictly while the user's OKX live
auto-order switch (``exchange_order_settings.auto_enabled``) is ON.

Key safety invariants:
  - Default OFF; zero order calls when switch is OFF.
  - Exits (rule exit, cancelled V8 trade, stop-missing watchdog, liq-inside-stop)
    ALWAYS run even when the switch is OFF, the breaker is tripped, or entry
    data (catalog, balance, book) is failing.
  - No DB transaction stays open across any OKX HTTP call.
  - One order per ``v8_trade_id`` forever (unique index + deterministic clOrdId
    written BEFORE sending to OKX).
  - Never touches manual positions or manual orders; closes strictly up to
    ``filled_sz - closed_sz`` tracked via persisted ``close_cl_ord_id``.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from time import monotonic
from typing import Any

from backend.exchange.key_store import ExchangeKeyStore
from backend.exchange.okx_adapter import OkxAdapter, create_v8_okx_client
from backend.exchange.okx_client import OkxError, OkxUnavailable
from backend.trading.executor import (
    LIVE_BOOK_LEVELS,
    LIVE_LOCK,
    _is_unique_violation,
    evaluate_order_book,
    validate_live_key_config,
)
from backend.trading.okx_symbol_gate import (
    fetch_bn_okx_mapping,
    fetch_fresh_binance_1m_close,
    resolve_okx_order_symbol,
)
from backend.trading.sizing import contract_size_notional

log = logging.getLogger(__name__)

V8_ORDERS_INSTANCE_LOCK = 420808
ORDERS_HEARTBEAT_REDIS_KEY = "bn:orders:heartbeat:v1"
ORDERS_HEARTBEAT_TTL_SECONDS = 180

LOOP_INTERVAL_SECONDS = 5.0
BACKOFF_SCHEDULE_SECONDS = (5.0, 10.0, 20.0, 40.0, 60.0)
CATALOG_TTL_SECONDS = 3600.0
ENTRY_MAX_AGE_SECONDS = 90
ENTRY_CANCEL_AFTER_SECONDS = 15
BAR_DURATION_SECONDS = 300
STOP_MISSING_GRACE_SECONDS = 15
FIRED_STOP_RESOLVE_SECONDS = 30
POSITION_ABSENT_GRACE_SECONDS = 15
CLOSE_UNKNOWN_GRACE_SECONDS = 10
HISTORY_POLL_WINDOW_MINUTES = 10
UNKNOWN_RELEASE_SECONDS = 30
MAX_CONSECUTIVE_ORDER_ERRORS = 3
DEFAULT_MMR = Decimal("0.05")
BALANCE_HEADROOM_MULT = Decimal("1.02")
_CLOSED_HISTORY_TYPES = frozenset({"2", "3", "5"})

TRANSIENT_SKIP_REASONS = frozenset(
    {
        "missing_okx_price",
        "mark_price_unavailable",
        "missing_binance_price",
        "catalog_unavailable",
        "book_unreadable",
        "db_error",
    }
)

SKIP_REASON_LABELS: dict[str, str] = {
    "slots_full": "已满仓，未开新单",
    "already_above_R": "现价已突破反弹高点 R",
    "already_above_stop": "现价已超过止损位",
    "stop_too_far_for_1x": "止损距离过大，1 倍杠杆也无法承受",
    "exceeds_max_tier": "仓位超过该币最高档位上限",
    "symbol_occupied_manual": "该币已有手动持仓或挂单，已跳过",
    "symbol_already_active": "该币已有进行中的自动单",
    "insufficient_balance": "可用余额不足",
    "below_min_size": "下单金额低于最小合约张数",
    "thin_book": "盘口深度不足或点差过大",
    "book_unreadable": "无法读取 OKX 盘口深度",
    "not_on_okx": "OKX 未上线该合约",
    "no_bn_symbol": "未找到该币映射记录",
    "bn_symbol_inactive": "该币已非活跃合约",
    "mapping_stale": "OKX 合约映射已过期",
    "invalid_price_mult": "价格倍率无效",
    "catalog_unavailable": "无法读取 OKX 合约列表",
    "okx_not_in_catalog": "OKX 合约列表中未找到该币",
    "okx_not_live": "OKX 该合约当前未开放交易",
    "missing_okx_price": "无法读取 OKX 价格",
    "missing_binance_price": "币安价格缺失或已过期",
    "price_mismatch": "币安与 OKX 价差超过 3%",
    "switch_turned_off": "自动下单开关已关闭",
    "mark_price_unavailable": "无法读取 OKX 标记价格",
    "invalid_instrument": "合约参数无效",
}

LEVERAGE_REASON_LABELS: dict[str, str] = {
    "stop_safety_cap": "按止损安全距离自动降杠杆",
    "tier_max_cap": "按 OKX 仓位档位上限降杠杆",
    "coin_max_cap": "按该币最大杠杆上限降杠杆",
}


def format_skip_reason(reason: str | None) -> str:
    if not reason:
        return "已跳过"
    return SKIP_REASON_LABELS.get(reason, reason)


def format_failed_order_reason(error: str | None) -> str:
    """Format a failed order into plain Chinese + OKX message (never code only)."""
    raw = (error or "").strip()
    if not raw:
        return "下单失败（交易所拒绝）"
    known: dict[str, str] = {
        "unknown_order_not_found": "下单后未在 OKX 查到该委托，已放弃",
        "order_canceled_unfilled": "委托已撤销，未成交",
        "entry_stale_canceled": "超过 15 秒未成交，已自动撤单",
    }
    if raw in known:
        return known[raw]
    if raw.startswith("set_leverage_mismatch:"):
        return "设置杠杆校验不一致，未下单"
    if raw.startswith("set_leverage:"):
        detail = raw.split(":", 1)[1].strip()
        if not detail or detail.isdigit():
            return "设置杠杆失败（交易所拒绝）"
        return f"设置杠杆失败：{detail}"
    if ":" in raw:
        prefix, rest = raw.split(":", 1)
        msg = rest.strip()
        if prefix.strip().isdigit():
            return f"下单失败：{msg}" if msg else "下单失败（OKX 拒绝）"
    if raw.isdigit():
        return "下单失败（OKX 拒绝）"
    return f"下单失败：{raw}"


def format_leverage_reason(reason: str | None) -> str | None:
    if not reason:
        return None
    return LEVERAGE_REASON_LABELS.get(reason, reason)


def v8_entry_cl_ord_id(v8_trade_id: int) -> str:
    key = f"v8|entry|{int(v8_trade_id)}|live"
    return "spv8e" + hashlib.sha256(key.encode()).hexdigest()[:27]


def v8_stop_cl_ord_id(v8_trade_id: int) -> str:
    key = f"v8|stop|{int(v8_trade_id)}|live"
    return "spv8s" + hashlib.sha256(key.encode()).hexdigest()[:27]


def v8_close_cl_ord_id(v8_trade_id: int, attempt: int = 1) -> str:
    key = f"v8|close|{int(v8_trade_id)}|{int(attempt)}|live"
    return "spv8c" + hashlib.sha256(key.encode()).hexdigest()[:27]


def _to_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _order_fill_time(order: Mapping[str, Any], fallback: datetime) -> datetime:
    """Return OKX order fillTime as UTC datetime, falling back to ``fallback``."""
    raw = order.get("fillTime")
    if raw not in (None, ""):
        try:
            ms = int(raw)
            if ms > 0:
                return datetime.fromtimestamp(ms / 1000, UTC)
        except (TypeError, ValueError, OverflowError):
            pass
    return fallback


def _dec(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        out = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return out if out.is_finite() else None


def _pos_dec(value: Any) -> Decimal | None:
    out = _dec(value)
    return out if out is not None and out > 0 else None


def _pos_int(value: Any) -> int | None:
    out = _pos_dec(value)
    if out is None:
        return None
    iv = int(out.to_integral_value(rounding=ROUND_FLOOR))
    return iv if iv >= 1 else None


def compute_v8_disaster_stop_okx(
    high_48h: Decimal,
    rebound_high: Decimal,
    planned_fill_bn: Decimal,
    price_mult: int,
    tick_sz: Decimal,
) -> Decimal | None:
    """Compute OKX disaster stop price for a V8 short.

    Binance price: ``stop_bn = min(H, R + (R - fill))``.
    OKX price: ``stop_bn / price_mult``, rounded UP (CEILING) to OKX ``tick_sz``.
    """
    if (
        high_48h <= 0
        or rebound_high <= 0
        or planned_fill_bn <= 0
        or price_mult <= 0
        or tick_sz <= 0
    ):
        return None
    stop_bn = min(high_48h, rebound_high + (rebound_high - planned_fill_bn))
    if stop_bn <= 0:
        return None
    raw_okx = stop_bn / Decimal(price_mult)
    if raw_okx <= 0:
        return None
    return (raw_okx / tick_sz).to_integral_value(rounding=ROUND_CEILING) * tick_sz


def _order_created_time(order: Mapping[str, Any], fallback: datetime) -> datetime:
    """Return OKX order cTime as UTC datetime, falling back to ``fallback``."""
    raw = order.get("cTime")
    if raw not in (None, ""):
        try:
            ms = int(raw)
            if ms > 0:
                return datetime.fromtimestamp(ms / 1000, UTC)
        except (TypeError, ValueError, OverflowError):
            pass
    return fallback


def _extract_confirmed_leverage(
    rows: Any, inst_id: str, pos_side: str | None
) -> Decimal | None:
    """Extract confirmed leverage from OKX set-leverage response (fail closed)."""
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        return None
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        row_inst = row.get("instId")
        if row_inst is not None and row_inst != inst_id:
            continue
        row_pos_side = row.get("posSide")
        if (
            pos_side is not None
            and row_pos_side not in (None, "")
            and row_pos_side != pos_side
        ):
            continue
        lev = _pos_dec(row.get("lever"))
        if lev is not None:
            return lev
    return None


def select_position_tier(
    tiers: Sequence[Mapping[str, Any]] | None,
    contracts_at_user_lev: Decimal,
) -> tuple[Decimal, int | None, bool]:
    """Select OKX position tier MMR and maxLever for a contract count.

    Returns ``(mmr, max_lever, exceeds_max_tier)``.
    OKX tier rows use contract counts in ``minSz`` / ``maxSz``, ``mmr``, and
    ``maxLever``. Uses conservative size at user's requested leverage.
    If tiers are unreadable/empty, returns ``(Decimal('0.05'), None, False)``.
    If tiers are readable and ``contracts_at_user_lev`` exceeds the last tier's
    ``maxSz``, returns ``(DEFAULT_MMR, None, True)`` so the caller skips.
    """
    if not tiers or contracts_at_user_lev <= 0:
        return DEFAULT_MMR, None, False
    parsed: list[tuple[Decimal, Decimal, Decimal, int | None]] = []
    for row in tiers:
        if not isinstance(row, Mapping):
            continue
        min_sz = _dec(row.get("minSz"))
        max_sz = _pos_dec(row.get("maxSz"))
        mmr = _pos_dec(row.get("mmr"))
        max_lev = _pos_int(row.get("maxLever"))
        if min_sz is None or min_sz < 0 or max_sz is None or mmr is None:
            continue
        parsed.append((min_sz, max_sz, mmr, max_lev))
    if not parsed:
        return DEFAULT_MMR, None, False
    parsed.sort(key=lambda item: (item[0], item[1]))
    for _min_sz, max_sz, mmr, max_lev in parsed:
        if contracts_at_user_lev <= max_sz:
            return mmr, max_lev, False
    return DEFAULT_MMR, None, True


def compute_v8_effective_leverage(
    user_leverage: int,
    coin_max_leverage: int,
    tier_max_leverage: int | None,
    okx_mark: Decimal,
    stop_okx: Decimal,
    mmr: Decimal,
) -> tuple[int | None, str | None]:
    """Compute safe integer leverage >= 1 so liquidation lies beyond disaster stop."""
    if user_leverage < 1 or coin_max_leverage < 1 or okx_mark <= 0 or stop_okx <= 0:
        return None, "invalid_instrument"
    g = stop_okx / okx_mark - Decimal("1")
    if g <= 0:
        return None, "already_above_stop"
    req = Decimal("1.25") * g + mmr + Decimal("0.05")
    if req > Decimal("1"):
        return None, "stop_too_far_for_1x"
    safe_lev = int((Decimal("1") / req).to_integral_value(rounding=ROUND_FLOOR))
    if safe_lev < 1:
        return None, "stop_too_far_for_1x"
    effective_coin_cap = (
        min(coin_max_leverage, tier_max_leverage)
        if tier_max_leverage is not None
        else coin_max_leverage
    )
    if effective_coin_cap < 1:
        return None, "invalid_instrument"
    used = min(user_leverage, effective_coin_cap, safe_lev)
    if used >= user_leverage:
        return used, None
    if safe_lev <= effective_coin_cap and safe_lev < user_leverage:
        return used, "stop_safety_cap"
    if (
        tier_max_leverage is not None
        and tier_max_leverage < user_leverage
        and tier_max_leverage <= coin_max_leverage
    ):
        return used, "tier_max_cap"
    return used, "coin_max_cap"


def is_liq_beyond_stop_short(liq_px: Decimal | None, sl_px: Decimal | None) -> bool:
    """For a short position, liquidation must lie strictly above the stop."""
    if sl_px is None or sl_px <= 0:
        return True
    if liq_px is None or liq_px <= 0:
        return True
    return liq_px > sl_px


def _algo_matches_ours(
    algo: Mapping[str, Any],
    inst_id: str,
    stop_cl_ord_id: str | None,
    stop_algo_id: str | None,
) -> bool:
    if algo.get("instId") != inst_id:
        return False
    algo_id = algo.get("algoId")
    cl_id = algo.get("algoClOrdId") or algo.get("attachAlgoClOrdId")
    if stop_algo_id and algo_id == stop_algo_id:
        return True
    if stop_cl_ord_id and cl_id == stop_cl_ord_id:
        return True
    return False


def find_covering_stop_algo(
    pending_algos: Sequence[Mapping[str, Any]],
    inst_id: str,
    stop_cl_ord_id: str | None,
    stop_algo_id: str | None,
    filled_sz: Decimal,
    *,
    liq_px: Decimal | None = None,
) -> Mapping[str, Any] | None:
    """Find our live market buy stop on ``inst_id`` covering ``filled_sz``.

    Requires:
      - matches our own stop (``algoId`` or ``algoClOrdId``/``attachAlgoClOrdId``)
      - ``state == 'live'`` strictly
      - ``side == 'buy'`` (closing a short)
      - ``slOrdPx == '-1'`` (market stop)
      - ``closeFraction == '1'`` or numeric ``sz >= filled_sz``
      - positive ``slTriggerPx`` strictly below ``liq_px`` when ``liq_px > 0``
        (accepts user-adjusted trigger on OKX while still live, market, and < liqPx).
    """
    for algo in pending_algos:
        if not _algo_matches_ours(algo, inst_id, stop_cl_ord_id, stop_algo_id):
            continue
        if str(algo.get("state") or "").strip().lower() != "live":
            continue
        if str(algo.get("side") or "").strip().lower() != "buy":
            continue
        if str(algo.get("slOrdPx") or "").strip() != "-1":
            continue
        sl_trig = _pos_dec(algo.get("slTriggerPx"))
        if sl_trig is None:
            continue
        if liq_px is not None and liq_px > 0 and sl_trig >= liq_px:
            continue
        close_fraction = str(algo.get("closeFraction") or "").strip()
        if close_fraction == "1":
            return algo
        algo_sz = _pos_dec(algo.get("sz"))
        if algo_sz is not None and algo_sz >= filled_sz:
            return algo
    return None


def find_own_leftover_stops(
    pending_algos: Sequence[Mapping[str, Any]],
    inst_id: str,
    stop_cl_ord_id: str | None,
    stop_algo_id: str | None,
) -> list[dict[str, str]]:
    """Return cancel-algos payload items strictly for our own leftover stop(s)."""
    items: list[dict[str, str]] = []
    seen: set[str] = set()
    for algo in pending_algos:
        if not _algo_matches_ours(algo, inst_id, stop_cl_ord_id, stop_algo_id):
            continue
        algo_id = algo.get("algoId")
        if isinstance(algo_id, str) and algo_id and algo_id not in seen:
            seen.add(algo_id)
            items.append({"algoId": algo_id, "instId": inst_id})
    return items


def _symbol_occupied_by_manual(
    inst_id: str,
    open_positions: Sequence[Mapping[str, Any]],
    raw_pending_orders: Sequence[Mapping[str, Any]],
    pending_algos: Sequence[Mapping[str, Any]],
    active_v8_rows: Sequence[Mapping[str, Any]],
) -> bool:
    """Return True if ``inst_id`` has any position or order not owned by V8."""
    own_insts = {r["symbol"] for r in active_v8_rows}
    own_cl_ids = {r.get("cl_ord_id") for r in active_v8_rows if r.get("cl_ord_id")}
    own_close_cl_ids = {
        r.get("close_cl_ord_id") for r in active_v8_rows if r.get("close_cl_ord_id")
    }
    own_stop_cl_ids = {
        r.get("stop_cl_ord_id") for r in active_v8_rows if r.get("stop_cl_ord_id")
    }
    own_stop_algo_ids = {
        r.get("stop_algo_id") for r in active_v8_rows if r.get("stop_algo_id")
    }

    for pos in open_positions:
        if pos.get("inst_id") == inst_id and _pos_dec(pos.get("size")) is not None:
            if inst_id not in own_insts:
                return True
            if pos.get("side") != "short" or pos.get("margin_mode") != "isolated":
                return True

    for order in raw_pending_orders:
        if order.get("instId") != inst_id:
            continue
        cl_id = order.get("clOrdId")
        if not cl_id or (cl_id not in own_cl_ids and cl_id not in own_close_cl_ids):
            return True

    for algo in pending_algos:
        if algo.get("instId") != inst_id:
            continue
        algo_id = algo.get("algoId")
        cl_id = algo.get("algoClOrdId") or algo.get("attachAlgoClOrdId")
        if (algo_id and algo_id in own_stop_algo_ids) or (
            cl_id and cl_id in own_stop_cl_ids
        ):
            continue
        return True

    return False


_SELECT_SETTINGS_SQL = """
SELECT exchange, env, max_orders, order_usdt, leverage,
       auto_enabled, auto_enabled_at, auto_disabled_at, auto_disabled_reason,
       coalesce(auto_consecutive_errors, 0) AS auto_consecutive_errors
FROM exchange_order_settings
WHERE exchange = 'okx' AND env = 'live'
"""

_SELECT_SWITCH_ONLY_SQL = """
SELECT auto_enabled
FROM exchange_order_settings
WHERE exchange = 'okx' AND env = 'live'
"""

_SELECT_ACTIVE_V8_ROWS_SQL = """
SELECT *
FROM trade_bot_trades
WHERE exchange = 'okx' AND env = 'live'
  AND source = 'v8'
  AND status IN ('submitting', 'pending', 'open')
ORDER BY id ASC
"""

_SELECT_UNSETTLED_CLOSED_V8_SQL = """
SELECT *
FROM trade_bot_trades
WHERE exchange = 'okx' AND env = 'live'
  AND source = 'v8'
  AND status = 'closed'
  AND trigger_checked_at IS NULL
  AND closed_at IS NOT NULL
  AND closed_at >= $1
ORDER BY closed_at ASC, id ASC
"""

_SELECT_STOP_CLEANUP_PENDING_SQL = """
SELECT *
FROM trade_bot_trades
WHERE exchange = 'okx' AND env = 'live'
  AND source = 'v8'
  AND status = 'closed'
  AND stop_cleanup_pending = TRUE
ORDER BY closed_at ASC, id ASC
"""

_SELECT_V8_TRADES_BY_ID_SQL = """
SELECT id, symbol, state, decision_bar, decided_at, entry_bar, entry_price,
       high_48h, rebound_high
FROM bn.v8_trades
WHERE id = ANY($1::bigint[])
"""

_SELECT_V8_CANDIDATES_SQL = """
SELECT v.id, v.symbol, v.state, v.decision_bar, v.decided_at,
       v.entry_bar, v.entry_price, v.high_48h, v.rebound_high
FROM bn.v8_trades v
WHERE v.state IN ('pending_entry', 'open')
  AND v.decided_at >= $1
  AND v.decided_at >= $2
  AND NOT EXISTS (
      SELECT 1 FROM trade_bot_trades t
      WHERE t.v8_trade_id = v.id
  )
ORDER BY v.decision_bar ASC, v.symbol ASC
"""

_INSERT_V8_SKIPPED_SQL = """
INSERT INTO trade_bot_trades (
    exchange, env, signal_hour, symbol, binance_symbol, okx_price_mult,
    side, cl_ord_id, source, v8_trade_id, status, skip_reason,
    margin_usdt, requested_leverage, entry_spread_bps, entry_impact_bps
)
VALUES (
    'okx', 'live', $1, $2, $3, $4,
    'short', $5, 'v8', $6, 'skipped', $7,
    $8, $9, $10, $11
)
ON CONFLICT DO NOTHING
"""

_INSERT_V8_SUBMITTING_SQL = """
INSERT INTO trade_bot_trades (
    exchange, env, signal_hour, symbol, binance_symbol, okx_price_mult,
    side, cl_ord_id, stop_cl_ord_id, account_uid, source, v8_trade_id,
    status, size, ct_val, ref_px, sl_px,
    requested_leverage, used_leverage, leverage_reason, margin_usdt, pos_mode,
    entry_spread_bps, entry_impact_bps
)
VALUES (
    'okx', 'live', $1, $2, $3, $4,
    'short', $5, $6, $7, 'v8', $8,
    'submitting', $9, $10, $11, $12,
    $13, $14, $15, $16, $17,
    $18, $19
)
RETURNING id
"""

_DISABLE_SWITCH_SQL = """
UPDATE exchange_order_settings
SET auto_enabled = FALSE,
    auto_disabled_at = CASE WHEN auto_enabled THEN now() ELSE auto_disabled_at END,
    auto_disabled_reason = CASE
        WHEN auto_enabled THEN $1
        ELSE auto_disabled_reason
    END
WHERE exchange = 'okx' AND env = 'live'
"""

_RESET_ERRORS_SQL = """
UPDATE exchange_order_settings
SET auto_consecutive_errors = 0
WHERE exchange = 'okx' AND env = 'live'
"""

_INCREMENT_ERRORS_SQL = """
UPDATE exchange_order_settings
SET auto_consecutive_errors = coalesce(auto_consecutive_errors, 0) + 1
WHERE exchange = 'okx' AND env = 'live'
RETURNING auto_consecutive_errors
"""


async def _update_trade(pool, trade_id: int, **fields: Any) -> None:
    assignments = ", ".join(
        f"{name} = ${idx}" for idx, name in enumerate(fields, start=2)
    )
    sql = f"UPDATE trade_bot_trades SET {assignments}, updated_at = now() WHERE id = $1"
    async with pool.acquire(timeout=2) as db:
        await db.execute(sql, trade_id, *fields.values())


@dataclass
class _DeferredTransientSkip:
    cand: dict[str, Any]
    decided_at: datetime
    okx_symbol: str | None
    price_mult: int | None
    skip_reason: str
    margin_usdt: Decimal | None
    requested_leverage: int | None


@dataclass
class TickReport:
    db_ok: bool = False
    key_ok: bool = False
    entries_submitted: int = 0
    entries_skipped: int = 0
    closes_sent: int = 0
    adopted: int = 0
    stop_missing_triggered: int = 0
    history_backfilled: int = 0
    exchange_outage: bool = False


class V8OrderRunner:
    """One-tick & loop coordinator for V8 automated OKX short orders."""

    def __init__(
        self,
        settings: Any,
        *,
        client_factory: Callable[[Any, Any], OkxAdapter] = create_v8_okx_client,
    ):
        self.settings = settings
        self._client_factory = client_factory
        self.catalog: dict[str, dict[str, Any]] = {}
        self.catalog_until: float = 0.0
        self.backoff_index: int = 0
        self._deferred_skips: dict[int, _DeferredTransientSkip] = {}
        self._stop_check_last_tick_at: dict[int, datetime] = {}

    def next_sleep_seconds(self) -> float:
        if self.backoff_index <= 0:
            return LOOP_INTERVAL_SECONDS
        idx = min(self.backoff_index - 1, len(BACKOFF_SCHEDULE_SECONDS) - 1)
        return BACKOFF_SCHEDULE_SECONDS[idx]

    def _bump_backoff(self) -> None:
        self.backoff_index = min(self.backoff_index + 1, len(BACKOFF_SCHEDULE_SECONDS))

    def _reset_backoff(self) -> None:
        self.backoff_index = 0

    async def _ensure_catalog(self, client: OkxAdapter) -> dict[str, dict[str, Any]]:
        now_mono = monotonic()
        if now_mono >= self.catalog_until or not self.catalog:
            rows = await client.instruments()
            self.catalog = {
                row["instId"]: row for row in rows if isinstance(row.get("instId"), str)
            }
            self.catalog_until = now_mono + CATALOG_TTL_SECONDS
        return self.catalog

    async def _record_order_error(self, pool) -> bool:
        """Increment consecutive order-call error counter; trip switch at 3."""
        async with pool.acquire(timeout=2) as db:
            async with db.transaction():
                cnt = await db.fetchval(_INCREMENT_ERRORS_SQL)
                if cnt is not None and int(cnt) >= MAX_CONSECUTIVE_ORDER_ERRORS:
                    await db.execute(_DISABLE_SWITCH_SQL, "exchange_errors")
                    log.warning(
                        "v8_orders breaker tripped after %s consecutive order errors",
                        cnt,
                    )
                    return True
        return False

    async def _reset_order_errors(self, pool) -> None:
        try:
            async with pool.acquire(timeout=2) as db:
                await db.execute(_RESET_ERRORS_SQL)
        except Exception:
            log.debug("Failed to reset auto_consecutive_errors", exc_info=True)

    async def _disable_switch(self, pool, reason: str) -> None:
        async with pool.acquire(timeout=2) as db:
            await db.execute(_DISABLE_SWITCH_SQL, reason)
        log.warning("v8_orders turned switch OFF reason=%s", reason)

    async def _insert_skip(
        self,
        pool,
        v8_row: Mapping[str, Any],
        *,
        okx_symbol: str | None,
        price_mult: int | None,
        skip_reason: str,
        margin_usdt: Decimal | None,
        requested_leverage: int | None,
        spread_bps: Decimal | None = None,
        impact_bps: Decimal | None = None,
    ) -> None:
        v8_id = int(v8_row["id"])
        self._deferred_skips.pop(v8_id, None)
        bn_symbol = str(v8_row["symbol"])
        symbol_col = okx_symbol or bn_symbol
        async with pool.acquire(timeout=2) as db:
            await db.execute(
                _INSERT_V8_SKIPPED_SQL,
                v8_row["decision_bar"],
                symbol_col,
                bn_symbol,
                price_mult,
                v8_entry_cl_ord_id(v8_id),
                v8_id,
                skip_reason,
                margin_usdt,
                requested_leverage,
                spread_bps,
                impact_bps,
            )

    async def _record_or_defer_skip(
        self,
        pool,
        cand: Mapping[str, Any],
        *,
        decided_at: datetime,
        now: datetime,
        okx_symbol: str | None,
        price_mult: int | None,
        skip_reason: str,
        margin_usdt: Decimal | None,
        requested_leverage: int | None,
        report: TickReport,
        spread_bps: Decimal | None = None,
        impact_bps: Decimal | None = None,
    ) -> None:
        v8_id = int(cand["id"])
        if skip_reason in TRANSIENT_SKIP_REASONS and now - decided_at <= timedelta(
            seconds=ENTRY_MAX_AGE_SECONDS
        ):
            self._deferred_skips[v8_id] = _DeferredTransientSkip(
                cand=dict(cand),
                decided_at=decided_at,
                okx_symbol=okx_symbol,
                price_mult=price_mult,
                skip_reason=skip_reason,
                margin_usdt=margin_usdt,
                requested_leverage=requested_leverage,
            )
            return
        await self._insert_skip(
            pool,
            cand,
            okx_symbol=okx_symbol,
            price_mult=price_mult,
            skip_reason=skip_reason,
            margin_usdt=margin_usdt,
            requested_leverage=requested_leverage,
            spread_bps=spread_bps,
            impact_bps=impact_bps,
        )
        report.entries_skipped += 1

    async def _flush_expired_deferred_skips(
        self, pool, *, now: datetime, report: TickReport
    ) -> None:
        expired_ids = [
            v8_id
            for v8_id, item in self._deferred_skips.items()
            if now - item.decided_at > timedelta(seconds=ENTRY_MAX_AGE_SECONDS)
        ]
        for v8_id in expired_ids:
            item = self._deferred_skips.pop(v8_id, None)
            if item is None:
                continue
            await self._insert_skip(
                pool,
                item.cand,
                okx_symbol=item.okx_symbol,
                price_mult=item.price_mult,
                skip_reason=item.skip_reason,
                margin_usdt=item.margin_usdt,
                requested_leverage=item.requested_leverage,
            )
            report.entries_skipped += 1

    async def _fetch_pending_algos(
        self, client: OkxAdapter
    ) -> list[dict[str, Any]] | None:
        """Read all live conditional/oco algos. Never swallow errors -> return None."""
        algos: list[dict[str, Any]] = []
        seen: set[str] = set()
        for ord_type in ("conditional", "oco"):
            try:
                rows = await client.pending_algo_orders(ord_type=ord_type)
            except (OkxError, OkxUnavailable) as exc:
                log.warning(
                    "v8_orders pending_algo_orders(%s) failed: %s", ord_type, exc
                )
                return None
            for row in rows:
                aid = str(row.get("algoId") or "")
                key = aid or f"{row.get('instId')}:{row.get('algoClOrdId')}"
                if key not in seen:
                    seen.add(key)
                    algos.append(row)
        return algos

    async def _cancel_own_stops(
        self,
        client: OkxAdapter,
        *,
        symbol: str,
        stop_cl_ord_id: str | None,
        stop_algo_id: str | None,
        pending_algos: Sequence[Mapping[str, Any]] | None,
    ) -> bool:
        """Cancel own leftover stops; return True ONLY when confirmed none remain."""
        if pending_algos is not None:
            leftover = find_own_leftover_stops(
                pending_algos, symbol, stop_cl_ord_id, stop_algo_id
            )
            if not leftover:
                return True
        elif stop_algo_id:
            leftover = [{"algoId": stop_algo_id, "instId": symbol}]
        else:
            # pending_algos is None and no stop_algo_id -> cannot confirm none remain
            return False
        try:
            await client.cancel_algos(leftover)
        except (OkxError, OkxUnavailable) as exc:
            log.warning(
                "v8_orders cancel leftover stop failed symbol=%s err=%s", symbol, exc
            )
            return False
        # Require a subsequent pending_algos snapshot to confirm zero own stops remain.
        return False

    async def _inspect_own_stop_history(
        self,
        client: OkxAdapter,
        *,
        symbol: str,
        stop_cl_ord_id: str | None,
        stop_algo_id: str | None,
    ) -> tuple[str, Decimal, Mapping[str, Any] | None, Mapping[str, Any] | None]:
        """Inspect OKX algo history for our own stop and resolve any child order.

        Returns ``(state, stop_filled_sz, algo_row, child_ord_row)`` where ``state``:
          - ``'fired_terminal'``: stop effective and child order terminal (or
            verified positive ``actualSz``); ``stop_filled_sz`` is verified fill.
          - ``'fired_in_flight'``: stop effective and child order still live or
            partially_filled.
          - ``'fired_unresolvable'``: stop effective but no resolvable child
            order and no positive ``actualSz`` (never fall back to sz/filled_sz).
          - ``'order_failed'``: stop failed to place child order -> missing at once.
          - ``'missing'``: explicitly canceled or not found anywhere.
          - ``'read_error'``: OKX read failed -> never counts towards timeouts.
        """
        if not stop_cl_ord_id and not stop_algo_id:
            return "missing", Decimal("0"), None, None

        for query_state in ("effective", "order_failed", "canceled"):
            for ord_type in ("conditional", "oco"):
                try:
                    rows = await client.algo_history(
                        symbol,
                        ord_type=ord_type,
                        state=query_state,
                        algo_cl_ord_id=stop_cl_ord_id,
                    )
                except (OkxError, OkxUnavailable) as exc:
                    log.warning(
                        "v8_orders algo_history(%s,%s) failed symbol=%s err=%s",
                        ord_type,
                        query_state,
                        symbol,
                        exc,
                    )
                    return "read_error", Decimal("0"), None, None
                for algo in rows:
                    if not _algo_matches_ours(
                        algo, symbol, stop_cl_ord_id, stop_algo_id
                    ):
                        continue
                    if query_state == "order_failed":
                        return "order_failed", Decimal("0"), algo, None
                    if query_state == "canceled":
                        return "missing", Decimal("0"), algo, None

                    # query_state == "effective": verify child order / actualSz.
                    stop_ord_id = algo.get("ordId")
                    if isinstance(stop_ord_id, str) and stop_ord_id.strip():
                        try:
                            ord_row = await client.order(
                                symbol, ord_id=stop_ord_id.strip()
                            )
                        except (OkxError, OkxUnavailable) as exc:
                            log.warning(
                                "v8_orders stop order lookup failed sym=%s err=%s",
                                symbol,
                                exc,
                            )
                            return "read_error", Decimal("0"), None, None
                        if ord_row is not None:
                            ord_state = str(ord_row.get("state") or "").strip().lower()
                            if ord_state in {"live", "partially_filled"}:
                                return "fired_in_flight", Decimal("0"), algo, ord_row
                            stop_filled = _dec(ord_row.get("accFillSz")) or Decimal("0")
                            return "fired_terminal", stop_filled, algo, ord_row

                    # No ordId or child order not found: trust ONLY positive actualSz!
                    actual_sz = _pos_dec(algo.get("actualSz"))
                    if actual_sz is not None:
                        return "fired_terminal", actual_sz, algo, None
                    return "fired_unresolvable", Decimal("0"), algo, None
        return "missing", Decimal("0"), None, None

    async def _classify_closed_history_reason(
        self,
        client: OkxAdapter,
        row: Mapping[str, Any],
        matched_hist: Mapping[str, Any],
    ) -> str:
        """Classify OKX positions-history type: 3/5=liquidation, 2=sl or manual."""
        close_type = str(matched_hist.get("type") or "")
        if close_type in {"3", "5"}:
            return "liquidation"
        if close_type == "2":
            stop_state, stop_filled, _, _ = await self._inspect_own_stop_history(
                client,
                symbol=str(row["symbol"]),
                stop_cl_ord_id=row.get("stop_cl_ord_id"),
                stop_algo_id=row.get("stop_algo_id"),
            )
            if stop_state == "fired_terminal" and stop_filled > 0:
                return "sl"
            if stop_state in {"read_error", "fired_in_flight", "fired_unresolvable"}:
                return "unknown"
            return "manual"
        return "unknown"

    async def _execute_tracked_close(
        self,
        pool: Any,
        client: OkxAdapter,
        row: dict[str, Any],
        *,
        pos_size: Decimal | None,
        pos_mode: str,
        filled_sz: Decimal,
        exit_reason: str,
        pending_algos: Sequence[Mapping[str, Any]] | None,
        now: datetime,
        report: TickReport,
    ) -> None:
        """Close strictly ``filled_sz - closed_sz`` using persisted clOrdId."""
        trade_id = int(row["id"])
        v8_id = int(row["v8_trade_id"])
        symbol = str(row["symbol"])
        closed_sz = _dec(row.get("closed_sz")) or Decimal("0")
        close_attempts = int(row.get("close_attempts") or 0)
        last_close_cl = row.get("close_cl_ord_id")
        eff_reason = row.get("exit_reason") or exit_reason

        # 1) Resolve any previously submitted close order BEFORE sending another!
        if isinstance(last_close_cl, str) and last_close_cl:
            try:
                last_close = await client.order(symbol, cl_ord_id=last_close_cl)
            except (OkxError, OkxUnavailable) as exc:
                log.warning(
                    "v8_orders close lookup failed symbol=%s cl=%s err=%s",
                    symbol,
                    last_close_cl,
                    exc,
                )
                return
            if last_close is not None:
                st = str(last_close.get("state") or "").lower()
                if st in {"live", "partially_filled"}:
                    if row.get("close_unknown_since") is not None:
                        await _update_trade(pool, trade_id, close_unknown_since=None)
                        row["close_unknown_since"] = None
                    return
                add_filled = _dec(last_close.get("accFillSz")) or Decimal("0")
                closed_sz = closed_sz + add_filled
                await _update_trade(
                    pool,
                    trade_id,
                    closed_sz=closed_sz,
                    close_cl_ord_id=None,
                    close_unknown_since=None,
                )
                row["closed_sz"] = closed_sz
                row["close_cl_ord_id"] = None
                row["close_unknown_since"] = None
            else:
                # Point 3: wait for a second not-found >= 10s later before resending!
                unknown_since = row.get("close_unknown_since")
                if unknown_since is None:
                    await _update_trade(pool, trade_id, close_unknown_since=now)
                    row["close_unknown_since"] = now
                    return
                if now - _to_utc(unknown_since) < timedelta(
                    seconds=CLOSE_UNKNOWN_GRACE_SECONDS
                ):
                    return
                await _update_trade(
                    pool,
                    trade_id,
                    close_cl_ord_id=None,
                    close_unknown_since=None,
                )
                row["close_cl_ord_id"] = None
                row["close_unknown_since"] = None

        remaining = filled_sz - closed_sz
        if remaining <= 0:
            # Our entire filled size is closed, whatever manual position remains!
            stop_confirmed_clear = await self._cancel_own_stops(
                client,
                symbol=symbol,
                stop_cl_ord_id=row.get("stop_cl_ord_id"),
                stop_algo_id=row.get("stop_algo_id"),
                pending_algos=pending_algos,
            )
            await _update_trade(
                pool,
                trade_id,
                status="closed",
                closed_at=now,
                exit_reason=eff_reason,
                closed_sz=closed_sz,
                close_cl_ord_id=None,
                close_unknown_since=None,
                stop_missing_since=None,
                missing_since=None,
                stop_cleanup_pending=not stop_confirmed_clear,
            )
            return

        # 2) Persist next attempt & clOrdId BEFORE sending close order!
        send_sz = (
            min(pos_size, remaining)
            if pos_size is not None and pos_size > 0
            else remaining
        )
        next_attempt = close_attempts + 1
        next_cl_id = v8_close_cl_ord_id(v8_id, next_attempt)
        await _update_trade(
            pool,
            trade_id,
            close_attempts=next_attempt,
            close_cl_ord_id=next_cl_id,
            close_unknown_since=None,
            close_requested_at=row.get("close_requested_at") or now,
            exit_reason=eff_reason,
            stop_missing_since=None,
        )
        row["close_attempts"] = next_attempt
        row["close_cl_ord_id"] = next_cl_id
        row["close_unknown_since"] = None

        pos_side = "short" if pos_mode == "long_short_mode" else None
        reduce_only = pos_mode == "net_mode"
        try:
            await client.place_market_close(
                symbol,
                "buy",
                pos_side,
                send_sz,
                next_cl_id,
                reduce_only=reduce_only,
            )
            report.closes_sent += 1
        except OkxError as exc:
            # Rejected close may be retried on the next loop.
            log.warning(
                "v8_orders close rejected symbol=%s sz=%s cl=%s err=%s",
                symbol,
                send_sz,
                next_cl_id,
                exc,
            )
            await _update_trade(
                pool, trade_id, close_cl_ord_id=None, close_unknown_since=None
            )
            row["close_cl_ord_id"] = None
            row["close_unknown_since"] = None
        except OkxUnavailable as exc:
            # Ambiguous close -> keep close_cl_ord_id persisted; next loop resolves!
            log.warning(
                "v8_orders close ambiguous symbol=%s sz=%s cl=%s err=%s",
                symbol,
                send_sz,
                next_cl_id,
                exc,
            )

    async def tick(
        self,
        pool: Any,
        *,
        now: datetime | None = None,
    ) -> TickReport:
        """Run one full reconciliation + entry cycle without holding DB tx on OKX."""
        as_of = _to_utc(now or datetime.now(UTC))
        report = TickReport()

        # Phase 0: short DB reads (no tx held)
        history_cutoff = as_of - timedelta(minutes=HISTORY_POLL_WINDOW_MINUTES)
        async with pool.acquire(timeout=2) as db:
            settings_row = await db.fetchrow(_SELECT_SETTINGS_SQL)
            active_rows = [dict(r) for r in await db.fetch(_SELECT_ACTIVE_V8_ROWS_SQL)]
            unsettled_closed = [
                dict(r)
                for r in await db.fetch(_SELECT_UNSETTLED_CLOSED_V8_SQL, history_cutoff)
            ]
            cleanup_pending = [
                dict(r) for r in await db.fetch(_SELECT_STOP_CLEANUP_PENDING_SQL)
            ]
        report.db_ok = True

        saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", "live")
        report.key_ok = saved is not None

        settings_map = dict(settings_row) if settings_row is not None else {}
        switch_on = bool(settings_map.get("auto_enabled"))

        # Flush any transient skips whose 90 s entry window expired.
        await self._flush_expired_deferred_skips(pool, now=as_of, report=report)

        # Switch OFF and no active/unsettled/cleanup rows -> zero OKX calls!
        if (
            not switch_on
            and not active_rows
            and not unsettled_closed
            and not cleanup_pending
        ):
            self._reset_backoff()
            return report

        if saved is None:
            log.warning("v8_orders: OKX live key not configured")
            return report

        client = self._client_factory(self.settings, saved.keys)

        # Phase 1 exchange reads ONLY what exits/stop-check need (Point 6:
        # never depend on catalog, balance, tiers, mark, or account_config!).
        try:
            positions = await client.positions()
        except (OkxUnavailable, OkxError) as exc:
            log.warning("v8_orders positions read failed: %s", exc)
            self._bump_backoff()
            report.exchange_outage = True
            return report

        pending_algos = await self._fetch_pending_algos(client)
        if pending_algos is None:
            self._bump_backoff()
            report.exchange_outage = True
        else:
            self._reset_backoff()
        open_positions = [p for p in positions if _pos_dec(p.get("size")) is not None]

        # Post-close orphan stop cleanup retry (Audit #5).
        if cleanup_pending and pending_algos is not None:
            await self._retry_pending_stop_cleanups(
                pool, client, cleanup_rows=cleanup_pending, pending_algos=pending_algos
            )

        # Backfill exit_px/pnl/reason for recently closed rows (up to 10 min, Point 3)
        if unsettled_closed:
            await self._poll_closed_history(
                pool,
                client,
                unsettled_closed=unsettled_closed,
                now=as_of,
                report=report,
            )

        # Phase 1: Reconcile active V8 rows (works with switch OFF or breaker tripped).
        if active_rows:
            fallback_pos_mode: str | None = None
            if any(not r.get("pos_mode") for r in active_rows):
                try:
                    cfg = await client.account_config()
                    cand_mode = str(cfg.get("pos_mode") or "")
                    if cand_mode in {"long_short_mode", "net_mode"}:
                        fallback_pos_mode = cand_mode
                except (OkxUnavailable, OkxError):
                    fallback_pos_mode = None

            v8_ids = [
                int(r["v8_trade_id"])
                for r in active_rows
                if r.get("v8_trade_id") is not None
            ]
            v8_by_id: dict[int, dict[str, Any]] = {}
            if v8_ids:
                async with pool.acquire(timeout=2) as db:
                    for row in await db.fetch(_SELECT_V8_TRADES_BY_ID_SQL, v8_ids):
                        v8_by_id[int(row["id"])] = dict(row)

            await self._reconcile_active_rows(
                pool,
                client,
                active_rows=active_rows,
                v8_by_id=v8_by_id,
                open_positions=open_positions,
                pending_algos=pending_algos,
                fallback_pos_mode=fallback_pos_mode,
                now=as_of,
                report=report,
            )

        # Phase 2: New entries ONLY while switch is ON and stop/algo state is known!
        if pending_algos is None:
            return report

        async with pool.acquire(timeout=2) as db:
            fresh_settings_row = await db.fetchrow(_SELECT_SETTINGS_SQL)
            active_rows = [dict(r) for r in await db.fetch(_SELECT_ACTIVE_V8_ROWS_SQL)]

        if fresh_settings_row is None:
            return report
        fresh_settings = dict(fresh_settings_row)
        if not bool(fresh_settings.get("auto_enabled")):
            return report
        auto_enabled_at = fresh_settings.get("auto_enabled_at")
        if not isinstance(auto_enabled_at, datetime):
            return report

        cutoff_decided = as_of - timedelta(seconds=ENTRY_MAX_AGE_SECONDS)
        async with pool.acquire(timeout=2) as db:
            candidates = [
                dict(r)
                for r in await db.fetch(
                    _SELECT_V8_CANDIDATES_SQL,
                    _to_utc(auto_enabled_at),
                    cutoff_decided,
                )
            ]
        if not candidates:
            return report

        # Entry-only reads (Point 6 & Audit #4: re-fetch fresh positions & algos!).
        try:
            acct_cfg = await client.account_config()
            positions = await client.positions()
            raw_pending_orders = await client.raw_pending_orders()
            balance = await client.balance()
        except (OkxUnavailable, OkxError) as exc:
            log.warning("v8_orders entry prerequisites read failed: %s", exc)
            self._bump_backoff()
            report.exchange_outage = True
            return report

        fresh_algos = await self._fetch_pending_algos(client)
        if fresh_algos is None:
            self._bump_backoff()
            report.exchange_outage = True
            return report
        pending_algos = fresh_algos
        open_positions = [p for p in positions if _pos_dec(p.get("size")) is not None]

        try:
            catalog = await self._ensure_catalog(client)
        except (OkxUnavailable, OkxError) as exc:
            log.warning("v8_orders catalog read failed: %s", exc)
            self._bump_backoff()
            report.exchange_outage = True
            for cand in candidates:
                await self._record_or_defer_skip(
                    pool,
                    cand,
                    decided_at=_to_utc(cand["decided_at"]),
                    now=as_of,
                    okx_symbol=None,
                    price_mult=None,
                    skip_reason="catalog_unavailable",
                    margin_usdt=_dec(fresh_settings["order_usdt"]),
                    requested_leverage=int(fresh_settings["leverage"]),
                    report=report,
                )
            return report

        key_err = validate_live_key_config(saved, acct_cfg)
        if key_err is not None:
            log.warning("v8_orders key invalid for new entries: %s", key_err)
            return report
        pos_mode = str(acct_cfg.get("pos_mode") or "")
        if pos_mode not in {"long_short_mode", "net_mode"}:
            log.warning("v8_orders unsupported pos_mode=%r", pos_mode)
            return report

        avail_usdt = _dec(balance.get("avail_usdt")) or Decimal("0")
        user_max_orders = int(fresh_settings["max_orders"])
        user_order_usdt = _dec(fresh_settings["order_usdt"]) or Decimal("0")
        user_leverage = int(fresh_settings["leverage"])
        if user_max_orders < 1 or user_order_usdt <= 0 or user_leverage < 1:
            return report

        await self._process_candidates(
            pool,
            client,
            candidates=candidates,
            catalog=catalog,
            open_positions=open_positions,
            raw_pending_orders=raw_pending_orders,
            pending_algos=pending_algos,
            active_rows=active_rows,
            avail_usdt=avail_usdt,
            user_max_orders=user_max_orders,
            user_order_usdt=user_order_usdt,
            user_leverage=user_leverage,
            auto_enabled_at=_to_utc(auto_enabled_at),
            pos_mode=pos_mode,
            account_uid=saved.uid,
            now=as_of,
            report=report,
        )
        return report

    def _find_short_position(
        self, open_positions: Sequence[Mapping[str, Any]], inst_id: str
    ) -> Mapping[str, Any] | None:
        for pos in open_positions:
            if (
                pos.get("inst_id") == inst_id
                and pos.get("side") == "short"
                and pos.get("margin_mode") == "isolated"
                and _pos_dec(pos.get("size")) is not None
            ):
                return pos
        return None

    async def _poll_closed_history(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        unsettled_closed: Sequence[dict[str, Any]],
        now: datetime,
        report: TickReport,
    ) -> None:
        for row in unsettled_closed:
            symbol = str(row["symbol"])
            try:
                hist = await client.positions_history(symbol)
            except (OkxError, OkxUnavailable):
                continue
            matched = self._match_closed_history(row, hist)
            if matched is None:
                continue
            exit_px = _pos_dec(matched.get("closeAvgPx"))
            pnl_usdt = _dec(matched.get("realizedPnl"))
            fee_usdt = _dec(matched.get("fee"))
            funding_usdt = _dec(matched.get("fundingFee"))
            exit_reason = row.get("exit_reason")
            trigger_checked_at: datetime | None = now
            if exit_reason in (None, "unknown"):
                classified = await self._classify_closed_history_reason(
                    client, row, matched
                )
                exit_reason = classified
                if classified == "unknown":
                    trigger_checked_at = None
            await _update_trade(
                pool,
                int(row["id"]),
                exit_px=exit_px,
                pnl_usdt=pnl_usdt,
                fee_usdt=fee_usdt,
                funding_usdt=funding_usdt,
                exit_reason=exit_reason,
                trigger_checked_at=trigger_checked_at,
            )
            report.history_backfilled += 1

    async def _retry_pending_stop_cleanups(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        cleanup_rows: Sequence[dict[str, Any]],
        pending_algos: Sequence[Mapping[str, Any]],
    ) -> None:
        """Retry orphan stop cancellation until pending_algos confirms none remain."""
        for row in cleanup_rows:
            trade_id = int(row["id"])
            symbol = str(row["symbol"])
            leftover = find_own_leftover_stops(
                pending_algos,
                symbol,
                row.get("stop_cl_ord_id"),
                row.get("stop_algo_id"),
            )
            if not leftover:
                await _update_trade(pool, trade_id, stop_cleanup_pending=False)
                continue
            try:
                await client.cancel_algos(leftover)
            except (OkxError, OkxUnavailable) as exc:
                log.warning(
                    "v8_orders retry stop cleanup failed symbol=%s err=%s", symbol, exc
                )

    async def _reconcile_active_rows(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        active_rows: Sequence[dict[str, Any]],
        v8_by_id: Mapping[int, Mapping[str, Any]],
        open_positions: Sequence[Mapping[str, Any]],
        pending_algos: Sequence[Mapping[str, Any]] | None,
        fallback_pos_mode: str | None,
        now: datetime,
        report: TickReport,
    ) -> None:
        for row in active_rows:
            trade_id = int(row["id"])
            v8_id = int(row["v8_trade_id"])
            symbol = str(row["symbol"])
            status = str(row["status"])
            raw_row_mode = row.get("pos_mode")
            row_pos_mode: str | None = (
                str(raw_row_mode)
                if raw_row_mode in {"long_short_mode", "net_mode"}
                else (
                    fallback_pos_mode
                    if fallback_pos_mode in {"long_short_mode", "net_mode"}
                    else None
                )
            )
            if raw_row_mode is None and row_pos_mode is not None:
                await _update_trade(pool, trade_id, pos_mode=row_pos_mode)
                row["pos_mode"] = row_pos_mode

            v8_trade = v8_by_id.get(v8_id)
            v8_state = str(v8_trade["state"]) if v8_trade else "open"
            v8_decided_at = (
                _to_utc(v8_trade["decided_at"])
                if v8_trade and isinstance(v8_trade.get("decided_at"), datetime)
                else None
            )
            v8_wants_exit = v8_state in {"pending_exit", "closed", "cancelled"}
            exit_reason_for_v8 = "cancelled" if v8_state == "cancelled" else "signal"
            pos = self._find_short_position(open_positions, symbol)
            sl_px = _pos_dec(row.get("sl_px"))

            if status in {"submitting", "pending"}:
                await self._reconcile_unresolved_row(
                    pool,
                    client,
                    row=row,
                    pos=pos,
                    pending_algos=pending_algos,
                    v8_wants_exit=v8_wants_exit,
                    v8_decided_at=v8_decided_at,
                    exit_reason_for_v8=exit_reason_for_v8,
                    pos_mode=row_pos_mode,
                    now=now,
                    report=report,
                )
                continue

            # status == 'open'
            if pos is None:
                # Point 3: Position may lag right after fill -> close ONLY if
                # positions-history confirms close OR absent in two snapshots >= 15s!
                try:
                    hist = await client.positions_history(symbol)
                except (OkxError, OkxUnavailable):
                    hist = []
                matched_hist = self._match_closed_history(row, hist)
                missing_since = row.get("missing_since")
                if matched_hist is None:
                    if missing_since is None:
                        await _update_trade(pool, trade_id, missing_since=now)
                        continue
                    if now - _to_utc(missing_since) < timedelta(
                        seconds=POSITION_ABSENT_GRACE_SECONDS
                    ):
                        continue

                # Confirmed gone: cancel ONLY our own leftover stop(s).
                stop_confirmed_clear = await self._cancel_own_stops(
                    client,
                    symbol=symbol,
                    stop_cl_ord_id=row.get("stop_cl_ord_id"),
                    stop_algo_id=row.get("stop_algo_id"),
                    pending_algos=pending_algos,
                )

                exit_reason = row.get("exit_reason")
                exit_px = None
                pnl_usdt = None
                fee_usdt = None
                funding_usdt = None
                trigger_checked_at = None
                if matched_hist is not None:
                    exit_px = _pos_dec(matched_hist.get("closeAvgPx"))
                    pnl_usdt = _dec(matched_hist.get("realizedPnl"))
                    fee_usdt = _dec(matched_hist.get("fee"))
                    funding_usdt = _dec(matched_hist.get("fundingFee"))
                    trigger_checked_at = now
                    if exit_reason is None:
                        classified = await self._classify_closed_history_reason(
                            client, row, matched_hist
                        )
                        exit_reason = classified
                        if classified == "unknown":
                            trigger_checked_at = None
                elif exit_reason is None:
                    # Point 3: unknown until positions-history confirms!
                    exit_reason = "unknown"

                await _update_trade(
                    pool,
                    trade_id,
                    status="closed",
                    closed_at=now,
                    exit_reason=exit_reason,
                    exit_px=exit_px,
                    pnl_usdt=pnl_usdt,
                    fee_usdt=fee_usdt,
                    funding_usdt=funding_usdt,
                    trigger_checked_at=trigger_checked_at,
                    stop_missing_since=None,
                    missing_since=None,
                    close_cl_ord_id=None,
                    close_unknown_since=None,
                    stop_cleanup_pending=not stop_confirmed_clear,
                )
                continue

            # Position is open on OKX!
            if row.get("missing_since") is not None:
                await _update_trade(pool, trade_id, missing_since=None)
                row["missing_since"] = None

            pos_size = _pos_dec(pos.get("size")) or Decimal("0")
            # Audit #8b: bound filled_sz fallback to min(pos_size, row['size'])
            row_filled = _pos_dec(row.get("filled_sz"))
            row_ordered = _pos_dec(row.get("size"))
            if row_filled is not None:
                filled_sz = row_filled
            elif row_ordered is not None:
                filled_sz = min(pos_size, row_ordered)
            else:
                filled_sz = pos_size

            liq_px = _dec(pos.get("liq_px"))
            if liq_px is not None and row.get("liq_px") != liq_px:
                await _update_trade(pool, trade_id, liq_px=liq_px)

            # Check liqPx safety (Point 3 of B_OK)
            if row.get("close_requested_at") is None and not is_liq_beyond_stop_short(
                liq_px, sl_px
            ):
                if row_pos_mode is None:
                    log.error(
                        "v8_orders pos_mode unknown; deferring close symbol=%s id=%s",
                        symbol,
                        trade_id,
                    )
                    continue
                await self._execute_tracked_close(
                    pool,
                    client,
                    row,
                    pos_size=pos_size,
                    pos_mode=row_pos_mode,
                    filled_sz=filled_sz,
                    exit_reason="liq_inside_stop",
                    pending_algos=pending_algos,
                    now=now,
                    report=report,
                )
                continue

            # Check V8 rule exit or pending retry close (Point 4)
            if v8_wants_exit or row.get("close_requested_at") is not None:
                if row_pos_mode is None:
                    log.error(
                        "v8_orders pos_mode unknown; deferring close symbol=%s id=%s",
                        symbol,
                        trade_id,
                    )
                    continue
                await self._execute_tracked_close(
                    pool,
                    client,
                    row,
                    pos_size=pos_size,
                    pos_mode=row_pos_mode,
                    filled_sz=filled_sz,
                    exit_reason=exit_reason_for_v8,
                    pending_algos=pending_algos,
                    now=now,
                    report=report,
                )
                continue

            # Stop watchdog (Point 2 & B_OK Point 5 & Audit #2):
            # If pending_algos failed to load, stop state is unknown -> no action.
            if pending_algos is None:
                continue

            covering = find_covering_stop_algo(
                pending_algos,
                symbol,
                row.get("stop_cl_ord_id"),
                row.get("stop_algo_id"),
                filled_sz,
                liq_px=liq_px,
            )
            if covering is not None:
                self._stop_check_last_tick_at.pop(trade_id, None)
                updates: dict[str, Any] = {}
                if row.get("stop_missing_since") is not None:
                    updates["stop_missing_since"] = None
                algo_id = covering.get("algoId")
                if algo_id and row.get("stop_algo_id") != algo_id:
                    updates["stop_algo_id"] = str(algo_id)
                if updates:
                    await _update_trade(pool, trade_id, **updates)
            else:
                # Before any stop_missing action, inspect our own stop in OKX history!
                (
                    stop_state,
                    stop_filled,
                    stop_algo,
                    child_ord,
                ) = await self._inspect_own_stop_history(
                    client,
                    symbol=symbol,
                    stop_cl_ord_id=row.get("stop_cl_ord_id"),
                    stop_algo_id=row.get("stop_algo_id"),
                )
                prev_tick = self._stop_check_last_tick_at.get(trade_id)
                self._stop_check_last_tick_at[trade_id] = now

                if stop_state == "read_error":
                    # Failed read NEVER counts towards 15s / 30s bounds!
                    existing_since = row.get("stop_missing_since")
                    if existing_since is not None and prev_tick is not None:
                        delta = now - prev_tick
                        if delta > timedelta(0):
                            shifted = _to_utc(existing_since) + delta
                            await _update_trade(
                                pool, trade_id, stop_missing_since=shifted
                            )
                            row["stop_missing_since"] = shifted
                    continue

                if stop_state == "order_failed":
                    # Lead ruling: algo state 'order_failed' = missing at once!
                    self._stop_check_last_tick_at.pop(trade_id, None)
                    if row_pos_mode is not None:
                        await self._execute_tracked_close(
                            pool,
                            client,
                            row,
                            pos_size=pos_size,
                            pos_mode=row_pos_mode,
                            filled_sz=filled_sz,
                            exit_reason="stop_missing",
                            pending_algos=pending_algos,
                            now=now,
                            report=report,
                        )
                    await self._disable_switch(pool, "stop_missing")
                    report.stop_missing_triggered += 1
                    continue

                if stop_state == "fired_terminal":
                    self._stop_check_last_tick_at.pop(trade_id, None)
                    prev_closed = _dec(row.get("closed_sz")) or Decimal("0")
                    new_closed = prev_closed + stop_filled
                    if filled_sz - new_closed <= 0:
                        stop_exit_px = (
                            _pos_dec(child_ord.get("avgPx"))
                            if child_ord is not None
                            else None
                        ) or (
                            _pos_dec(stop_algo.get("actualPx"))
                            if stop_algo is not None
                            else None
                        )
                        await _update_trade(
                            pool,
                            trade_id,
                            status="closed",
                            closed_at=now,
                            exit_reason="sl",
                            exit_px=stop_exit_px,
                            closed_sz=new_closed,
                            stop_missing_since=None,
                            missing_since=None,
                            stop_cleanup_pending=False,
                        )
                    else:
                        # Terminal partial stop fill: close unprotected remainder NOW!
                        await _update_trade(
                            pool,
                            trade_id,
                            closed_sz=new_closed,
                            stop_cl_ord_id=None,
                            stop_algo_id=None,
                            stop_missing_since=None,
                        )
                        row["closed_sz"] = new_closed
                        row["stop_cl_ord_id"] = None
                        row["stop_algo_id"] = None
                        if row_pos_mode is None:
                            log.error(
                                "v8_orders pos_mode unknown; deferring sl remainder"
                            )
                            continue
                        await self._execute_tracked_close(
                            pool,
                            client,
                            row,
                            pos_size=pos_size,
                            pos_mode=row_pos_mode,
                            filled_sz=filled_sz,
                            exit_reason="sl",
                            pending_algos=pending_algos,
                            now=now,
                            report=report,
                        )
                    continue

                if stop_state == "fired_in_flight":
                    missing_since = row.get("stop_missing_since")
                    if missing_since is None:
                        await _update_trade(pool, trade_id, stop_missing_since=now)
                        continue
                    if now - _to_utc(missing_since) < timedelta(
                        seconds=FIRED_STOP_RESOLVE_SECONDS
                    ):
                        continue
                    # Child still live/partially_filled after 30s -> cancel, read final
                    # accFillSz, then close strictly our remainder!
                    child_ord_id = (
                        str(child_ord.get("ordId"))
                        if child_ord is not None and child_ord.get("ordId")
                        else None
                    )
                    if child_ord_id is None:
                        continue
                    try:
                        await client.cancel_order(symbol, ord_id=child_ord_id)
                    except (OkxError, OkxUnavailable) as exc:
                        log.warning(
                            "v8_orders cancel in-flight stop failed sym=%s err=%s",
                            symbol,
                            exc,
                        )
                    try:
                        refreshed = await client.order(symbol, ord_id=child_ord_id)
                    except (OkxError, OkxUnavailable) as exc:
                        log.warning(
                            "v8_orders read in-flight stop failed sym=%s err=%s",
                            symbol,
                            exc,
                        )
                        continue
                    if refreshed is None:
                        continue
                    ref_state = str(refreshed.get("state") or "").strip().lower()
                    if ref_state in {"live", "partially_filled"}:
                        continue
                    self._stop_check_last_tick_at.pop(trade_id, None)
                    child_filled = _dec(refreshed.get("accFillSz")) or Decimal("0")
                    prev_closed = _dec(row.get("closed_sz")) or Decimal("0")
                    new_closed = prev_closed + child_filled
                    if filled_sz - new_closed <= 0:
                        await _update_trade(
                            pool,
                            trade_id,
                            status="closed",
                            closed_at=now,
                            exit_reason="sl",
                            exit_px=_pos_dec(refreshed.get("avgPx")),
                            closed_sz=new_closed,
                            stop_missing_since=None,
                            missing_since=None,
                            stop_cleanup_pending=False,
                        )
                    else:
                        await _update_trade(
                            pool,
                            trade_id,
                            closed_sz=new_closed,
                            stop_cl_ord_id=None,
                            stop_algo_id=None,
                            stop_missing_since=None,
                        )
                        row["closed_sz"] = new_closed
                        row["stop_cl_ord_id"] = None
                        row["stop_algo_id"] = None
                        if row_pos_mode is not None:
                            await self._execute_tracked_close(
                                pool,
                                client,
                                row,
                                pos_size=pos_size,
                                pos_mode=row_pos_mode,
                                filled_sz=filled_sz,
                                exit_reason="sl",
                                pending_algos=pending_algos,
                                now=now,
                                report=report,
                            )
                    continue

                if stop_state == "fired_unresolvable":
                    # Sequence A + 30s bound: wait up to 30s of healthy OKX reads;
                    # if still unresolvable & pos still there -> close & switch off!
                    missing_since = row.get("stop_missing_since")
                    if missing_since is None:
                        await _update_trade(pool, trade_id, stop_missing_since=now)
                        continue
                    if now - _to_utc(missing_since) < timedelta(
                        seconds=FIRED_STOP_RESOLVE_SECONDS
                    ):
                        continue
                    self._stop_check_last_tick_at.pop(trade_id, None)
                    if row_pos_mode is not None:
                        await self._execute_tracked_close(
                            pool,
                            client,
                            row,
                            pos_size=pos_size,
                            pos_mode=row_pos_mode,
                            filled_sz=filled_sz,
                            exit_reason="stop_missing",
                            pending_algos=pending_algos,
                            now=now,
                            report=report,
                        )
                    await self._disable_switch(pool, "stop_missing")
                    report.stop_missing_triggered += 1
                    continue

                missing_since = row.get("stop_missing_since")
                if missing_since is None:
                    await _update_trade(pool, trade_id, stop_missing_since=now)
                elif now - _to_utc(missing_since) > timedelta(
                    seconds=STOP_MISSING_GRACE_SECONDS
                ):
                    self._stop_check_last_tick_at.pop(trade_id, None)
                    if row_pos_mode is None:
                        log.error(
                            "v8_orders pos_mode unknown; deferring stop_missing close"
                        )
                        await self._disable_switch(pool, "stop_missing")
                        report.stop_missing_triggered += 1
                        continue
                    await self._execute_tracked_close(
                        pool,
                        client,
                        row,
                        pos_size=pos_size,
                        pos_mode=row_pos_mode,
                        filled_sz=filled_sz,
                        exit_reason="stop_missing",
                        pending_algos=pending_algos,
                        now=now,
                        report=report,
                    )
                    await self._disable_switch(pool, "stop_missing")
                    report.stop_missing_triggered += 1

    async def _reconcile_unresolved_row(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        row: dict[str, Any],
        pos: Mapping[str, Any] | None,
        pending_algos: Sequence[Mapping[str, Any]] | None,
        v8_wants_exit: bool,
        v8_decided_at: datetime | None,
        exit_reason_for_v8: str,
        pos_mode: str | None,
        now: datetime,
        report: TickReport,
    ) -> None:
        trade_id = int(row["id"])
        symbol = str(row["symbol"])
        cl_ord_id = str(row["cl_ord_id"])
        sl_px = _pos_dec(row.get("sl_px"))

        try:
            order = await client.order(symbol, cl_ord_id=cl_ord_id)
        except (OkxUnavailable, OkxError) as exc:
            log.warning(
                "v8_orders order lookup failed symbol=%s cl=%s err=%s",
                symbol,
                cl_ord_id,
                exc,
            )
            return

        if order is None:
            # Point 5: NEVER adopt an unowned position when clOrdId is not found!
            # Not found twice >= 30 s apart -> mark failed and leave position alone.
            first_checked = row.get("unknown_first_checked_at")
            if first_checked is None:
                await _update_trade(pool, trade_id, unknown_first_checked_at=now)
            elif now - _to_utc(first_checked) >= timedelta(
                seconds=UNKNOWN_RELEASE_SECONDS
            ):
                await _update_trade(
                    pool,
                    trade_id,
                    status="failed",
                    error="unknown_order_not_found",
                )
            return

        # Order found on OKX!
        ord_id = order.get("ordId")
        ord_state = str(order.get("state") or "").lower()
        filled = _dec(order.get("accFillSz")) or Decimal("0")
        avg_px = _pos_dec(order.get("avgPx")) or _pos_dec(row.get("ref_px"))

        # Exit signal while entry is unresolved -> cancel rest & close exact filled!
        if v8_wants_exit:
            if ord_state in {"live", "partially_filled"}:
                try:
                    await client.cancel_order(
                        symbol,
                        ord_id=str(ord_id) if ord_id else None,
                        cl_ord_id=None if ord_id else cl_ord_id,
                    )
                except (OkxError, OkxUnavailable) as exc:
                    log.warning(
                        "v8_orders cancel_order failed symbol=%s err=%s", symbol, exc
                    )
                try:
                    refreshed = await client.order(
                        symbol,
                        ord_id=str(ord_id) if ord_id else None,
                        cl_ord_id=None if ord_id else cl_ord_id,
                    )
                    if refreshed is not None:
                        order = refreshed
                        ord_state = str(order.get("state") or "").lower()
                        filled = _dec(order.get("accFillSz")) or Decimal("0")
                        avg_px = _pos_dec(order.get("avgPx")) or avg_px
                except (OkxError, OkxUnavailable):
                    pass

            if filled > 0:
                opened_at = row.get("opened_at") or _order_fill_time(order, now)
                await _update_trade(
                    pool,
                    trade_id,
                    status="open",
                    ord_id=str(ord_id) if ord_id else row.get("ord_id"),
                    filled_sz=filled,
                    entry_px=avg_px,
                    opened_at=opened_at,
                    unknown_first_checked_at=None,
                )
                row["status"] = "open"
                row["filled_sz"] = filled
                if pos_mode is None:
                    log.error(
                        "v8_orders pos_mode unknown; deferring unresolved close id=%s",
                        trade_id,
                    )
                    return
                pos_size = _pos_dec(pos.get("size")) if pos is not None else None
                await self._execute_tracked_close(
                    pool,
                    client,
                    row,
                    pos_size=pos_size,
                    pos_mode=pos_mode,
                    filled_sz=filled,
                    exit_reason=exit_reason_for_v8,
                    pending_algos=pending_algos,
                    now=now,
                    report=report,
                )
            elif ord_state == "canceled":
                await _update_trade(
                    pool,
                    trade_id,
                    status="closed",
                    ord_id=str(ord_id) if ord_id else row.get("ord_id"),
                    filled_sz=Decimal("0"),
                    closed_at=now,
                    exit_reason=exit_reason_for_v8,
                    trigger_checked_at=now,
                    unknown_first_checked_at=None,
                )
            else:
                await _update_trade(
                    pool,
                    trade_id,
                    status="pending",
                    ord_id=str(ord_id) if ord_id else row.get("ord_id"),
                    filled_sz=filled,
                    unknown_first_checked_at=None,
                )
            return

        # Audit #1: cancel live/partially_filled after 15s (or >90s window) and promote.
        if ord_state in {"live", "partially_filled"}:
            row_created = (
                _to_utc(row["created_at"])
                if isinstance(row.get("created_at"), datetime)
                else now
            )
            ord_created = min(row_created, _order_created_time(order, row_created))
            stale_15s = now - ord_created >= timedelta(
                seconds=ENTRY_CANCEL_AFTER_SECONDS
            )
            stale_90s = v8_decided_at is not None and (
                now - v8_decided_at > timedelta(seconds=ENTRY_MAX_AGE_SECONDS)
            )
            if stale_15s or stale_90s:
                try:
                    await client.cancel_order(
                        symbol,
                        ord_id=str(ord_id) if ord_id else None,
                        cl_ord_id=None if ord_id else cl_ord_id,
                    )
                except (OkxError, OkxUnavailable) as exc:
                    log.warning(
                        "v8_orders stale entry cancel failed symbol=%s err=%s",
                        symbol,
                        exc,
                    )
                try:
                    refreshed = await client.order(
                        symbol,
                        ord_id=str(ord_id) if ord_id else None,
                        cl_ord_id=None if ord_id else cl_ord_id,
                    )
                    if refreshed is not None:
                        order = refreshed
                        ord_state = str(order.get("state") or "").lower()
                        filled = _dec(order.get("accFillSz")) or Decimal("0")
                        avg_px = _pos_dec(order.get("avgPx")) or avg_px
                except (OkxError, OkxUnavailable):
                    pass

        # V8 wants position open -> promote filled or partially-filled-after-cancel.
        if ord_state == "filled" or (ord_state == "canceled" and filled > 0):
            liq_px = _dec(pos.get("liq_px")) if pos is not None else None
            stop_algo_id = row.get("stop_algo_id")
            for attached in order.get("attachAlgoOrds") or ():
                if isinstance(attached, Mapping) and attached.get("attachAlgoId"):
                    stop_algo_id = str(attached["attachAlgoId"])
                    break
            opened_at = _order_fill_time(order, now)
            await _update_trade(
                pool,
                trade_id,
                status="open",
                ord_id=str(ord_id) if ord_id else row.get("ord_id"),
                filled_sz=filled,
                entry_px=avg_px,
                liq_px=liq_px,
                stop_algo_id=stop_algo_id,
                opened_at=opened_at,
                unknown_first_checked_at=None,
            )
            row["status"] = "open"
            row["filled_sz"] = filled
            row["stop_algo_id"] = stop_algo_id
            report.adopted += 1
            if not is_liq_beyond_stop_short(liq_px, sl_px):
                if pos_mode is None:
                    log.error(
                        "v8_orders pos_mode unknown; deferring liq close id=%s",
                        trade_id,
                    )
                    return
                pos_size = _pos_dec(pos.get("size")) if pos is not None else None
                await self._execute_tracked_close(
                    pool,
                    client,
                    row,
                    pos_size=pos_size,
                    pos_mode=pos_mode,
                    filled_sz=filled,
                    exit_reason="liq_inside_stop",
                    pending_algos=pending_algos,
                    now=now,
                    report=report,
                )
            return

        if ord_state == "canceled" and filled == 0:
            await _update_trade(
                pool,
                trade_id,
                status="failed",
                ord_id=str(ord_id) if ord_id else row.get("ord_id"),
                filled_sz=Decimal("0"),
                error="order_canceled_unfilled",
                unknown_first_checked_at=None,
            )
            return

        await _update_trade(
            pool,
            trade_id,
            status="pending",
            ord_id=str(ord_id) if ord_id else row.get("ord_id"),
            filled_sz=filled,
            unknown_first_checked_at=None,
        )

    def _match_closed_history(
        self, row: Mapping[str, Any], hist: Sequence[Mapping[str, Any]]
    ) -> Mapping[str, Any] | None:
        opened_at = row.get("opened_at") or row.get("created_at")
        symbol = row.get("symbol")
        best: tuple[int, Mapping[str, Any]] | None = None
        for item in hist:
            if item.get("instId") != symbol:
                continue
            if str(item.get("type") or "") not in _CLOSED_HISTORY_TYPES:
                continue
            side = item.get("direction") or item.get("posSide")
            if side != "short":
                continue
            if item.get("mgnMode", "isolated") != "isolated":
                continue
            raw_ut = item.get("uTime")
            try:
                ut_ms = int(raw_ut)
            except (TypeError, ValueError):
                continue
            if isinstance(opened_at, datetime):
                if ut_ms < int(_to_utc(opened_at).timestamp() * 1000) - 5000:
                    continue
            if best is None or ut_ms < best[0]:
                best = (ut_ms, item)
        return best[1] if best is not None else None

    async def _process_candidates(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        candidates: Sequence[dict[str, Any]],
        catalog: Mapping[str, Mapping[str, Any]],
        open_positions: list[dict[str, Any]],
        raw_pending_orders: Sequence[Mapping[str, Any]],
        pending_algos: Sequence[Mapping[str, Any]],
        active_rows: list[dict[str, Any]],
        avail_usdt: Decimal,
        user_max_orders: int,
        user_order_usdt: Decimal,
        user_leverage: int,
        auto_enabled_at: datetime,
        pos_mode: str,
        account_uid: str | None,
        now: datetime,
        report: TickReport,
    ) -> None:
        local_avail = avail_usdt
        local_open_insts = {
            str(p["inst_id"])
            for p in open_positions
            if p.get("inst_id") and _pos_dec(p.get("size")) is not None
        }

        for cand in candidates:
            v8_id = int(cand["id"])
            bn_symbol = str(cand["symbol"])
            decided_at = _to_utc(cand["decided_at"])
            # Audit #9: gate strictly on decided_at >= auto_enabled_at.
            if decided_at < auto_enabled_at:
                continue
            if now - decided_at > timedelta(seconds=ENTRY_MAX_AGE_SECONDS):
                continue

            # 1) Symbol mapping & price agreement gate
            async with pool.acquire(timeout=2) as db:
                mapping_row, map_err = await fetch_bn_okx_mapping(db, bn_symbol)
                bn_last, bn_bar_time = await fetch_fresh_binance_1m_close(
                    db, bn_symbol, now=now
                )

            okx_sym_candidate = (
                str(mapping_row.get("okx_symbol")).strip()
                if mapping_row and isinstance(mapping_row.get("okx_symbol"), str)
                else None
            )
            okx_last: Decimal | None = None
            if map_err is None and okx_sym_candidate and okx_sym_candidate in catalog:
                try:
                    tick = await client.ticker(okx_sym_candidate)
                    okx_last = _pos_dec(tick.get("last"))
                except (OkxUnavailable, OkxError):
                    okx_last = None

            async with pool.acquire(timeout=2) as db:
                gate = await resolve_okx_order_symbol(
                    db,
                    bn_symbol,
                    catalog=catalog,
                    okx_last=okx_last,
                    binance_last=bn_last,
                    now=now,
                    binance_price_time=bn_bar_time,
                )
            if not gate.ok or not gate.okx_symbol or not gate.price_mult:
                await self._record_or_defer_skip(
                    pool,
                    cand,
                    decided_at=decided_at,
                    now=now,
                    okx_symbol=okx_sym_candidate,
                    price_mult=gate.price_mult,
                    skip_reason=gate.reason or "gate_error",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                    report=report,
                )
                continue

            okx_symbol = gate.okx_symbol
            price_mult = gate.price_mult
            inst = catalog[okx_symbol]
            assert okx_last is not None

            # 2) Manual occupation check BEFORE set_leverage or any order
            if _symbol_occupied_by_manual(
                okx_symbol,
                open_positions,
                raw_pending_orders,
                pending_algos,
                active_rows,
            ):
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="symbol_occupied_manual",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            # 3) Strict instrument specs (Audit #7b), mark price & disaster stop
            ct_val = _pos_dec(inst.get("ctVal"))
            lot_sz = _pos_dec(inst.get("lotSz"))
            min_sz = _pos_dec(inst.get("minSz"))
            tick_sz = _pos_dec(inst.get("tickSz"))
            coin_max_lev = _pos_int(inst.get("lever"))
            ct_type = str(inst.get("ctType") or "").strip().lower()
            settle_ccy = str(inst.get("settleCcy") or "").strip().upper()
            ct_val_ccy = str(inst.get("ctValCcy") or "").strip().upper()
            if (
                ct_val is None
                or lot_sz is None
                or min_sz is None
                or tick_sz is None
                or coin_max_lev is None
                or ct_type != "linear"
                or settle_ccy != "USDT"
                or not ct_val_ccy
                or ct_val_ccy == "USDT"
            ):
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="invalid_instrument",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            try:
                mark_row = await client.mark_price(okx_symbol)
                okx_mark = _pos_dec(mark_row.get("markPx"))
            except (OkxUnavailable, OkxError):
                okx_mark = None
            if okx_mark is None:
                await self._record_or_defer_skip(
                    pool,
                    cand,
                    decided_at=decided_at,
                    now=now,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="mark_price_unavailable",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                    report=report,
                )
                continue

            h_bn = _pos_dec(cand["high_48h"])
            r_bn = _pos_dec(cand["rebound_high"])
            # Point 1: on pending_entry fill is unknown -> okx_last * price_mult.
            planned_fill_bn = _pos_dec(cand.get("entry_price")) or (
                okx_last * Decimal(price_mult)
            )
            if h_bn is None or r_bn is None or planned_fill_bn <= 0:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="invalid_instrument",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            # Audit #3: never short after price has already broken above R!
            r_okx = r_bn / Decimal(price_mult)
            if okx_last >= r_okx or okx_mark >= r_okx:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="already_above_R",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            stop_okx = compute_v8_disaster_stop_okx(
                h_bn, r_bn, planned_fill_bn, price_mult, tick_sz
            )
            if stop_okx is None or stop_okx <= okx_last or stop_okx <= okx_mark:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="already_above_stop",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            # 4) Position tier MMR (conservative at user's leverage) & safe leverage
            contracts_at_user_lev = (user_order_usdt * Decimal(user_leverage)) / (
                okx_mark * ct_val
            )
            try:
                tiers = await client.position_tiers(okx_symbol, td_mode="isolated")
            except (OkxUnavailable, OkxError):
                tiers = []
            mmr, tier_max_lev, exceeds_max_tier = select_position_tier(
                tiers, contracts_at_user_lev
            )
            if exceeds_max_tier:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="exceeds_max_tier",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            used_lev, lev_reason = compute_v8_effective_leverage(
                user_leverage,
                coin_max_lev,
                tier_max_lev,
                okx_mark,
                stop_okx,
                mmr,
            )
            if used_lev is None:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason=lev_reason or "stop_too_far_for_1x",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            # 5) Balance headroom & lot-floored contract size
            if local_avail < user_order_usdt * BALANCE_HEADROOM_MULT:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="insufficient_balance",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            ref_sizing_px = max(okx_last, okx_mark)
            contracts = contract_size_notional(
                user_order_usdt * Decimal(used_lev),
                ref_sizing_px,
                ct_val,
                lot_sz,
                min_sz,
            )
            if contracts is None:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="below_min_size",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                )
                report.entries_skipped += 1
                continue

            # 6) Thin-book gate (Point 9: fail-closed when book unreadable!)
            try:
                book = await client.books(okx_symbol, sz=LIVE_BOOK_LEVELS)
            except (OkxUnavailable, OkxError):
                book = None
            book_res = evaluate_order_book(book, "short", contracts)
            if not book_res.available:
                await self._record_or_defer_skip(
                    pool,
                    cand,
                    decided_at=decided_at,
                    now=now,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="book_unreadable",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                    report=report,
                )
                continue
            if book_res.thin:
                await self._insert_skip(
                    pool,
                    cand,
                    okx_symbol=okx_symbol,
                    price_mult=price_mult,
                    skip_reason="thin_book",
                    margin_usdt=user_order_usdt,
                    requested_leverage=user_leverage,
                    spread_bps=book_res.spread_bps_rounded,
                    impact_bps=book_res.impact_bps_rounded,
                )
                report.entries_skipped += 1
                continue

            # 7) Short DB tx: lock, re-read switch & settings, count slots, insert
            #    row ('submitting') with unique v8_trade_id & deterministic clOrdId.
            entry_cl_id = v8_entry_cl_ord_id(v8_id)
            stop_cl_id = v8_stop_cl_ord_id(v8_id)
            trade_id: int | None = None
            tx_action = "proceed"
            async with pool.acquire(timeout=2) as db:
                async with db.transaction():
                    await db.fetchval(
                        "SELECT pg_advisory_xact_lock($1::bigint)", LIVE_LOCK
                    )
                    tx_settings = await db.fetchrow(_SELECT_SETTINGS_SQL)
                    if tx_settings is None or not bool(tx_settings["auto_enabled"]):
                        tx_action = "stop_off"
                    else:
                        tx_enabled_at = tx_settings["auto_enabled_at"]
                        if not isinstance(
                            tx_enabled_at, datetime
                        ) or decided_at < _to_utc(tx_enabled_at):
                            tx_action = "skip_silent"
                        elif (
                            Decimal(str(tx_settings["order_usdt"])) != user_order_usdt
                            or int(tx_settings["leverage"]) != user_leverage
                        ):
                            tx_action = "stop_changed"
                        else:
                            db_active = await db.fetch(_SELECT_ACTIVE_V8_ROWS_SQL)
                            db_active_insts = {str(r["symbol"]) for r in db_active}
                            used_slots = local_open_insts | db_active_insts
                            tx_max_orders = int(tx_settings["max_orders"])
                            if okx_symbol in used_slots:
                                await db.execute(
                                    _INSERT_V8_SKIPPED_SQL,
                                    cand["decision_bar"],
                                    okx_symbol,
                                    bn_symbol,
                                    price_mult,
                                    entry_cl_id,
                                    v8_id,
                                    "symbol_already_active",
                                    user_order_usdt,
                                    user_leverage,
                                    book_res.spread_bps_rounded,
                                    book_res.impact_bps_rounded,
                                )
                                tx_action = "skipped"
                            elif len(used_slots) >= tx_max_orders:
                                await db.execute(
                                    _INSERT_V8_SKIPPED_SQL,
                                    cand["decision_bar"],
                                    okx_symbol,
                                    bn_symbol,
                                    price_mult,
                                    entry_cl_id,
                                    v8_id,
                                    "slots_full",
                                    user_order_usdt,
                                    user_leverage,
                                    book_res.spread_bps_rounded,
                                    book_res.impact_bps_rounded,
                                )
                                tx_action = "skipped"
                            else:
                                try:
                                    trade_id = await db.fetchval(
                                        _INSERT_V8_SUBMITTING_SQL,
                                        cand["decision_bar"],
                                        okx_symbol,
                                        bn_symbol,
                                        price_mult,
                                        entry_cl_id,
                                        stop_cl_id,
                                        account_uid,
                                        v8_id,
                                        contracts,
                                        ct_val,
                                        okx_last,
                                        stop_okx,
                                        user_leverage,
                                        used_lev,
                                        lev_reason,
                                        user_order_usdt,
                                        pos_mode,
                                        book_res.spread_bps_rounded,
                                        book_res.impact_bps_rounded,
                                    )
                                except Exception as exc:
                                    if _is_unique_violation(exc):
                                        tx_action = "skip_silent"
                                    else:
                                        raise

            self._deferred_skips.pop(v8_id, None)
            if tx_action in {"stop_off", "stop_changed"}:
                break
            if tx_action == "skipped":
                report.entries_skipped += 1
                continue
            if tx_action != "proceed" or trade_id is None:
                continue

            # 8) Re-read switch directly before sending (fail closed!)
            try:
                async with pool.acquire(timeout=2) as db:
                    still_on = await db.fetchval(_SELECT_SWITCH_ONLY_SQL)
            except Exception as exc:
                log.warning("v8_orders pre-send switch read failed: %s", exc)
                still_on = False

            if not bool(still_on):
                await _update_trade(
                    pool,
                    int(trade_id),
                    status="skipped",
                    skip_reason="switch_turned_off",
                )
                report.entries_skipped += 1
                break

            # 9) set_leverage FIRST — Point 10 & Audit #7c: verify returned leverage
            #    is readable and <= used_lev; failure/mismatch -> fail at once!
            pos_side = "short" if pos_mode == "long_short_mode" else None
            try:
                lev_resp = await client.set_leverage(
                    okx_symbol, pos_side, lever=used_lev
                )
            except (OkxUnavailable, OkxError) as exc:
                log.warning(
                    "v8_orders set_leverage failed symbol=%s lev=%s err=%s",
                    okx_symbol,
                    used_lev,
                    exc,
                )
                await _update_trade(
                    pool,
                    int(trade_id),
                    status="failed",
                    error=f"set_leverage: {exc}"[:500],
                )
                if isinstance(exc, OkxUnavailable):
                    self._bump_backoff()
                tripped = await self._record_order_error(pool)
                if tripped:
                    break
                continue

            confirmed_lev = _extract_confirmed_leverage(lev_resp, okx_symbol, pos_side)
            if confirmed_lev is None or confirmed_lev > Decimal(used_lev):
                log.warning(
                    "v8_orders set_leverage mismatch sym=%s got=%s want<=%s",
                    okx_symbol,
                    confirmed_lev,
                    used_lev,
                )
                await _update_trade(
                    pool,
                    int(trade_id),
                    status="failed",
                    error=(
                        f"set_leverage_mismatch: got={confirmed_lev} want<={used_lev}"
                    ),
                )
                tripped = await self._record_order_error(pool)
                if tripped:
                    break
                continue

            # 10) Send place_order to OKX (NO DB tx open!)
            reserved_usdt = user_order_usdt * BALANCE_HEADROOM_MULT
            try:
                resp = await client.place_order(
                    okx_symbol,
                    "sell",
                    pos_side,
                    contracts,
                    entry_cl_id,
                    None,
                    stop_okx,
                    sl_trigger_px_type="mark",
                    attach_algo_cl_ord_id=stop_cl_id,
                )
            except OkxUnavailable as exc:
                # Unknown outcome: KEEP 'submitting' row, reserve balance (Audit #8a)!
                log.warning(
                    "v8_orders place_order ambiguous/timeout symbol=%s cl=%s err=%s",
                    okx_symbol,
                    entry_cl_id,
                    exc,
                )
                local_open_insts.add(okx_symbol)
                local_avail = max(Decimal("0"), local_avail - reserved_usdt)
                self._bump_backoff()
                tripped = await self._record_order_error(pool)
                if tripped:
                    break
                continue
            except OkxError as exc:
                log.warning(
                    "v8_orders place_order rejected symbol=%s cl=%s code=%s err=%s",
                    okx_symbol,
                    entry_cl_id,
                    exc.code,
                    exc,
                )
                await _update_trade(
                    pool,
                    int(trade_id),
                    status="failed",
                    error=f"{exc.code}: {exc.msg}"[:500],
                )
                tripped = await self._record_order_error(pool)
                if tripped:
                    break
                continue

            # Order call succeeded!
            await self._reset_order_errors(pool)
            ord_id = resp.get("ordId")
            await _update_trade(
                pool,
                int(trade_id),
                status="pending",
                ord_id=str(ord_id) if ord_id else None,
            )
            report.entries_submitted += 1
            local_open_insts.add(okx_symbol)
            local_avail = max(Decimal("0"), local_avail - reserved_usdt)

            await self._post_submit_check(
                pool,
                client,
                trade_id=int(trade_id),
                v8_id=v8_id,
                symbol=okx_symbol,
                cl_ord_id=entry_cl_id,
                stop_cl_ord_id=stop_cl_id,
                sl_px=stop_okx,
                pos_mode=pos_mode,
                now=now,
                report=report,
            )

    async def _post_submit_check(
        self,
        pool: Any,
        client: OkxAdapter,
        *,
        trade_id: int,
        v8_id: int,
        symbol: str,
        cl_ord_id: str,
        stop_cl_ord_id: str,
        sl_px: Decimal,
        pos_mode: str,
        now: datetime,
        report: TickReport,
    ) -> None:
        try:
            order = await client.order(symbol, cl_ord_id=cl_ord_id)
        except (OkxUnavailable, OkxError):
            return
        if order is None:
            return
        ord_state = str(order.get("state") or "").lower()
        filled = _dec(order.get("accFillSz")) or Decimal("0")
        if ord_state != "filled" and not (ord_state == "canceled" and filled > 0):
            return
        avg_px = _pos_dec(order.get("avgPx"))
        stop_algo_id = None
        for attached in order.get("attachAlgoOrds") or ():
            if isinstance(attached, Mapping) and attached.get("attachAlgoId"):
                stop_algo_id = str(attached["attachAlgoId"])
                break
        liq_px: Decimal | None = None
        pos_size: Decimal | None = None
        try:
            pos_rows = await client.positions()
            matched = self._find_short_position(pos_rows, symbol)
            if matched is not None:
                liq_px = _dec(matched.get("liq_px"))
                pos_size = _pos_dec(matched.get("size"))
        except (OkxUnavailable, OkxError):
            pass

        opened_at = _order_fill_time(order, now)
        await _update_trade(
            pool,
            trade_id,
            status="open",
            filled_sz=filled,
            entry_px=avg_px,
            liq_px=liq_px,
            stop_algo_id=stop_algo_id,
            opened_at=opened_at,
        )
        if not is_liq_beyond_stop_short(liq_px, sl_px):
            # Audit #4: re-fetch pending_algos so newly attached stop is visible!
            fresh_algos = await self._fetch_pending_algos(client)
            row_stub = {
                "id": trade_id,
                "v8_trade_id": v8_id,
                "symbol": symbol,
                "stop_cl_ord_id": stop_cl_ord_id,
                "stop_algo_id": stop_algo_id,
                "closed_sz": Decimal("0"),
                "close_attempts": 0,
                "close_cl_ord_id": None,
                "close_unknown_since": None,
                "close_requested_at": None,
                "exit_reason": None,
            }
            await self._execute_tracked_close(
                pool,
                client,
                row_stub,
                pos_size=pos_size,
                pos_mode=pos_mode,
                filled_sz=filled,
                exit_reason="liq_inside_stop",
                pending_algos=fresh_algos,
                now=now,
                report=report,
            )

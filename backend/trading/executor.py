"""Persist live auto order intent before touching the exchange."""

import hashlib
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from time import monotonic

from backend.exchange.key_store import ExchangeKeyStore
from backend.exchange.okx_adapter import OkxAdapter
from backend.exchange.okx_client import (
    BINANCE_TRADING_DISABLED_MSG,
    WRITE_ENDPOINTS,
    OkxError,
    OkxUnavailable,
)
from backend.exchange.okx_keys import OkxKeys
from backend.trading.okx_symbol_gate import (
    fetch_bn_okx_mapping,
    fetch_fresh_binance_1m_close,
    map_tradable_binance_symbols,
    resolve_okx_order_symbol,
)
from backend.trading.sizing import (
    contract_size_notional,
    e1a_short_stop_price,
    floor_size_to_lot,
    round_stop_price,
    round_target_price,
    x2_long_stop_price,
)

log = logging.getLogger(__name__)
HOLD = 48
LIVE_LOCK = 420229
AUTO_SOURCES = ("jev", "rule_top2")
DEFAULT_ORDER_SOURCE = "jev"
LIVE_MIN_LEVERAGE = 1
LIVE_MAX_LEVERAGE = 20
LIVE_SAFE_LEVERAGE = {"long": 7, "short": 4}
LIVE_SIZING_MODE = "equal_split"
LIVE_MIN_POSITIONS = 1
LIVE_DAILY_LOSS_PCT_MIN = Decimal("0.01")
LIVE_DAILY_LOSS_PCT_MAX = Decimal("0.20")
LIVE_DAILY_LOSS_PCT_DEFAULT = Decimal("0.03")
LIVE_COOLDOWN_HOURS_MIN = 1
LIVE_COOLDOWN_HOURS_MAX = 168
AUTO_PCT_MIN = Decimal("0.01")
AUTO_PCT_MAX = Decimal("0.25")
LIVE_MARGIN_FEE_BUFFER_RATE = Decimal("0.002")
LIVE_AVAILABLE_HEADROOM = Decimal("0.97")
LIVE_RETRY_SIZE_FACTOR = Decimal("0.95")
LIVE_BOOK_MAX_SPREAD_BPS = Decimal("50")
LIVE_BOOK_MAX_IMPACT_BPS = Decimal("50")
LIVE_BOOK_LEVELS = 50
THIN_BOOK_EXCLUDE_MINUTES = 30
INSUFFICIENT_BALANCE_CODES = frozenset({"51008", "51004", "51131"})
LIVE_MAX_CONSECUTIVE_ERRORS = 3
CATALOG_TTL_SECONDS = 3600.0
_REQUIRED_UID = re.compile(r"[0-9]{1,32}\Z")
SETTINGS_ENV = "SELECT * FROM trade_bot_settings WHERE exchange = 'okx' AND env = $1"
ACTIVE_AUTO_ENV = (
    "SELECT * FROM trade_bot_trades "
    "WHERE exchange = 'okx' AND env = $1 "
    "AND source IN ('jev', 'rule_top2') "
    "AND status IN ('pending', 'open')"
)
JEV_MAX_POSITIONS = 5
JEV_COOLDOWN_HOURS = 24
JEV_COOLDOWN_CHECK_ENV = """
    SELECT 1 FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = $4 AND source IN ('jev', 'rule_top2')
      AND symbol = $1
      AND side = $2
      AND status IN ('pending', 'open', 'closed')
      AND created_at > $3
    LIMIT 1
"""
JEV_COOLDOWN_CHECK_PAIR_ENV = """
    SELECT 1 FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = $4 AND source IN ('jev', 'rule_top2')
      AND ($6::bigint IS NULL OR id <> $6)
      AND (
          symbol = $1
          OR (binance_symbol IS NOT NULL AND binance_symbol = $5)
      )
      AND side = $2
      AND status IN ('pending', 'open', 'closed')
      AND created_at > $3
    LIMIT 1
"""
ACTIVE_SYMBOL_CONFLICT_ENV = """
    SELECT 1 FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = $4
      AND id <> $1
      AND status IN ('pending', 'open')
      AND (
          symbol = $2
          OR (binance_symbol IS NOT NULL AND binance_symbol = $3)
      )
    LIMIT 1
"""
UNCHECKED_ENV = """
    SELECT * FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = $3 AND status = 'closed'
        AND trigger_checked_at IS NULL
        AND closed_at > $1 AND (account_uid IS NULL OR account_uid = $2)
    ORDER BY closed_at DESC, id DESC LIMIT 5
"""
TODAY_AUTO_PNL_ENV = """
    SELECT coalesce(sum(pnl_usdt), 0) FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = $2 AND source IN ('jev', 'rule_top2')
        AND status = 'closed' AND closed_at >= $1::timestamptz
        AND closed_at < $1::timestamptz + interval '24 hours'
"""


def jev_client_order_id(
    decision_id, symbol, side, *, env="live", source="jev", suffix=""
):
    if env != "live":
        raise ValueError("Only env='live' is supported")
    key = f"{source}|{decision_id}|{symbol}|{side}|live{suffix}"
    prefix = "spr" if source == "rule_top2" else "spj"
    return prefix + hashlib.sha256(key.encode()).hexdigest()[:29]


def _retry_client_order_id(cl_ord_id: str) -> str:
    prefix = cl_ord_id[:3] if cl_ord_id[:3] in {"spj", "spr"} else "spj"
    return prefix + hashlib.sha256(f"{cl_ord_id}|retry1".encode()).hexdigest()[:29]


@dataclass(frozen=True)
class BookGateResult:
    available: bool
    spread_bps: Decimal | None = None
    impact_bps: Decimal | None = None
    can_fill: bool = False
    thin: bool = False

    @property
    def spread_bps_rounded(self) -> Decimal | None:
        if self.spread_bps is None:
            return None
        return self.spread_bps.quantize(Decimal("0.01"))

    @property
    def impact_bps_rounded(self) -> Decimal | None:
        if self.impact_bps is None:
            return None
        return self.impact_bps.quantize(Decimal("0.01"))


def _coerce_book_levels(raw_levels, *, reverse: bool) -> list[tuple[Decimal, Decimal]]:
    levels: list[tuple[Decimal, Decimal]] = []
    if not isinstance(raw_levels, (list, tuple)):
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


def evaluate_order_book(book: dict | None, side: str, size: Decimal) -> BookGateResult:
    """Compute spread_bps and taker VWAP impact_bps for ``size`` contracts."""
    if not isinstance(book, dict) or size <= 0:
        return BookGateResult(available=False)
    bids = _coerce_book_levels(book.get("bids"), reverse=True)
    asks = _coerce_book_levels(book.get("asks"), reverse=False)
    if not bids or not asks:
        return BookGateResult(available=False)
    best_bid = bids[0][0]
    best_ask = asks[0][0]
    if best_bid <= 0 or best_ask <= 0 or best_ask < best_bid:
        return BookGateResult(available=False)
    mid = (best_bid + best_ask) / Decimal("2")
    if mid <= 0:
        return BookGateResult(available=False)
    spread_bps = (best_ask - best_bid) / mid * Decimal("10000")

    levels = asks if side == "long" else bids
    remaining = size
    cost = Decimal("0")
    for lvl_px, lvl_sz in levels:
        take = min(remaining, lvl_sz)
        cost += take * lvl_px
        remaining -= take
        if remaining <= 0:
            break
    if remaining > 0:
        return BookGateResult(
            available=True,
            spread_bps=spread_bps,
            impact_bps=None,
            can_fill=False,
            thin=True,
        )
    vwap = cost / size
    if side == "long":
        impact_bps = (vwap - mid) / mid * Decimal("10000")
    else:
        impact_bps = (mid - vwap) / mid * Decimal("10000")
    thin = (
        spread_bps > LIVE_BOOK_MAX_SPREAD_BPS or impact_bps > LIVE_BOOK_MAX_IMPACT_BPS
    )
    return BookGateResult(
        available=True,
        spread_bps=spread_bps,
        impact_bps=impact_bps,
        can_fill=True,
        thin=thin,
    )


def _format_book_gate_error(res: BookGateResult) -> str:
    sp = f"{res.spread_bps:.2f}" if res.spread_bps is not None else "n/a"
    if res.impact_bps is None:
        return f"book spread {sp} bps impact unfilled"
    return f"book spread {sp} bps impact {res.impact_bps:.2f} bps"


def _is_insufficient_balance_error(exc: OkxError) -> bool:
    if str(getattr(exc, "code", "") or "") in INSUFFICIENT_BALANCE_CODES:
        return True
    msg = (getattr(exc, "msg", "") or str(exc) or "").lower()
    return "balance is insufficient" in msg


def day_start(now):
    return now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _decimal(value):
    return Decimal(str(value)) if value not in (None, "") else None


def _timestamp(value):
    return datetime.fromtimestamp(int(value) / 1000, UTC) if value else None


def _matching_algo(trade, rows, order, closed_at):
    attached = order.get("attachAlgoOrds") or []
    client_ids = {item.get("attachAlgoClOrdId") for item in attached} - {None, ""}
    algo_ids = {item.get("attachAlgoId") for item in attached} - {None, ""}
    order_id = order.get("ordId")
    trade_map = dict(trade)
    sl_only = trade_map.get("tp_px") is None
    linked = []
    fallback = []
    for row in rows:
        if row.get("instId") != trade["symbol"]:
            continue
        actual_side = row.get("actualSide")
        if sl_only:
            if actual_side not in {"sl", None, ""}:
                continue
        elif actual_side not in {"tp", "sl"}:
            continue
        stamp = _timestamp(row.get("uTime"))
        distance = abs(stamp - closed_at) if stamp else timedelta.max
        client_id = row.get("attachAlgoClOrdId") or row.get("algoClOrdId")
        algo_id = row.get("algoId")
        if (
            client_id in client_ids
            or algo_id in algo_ids
            or (order_id and row.get("ordId") == order_id)
        ):
            linked.append((distance, row))
        elif distance <= timedelta(minutes=2) and trade_map.get("sl_px") is not None:
            if sl_only and _decimal(row.get("slTriggerPx")) == trade_map.get("sl_px"):
                fallback.append((distance, row))
            elif (
                not sl_only
                and _decimal(row.get("tpTriggerPx")) == trade_map.get("tp_px")
                and _decimal(row.get("slTriggerPx")) == trade_map.get("sl_px")
            ):
                fallback.append((distance, row))
    return min(linked or fallback, key=lambda match: match[0], default=(None, None))[1]


def _matching_close(trade, rows, *, present=False, closed_at=None):
    matching = []
    exit_types = {"2", "3", "5"} if present else {"2", "3", "4", "5"}
    for row in rows:
        stamp = _timestamp(row.get("uTime"))
        side = row.get("direction") or row.get("posSide")
        if (
            row.get("instId") == trade["symbol"]
            and side == trade["side"]
            and row.get("mgnMode", "isolated") == "isolated"
            and row.get("type") in exit_types
            and stamp
            and stamp > trade["opened_at"]
            and (closed_at is None or stamp == closed_at)
        ):
            matching.append((stamp, row))
    return min(matching, key=lambda item: item[0], default=None)


def _open_positions(positions):
    return [position for position in positions if position["size"]]


def matches_position(trade, position):
    return (
        trade["symbol"] == position["inst_id"]
        and trade["side"] == position["side"]
        and position["margin_mode"] == "isolated"
    )


async def _update(db, trade_id, **fields):
    # Column names are supplied exclusively by the calls below.
    assignments = ", ".join(
        f"{name} = ${index}" for index, name in enumerate(fields, 2)
    )
    await db.execute(
        f"UPDATE trade_bot_trades SET {assignments}, updated_at = now() WHERE id = $1",
        trade_id,
        *fields.values(),
    )


class ConflictCheckFailed(RuntimeError):
    """Raised when DB duplicate or cooldown checks cannot be executed (fail closed)."""


def _is_unique_violation(exc: Exception) -> bool:
    if getattr(exc, "sqlstate", None) == "23505":
        return True
    return type(exc).__name__ == "UniqueViolationError"


async def has_symbol_cooldown(
    db,
    okx_symbol: str,
    binance_symbol: str,
    side: str,
    since: datetime,
    *,
    env: str = "live",
    exclude_trade_id: int | None = None,
) -> bool:
    """Check cooldown in one namespace (OKX vs OKX, Binance vs Binance; fail closed)."""
    fetchval = getattr(db, "fetchval", None)
    if not callable(fetchval):
        raise ConflictCheckFailed("db_unreadable")
    try:
        return bool(
            await fetchval(
                JEV_COOLDOWN_CHECK_PAIR_ENV,
                okx_symbol,
                side,
                since,
                env,
                binance_symbol,
                exclude_trade_id,
            )
        )
    except Exception as exc:
        raise ConflictCheckFailed(type(exc).__name__) from exc


async def has_active_symbol_conflict(
    db,
    trade_id: int,
    okx_symbol: str,
    binance_symbol: str,
    *,
    env: str = "live",
) -> bool:
    """Check for any other pending/open trade on the same OKX or Binance coin."""
    fetchval = getattr(db, "fetchval", None)
    if not callable(fetchval):
        raise ConflictCheckFailed("db_unreadable")
    try:
        return bool(
            await fetchval(
                ACTIVE_SYMBOL_CONFLICT_ENV,
                trade_id,
                okx_symbol,
                binance_symbol,
                env,
            )
        )
    except Exception as exc:
        raise ConflictCheckFailed(type(exc).__name__) from exc


def _pos_side(mode, side):
    if mode == "long_short_mode":
        return side
    if mode == "net_mode":
        return None
    raise OkxUnavailable("OKX 持仓模式不可用")


def create_live_executor_client(settings, keys) -> OkxAdapter:
    """Build a live-write OkxAdapter restricted strictly to executor endpoints."""
    client = OkxAdapter(
        settings.okx_rest_url,
        OkxKeys(**keys),
        "live",
        allow_live_writes=True,
        venue=getattr(settings, "venue", "okx"),
    )
    client._write_endpoints = WRITE_ENDPOINTS
    return client


def _perm_tokens(perm) -> set[str]:
    if not isinstance(perm, str):
        return set()
    return {token.strip() for token in perm.lower().split(",") if token.strip()}


def validate_live_key_config(saved, config: dict) -> str | None:
    """Validate saved live key against live OKX account_config (normalized)."""
    if saved is None:
        return "请先保存实盘 OKX 密钥"
    if not saved.ip or not str(saved.ip).strip():
        return "实盘交易密钥必须绑定服务器 IP"
    if "trade" not in _perm_tokens(saved.perm):
        return "请保存带交易权限的 OKX 密钥"
    uid = config.get("uid")
    if not isinstance(uid, str) or not _REQUIRED_UID.fullmatch(uid) or uid != saved.uid:
        return "OKX 账户已变化，请重新保存密钥"
    perm = config.get("perm")
    if (
        not isinstance(perm, str)
        or "trade" not in _perm_tokens(perm)
        or "withdraw" in perm.lower()
    ):
        return "OKX 密钥必须有交易权限且不能有提现权限"
    ip = config.get("ip")
    if not isinstance(ip, str) or not ip.strip():
        return "实盘交易密钥必须绑定服务器 IP"
    return None


def _effective_live_leverage(lever: int, inst: dict) -> int | None:
    """Clamp requested live leverage to the instrument's OKX max lever when present."""
    raw_inst_lever = inst.get("lever")
    if raw_inst_lever in (None, ""):
        return lever
    try:
        inst_dec = _decimal(raw_inst_lever)
    except InvalidOperation:
        return lever
    if inst_dec is None:
        return lever
    inst_max = int(inst_dec)
    if inst_max < LIVE_MIN_LEVERAGE:
        return None
    return min(lever, inst_max)


def _parse_live_leverage(settings, side: str = "long") -> int | None:
    side_key = "short_leverage" if side == "short" else "long_leverage"
    if side_key in settings and settings[side_key] is not None:
        raw = settings[side_key]
    elif "auto_leverage" in settings:
        raw = settings["auto_leverage"]
    else:
        return LIVE_MIN_LEVERAGE
    if isinstance(raw, bool) or not isinstance(raw, int):
        return None
    if not (LIVE_MIN_LEVERAGE <= raw <= LIVE_MAX_LEVERAGE):
        return None
    return raw


def _parse_live_max_positions(settings) -> int:
    raw = settings.get("jev_max_positions")
    if raw is None:
        return JEV_MAX_POSITIONS
    return min(JEV_MAX_POSITIONS, max(LIVE_MIN_POSITIONS, int(raw)))


def _parse_live_daily_loss_pct(settings) -> Decimal:
    val = _decimal(settings.get("daily_loss_pct"))
    if val is None:
        return LIVE_DAILY_LOSS_PCT_DEFAULT
    return min(LIVE_DAILY_LOSS_PCT_MAX, max(LIVE_DAILY_LOSS_PCT_MIN, val))


def _parse_live_cooldown_hours(settings) -> int:
    raw = settings.get("cooldown_hours")
    if raw is None:
        return JEV_COOLDOWN_HOURS
    return min(LIVE_COOLDOWN_HOURS_MAX, max(LIVE_COOLDOWN_HOURS_MIN, int(raw)))


def compute_live_auto_unrealized(active, positions) -> Decimal:
    """Sum unrealized PnL strictly over active live auto trades (fail closed)."""
    total = Decimal("0")
    for trade in active:
        matched = next(
            (pos for pos in positions if matches_position(trade, pos)),
            None,
        )
        if matched is None:
            continue
        upl = _decimal(matched.get("upl"))
        if upl is None:
            raise OkxUnavailable("OKX 未返回实盘持仓未实现盈亏")
        total += upl
    return total


async def disarm_live(db, reason: str) -> None:
    await db.execute(
        """UPDATE trade_bot_settings
           SET jev_enabled = FALSE,
               disarmed_at = now(),
               disarm_reason = $1,
               updated_at = now()
           WHERE exchange = 'okx' AND env = 'live'""",
        reason,
    )
    log.warning("live_trade_bot disarmed reason=%s", reason)


class AutoTrader:
    def __init__(self, settings):
        self.settings = settings
        self.catalog: dict[str, dict] = {}
        self.catalog_until: float = 0.0
        self._tradable_warn_until: float = 0.0
        self.last_open_position_symbols: set[str] = set()
        self.last_open_positions_until: float = 0.0
        self.credentials = None

    def _is_binance_venue(self) -> bool:
        return bool(getattr(self.settings, "is_binance_venue", False))

    def _assert_trading_allowed(self) -> None:
        if self._is_binance_venue():
            raise RuntimeError(BINANCE_TRADING_DISABLED_MSG)

    def known_open_position_symbols(self) -> set[str]:
        """Return cached live OKX open position symbols without extra API calls."""
        if monotonic() < self.last_open_positions_until:
            return set(self.last_open_position_symbols)
        return set()

    def _remember_open_positions(self, positions) -> None:
        self.last_open_position_symbols = {
            p["inst_id"] for p in positions if p.get("inst_id")
        }
        self.last_open_positions_until = monotonic() + 360.0

    def _client_for(self, saved):
        return create_live_executor_client(self.settings, saved.keys)

    def _warn_tradable_once_per_hour(self, msg: str, *args) -> None:
        now_mono = monotonic()
        if now_mono >= self._tradable_warn_until:
            self._tradable_warn_until = now_mono + CATALOG_TTL_SECONDS
            log.warning(msg, *args)

    async def _ensure_catalog(self, client) -> dict[str, dict]:
        now_mono = monotonic()
        if now_mono >= self.catalog_until:
            rows = await client.instruments()
            self.catalog = {row["instId"]: row for row in rows}
            self.catalog_until = now_mono + CATALOG_TTL_SECONDS
        return self.catalog

    async def tradable_symbols(self, db, env: str = "live") -> set[str]:
        """Return state=='live' OKX instIds via 1h cache (fail closed -> empty set)."""
        if self._is_binance_venue():
            return set()
        if env != "live":
            return set()
        now_mono = monotonic()
        if now_mono < self.catalog_until:
            return {k for k, v in self.catalog.items() if v.get("state") == "live"}
        try:
            saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", "live")
            if not saved:
                self._warn_tradable_once_per_hour(
                    "tradable_symbols(live): no saved OKX key; failing closed",
                )
                return set()
            client = self._client_for(saved)
            catalog = await self._ensure_catalog(client)
            return {k for k, v in catalog.items() if v.get("state") == "live"}
        except Exception as exc:
            self._warn_tradable_once_per_hour(
                "tradable_symbols(live) failed (%s); failing closed with empty set",
                type(exc).__name__,
            )
            return set()

    async def tradable_binance_symbols(
        self,
        db,
        *,
        now: datetime | None = None,
        env: str = "live",
    ) -> dict[str, str]:
        """Map active Binance symbols to live OKX symbols (fail closed -> empty)."""
        okx_live = await self.tradable_symbols(db, env=env)
        if not okx_live:
            return {}
        return await map_tradable_binance_symbols(
            db, okx_live, now=now or datetime.now(UTC)
        )

    async def _record_live_error(self, db) -> bool:
        count = await db.fetchval(
            """UPDATE trade_bot_settings
               SET consecutive_errors = consecutive_errors + 1,
                   updated_at = now()
               WHERE exchange = 'okx' AND env = 'live'
               RETURNING consecutive_errors"""
        )
        if count is not None and int(count) >= LIVE_MAX_CONSECUTIVE_ERRORS:
            await disarm_live(db, "exchange_errors")
            return True
        return False

    async def _reset_live_errors(self, db) -> None:
        await db.execute(
            """UPDATE trade_bot_settings
               SET consecutive_errors = 0,
                   updated_at = now()
               WHERE exchange = 'okx' AND env = 'live'
                 AND consecutive_errors <> 0"""
        )

    async def _trigger_fields(self, client, trade, closed_at, kind, now):
        fields = {"trigger_checked_at": now, "exit_reason": kind}
        if kind in {"liquidation", "time", "signal"}:
            return fields
        sl_only = dict(trade).get("tp_px") is None
        if sl_only:
            rows = await client.algo_history(trade["symbol"], ord_type="conditional")
        else:
            rows = await client.algo_history(trade["symbol"])
        if not rows:
            return fields
        try:
            order = await client.order(trade["symbol"], trade["cl_ord_id"])
        except (OkxError, OkxUnavailable):
            log.warning("Could not read live entry order id=%s", trade["id"])
            order = None
        algo = _matching_algo(trade, rows, order or {}, closed_at)
        if algo:
            trigger = algo.get("actualSide") or ("sl" if sl_only else None)
            if trigger in {"tp", "sl"}:
                fields.update(
                    exit_reason=trigger,
                    trigger_kind=trigger,
                    trigger_px=_decimal(algo.get(f"{trigger}TriggerPx")),
                )
        return fields

    async def _backfill_triggers(self, db, client, now, account_uid, *, trades=None):
        if trades is None:
            trades = await db.fetch(
                UNCHECKED_ENV, now - timedelta(days=7), account_uid, "live"
            )
        for trade in trades:
            try:
                fields = await self._trigger_fields(
                    client, trade, trade["closed_at"], trade["exit_reason"], now
                )
                if trade["funding_usdt"] is None and trade["opened_at"] is not None:
                    rows = await client.positions_history(trade["symbol"])
                    match = _matching_close(trade, rows, closed_at=trade["closed_at"])
                    if match:
                        fields["funding_usdt"] = _decimal(match[1].get("fundingFee"))
                await _update(db, trade["id"], **fields)
            except Exception:
                log.exception(
                    "live_trade_bot trigger backfill failed id=%s", trade["id"]
                )

    async def _read_order(self, db, client, trade, now):
        order = await client.order(trade["symbol"], trade["cl_ord_id"])
        trade_id = trade["id"]
        if order is None:
            if trade["status"] == "pending" and now - trade["created_at"] >= timedelta(
                minutes=10
            ):
                await _update(
                    db, trade_id, status="failed", error="10 分钟内未找到订单"
                )
            return
        entry = _decimal(order.get("avgPx"))
        if order.get("state") in {"canceled", "mmp_canceled"} and not entry:
            await _update(db, trade_id, status="failed", error="订单已取消")
            return
        opened = (
            _timestamp(order.get("fillTime") or order.get("cTime")) if entry else None
        )
        await _update(db, trade_id, status="open", entry_px=entry, opened_at=opened)

    async def reconcile(self, db, client, active, positions, now, *, exit_signals=None):
        self._assert_trading_allowed()
        for trade in active:
            trade_id = trade["id"]
            opened = trade["opened_at"]
            if opened is None:
                await self._read_order(db, client, trade, now)
                continue
            if trade["missing_since"] is None and any(
                matches_position(trade, position) for position in positions
            ):
                confirmed_at = trade["close_confirmed_at"]
                retry_due = confirmed_at is None or now - confirmed_at >= timedelta(
                    minutes=15
                )
                time_due = opened + timedelta(hours=HOLD) <= now
                if retry_due and time_due:
                    # A full exit can be followed by a new position between polls.
                    if await self._close_from_history(
                        db, client, trade, now, present=True
                    ):
                        continue
                    mode = (await client.account_config())["pos_mode"]
                    side = _pos_side(mode, trade["side"])
                    req_fields = {
                        "close_requested_at": trade["close_requested_at"] or now
                    }
                    await _update(db, trade_id, **req_fields)
                    try:
                        await client.close_position(trade["symbol"], side)
                    except OkxError:
                        if trade["close_requested_at"] is None:
                            await _update(db, trade_id, close_requested_at=None)
                        await self._record_live_error(db)
                        raise
                    await self._reset_live_errors(db)
                    await _update(db, trade_id, close_confirmed_at=now)
                continue
            if trade["missing_since"] is None:
                await _update(db, trade_id, missing_since=now)
            await self._close_from_history(db, client, trade, now)

    async def _close_from_history(self, db, client, trade, now, *, present=False):
        rows = await client.positions_history(trade["symbol"])
        match = _matching_close(trade, rows, present=present)
        if match:
            stamp, row = match
            price = _decimal(row.get("closeAvgPx"))
            kind = exit_reason(trade, row["type"], price)
            try:
                trigger_fields = await self._trigger_fields(
                    client, trade, stamp, kind, now
                )
            except Exception:
                log.exception("live_trade_bot trigger lookup failed id=%s", trade["id"])
                trigger_fields = {"exit_reason": kind, "trigger_checked_at": None}
            await _update(
                db,
                trade["id"],
                status="closed",
                closed_at=stamp,
                exit_px=price,
                pnl_usdt=_decimal(row.get("realizedPnl")),
                fee_usdt=_decimal(row.get("fee")),
                funding_usdt=_decimal(row.get("fundingFee")),
                **trigger_fields,
            )
            return True
        elif trade["missing_since"] and now - trade["missing_since"] >= timedelta(
            hours=1
        ):
            kind = "time" if trade["close_requested_at"] else "unknown"
            await _update(
                db,
                trade["id"],
                status="closed",
                exit_reason=kind,
                closed_at=trade["missing_since"],
                trigger_checked_at=now,
            )
            return True
        return False

    async def _submit(
        self,
        db,
        client,
        settings,
        trade_id,
        symbol,
        side,
        cl_ord_id,
        now,
        *,
        ref_high: Decimal | None = None,
        tp_px: Decimal | None = None,
        sl_px: Decimal | None = None,
        error_state: dict | None = None,
        retry_cl_ord_id: str | None = None,
    ):
        self._assert_trading_allowed()
        try:
            try:
                catalog = await self._ensure_catalog(client)
            except Exception:
                catalog = None
            mapping_row, _ = await fetch_bn_okx_mapping(db, symbol)
            candidate_okx: str | None = None
            if mapping_row is not None and mapping_row.get("status") == "active":
                raw_okx = mapping_row.get("okx_symbol")
                if isinstance(raw_okx, str) and raw_okx.strip():
                    candidate_okx = raw_okx.strip()
            okx_last: Decimal | None = None
            if (
                candidate_okx is not None
                and isinstance(catalog, Mapping)
                and isinstance(catalog.get(candidate_okx), Mapping)
                and catalog[candidate_okx].get("state") == "live"
            ):
                try:
                    okx_last = _decimal((await client.ticker(candidate_okx))["last"])
                except Exception:
                    okx_last = None
            bn_last, bn_time = await fetch_fresh_binance_1m_close(db, symbol, now=now)
            gate = await resolve_okx_order_symbol(
                db,
                symbol,
                catalog=catalog,
                okx_last=okx_last,
                binance_last=bn_last,
                now=now,
                binance_price_time=bn_time,
            )
            if not gate.ok or gate.okx_symbol is None or gate.price_mult is None:
                await _update(
                    db,
                    trade_id,
                    status="skipped",
                    skip_reason=gate.reason or "okx_gate_refused",
                )
                return False
            exec_symbol = gate.okx_symbol
            price_mult = int(gate.price_mult)
            mult_dec = Decimal(price_mult)
            inst = catalog[exec_symbol]
            price = okx_last
            cooldown_since = now - timedelta(hours=_parse_live_cooldown_hours(settings))
            try:
                conflict = await has_active_symbol_conflict(
                    db, trade_id, exec_symbol, symbol
                )
                in_cooldown = (
                    False
                    if conflict
                    else await has_symbol_cooldown(
                        db,
                        exec_symbol,
                        symbol,
                        side,
                        cooldown_since,
                        exclude_trade_id=trade_id,
                    )
                )
            except ConflictCheckFailed:
                await _update(
                    db,
                    trade_id,
                    status="skipped",
                    skip_reason="conflict_check_failed",
                )
                return False
            if conflict:
                await _update(
                    db, trade_id, status="skipped", skip_reason="already_open"
                )
                return False
            if in_cooldown:
                await _update(db, trade_id, status="skipped", skip_reason="cooldown")
                return False
            ct, lot, minimum, tick = (
                _decimal(inst[key]) for key in ("ctVal", "lotSz", "minSz", "tickSz")
            )
            bal = await client.balance()
            total_eq = _decimal(bal.get("total_eq"))
            available = _decimal(bal.get("avail_usdt"))
            if (
                total_eq is None
                or total_eq <= 0
                or available is None
                or any(
                    value is None or value <= 0
                    for value in (price, ct, lot, minimum, tick)
                )
            ):
                raise OkxUnavailable("OKX 合约规格、价格或余额不可用")
            lever = _parse_live_leverage(settings, side)
            if lever is None:
                await _update(
                    db, trade_id, status="skipped", skip_reason="invalid_leverage"
                )
                return False
            effective_lever = _effective_live_leverage(lever, inst)
            if effective_lever is None:
                await _update(
                    db, trade_id, status="skipped", skip_reason="invalid_leverage"
                )
                return False
            max_pos = _parse_live_max_positions(settings)
            fee_denom = (
                Decimal("1") + Decimal(effective_lever) * LIVE_MARGIN_FEE_BUFFER_RATE
            )
            max_affordable = (available * LIVE_AVAILABLE_HEADROOM / fee_denom).quantize(
                Decimal("0.00000001"), rounding=ROUND_DOWN
            )
            margin = min(total_eq / Decimal(max_pos), max_affordable)
            notional = margin * Decimal(effective_lever)
            buffer = notional * LIVE_MARGIN_FEE_BUFFER_RATE
            if margin <= 0 or available < margin + buffer:
                await _update(
                    db,
                    trade_id,
                    status="skipped",
                    skip_reason="insufficient_margin",
                )
                return False
            size = contract_size_notional(notional, price, ct, lot, minimum)
            if size is None:
                await _update(db, trade_id, status="skipped", skip_reason="min_size")
                return False
            tp = None
            if tp_px is not None:
                tp = round_target_price(tp_px / mult_dec, price, tick, side)
                if tp is None:
                    await _update(
                        db, trade_id, status="skipped", skip_reason="invalid_tp"
                    )
                    return False
            scaled_ref_high = (ref_high / mult_dec) if ref_high is not None else None
            if sl_px is not None:
                sl = round_stop_price(sl_px / mult_dec, price, tick, side)
            elif side == "short":
                if scaled_ref_high is None or scaled_ref_high <= 0:
                    await _update(
                        db, trade_id, status="skipped", skip_reason="missing_sl"
                    )
                    return False
                if price >= scaled_ref_high:
                    await _update(
                        db,
                        trade_id,
                        status="skipped",
                        skip_reason="above_ref_high",
                        ref_px=price,
                    )
                    return False
                sl = e1a_short_stop_price(price, tick, scaled_ref_high)
            else:
                sl = x2_long_stop_price(price, tick)
            if sl is None or sl <= 0:
                await _update(db, trade_id, status="skipped", skip_reason="invalid_sl")
                return False
            positions = _open_positions(await client.positions())
            self._remember_open_positions(positions)
            if any(position["inst_id"] == exec_symbol for position in positions):
                await _update(
                    db, trade_id, status="skipped", skip_reason="already_open"
                )
                return False
            try:
                await _update(
                    db,
                    trade_id,
                    symbol=exec_symbol,
                    binance_symbol=symbol,
                    okx_price_mult=price_mult,
                    size=size,
                    ct_val=ct,
                    ref_px=price,
                    tp_px=tp,
                    sl_px=sl,
                )
            except Exception as exc:
                if not _is_unique_violation(exc):
                    raise
                await _update(
                    db, trade_id, status="skipped", skip_reason="already_open"
                )
                return False
            mode = (await client.account_config())["pos_mode"]
            pos_side = _pos_side(mode, side)
            # Never trust in-memory leverage cache on live; always enforce iso.
            if not (LIVE_MIN_LEVERAGE <= effective_lever <= LIVE_MAX_LEVERAGE):
                await _update(
                    db, trade_id, status="skipped", skip_reason="invalid_leverage"
                )
                return False
            book_data = None
            book_note: str | None = None
            entry_spread_bps: Decimal | None = None
            entry_impact_bps: Decimal | None = None
            books_fn = getattr(client, "books", None)
            if callable(books_fn):
                try:
                    book_data = await books_fn(exec_symbol, sz=LIVE_BOOK_LEVELS)
                except (OkxError, OkxUnavailable, TimeoutError) as exc:
                    log.warning(
                        "live_trade_bot book fetch failed (fail-open) "
                        "id=%s symbol=%s err=%s",
                        trade_id,
                        exec_symbol,
                        exc,
                    )
                    book_note = "book_unavailable"
                else:
                    book_res = evaluate_order_book(book_data, side, size)
                    if not book_res.available:
                        log.warning(
                            "live_trade_bot empty/invalid book (fail-open) "
                            "id=%s symbol=%s",
                            trade_id,
                            exec_symbol,
                        )
                        book_note = "book_unavailable"
                    elif book_res.thin:
                        await _update(
                            db,
                            trade_id,
                            status="skipped",
                            skip_reason="thin_book",
                            error=_format_book_gate_error(book_res),
                            entry_spread_bps=book_res.spread_bps_rounded,
                            entry_impact_bps=book_res.impact_bps_rounded,
                        )
                        return False
                    else:
                        entry_spread_bps = book_res.spread_bps_rounded
                        entry_impact_bps = book_res.impact_bps_rounded
            if entry_spread_bps is not None or entry_impact_bps is not None:
                await _update(
                    db,
                    trade_id,
                    entry_spread_bps=entry_spread_bps,
                    entry_impact_bps=entry_impact_bps,
                )
            await client.set_leverage(exec_symbol, pos_side, lever=effective_lever)
            order_side = "buy" if side == "long" else "sell"
            final_cl_ord_id = cl_ord_id
            final_size = size
            retry_note: str | None = None
            try:
                await client.place_order(
                    exec_symbol,
                    order_side,
                    pos_side,
                    size,
                    cl_ord_id,
                    tp,
                    sl,
                )
            except OkxError as first_exc:
                if not _is_insufficient_balance_error(first_exc):
                    raise
                existing_order = await client.order(exec_symbol, cl_ord_id)
                if existing_order is not None:
                    log.warning(
                        "live_trade_bot skipping retry; first clOrdId exists "
                        "id=%s symbol=%s cl_ord_id=%s state=%s",
                        trade_id,
                        exec_symbol,
                        cl_ord_id,
                        existing_order.get("state"),
                    )
                    canceled = existing_order.get("state") in {
                        "canceled",
                        "mmp_canceled",
                    }
                    if canceled and not _decimal(existing_order.get("avgPx")):
                        raise
                else:
                    cur_positions = _open_positions(await client.positions())
                    self._remember_open_positions(cur_positions)
                    if any(pos["inst_id"] == exec_symbol for pos in cur_positions):
                        await _update(
                            db,
                            trade_id,
                            status="skipped",
                            skip_reason="already_open",
                        )
                        return False
                    retry_size = floor_size_to_lot(
                        size * LIVE_RETRY_SIZE_FACTOR, lot, minimum
                    )
                    if retry_size is None:
                        await _update(
                            db,
                            trade_id,
                            status="skipped",
                            skip_reason="insufficient_margin",
                            error=f"retry1_min_size: {first_exc}",
                        )
                        return False
                    if book_data is not None:
                        retry_book = evaluate_order_book(book_data, side, retry_size)
                        if retry_book.available:
                            entry_spread_bps = retry_book.spread_bps_rounded
                            entry_impact_bps = retry_book.impact_bps_rounded
                    alt_cl_ord_id = retry_cl_ord_id or _retry_client_order_id(cl_ord_id)
                    retry_note = f"retry1_insufficient_balance: {size}->{retry_size}"
                    pre_retry_fields: dict = {
                        "cl_ord_id": alt_cl_ord_id,
                        "size": retry_size,
                        "error": retry_note,
                    }
                    if entry_spread_bps is not None or entry_impact_bps is not None:
                        pre_retry_fields["entry_spread_bps"] = entry_spread_bps
                        pre_retry_fields["entry_impact_bps"] = entry_impact_bps
                    await _update(db, trade_id, **pre_retry_fields)
                    await client.place_order(
                        exec_symbol,
                        order_side,
                        pos_side,
                        retry_size,
                        alt_cl_ord_id,
                        tp,
                        sl,
                    )
                    final_cl_ord_id = alt_cl_ord_id
                    final_size = retry_size
        except OkxError as exc:
            await _update(db, trade_id, status="failed", error=str(exc))
            disarmed = await self._record_live_error(db)
            if disarmed and error_state is not None:
                error_state["disarmed"] = True
            return False
        except OkxUnavailable:
            log.warning("live_trade_bot awaiting order reconciliation id=%s", trade_id)
            raise
        await self._reset_live_errors(db)
        open_fields: dict = {"status": "open", "size": final_size}
        final_note = "; ".join(part for part in (retry_note, book_note) if part)
        if final_note:
            open_fields["error"] = final_note
        if entry_spread_bps is not None or entry_impact_bps is not None:
            open_fields["entry_spread_bps"] = entry_spread_bps
            open_fields["entry_impact_bps"] = entry_impact_bps
        await _update(db, trade_id, **open_fields)
        await self._read_order(
            db,
            client,
            {
                "id": trade_id,
                "symbol": exec_symbol,
                "cl_ord_id": final_cl_ord_id,
                "status": "open",
            },
            now,
        )
        return True

    async def tick_jev(self, pool, *, decision_id=None):
        """Execute auto-selected picks on OKX live under LIVE_LOCK."""
        if self._is_binance_venue():
            log.info("live_trade_bot_jev skipped: %s", BINANCE_TRADING_DISABLED_MSG)
            return
        try:
            async with pool.acquire() as db:
                if decision_id is not None:
                    await db.fetchval(
                        "SELECT pg_advisory_lock($1::bigint)", LIVE_LOCK, timeout=60
                    )
                elif not await db.fetchval(
                    "SELECT pg_try_advisory_lock($1::bigint)", LIVE_LOCK
                ):
                    return
                try:
                    await self._tick_jev_locked(db, decision_id)
                finally:
                    await db.fetchval(
                        "SELECT pg_advisory_unlock($1::bigint)", LIVE_LOCK
                    )
        except Exception:
            log.exception("live_trade_bot_jev failed")

    async def _tick_jev_locked(self, db, decision_id):
        self._assert_trading_allowed()
        now = datetime.now(UTC)
        settings = await db.fetchrow(SETTINGS_ENV, "live")
        active = await db.fetch(ACTIVE_AUTO_ENV, "live")
        jev_enabled = bool(settings and dict(settings).get("jev_enabled"))
        saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", "live")
        if not saved:
            self.last_open_position_symbols = set()
            self.last_open_positions_until = 0.0
            return
        if any(
            trade["account_uid"] and trade["account_uid"] != saved.uid
            for trade in active
        ):
            log.warning("live_trade_bot_jev requires the original account for active")
            return

        unchecked = None
        if not jev_enabled and not active:
            unchecked = await db.fetch(
                UNCHECKED_ENV, now - timedelta(days=7), saved.uid, "live"
            )
            if not unchecked:
                return

        if self.credentials != saved:
            self.credentials = saved
            self.last_open_position_symbols = set()
            self.last_open_positions_until = 0.0
        client = self._client_for(saved)
        try:
            await self._backfill_triggers(db, client, now, saved.uid, trades=unchecked)
        except Exception:
            log.exception("live_trade_bot_jev trigger backfill failed")
        if not jev_enabled and not active:
            return
        if jev_enabled:
            await db.execute(
                "UPDATE trade_bot_settings SET last_run = $1 "
                "WHERE exchange = 'okx' AND env = 'live'",
                now,
            )
        positions = _open_positions(await client.positions())
        self._remember_open_positions(positions)
        # Never swap an open position; open positions use SL + 48h timeout.
        await self.reconcile(db, client, active, positions, now, exit_signals=None)
        if jev_enabled:
            await self.open_jev_candidates(
                db,
                client,
                settings,
                decision_id,
                positions,
                now,
                account_uid=saved.uid,
                saved=saved,
            )

    async def open_jev_candidates(
        self,
        db,
        client,
        settings,
        decision_id,
        positions,
        now,
        *,
        account_uid=None,
        saved=None,
    ):
        """No signal source; enforce daily-loss guard and open no new orders."""
        self._assert_trading_allowed()
        settings_map = dict(settings)
        active = await db.fetch(ACTIVE_AUTO_ENV, "live")
        if not active:
            return
        realized = Decimal(
            str(await db.fetchval(TODAY_AUTO_PNL_ENV, day_start(now), "live") or 0)
        )
        unrealized = compute_live_auto_unrealized(active, positions)
        equity = _decimal((await client.balance())["total_eq"])
        if equity is None or equity <= 0:
            raise OkxUnavailable("OKX 未返回有效账户权益")
        daily_pct = _parse_live_daily_loss_pct(settings_map)
        if realized + unrealized <= -daily_pct * equity:
            await disarm_live(db, "daily_stop")
        return


def exit_reason(trade, history_type, price):
    if history_type in {"3", "4"}:
        return "liquidation"
    if trade["close_requested_at"]:
        return "signal" if dict(trade).get("exit_signal") else "time"
    if price is None or trade["entry_px"] is None:
        return "unknown"
    if price == trade["entry_px"]:
        return "manual"
    favorable = (price > trade["entry_px"]) == (trade["side"] == "long")
    if dict(trade).get("tp_px") is None and favorable:
        return "manual"
    return "tp" if favorable else "sl"

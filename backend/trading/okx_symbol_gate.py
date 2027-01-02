"""Fail-closed OKX order symbol gate backed by verified public.bn_symbols mappings.

Signals are computed from Binance data; orders execute on OKX. Never match
contracts by name — only use the verified mapping maintained in ``bn_symbols``
(handles renamed coins, 1000x unit multipliers, and same-name-different-coin
traps such as BB and ON).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from backend.binance.symbols import OKX_PRICE_MAX_DIFF

log = logging.getLogger(__name__)

OKX_MAPPING_MAX_AGE = timedelta(hours=3)
BINANCE_PRICE_MAX_AGE = timedelta(minutes=3)

FETCH_BN_OKX_MAPPING_SQL = """
SELECT symbol, binance_symbol, status, okx_symbol, okx_price_mult, okx_checked_at
FROM public.bn_symbols
WHERE symbol = $1 OR binance_symbol = $1
ORDER BY (symbol = $1) DESC
LIMIT 1
"""

FETCH_ACTIVE_BN_OKX_MAPPINGS_SQL = """
SELECT symbol, okx_symbol, okx_price_mult, okx_checked_at
FROM public.bn_symbols
WHERE status = 'active'
  AND okx_symbol IS NOT NULL
"""

FETCH_LATEST_BN_1M_CLOSE_SQL = """
SELECT close, time
FROM public.bn_kline_1m
WHERE symbol = $1
ORDER BY time DESC
LIMIT 1
"""


@dataclass(frozen=True)
class OkxSymbolGateResult:
    """Decision returned by ``resolve_okx_order_symbol``."""

    ok: bool
    okx_symbol: str | None = None
    price_mult: int | None = None
    reason: str | None = None
    diff_bps: float | None = None


def _refuse(reason: str, *, diff_bps: float | None = None) -> OkxSymbolGateResult:
    return OkxSymbolGateResult(ok=False, reason=reason, diff_bps=diff_bps)


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _parse_positive_decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    return dec


def _parse_positive_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not dec.is_finite() or dec <= 0 or dec != int(dec):
        return None
    return int(dec)


async def fetch_bn_okx_mapping(
    db: Any,
    binance_symbol: str,
) -> tuple[Mapping[str, Any] | None, str | None]:
    """Read one verified mapping row from ``public.bn_symbols`` (fail closed)."""
    if not isinstance(binance_symbol, str) or not binance_symbol.strip():
        return None, "invalid_symbol"
    fetchrow = getattr(db, "fetchrow", None)
    if not callable(fetchrow):
        return None, "db_error"
    try:
        row = await fetchrow(FETCH_BN_OKX_MAPPING_SQL, binance_symbol.strip())
    except Exception as exc:
        log.warning(
            "okx_symbol_gate db lookup failed symbol=%s err=%s",
            binance_symbol,
            type(exc).__name__,
        )
        return None, "db_error"
    if row is None:
        return None, None
    if not isinstance(row, Mapping):
        try:
            row = dict(row)
        except Exception:
            return None, "db_error"
    return row, None


async def fetch_fresh_binance_1m_close(
    db: Any,
    binance_symbol: str,
    *,
    now: datetime,
) -> tuple[Decimal | None, datetime | None]:
    """Read latest Binance 1m close and bar time from ``public.bn_kline_1m``.

    Returns ``(close, bar_time)`` only when a positive finite close exists and
    ``now - bar_time <= BINANCE_PRICE_MAX_AGE`` (3 minutes). Missing, stale, or
    unreadable data returns ``(None, bar_time_or_none)`` so callers fail closed.
    """
    if (
        not isinstance(binance_symbol, str)
        or not binance_symbol.strip()
        or not isinstance(now, datetime)
    ):
        return None, None
    fetchrow = getattr(db, "fetchrow", None)
    if not callable(fetchrow):
        return None, None
    try:
        row = await fetchrow(FETCH_LATEST_BN_1M_CLOSE_SQL, binance_symbol.strip())
    except Exception as exc:
        log.warning(
            "okx_symbol_gate binance 1m close lookup failed symbol=%s err=%s",
            binance_symbol,
            type(exc).__name__,
        )
        return None, None
    if row is None:
        return None, None
    if not isinstance(row, Mapping):
        try:
            row = dict(row)
        except Exception:
            return None, None
    bar_time = row.get("time")
    close_px = _parse_positive_decimal(row.get("close"))
    if close_px is None or not isinstance(bar_time, datetime):
        return None, bar_time if isinstance(bar_time, datetime) else None
    if _to_utc(now) - _to_utc(bar_time) > BINANCE_PRICE_MAX_AGE:
        return None, bar_time
    return close_px, bar_time


async def map_tradable_binance_symbols(
    db: Any,
    okx_tradable: set[str] | frozenset[str],
    *,
    now: datetime,
) -> dict[str, str]:
    """Map active Binance symbols to live OKX symbols via fresh ``bn_symbols`` rows.

    Returns ``{binance_symbol: okx_symbol}`` only for active, fresh (<= 3h),
    positive-multiplier mappings whose ``okx_symbol`` is in ``okx_tradable``.
    Fails closed (returns ``{}``) on empty ``okx_tradable`` or any DB error.
    """
    if not okx_tradable or not isinstance(now, datetime):
        return {}
    fetch = getattr(db, "fetch", None)
    if not callable(fetch):
        return {}
    try:
        rows = await fetch(FETCH_ACTIVE_BN_OKX_MAPPINGS_SQL)
    except Exception as exc:
        log.warning(
            "okx_symbol_gate active mapping fetch failed err=%s",
            type(exc).__name__,
        )
        return {}
    now_utc = _to_utc(now)
    mapped: dict[str, str] = {}
    for raw in rows or ():
        row = raw if isinstance(raw, Mapping) else dict(raw)
        bn_sym = row.get("symbol")
        okx_sym = row.get("okx_symbol")
        checked_at = row.get("okx_checked_at")
        mult = _parse_positive_int(row.get("okx_price_mult"))
        if (
            isinstance(bn_sym, str)
            and isinstance(okx_sym, str)
            and okx_sym in okx_tradable
            and mult is not None
            and isinstance(checked_at, datetime)
            and now_utc - _to_utc(checked_at) <= OKX_MAPPING_MAX_AGE
        ):
            mapped[bn_sym] = okx_sym
    return mapped


async def resolve_okx_order_symbol(
    db: Any,
    binance_symbol: str,
    *,
    catalog: Mapping[str, Any] | None,
    okx_last: Any,
    binance_last: Any,
    now: datetime,
    binance_price_time: datetime | None = None,
) -> OkxSymbolGateResult:
    """Resolve a Binance symbol to a live OKX swap contract or refuse (fail closed).

    Uses ``public.bn_symbols`` exclusively (never matches by name). Verifies:
      1. Active row exists in ``public.bn_symbols``.
      2. ``okx_symbol`` is populated (null -> ``not_on_okx``).
      3. ``okx_checked_at`` is present and not older than 3 hours.
      4. ``okx_price_mult`` is a positive integer.
      5. ``catalog`` is available, contains ``okx_symbol``, and ``state == 'live'``.
      6. ``okx_last`` is positive finite; ``binance_last`` is positive finite and
         (when ``binance_price_time`` is supplied) not older than 3 minutes.
      7. ``|okx_last * price_mult / binance_last - 1| <= OKX_PRICE_MAX_DIFF``.
    """
    try:
        if not isinstance(binance_symbol, str) or not binance_symbol.strip():
            return _refuse("invalid_symbol")
        if not isinstance(now, datetime):
            return _refuse("invalid_now")
        now_utc = _to_utc(now)

        row, db_err = await fetch_bn_okx_mapping(db, binance_symbol)
        if db_err is not None:
            return _refuse(db_err)
        if row is None:
            return _refuse("no_bn_symbol")
        if row.get("status") != "active":
            return _refuse("bn_symbol_inactive")

        raw_okx_symbol = row.get("okx_symbol")
        if not isinstance(raw_okx_symbol, str) or not raw_okx_symbol.strip():
            return _refuse("not_on_okx")
        okx_symbol = raw_okx_symbol.strip()

        checked_at = row.get("okx_checked_at")
        if not isinstance(checked_at, datetime):
            return _refuse("mapping_stale")
        if now_utc - _to_utc(checked_at) > OKX_MAPPING_MAX_AGE:
            return _refuse("mapping_stale")

        price_mult = _parse_positive_int(row.get("okx_price_mult"))
        if price_mult is None:
            return _refuse("invalid_price_mult")

        if catalog is None or not isinstance(catalog, Mapping):
            return _refuse("catalog_unavailable")
        try:
            if len(catalog) == 0:
                return _refuse("catalog_unavailable")
            inst = catalog.get(okx_symbol)
            if inst is None:
                return _refuse("okx_not_in_catalog")
            if not isinstance(inst, Mapping):
                return _refuse("catalog_unavailable")
            state = inst.get("state")
        except Exception as exc:
            log.warning(
                "okx_symbol_gate catalog unreadable okx_symbol=%s err=%s",
                okx_symbol,
                type(exc).__name__,
            )
            return _refuse("catalog_unavailable")

        if state != "live":
            return _refuse("okx_not_live")

        okx_px = _parse_positive_decimal(okx_last)
        if okx_px is None:
            return _refuse("missing_okx_price")

        if binance_price_time is not None:
            if not isinstance(binance_price_time, datetime):
                return _refuse("missing_binance_price")
            if now_utc - _to_utc(binance_price_time) > BINANCE_PRICE_MAX_AGE:
                return _refuse("missing_binance_price")

        bn_px = _parse_positive_decimal(binance_last)
        if bn_px is None:
            return _refuse("missing_binance_price")

        rel_diff = (okx_px * Decimal(price_mult)) / bn_px - Decimal("1")
        diff_bps = float(rel_diff * Decimal("10000"))
        if abs(rel_diff) > OKX_PRICE_MAX_DIFF:
            return _refuse("price_mismatch", diff_bps=diff_bps)

        return OkxSymbolGateResult(
            ok=True,
            okx_symbol=okx_symbol,
            price_mult=price_mult,
            reason=None,
            diff_bps=diff_bps,
        )
    except Exception as exc:
        log.warning(
            "okx_symbol_gate unexpected error symbol=%s err=%s",
            binance_symbol,
            type(exc).__name__,
        )
        return _refuse("gate_error")

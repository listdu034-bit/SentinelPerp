"""Read open up-cycles with live price and drawdown."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from backend.binance.features import is_pre_live_cycle
from backend.library.cycles import (
    BINANCE_EARLIEST_CTE_SQL,
    binance_case_window_joins,
)
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    SLOT_MINUTE_FRESHNESS,
)

OPEN_CYCLES_CACHE_KEY = "api:library:cycles:open:v2"
OPEN_CYCLES_CACHE_TTL = 30
OPEN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
EXCLUDED_SYMBOLS = ("BTC-USDT-SWAP", "ETH-USDT-SWAP")

OPEN_CYCLES_SQL = """
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at,
       c.extreme_at, c.extreme_price, c.low_at, c.low_price,
       c.evaluated_at
FROM library_cycles c
WHERE c.direction = 'up'
  AND c.status = 'open'
  AND c.end_at IS NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.symbol <> ALL($1::text[])
ORDER BY c.trigger_at DESC, c.id DESC
"""

BINANCE_OPEN_CYCLES_SQL = f"""
WITH {BINANCE_EARLIEST_CTE_SQL}
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at,
       c.extreme_at, c.extreme_price, c.low_at, c.low_price,
       c.evaluated_at,
       CASE WHEN c.status = 'complete' THEN win.win_end ELSE NULL END
           AS padding_until
FROM library_cycles c
LEFT JOIN earliest_by_sym e ON e.symbol = c.symbol
{binance_case_window_joins("e.earliest")}
WHERE c.direction = 'up'
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.symbol <> ALL($1::text[])
  AND (c.prior_high_close IS NULL OR c.breakout_at IS NOT NULL)
  AND (
      (c.status = 'open' AND c.end_at IS NULL)
      OR (
          c.status = 'complete'
          AND c.end_at IS NOT NULL
          AND (c.copied_through IS NULL OR c.copied_through < win.win_end)
      )
  )
ORDER BY c.trigger_at DESC, c.id DESC
"""

OPEN_LIVE_PRICES_SQL = """
SELECT DISTINCT ON (symbol) symbol, time AS price_at, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND time <= $3
  AND price_close > 0
  AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""


def _finite_pos(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) and num > 0 else None


def _finite_num(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def derive_open_cycle_stage(cycle: Mapping[str, Any]) -> str:
    """Derive a concise Chinese stage label from plain open-cycle price facts."""
    rise = _finite_num(cycle.get("rise_now_pct"))
    if rise is not None and rise >= 30.0:
        return "主升"
    return "起涨"


def _iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.astimezone(timezone.utc).isoformat()


async def read_open_cycles(
    db: Any,
    now: datetime | None = None,
    *,
    venue: str = "okx",
    statement_timeout_seconds: int = 4,
) -> dict[str, Any]:
    """Load all open up-cycles with live price and drawdown."""
    as_of = now or datetime.now(timezone.utc)
    timeout_s = max(1, int(statement_timeout_seconds))
    async with db.transaction(readonly=True):
        await db.execute(f"SET LOCAL statement_timeout = '{timeout_s}s'")
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        rows = await db.fetch(
            BINANCE_OPEN_CYCLES_SQL if venue == "binance" else OPEN_CYCLES_SQL,
            list(EXCLUDED_SYMBOLS),
        )
        if not rows:
            return {"cycles": [], "total": 0, "as_of": _iso(as_of)}

        symbols = sorted({r["symbol"] for r in rows})

        price_rows = await db.fetch(
            OPEN_LIVE_PRICES_SQL,
            symbols,
            as_of - SLOT_MINUTE_FRESHNESS,
            as_of,
        )
        price_by_sym = {r["symbol"]: r for r in price_rows}

    cycles: list[dict[str, Any]] = []
    for row in rows:
        cid = int(row["id"])
        sym = row["symbol"]
        trigger_at = row["trigger_at"]
        start_price = _finite_pos(row["start_price"])
        extreme_price = _finite_pos(row["extreme_price"])

        live = price_by_sym.get(sym)
        cur_price = _finite_pos(live["price_close"]) if live is not None else None
        price_at = live["price_at"] if live is not None else None

        type_insufficient = is_pre_live_cycle(row["start_at"], venue=venue)

        high_candidates = [
            v for v in (extreme_price, cur_price) if v is not None and v > 0
        ]
        running_high = max(high_candidates) if high_candidates else None

        rise_now_pct = (
            round((cur_price / start_price - 1.0) * 100.0, 2)
            if cur_price is not None and start_price is not None
            else None
        )
        drawdown_from_high_pct = (
            round(min(0.0, (cur_price / running_high - 1.0) * 100.0), 2)
            if cur_price is not None and running_high is not None
            else None
        )
        hours_since_trigger = (
            round(max(0.0, (as_of - trigger_at).total_seconds() / 3600.0), 2)
            if trigger_at is not None
            else None
        )

        item = {
            "id": cid,
            "symbol": sym,
            "start_at": _iso(row["start_at"]),
            "start_price": start_price,
            "trigger_at": _iso(trigger_at),
            "extreme_at": _iso(row["extreme_at"]),
            "extreme_price": extreme_price,
            "running_high": running_high,
            "current_price": cur_price,
            "price_at": _iso(price_at),
            "rise_now_pct": rise_now_pct,
            "drawdown_from_high_pct": drawdown_from_high_pct,
            "hours_since_trigger": hours_since_trigger,
            "type": None if type_insufficient else row.get("type"),
            "type_insufficient": type_insufficient,
        }
        if venue == "binance":
            padding_until = row["padding_until"] if "padding_until" in row else None
            item["padding_until"] = _iso(padding_until)
        cycles.append(item)

    return {"cycles": cycles, "total": len(cycles), "as_of": _iso(as_of)}


def filter_open_cycles(
    payload: Mapping[str, Any],
    symbol: str | None,
) -> dict[str, Any]:
    """Filter a cached open-cycles payload by case-insensitive symbol substring."""
    needle = (symbol or "").strip().upper()
    items = payload.get("cycles") or []
    if not needle:
        return {
            "cycles": list(items),
            "total": len(items),
            "as_of": payload.get("as_of"),
        }
    filtered = [item for item in items if needle in str(item.get("symbol", "")).upper()]
    return {
        "cycles": filtered,
        "total": len(filtered),
        "as_of": payload.get("as_of"),
    }

"""Read open up-cycles with live price, S -> T chain, and active exit signals."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from backend.binance.features import is_pre_live_cycle
from backend.library.cycles import (
    BINANCE_EARLIEST_CTE_SQL,
    binance_case_window_joins,
)
from backend.library.fall_labels import RISE_PRIORITY, TOP_PRIORITY
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    SLOT_MINUTE_FRESHNESS,
    evaluate_live_exit_signals,
    exit_signal_label,
    pick_highest_priority_exit,
)

OPEN_CYCLES_CACHE_KEY = "api:library:cycles:open:v1"
OPEN_CYCLES_CACHE_TTL = 30
OPEN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
OPEN_EXIT_LOOKBACK = timedelta(hours=1)
OPEN_LONG_RULE_LOOKBACK = timedelta(hours=24)
EXCLUDED_SYMBOLS = ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
LONG_RULE_EVENTS_TABLE_SQL = "SELECT to_regclass('shadow_signal_events') IS NOT NULL"
OPEN_LONG_RULES_SQL = """
SELECT symbol, signal, max(t) AS last_t
FROM shadow_signal_events
WHERE symbol = ANY($1::text[])
  AND t >= $2::timestamptz
  AND t <= $3::timestamptz
  AND (
      (signal = 'A' AND signal_group = 'short_keg' AND side = 1)
      OR (signal = 'B' AND signal_group = 'crowded')
  )
GROUP BY symbol, signal
"""
LONG_RULE_BADGES: Mapping[str, tuple[str, str, str]] = {
    "A": ("R1", "空头点火 · 做多进场", "long"),
    "B": ("R2", "杀空结束 · 做多离场", "exit"),
}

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

OPEN_CYCLE_EVENTS_SQL = """
SELECT id, cycle_id, kind, type, first_at, ref_high, ref_high_at,
       cleared_at, clear_reason
FROM cycle_type_events
WHERE cycle_id = ANY($1::bigint[])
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
    """Derive a concise Chinese stage label for an open up-cycle."""
    dd = _finite_num(cycle.get("drawdown_from_high_pct"))
    if dd is not None and dd <= -10.0:
        return "回落"
    if (
        cycle.get("top_type")
        or cycle.get("exit_signal")
        or cycle.get("t3_platform_warning")
    ):
        return "见顶"
    rise = _finite_num(cycle.get("rise_now_pct"))
    if (rise is not None and rise >= 30.0) or cycle.get("rise_type"):
        return "主升"
    return "起涨"


def _iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.astimezone(timezone.utc).isoformat()


def select_open_cycle_s_t(
    events: Sequence[Mapping[str, Any]],
    now: datetime,
    *,
    broke_lookback: timedelta = OPEN_EXIT_LOOKBACK,
) -> tuple[str | None, str | None, str | None, float | None]:
    """Pick live S, T (plus clear_reason), and active ref_high for one open cycle."""
    rise_candidates = [
        e for e in events if e.get("kind") == "rise" and e.get("type") in RISE_PRIORITY
    ]
    rise_type: str | None = None
    if rise_candidates:
        rise_candidates.sort(
            key=lambda e: (
                RISE_PRIORITY[e["type"]],
                -e["first_at"].timestamp(),
                -int(e.get("id") or 0),
            )
        )
        rise_type = rise_candidates[0]["type"]

    cutoff = now - broke_lookback
    top_candidates = [
        e
        for e in events
        if e.get("kind") == "top"
        and e.get("type") in TOP_PRIORITY
        and (
            e.get("cleared_at") is None
            or (
                e.get("type") == "t3_platform"
                and e.get("clear_reason") == "broke"
                and e.get("cleared_at") is not None
                and e["cleared_at"] >= cutoff
            )
        )
    ]
    top_type: str | None = None
    top_clear_reason: str | None = None
    if top_candidates:
        top_candidates.sort(
            key=lambda e: (
                TOP_PRIORITY[e["type"]],
                -e["first_at"].timestamp(),
                -int(e.get("id") or 0),
            )
        )
        best_top = top_candidates[0]
        top_type = best_top["type"]
        top_clear_reason = best_top.get("clear_reason")

    active_highs = [
        ref_h
        for e in events
        if e.get("cleared_at") is None
        and (ref_h := _finite_pos(e.get("ref_high"))) is not None
    ]
    active_ref_high = max(active_highs) if active_highs else None
    return rise_type, top_type, top_clear_reason, active_ref_high


async def read_open_cycles(
    db: Any,
    now: datetime | None = None,
    *,
    venue: str = "okx",
    statement_timeout_seconds: int = 4,
) -> dict[str, Any]:
    """Load all open up-cycles with live price, drawdown, S -> T, and exit signal."""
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

        cycle_ids = [int(r["id"]) for r in rows]
        symbols = sorted({r["symbol"] for r in rows})

        price_rows = await db.fetch(
            OPEN_LIVE_PRICES_SQL,
            symbols,
            as_of - SLOT_MINUTE_FRESHNESS,
            as_of,
        )
        price_by_sym = {r["symbol"]: r for r in price_rows}

        event_rows = await db.fetch(OPEN_CYCLE_EVENTS_SQL, cycle_ids)
        events_by_cycle: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
        for ev in event_rows:
            events_by_cycle[int(ev["cycle_id"])].append(ev)

        exit_states = await evaluate_live_exit_signals(
            db, symbols, as_of, lookback=OPEN_EXIT_LOOKBACK
        )

        long_rules_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
        if hasattr(db, "fetchval") and await db.fetchval(LONG_RULE_EVENTS_TABLE_SQL):
            rule_rows = await db.fetch(
                OPEN_LONG_RULES_SQL,
                symbols,
                as_of - OPEN_LONG_RULE_LOOKBACK,
                as_of,
            )
            for rr in rule_rows:
                meta = LONG_RULE_BADGES.get(str(rr["signal"]))
                if meta is None:
                    continue
                code, label, tone = meta
                long_rules_by_sym[str(rr["symbol"])].append(
                    {
                        "code": code,
                        "label": label,
                        "tone": tone,
                        "t": _iso(rr["last_t"]),
                    }
                )
            for badges in long_rules_by_sym.values():
                badges.sort(key=lambda b: b["t"] or "", reverse=True)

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
        if type_insufficient:
            rise_type = top_type = top_clear_reason = active_ref_high = None
        else:
            rise_type, top_type, top_clear_reason, active_ref_high = (
                select_open_cycle_s_t(events_by_cycle.get(cid, ()), as_of)
            )

        high_candidates = [
            v
            for v in (extreme_price, cur_price, active_ref_high)
            if v is not None and v > 0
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

        exit_state = exit_states.get(sym)
        fresh_triggers = (
            [
                t
                for t in exit_state.triggers
                if trigger_at is None or t.event_at >= trigger_at
            ]
            if exit_state is not None
            else []
        )
        top_exit = pick_highest_priority_exit(fresh_triggers)
        exit_sig = top_exit.signal if top_exit is not None else None
        exit_label = exit_signal_label(exit_sig)
        exit_at = top_exit.event_at if top_exit is not None else None
        t3_warning = bool(exit_state and exit_state.t3_platform_warning)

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
            "rise_type": rise_type,
            "top_type": top_type,
            "top_clear_reason": top_clear_reason,
            "type_insufficient": type_insufficient,
            "exit_signal": exit_sig,
            "exit_signal_label": exit_label,
            "exit_signal_at": _iso(exit_at),
            "t3_platform_warning": t3_warning,
            "long_rule_signals": long_rules_by_sym.get(sym, []),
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

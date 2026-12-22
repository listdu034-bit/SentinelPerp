"""Fall-phase shape labels (F1..F5) and S/T selection for completed library cycles."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from backend.binance.features import is_pre_live_cycle

FALL_TYPES = (
    "f1_waterfall",
    "f2_stairstep",
    "f3_squeeze_bounce",
    "f4_sideways",
    "f5_other",
)
FALL_BASIS = ("full", "price_only")

BOUNCE_MIN_PCT = 0.08
SQUEEZE_BOUNCE_MIN_PCT = 0.15
SQUEEZE_FUNDING_BPS = -5.0
FEATURE_COVERAGE_MIN = 0.50

RISE_PRIORITY = {
    "s2_rocket": 1,
    "s1_slow": 2,
    "s3_retail_long": 3,
    "s4_build": 4,
}
TOP_PRIORITY = {
    "t1_blowoff": 1,
    "t2_post_short": 2,
    "t3_platform": 3,
    "t4_long_crowd": 4,
}

FALL_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
FORCE_CUSTOM_PLAN_SQL = "SET LOCAL plan_cache_mode = force_custom_plan"

FALL_HOURLY_SQL = """
SELECT hour, high, low, close, oi_usd, funding_avg, funding_minutes,
       account_ls_last, long_liq_usd, short_liq_usd
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2
  AND hour <= $3
ORDER BY hour
"""

UPDATE_FALL_LABEL_IF_NULL_SQL = """
UPDATE library_cycles
SET fall_type = $2,
    fall_type_basis = $3,
    fall_metrics = $4::jsonb,
    updated_at = now()
WHERE id = $1
  AND fall_type IS NULL
"""

UPDATE_FALL_LABEL_SQL = """
UPDATE library_cycles
SET fall_type = $2,
    fall_type_basis = $3,
    fall_metrics = $4::jsonb,
    updated_at = now()
WHERE id = $1
"""


@dataclass(frozen=True, slots=True)
class FallClassification:
    fall_type: str
    fall_type_basis: str
    fall_metrics: dict[str, int | float | None]


def _coin_oi(bar: Mapping[str, Any] | None) -> float | None:
    if bar is None:
        return None
    oi_usd = bar.get("oi_usd")
    close = bar.get("close")
    if oi_usd is None or close is None or oi_usd <= 0 or close <= 0:
        return None
    return float(oi_usd) / float(close)


def _has_feature_data(bar: Mapping[str, Any]) -> bool:
    if bar.get("funding_avg") is not None:
        return True
    if bar.get("account_ls_last") is not None:
        return True
    short_liq = bar.get("short_liq_usd")
    long_liq = bar.get("long_liq_usd")
    return bool(
        (short_liq is not None and short_liq > 0)
        or (long_liq is not None and long_liq > 0)
    )


def _weighted_funding_bps(bars: Sequence[Mapping[str, Any]]) -> float | None:
    num = 0.0
    den = 0.0
    for bar in bars:
        fa = bar.get("funding_avg")
        fm = bar.get("funding_minutes")
        if fa is not None and fm:
            num += float(fa) * float(fm)
            den += float(fm)
    return None if den < 30 else round(1e4 * num / den, 2)


def _evaluate_bounce(
    fall: Sequence[Mapping[str, Any]],
    *,
    trough_h: datetime,
    trough_ls: float | None,
    b_high_h: datetime,
    size: float,
    basis: str,
) -> dict[str, Any]:
    """Evaluate bounce squeeze signature strictly over (trough_h, b_high_h]."""
    window = [bar for bar in fall if trough_h < bar["hour"] <= b_high_h]
    squeeze = False
    if basis == "full":
        short_liq = sum(float(bar.get("short_liq_usd") or 0.0) for bar in window)
        long_liq = sum(float(bar.get("long_liq_usd") or 0.0) for bar in window)
        funds = [
            1e4 * float(bar["funding_avg"])
            for bar in window
            if bar.get("funding_avg") is not None
        ]
        ls_vals = [
            float(bar["account_ls_last"])
            for bar in window
            if bar.get("account_ls_last") is not None
        ]
        ls_end = ls_vals[-1] if ls_vals else trough_ls
        funding_neg = bool(funds) and min(funds) < SQUEEZE_FUNDING_BPS
        ls_dropped = trough_ls is not None and ls_end is not None and ls_end < trough_ls
        squeeze = short_liq > long_liq and (funding_neg or ls_dropped)
    return {
        "t_h": trough_h,
        "b_h": b_high_h,
        "size": size,
        "squeeze": squeeze,
    }


def classify_fall(
    bars: Sequence[Mapping[str, Any]],
    *,
    extreme_at: datetime | None,
    extreme_price: float | None,
    low_at: datetime | None,
    low_price: float | None,
) -> FallClassification | None:
    """Classify the completed fall segment (extreme_at, low_at] into F1..F5."""
    if (
        extreme_at is None
        or low_at is None
        or low_at <= extreme_at
        or extreme_price is None
        or extreme_price <= 0
        or low_price is None
        or low_price <= 0
    ):
        return None

    ordered = sorted(bars, key=lambda r: r["hour"])
    top_bar = next((r for r in ordered if r["hour"] == extreme_at), None)
    fall = [
        r
        for r in ordered
        if extreme_at < r["hour"] <= low_at
        and r.get("low") is not None
        and float(r["low"]) > 0
    ]
    if not fall:
        return None

    feature_bars = sum(1 for r in fall if _has_feature_data(r))
    basis = "full" if feature_bars / len(fall) >= FEATURE_COVERAGE_MIN else "price_only"

    bounces: list[dict[str, Any]] = []
    trough: float | None = None
    trough_h: datetime | None = None
    trough_ls: float | None = None
    b_high: float | None = None
    b_high_h: datetime | None = None

    for bar in fall:
        low_val = float(bar["low"])
        if trough is None or low_val < trough:
            if (
                trough is not None
                and trough_h is not None
                and b_high is not None
                and b_high_h is not None
                and b_high / trough - 1.0 >= BOUNCE_MIN_PCT
            ):
                bounces.append(
                    _evaluate_bounce(
                        fall,
                        trough_h=trough_h,
                        trough_ls=trough_ls,
                        b_high_h=b_high_h,
                        size=b_high / trough - 1.0,
                        basis=basis,
                    )
                )
            trough = low_val
            trough_h = bar["hour"]
            raw_ls = bar.get("account_ls_last")
            trough_ls = float(raw_ls) if raw_ls is not None else None
            b_high = None
            b_high_h = None
        else:
            raw_high = bar.get("high")
            if raw_high is not None:
                high_val = float(raw_high)
                if b_high is None or high_val > b_high:
                    b_high = high_val
                    b_high_h = bar["hour"]

    depth = 1.0 - float(low_price) / float(extreme_price)
    hrs = (low_at - extreme_at).total_seconds() / 3600.0
    sq15 = basis == "full" and any(
        b["squeeze"] and b["size"] >= SQUEEZE_BOUNCE_MIN_PCT for b in bounces
    )

    if sq15:
        fall_type = "f3_squeeze_bounce"
    elif depth >= 0.30 and hrs <= 24.0 and not bounces:
        fall_type = "f1_waterfall"
    elif depth >= 0.25 and (hrs > 24.0 or any(not b["squeeze"] for b in bounces)):
        fall_type = "f2_stairstep"
    elif depth < 0.25 and hrs >= 48.0:
        fall_type = "f4_sideways"
    else:
        fall_type = "f5_other"

    first_leg_low = bounces[0]["t_h"] if bounces else low_at
    leg1 = [r for r in fall if r["hour"] <= first_leg_low]
    leg1_depth_pct = (
        round(
            100.0 * (1.0 - min(float(r["low"]) for r in leg1) / float(extreme_price)),
            2,
        )
        if leg1
        else None
    )
    leg1_hours = round((first_leg_low - extreme_at).total_seconds() / 3600.0, 2)

    low_bar = next((r for r in fall if r["hour"] == low_at), fall[-1])
    oi_top = _coin_oi(top_bar)
    oi_low = _coin_oi(low_bar)
    oi_chg_pct = (
        round(100.0 * (oi_low / oi_top - 1.0), 2)
        if oi_top is not None and oi_low is not None
        else None
    )

    fund_vals = [
        float(r["funding_avg"]) for r in fall if r.get("funding_avg") is not None
    ]
    short_carry_pct = round(100.0 * (sum(fund_vals) / 8.0), 3) if fund_vals else None

    metrics: dict[str, int | float | None] = {
        "bounces_ge8": len(bounces),
        "squeeze_bounces": (
            sum(1 for b in bounces if b["squeeze"]) if basis == "full" else None
        ),
        "max_bounce_pct": (
            round(100.0 * max(b["size"] for b in bounces), 2) if bounces else None
        ),
        "leg1_depth_pct": leg1_depth_pct,
        "leg1_hours": leg1_hours,
        "fall_funding_bps": _weighted_funding_bps(fall),
        "oi_chg_pct": oi_chg_pct,
        "short_carry_pct": short_carry_pct,
    }
    return FallClassification(
        fall_type=fall_type,
        fall_type_basis=basis,
        fall_metrics=metrics,
    )


def select_cycle_s_t(
    events: Sequence[Mapping[str, Any]],
    extreme_at: datetime | None,
) -> tuple[str | None, str | None, str | None]:
    """Deterministically pick one rise (S) and one top (T, clear_reason) for a cycle."""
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

    top_type: str | None = None
    top_clear_reason: str | None = None
    if extreme_at is not None:
        top_candidates = [
            e
            for e in events
            if e.get("kind") == "top"
            and e.get("type") in TOP_PRIORITY
            and e.get("ref_high_at") is not None
            and e["ref_high_at"] <= extreme_at
        ]
        if top_candidates:
            top_candidates.sort(
                key=lambda e: (
                    0 if e["ref_high_at"] == extreme_at else 1,
                    -e["ref_high_at"].timestamp(),
                    TOP_PRIORITY[e["type"]],
                    -e["first_at"].timestamp(),
                    -int(e.get("id") or 0),
                )
            )
            best = top_candidates[0]
            top_type = best["type"]
            top_clear_reason = best.get("clear_reason")

    return rise_type, top_type, top_clear_reason


async def compute_and_store_fall_label(
    db: Any,
    cycle: Mapping[str, Any],
    *,
    force: bool = False,
    venue: str = "okx",
) -> FallClassification | None:
    """Compute and persist fall_type/basis/metrics for one completed cycle."""
    row = dict(cycle)
    if row.get("status") != "complete":
        return None
    if is_pre_live_cycle(row.get("start_at"), venue=venue):
        return None
    if not force and row.get("fall_type") is not None:
        return None

    extreme_at = row.get("extreme_at") or row.get("top_at")
    extreme_price = row.get("extreme_price") or row.get("top_price")
    low_at = row.get("low_at")
    low_price = row.get("low_price")
    if (
        extreme_at is None
        or low_at is None
        or low_at <= extreme_at
        or extreme_price is None
        or low_price is None
    ):
        return None

    async with db.transaction():
        prev_timeout = await db.fetchval("SHOW statement_timeout")
        await db.execute(FALL_TIMEOUT_SQL)
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        bars = await db.fetch(FALL_HOURLY_SQL, row["symbol"], extreme_at, low_at)
        result = classify_fall(
            bars,
            extreme_at=extreme_at,
            extreme_price=extreme_price,
            low_at=low_at,
            low_price=low_price,
        )
        if result is not None:
            await db.execute(
                UPDATE_FALL_LABEL_SQL if force else UPDATE_FALL_LABEL_IF_NULL_SQL,
                row["id"],
                result.fall_type,
                result.fall_type_basis,
                json.dumps(result.fall_metrics, allow_nan=False),
            )
        if isinstance(prev_timeout, str) and prev_timeout:
            await db.execute(
                "SELECT set_config('statement_timeout', $1, true)",
                prev_timeout,
            )
    return result

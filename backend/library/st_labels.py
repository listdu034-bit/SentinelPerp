"""Hindsight rise (S1..S5) and top (T1..T5) labels for completed library cycles.

Computed strictly on completed cycles (status == 'complete') for library anatomy
and the /library?tab=rules registry. Live jobs (cycle_watch, slots, exit_signals,
chooser, picks, desk) MUST NEVER import this module or read library_cycles.rise_type
or library_cycles.top_type.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from backend.binance.features import is_pre_live_cycle
from backend.opportunities.cycle_watch import (
    DAY,
    EXCLUDED_SYMBOLS,
    HOUR,
    SQUEEZE_FALL_MIN_FUNDING_MINUTES,
    SQUEEZE_FUNDING_BPS_THRESHOLD,
    SQUEEZE_MIN_HOURLY_FUNDING_BPS,
    TOP_CLIMAX_VOL_MULT,
    TOP_T1_MAX_PRICE_RATIO,
    TOP_T2_MAX_PRICE_RATIO,
    TOP_T2_MIN_OI_CHG_PCT,
    TOP_T3_MAX_OI_CHG_PCT,
    TOP_T3_MIN_LOW_RATIO,
    TOP_T4_MAX_PRICE_RATIO,
    TOP_T4_MIN_FUNDING_BPS,
    TOP_T4_MIN_RETAIL_LS,
    classify_rise_type,
    classify_squeeze_type,
    coin_oi_at_bar,
    coin_oi_change_pct,
    finite,
    is_squeeze_danger,
    min_hourly_funding_bps,
    positive,
    sum_liquidations,
    weighted_funding_bps,
)

HINDSIGHT_RISE_TYPES = (
    "s1_slow",
    "s2_rocket",
    "s3_retail_long",
    "s4_build",
    "s5_other",
)
HINDSIGHT_TOP_TYPES = (
    "t1_blowoff",
    "t2_post_short",
    "t3_platform",
    "t4_long_crowd",
    "t5_other",
)
ST_BASIS = ("full", "insufficient")

FEATURE_COVERAGE_MIN = 0.50
MIN_RISE_FUNDING_MINUTES = 30
P0_MIN_VOLUME_BARS = 100
T3_MIN_A12_BARS = 10

ST_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
FORCE_CUSTOM_PLAN_SQL = "SET LOCAL plan_cache_mode = force_custom_plan"

ST_HOURLY_SQL = """
SELECT hour, high, low, close, volume_usd, oi_usd, funding_avg, funding_minutes,
       account_ls_last, long_liq_usd, short_liq_usd
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz - interval '7 days'
  AND hour < $3::timestamptz + interval '25 hours'
ORDER BY hour
"""

UPDATE_ST_LABELS_IF_NULL_SQL = """
UPDATE library_cycles
SET rise_type = $2,
    top_type = $3,
    st_type_basis = $4,
    updated_at = now()
WHERE id = $1
  AND st_type_basis IS NULL
"""

UPDATE_ST_LABELS_SQL = """
UPDATE library_cycles
SET rise_type = $2,
    top_type = $3,
    st_type_basis = $4,
    updated_at = now()
WHERE id = $1
"""


@dataclass(frozen=True, slots=True)
class STClassification:
    rise_type: str | None
    top_type: str | None
    st_type_basis: str


def _has_feature_data(bar: Mapping[str, Any]) -> bool:
    if finite(bar.get("funding_avg")):
        return True
    if finite(bar.get("account_ls_last")):
        return True
    short_liq = bar.get("short_liq_usd")
    long_liq = bar.get("long_liq_usd")
    return bool(
        (finite(short_liq) and float(short_liq) > 0)
        or (finite(long_liq) and float(long_liq) > 0)
    )


def _valid_funding_minutes(bars: Sequence[Mapping[str, Any]]) -> int:
    total = 0
    for bar in bars:
        avg = bar.get("funding_avg")
        mins = bar.get("funding_minutes")
        if finite(avg) and finite(mins) and int(mins) > 0:
            total += int(mins)
    return total


def _last_finite(bars: Sequence[Mapping[str, Any]], field: str) -> float | None:
    value: float | None = None
    for bar in bars:
        item = bar.get(field)
        if finite(item):
            value = float(item)
    return value


def _min_low(bars: Sequence[Mapping[str, Any]]) -> float | None:
    lows = [float(bar["low"]) for bar in bars if positive(bar.get("low"))]
    return min(lows) if lows else None


def _coin_oi_chg_from_t(
    t_bar: Mapping[str, Any], after: Sequence[Mapping[str, Any]]
) -> float | None:
    oi_t = coin_oi_at_bar(t_bar)
    if oi_t is None:
        return None
    oi_end: float | None = None
    for bar in after:
        val = coin_oi_at_bar(bar)
        if val is not None:
            oi_end = val
    if oi_end is None:
        return None
    return (oi_end / oi_t - 1.0) * 100.0


def classify_st(
    bars: Sequence[Mapping[str, Any]],
    *,
    symbol: str,
    start_at: datetime | None,
    start_price: float | None,
    extreme_at: datetime | None,
    extreme_price: float | None,
) -> STClassification | None:
    """Classify completed cycle rise [start_at, extreme_at] and top windows.

    Returns None for excluded majors (BTC/ETH) or invalid cycle bounds.
    When feature coverage or P0 volume history is insufficient, returns
    rise_type=None, top_type=None, st_type_basis='insufficient' (never S5/T5).
    """
    if symbol in EXCLUDED_SYMBOLS:
        return None
    if (
        start_at is None
        or extreme_at is None
        or extreme_at < start_at
        or not positive(start_price)
        or not positive(extreme_price)
    ):
        return None

    ordered = sorted(bars, key=lambda r: r["hour"])
    p0_start = start_at - 7 * DAY
    p0 = [r for r in ordered if p0_start <= r["hour"] < start_at]
    rise = [r for r in ordered if start_at <= r["hour"] <= extreme_at]
    t_bar = next((r for r in ordered if r["hour"] == extreme_at), None)

    p0_vols = [
        float(r["volume_usd"])
        for r in p0
        if finite(r.get("volume_usd")) and float(r["volume_usd"]) >= 0
    ]
    rise_feature_bars = sum(1 for r in rise if _has_feature_data(r))
    rise_funding_mins = _valid_funding_minutes(rise)

    if (
        not rise
        or t_bar is None
        or len(p0_vols) < P0_MIN_VOLUME_BARS
        or rise_feature_bars / len(rise) < FEATURE_COVERAGE_MIN
        or rise_funding_mins < MIN_RISE_FUNDING_MINUTES
    ):
        return STClassification(
            rise_type=None,
            top_type=None,
            st_type_basis="insufficient",
        )

    # 1. Hindsight rise S1..S5 via cycle_watch classifiers directly.
    hours_up = (extreme_at - start_at).total_seconds() / 3600.0
    rise_pct = (float(extreme_price) / float(start_price) - 1.0) * 100.0
    funding_bps = weighted_funding_bps(rise)
    min_fbps = min_hourly_funding_bps(rise)
    funding_sq = bool(
        (finite(funding_bps) and float(funding_bps) < SQUEEZE_FUNDING_BPS_THRESHOLD)
        or (finite(min_fbps) and float(min_fbps) <= SQUEEZE_MIN_HOURLY_FUNDING_BPS)
    )

    ls_rise = [
        float(r["account_ls_last"]) for r in rise if finite(r.get("account_ls_last"))
    ]
    p0_ls = _last_finite(p0, "account_ls_last")
    ls_start = p0_ls if p0_ls is not None else (ls_rise[0] if ls_rise else None)
    ls_pool = ([ls_start] if ls_start is not None else []) + ls_rise
    ls_min = min(ls_pool) if ls_pool else None
    ls_now = ls_rise[-1] if ls_rise else ls_start

    oi_chg_pct = coin_oi_change_pct(rise)
    short_liq, long_liq = sum_liquidations(rise)
    sq_type = classify_squeeze_type(
        hours_up=hours_up,
        rise_pct=rise_pct,
        funding_bps=funding_bps,
        funding_sq=funding_sq,
        ls_start=ls_start,
        ls_min=ls_min,
        ls_now=ls_now,
        oi_chg_pct=oi_chg_pct,
        liq_dom=short_liq > long_liq,
    )
    rt = classify_rise_type(
        squeeze_type=sq_type,
        funding_sq=funding_sq,
        hours_up=hours_up,
        oi_chg_pct=oi_chg_pct,
    )
    rise_type = rt if rt is not None else "s5_other"

    # 2. Hindsight top T1..T5 (23-tops windows + Decision 24 fixes).
    top_price = float(extreme_price)
    a1 = [r for r in ordered if extreme_at + HOUR <= r["hour"] < extreme_at + 7 * HOUR]
    a2 = [
        r
        for r in ordered
        if extreme_at + 7 * HOUR <= r["hour"] < extreme_at + 25 * HOUR
    ]
    a12 = [
        r for r in ordered if extreme_at + HOUR <= r["hour"] < extreme_at + 13 * HOUR
    ]
    a1_a2 = [*a1, *a2]

    vol_p0 = sum(p0_vols) / len(p0_vols)
    t_vol = float(t_bar["volume_usd"]) if finite(t_bar.get("volume_usd")) else 0.0
    t_sliq = (
        float(t_bar["short_liq_usd"]) if finite(t_bar.get("short_liq_usd")) else 0.0
    )
    t_lliq = float(t_bar["long_liq_usd"]) if finite(t_bar.get("long_liq_usd")) else 0.0
    climax = vol_p0 > 0 and t_vol >= TOP_CLIMAX_VOL_MULT * vol_p0 and t_sliq > t_lliq

    t_close = float(t_bar["close"]) if positive(t_bar.get("close")) else None
    min_low_a1 = _min_low(a1)
    min_low_a12 = _min_low(a12)
    min_low_a1_a2 = _min_low(a1_a2)

    t1_floor = TOP_T1_MAX_PRICE_RATIO * top_price
    t_wick = t_close is not None and t_close <= t1_floor
    a1_wick = min_low_a1 is not None and min_low_a1 <= t1_floor
    wick = t_wick or a1_wick

    f_after_min = _valid_funding_minutes(a1_a2)
    f_after_bps = weighted_funding_bps(a1_a2)
    oi_chg_t_a2 = _coin_oi_chg_from_t(t_bar, a2)
    post_short = (
        f_after_min >= SQUEEZE_FALL_MIN_FUNDING_MINUTES
        and is_squeeze_danger(f_after_bps)
        and oi_chg_t_a2 is not None
        and oi_chg_t_a2 >= TOP_T2_MIN_OI_CHG_PCT
        and min_low_a1_a2 is not None
        and min_low_a1_a2 < TOP_T2_MAX_PRICE_RATIO * top_price
    )

    oi_chg_t_a12 = _coin_oi_chg_from_t(t_bar, a12)
    platform = (
        not climax
        and len(a12) >= T3_MIN_A12_BARS
        and min_low_a12 is not None
        and min_low_a12 >= TOP_T3_MIN_LOW_RATIO * top_price
        and oi_chg_t_a12 is not None
        and oi_chg_t_a12 <= TOP_T3_MAX_OI_CHG_PCT
    )

    ls_top_window = [r for r in ordered if extreme_at - HOUR <= r["hour"] <= extreme_at]
    ls_top = _last_finite(ls_top_window, "account_ls_last")
    f_t_bps = weighted_funding_bps([t_bar])
    if f_t_bps is None and finite(t_bar.get("funding_avg")):
        f_t_bps = float(t_bar["funding_avg"]) * 10000.0
    after_sliq, after_lliq = sum_liquidations(a1_a2)
    long_crowd = (
        ls_top is not None
        and ls_top >= TOP_T4_MIN_RETAIL_LS
        and f_t_bps is not None
        and f_t_bps >= TOP_T4_MIN_FUNDING_BPS
        and after_lliq > after_sliq
        and min_low_a1_a2 is not None
        and min_low_a1_a2 <= TOP_T4_MAX_PRICE_RATIO * top_price
    )

    if climax and wick:
        top_type = "t1_blowoff"
    elif post_short:
        top_type = "t2_post_short"
    elif platform:
        top_type = "t3_platform"
    elif long_crowd:
        top_type = "t4_long_crowd"
    else:
        top_type = "t5_other"

    return STClassification(
        rise_type=rise_type,
        top_type=top_type,
        st_type_basis="full",
    )


async def compute_and_store_st_labels(
    db: Any,
    cycle: Mapping[str, Any],
    *,
    force: bool = False,
    venue: str = "okx",
) -> STClassification | None:
    """Compute and persist hindsight rise_type/top_type/st_type_basis for one cycle."""
    row = dict(cycle)
    if row.get("status") != "complete":
        return None
    if is_pre_live_cycle(row.get("start_at"), venue=venue):
        return None
    if not force and row.get("st_type_basis") is not None:
        return None
    symbol = row.get("symbol")
    if not symbol or symbol in EXCLUDED_SYMBOLS:
        return None

    start_at = row.get("start_at")
    start_price = row.get("start_price")
    extreme_at = row.get("extreme_at") or row.get("top_at")
    extreme_price = row.get("extreme_price") or row.get("top_price")
    if (
        start_at is None
        or extreme_at is None
        or extreme_at < start_at
        or not positive(start_price)
        or not positive(extreme_price)
    ):
        return None

    async with db.transaction():
        prev_timeout = await db.fetchval("SHOW statement_timeout")
        await db.execute(ST_TIMEOUT_SQL)
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        bars = await db.fetch(ST_HOURLY_SQL, symbol, start_at, extreme_at)
        result = classify_st(
            bars,
            symbol=symbol,
            start_at=start_at,
            start_price=start_price,
            extreme_at=extreme_at,
            extreme_price=extreme_price,
        )
        if result is not None:
            await db.execute(
                UPDATE_ST_LABELS_SQL if force else UPDATE_ST_LABELS_IF_NULL_SQL,
                row["id"],
                result.rise_type,
                result.top_type,
                result.st_type_basis,
            )
        if isinstance(prev_timeout, str) and prev_timeout:
            await db.execute(
                "SELECT set_config('statement_timeout', $1, true)",
                prev_timeout,
            )
    return result

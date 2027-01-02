"""V7 causal two-state & exit evaluator (Final: Amendment 1 + Amendment 2).

Implements match/V7_REQUIREMENT.md + Amendment 1 + Amendment 2:
  - Activity(t): min(V / med(V[t-288..t-1]), N / med(N[t-288..t-1])) >= T,
    with T from daily library rising points past the rise gate (own coin out).
  - OI_pull75: daily library per-coin 75th pct of 1h OI drop max(0, 1 - OI(t)/OI(t-12))
    on down-close bars of complete cycles before top zone; median over other coins.
  - Spot price (Amendment 2 #4):
      Collector definition (backend/binance/features_5m.py:265-275 &
      backend/binance/features.py:424-427):
        spot_premium = (perp_close / (spot_last_close * multiplier)) - 1.0
      Therefore scaled spot close = perp_close / (1.0 + spot_premium).
      Confirmed unlisted pair (spot_valid == 0): left out; paired missing: unknown.
      Spot taker delta decides nothing anymore (stored for record only).
  - Ratios (Amendment 2 #8): newest published bar u in [t-3..t] compared with
    newest published bar in [u-15..u-12]; none = unknown.
  - DEMAND(t): Active, close > close(t-12), delta(t) > 0, buy1h > 0,
    spot_price up over 1h (if paired), AND NEW_MONEY or SQUEEZE.
  - WEAKNESS(t) (Amendment 2 #2, SHORTS_PRESS removed):
    close < close(t-12), delta(t) < 0, buy1h < 0, spot_price down over 1h
    (if paired), AND LONGS_LEAVE or LIQUIDATION:
      * LONGS_LEAVE: d_oi < 0 AND d_acc > 0 AND d_tpos <= 0
      * LIQUIDATION: oi_drop_1h > OI_pull75 AND (d_basis <= 0 OR d_fund <= 0)
  - back_below (Amendment 1 #7 + Amendment 2 #4/#5):
    close < L_entry, close < close(t-12), delta(t) < 0, buy1h < 0,
    spot_price down over 1h (if paired), AND NOT SHAKEOUT
    (SHAKEOUT = d_oi >= 0 AND d_acc < 0 AND d_tpos >= 0).
  - two_weak (Amendment 2 #3):
    WEAKNESS on two adjacent bars, each close < prior 12 bars' low, and
    oi_drop_1h > OI_pull75 on both (Active NOT required).
  - Per-rule missing-input isolation (Amendment 1 #3): each rule is judged
    strictly on its own inputs.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

from backend.library_match.constants import (
    BAR_SEC,
    V7_ACTIVITY_PRIOR_BARS,
    V7_CROWD_SHORT_LOOKBACK_BARS,
    V7_LOOKBACK_BARS,
    V7_RATIO_WINDOW_BARS,
)
from backend.library_match.store import MarketStore


@dataclass(frozen=True)
class V7BarState:
    """Per-rule V7 evaluation at one closed 5m bar `t`."""

    state: str  # "demand" | "weakness" | "neutral" | "unknown"
    story: str | None  # "NEW_MONEY" | "SQUEEZE" | "LONGS_LEAVE" | "LIQUIDATION"
    demand_ok: bool | None
    demand_story: str | None
    demand_missing: list[str] = field(default_factory=list)
    weakness_ok: bool | None = None
    weakness_story: str | None = None
    weakness_missing: list[str] = field(default_factory=list)
    back_below_ready: bool | None = None
    shakeout: bool | None = None
    back_below_missing: list[str] = field(default_factory=list)
    two_weak_bar_ok: bool | None = None
    two_weak_missing: list[str] = field(default_factory=list)
    active: bool | None = None
    activity_ratio: float | None = None
    oi_drop_1h: float | None = None
    bar_present: bool = False
    close: float | None = None
    close_12: float | None = None
    prior12_high: float | None = None
    prior12_low: float | None = None
    spot_close: float | None = None
    spot_close_12: float | None = None
    delta: float | None = None
    buy1h: float | None = None
    spot1h: float | None = None  # record-only (Amendment 2 #4)
    oi: float | None = None
    basis: float | None = None
    funding: float | None = None
    has_spot_pair: bool = False
    missing_inputs: list[str] = field(default_factory=list)


def compute_activity_ratio(
    store: MarketStore, coin_idx: int, bar_idx: int
) -> float | None:
    """Compute `min(V(t)/median(V[t-288..t-1]), N(t)/median(N[t-288..t-1]))`."""
    if (
        coin_idx < 0
        or coin_idx >= store.n_coins
        or bar_idx < V7_ACTIVITY_PRIOR_BARS
        or bar_idx >= store.n_bars
    ):
        return None
    s = bar_idx - V7_ACTIVITY_PRIOR_BARS
    e = bar_idx + 1
    vols = store.get_coin_series("volume_usd", coin_idx, s, e)
    cnts = store.get_coin_series("trade_count", coin_idx, s, e)
    v_now = float(vols[-1])
    n_now = float(cnts[-1])
    if not (math.isfinite(v_now) and v_now >= 0.0):
        return None
    if not (math.isfinite(n_now) and n_now >= 0.0):
        return None
    v_fin = vols[:-1][np.isfinite(vols[:-1])]
    n_fin = cnts[:-1][np.isfinite(cnts[:-1])]
    min_finite = math.ceil(0.90 * V7_ACTIVITY_PRIOR_BARS)
    if v_fin.size < min_finite or n_fin.size < min_finite:
        return None
    med_v = float(np.median(v_fin))
    med_n = float(np.median(n_fin))
    if not (math.isfinite(med_v) and med_v > 0.0):
        return None
    if not (math.isfinite(med_n) and med_n > 0.0):
        return None
    return float(min(v_now / med_v, n_now / med_n))


def compute_spot_close_scaled(
    store: MarketStore, coin_idx: int, bar_idx: int
) -> float | None:
    """Derive `spot_close * multiplier = perp_close / (1 + spot_premium)`.

    Collector definition: backend/binance/features_5m.py:265-275 &
    backend/binance/features.py:424-427:
      spot_premium = (perp_close / (spot_last_close * multiplier)) - 1.0
    """
    if (
        coin_idx < 0
        or coin_idx >= store.n_coins
        or bar_idx < 0
        or bar_idx >= store.n_bars
    ):
        return None
    px = store.get_close(coin_idx, bar_idx)
    prem = store.get_float("spot_premium", coin_idx, bar_idx)
    if not (math.isfinite(px) and px > 0.0 and math.isfinite(prem)):
        return None
    denom = 1.0 + prem
    if denom <= 0.0:
        return None
    return float(px / denom)


def _latest_published_ratio_pair(
    store: MarketStore,
    val_field: str,
    lag_field: str,
    coin_idx: int,
    bar_idx: int,
    decision_time: int,
    *,
    offset_bars: int = V7_LOOKBACK_BARS,
    window_bars: int = V7_RATIO_WINDOW_BARS,
) -> tuple[float, float] | None:
    """Amendment 2 #8: newest published u in [t-3..t] vs [u-15..u-12] (or offset)."""
    if bar_idx < offset_bars:
        return None
    s_now = max(0, bar_idx - window_bars + 1)
    vals_now = store.get_coin_series(val_field, coin_idx, s_now, bar_idx + 1)
    lags_now = store.get_coin_series(lag_field, coin_idx, s_now, bar_idx + 1)

    u_bar = -1
    v_now = math.nan
    for off in range(vals_now.size - 1, -1, -1):
        b = s_now + off
        v = float(vals_now[off])
        lg = int(lags_now[off])
        if math.isfinite(v) and v > 0.0 and store.idx_to_time(b) + lg <= decision_time:
            u_bar = b
            v_now = v
            break
    if u_bar < offset_bars:
        return None

    hi_prev = u_bar - offset_bars
    lo_prev = max(0, hi_prev - window_bars + 1)
    dt_prev = int(decision_time) - int(offset_bars) * BAR_SEC
    vals_prev = store.get_coin_series(val_field, coin_idx, lo_prev, hi_prev + 1)
    lags_prev = store.get_coin_series(lag_field, coin_idx, lo_prev, hi_prev + 1)

    for off in range(vals_prev.size - 1, -1, -1):
        b = lo_prev + off
        v = float(vals_prev[off])
        lg = int(lags_prev[off])
        if math.isfinite(v) and v > 0.0 and store.idx_to_time(b) + lg <= dt_prev:
            return v_now, v
    return None


def _get_basis_pair(
    store: MarketStore, coin_idx: int, bar_idx: int, prev_bar_idx: int
) -> tuple[float | None, float | None]:
    """Read basis from `basis_last` at both ends; missing either -> unknown."""
    b_now_f = store.get_float("basis_last", coin_idx, bar_idx)
    b_prev_f = store.get_float("basis_last", coin_idx, prev_bar_idx)
    basis_now = b_now_f if math.isfinite(b_now_f) else None
    basis_prev = b_prev_f if math.isfinite(b_prev_f) else None
    if basis_now is None or basis_prev is None:
        return basis_now, None
    return basis_now, basis_now - basis_prev


def evaluate_v7_state(
    store: MarketStore,
    coin_idx: int,
    bar_idx: int,
    decision_time: int,
    *,
    activity_t: float | None,
    oi_pull75: float | None = None,
) -> V7BarState:
    """Evaluate all V7 rules at closed bar `bar_idx` (Amendment 1 + Amendment 2)."""
    if (
        coin_idx < 0
        or coin_idx >= store.n_coins
        or bar_idx < V7_LOOKBACK_BARS
        or bar_idx >= store.n_bars
    ):
        return V7BarState(
            state="unknown",
            story=None,
            demand_ok=None,
            demand_story=None,
            demand_missing=["no_history"],
            weakness_ok=None,
            weakness_missing=["no_history"],
            back_below_ready=None,
            back_below_missing=["no_history"],
            two_weak_bar_ok=None,
            two_weak_missing=["no_history"],
            missing_inputs=["no_history"],
        )

    # Confirmed unlisted pair (spot_valid == 0) leaves spot out; paired requires spot px
    has_spot_pair = store.get_spot_valid(coin_idx, bar_idx) != 0
    if store.get_bar_present(coin_idx, bar_idx) == 0:
        return V7BarState(
            state="unknown",
            story=None,
            demand_ok=None,
            demand_story=None,
            demand_missing=["missing_bar"],
            weakness_ok=None,
            weakness_missing=["missing_bar"],
            back_below_ready=None,
            back_below_missing=["missing_bar"],
            two_weak_bar_ok=None,
            two_weak_missing=["missing_bar"],
            has_spot_pair=has_spot_pair,
            missing_inputs=["missing_bar"],
        )

    # 1. Price: close(t), close(t-12), and prior 12 closes [t-12..t-1]
    closes = store.get_coin_series(
        "close", coin_idx, bar_idx - V7_LOOKBACK_BARS, bar_idx + 1
    )
    close_now: float | None = None
    close_12: float | None = None
    prior12_high: float | None = None
    prior12_low: float | None = None
    if closes.size > 0 and math.isfinite(float(closes[-1])) and float(closes[-1]) > 0:
        close_now = float(closes[-1])
    if closes.size == V7_LOOKBACK_BARS + 1:
        c0 = float(closes[0])
        if math.isfinite(c0) and c0 > 0.0:
            close_12 = c0
        prior = closes[:-1]
        if bool(np.all(np.isfinite(prior)) and np.all(prior > 0.0)):
            prior12_high = float(np.max(prior))
            prior12_low = float(np.min(prior))
    price_ok = close_now is not None and close_12 is not None

    # 2. Taker delta: delta(t) and buy1h = sum(delta[t-11..t])
    deltas = store.get_coin_series(
        "delta_usd", coin_idx, bar_idx - V7_LOOKBACK_BARS + 1, bar_idx + 1
    )
    delta_now: float | None = None
    buy1h: float | None = None
    if deltas.size > 0 and math.isfinite(float(deltas[-1])):
        delta_now = float(deltas[-1])
    if deltas.size == V7_LOOKBACK_BARS and bool(np.all(np.isfinite(deltas))):
        buy1h = float(np.sum(deltas, dtype=np.float64))
    delta_ok = delta_now is not None and buy1h is not None

    # 3. Spot (Amendment 2 #4): read by PRICE; spot1h taker delta stored for record only
    spot_close: float | None = None
    spot_close_12: float | None = None
    spot1h: float | None = None
    spot_px_ok = True
    if has_spot_pair:
        spot_close = compute_spot_close_scaled(store, coin_idx, bar_idx)
        spot_close_12 = compute_spot_close_scaled(
            store, coin_idx, bar_idx - V7_LOOKBACK_BARS
        )
        if spot_close is None or spot_close_12 is None:
            spot_px_ok = False
        sdeltas = store.get_coin_series(
            "spot_delta_usd", coin_idx, bar_idx - V7_LOOKBACK_BARS + 1, bar_idx + 1
        )
        if sdeltas.size == V7_LOOKBACK_BARS and bool(np.all(np.isfinite(sdeltas))):
            spot1h = float(np.sum(sdeltas, dtype=np.float64))

    # 4. OI at t and t-12, plus relative 1h drop max(0, 1 - OI(t)/OI(t-12))
    oi_now_f = store.get_float("oi", coin_idx, bar_idx)
    oi_12_f = store.get_float("oi", coin_idx, bar_idx - V7_LOOKBACK_BARS)
    oi_now = oi_now_f if (math.isfinite(oi_now_f) and oi_now_f > 0.0) else None
    oi_12 = oi_12_f if (math.isfinite(oi_12_f) and oi_12_f > 0.0) else None
    d_oi = (oi_now - oi_12) if (oi_now is not None and oi_12 is not None) else None
    oi_drop_1h: float | None = (
        max(0.0, 1.0 - (oi_now / oi_12))
        if (oi_now is not None and oi_12 is not None and oi_12 > 0.0)
        else None
    )

    # 5. Basis at t and t-12 (same field `basis_last` on both ends; Review 1)
    basis_now, d_basis = _get_basis_pair(
        store, coin_idx, bar_idx, bar_idx - V7_LOOKBACK_BARS
    )

    # 6. Funding at t and t-12
    f_now_f = store.get_float("funding_rate", coin_idx, bar_idx)
    f_12_f = store.get_float("funding_rate", coin_idx, bar_idx - V7_LOOKBACK_BARS)
    fund_now = f_now_f if math.isfinite(f_now_f) else None
    fund_12 = f_12_f if math.isfinite(f_12_f) else None
    d_fund = (
        (fund_now - fund_12) if (fund_now is not None and fund_12 is not None) else None
    )

    # 7. Delayed ratios (Amendment 2 #8: u in [t-3..t], prev in [u-15..u-12])
    acc_pair = _latest_published_ratio_pair(
        store, "account_ls_ratio", "account_ls_lag", coin_idx, bar_idx, decision_time
    )
    tacc_pair = _latest_published_ratio_pair(
        store,
        "top_account_ls_ratio",
        "top_account_ls_lag",
        coin_idx,
        bar_idx,
        decision_time,
    )
    tpos_pair = _latest_published_ratio_pair(
        store,
        "top_position_ls_ratio",
        "top_position_ls_lag",
        coin_idx,
        bar_idx,
        decision_time,
    )
    d_acc = (acc_pair[0] - acc_pair[1]) if acc_pair is not None else None
    d_tacc = (tacc_pair[0] - tacc_pair[1]) if tacc_pair is not None else None
    d_tpos = (tpos_pair[0] - tpos_pair[1]) if tpos_pair is not None else None

    # 8. Activity vs T (own coin excluded) & OI_pull75
    act_ratio = compute_activity_ratio(store, coin_idx, bar_idx)
    has_t = activity_t is not None and math.isfinite(activity_t)
    active: bool | None = (
        bool(act_ratio >= activity_t)
        if (act_ratio is not None and has_t and activity_t is not None)
        else None
    )
    has_pull75 = oi_pull75 is not None and math.isfinite(oi_pull75)

    # --- Per-rule evaluation (Amendment 1 #3 & Amendment 2) ---
    base_miss: list[str] = []
    if not price_ok:
        base_miss.append("price")
    if not delta_ok:
        base_miss.append("taker_delta")
    if not spot_px_ok:
        base_miss.append("spot_price")

    spot_up = (not has_spot_pair) or (
        spot_close is not None
        and spot_close_12 is not None
        and spot_close > spot_close_12
    )
    spot_down = (not has_spot_pair) or (
        spot_close is not None
        and spot_close_12 is not None
        and spot_close < spot_close_12
    )

    # Rule A: back_below (Amendment 1 #7 + Amendment 2 #4/#5)
    bb_miss = list(base_miss)
    if d_oi is None:
        bb_miss.append("oi")
    if d_acc is None:
        bb_miss.append("account_ls")
    if d_tpos is None:
        bb_miss.append("top_position_ls")

    shakeout: bool | None = None
    back_below_ready: bool | None = None
    if not bb_miss:
        assert close_now is not None and close_12 is not None
        assert delta_now is not None and buy1h is not None
        assert d_oi is not None and d_acc is not None and d_tpos is not None
        shakeout = bool(d_oi >= 0.0 and d_acc < 0.0 and d_tpos >= 0.0)
        back_below_ready = bool(
            close_now < close_12
            and delta_now < 0.0
            and buy1h < 0.0
            and spot_down
            and not shakeout
        )

    # Rule B: WEAKNESS(t) (Amendment 2 #2: LONGS_LEAVE or LIQUIDATION; no SHORTS_PRESS)
    weak_miss = list(base_miss)
    if d_oi is None:
        weak_miss.append("oi")
    weakness_ok: bool | None = None
    weakness_story: str | None = None
    if not weak_miss:
        assert close_now is not None and close_12 is not None
        assert delta_now is not None and buy1h is not None
        assert d_oi is not None and oi_drop_1h is not None
        base_weak = (
            close_now < close_12 and delta_now < 0.0 and buy1h < 0.0 and spot_down
        )
        if not base_weak:
            weakness_ok = False
        else:
            # Story 1: LONGS_LEAVE (OI down, acc up, top_pos not up)
            ll_miss: list[str] = []
            if d_acc is None:
                ll_miss.append("account_ls")
            if d_tpos is None:
                ll_miss.append("top_position_ls")
            ll_ok: bool | None = (
                bool(d_oi < 0.0 and d_acc > 0.0 and d_tpos <= 0.0)
                if (not ll_miss and d_acc is not None and d_tpos is not None)
                else None
            )

            # Story 2: LIQUIDATION (oi_drop_1h > oi_pull75 & (d_basis<=0 or d_fund<=0))
            liq_miss: list[str] = []
            if not has_pull75:
                liq_miss.append("oi_pull75")
            if d_basis is None:
                liq_miss.append("basis")
            if d_fund is None:
                liq_miss.append("funding")
            liq_ok: bool | None = None
            if has_pull75 and oi_pull75 is not None:
                if oi_drop_1h <= oi_pull75:
                    liq_ok = False
                elif d_basis is not None and d_fund is not None:
                    liq_ok = bool(d_basis <= 0.0 or d_fund <= 0.0)
                else:
                    liq_ok = None

            if ll_ok is True:
                weakness_ok = True
                weakness_story = "LONGS_LEAVE"
            elif liq_ok is True:
                weakness_ok = True
                weakness_story = "LIQUIDATION"
            elif ll_ok is False and liq_ok is False:
                weakness_ok = False
            else:
                weakness_ok = None
                for m in (*ll_miss, *liq_miss):
                    if m not in weak_miss:
                        weak_miss.append(m)

    # Rule B2: two_weak bar check (WEAKNESS + <prior12_low + >OI_pull75)
    tw_miss = list(weak_miss)
    if prior12_low is None and "price" not in tw_miss:
        tw_miss.append("price")
    if oi_drop_1h is None and "oi" not in tw_miss:
        tw_miss.append("oi")
    if not has_pull75 and "oi_pull75" not in tw_miss:
        tw_miss.append("oi_pull75")

    two_weak_bar_ok: bool | None = None
    if weakness_ok is False:
        two_weak_bar_ok = False
    elif (
        oi_drop_1h is not None
        and has_pull75
        and oi_pull75 is not None
        and oi_drop_1h <= oi_pull75
    ):
        two_weak_bar_ok = False
    elif close_now is not None and prior12_low is not None and close_now >= prior12_low:
        two_weak_bar_ok = False
    elif (
        weakness_ok is True
        and close_now is not None
        and prior12_low is not None
        and oi_drop_1h is not None
        and has_pull75
        and oi_pull75 is not None
    ):
        two_weak_bar_ok = bool(close_now < prior12_low and oi_drop_1h > oi_pull75)
    else:
        two_weak_bar_ok = None

    # Rule C: DEMAND(t) (Active, close up, delta>0, buy1h>0, spot up, NEW_MONEY/SQUEEZE)
    dem_miss = list(base_miss)
    if d_oi is None:
        dem_miss.append("oi")
    if d_basis is None:
        dem_miss.append("basis")
    if d_fund is None:
        dem_miss.append("funding")
    if d_acc is None:
        dem_miss.append("account_ls")
    if d_tacc is None:
        dem_miss.append("top_account_ls")
    if d_tpos is None:
        dem_miss.append("top_position_ls")
    if act_ratio is None:
        dem_miss.append("activity")
    if not has_t:
        dem_miss.append("activity_t")

    demand_ok: bool | None = None
    demand_story: str | None = None
    if not dem_miss:
        assert close_now is not None and close_12 is not None
        assert delta_now is not None and buy1h is not None
        assert d_oi is not None and d_basis is not None and d_fund is not None
        assert basis_now is not None and fund_now is not None
        assert d_acc is not None and d_tacc is not None and d_tpos is not None
        if (
            active is True
            and close_now > close_12
            and delta_now > 0.0
            and buy1h > 0.0
            and spot_up
        ):
            late_longs = (
                d_acc > 0.0 and d_tacc > 0.0 and d_basis > 0.0 and d_fund >= 0.0
            )
            shorts_crowd = basis_now < 0.0 or fund_now < 0.0 or d_acc < 0.0
            if d_oi > 0.0 and not late_longs:
                demand_ok = True
                demand_story = "NEW_MONEY"
            elif d_oi <= 0.0 and shorts_crowd and d_tpos >= 0.0:
                demand_ok = True
                demand_story = "SQUEEZE"
            else:
                demand_ok = False
        else:
            demand_ok = False

    # Aggregate headline state & unique missing list for check records
    all_miss: list[str] = []
    for m in (*dem_miss, *weak_miss, *bb_miss, *tw_miss):
        if m not in all_miss:
            all_miss.append(m)

    if demand_ok is True:
        state_str = "demand"
        story_str = demand_story
    elif weakness_ok is True:
        state_str = "weakness"
        story_str = weakness_story
    elif demand_ok is None or weakness_ok is None:
        state_str = "unknown"
        story_str = None
    else:
        state_str = "neutral"
        story_str = None

    return V7BarState(
        state=state_str,
        story=story_str,
        demand_ok=demand_ok,
        demand_story=demand_story,
        demand_missing=dem_miss,
        weakness_ok=weakness_ok,
        weakness_story=weakness_story,
        weakness_missing=weak_miss,
        back_below_ready=back_below_ready,
        shakeout=shakeout,
        back_below_missing=bb_miss,
        two_weak_bar_ok=two_weak_bar_ok,
        two_weak_missing=tw_miss,
        active=active,
        activity_ratio=act_ratio,
        oi_drop_1h=oi_drop_1h,
        bar_present=True,
        close=close_now,
        close_12=close_12,
        prior12_high=prior12_high,
        prior12_low=prior12_low,
        spot_close=spot_close,
        spot_close_12=spot_close_12,
        delta=delta_now,
        buy1h=buy1h,
        spot1h=spot1h,
        oi=oi_now,
        basis=basis_now,
        funding=fund_now,
        has_spot_pair=has_spot_pair,
        missing_inputs=all_miss,
    )


def is_v7_back_below(
    st: V7BarState, entry_low: float | None
) -> tuple[bool | None, list[str]]:
    """Amendment 1 #7 + Amendment 2 #5: `back_below` against `L_entry`."""
    if entry_low is None or not math.isfinite(entry_low):
        return None, ["entry_low"]
    if st.back_below_ready is None or st.close is None:
        miss = list(st.back_below_missing)
        if st.close is None and "price" not in miss:
            miss.append("price")
        return None, miss
    return bool(st.back_below_ready and st.close < entry_low), []


def is_v7_weak_breakdown(st: V7BarState) -> tuple[bool | None, list[str]]:
    """Amendment 2 #3: one bar of `two_weak` (WEAKNESS, <prior12_low, >OI_pull75)."""
    return st.two_weak_bar_ok, list(st.two_weak_missing)


def compute_v7_buy_tag(
    store: MarketStore,
    coin_idx: int,
    bar_idx: int,
    decision_time: int,
    st: V7BarState,
) -> str:
    """Record-only buy tag (Section 6): discount / crowd_short / other."""
    if (
        st.basis is not None
        and st.funding is not None
        and st.basis < 0.0
        and st.funding < 0.0
    ):
        return "discount"
    acc_24h = _latest_published_ratio_pair(
        store,
        "account_ls_ratio",
        "account_ls_lag",
        coin_idx,
        bar_idx,
        decision_time,
        offset_bars=V7_CROWD_SHORT_LOOKBACK_BARS,
    )
    if acc_24h is not None and acc_24h[0] < acc_24h[1]:
        return "crowd_short"
    return "other"

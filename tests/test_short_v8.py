"""Comprehensive tests for V8 failed-rebound short engine, parity, and live service.

Covers:
  - Every entry condition false one by one (named reasons)
  - Ties in H (last bar) and Lw (first bar)
  - Each missing input (named, never filled, never acts; independent exit branches)
  - Exit at b+2 earliest, both exits, exits need buying, both true -> rebound_broken
  - Pump reset and higher-high re-entry; cancelled trade ignored
  - Prefix causality (later bars change no earlier decision)
  - Parity test vs a slow literal implementation of the spec on synthetic data
  - Scan latency benchmark (< 3s for 512 coins)
  - Real MarketStore in tmp_path + fake DB answering store SQL (no mocked store):
    * full lifecycle, shadow line continuing past real exit, market comparison
    * cancelled fill at absent b+1
    * restart replay for open trades (flagged late) & never entries on missed bars
    * pending_exit waits without deadline until next present bar
    * funding sign (positive rate = short receives) & rate_type='Regular' ONLY
    * Review 1: refresh_before_scan gap lookback, hourly revision sweep, failed scan
      on the only pump-reset bar, hourly cycle refresh
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from backend.library_match.constants import BAR_SEC, UTC, V8_FEE_ROUND_TRIP_PCT
from backend.library_match.store import DEFAULT_STATEMENT_TIMEOUT_SQL, MarketStore
from backend.library_match.v8_service import V8ShortService
from backend.library_match.v8_short import (
    compute_high_low_at_bar,
    compute_short_returns,
    eval_buying,
    eval_entry,
    eval_exit,
    eval_weak,
    scan_v8_bar_arrays,
)

T0_EPOCH = 1798761600  # 2027-01-01 00:00:00 UTC (outside historical OI shift)


def _dt(ep: int) -> datetime:
    return datetime.fromtimestamp(int(ep), tz=UTC)


def _make_baseline_entry_arrays(
    n_bars: int = 1000,
    b: int = 900,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Build clean 1D arrays where coin passes ALL V8 entry conditions at bar ``b``.

    Geometry:
      - Lw = 1.00 at bar b-700 (inside b-863..b, strictly before H)
      - H  = 2.20 at bar b-300 (inside b-575..b, strictly outside b-143..b)
      - Weak bar k at b-60 (inside b-287..b-12)
      - Buying bar at b-30 (inside k+1..b-1) with rebound high R = 2.00 at b-25
      - Bar b: close = 1.80 (< 0.95*2.20 = 2.09, < 1h low), delta < 0,
        sum(delta_1h) < 0, OI drop 1h = -2%, OI(b) < OI(b-288)
    """
    close = np.full(n_bars, 1.85, dtype=np.float64)
    delta = np.zeros(n_bars, dtype=np.float64)
    oi = np.full(n_bars, 1000.0, dtype=np.float64)
    bp = np.ones(n_bars, dtype=np.uint8)

    # Low at b-700, High at b-300 (outside b-143..b)
    close[b - 700] = 1.00
    close[b - 300] = 2.20

    # Prior weak bar k = b-60
    k = b - 60
    close[k - 12 : k] = 1.92
    close[k] = 1.82
    delta[k - 11 : k + 1] = -50.0
    oi[k - 12] = 1000.0
    oi[k] = 980.0  # -2% < -0.53%

    # Rebound buying bar at b-30, rebound peak R=2.00 at b-25
    rb = b - 30
    close[rb - 12] = 1.82
    close[rb] = 1.96
    delta[rb - 11 : rb + 1] = 40.0
    close[b - 25] = 2.00

    # Decision bar b: weak(b) and OI(b) < OI(b-288)
    oi[b - 288] = 1050.0
    close[b - 12 : b] = 1.90
    close[b] = 1.80
    delta[b - 11 : b + 1] = -60.0
    oi[b - 12] = 960.0
    oi[b] = 940.0  # 940/960 - 1 = -0.0208 < -0.0053, and 940 < 1050
    return close, delta, oi, bp


# --- 1. Every entry condition false one by one ---


def _approx(a: float | None, b: float, tol: float = 1e-4) -> bool:
    return a is not None and math.isclose(float(a), float(b), rel_tol=tol, abs_tol=tol)


def test_entry_baseline_passes_and_computes_exact_geometry():
    close, delta, oi, bp = _make_baseline_entry_arrays()
    b = 900
    dec = eval_entry(close, delta, oi, bp, b)
    assert dec.enter is True
    assert dec.reason is None
    assert _approx(dec.high_48h, 2.20)
    assert dec.high_48h_bar == b - 300
    assert _approx(dec.low_72h, 1.00)
    assert dec.low_72h_bar == b - 700
    assert dec.weak_k_bar == b - 60
    assert _approx(dec.rebound_high, 2.00)
    assert _approx(dec.shadow_rebound_high, 2.00)


def test_every_entry_condition_false_one_by_one():
    cases = [
        ("early_bar", "history_gap"),
        ("history_gap_absent", "history_gap"),
        ("pump_below_190", "pump_below_190"),
        ("low_not_before_high", "low_not_before_high"),
        ("not_off_high_5pct", "not_off_high_5pct"),
        ("high_within_12h", "high_within_12h"),
        ("no_prior_weak", "no_prior_weak"),
        ("no_rebound_buying", "no_rebound_buying"),
        ("weak_price_not_down", "weak_price_not_down"),
        ("weak_not_1h_low", "weak_not_1h_low"),
        ("weak_delta_not_neg", "weak_delta_not_neg"),
        ("weak_delta_1h_not_neg", "weak_delta_1h_not_neg"),
        ("weak_oi_drop_insufficient", "weak_oi_drop_insufficient"),
        ("oi_not_below_24h", "oi_not_below_24h"),
        ("already_short", "already_short"),
        ("same_pump_no_reset", "same_pump_no_reset"),
    ]
    for case, expected_reason in cases:
        close, delta, oi, bp = _make_baseline_entry_arrays()
        b = 900
        kwargs: dict[str, Any] = {}

        if case == "early_bar":
            dec = eval_entry(close, delta, oi, bp, 862)
            assert dec.enter is False, case
            assert dec.reason == expected_reason, (case, dec.reason)
            continue
        elif case == "history_gap_absent":
            bp[b - 500] = 0
        elif case == "pump_below_190":
            close[b - 700] = 1.20  # 2.20 / 1.20 = 1.833 < 1.90
        elif case == "low_not_before_high":
            close[b - 700] = 1.85
            close[b - 100] = 1.00  # Lw after H (b-300)
        elif case == "not_off_high_5pct":
            close[b - 12 : b] = 2.15
            close[b] = 2.10
        elif case == "high_within_12h":
            close[b - 100] = 2.20  # ties H inside b-143..b
        elif case == "no_prior_weak":
            oi[b - 60] = 1000.0  # remove the only prior weak bar
        elif case == "no_rebound_buying":
            delta[b - 30] = -10.0  # remove the only buying bar after k
        elif case == "weak_price_not_down":
            close[b - 12] = 1.75
        elif case == "weak_not_1h_low":
            close[b - 5] = 1.79
        elif case == "weak_delta_not_neg":
            delta[b] = 1.0
        elif case == "weak_delta_1h_not_neg":
            delta[b - 5] = 5000.0
        elif case == "weak_oi_drop_insufficient":
            oi[b] = 958.0  # 958/960 - 1 = -0.00208 > -0.0053
        elif case == "oi_not_below_24h":
            oi[b - 288] = 900.0
        elif case == "already_short":
            kwargs["is_active"] = True
        elif case == "same_pump_no_reset":
            kwargs["prev_trade_high"] = 2.20
            kwargs["prev_trade_exit_bar"] = b - 10
            kwargs["pump_reset_seen"] = False

        dec = eval_entry(close, delta, oi, bp, b, **kwargs)
        assert dec.enter is False, case
        assert dec.reason == expected_reason, (case, dec.reason)


# --- 2. Ties in H (last bar) and Lw (first bar) ---


def test_ties_in_high_and_low():
    n = 950
    b = 900
    close = np.full(n, 1.5, dtype=np.float64)
    bp = np.ones(n, dtype=np.uint8)

    # Lw tied at b-700 and b-100 -> must pick FIRST (b-700)
    close[b - 700] = 1.00
    close[b - 100] = 1.00
    # H tied at b-400 and b-200 -> must pick LAST (b-200)
    close[b - 400] = 2.50
    close[b - 200] = 2.50

    hl = compute_high_low_at_bar(close, bp, b)
    assert hl is not None
    h_val, h_bar, lw_val, lw_bar = hl
    assert _approx(h_val, 2.50)
    assert h_bar == b - 200
    assert _approx(lw_val, 1.00)
    assert lw_bar == b - 700
    assert lw_bar < h_bar


# --- 3. Each missing input (named, never acts) ---


def test_missing_inputs_named_for_buying_weak_entry_exit():
    close, delta, oi, bp = _make_baseline_entry_arrays()
    b = 900
    rb = b - 30

    # buying(rb) missing inputs
    assert eval_buying(close, delta, bp, rb).ok is True

    c2 = close.copy()
    c2[rb] = np.nan
    res = eval_buying(c2, delta, bp, rb)
    assert res.is_unknown and res.reason == "missing_close_t"

    c3 = close.copy()
    c3[rb - 12] = np.nan
    res = eval_buying(c3, delta, bp, rb)
    assert res.is_unknown and res.reason == "missing_close_t_12"

    d2 = delta.copy()
    d2[rb] = np.nan
    res = eval_buying(close, d2, bp, rb)
    assert res.is_unknown and res.reason == "missing_delta_t"

    d3 = delta.copy()
    d3[rb - 4] = np.nan
    res = eval_buying(close, d3, bp, rb)
    assert res.is_unknown and res.reason == "missing_delta_1h"

    bp2 = bp.copy()
    bp2[rb - 4] = 0
    res = eval_buying(close, delta, bp2, rb)
    assert res.is_unknown and res.reason == "missing_delta_1h"

    # weak(b) missing inputs
    o2 = oi.copy()
    o2[b] = np.nan
    res_w = eval_weak(close, delta, o2, bp, b)
    assert res_w.is_unknown and res_w.reason == "missing_oi_t"

    o3 = oi.copy()
    o3[b - 12] = np.nan
    res_w = eval_weak(close, delta, o3, bp, b)
    assert res_w.is_unknown and res_w.reason == "missing_oi_t_12"

    # entry missing OI(b-288)
    o4 = oi.copy()
    o4[b - 288] = np.nan
    dec = eval_entry(close, delta, o4, bp, b)
    assert dec.enter is False
    assert dec.reason == "missing_oi_24h"
    assert "missing_oi_24h" in dec.unknown_reasons

    # exit: independent branches (Clarification 5)
    t_ex = b + 5
    close_ex = np.full(1000, 1.50, dtype=np.float64)
    delta_ex = np.full(1000, 50.0, dtype=np.float64)
    bp_ex = np.ones(1000, dtype=np.uint8)
    close_ex[t_ex - 12] = 1.40
    close_ex[t_ex] = 2.10  # > R=2.00 -> rebound_broken True
    # Gap inside t_ex-36..t_ex-1 breaks take_profit input, not rebound_broken!
    bp_ex[t_ex - 20] = 0
    ex = eval_exit(
        close_ex,
        delta_ex,
        bp_ex,
        t_ex,
        decision_bar=b,
        fill_price=1.80,
        rebound_high=2.00,
    )
    assert ex.should_exit is True
    assert ex.exit_reason == "rebound_broken"

    # When close < R, same gap makes take_profit unknown -> no exit
    close_ex[t_ex] = 1.60  # < 0.995*1.80 = 1.791, > 1.50, but missing_close_3h
    ex2 = eval_exit(
        close_ex,
        delta_ex,
        bp_ex,
        t_ex,
        decision_bar=b,
        fill_price=1.80,
        rebound_high=2.00,
    )
    assert ex2.should_exit is False
    assert ex2.reason == "missing_close_3h"
    assert "missing_close_3h" in ex2.unknown_reasons


# --- 4. Exit timing (b+2 earliest), both exits, buying required ---


def test_exit_earliest_b_plus_2_both_exits_and_buying_required():
    b = 900
    fill = 1.80
    r_line = 2.00
    close = np.full(1000, 1.50, dtype=np.float64)
    delta = np.full(1000, 20.0, dtype=np.float64)
    bp = np.ones(1000, dtype=np.uint8)

    # Even with huge close > R and buying=True, b and b+1 MUST NOT exit
    for t_early in (b, b + 1):
        close[t_early - 12] = 1.40
        close[t_early] = 2.50
        ex = eval_exit(
            close,
            delta,
            bp,
            t_early,
            decision_bar=b,
            fill_price=fill,
            rebound_high=r_line,
        )
        assert ex.should_exit is False
        assert ex.reason == "before_exit_window"

    # b+2: rebound_broken triggers when buying(b+2) is True
    t2 = b + 2
    close[t2 - 12] = 1.40
    close[t2] = 2.05
    ex_rb = eval_exit(
        close, delta, bp, t2, decision_bar=b, fill_price=fill, rebound_high=r_line
    )
    assert ex_rb.should_exit is True
    assert ex_rb.exit_reason == "rebound_broken"

    # Without buying(t) (delta <= 0), rebound_broken does NOT trigger
    delta_no = delta.copy()
    delta_no[t2] = -5.0
    ex_no_buy = eval_exit(
        close, delta_no, bp, t2, decision_bar=b, fill_price=fill, rebound_high=r_line
    )
    assert ex_no_buy.should_exit is False
    assert ex_no_buy.reason == "no_buying"

    # take_profit at b+50: buying(t), close > max(t-36..t-1), close < 0.995*fill
    t_tp = b + 50
    close_tp = np.full(1000, 1.50, dtype=np.float64)
    close_tp[t_tp - 36 : t_tp] = 1.50
    close_tp[t_tp] = 1.70  # > 1.50 and < 0.995*1.80 = 1.791
    ex_tp = eval_exit(
        close_tp, delta, bp, t_tp, decision_bar=b, fill_price=fill, rebound_high=r_line
    )
    assert ex_tp.should_exit is True
    assert ex_tp.exit_reason == "take_profit"

    # take_profit needs buying
    delta_no_tp = delta.copy()
    delta_no_tp[t_tp] = -5.0
    ex_tp_no_buy = eval_exit(
        close_tp,
        delta_no_tp,
        bp,
        t_tp,
        decision_bar=b,
        fill_price=fill,
        rebound_high=r_line,
    )
    assert ex_tp_no_buy.should_exit is False

    # take_profit needs close < 0.995*fill
    close_tp2 = close_tp.copy()
    close_tp2[t_tp] = 1.795  # >= 0.995*1.80
    ex_tp_hi = eval_exit(
        close_tp2, delta, bp, t_tp, decision_bar=b, fill_price=fill, rebound_high=r_line
    )
    assert ex_tp_hi.should_exit is False

    # Both take_profit and rebound_broken true -> rebound_broken (Clarif. 5)
    ex_both = eval_exit(
        close_tp, delta, bp, t_tp, decision_bar=b, fill_price=fill, rebound_high=1.65
    )
    assert ex_both.should_exit is True
    assert ex_both.exit_reason == "rebound_broken"


# --- 5. Pump reset and higher-high re-entry ---


def test_pump_reset_and_higher_high_reentry():
    close, delta, oi, bp = _make_baseline_entry_arrays(n_bars=1800, b=1600)
    b = 1600

    # Same H=2.20, exit at b-50, no bar with H/Lw < 1.90 since exit -> blocked
    dec_blk = eval_entry(
        close,
        delta,
        oi,
        bp,
        b,
        prev_trade_high=2.20,
        prev_trade_exit_bar=b - 50,
    )
    assert dec_blk.enter is False
    assert dec_blk.reason == "same_pump_no_reset"

    # Higher high H=2.20 > prev_trade_high=2.10 -> allowed even on exit fill bar itself
    dec_hh = eval_entry(
        close,
        delta,
        oi,
        bp,
        b,
        prev_trade_high=2.10,
        prev_trade_exit_bar=b,
    )
    assert dec_hh.enter is True

    # Pump reset: exit way back at bar 870, where at bar 880 H/Lw < 1.90 (flat 1.85)
    dec_reset = eval_entry(
        close,
        delta,
        oi,
        bp,
        b,
        prev_trade_high=3.00,
        prev_trade_exit_bar=870,
    )
    assert dec_reset.enter is True


# --- 6. Prefix causality test ---


def test_prefix_causality_later_bars_change_no_decision():
    close, delta, oi, bp = _make_baseline_entry_arrays(n_bars=1000, b=900)
    b = 900
    dec_clean = eval_entry(close, delta, oi, bp, b)
    assert dec_clean.enter is True

    # Corrupt everything strictly after b
    c2, d2, o2, bp2 = close.copy(), delta.copy(), oi.copy(), bp.copy()
    c2[b + 1 :] = np.nan
    d2[b + 1 :] = 999999.0
    o2[b + 1 :] = 0.0
    bp2[b + 1 :] = 0
    dec_mut = eval_entry(c2, d2, o2, bp2, b)
    assert dec_mut == dec_clean

    # Same for exit at t = b + 20
    t_ex = b + 20
    close_ex = close.copy()
    delta_ex = delta.copy()
    close_ex[t_ex - 12] = 1.60
    close_ex[t_ex] = 2.05
    delta_ex[t_ex - 11 : t_ex + 1] = 30.0
    ex_clean = eval_exit(
        close_ex, delta_ex, bp, t_ex, decision_bar=b, fill_price=1.80, rebound_high=2.00
    )
    c3, d3, bp3 = close_ex.copy(), delta_ex.copy(), bp.copy()
    c3[t_ex + 1 :] = np.nan
    d3[t_ex + 1 :] = -999999.0
    bp3[t_ex + 1 :] = 0
    ex_mut = eval_exit(
        c3, d3, bp3, t_ex, decision_bar=b, fill_price=1.80, rebound_high=2.00
    )
    assert ex_mut == ex_clean


# --- 7. Parity test vs slow literal spec on synthetic multi-coin market ---


def _literal_buying(cl: np.ndarray, dl: np.ndarray, bp: np.ndarray, t: int) -> bool:
    if t < 12 or bp[t] == 0 or bp[t - 12] == 0:
        return False
    if not (
        math.isfinite(cl[t])
        and cl[t] > 0
        and math.isfinite(cl[t - 12])
        and cl[t - 12] > 0
    ):
        return False
    s = 0.0
    for u in range(t - 11, t + 1):
        if bp[u] == 0 or not math.isfinite(dl[u]):
            return False
        s += float(dl[u])
    return float(cl[t]) > float(cl[t - 12]) and float(dl[t]) > 0.0 and s > 0.0


def _literal_weak(
    cl: np.ndarray, dl: np.ndarray, oi: np.ndarray, bp: np.ndarray, t: int
) -> bool:
    if t < 12:
        return False
    for u in range(t - 12, t + 1):
        if bp[u] == 0 or not (math.isfinite(cl[u]) and cl[u] > 0):
            return False
    s = 0.0
    for u in range(t - 11, t + 1):
        if not math.isfinite(dl[u]):
            return False
        s += float(dl[u])
    if not (
        math.isfinite(oi[t])
        and oi[t] > 0
        and math.isfinite(oi[t - 12])
        and oi[t - 12] > 0
    ):
        return False
    min_prev = min(float(cl[u]) for u in range(t - 12, t))
    return (
        float(cl[t]) < float(cl[t - 12])
        and float(cl[t]) < min_prev
        and float(dl[t]) < 0.0
        and s < 0.0
        and float(oi[t]) / float(oi[t - 12]) - 1.0 < -0.0053
    )


def _literal_replay(
    symbols: list[str],
    cl: np.ndarray,
    dl: np.ndarray,
    oi: np.ndarray,
    bp: np.ndarray,
    start_b: int,
) -> list[tuple]:
    n_c, t_len = cl.shape
    trades = []
    for ci, sym in enumerate(symbols):
        c, d, o, p = cl[ci], dl[ci], oi[ci], bp[ci]
        active = None  # dict
        prev_h = None
        prev_exit_bar = None
        for b in range(start_b, t_len):
            # Fill pending_entry
            if active is not None and active["state"] == "pending_entry":
                if b == active["b"] + 1:
                    if p[b] != 0 and math.isfinite(c[b]) and c[b] > 0:
                        active["state"] = "open"
                        active["fill_bar"] = b
                        active["fill_px"] = float(c[b])
                    else:
                        active = None
            # Check open exit from b+2 on
            elif active is not None and active["state"] == "open":
                if b >= active["b"] + 2 and _literal_buying(c, d, p, b):
                    rb = float(c[b]) > active["R"]
                    tp = False
                    if b >= 36 and all(
                        p[u] != 0 and math.isfinite(c[u]) and c[u] > 0
                        for u in range(b - 36, b)
                    ):
                        m36 = max(float(c[u]) for u in range(b - 36, b))
                        tp = (
                            float(c[b]) > m36
                            and float(c[b]) < 0.995 * active["fill_px"]
                        )
                    if rb or tp:
                        active["state"] = "pending_exit"
                        active["exit_sig"] = b
                        active["exit_reason"] = (
                            "rebound_broken" if rb else "take_profit"
                        )
            # Fill pending_exit on next present bar
            elif active is not None and active["state"] == "pending_exit":
                if (
                    b > active["exit_sig"]
                    and p[b] != 0
                    and math.isfinite(c[b])
                    and c[b] > 0
                ):
                    ret = (1.0 - float(c[b]) / active["fill_px"]) * 100.0 - 0.20
                    trades.append(
                        (
                            sym,
                            active["b"],
                            active["fill_bar"],
                            round(active["R"], 6),
                            active["exit_sig"],
                            b,
                            active["exit_reason"],
                            round(ret, 4),
                        )
                    )
                    prev_h = active["H"]
                    prev_exit_bar = b
                    active = None

            if active is not None:
                continue
            # Check entry at b (history complete b-863..b)
            if not all(
                p[u] != 0 and math.isfinite(c[u]) and c[u] > 0
                for u in range(b - 863, b + 1)
            ):
                continue
            lw = min(float(c[u]) for u in range(b - 863, b + 1))
            lw_bar = next(u for u in range(b - 863, b + 1) if float(c[u]) == lw)
            hi = max(float(c[u]) for u in range(b - 575, b + 1))
            hi_bar = max(u for u in range(b - 575, b + 1) if float(c[u]) == hi)
            if hi / lw < 1.90 or not (lw_bar < hi_bar) or not (float(c[b]) < 0.95 * hi):
                continue
            if not _literal_weak(c, d, o, p, b):
                continue
            if not (
                math.isfinite(o[b])
                and o[b] > 0
                and math.isfinite(o[b - 288])
                and o[b - 288] > 0
            ):
                continue
            if not (float(o[b]) < float(o[b - 288])):
                continue
            if max(float(c[u]) for u in range(b - 143, b + 1)) >= hi:
                continue
            k = None
            for u in range(b - 12, b - 288, -1):
                if _literal_weak(c, d, o, p, u):
                    k = u
                    break
            if k is None:
                continue
            if not any(_literal_buying(c, d, p, u) for u in range(k + 1, b)):
                continue
            if prev_h is not None:
                reset_ok = False
                for u in range(max(863, prev_exit_bar + 1), b + 1):
                    if all(
                        p[j] != 0 and math.isfinite(c[j]) and c[j] > 0
                        for j in range(u - 863, u + 1)
                    ):
                        if (
                            max(float(c[j]) for j in range(u - 575, u + 1))
                            / min(float(c[j]) for j in range(u - 863, u + 1))
                            < 1.90
                        ):
                            reset_ok = True
                            break
                if not (hi > prev_h or reset_ok):
                    continue
            r_val = max(float(c[u]) for u in range(k + 1, b + 1))
            active = {"state": "pending_entry", "b": b, "H": hi, "R": r_val}
    return sorted(trades)


def test_parity_with_slow_literal_spec_on_synthetic_market():
    n_bars = 1250
    symbols = ["AAA-USDT-SWAP", "BBB-USDT-SWAP", "CCC-USDT-SWAP", "DDD-USDT-SWAP"]
    cl = np.full((4, n_bars), 1.85, dtype=np.float64)
    dl = np.zeros((4, n_bars), dtype=np.float64)
    oi = np.full((4, n_bars), 1000.0, dtype=np.float64)
    bp = np.ones((4, n_bars), dtype=np.uint8)

    # Coin 0: clean entry at 900 -> take_profit exit at 960
    c0, d0, o0, p0 = _make_baseline_entry_arrays(n_bars=n_bars, b=900)
    c0[901] = 1.78
    c0[902:960] = 1.50
    c0[960] = 1.65  # > 1.50, < 0.995*1.78=1.7711
    d0[949:961] = 40.0
    c0[961] = 1.66
    cl[0], dl[0], oi[0], bp[0] = c0, d0, o0, p0

    # Coin 1: clean entry at 910 -> rebound_broken at 925 -> higher-high entry at 1120
    c1, d1, o1, p1 = _make_baseline_entry_arrays(n_bars=n_bars, b=910)
    c1[911] = 1.80
    c1[912:925] = 1.95
    c1[925] = 2.15  # > R=2.00
    d1[914:926] = 50.0
    c1[926] = 2.18
    # Higher high at 950 (with low=1.00 at 500 inside 1120-863..1120) -> 2nd entry
    c1[500] = 1.00
    c1[950] = 2.60
    o1[1120 - 288] = 1100.0
    c1[1060 - 12 : 1060] = 2.10
    c1[1060] = 2.00
    d1[1060 - 11 : 1061] = -60.0
    o1[1060 - 12] = 1000.0
    o1[1060] = 980.0
    c1[1090 - 12] = 2.00
    c1[1090] = 2.25
    d1[1090 - 11 : 1091] = 60.0
    c1[1120 - 12 : 1120] = 2.18
    c1[1120] = 2.05
    d1[1120 - 11 : 1121] = -70.0
    o1[1120 - 12] = 970.0
    o1[1120] = 940.0
    c1[1121] = 2.02
    c1[1122:1160] = 1.75
    c1[1160] = 1.90
    d1[1149:1161] = 45.0
    c1[1161] = 1.91
    cl[1], dl[1], oi[1], bp[1] = c1, d1, o1, p1

    # Coin 2: entry at 905, cancelled because 906 is absent
    c2, d2, o2, p2 = _make_baseline_entry_arrays(n_bars=n_bars, b=905)
    p2[906] = 0
    cl[2], dl[2], oi[2], bp[2] = c2, d2, o2, p2

    # Coin 3: never pumps (quiet)
    cl[3] = 1.0 + 0.01 * np.sin(np.arange(n_bars) / 10.0)

    expected = _literal_replay(symbols, cl, dl, oi, bp, start_b=863)
    assert len(expected) == 3  # coin 0 (1), coin 1 (2), coin 2 cancelled

    # Replay using production functions: scan_v8_bar_arrays + eval_exit
    active: dict[str, dict[str, Any]] = {}
    prev_map: dict[str, tuple[float, int, bool | None]] = {}
    got = []
    for b in range(863, n_bars):
        # Advance existing trades
        for sym in list(active.keys()):
            st = active[sym]
            ci = symbols.index(sym)
            if st["state"] == "pending_entry" and b == st["b"] + 1:
                if bp[ci, b] != 0 and math.isfinite(cl[ci, b]) and cl[ci, b] > 0:
                    st["state"] = "open"
                    st["fill_bar"] = b
                    st["fill_px"] = float(cl[ci, b])
                else:
                    del active[sym]
            elif st["state"] == "open":
                ex = eval_exit(
                    cl[ci],
                    dl[ci],
                    bp[ci],
                    b,
                    decision_bar=st["b"],
                    fill_price=st["fill_px"],
                    rebound_high=st["R"],
                )
                if ex.should_exit:
                    st["state"] = "pending_exit"
                    st["exit_sig"] = b
                    st["exit_reason"] = ex.exit_reason
            elif st["state"] == "pending_exit":
                if (
                    b > st["exit_sig"]
                    and bp[ci, b] != 0
                    and math.isfinite(cl[ci, b])
                    and cl[ci, b] > 0
                ):
                    rets = compute_short_returns(
                        fill_price=st["fill_px"],
                        exit_price=float(cl[ci, b]),
                        funding_pct=0.0,
                    )
                    got.append(
                        (
                            sym,
                            st["b"],
                            st["fill_bar"],
                            round(st["R"], 6),
                            st["exit_sig"],
                            b,
                            st["exit_reason"],
                            rets["net_return_pct"],
                        )
                    )
                    prev_map[sym] = (st["H"], b, None)
                    del active[sym]

        entries, _, _, _ = scan_v8_bar_arrays(
            symbols,
            cl,
            dl,
            oi,
            bp,
            b,
            active_symbols=set(active.keys()),
            prev_trade_by_symbol=prev_map,
        )
        for sym, dec in entries:
            active[sym] = {
                "state": "pending_entry",
                "b": b,
                "H": float(dec.high_48h or 0.0),
                "R": float(dec.rebound_high or 0.0),
            }

    assert sorted(got) == expected


def test_512_coin_scan_speed_under_3_seconds():
    rng = np.random.default_rng(42)
    n_coins = 512
    t_len = 864
    symbols = [f"COIN{i:03d}-USDT-SWAP" for i in range(n_coins)]
    cl = np.exp(np.cumsum(rng.normal(0.0, 0.008, size=(n_coins, t_len)), axis=1))
    dl = rng.normal(0.0, 1000.0, size=(n_coins, t_len))
    oi = np.full((n_coins, t_len), 1_000_000.0, dtype=np.float64)
    bp = np.ones((n_coins, t_len), dtype=np.uint8)

    t0 = time.monotonic()
    _, rc, _, _ = scan_v8_bar_arrays(symbols, cl, dl, oi, bp, 863)
    elapsed = time.monotonic() - t0
    assert sum(rc.values()) == n_coins
    assert elapsed < 3.0


# --- 8. Service tests with REAL MarketStore in tmp_path + fake DB ---


class _FakeV8DB:
    """In-memory fake DB answering MarketStore & V8ShortService SQL."""

    def __init__(self, symbols: list[str]) -> None:
        self.symbols = list(symbols)
        self.features_5m: dict[tuple[str, int], dict[str, Any]] = {}
        self.collection_modes: list[dict[str, Any]] = []
        self.bn_funding: list[dict[str, Any]] = []
        self.library_cycles: list[dict[str, Any]] = []
        self.v8_scans: dict[datetime, dict[str, Any]] = {}
        self.v8_trades: dict[int, dict[str, Any]] = {}
        self._next_id = 1
        self.funding_intervals: dict[str, float] = {s: 8.0 for s in symbols}
        self.bn_okx_rows: dict[str, dict[str, Any]] = {}
        self.fail_okx_lookup = False
        self.tx_depth = 0
        self.okx_lookup_tx_depths: list[int] = []
        self.statement_timeouts: list[str] = []
        self.range_queries: list[tuple[datetime, datetime]] = []
        self.updated_queries: list[tuple[datetime, datetime, datetime]] = []
        self.fail_updated_queries = False

    def put_bar(
        self,
        symbol: str,
        bar_ep: int,
        *,
        close: float,
        delta_usd: float = 0.0,
        oi: float = 1000.0,
        volume_usd: float = 50_000.0,
        funding_rate: float = 0.0001,
        funding_interval_hours: float = 8.0,
        basis_last: float = -5.0,
        updated_at_ep: int | None = None,
    ) -> None:
        self.features_5m[(symbol, int(bar_ep))] = {
            "symbol": symbol,
            "time": int(bar_ep),
            "open": close,
            "high": close,
            "low": close,
            "close": close,
            "volume_usd": volume_usd,
            "delta_usd": delta_usd,
            "trade_count": 10.0,
            "avg_trade_size_usd": 5000.0,
            "trade_status": "VALID",
            "oi": oi,
            "oi_status": "VALID",
            "funding_rate": funding_rate,
            "funding_interval_hours": funding_interval_hours,
            "funding_status": "VALID",
            "basis_mark_index_bps_avg": basis_last,
            "basis_mark_index_bps_last": basis_last,
            "basis_mark_index_bps_min": basis_last,
            "basis_mark_index_bps_max": basis_last,
            "basis_status": "VALID",
            "account_ls_ratio": 1.2,
            "account_ls_known_at": int(bar_ep),
            "top_position_ls_ratio": 0.95,
            "top_position_ls_known_at": int(bar_ep),
            "top_account_ls_ratio": 1.1,
            "top_account_ls_known_at": int(bar_ep),
            "spot_status": "NO_SPOT_PAIR",
            "spot_volume_usd": None,
            "spot_delta_usd": None,
            "spot_trades": None,
            "spot_share": None,
            "spot_premium": None,
            "updated_at": int(updated_at_ep if updated_at_ep is not None else bar_ep),
        }

    def load_arrays(
        self,
        symbol: str,
        t0_ep: int,
        close: np.ndarray,
        delta: np.ndarray,
        oi: np.ndarray,
        bp: np.ndarray,
    ) -> None:
        for i in range(len(close)):
            if int(bp[i]) == 0 or not math.isfinite(float(close[i])):
                continue
            self.put_bar(
                symbol,
                t0_ep + i * BAR_SEC,
                close=float(close[i]),
                delta_usd=float(delta[i]) if math.isfinite(float(delta[i])) else 0.0,
                oi=float(oi[i]) if math.isfinite(float(oi[i])) else 1000.0,
            )

    @asynccontextmanager
    async def acquire(self):
        yield self

    @asynccontextmanager
    async def transaction(self, readonly: bool = False):
        _ = readonly
        self.tx_depth += 1
        try:
            yield self
        finally:
            self.tx_depth -= 1

    async def execute(self, sql: str, *args: Any) -> Any:
        s = " ".join(sql.split())
        if s.startswith("SET LOCAL"):
            if "statement_timeout" in s:
                self.statement_timeouts.append(s)
            return None
        if "INSERT INTO bn.v8_scans" in s and "'not_scanned'" in s:
            bt = args[0]
            if bt not in self.v8_scans:
                self.v8_scans[bt] = {
                    "bar_time": bt,
                    "decided_at": args[1],
                    "rule_version": args[2],
                    "code_commit": args[3],
                    "status": "not_scanned",
                    "coins": 0,
                    "prefiltered": 0,
                    "entries": 0,
                    "reason_counts": {},
                    "near_misses": [],
                    "duration_ms": 0,
                    "error": args[4],
                }
            return None
        if "INSERT INTO bn.v8_scans" in s:
            bt = args[0]
            self.v8_scans[bt] = {
                "bar_time": bt,
                "decided_at": args[1],
                "rule_version": args[2],
                "code_commit": args[3],
                "status": args[4],
                "coins": args[5],
                "prefiltered": args[6],
                "entries": args[7],
                "reason_counts": json.loads(args[8]),
                "near_misses": json.loads(args[9]),
                "duration_ms": args[10],
                "error": args[11],
            }
            return None
        if "UPDATE bn.v8_trades SET state = 'open'" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                state="open",
                entry_bar=args[1],
                entry_price=args[2],
                rebound_gap_pct=args[3],
                last_checked_bar=args[1],
                last_price=args[2],
                max_close_held=args[2],
                min_close_held=args[2],
                shadow_state="open",
                shadow_last_checked_bar=args[1],
                updated_at=args[4],
            )
            return None
        if "UPDATE bn.v8_trades SET state = 'cancelled'" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                state="cancelled",
                cancel_reason=args[1],
                shadow_state="cancelled",
                last_checked_bar=args[2],
                updated_at=args[3],
            )
            return None
        if "UPDATE bn.v8_trades SET last_checked_bar = $2, last_price =" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                last_checked_bar=args[1],
                last_price=args[2] if args[2] is not None else tr["last_price"],
                max_close_held=args[3] if args[3] is not None else tr["max_close_held"],
                min_close_held=args[4] if args[4] is not None else tr["min_close_held"],
                last_unknown_reasons=json.loads(args[5]),
                updated_at=args[6],
            )
            return None
        if "UPDATE bn.v8_trades SET state = 'pending_exit'" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                state="pending_exit",
                last_checked_bar=args[1],
                last_price=args[2] if args[2] is not None else tr["last_price"],
                max_close_held=args[3] if args[3] is not None else tr["max_close_held"],
                min_close_held=args[4] if args[4] is not None else tr["min_close_held"],
                last_unknown_reasons=json.loads(args[5]),
                exit_signal_bar=args[6],
                exit_reason=args[7],
                exit_late=args[8],
                exit_delay_bars=args[9],
                updated_at=args[10],
            )
            return None
        if "UPDATE bn.v8_trades SET last_checked_bar = $2, exit_delay_bars = $3" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                last_checked_bar=args[1],
                exit_delay_bars=args[2],
                updated_at=args[3],
            )
            return None
        if "UPDATE bn.v8_trades SET state = 'closed'" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                state="closed",
                last_checked_bar=args[1],
                last_price=args[2],
                max_close_held=args[3] if args[3] is not None else tr["max_close_held"],
                min_close_held=args[4] if args[4] is not None else tr["min_close_held"],
                exit_bar=args[1],
                exit_price=args[2],
                exit_delay_bars=args[5],
                hold_minutes=args[6],
                gross_return_pct=args[7],
                fee_pct=args[8],
                funding_pct=args[9],
                funding_resolved=args[10],
                funding_settlements=json.loads(args[11]),
                net_return_pct=args[12],
                market_median_ratio=args[13],
                market_coin_count=args[14],
                market_short_return_pct=args[15],
                excess_return_pct=args[16],
                updated_at=args[17],
            )
            return None
        if "UPDATE bn.v8_trades SET funding_pct = $2" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                funding_pct=args[1],
                funding_resolved=args[2],
                funding_settlements=json.loads(args[3]),
                net_return_pct=args[4],
                updated_at=args[5],
            )
            return None
        if "UPDATE bn.v8_trades SET shadow_state = $2" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                shadow_state=args[1],
                shadow_last_checked_bar=args[2],
                shadow_exit_signal_bar=args[3],
                shadow_exit_reason=args[4],
                shadow_exit_bar=args[5],
                shadow_exit_price=args[6],
                shadow_gross_return_pct=args[7],
                shadow_net_return_pct=args[8],
                updated_at=args[9],
            )
            return None
        if "UPDATE bn.v8_trades SET pump_reset_seen = TRUE" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(pump_reset_seen=True, pump_reset_bar=args[1], updated_at=args[2])
            return None
        if "UPDATE bn.v8_trades SET cycle_id = $2" in s:
            tr = self.v8_trades[int(args[0])]
            tr.update(
                cycle_id=args[1],
                cycle_status=args[2],
                cycle_phase=args[3],
                updated_at=args[4],
            )
            return None
        raise AssertionError(f"Unhandled execute SQL: {s}")

    async def fetchval(self, sql: str, *args: Any) -> Any:
        s = " ".join(sql.split())
        if "to_regclass('public.bn_funding')" in s:
            return True
        if "to_regclass('bn.library_cycles')" in s:
            return True
        if "SELECT min(time) FROM bn.market_features_5m" in s:
            if not self.features_5m:
                return None
            return _dt(min(ep for _, ep in self.features_5m))
        if "INSERT INTO bn.v8_trades" in s:
            sym, dec_bar = args[0], args[3]
            for tr in self.v8_trades.values():
                if tr["symbol"] == sym and tr["decision_bar"] == dec_bar:
                    return None
            tid = self._next_id
            self._next_id += 1
            self.v8_trades[tid] = {
                "id": tid,
                "symbol": sym,
                "rule_version": args[1],
                "code_commit": args[2],
                "state": "pending_entry",
                "decision_bar": dec_bar,
                "decided_at": args[4],
                "decision_close": args[5],
                "entry_bar": None,
                "entry_price": None,
                "cancel_reason": None,
                "high_48h": args[6],
                "high_48h_bar": args[7],
                "low_72h": args[8],
                "low_72h_bar": args[9],
                "pump_ratio": args[10],
                "weak_k_bar": args[11],
                "rebound_high": args[12],
                "rebound_gap_pct": None,
                "shadow_rebound_high": args[13],
                "entry_features": json.loads(args[14]),
                "last_checked_bar": dec_bar,
                "last_price": args[5],
                "max_close_held": None,
                "min_close_held": None,
                "last_unknown_reasons": [],
                "exit_signal_bar": None,
                "exit_reason": None,
                "exit_late": False,
                "exit_bar": None,
                "exit_price": None,
                "exit_delay_bars": 0,
                "hold_minutes": None,
                "gross_return_pct": None,
                "fee_pct": V8_FEE_ROUND_TRIP_PCT,
                "funding_pct": None,
                "funding_resolved": False,
                "funding_settlements": [],
                "net_return_pct": None,
                "market_median_ratio": None,
                "market_coin_count": None,
                "market_short_return_pct": None,
                "excess_return_pct": None,
                "pump_reset_seen": False,
                "pump_reset_bar": None,
                "shadow_state": "pending",
                "shadow_last_checked_bar": None,
                "shadow_exit_signal_bar": None,
                "shadow_exit_reason": None,
                "shadow_exit_bar": None,
                "shadow_exit_price": None,
                "shadow_gross_return_pct": None,
                "shadow_net_return_pct": None,
                "entry_cycle_id": args[15],
                "entry_cycle_status": args[16],
                "entry_cycle_phase": args[17],
                "cycle_id": args[15],
                "cycle_status": args[16],
                "cycle_phase": args[17],
                "created_at": args[4],
                "updated_at": args[4],
            }
            return tid
        raise AssertionError(f"Unhandled fetchval SQL: {s}")

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        s = " ".join(sql.split())
        if "FROM bn.v8_scans WHERE status IN ('ok', 'late')" in s:
            ok_scans = [
                sc for sc in self.v8_scans.values() if sc["status"] in ("ok", "late")
            ]
            if not ok_scans:
                return None
            return max(ok_scans, key=lambda x: x["bar_time"])
        if "FROM bn.v8_scans ORDER BY bar_time DESC" in s:
            if not self.v8_scans:
                return None
            return max(self.v8_scans.values(), key=lambda x: x["bar_time"])
        if "FROM bn.library_cycles" in s:
            sym, dt_bar = args[0], args[1]
            cands = [
                c
                for c in self.library_cycles
                if c["symbol"] == sym
                and c["start_at"] <= dt_bar + timedelta(hours=24)
                and (c["end_at"] is None or c["end_at"] >= dt_bar - timedelta(hours=24))
            ]
            return cands[0] if cands else None
        if "FROM bn.market_features_5m" in s and "count(*)" in s:
            bar_ep = int(args[0].timestamp())
            syms = set(args[1])
            cnt = sum(
                1
                for (sy, ep), row in self.features_5m.items()
                if ep == bar_ep
                and sy in syms
                and row["close"] is not None
                and row["close"] > 0
            )
            return {"n_present": cnt}
        raise AssertionError(f"Unhandled fetchrow SQL: {s}")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        s = " ".join(sql.split())
        if "FROM public.bn_symbols" in s and "okx_symbol" in s:
            self.okx_lookup_tx_depths.append(self.tx_depth)
            if self.fail_okx_lookup:
                raise RuntimeError("simulated bn_symbols lookup failure")
            syms = set(args[0])
            return [
                dict(self.bn_okx_rows[sy])
                for sy in self.symbols
                if sy in syms and sy in self.bn_okx_rows
            ]
        if "FROM public.bn_symbols" in s and "funding_interval_hours" in s:
            syms = set(args[0])
            return [
                {
                    "symbol": sy,
                    "funding_interval_hours": self.funding_intervals.get(sy, 8.0),
                }
                for sy in self.symbols
                if sy in syms
            ]
        if "FROM public.bn_symbols" in s:
            return [{"symbol": sy} for sy in self.symbols]
        if "FROM public.collection_modes" in s:
            cutoff = args[0]
            return [
                dict(r)
                for r in self.collection_modes
                if r.get("valid_to") is None or r["valid_to"] > cutoff
            ]
        if "FROM bn.market_features_5m" in s and "updated_at > $3" in s:
            t_lo, t_hi, upd_since = args[0], args[1], args[2]
            self.updated_queries.append((t_lo, t_hi, upd_since))
            if self.fail_updated_queries:
                raise RuntimeError("simulated revision sweep failure")
            lo_ep = int(t_lo.timestamp())
            hi_ep = int(t_hi.timestamp())
            upd_ep = int(upd_since.timestamp())
            rows = [
                r
                for r in self.features_5m.values()
                if lo_ep <= r["time"] < hi_ep and r["updated_at"] > upd_ep
            ]
            rows.sort(key=lambda r: (r["time"], r["symbol"]))
            return rows
        if "FROM bn.market_features_5m" in s:
            t_lo, t_hi = args[0], args[1]
            self.range_queries.append((t_lo, t_hi))
            lo_ep = int(t_lo.timestamp())
            hi_ep = int(t_hi.timestamp())
            rows = [r for r in self.features_5m.values() if lo_ep <= r["time"] < hi_ep]
            rows.sort(key=lambda r: (r["time"], r["symbol"]))
            return rows
        if (
            "FROM bn.v8_trades WHERE state IN ('pending_entry', 'open', 'pending_exit')"
            in s
        ):
            return [
                dict(t)
                for t in sorted(self.v8_trades.values(), key=lambda x: x["id"])
                if t["state"] in ("pending_entry", "open", "pending_exit")
                or t["shadow_state"] in ("open", "pending_exit")
                or (t["state"] == "closed" and not t["funding_resolved"])
            ]
        if "SELECT DISTINCT ON (symbol)" in s and "FROM bn.v8_trades" in s:
            by_sym: dict[str, dict[str, Any]] = {}
            for t in self.v8_trades.values():
                if (
                    t["state"] == "closed"
                    and t["entry_bar"] is not None
                    and t["exit_bar"] is not None
                ):
                    cur = by_sym.get(t["symbol"])
                    if cur is None or (t["exit_bar"], t["id"]) > (
                        cur["exit_bar"],
                        cur["id"],
                    ):
                        by_sym[t["symbol"]] = dict(t)
            return list(by_sym.values())
        if "cycle_status IS NULL OR cycle_status = 'open'" in s:
            return [
                dict(t)
                for t in self.v8_trades.values()
                if t["cycle_status"] is None or t["cycle_status"] == "open"
            ]
        if "FROM public.bn_funding" in s:
            assert "rate_type = 'Regular'" in s
            sym, t_lo, t_hi = args[0], args[1], args[2]
            rows = [
                r
                for r in self.bn_funding
                if r["symbol"] == sym
                and r["rate_type"] == "Regular"
                and t_lo < r["time"] <= t_hi
            ]
            rows.sort(key=lambda r: r["time"])
            return rows
        raise AssertionError(f"Unhandled fetch SQL: {s}")


async def _init_store_from_db(
    tmp_path: Path, db: _FakeV8DB, end_ep: int
) -> MarketStore:
    store = MarketStore.empty(tmp_path / "market_5m", t0_epoch=T0_EPOCH)
    await store.sync_initial_day_by_day(
        db, end_epoch=end_ep, start_epoch=T0_EPOCH, pause_seconds=0.0
    )
    return store


def test_service_lifecycle_shadow_funding_regular_only_and_market_excess(
    tmp_path: Path,
):
    """Full lifecycle with REAL MarketStore + fake DB:
    - entry -> fill -> real exit -> shadow continues past real exit -> shadow closes
    - funding sign: positive rate = short receives; non-'Regular' rows ignored
    - market median comparison excludes traded coin
    - hourly revision sweep & hourly cycle refresh run once per UTC hour
    """
    b = 900
    n_bars = 1000
    # Bar 959 closes at T0 + 960*300 = +80h (an exact 8h UTC boundary)
    syms = ["SHORT-USDT-SWAP", "PEER1-USDT-SWAP", "PEER2-USDT-SWAP"]
    db = _FakeV8DB(syms)
    c0, d0, o0, p0 = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    # Make shadow_rebound_high (max b-143..b) HIGHER than rebound_high (max k+1..b)!
    # Put 2.15 at b-100 (inside b-143..b, before k=b-60) -> R=2.00, R_shadow=2.15!
    c0[b - 100] = 2.15
    c0[b + 1] = 1.80  # fill at b+1
    c0[b + 2 : b + 65] = 1.85
    # Bar 960: close=2.05 (> R=2.00, < R_shadow=2.15) -> real exits, shadow stays open
    c0[960 - 12] = 1.85
    c0[960] = 2.05
    d0[960 - 11 : 961] = 50.0
    c0[961] = 2.07  # real exit fill price
    # Later at bar 970, close = 2.20 > R_shadow=2.15 -> shadow exits and fills at 971!
    c0[970 - 12] = 1.90
    c0[970] = 2.20
    d0[970 - 11 : 971] = 50.0
    c0[971] = 2.22

    db.load_arrays("SHORT-USDT-SWAP", T0_EPOCH, c0, d0, o0, p0)
    # Peers for market comparison (entry bar 901 -> exit bar 961)
    peer1_c = np.full(n_bars, 10.0, dtype=np.float64)
    peer1_c[961] = 10.5  # ratio 1.05
    peer2_c = np.full(n_bars, 20.0, dtype=np.float64)
    peer2_c[961] = 20.6  # ratio 1.03 -> median of [1.05, 1.03] = 1.04
    db.load_arrays(
        "PEER1-USDT-SWAP",
        T0_EPOCH,
        peer1_c,
        np.zeros(n_bars),
        np.full(n_bars, 1000.0),
        np.ones(n_bars, dtype=np.uint8),
    )
    db.load_arrays(
        "PEER2-USDT-SWAP",
        T0_EPOCH,
        peer2_c,
        np.zeros(n_bars),
        np.full(n_bars, 1000.0),
        np.ones(n_bars, dtype=np.uint8),
    )

    # 8h settlement at T0 + 960*300 (strictly between 901 close and 961 close)
    settle_dt = _dt(T0_EPOCH + 960 * BAR_SEC)
    other_dt = _dt(T0_EPOCH + 950 * BAR_SEC)
    db.bn_funding.extend(
        [
            {
                "symbol": "SHORT-USDT-SWAP",
                "time": settle_dt,
                "funding_rate": 0.0020,
                "rate_type": "Regular",
            },
            # Non-Regular at SAME and DIFFERENT times -> ignored (Review 1 #4)
            {
                "symbol": "SHORT-USDT-SWAP",
                "time": settle_dt,
                "funding_rate": -0.0500,
                "rate_type": "Estimated",
            },
            {
                "symbol": "SHORT-USDT-SWAP",
                "time": other_dt,
                "funding_rate": -0.0500,
                "rate_type": "Adjusted",
            },
        ]
    )
    # Library cycle starts open, completes later (for hourly cycle refresh check)
    db.library_cycles.append(
        {
            "id": 77,
            "symbol": "SHORT-USDT-SWAP",
            "status": "open",
            "start_at": _dt(T0_EPOCH + (b - 700) * BAR_SEC),
            "trigger_at": _dt(T0_EPOCH + (b - 400) * BAR_SEC),
            "extreme_at": _dt(T0_EPOCH + (b - 300) * BAR_SEC),
            "end_at": None,
        }
    )

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")

        # Bar 900: enters pending_entry via REAL refresh_before_scan
        s0 = await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)
        assert s0.entry_symbols == ["SHORT-USDT-SWAP"]
        tr = db.v8_trades[1]
        assert tr["state"] == "pending_entry"
        assert _approx(tr["rebound_high"], 2.00)
        assert _approx(tr["shadow_rebound_high"], 2.15)
        assert tr["entry_cycle_id"] == 77
        assert tr["entry_cycle_status"] == "open"
        # Hourly revision sweep ran once on first scan
        assert len(db.updated_queries) > 0
        upd_count_after_900 = len(db.updated_queries)

        # Bar 901 (same UTC hour): fills entry; hourly sweep does not re-run
        s1 = await svc.run_scan(db, T0_EPOCH + (b + 1) * BAR_SEC, skip_wait=True)
        assert s1.filled_symbols == ["SHORT-USDT-SWAP"]
        assert tr["state"] == "open"
        assert _approx(tr["entry_price"], 1.80)
        assert tr["shadow_state"] == "open"
        assert len(db.updated_queries) == upd_count_after_900

        # Complete the cycle in DB and jump to bar 960 (later UTC hour!)
        db.library_cycles[0]["status"] = "complete"
        db.library_cycles[0]["end_at"] = _dt(T0_EPOCH + 950 * BAR_SEC)
        await svc.run_scan(db, T0_EPOCH + 960 * BAR_SEC, skip_wait=True)
        assert tr["state"] == "pending_exit"
        assert tr["exit_reason"] == "rebound_broken"
        assert tr["shadow_state"] == "open"  # shadow did NOT trigger yet!
        assert tr["cycle_status"] == "complete"  # hourly cycle refresh updated it!

        # Bar 961: exit fills, Regular funding ONLY (+0.20% received by short)
        s_close = await svc.run_scan(db, T0_EPOCH + 961 * BAR_SEC, skip_wait=True)
        assert s_close.closed_symbols == ["SHORT-USDT-SWAP"]
        assert tr["state"] == "closed"
        assert _approx(tr["exit_price"], 2.07)
        assert tr["funding_resolved"] is True
        assert _approx(tr["funding_pct"], 0.20)  # +0.0020 * 100 = +0.20% received!
        assert len(tr["funding_settlements"]) == 1
        assert tr["funding_settlements"][0]["source"] == "bn_funding:Regular"
        expected_gross = (1.0 - 2.07 / 1.80) * 100.0
        expected_net = expected_gross - 0.20 + 0.20
        assert _approx(tr["gross_return_pct"], round(expected_gross, 4))
        assert _approx(tr["net_return_pct"], round(expected_net, 4))
        # Market comparison: median([1.05, 1.03]) = 1.04 (SHORT excluded!)
        assert tr["market_coin_count"] == 2
        assert _approx(tr["market_median_ratio"], 1.04)
        expected_mkt_short = (1.0 - 1.04) * 100.0 - 0.20
        assert _approx(tr["market_short_return_pct"], round(expected_mkt_short, 4))
        assert _approx(
            tr["excess_return_pct"],
            round((expected_gross - 0.20) - expected_mkt_short, 4),
        )
        # Shadow line STILL OPEN after real exit (Clarification 6)!
        assert tr["shadow_state"] == "open"

        # Bars 970 -> 971: shadow line triggers and closes on its own!
        await svc.run_scan(db, T0_EPOCH + 970 * BAR_SEC, skip_wait=True)
        assert tr["shadow_state"] == "pending_exit"
        await svc.run_scan(db, T0_EPOCH + 971 * BAR_SEC, skip_wait=True)
        assert tr["shadow_state"] == "closed"
        assert _approx(tr["shadow_exit_price"], 2.22)
        assert tr["shadow_exit_reason"] == "rebound_broken"

    asyncio.run(_run())


def test_service_cancelled_fill_and_pending_exit_no_deadline(tmp_path: Path):
    b = 900
    n_bars = 950
    db = _FakeV8DB(["MISS-USDT-SWAP", "WAIT-USDT-SWAP"])

    # Coin 1: absent at b+1 -> cancelled ('entry_missing')
    c1, d1, o1, p1 = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    p1[b + 1] = 0
    db.load_arrays("MISS-USDT-SWAP", T0_EPOCH, c1, d1, o1, p1)

    # Coin 2: fills at b+1, exits at b+20, b+21..b+25 absent -> fills at b+26
    c2, d2, o2, p2 = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    c2[b + 1] = 1.80
    c2[b + 20 - 12] = 1.75
    c2[b + 20] = 2.05
    d2[b + 20 - 11 : b + 21] = 40.0
    p2[b + 21 : b + 26] = 0
    c2[b + 26] = 2.08
    db.load_arrays("WAIT-USDT-SWAP", T0_EPOCH, c2, d2, o2, p2)

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")

        await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)
        assert len(db.v8_trades) == 2

        s1 = await svc.run_scan(db, T0_EPOCH + (b + 1) * BAR_SEC, skip_wait=True)
        assert s1.cancelled_symbols == ["MISS-USDT-SWAP"]
        assert s1.filled_symbols == ["WAIT-USDT-SWAP"]
        miss_tr = next(
            t for t in db.v8_trades.values() if t["symbol"] == "MISS-USDT-SWAP"
        )
        wait_tr = next(
            t for t in db.v8_trades.values() if t["symbol"] == "WAIT-USDT-SWAP"
        )
        assert miss_tr["state"] == "cancelled"
        assert miss_tr["cancel_reason"] == "entry_missing"

        # Trigger exit at b+20
        await svc.run_scan(db, T0_EPOCH + (b + 20) * BAR_SEC, skip_wait=True)
        assert wait_tr["state"] == "pending_exit"

        # Bars b+21..b+25 all absent -> stays pending_exit (no deadline!)
        for off in range(21, 26):
            await svc.run_scan(db, T0_EPOCH + (b + off) * BAR_SEC, skip_wait=True)
            assert wait_tr["state"] == "pending_exit"
            assert wait_tr["exit_delay_bars"] == off - 20

        # Bar b+26 present -> finally closes!
        await svc.run_scan(db, T0_EPOCH + (b + 26) * BAR_SEC, skip_wait=True)
        assert wait_tr["state"] == "closed"
        assert _approx(wait_tr["exit_price"], 2.08)
        assert wait_tr["exit_delay_bars"] == 5

    asyncio.run(_run())


def test_service_restart_replay_open_exits_late_and_never_enters_missed_bars(
    tmp_path: Path,
):
    b = 900
    n_bars = 960
    db = _FakeV8DB(["OPEN-USDT-SWAP", "MISSED-USDT-SWAP"])

    # OPEN enters at 900, fills at 901, triggers exit at missed bar 915, fills at 916
    c1, d1, o1, p1 = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    c1[b + 1] = 1.80
    c1[915 - 12] = 1.70
    c1[915] = 2.08
    d1[915 - 11 : 916] = 50.0
    c1[916] = 2.09
    db.load_arrays("OPEN-USDT-SWAP", T0_EPOCH, c1, d1, o1, p1)

    # MISSED qualifies ONLY at missed bar 908 -> MUST NOT enter after restart!
    c2, d2, o2, p2 = _make_baseline_entry_arrays(n_bars=n_bars, b=908)
    db.load_arrays("MISSED-USDT-SWAP", T0_EPOCH, c2, d2, o2, p2)

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")

        await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)
        await svc.run_scan(db, T0_EPOCH + (b + 1) * BAR_SEC, skip_wait=True)

        # Simulate restart skipping bars 902..919 (18 missed bars + >2h gap)
        svc2 = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")
        # Force last_synced_epoch 4 hours old to also verify Review 1 #1 gap lookback!
        store.meta["last_synced_epoch"] = T0_EPOCH + (b + 1) * BAR_SEC - 4 * 3600
        db.range_queries.clear()
        s_after = await svc2.run_scan(db, T0_EPOCH + 920 * BAR_SEC, skip_wait=True)

        assert s_after.missed_bars_recorded == 18
        # Gap lookback covered > 2h
        q_lo, q_hi = db.range_queries[-1]
        assert (q_hi - q_lo).total_seconds() >= 6 * 3600

        # OPEN exited on missed bar 915 (flagged exit_late=True) and filled at 916
        open_tr = next(
            t for t in db.v8_trades.values() if t["symbol"] == "OPEN-USDT-SWAP"
        )
        assert open_tr["state"] == "closed"
        assert open_tr["exit_late"] is True
        assert open_tr["exit_signal_bar"] == _dt(T0_EPOCH + 915 * BAR_SEC)
        assert open_tr["exit_bar"] == _dt(T0_EPOCH + 916 * BAR_SEC)
        assert _approx(open_tr["exit_price"], 2.09)

        # MISSED NEVER entered on missed bar 908!
        assert not any(t["symbol"] == "MISSED-USDT-SWAP" for t in db.v8_trades.values())

    asyncio.run(_run())


def test_review1_failed_scan_pump_reset_and_nonfatal_sweep(
    tmp_path: Path,
):
    """Review 1 #2 & #3:
    - A 'failed' scan rolled back on the ONLY bar with H/Lw < 1.90; the next scan
      checks from the last ok/late scan bar and still finds the pump reset.
    - Hourly revision sweep failure is logged and never stops scans.
    """
    n_bars = 1900
    b_reentry = 1800
    db = _FakeV8DB(["RST-USDT-SWAP"])
    c, d, o, p = _make_baseline_entry_arrays(n_bars=n_bars, b=b_reentry)
    # Bar 1000: low=1.00 at 137 (1000-863), high=2.20 at 600 -> H/Lw >= 1.90.
    # Bar 1001: 137 drops out of 72h window -> min=1.85, H/Lw=1.19 < 1.90 (RESET).
    # Bar 1002..1800: low=1.00 at 1002 & 1100, high=2.20 at 1050 & 1500 -> >= 1.90.
    c[137] = 1.00
    c[600] = 2.20
    c[1002] = 1.00
    c[1050] = 2.20
    db.load_arrays("RST-USDT-SWAP", T0_EPOCH, c, d, o, p)

    # Seed a closed trade that exited at bar 1000 with high_48h = 2.50 (> 2.20)
    db.v8_trades[1] = {
        "id": 1,
        "symbol": "RST-USDT-SWAP",
        "rule_version": 8,
        "code_commit": None,
        "state": "closed",
        "decision_bar": _dt(T0_EPOCH + 950 * BAR_SEC),
        "decided_at": _dt(T0_EPOCH + 950 * BAR_SEC),
        "decision_close": 1.85,
        "entry_bar": _dt(T0_EPOCH + 951 * BAR_SEC),
        "entry_price": 1.85,
        "cancel_reason": None,
        "high_48h": 2.50,
        "high_48h_bar": _dt(T0_EPOCH + 600 * BAR_SEC),
        "low_72h": 1.00,
        "low_72h_bar": _dt(T0_EPOCH + 137 * BAR_SEC),
        "pump_ratio": 2.50,
        "weak_k_bar": _dt(T0_EPOCH + 920 * BAR_SEC),
        "rebound_high": 2.00,
        "rebound_gap_pct": 8.0,
        "shadow_rebound_high": 2.00,
        "entry_features": {},
        "last_checked_bar": _dt(T0_EPOCH + 1000 * BAR_SEC),
        "last_price": 1.85,
        "max_close_held": 1.85,
        "min_close_held": 1.85,
        "last_unknown_reasons": [],
        "exit_signal_bar": _dt(T0_EPOCH + 999 * BAR_SEC),
        "exit_reason": "take_profit",
        "exit_late": False,
        "exit_bar": _dt(T0_EPOCH + 1000 * BAR_SEC),
        "exit_price": 1.85,
        "exit_delay_bars": 0,
        "hold_minutes": 245,
        "gross_return_pct": 0.0,
        "fee_pct": 0.20,
        "funding_pct": 0.0,
        "funding_resolved": True,
        "funding_settlements": [],
        "net_return_pct": -0.20,
        "market_median_ratio": None,
        "market_coin_count": None,
        "market_short_return_pct": None,
        "excess_return_pct": None,
        "pump_reset_seen": False,
        "pump_reset_bar": None,
        "shadow_state": "closed",
        "shadow_last_checked_bar": _dt(T0_EPOCH + 1000 * BAR_SEC),
        "shadow_exit_signal_bar": None,
        "shadow_exit_reason": None,
        "shadow_exit_bar": _dt(T0_EPOCH + 1000 * BAR_SEC),
        "shadow_exit_price": 1.85,
        "shadow_gross_return_pct": 0.0,
        "shadow_net_return_pct": -0.20,
        "entry_cycle_id": None,
        "entry_cycle_status": None,
        "entry_cycle_phase": None,
        "cycle_id": None,
        "cycle_status": None,
        "cycle_phase": None,
        "created_at": _dt(T0_EPOCH + 950 * BAR_SEC),
        "updated_at": _dt(T0_EPOCH + 1000 * BAR_SEC),
    }
    db._next_id = 2
    # Seed ok scan at 1000, and FAILED scan at 1001 (the ONLY reset bar!)
    db.v8_scans[_dt(T0_EPOCH + 1000 * BAR_SEC)] = {
        "bar_time": _dt(T0_EPOCH + 1000 * BAR_SEC),
        "status": "ok",
    }
    db.v8_scans[_dt(T0_EPOCH + 1001 * BAR_SEC)] = {
        "bar_time": _dt(T0_EPOCH + 1001 * BAR_SEC),
        "status": "failed",
    }
    # Also simulate revision sweep failure -> must NOT fail the scan!
    db.fail_updated_queries = True

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + 1800 * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")

        # Scan at 1002: even though 1001 had a 'failed' scan and 1002 has H/Lw >= 1.90,
        # service uses last ok/late scan (1000) so it checks 1001 and FINDS the reset!
        s = await svc.run_scan(db, T0_EPOCH + 1002 * BAR_SEC, skip_wait=True)
        assert s.status == "ok"
        assert db.v8_trades[1]["pump_reset_seen"] is True
        assert db.v8_trades[1]["pump_reset_bar"] == _dt(T0_EPOCH + 1001 * BAR_SEC)

        # Now at bar 1800 (with H=2.20 <= prev_H=2.50), re-entry IS allowed!
        s2 = await svc.run_scan(db, T0_EPOCH + b_reentry * BAR_SEC, skip_wait=True)
        assert s2.entry_symbols == ["RST-USDT-SWAP"]

    asyncio.run(_run())


def test_service_funding_sign_negative_and_unresolved_retry(tmp_path: Path):
    """Unresolved funding stays funding_resolved=False until 'Regular' arrives;
    negative funding rate makes short PAY (reduces net_return_pct).
    """
    b = 900
    n_bars = 970
    db = _FakeV8DB(["NEG-USDT-SWAP"])
    c, d, o, p = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    c[b + 1] = 1.80
    c[b + 2 : 960] = 1.85
    c[960 - 12] = 1.85
    c[960] = 2.05
    d[960 - 11 : 961] = 50.0
    c[961] = 1.80  # flat price exit so gross = 0.0%
    db.load_arrays("NEG-USDT-SWAP", T0_EPOCH, c, d, o, p)

    settle_dt = _dt(T0_EPOCH + 960 * BAR_SEC)

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")
        await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)
        await svc.run_scan(db, T0_EPOCH + (b + 1) * BAR_SEC, skip_wait=True)
        await svc.run_scan(db, T0_EPOCH + 960 * BAR_SEC, skip_wait=True)
        # Close at 961 BEFORE Regular funding row arrives -> unresolved!
        await svc.run_scan(db, T0_EPOCH + 961 * BAR_SEC, skip_wait=True)
        tr = db.v8_trades[1]
        assert tr["state"] == "closed"
        assert tr["funding_resolved"] is False
        assert tr["net_return_pct"] is None

        # Now negative Regular funding arrives (-0.0030 = -0.30% -> short PAYS!)
        db.bn_funding.append(
            {
                "symbol": "NEG-USDT-SWAP",
                "time": settle_dt,
                "funding_rate": -0.0030,
                "rate_type": "Regular",
            }
        )
        await svc.run_scan(db, T0_EPOCH + 962 * BAR_SEC, skip_wait=True)
        assert tr["funding_resolved"] is True
        assert _approx(tr["funding_pct"], -0.30)
        # gross=0.0, fee=0.20, funding=-0.30 -> net = -0.50%
        assert _approx(tr["net_return_pct"], -0.50)

    asyncio.run(_run())


def test_service_excludes_candles_only_and_reference_modes_via_real_mode_at(
    tmp_path: Path,
):
    """Review 3 #2: real collection_modes.mode_at excludes both candles_only
    and reference symbols from scanning and entries.
    """
    b = 900
    n_bars = 920
    syms = ["NORMAL-USDT-SWAP", "CO-USDT-SWAP", "REF-USDT-SWAP"]
    db = _FakeV8DB(syms)
    for sym in syms:
        c, d, o, p = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
        db.load_arrays(sym, T0_EPOCH, c, d, o, p)

    bar_dt = _dt(T0_EPOCH + b * BAR_SEC)
    db.collection_modes = [
        {
            "symbol": "CO-USDT-SWAP",
            "mode": "candles_only",
            "valid_from": bar_dt - timedelta(days=2),
            "valid_to": None,
        },
        {
            "symbol": "REF-USDT-SWAP",
            "mode": "reference",
            "valid_from": bar_dt - timedelta(days=2),
            "valid_to": None,
        },
    ]

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")
        summary = await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)

        assert summary.coins_scanned == 1
        assert summary.entry_symbols == ["NORMAL-USDT-SWAP"]
        assert [t["symbol"] for t in db.v8_trades.values()] == ["NORMAL-USDT-SWAP"]
        scan_row = db.v8_scans[bar_dt]
        assert scan_row["coins"] == 1
        assert scan_row["entries"] == 1

    asyncio.run(_run())


def test_service_records_okx_fields_on_entries_and_near_misses_for_all_coins(
    tmp_path: Path,
):
    """V8 records okx_symbol, okx_price_mult, okx_checked_at, okx_status in
    entry_features and near_misses while keeping recording active for ALL coins.
    """
    b = 900
    n_bars = 920
    syms = [
        "1000PEPE-USDT-SWAP",
        "BB-USDT-SWAP",
        "STALE-USDT-SWAP",
        "NEAR-USDT-SWAP",
    ]
    db = _FakeV8DB(syms)
    for sym in ("1000PEPE-USDT-SWAP", "BB-USDT-SWAP", "STALE-USDT-SWAP"):
        c, d, o, p = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
        db.load_arrays(sym, T0_EPOCH, c, d, o, p)
    # NEAR-USDT-SWAP: passes pump/off-high/weak, misses final net-sell (near miss)
    cn, dn, on, pn = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    dn[b] = 10.0  # positive delta at b -> misses selling_now, becomes near miss
    db.load_arrays("NEAR-USDT-SWAP", T0_EPOCH, cn, dn, on, pn)

    now_utc = datetime.now(UTC)
    fresh_ts = now_utc - timedelta(minutes=15)
    stale_ts = now_utc - timedelta(hours=5)
    db.bn_okx_rows = {
        "1000PEPE-USDT-SWAP": {
            "symbol": "1000PEPE-USDT-SWAP",
            "status": "active",
            "okx_symbol": "PEPE-USDT-SWAP",
            "okx_price_mult": 1000,
            "okx_checked_at": fresh_ts,
        },
        "BB-USDT-SWAP": {
            "symbol": "BB-USDT-SWAP",
            "status": "active",
            "okx_symbol": None,
            "okx_price_mult": None,
            "okx_checked_at": fresh_ts,
        },
        "STALE-USDT-SWAP": {
            "symbol": "STALE-USDT-SWAP",
            "status": "active",
            "okx_symbol": "STALE-USDT-SWAP",
            "okx_price_mult": 1,
            "okx_checked_at": stale_ts,
        },
        "NEAR-USDT-SWAP": {
            "symbol": "NEAR-USDT-SWAP",
            "status": "active",
            "okx_symbol": "NEAR-USDT-SWAP",
            "okx_price_mult": 1,
            "okx_checked_at": fresh_ts,
        },
    }

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")
        summary = await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)

        # ALL three qualifying coins are recorded (no rule filtering by OKX!)
        assert sorted(summary.entry_symbols) == [
            "1000PEPE-USDT-SWAP",
            "BB-USDT-SWAP",
            "STALE-USDT-SWAP",
        ]
        by_sym = {tr["symbol"]: tr for tr in db.v8_trades.values()}
        f_pepe = by_sym["1000PEPE-USDT-SWAP"]["entry_features"]
        assert f_pepe["okx_status"] == "ok"
        assert f_pepe["okx_symbol"] == "PEPE-USDT-SWAP"
        assert f_pepe["okx_price_mult"] == 1000
        assert f_pepe["okx_checked_at"] == fresh_ts.isoformat()

        f_bb = by_sym["BB-USDT-SWAP"]["entry_features"]
        assert f_bb["okx_status"] == "not_on_okx"
        assert f_bb["okx_symbol"] is None
        assert f_bb["okx_price_mult"] is None
        assert f_bb["okx_checked_at"] == fresh_ts.isoformat()

        f_stale = by_sym["STALE-USDT-SWAP"]["entry_features"]
        assert f_stale["okx_status"] == "unknown"
        assert f_stale["okx_checked_at"] == stale_ts.isoformat()

        bar_dt = _dt(T0_EPOCH + b * BAR_SEC)
        nms = db.v8_scans[bar_dt]["near_misses"]
        nm_near = next((x for x in nms if x["symbol"] == "NEAR-USDT-SWAP"), None)
        assert nm_near is not None
        assert nm_near["okx_status"] == "ok"
        assert nm_near["okx_symbol"] == "NEAR-USDT-SWAP"
        assert nm_near["okx_price_mult"] == 1
        # Verified savepoint depth >= 2 (nested inside scan tx) and timeout restored
        assert db.okx_lookup_tx_depths == [2]
        idx_2s = next(i for i, s in enumerate(db.statement_timeouts) if "'2s'" in s)
        assert db.statement_timeouts[idx_2s + 1] == " ".join(
            DEFAULT_STATEMENT_TIMEOUT_SQL.split()
        )

    asyncio.run(_run())


def test_service_okx_lookup_failure_in_savepoint_keeps_entries_and_scan_row(
    tmp_path: Path,
):
    """If bn_symbols lookup fails inside its savepoint, outer scan tx survives,
    entries and scan row are still saved, timeout is restored, okx_status='unknown'.
    """
    b = 900
    n_bars = 920
    syms = ["ALPHA-USDT-SWAP", "NEAR-USDT-SWAP"]
    db = _FakeV8DB(syms)
    c, d, o, p = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    db.load_arrays("ALPHA-USDT-SWAP", T0_EPOCH, c, d, o, p)
    cn, dn, on, pn = _make_baseline_entry_arrays(n_bars=n_bars, b=b)
    dn[b] = 10.0
    db.load_arrays("NEAR-USDT-SWAP", T0_EPOCH, cn, dn, on, pn)
    db.fail_okx_lookup = True

    async def _run() -> None:
        store = await _init_store_from_db(
            tmp_path, db, end_ep=T0_EPOCH + (b - 1) * BAR_SEC
        )
        svc = V8ShortService(store=store, heartbeat_path=tmp_path / "hb.json")
        summary = await svc.run_scan(db, T0_EPOCH + b * BAR_SEC, skip_wait=True)

        assert summary.entry_symbols == ["ALPHA-USDT-SWAP"]
        assert len(db.v8_trades) == 1
        tr = db.v8_trades[1]
        assert tr["symbol"] == "ALPHA-USDT-SWAP"
        feats = tr["entry_features"]
        assert feats["okx_status"] == "unknown"
        assert feats["okx_symbol"] is None
        assert feats["okx_price_mult"] is None
        assert feats["okx_checked_at"] is None

        bar_dt = _dt(T0_EPOCH + b * BAR_SEC)
        assert bar_dt in db.v8_scans
        scan_row = db.v8_scans[bar_dt]
        assert scan_row["entries"] == 1
        nm_near = next(
            (x for x in scan_row["near_misses"] if x["symbol"] == "NEAR-USDT-SWAP"),
            None,
        )
        assert nm_near is not None
        assert nm_near["okx_status"] == "unknown"
        # Savepoint ran at depth 2 and outer statement_timeout was restored
        assert db.okx_lookup_tx_depths == [2]
        assert db.statement_timeouts[-1] == " ".join(
            DEFAULT_STATEMENT_TIMEOUT_SQL.split()
        )

    asyncio.run(_run())

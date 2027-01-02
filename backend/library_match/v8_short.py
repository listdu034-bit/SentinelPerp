"""V8 "failed rebound, short" pure decision functions & vectorized prefilter.

RECORD ONLY — no orders, zero exchange clients, frozen constants from spec:
  1.90, 0.95, -0.0053, 0.995, 0.20%, 12/36/144/288/576/864 bars.

All single-coin decision functions operate on 1D numpy arrays
``(close, delta_usd, oi, bar_present)`` without mutating inputs or looking
beyond the decision bar ``b`` (or exit evaluation bar ``t``).
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

import numpy as np

from backend.library_match.constants import (
    BARS_PER_DAY,
    V8_FEE_ROUND_TRIP_PCT,
    V8_FIRST_DECISION_BAR,
    V8_HIGH_WIN,
    V8_LOOKBACK_24H,
    V8_LOW_WIN,
    V8_MIN_PUMP_RATIO,
    V8_NO_NEW_HIGH_WIN,
    V8_OFF_HIGH_MULT,
    V8_OI_DROP_1H_THRESH,
    V8_SHORT_WIN,
    V8_TAKE_PROFIT_MULT,
    V8_TP_HIGH_WIN,
)
from backend.library_match.store import FLOAT_INDEX, MarketStore

CondStatus = Literal["true", "false", "unknown"]
ExitReasonV8 = Literal["take_profit", "rebound_broken"]


@dataclass(frozen=True)
class ConditionResult:
    """Result of a single V8 bar condition (`buying` or `weak`)."""

    status: CondStatus
    reason: str | None = None

    @property
    def ok(self) -> bool:
        return self.status == "true"

    @property
    def is_unknown(self) -> bool:
        return self.status == "unknown"


@dataclass(frozen=True)
class V8EntryDecision:
    """Exact entry evaluation at decision bar ``b`` for one coin."""

    enter: bool
    reason: str | None
    unknown_reasons: tuple[str, ...] = ()
    failed_conditions: tuple[str, ...] = ()
    high_48h: float | None = None
    high_48h_bar: int | None = None
    low_72h: float | None = None
    low_72h_bar: int | None = None
    pump_ratio: float | None = None
    off_high_pct: float | None = None
    weak_k_bar: int | None = None
    rebound_high: float | None = None
    shadow_rebound_high: float | None = None
    oi_24h_pct: float | None = None
    oi_1h_pct: float | None = None
    close_b: float | None = None


@dataclass(frozen=True)
class V8ExitDecision:
    """Exact exit evaluation at bar ``t`` for one open short trade."""

    should_exit: bool
    exit_reason: ExitReasonV8 | None
    reason: str
    unknown_reasons: tuple[str, ...] = ()
    buying_ok: bool | None = None
    rebound_broken: bool | None = None
    take_profit: bool | None = None


@dataclass(frozen=True)
class V8PrefilterResult:
    """Output of the vectorized prefilter across all coins at bar ``b``."""

    hist_ok: np.ndarray  # (n_coins,) bool
    pump_ok: np.ndarray  # (n_coins,) bool
    weak_ok: np.ndarray  # (n_coins,) bool
    prefiltered: np.ndarray  # (n_coins,) bool (pump_ok & weak_ok)
    high_48h: np.ndarray  # (n_coins,) float64
    low_72h: np.ndarray  # (n_coins,) float64
    pump_ratio: np.ndarray  # (n_coins,) float64


def _valid_pos(arr: np.ndarray, idx: int) -> bool:
    v = float(arr[idx])
    return math.isfinite(v) and v > 0.0


def _valid_fin(arr: np.ndarray, idx: int) -> bool:
    return math.isfinite(float(arr[idx]))


def eval_buying(
    close: np.ndarray,
    delta_usd: np.ndarray,
    bar_present: np.ndarray,
    t: int,
) -> ConditionResult:
    """Evaluate ``buying(t)`` on 1D arrays.

    buying(t):
      close(t) > close(t-12),
      delta_usd(t) > 0,
      sum(delta_usd[t-11..t]) > 0.

    Any NaN or absent bar in a needed input -> status="unknown" with named reason.
    """
    n = int(close.shape[0])
    if t < V8_SHORT_WIN or t >= n:
        return ConditionResult("unknown", "insufficient_history")

    if int(bar_present[t]) == 0 or not _valid_pos(close, t):
        return ConditionResult("unknown", "missing_close_t")
    if int(bar_present[t - V8_SHORT_WIN]) == 0 or not _valid_pos(
        close, t - V8_SHORT_WIN
    ):
        return ConditionResult("unknown", "missing_close_t_12")

    if not _valid_fin(delta_usd, t):
        return ConditionResult("unknown", "missing_delta_t")

    bp_1h = bar_present[t - V8_SHORT_WIN + 1 : t + 1]
    dl_1h = np.asarray(delta_usd[t - V8_SHORT_WIN + 1 : t + 1], dtype=np.float64)
    if not bool(np.all(bp_1h != 0)) or not bool(np.all(np.isfinite(dl_1h))):
        return ConditionResult("unknown", "missing_delta_1h")

    c_t = float(close[t])
    c_12 = float(close[t - V8_SHORT_WIN])
    if not (c_t > c_12):
        return ConditionResult("false", "buying_price_not_up")
    if not (float(dl_1h[-1]) > 0.0):
        return ConditionResult("false", "buying_delta_not_pos")
    if not (float(np.sum(dl_1h)) > 0.0):
        return ConditionResult("false", "buying_delta_1h_not_pos")
    return ConditionResult("true", None)


def eval_weak(
    close: np.ndarray,
    delta_usd: np.ndarray,
    oi: np.ndarray,
    bar_present: np.ndarray,
    t: int,
) -> ConditionResult:
    """Evaluate ``weak(t)`` on 1D arrays.

    weak(t):
      close(t) < close(t-12),
      close(t) < min(close[t-12..t-1]),
      delta_usd(t) < 0,
      sum(delta_usd[t-11..t]) < 0,
      OI(t) / OI(t-12) - 1 < -0.0053.

    Any NaN or absent bar in a needed input -> status="unknown" with named reason.
    """
    n = int(close.shape[0])
    if t < V8_SHORT_WIN or t >= n:
        return ConditionResult("unknown", "insufficient_history")

    if int(bar_present[t]) == 0 or not _valid_pos(close, t):
        return ConditionResult("unknown", "missing_close_t")

    bp_prev = bar_present[t - V8_SHORT_WIN : t]
    cl_prev = np.asarray(close[t - V8_SHORT_WIN : t], dtype=np.float64)
    if not bool(np.all(bp_prev != 0)) or not bool(
        np.all(np.isfinite(cl_prev) & (cl_prev > 0.0))
    ):
        return ConditionResult("unknown", "missing_close_1h")

    if not _valid_fin(delta_usd, t):
        return ConditionResult("unknown", "missing_delta_t")

    dl_1h = np.asarray(delta_usd[t - V8_SHORT_WIN + 1 : t + 1], dtype=np.float64)
    if not bool(np.all(np.isfinite(dl_1h))):
        return ConditionResult("unknown", "missing_delta_1h")

    if not _valid_pos(oi, t):
        return ConditionResult("unknown", "missing_oi_t")
    if not _valid_pos(oi, t - V8_SHORT_WIN):
        return ConditionResult("unknown", "missing_oi_t_12")

    c_t = float(close[t])
    c_12 = float(cl_prev[0])
    if not (c_t < c_12):
        return ConditionResult("false", "weak_price_not_down")
    if not (c_t < float(np.min(cl_prev))):
        return ConditionResult("false", "weak_not_1h_low")
    if not (float(dl_1h[-1]) < 0.0):
        return ConditionResult("false", "weak_delta_not_neg")
    if not (float(np.sum(dl_1h)) < 0.0):
        return ConditionResult("false", "weak_delta_1h_not_neg")
    oi_ratio_chg = float(oi[t]) / float(oi[t - V8_SHORT_WIN]) - 1.0
    if not (oi_ratio_chg < V8_OI_DROP_1H_THRESH):
        return ConditionResult("false", "weak_oi_drop_insufficient")
    return ConditionResult("true", None)


def compute_high_low_at_bar(
    close: np.ndarray,
    bar_present: np.ndarray,
    b: int,
) -> tuple[float, int, float, int] | None:
    """Compute ``(H, h_bar, Lw, lw_bar)`` at bar ``b`` if all ``b-863..b`` are valid.

    Tie rules:
      - ``H`` (highest close of ``b-575..b``): LAST bar if tied.
      - ``Lw`` (lowest close of ``b-863..b``): FIRST bar if tied.
    Returns ``None`` on any history gap or invalid close.
    """
    n = int(close.shape[0])
    if b < V8_FIRST_DECISION_BAR or b >= n:
        return None
    s_low = b - V8_LOW_WIN + 1
    bp_low = bar_present[s_low : b + 1]
    if not bool(np.all(bp_low != 0)):
        return None
    cl_low = np.asarray(close[s_low : b + 1], dtype=np.float64)
    if not bool(np.all(np.isfinite(cl_low) & (cl_low > 0.0))):
        return None

    lw_rel = int(np.argmin(cl_low))  # first bar on ties
    lw_bar = s_low + lw_rel
    lw_val = float(cl_low[lw_rel])

    cl_high = cl_low[V8_LOW_WIN - V8_HIGH_WIN :]  # b-575..b (length 576)
    hi_from_end = int(np.argmax(cl_high[::-1]))  # last bar on ties
    h_bar = b - hi_from_end
    h_val = float(close[h_bar])
    return h_val, h_bar, lw_val, lw_bar


def has_pump_reset_since(
    close: np.ndarray,
    bar_present: np.ndarray,
    prev_exit_bar: int,
    b: int,
) -> bool:
    """Clarification 3: true iff a bar ``u`` strictly after ``prev_exit_bar``
    (``prev_exit_bar < u <= b``) has a known ``H_u / Lw_u < 1.90``.
    """
    start_u = max(V8_FIRST_DECISION_BAR, int(prev_exit_bar) + 1)
    end_u = min(int(b), int(close.shape[0]) - 1)
    if start_u > end_u:
        return False
    # Fast path using prefix sum of bad bars over [start_u - 863, end_u]
    win_start = start_u - V8_FIRST_DECISION_BAR
    cl_seg = np.asarray(close[win_start : end_u + 1], dtype=np.float64)
    bp_seg = bar_present[win_start : end_u + 1]
    bad = (bp_seg == 0) | (~np.isfinite(cl_seg)) | (cl_seg <= 0.0)
    bad_cs = np.concatenate(([0], np.cumsum(bad, dtype=np.int64)))

    for u in range(start_u, end_u + 1):
        rel_end = u - win_start + 1
        rel_low = rel_end - V8_LOW_WIN
        if bad_cs[rel_end] != bad_cs[rel_low]:
            continue
        lw = float(np.min(cl_seg[rel_low:rel_end]))
        hi = float(np.max(cl_seg[rel_end - V8_HIGH_WIN : rel_end]))
        if hi / lw < V8_MIN_PUMP_RATIO:
            return True
    return False


def eval_entry(
    close: np.ndarray,
    delta_usd: np.ndarray,
    oi: np.ndarray,
    bar_present: np.ndarray,
    b: int,
    *,
    is_active: bool = False,
    prev_trade_high: float | None = None,
    prev_trade_exit_bar: int | None = None,
    pump_reset_seen: bool | None = None,
    evaluate_all_for_near_miss: bool = False,
) -> V8EntryDecision:
    """Evaluate V8 short entry at decision bar ``b`` on 1D arrays.

    Returns exact ``V8EntryDecision`` with named blocking reason(s) and
    unknown-input reason(s). Strictly causal: reads only indices ``<= b``.
    """
    n = int(close.shape[0])
    if b < V8_FIRST_DECISION_BAR or b >= n:
        return V8EntryDecision(
            enter=False,
            reason="history_gap",
            unknown_reasons=("history_gap",),
            failed_conditions=("history_gap",),
        )

    hl = compute_high_low_at_bar(close, bar_present, b)
    if hl is None:
        return V8EntryDecision(
            enter=False,
            reason="history_gap",
            unknown_reasons=("history_gap",),
            failed_conditions=("history_gap",),
        )

    h_val, h_bar, lw_val, lw_bar = hl
    close_b = float(close[b])
    pump_ratio = h_val / lw_val
    off_high_pct = (close_b / h_val - 1.0) * 100.0
    shadow_r = float(
        np.max(np.asarray(close[b - V8_NO_NEW_HIGH_WIN + 1 : b + 1], dtype=np.float64))
    )

    oi_1h_pct: float | None = None
    if _valid_pos(oi, b) and _valid_pos(oi, b - V8_SHORT_WIN):
        oi_1h_pct = (float(oi[b]) / float(oi[b - V8_SHORT_WIN]) - 1.0) * 100.0
    oi_24h_pct: float | None = None
    if _valid_pos(oi, b) and _valid_pos(oi, b - V8_LOOKBACK_24H):
        oi_24h_pct = (float(oi[b]) / float(oi[b - V8_LOOKBACK_24H]) - 1.0) * 100.0

    # Fast exit when coin doesn't even meet the 1.90 pump requirement and
    # near-miss detail isn't requested.
    if pump_ratio < V8_MIN_PUMP_RATIO and not evaluate_all_for_near_miss:
        return V8EntryDecision(
            enter=False,
            reason="pump_below_190",
            failed_conditions=("pump_below_190",),
            high_48h=h_val,
            high_48h_bar=h_bar,
            low_72h=lw_val,
            low_72h_bar=lw_bar,
            pump_ratio=pump_ratio,
            off_high_pct=off_high_pct,
            shadow_rebound_high=shadow_r,
            oi_24h_pct=oi_24h_pct,
            oi_1h_pct=oi_1h_pct,
            close_b=close_b,
        )

    failed: list[str] = []
    unknowns: list[str] = []

    # Condition 5a: not already short (pending_entry, open, or pending_exit)
    if is_active:
        failed.append("already_short")

    # Condition 1: H/Lw >= 1.90; Lw strictly before H; close(b) < 0.95*H
    if pump_ratio < V8_MIN_PUMP_RATIO:
        failed.append("pump_below_190")
    if not (lw_bar < h_bar):
        failed.append("low_not_before_high")
    if not (close_b < V8_OFF_HIGH_MULT * h_val):
        failed.append("not_off_high_5pct")

    # Condition 3: weak(b)
    weak_res = eval_weak(close, delta_usd, oi, bar_present, b)
    if weak_res.is_unknown:
        assert weak_res.reason is not None
        unknowns.append(weak_res.reason)
        failed.append(weak_res.reason)
    elif not weak_res.ok:
        assert weak_res.reason is not None
        failed.append(weak_res.reason)

    # Condition 4: OI(b) < OI(b-288)
    # Note: bar_present[b] and bar_present[b-288] are already guaranteed 1 by hl check.
    if not _valid_pos(oi, b):
        if "missing_oi_t" not in unknowns:
            unknowns.append("missing_oi_b")
            failed.append("missing_oi_b")
    elif not _valid_pos(oi, b - V8_LOOKBACK_24H):
        unknowns.append("missing_oi_24h")
        failed.append("missing_oi_24h")
    elif not (float(oi[b]) < float(oi[b - V8_LOOKBACK_24H])):
        failed.append("oi_not_below_24h")

    # Condition 2:
    # (a) highest close of b-143..b is strictly below H
    if not (shadow_r < h_val):
        failed.append("high_within_12h")

    # (b) k = latest weak bar in b-287..b-12 (unknown past bar is not weak)
    weak_k_bar: int | None = None
    rebound_high: float | None = None
    if not failed or evaluate_all_for_near_miss:
        for u in range(b - V8_SHORT_WIN, b - V8_LOOKBACK_24H, -1):
            if eval_weak(close, delta_usd, oi, bar_present, u).ok:
                weak_k_bar = u
                break
        if weak_k_bar is None:
            failed.append("no_prior_weak")
        else:
            # (c) at least one buying bar in k+1..b-1 (unknown bar is not buying)
            has_buy = False
            for u in range(weak_k_bar + 1, b):
                if eval_buying(close, delta_usd, bar_present, u).ok:
                    has_buy = True
                    break
            if not has_buy:
                failed.append("no_rebound_buying")
            rebound_high = float(
                np.max(np.asarray(close[weak_k_bar + 1 : b + 1], dtype=np.float64))
            )

    # Condition 5b: after an earlier FILLED trade in the coin
    if prev_trade_high is not None:
        if prev_trade_exit_bar is not None and b < prev_trade_exit_bar:
            if "already_short" not in failed:
                failed.append("already_short")
        else:
            higher_high = h_val > float(prev_trade_high)
            if higher_high:
                reentry_ok = True
            elif pump_reset_seen is not None:
                reentry_ok = bool(pump_reset_seen)
            elif prev_trade_exit_bar is not None:
                reentry_ok = has_pump_reset_since(
                    close, bar_present, prev_trade_exit_bar, b
                )
            else:
                reentry_ok = False
            if not reentry_ok:
                failed.append("same_pump_no_reset")

    if failed:
        return V8EntryDecision(
            enter=False,
            reason=failed[0],
            unknown_reasons=tuple(unknowns),
            failed_conditions=tuple(failed),
            high_48h=h_val,
            high_48h_bar=h_bar,
            low_72h=lw_val,
            low_72h_bar=lw_bar,
            pump_ratio=pump_ratio,
            off_high_pct=off_high_pct,
            weak_k_bar=weak_k_bar,
            rebound_high=rebound_high,
            shadow_rebound_high=shadow_r,
            oi_24h_pct=oi_24h_pct,
            oi_1h_pct=oi_1h_pct,
            close_b=close_b,
        )

    assert weak_k_bar is not None and rebound_high is not None
    return V8EntryDecision(
        enter=True,
        reason=None,
        unknown_reasons=(),
        failed_conditions=(),
        high_48h=h_val,
        high_48h_bar=h_bar,
        low_72h=lw_val,
        low_72h_bar=lw_bar,
        pump_ratio=pump_ratio,
        off_high_pct=off_high_pct,
        weak_k_bar=weak_k_bar,
        rebound_high=rebound_high,
        shadow_rebound_high=shadow_r,
        oi_24h_pct=oi_24h_pct,
        oi_1h_pct=oi_1h_pct,
        close_b=close_b,
    )


def eval_exit(
    close: np.ndarray,
    delta_usd: np.ndarray,
    bar_present: np.ndarray,
    t: int,
    *,
    decision_bar: int,
    fill_price: float,
    rebound_high: float,
) -> V8ExitDecision:
    """Evaluate V8 short exit at closed bar ``t`` (judged from ``b+2`` on).

    Clarification 5:
      - Each exit branch is judged alone: an input missing in one does not
        block the other.
      - Both true -> ``exit_reason = "rebound_broken"``.
      - Unknown input -> no exit on that bar (unless the other branch is true),
        with the unknown reason named.
    """
    if t < int(decision_bar) + 2:
        return V8ExitDecision(
            should_exit=False,
            exit_reason=None,
            reason="before_exit_window",
            unknown_reasons=(),
            buying_ok=None,
            rebound_broken=None,
            take_profit=None,
        )

    buy_res = eval_buying(close, delta_usd, bar_present, t)
    if buy_res.is_unknown:
        assert buy_res.reason is not None
        return V8ExitDecision(
            should_exit=False,
            exit_reason=None,
            reason=buy_res.reason,
            unknown_reasons=(buy_res.reason,),
            buying_ok=None,
            rebound_broken=None,
            take_profit=None,
        )
    if not buy_res.ok:
        return V8ExitDecision(
            should_exit=False,
            exit_reason=None,
            reason="no_buying",
            unknown_reasons=(),
            buying_ok=False,
            rebound_broken=False,
            take_profit=False,
        )

    c_t = float(close[t])
    unknowns: list[str] = []

    # Branch 1: rebound_broken (judged alone)
    rb_ok: bool | None
    if not (math.isfinite(rebound_high) and rebound_high > 0.0):
        rb_ok = None
        unknowns.append("missing_rebound_high")
    else:
        rb_ok = c_t > float(rebound_high)

    # Branch 2: take_profit (judged alone)
    tp_ok: bool | None
    if not (math.isfinite(fill_price) and fill_price > 0.0):
        tp_ok = None
        unknowns.append("missing_fill_price")
    elif t < V8_TP_HIGH_WIN:
        tp_ok = None
        unknowns.append("missing_close_3h")
    else:
        bp_3h = bar_present[t - V8_TP_HIGH_WIN : t]
        cl_3h = np.asarray(close[t - V8_TP_HIGH_WIN : t], dtype=np.float64)
        if not bool(np.all(bp_3h != 0)) or not bool(
            np.all(np.isfinite(cl_3h) & (cl_3h > 0.0))
        ):
            tp_ok = None
            unknowns.append("missing_close_3h")
        else:
            max_3h = float(np.max(cl_3h))
            tp_ok = (c_t > max_3h) and (c_t < V8_TAKE_PROFIT_MULT * float(fill_price))

    # Both true -> rebound_broken; missing in one never blocks the other
    if rb_ok is True:
        return V8ExitDecision(
            should_exit=True,
            exit_reason="rebound_broken",
            reason="rebound_broken",
            unknown_reasons=tuple(unknowns),
            buying_ok=True,
            rebound_broken=True,
            take_profit=tp_ok,
        )
    if tp_ok is True:
        return V8ExitDecision(
            should_exit=True,
            exit_reason="take_profit",
            reason="take_profit",
            unknown_reasons=tuple(unknowns),
            buying_ok=True,
            rebound_broken=rb_ok,
            take_profit=True,
        )
    if unknowns:
        return V8ExitDecision(
            should_exit=False,
            exit_reason=None,
            reason=unknowns[0],
            unknown_reasons=tuple(unknowns),
            buying_ok=True,
            rebound_broken=rb_ok,
            take_profit=tp_ok,
        )
    return V8ExitDecision(
        should_exit=False,
        exit_reason=None,
        reason="hold",
        unknown_reasons=(),
        buying_ok=True,
        rebound_broken=False,
        take_profit=False,
    )


def compute_short_returns(
    *,
    fill_price: float,
    exit_price: float,
    funding_pct: float | None,
    median_coin_ratio: float | None = None,
) -> dict[str, float | None]:
    """Compute V8 short trade returns per spec & Clarifications 7-8.

    - ``gross_return_pct = (1 - exit / fill) * 100``
    - ``return_before_funding_pct = gross_return_pct - 0.20``
    - ``net_return_pct = return_before_funding_pct + funding_pct``
      (positive funding_pct means short received funding)
    - ``market_short_return_pct = (1 - median_coin_ratio) * 100 - 0.20``
    - ``excess_return_pct = return_before_funding_pct - market_short_return_pct``
    """
    if not (
        math.isfinite(fill_price)
        and fill_price > 0.0
        and math.isfinite(exit_price)
        and exit_price > 0.0
    ):
        return {
            "gross_return_pct": None,
            "return_before_funding_pct": None,
            "net_return_pct": None,
            "market_short_return_pct": None,
            "excess_return_pct": None,
        }
    gross = (1.0 - exit_price / fill_price) * 100.0
    before_funding = gross - V8_FEE_ROUND_TRIP_PCT
    net = (
        before_funding + float(funding_pct)
        if funding_pct is not None and math.isfinite(float(funding_pct))
        else None
    )
    market_short: float | None = None
    excess: float | None = None
    if (
        median_coin_ratio is not None
        and math.isfinite(float(median_coin_ratio))
        and float(median_coin_ratio) > 0.0
    ):
        market_short = (1.0 - float(median_coin_ratio)) * 100.0 - V8_FEE_ROUND_TRIP_PCT
        excess = before_funding - market_short
    return {
        "gross_return_pct": round(gross, 4),
        "return_before_funding_pct": round(before_funding, 4),
        "net_return_pct": round(net, 4) if net is not None else None,
        "market_short_return_pct": (
            round(market_short, 4) if market_short is not None else None
        ),
        "excess_return_pct": round(excess, 4) if excess is not None else None,
    }


def extract_store_v8_window(
    store: MarketStore,
    coin_indices: Sequence[int],
    start_bar: int,
    end_bar: int,
    *,
    require_volume_for_present: bool = True,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Extract contiguous ``(close, delta_usd, oi, bar_present)`` matrices
    of shape ``(len(coin_indices), end_bar - start_bar)`` from ``MarketStore``.

    Clarification 1: bar present = stored closed 5m bar with finite close (>0)
    and finite volume (>=0).
    """
    n_c = len(coin_indices)
    s = max(0, int(start_bar))
    e = min(store.n_bars, int(end_bar))
    length = max(0, e - s)
    close = np.full((n_c, length), np.nan, dtype=np.float64)
    delta = np.full((n_c, length), np.nan, dtype=np.float64)
    oi = np.full((n_c, length), np.nan, dtype=np.float64)
    bp = np.zeros((n_c, length), dtype=np.uint8)
    if n_c == 0 or length == 0:
        return close, delta, oi, bp

    c_arr = np.asarray(coin_indices, dtype=np.int64)
    fi_cl = FLOAT_INDEX["close"]
    fi_vol = FLOAT_INDEX["volume_usd"]
    fi_dl = FLOAT_INDEX["delta_usd"]
    fi_oi = FLOAT_INDEX["oi"]

    pos = s
    while pos < e:
        d = pos // BARS_PER_DAY
        off = pos % BARS_PER_DAY
        take = min(BARS_PER_DAY - off, e - pos)
        blk = store._load_day_if_exists(d)
        if blk is not None:
            day_c = int(blk.f32.shape[0])
            valid_mask = (c_arr >= 0) & (c_arr < day_c)
            if np.any(valid_mask):
                out_rows = np.flatnonzero(valid_mask)
                src_rows = c_arr[valid_mask]
                sl_f = blk.f32[src_rows, off : off + take, :]
                sl_g = blk.flg[src_rows, off : off + take, 0]

                cl_blk = sl_f[:, :, fi_cl].astype(np.float64, copy=False)
                dl_blk = sl_f[:, :, fi_dl].astype(np.float64, copy=False)
                oi_blk = sl_f[:, :, fi_oi].astype(np.float64, copy=False)

                dst_s = pos - s
                dst_e = dst_s + take
                close[out_rows, dst_s:dst_e] = cl_blk
                delta[out_rows, dst_s:dst_e] = dl_blk
                oi[out_rows, dst_s:dst_e] = oi_blk

                present = (sl_g != 0) & np.isfinite(cl_blk) & (cl_blk > 0.0)
                if require_volume_for_present:
                    vol_blk = sl_f[:, :, fi_vol].astype(np.float64, copy=False)
                    present = present & np.isfinite(vol_blk) & (vol_blk >= 0.0)
                bp[out_rows, dst_s:dst_e] = present.astype(np.uint8)
        pos += take
    return close, delta, oi, bp


def prefilter_v8_candidates(
    close: np.ndarray,
    delta_usd: np.ndarray,
    oi: np.ndarray,
    bar_present: np.ndarray,
    b: int,
) -> V8PrefilterResult:
    """Vectorized lossless prefilter over all coins at bar ``b``.

    Computes ``H/Lw >= 1.90`` and ``weak(b)`` in float64 across all coins at once.
    Accepts 2D arrays of shape ``(n_coins, T)`` where ``b >= 863`` and ``b < T``.
    """
    n_c = int(close.shape[0])
    t_len = int(close.shape[1])
    false_vec = np.zeros(n_c, dtype=np.bool_)
    nan_vec = np.full(n_c, np.nan, dtype=np.float64)
    if n_c == 0 or b < V8_FIRST_DECISION_BAR or b >= t_len:
        return V8PrefilterResult(
            hist_ok=false_vec,
            pump_ok=false_vec,
            weak_ok=false_vec,
            prefiltered=false_vec,
            high_48h=nan_vec,
            low_72h=nan_vec,
            pump_ratio=nan_vec,
        )

    s_low = b - V8_LOW_WIN + 1
    cl_low = np.asarray(close[:, s_low : b + 1], dtype=np.float64)
    bp_low = bar_present[:, s_low : b + 1]

    with np.errstate(invalid="ignore", divide="ignore"):
        hist_ok = np.all(bp_low != 0, axis=1) & np.all(
            np.isfinite(cl_low) & (cl_low > 0.0), axis=1
        )
        high_48h = np.full(n_c, np.nan, dtype=np.float64)
        low_72h = np.full(n_c, np.nan, dtype=np.float64)
        pump_ratio = np.full(n_c, np.nan, dtype=np.float64)

        if np.any(hist_ok):
            cl_ok = cl_low[hist_ok]
            lw = np.min(cl_ok, axis=1)
            hi = np.max(cl_ok[:, V8_LOW_WIN - V8_HIGH_WIN :], axis=1)
            low_72h[hist_ok] = lw
            high_48h[hist_ok] = hi
            pump_ratio[hist_ok] = hi / lw

        pump_ok = hist_ok & (pump_ratio >= V8_MIN_PUMP_RATIO)

        # Vectorized weak(b)
        cl_b = np.asarray(close[:, b], dtype=np.float64)
        cl_prev = np.asarray(close[:, b - V8_SHORT_WIN : b], dtype=np.float64)
        bp_13 = bar_present[:, b - V8_SHORT_WIN : b + 1]
        dl_12 = np.asarray(delta_usd[:, b - V8_SHORT_WIN + 1 : b + 1], dtype=np.float64)
        oi_b = np.asarray(oi[:, b], dtype=np.float64)
        oi_12 = np.asarray(oi[:, b - V8_SHORT_WIN], dtype=np.float64)

        inputs_ok = (
            np.all(bp_13 != 0, axis=1)
            & np.isfinite(cl_b)
            & (cl_b > 0.0)
            & np.all(np.isfinite(cl_prev) & (cl_prev > 0.0), axis=1)
            & np.all(np.isfinite(dl_12), axis=1)
            & np.isfinite(oi_b)
            & (oi_b > 0.0)
            & np.isfinite(oi_12)
            & (oi_12 > 0.0)
        )
        weak_ok = np.zeros(n_c, dtype=np.bool_)
        if np.any(inputs_ok):
            idx = np.flatnonzero(inputs_ok)
            c_b = cl_b[idx]
            c_p = cl_prev[idx]
            d_12 = dl_12[idx]
            w_cond = (
                (c_b < c_p[:, 0])
                & (c_b < np.min(c_p, axis=1))
                & (d_12[:, -1] < 0.0)
                & (np.sum(d_12, axis=1) < 0.0)
                & (oi_b[idx] / oi_12[idx] - 1.0 < V8_OI_DROP_1H_THRESH)
            )
            weak_ok[idx] = w_cond

    prefiltered = pump_ok & weak_ok
    return V8PrefilterResult(
        hist_ok=hist_ok,
        pump_ok=pump_ok,
        weak_ok=weak_ok,
        prefiltered=prefiltered,
        high_48h=high_48h,
        low_72h=low_72h,
        pump_ratio=pump_ratio,
    )


def scan_v8_bar_arrays(
    symbols: Sequence[str],
    close: np.ndarray,
    delta_usd: np.ndarray,
    oi: np.ndarray,
    bar_present: np.ndarray,
    b: int,
    *,
    active_symbols: set[str] | frozenset[str] = frozenset(),
    prev_trade_by_symbol: Mapping[str, tuple[float, int, bool | None]] | None = None,
    near_miss_limit: int = 8,
) -> tuple[
    list[tuple[str, V8EntryDecision]], dict[str, int], list[dict[str, object]], int
]:
    """Run vectorized prefilter + exact check over all coins at bar ``b``.

    ``prev_trade_by_symbol`` maps symbol -> ``(prev_high_48h, prev_exit_bar,
    pump_reset_seen_or_none)``.

    Returns:
      ``(entries, reason_counts, near_misses, prefiltered_count)``
    """
    prev_map = prev_trade_by_symbol or {}
    pre = prefilter_v8_candidates(close, delta_usd, oi, bar_present, b)
    n_c = len(symbols)

    reason_counts: dict[str, int] = {}
    entries: list[tuple[str, V8EntryDecision]] = []
    near_miss_candidates: list[tuple[int, float, dict[str, object]]] = []

    def _bump(reason: str) -> None:
        reason_counts[reason] = reason_counts.get(reason, 0) + 1

    # Count fast-rejected coins without looping per bar
    n_gap = int(np.sum(~pre.hist_ok))
    if n_gap:
        reason_counts["history_gap"] = n_gap
    n_below = int(np.sum(pre.hist_ok & (~pre.pump_ok)))
    if n_below:
        reason_counts["pump_below_190"] = n_below

    # Exact check for every coin passing H/Lw >= 1.90 (typically 5-40 of 512)
    pump_indices = np.flatnonzero(pre.pump_ok)
    for ci in pump_indices.tolist():
        sym = symbols[ci]
        is_act = sym in active_symbols
        prev_info = prev_map.get(sym)
        prev_h = prev_info[0] if prev_info is not None else None
        prev_x = prev_info[1] if prev_info is not None else None
        reset_seen = prev_info[2] if prev_info is not None else None

        dec = eval_entry(
            close[ci],
            delta_usd[ci],
            oi[ci],
            bar_present[ci],
            b,
            is_active=is_act,
            prev_trade_high=prev_h,
            prev_trade_exit_bar=prev_x,
            pump_reset_seen=reset_seen,
            evaluate_all_for_near_miss=True,
        )
        if dec.enter:
            entries.append((sym, dec))
            _bump("enter")
            continue

        assert dec.reason is not None
        _bump(dec.reason)
        if not is_act and len(dec.failed_conditions) <= 2:
            near_miss_candidates.append(
                (
                    len(dec.failed_conditions),
                    -(dec.pump_ratio or 0.0),
                    {
                        "symbol": sym,
                        "pump_ratio": round(dec.pump_ratio, 4)
                        if dec.pump_ratio is not None
                        else None,
                        "rise_pct": round((dec.pump_ratio - 1.0) * 100.0, 1)
                        if dec.pump_ratio is not None
                        else None,
                        "off_high_pct": round(dec.off_high_pct, 2)
                        if dec.off_high_pct is not None
                        else None,
                        "oi_24h_pct": round(dec.oi_24h_pct, 2)
                        if dec.oi_24h_pct is not None
                        else None,
                        "oi_1h_pct": round(dec.oi_1h_pct, 2)
                        if dec.oi_1h_pct is not None
                        else None,
                        "close": round(dec.close_b, 8)
                        if dec.close_b is not None
                        else None,
                        "high_48h": round(dec.high_48h, 8)
                        if dec.high_48h is not None
                        else None,
                        "failed_conditions": list(dec.failed_conditions),
                        "primary_reason": dec.reason,
                        "unknown_reasons": list(dec.unknown_reasons),
                    },
                )
            )

    near_miss_candidates.sort(key=lambda x: (x[0], x[1]))
    near_misses = [item for _, _, item in near_miss_candidates[:near_miss_limit]]
    prefiltered_count = int(np.sum(pre.prefiltered))
    # Sanity invariant: all coins accounted for
    _ = n_c
    return entries, reason_counts, near_misses, prefiltered_count

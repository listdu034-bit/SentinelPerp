"""Story facts (courses, payer, handover, unwind, spot_dump) per R9 #1.

NEVER used as a buy gate or exit rule — strictly computed, persisted, and shown
as facts at every pick (1h window) and every 5-minute open-pick check (both 1h
window and since-entry window) so live records reveal which facts separate right
from wrong.

Exact parity with `/root/research/g3/match/story_count.py` plus R9 #1 neutral
funding rule: funding between 0 and 0.01% (scaled ch 10 in [0.0, 0.1001]) is
stored as ``neutral``, NEVER ``longs_pay``.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np

from backend.library_match.constants import V6_NEUTRAL_FUNDING_MAX_SCALED


def _last_finite(arr: np.ndarray) -> float:
    for i in range(arr.shape[0] - 1, -1, -1):
        v = float(arr[i])
        if math.isfinite(v):
            return v
    return math.nan


def _first_finite(arr: np.ndarray) -> float:
    for i in range(arr.shape[0]):
        v = float(arr[i])
        if math.isfinite(v):
            return v
    return math.nan


def _nanmean_last6(col: np.ndarray) -> float:
    tail = col[-6:] if col.shape[0] >= 6 else col
    vals = [float(v) for v in tail if math.isfinite(float(v))]
    return sum(vals) / len(vals) if vals else math.nan


def _diff_finite(a: float, b: float) -> float:
    if math.isfinite(a) and math.isfinite(b):
        return a - b
    return math.nan


def _compute_story_for_span(
    features: np.ndarray,
    *,
    has_spot: bool,
    start_idx: int,
    end_idx: int,
) -> dict[str, Any]:
    """Compute story facts over slice ``[start_idx, end_idx]`` inclusive.

    ``features`` has shape ``(L, 28)`` in Section 3 transformed units:
      ch 3 = close log-ret * 10, ch 4 = oi log-ret * 10, ch 9 = perp cum_delta,
      ch 10 = funding_rate * 1000 (0.01% = 0.10), ch 13 = basis_avg * 0.01,
      ch 17 = acc_ls, ch 19 = top_pos_ls, ch 21 = tacc - acc split,
      ch 22 = spot_vol, ch 25 = spot cum_delta.
    """
    n_len = features.shape[0]
    if n_len == 0 or end_idx < 0:
        return {
            "course": "C4",
            "payer": "unknown",
            "funding_state": "unknown",
            "handover": False,
            "unwind": False,
            "spot_dump": False,
        }
    end_i = min(n_len - 1, end_idx)
    start_i = max(0, min(end_i, start_idx))
    win = features[: end_i + 1]

    fund = _nanmean_last6(win[:, 10])
    bas = _nanmean_last6(win[:, 13])

    # Endpoint values (last finite in latest 7 bars, matching story_count.py)
    tail_lo = max(0, end_i - 6)
    e_end = lambda ch: _last_finite(features[tail_lo : end_i + 1, ch])  # noqa: E731

    if start_i == max(0, end_i - 12):
        # 1h window: match story_count.py e(c, -7, None) - e(c, -19, -12)
        prev_hi = max(0, end_i - 11)
        prev_lo = max(0, end_i - 18)
        e_start = lambda ch: _last_finite(features[prev_lo:prev_hi, ch])  # noqa: E731
    else:
        # Since-entry window: anchor at entry bar (or last finite up to start_i)
        anc_lo = max(0, start_i - 6)

        def e_start(ch: int) -> float:
            return _last_finite(features[anc_lo : start_i + 1, ch])

    dacc = _diff_finite(e_end(17), e_start(17))
    dtp = _diff_finite(e_end(19), e_start(19))
    dsp = _diff_finite(e_end(21), e_start(21))
    doi = _diff_finite(e_end(4), e_start(4))
    pdh = _diff_finite(e_end(9), e_start(9))
    sdh = _diff_finite(e_end(25), e_start(25))

    oi0 = e_end(4)
    px = e_end(3)
    acc24 = e_end(17)
    spot_present = bool(has_spot and np.any(np.isfinite(win[:, 22])))

    # R9 #1: funding between 0 and 0.01% (0.0 .. 0.1001 scaled) is 'neutral'
    if not math.isfinite(fund):
        funding_state = "unknown"
    elif fund < 0.0:
        funding_state = "negative"
    elif fund <= V6_NEUTRAL_FUNDING_MAX_SCALED:
        funding_state = "neutral"
    else:
        funding_state = "positive"

    shorts_pay = (math.isfinite(fund) and fund < 0.0) or (
        math.isfinite(bas) and bas < 0.0
    )
    longs_pay = (
        math.isfinite(fund)
        and fund > V6_NEUTRAL_FUNDING_MAX_SCALED
        and math.isfinite(bas)
        and bas > 0.0
    )
    if shorts_pay:
        payer = "shorts_pay"
    elif longs_pay:
        payer = "longs_pay"
    elif math.isfinite(fund) or math.isfinite(bas):
        payer = "neutral"
    else:
        payer = "unknown"

    handover = bool(
        math.isfinite(dacc) and math.isfinite(dtp) and dacc > 0.0 and dtp < 0.0
    )
    unwind = bool(math.isfinite(doi) and math.isfinite(pdh) and doi < 0.0 and pdh < 0.0)
    spot_dump = bool(
        spot_present
        and math.isfinite(sdh)
        and math.isfinite(px)
        and sdh < 0.0
        and px >= 0.0
    )

    wl = bool(math.isfinite(dtp) and math.isfinite(dsp) and dtp >= 0.0 and dsp > 0.0)
    al = bool(
        math.isfinite(dtp)
        and math.isfinite(dacc)
        and math.isfinite(dsp)
        and dtp >= 0.0
        and dacc >= 0.0
        and dsp >= 0.0
    )
    sb = bool(spot_present and math.isfinite(sdh) and sdh > 0.0)
    up = bool(math.isfinite(oi0) and math.isfinite(px) and oi0 >= 0.0 and px > 0.0)
    bad = bool(
        handover
        or (spot_dump and unwind)
        or (math.isfinite(oi0) and oi0 < 0.0)
    )

    course = "C4"
    if not bad:
        c3 = bool(
            longs_pay
            and up
            and math.isfinite(pdh)
            and pdh > 0.0
            and (wl or al)
            and not spot_dump
        )
        c2 = bool(sb and (not longs_pay or (math.isfinite(bas) and bas <= 0.0)) and up)
        c1 = bool(shorts_pay and (wl or (math.isfinite(acc24) and acc24 < 0.0)) and up)
        if c3:
            course = "C3"
        if c2:
            course = "C2"
        if c1:
            course = "C1"

    return {
        "course": course,
        "payer": payer,
        "funding_state": funding_state,
        "handover": handover,
        "unwind": unwind,
        "spot_dump": spot_dump,
        "funding_pct": round(fund * 0.1, 4) if math.isfinite(fund) else None,
        "basis_bps": round(bas * 100.0, 2) if math.isfinite(bas) else None,
    }


def compute_pick_story_facts(
    features_289: np.ndarray, *, has_spot: bool
) -> dict[str, Any]:
    """Compute 1h story facts at pick time (289-bar window ending at decision_bar)."""
    end_i = features_289.shape[0] - 1
    w1h = _compute_story_for_span(
        features_289,
        has_spot=has_spot,
        start_idx=max(0, end_i - 12),
        end_idx=end_i,
    )
    return {"window_1h": w1h}


def compute_check_story_facts(
    full_features: np.ndarray,
    *,
    entry_idx: int,
    has_spot: bool,
) -> dict[str, Any]:
    """Compute BOTH 1h and since-entry story facts on an open-pick 5m check."""
    end_i = full_features.shape[0] - 1
    w1h = _compute_story_for_span(
        full_features,
        has_spot=has_spot,
        start_idx=max(0, end_i - 12),
        end_idx=end_i,
    )
    since = _compute_story_for_span(
        full_features,
        has_spot=has_spot,
        start_idx=entry_idx,
        end_idx=end_i,
    )
    return {"window_1h": w1h, "since_entry": since}

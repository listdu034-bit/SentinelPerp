"""Unit and DB integration tests for AI cycle review (decision 63)."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from backend.analysis import service as analysis_service
from backend.binance.features import LIVE_HOURLY_START
from backend.config.settings import Settings
from backend.features.hourly import HOUR
from backend.library import cycle_analysis, cycle_review, cycles_backfill
from backend.library import cycles as cycles_mod
from backend.library.cycle_detector import DAY
from backend.library.cycle_review import (
    SYSTEM_PROMPT,
    Pivot,
    build_review_prompt,
    evaluate_cycle_with_ai,
    run_pending,
    validate_and_snap_verdict,
    zigzag,
)
from backend.library.cycles import CASE_MIN_WINDOW, case_window
from scripts import undo_cycle_review

UTC = timezone.utc


def _bar(
    start: datetime,
    offset_h: int,
    close: float,
    *,
    open_p: float | None = None,
    high: float | None = None,
    low: float | None = None,
) -> dict:
    o = close if open_p is None else open_p
    h = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    return {
        "hour": start + offset_h * HOUR,
        "open": o,
        "high": h,
        "low": lo,
        "close": close,
    }


def _wave_bars(start: datetime) -> list[dict]:
    """Deterministic hourly series with clear alternating >=7% pivots."""
    # P1 L h0 (100), P2 H h12 (160), P3 L h24 (110), P4 H h36 (140), P5 L h48 (95)
    pts = [
        (0, 100.0),
        (6, 125.0),
        (12, 160.0),
        (18, 130.0),
        (24, 110.0),
        (30, 128.0),
        (36, 140.0),
        (42, 112.0),
        (48, 95.0),
        (54, 108.0),
        (60, 105.0),
    ]
    bars: list[dict] = []
    for (h0, p0), (h1, p1) in zip(pts, pts[1:], strict=False):
        steps = h1 - h0
        for s in range(steps):
            frac = s / steps
            val = p0 + (p1 - p0) * frac
            bars.append(_bar(start, h0 + s, val))
    bars.append(_bar(start, 60, 105.0))
    return bars


def _sample_cycle(start: datetime, *, rise_pct: float = 60.0) -> dict:
    return {
        "id": 101,
        "symbol": "TEST-USDT-SWAP",
        "status": "complete",
        "start_at": start + 0 * HOUR,
        "start_price": 100.0,
        "trigger_at": start + 4 * HOUR,
        "extreme_at": start + 12 * HOUR,
        "extreme_price": 160.0,
        "top_at": start + 12 * HOUR,
        "top_price": 160.0,
        "low_at": start + 24 * HOUR,
        "low_price": 110.0,
        "end_at": start + 24 * HOUR,
        "end_reason": "round_trip",
        "rise_pct": rise_pct,
        "fall_pct": 31.25,
    }


# ---------------------------------------------------------------------------
# Pure unit tests
# ---------------------------------------------------------------------------


def test_zigzag_empty_and_intrabar_order_and_unconfirmed():
    assert zigzag([]) == []
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    # Up bar (close >= open): low before high -> L then H
    bars = [
        (t0, 100.0, 120.0, 95.0, 118.0),
        (t0 + HOUR, 118.0, 119.0, 100.0, 102.0),
    ]
    pivs = zigzag(bars, threshold=0.07)
    assert len(pivs) >= 2
    assert pivs[0].kind == "L"
    assert pivs[0].price == pytest.approx(95.0)
    assert pivs[1].kind == "H"
    assert pivs[1].price == pytest.approx(120.0)
    assert pivs[-1].unconfirmed is True


def test_build_review_prompt_causal_cutoff_neighbours_and_crash_wick_rule():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bars = _wave_bars(t0)
    cyc = _sample_cycle(t0)
    nb = {
        "id": 102,
        "symbol": "TEST-USDT-SWAP",
        "status": "rejected",
        "start_at": t0 + 24 * HOUR,
        "start_price": 110.0,
        "extreme_at": t0 + 36 * HOUR,
        "extreme_price": 140.0,
        "top_at": t0 + 36 * HOUR,
        "top_price": 140.0,
        "low_at": t0 + 48 * HOUR,
        "low_price": 95.0,
        "end_at": t0 + 48 * HOUR,
    }
    cutoff = t0 + 36 * HOUR
    prompt, pivots, kept_bars = build_review_prompt(cyc, bars, [nb], now=cutoff)
    assert all(b[0] <= cutoff for b in kept_bars)
    assert kept_bars[-1][0] == cutoff
    assert "同币种相邻周期" in prompt
    assert "[rejected]" in prompt
    assert "暴跌插针" in SYSTEM_PROMPT
    assert "48 小时" in SYSTEM_PROMPT
    assert "7 天" in SYSTEM_PROMPT
    assert "7 日收盘新高" in SYSTEM_PROMPT
    assert "rebound" in SYSTEM_PROMPT
    assert "起涨前 8–30 天" in SYSTEM_PROMPT
    assert "merge_next" in SYSTEM_PROMPT
    assert cycle_review.PROMPT_VERSION == "cycle-review-v7"
    assert len(pivots) >= 3

    # Prompt v3 wick markers on both L and H wick pivots, including the 1.05x
    # boundary band (body_lo=105.1, low=100.0 -> 105.1 > 100.0 * 1.05) aligned
    # with _is_lower_wick / _is_upper_wick.
    wick_bars = [
        _bar(t0, 0, 105.1, open_p=105.2, high=106.0, low=100.0),  # 1.051x L wick
        _bar(t0, 6, 120.0, open_p=118.0, high=145.0, low=117.0),  # H wick (> 120*1.05)
        _bar(t0, 12, 102.0, open_p=103.0, high=104.0, low=101.0),
    ]
    w_prompt, _, _ = build_review_prompt(cyc, wick_bars, [], now=t0 + 20 * HOUR)
    assert "(插针，该小时收在 105.1)" in w_prompt
    assert "(插针，该小时收在 120)" in w_prompt


def test_validate_and_snap_same_hour_start_top_and_pivot_order():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bars = [
        (t0, 100.0, 140.0, 95.0, 138.0),
        (t0 + HOUR, 138.0, 139.0, 100.0, 102.0),
        (t0 + 2 * HOUR, 102.0, 105.0, 90.0, 92.0),
    ]
    pivs = [
        Pivot("L", t0, 95.0),
        Pivot("H", t0, 140.0),  # same hour as start!
        Pivot("L", t0 + 2 * HOUR, 90.0),
    ]
    cyc = _sample_cycle(t0)
    res = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "x",
        },
        pivs,
        bars,
    )
    assert res.valid is False
    assert res.verdict == "invalid"
    assert res.validation_error == "pivot_order_invalid"

    # Wrong pivot kinds (H as start)
    pivs_bad = [
        Pivot("H", t0, 140.0),
        Pivot("H", t0 + HOUR, 150.0),
        Pivot("L", t0 + 2 * HOUR, 90.0),
    ]
    res_kind = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "x",
        },
        pivs_bad,
        bars,
    )
    assert res_kind.valid is False
    assert res_kind.validation_error == "wrong_pivot_kinds"


def test_validate_and_snap_crash_wick_higher_high_and_bounds():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    # Hidden crash wick at h6 (low=80) between start (h0, 100) and top (h12, 160),
    # and a higher high at h30 (high=180) between top (h12, 160) and end (h48, 95).
    raw_bars = _wave_bars(t0)
    bar_tuples = [
        (b["hour"], b["open"], b["high"], b["low"], b["close"]) for b in raw_bars
    ]
    pivs = zigzag(bar_tuples)
    cyc = _sample_cycle(t0)

    # 1) Non-wick undercut before top -> start_undercut_before_top;
    #    pure lower-wick bar before top is IGNORED by start_undercut_before_top.
    real_undercut_bars = [
        (h, 82.0, 84.0, 80.0, 81.0) if h == t0 + 6 * HOUR else (h, o, hi, lo, c)
        for h, o, hi, lo, c in bar_tuples
    ]
    res_undercut = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P5",
            "reason": "x",
        },
        pivs,
        real_undercut_bars,
    )
    assert res_undercut.valid is False
    assert res_undercut.validation_error == "start_undercut_before_top"

    lower_wick_mid_bars = [
        (h, o, hi, 80.0 if h == t0 + 6 * HOUR else lo, c)
        for h, o, hi, lo, c in bar_tuples
    ]
    res_wick_ignored = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P5",
            "reason": "x",
        },
        pivs,
        lower_wick_mid_bars,
    )
    assert res_wick_ignored.valid is True
    assert res_wick_ignored.verdict == "adjust"

    # 2) Non-wick higher high inside [start, end] > snapped_top * 1.005
    spike_bars = [
        (h, 176.0, 180.0, 174.0, 178.0) if h == t0 + 30 * HOUR else (h, o, hi, lo, c)
        for h, o, hi, lo, c in bar_tuples
    ]
    res_spike = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P5",
            "reason": "x",
        },
        pivs,
        spike_bars,
    )
    assert res_spike.valid is False
    assert res_spike.validation_error == "top_exceeded_in_span"

    # 3) Rise < 20% -> rise_below_20pct
    small_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 6 * HOUR, 105.0, 115.0, 105.0, 114.0),
        (t0 + 12 * HOUR, 102.0, 103.0, 100.0, 100.5),
    ]
    small_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 6 * HOUR, 115.0),
        Pivot("L", t0 + 12 * HOUR, 100.0),
    ]
    res_small = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "top",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "x",
        },
        small_pivs,
        small_bars,
    )
    assert res_small.valid is False
    assert res_small.validation_error == "rise_below_20pct"

    # 4) Fall < 50% of rise -> fall_below_half_rise
    shallow_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 6 * HOUR, 150.0, 160.0, 150.0, 158.0),
        (t0 + 12 * HOUR, 145.0, 146.0, 140.0, 141.0),
    ]
    shallow_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 6 * HOUR, 160.0),
        Pivot("L", t0 + 12 * HOUR, 140.0),
    ]
    res_shallow = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "x",
        },
        shallow_pivs,
        shallow_bars,
    )
    assert res_shallow.valid is False
    assert res_shallow.validation_error == "fall_below_half_rise"

    # 5) End > top + 30d -> end_exceeds_30d (detector end already 28d after top)
    far_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 6 * HOUR, 150.0, 160.0, 150.0, 158.0),
        (t0 + 32 * DAY, 100.0, 101.0, 95.0, 96.0),
    ]
    far_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 6 * HOUR, 160.0),
        Pivot("L", t0 + 32 * DAY, 95.0),
    ]
    far_cyc = {**cyc, "end_at": t0 + 28 * DAY}
    res_far = validate_and_snap_verdict(
        far_cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "x",
        },
        far_pivs,
        far_bars,
    )
    assert res_far.valid is False
    assert res_far.validation_error == "end_exceeds_30d"


def test_validate_addendum_v3_hard_limits_wicks_and_closes():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    cyc = _sample_cycle(t0)

    # 1) start moved > 48h earlier -> start_moved_too_early
    early_bars = [
        (t0 - 60 * HOUR, 80.0, 81.0, 80.0, 80.5),
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (t0 + 24 * HOUR, 108.0, 110.0, 106.0, 107.0),
    ]
    early_pivs = [
        Pivot("L", t0 - 60 * HOUR, 80.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 24 * HOUR, 106.0),
    ]
    res_early = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "too early",
        },
        early_pivs,
        early_bars,
    )
    assert res_early.valid is False
    assert res_early.validation_error == "start_moved_too_early"

    # 2) end moved > 7d later -> end_moved_too_late
    late_end = t0 + 24 * HOUR + 8 * DAY
    late_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (late_end, 96.0, 98.0, 95.0, 96.0),
    ]
    late_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", late_end, 95.0),
    ]
    res_late = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "too late",
        },
        late_pivs,
        late_bars,
    )
    assert res_late.valid is False
    assert res_late.validation_error == "end_moved_too_late"

    # 3) start on a lower-wick bar (min(o, c) > low * 1.05) -> start_is_wick_bar
    sw_bars = [
        (t0 - 12 * HOUR, 100.0, 101.0, 88.0, 99.0),  # 99 > 88*1.05=92.4 -> wick!
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (t0 + 24 * HOUR, 108.0, 110.0, 106.0, 107.0),
    ]
    sw_pivs = [
        Pivot("L", t0 - 12 * HOUR, 88.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 24 * HOUR, 106.0),
    ]
    res_sw = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "wick start",
        },
        sw_pivs,
        sw_bars,
    )
    assert res_sw.valid is False
    assert res_sw.validation_error == "start_is_wick_bar"

    # 4) end on a lower-wick bar -> end_is_wick_bar
    ew_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (t0 + 36 * HOUR, 105.0, 106.0, 90.0, 104.0),  # 104 > 90*1.05=94.5 -> wick!
    ]
    ew_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 36 * HOUR, 90.0),
    ]
    res_ew = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "wick end",
        },
        ew_pivs,
        ew_bars,
    )
    assert res_ew.valid is False
    assert res_ew.validation_error == "end_is_wick_bar"

    # 5) top moved OFF an upper-wick bar (195) to a non-wick high (145) -> ALLOWED!
    #    (changes top price and rise %, without failing top_exceeded_in_span)
    top_off_bars = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 6 * HOUR, 142.0, 145.0, 140.0, 144.0),  # clean non-wick high
        (
            t0 + 12 * HOUR,
            136.0,
            195.0,
            134.0,
            138.0,
        ),  # upper wick spike (195 > 138*1.05)
        (t0 + 24 * HOUR, 108.0, 110.0, 106.0, 107.0),
    ]
    top_off_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 6 * HOUR, 145.0),
        Pivot("L", t0 + 24 * HOUR, 106.0),
    ]
    cyc_wick_top = {**cyc, "extreme_price": 195.0, "top_price": 195.0, "rise_pct": 95.0}
    res_top_off = validate_and_snap_verdict(
        cyc_wick_top,
        {
            "verdict": "adjust",
            "error": "top",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "top moved off wick",
        },
        top_off_pivs,
        top_off_bars,
    )
    assert res_top_off.valid is True
    assert res_top_off.verdict == "adjust"
    assert res_top_off.new_bounds is not None
    assert res_top_off.new_bounds["extreme_price"] == pytest.approx(145.0)
    assert res_top_off.new_bounds["move_pct"] == pytest.approx(0.45)

    # 6) Upper-wick-only pump (OG #508): closes stay flat -> rise < 20% on closes
    og_bars = [
        (t0, 1.35, 1.36, 1.34, 1.35),
        (t0 + 1 * HOUR, 1.35, 1.71, 1.34, 1.37),  # wick to 1.71, close 1.37 (+1.5%)
        (t0 + 6 * HOUR, 1.36, 1.37, 1.34, 1.35),
    ]
    og_pivs = [
        Pivot("L", t0, 1.34),
        Pivot("H", t0 + 1 * HOUR, 1.71),
        Pivot("L", t0 + 6 * HOUR, 1.34),
    ]
    res_og = validate_and_snap_verdict(
        {
            **cyc,
            "start_price": 1.34,
            "extreme_at": t0 + 1 * HOUR,
            "extreme_price": 1.71,
            "top_at": t0 + 1 * HOUR,
            "top_price": 1.71,
            "end_at": t0 + 6 * HOUR,
            "low_at": t0 + 6 * HOUR,
            "low_price": 1.34,
        },
        {
            "verdict": "adjust",
            "error": "top",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "wick cycle",
        },
        og_pivs,
        og_bars,
    )
    assert res_og.valid is False
    assert res_og.validation_error == "rise_below_20pct_on_closes"

    # 7) Shallow close drop (<50% giveback on closes) -> fall_below_half_rise_on_closes
    cf_bars = [
        (t0, 100.0, 101.0, 100.0, 100.0),
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 160.0),
        # Low=130 gives 50% low retrace, non-wick (open=136 <= 130*1.05=136.5),
        # but close=142 only gives back 18/60=30% < 50% on closes.
        (t0 + 36 * HOUR, 136.0, 145.0, 130.0, 142.0),
    ]
    cf_pivs = [
        Pivot("L", t0, 100.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 36 * HOUR, 130.0),
    ]
    res_cf = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "end",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "shallow close drop",
        },
        cf_pivs,
        cf_bars,
    )
    assert res_cf.valid is False
    assert res_cf.validation_error == "fall_below_half_rise_on_closes"


def test_validate_and_snap_overlap_rules():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bar_tuples = [
        (b["hour"], b["open"], b["high"], b["low"], b["close"]) for b in _wave_bars(t0)
    ]
    pivs = zigzag(bar_tuples)
    cyc = _sample_cycle(t0)
    raw_ext = {
        "verdict": "adjust",
        "error": "end",
        "start": "P1",
        "top": "P2",
        "end": "P5",
        "reason": "extend end across bounce",
    }

    # Overlapping later cycle with higher top -> forbidden
    nb_higher = {
        "id": 202,
        "status": "complete",
        "start_at": t0 + 24 * HOUR,
        "end_at": t0 + 48 * HOUR,
        "top_price": 200.0,
    }
    res_hi = validate_and_snap_verdict(cyc, raw_ext, pivs, bar_tuples, [nb_higher])
    assert res_hi.valid is False
    assert res_hi.validation_error == "overlap_later_higher_top"

    # Overlapping non-rejected lower-top cycle -> forbidden until rejected
    nb_active = {
        "id": 203,
        "status": "complete",
        "start_at": t0 + 24 * HOUR,
        "end_at": t0 + 48 * HOUR,
        "top_price": 140.0,
    }
    res_act = validate_and_snap_verdict(cyc, raw_ext, pivs, bar_tuples, [nb_active])
    assert res_act.valid is False
    assert res_act.validation_error == "overlap_non_rejected_cycle"

    # Overlapping rejected cycle -> ALLOWED!
    nb_rej = {**nb_active, "status": "rejected"}
    res_ok = validate_and_snap_verdict(cyc, raw_ext, pivs, bar_tuples, [nb_rej])
    assert res_ok.valid is True
    assert res_ok.verdict == "adjust"
    assert res_ok.new_bounds is not None
    assert res_ok.new_bounds["end_at"] == (t0 + 48 * HOUR).isoformat()
    assert res_ok.new_bounds["low_price"] == pytest.approx(95.0)


def test_validate_and_snap_materiality_downgrade():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bar_tuples = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 3 * HOUR, 98.0, 99.0, 97.0, 98.5),  # 3h shift, 3% price diff
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (t0 + 24 * HOUR, 112.0, 113.0, 110.0, 111.0),
    ]
    pivs = [
        Pivot("L", t0 + 3 * HOUR, 97.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 24 * HOUR, 110.0),
    ]
    cyc = _sample_cycle(t0)
    # Within <=4h and <=5% -> downgraded to keep
    res_minor = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "minor",
        },
        pivs,
        bar_tuples,
    )
    assert res_minor.valid is True
    assert res_minor.verdict == "keep"
    assert res_minor.downgraded_immaterial is True

    # >5% price diff (94 vs 100 = 6%) -> stays adjust
    bar_tuples_mat = [
        (t0, 100.0, 101.0, 100.0, 100.5),
        (t0 + 3 * HOUR, 95.0, 96.0, 94.0, 95.0),
        (t0 + 12 * HOUR, 155.0, 160.0, 155.0, 158.0),
        (t0 + 24 * HOUR, 112.0, 113.0, 110.0, 111.0),
    ]
    pivs_mat = [
        Pivot("L", t0 + 3 * HOUR, 94.0),
        Pivot("H", t0 + 12 * HOUR, 160.0),
        Pivot("L", t0 + 24 * HOUR, 110.0),
    ]
    res_mat = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "material",
        },
        pivs_mat,
        bar_tuples_mat,
    )
    assert res_mat.valid is True
    assert res_mat.verdict == "adjust"
    assert res_mat.downgraded_immaterial is False


async def test_evaluate_cycle_retry_on_invalid_and_high_risk_tiebreaker():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bars = _wave_bars(t0)
    now = t0 + 100 * HOUR

    # 1) Invalid -> retries once -> 2nd invalid records invalid
    calls = 0

    async def always_invalid(cfg, prompt, timeout):
        nonlocal calls
        calls += 1
        return {"verdict": "bogus"}

    res_inv, meta_inv = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=35.0), bars, [], None, always_invalid, now=now
    )
    assert calls == 2
    assert res_inv.valid is False
    assert res_inv.verdict == "invalid"
    assert meta_inv["retried_invalid"] is True

    # 2) Non-high-risk reject (rise_pct < 50%) -> 1 call only
    calls = 0

    async def small_reject(cfg, prompt, timeout):
        nonlocal calls
        calls += 1
        return {
            "verdict": "reject",
            "error": "bounce",
            "start": "",
            "top": "",
            "end": "",
            "reason": "bounce",
        }

    res_rej, _ = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=35.0), bars, [], None, small_reject, now=now
    )
    assert calls == 1
    assert res_rej.verdict == "reject"

    # High-risk reject (rise_pct >= 50%) -> tie-breaker disagrees -> kept
    responses = iter(
        [
            {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "r1",
            },
            {
                "verdict": "keep",
                "error": "none",
                "start": "P1",
                "top": "P2",
                "end": "P3",
                "reason": "r2",
            },
        ]
    )
    calls = 0

    async def disagree_reject(cfg, prompt, timeout):
        nonlocal calls
        calls += 1
        return next(responses)

    res_dis, meta_dis = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=60.0), bars, [], None, disagree_reject, now=now
    )
    assert calls == 2
    assert res_dis.verdict == "keep"
    assert meta_dis["tiebreaker_disagreed"] is True

    # 4) High-risk start pullback > 24h -> tie-breaker agrees -> adjust applied
    # Build bars starting 36h before cycle.start_at
    cyc_late = _sample_cycle(t0, rise_pct=35.0)
    cyc_late["start_at"] = t0 + 30 * HOUR
    cyc_late["start_price"] = 115.0
    cyc_late["extreme_at"] = t0 + 36 * HOUR
    cyc_late["extreme_price"] = 140.0
    cyc_late["top_at"] = t0 + 36 * HOUR
    cyc_late["top_price"] = 140.0
    cyc_late["low_at"] = t0 + 48 * HOUR
    cyc_late["low_price"] = 95.0
    cyc_late["end_at"] = t0 + 48 * HOUR
    # Bars where P1 (h0, 100) -> P2 (h36, 160) -> P3 (h48, 95)
    pull_bars = [
        _bar(t0, 0, 100.0),
        _bar(t0, 12, 105.0),
        _bar(t0, 24, 110.0),
        _bar(t0, 30, 115.0),
        _bar(t0, 36, 160.0),
        _bar(t0, 48, 95.0),
    ]
    calls = 0

    async def agree_pullback(cfg, prompt, timeout):
        nonlocal calls
        calls += 1
        return {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "true base earlier",
        }

    res_pull, meta_pull = await evaluate_cycle_with_ai(
        cyc_late, pull_bars, [], None, agree_pullback, now=now
    )
    assert calls == 2
    assert res_pull.verdict == "adjust"
    assert meta_pull["tiebreaker_agreed"] is True

    # 5) Transient AI exception (timeout / 5xx / network) -> verdict='error'
    #    (not permanent 'invalid'), 1 call without immediate retry
    calls = 0

    async def timeout_provider(cfg, prompt, timeout):
        nonlocal calls
        calls += 1
        raise TimeoutError("deepseek 504 timeout")

    res_err, meta_err = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=35.0), bars, [], None, timeout_provider, now=now
    )
    assert calls == 1
    assert res_err.valid is False
    assert res_err.verdict == "error"
    assert meta_err["call_error"] is True

    # 6) Tie-breaker transient exception -> verdict='error' (not silent 'keep')
    tb_responses = iter(
        [
            {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "r1",
            }
        ]
    )

    async def tb_error_provider(cfg, prompt, timeout):
        try:
            return next(tb_responses)
        except StopIteration:
            raise ConnectionError("network drop on tie-breaker") from None

    res_tb_err, meta_tb_err = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=60.0), bars, [], None, tb_error_provider, now=now
    )
    assert res_tb_err.valid is False
    assert res_tb_err.verdict == "error"
    assert meta_tb_err["call_error"] is True


async def test_baseline_rule_check_rejects_og_wick_and_towns_close_failures():
    """Fix 2 items 1-2: OG wick and TOWNS close failures become reject rule_fail."""
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now = t0 + 100 * HOUR

    # 1) OG #508-like one-hour wick: start 1.334 is a lower wick (body ~1.45),
    #    close rise is ~9% (<20%), AI adjust moves start >48h earlier -> invalid ->
    #    baseline rule check rejects with error='rule_fail' and keeps AI raw.
    og_bars = [
        _bar(t0, -60, 1.20),
        _bar(t0, -1, 1.45),
        _bar(t0, 0, 1.58, open_p=1.45, high=1.707, low=1.334),  # lower wick, +9% close
        _bar(t0, 6, 1.44),
    ]
    og_cycle = {
        "id": 508,
        "symbol": "OG-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.334,
        "trigger_at": t0,
        "extreme_at": t0,
        "extreme_price": 1.707,
        "top_at": t0,
        "top_price": 1.707,
        "low_at": t0 + 6 * HOUR,
        "low_price": 1.44,
        "end_at": t0 + 6 * HOUR,
        "rise_pct": 28.0,
        "fall_pct": 15.6,
    }

    async def og_ai(cfg, prompt, timeout):
        return {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "往前找更早起点",
        }

    res_og, meta_og = await evaluate_cycle_with_ai(
        og_cycle, og_bars, [], None, og_ai, now=now
    )
    assert res_og.valid is True
    assert res_og.verdict == "reject"
    assert res_og.error == "rule_fail"
    assert "起涨点是插针" in res_og.reason
    assert "9%" in res_og.reason
    assert meta_og["original_verdict"] == "invalid"
    assert len(meta_og["calls"]) == 2

    # 2) TOWNS #472-like close failure: AI returns keep (or invalid), but detector
    #    bounds only rise 12% on closes (<20%) -> reject rule_fail.
    towns_bars = [
        _bar(t0, 0, 100.0, open_p=100.0, high=101.0, low=99.0),
        _bar(
            t0, 6, 112.0, open_p=108.0, high=135.0, low=107.0
        ),  # wick high, +12% close
        _bar(t0, 12, 100.0, open_p=101.0, high=102.0, low=99.0),
    ]
    towns_cycle = {
        "id": 472,
        "symbol": "TOWNS-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 99.0,
        "trigger_at": t0 + 2 * HOUR,
        "extreme_at": t0 + 6 * HOUR,
        "extreme_price": 135.0,
        "top_at": t0 + 6 * HOUR,
        "top_price": 135.0,
        "low_at": t0 + 12 * HOUR,
        "low_price": 99.0,
        "end_at": t0 + 12 * HOUR,
        "rise_pct": 36.4,
        "fall_pct": 26.7,
    }

    async def keep_ai(cfg, prompt, timeout):
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "ok",
        }

    res_towns, meta_towns = await evaluate_cycle_with_ai(
        towns_cycle, towns_bars, [], None, keep_ai, now=now
    )
    assert res_towns.valid is True
    assert res_towns.verdict == "reject"
    assert res_towns.error == "rule_fail"
    assert "12%" in res_towns.reason
    assert meta_towns["original_verdict"] == "keep"

    # 3) Shallow close fall (<50% giveback on closes) on keep -> reject rule_fail
    shallow_bars = [
        _bar(t0, 0, 100.0),
        _bar(t0, 6, 150.0),
        _bar(t0, 12, 140.0, open_p=138.0, high=145.0, low=110.0),  # close gives 20%
    ]
    shallow_cycle = {
        **towns_cycle,
        "id": 473,
        "extreme_price": 150.0,
        "top_price": 150.0,
        "low_price": 110.0,
    }
    res_shallow, _ = await evaluate_cycle_with_ai(
        shallow_cycle, shallow_bars, [], None, keep_ai, now=now
    )
    assert res_shallow.valid is True
    assert res_shallow.verdict == "reject"
    assert res_shallow.error == "rule_fail"
    assert "回吐不足一半" in res_shallow.reason


async def test_rebound_rule_rejects_crash_rebound_allows_new_high_and_new_listing():
    """Deterministic 7d rebound rule: reject crash rebound, keep new high & new coin."""
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now = t0 + 100 * HOUR

    async def keep_ai(cfg, prompt, timeout):
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "ok",
        }

    # 1) C (#400)-like crash rebound: prior 7d high close 0.058 at -140h (6d before
    #    start, outside old 5d pad), crash to 0.040, rebound top close 0.0519 <= 0.058,
    #    fall to 0.042. Close rise (+29.8%) and fall giveback (83%) both pass, so ONLY
    #    the 7d rebound rule rejects it.
    prior_168h = [
        _bar(t0, h, 0.058 if h == -140 else (0.044 if h == -1 else 0.050))
        for h in range(-168, 0)
    ]
    c_bars = [
        *prior_168h,
        _bar(t0, 0, 0.040),
        _bar(t0, 6, 0.043),
        _bar(t0, 12, 0.0519),
        _bar(t0, 24, 0.042),
        _bar(t0, 36, 0.043),
    ]
    c_cycle = {
        "id": 400,
        "symbol": "C-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 0.040,
        "trigger_at": t0 + 6 * HOUR,
        "extreme_at": t0 + 12 * HOUR,
        "extreme_price": 0.0519,
        "top_at": t0 + 12 * HOUR,
        "top_price": 0.0519,
        "low_at": t0 + 24 * HOUR,
        "low_price": 0.042,
        "end_at": t0 + 24 * HOUR,
        "rise_pct": 29.75,
        "fall_pct": 19.08,
    }

    res_keep, meta_keep = await evaluate_cycle_with_ai(
        c_cycle, c_bars, [], None, keep_ai, now=now
    )
    assert res_keep.valid is True
    assert res_keep.verdict == "reject"
    assert res_keep.error == "rebound"
    assert "0.0519" in res_keep.reason
    assert "0.058" in res_keep.reason
    assert meta_keep["original_verdict"] == "keep"
    assert meta_keep["baseline_rule_fail"]["rebound_failed"] is True

    # Also rejected in validate_and_snap_verdict when AI tries to adjust start to
    # the crash low (0.040 at t0) from detector start at t0 + 6h (0.043).
    c_cycle_shifted = {
        **c_cycle,
        "start_at": t0 + 6 * HOUR,
        "start_price": 0.043,
    }
    _, c_pivots, c_tuples = build_review_prompt(c_cycle_shifted, c_bars, [], now=now)
    piv_s = next(
        f"P{i}" for i, p in enumerate(c_pivots, 1) if p.kind == "L" and p.time == t0
    )
    piv_t = next(
        f"P{i}"
        for i, p in enumerate(c_pivots, 1)
        if p.kind == "H" and p.time == t0 + 12 * HOUR
    )
    piv_e = next(
        f"P{i}"
        for i, p in enumerate(c_pivots, 1)
        if p.kind == "L" and p.time == t0 + 24 * HOUR
    )
    val_adj = validate_and_snap_verdict(
        c_cycle_shifted,
        {
            "verdict": "adjust",
            "error": "start",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "移到暴跌低点",
        },
        c_pivots,
        c_tuples,
        now=now,
    )
    assert val_adj.valid is False
    assert val_adj.verdict == "invalid"
    assert val_adj.error == "rebound"
    assert val_adj.validation_error == "rebound_below_prior_7d_high"
    assert "0.0519" in val_adj.reason
    assert "0.058" in val_adj.reason

    async def adjust_ai(cfg, prompt, timeout):
        return {
            "verdict": "adjust",
            "error": "start",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "移到暴跌低点",
        }

    res_adj, meta_adj = await evaluate_cycle_with_ai(
        c_cycle_shifted, c_bars, [], None, adjust_ai, now=now
    )
    assert res_adj.valid is True
    assert res_adj.verdict == "reject"
    assert res_adj.error == "rebound"
    assert meta_adj["original_verdict"] == "invalid"

    # 2) Real pump making a new 7d high (0.066 > 0.058) is kept.
    pump_bars = [
        *prior_168h,
        _bar(t0, 0, 0.040),
        _bar(t0, 12, 0.066),
        _bar(t0, 24, 0.046),
        _bar(t0, 36, 0.047),
    ]
    pump_cycle = {
        **c_cycle,
        "id": 401,
        "extreme_price": 0.066,
        "top_price": 0.066,
        "low_price": 0.046,
    }
    res_pump, _ = await evaluate_cycle_with_ai(
        pump_cycle, pump_bars, [], None, keep_ai, now=now
    )
    assert res_pump.valid is True
    assert res_pump.verdict == "keep"
    assert res_pump.error == "none"

    # 3) New listing with < 72h prior bars is exempt (71h kept; 72h enforced).
    new_bars_71 = [
        *(_bar(t0, h, 0.080) for h in range(-71, 0)),
        _bar(t0, 0, 0.040),
        _bar(t0, 12, 0.0519),
        _bar(t0, 24, 0.042),
        _bar(t0, 36, 0.043),
    ]
    res_new, _ = await evaluate_cycle_with_ai(
        c_cycle, new_bars_71, [], None, keep_ai, now=now
    )
    assert res_new.valid is True
    assert res_new.verdict == "keep"

    bars_72 = [_bar(t0, -72, 0.080), *new_bars_71]
    res_72, _ = await evaluate_cycle_with_ai(
        c_cycle, bars_72, [], None, keep_ai, now=now
    )
    assert res_72.valid is True
    assert res_72.verdict == "reject"
    assert res_72.error == "rebound"


async def test_rate_limit_429_backoff_and_exhaustion():
    """429 retries with jittered 20/40/80s backoff; error only when exhausted."""

    class Mock429Error(Exception):
        status_code = 429

    assert cycle_review._is_rate_limit_error(Mock429Error("rate limit")) is True
    assert (
        cycle_review._is_rate_limit_error(
            RuntimeError(
                "Too many requests. Your current concurrency is 8, "
                "which exceeds your concurrency limit of 6"
            )
        )
        is True
    )
    assert cycle_review._is_rate_limit_error(TimeoutError("read timed out")) is False

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bars = _wave_bars(t0)
    now = t0 + 100 * HOUR

    # 1) Recovers on 3rd attempt after two 429s -> verdict='keep', NOT 'error'
    sleeps: list[float] = []
    rl_hits: list[BaseException] = []
    attempts = 0

    async def fake_sleep(delay: float):
        sleeps.append(delay)

    async def recover_after_two_429s(cfg, prompt, timeout):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise Mock429Error("429 Too many requests")
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "ok",
        }

    res_ok, meta_ok = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=35.0),
        bars,
        [],
        None,
        recover_after_two_429s,
        now=now,
        on_rate_limit=rl_hits.append,
        sleep=fake_sleep,
    )
    assert res_ok.valid is True
    assert res_ok.verdict == "keep"
    assert attempts == 3
    assert len(rl_hits) == 2
    assert len(sleeps) == 2
    assert 20.0 * 0.85 <= sleeps[0] <= 20.0 * 1.15
    assert 40.0 * 0.85 <= sleeps[1] <= 40.0 * 1.15
    assert meta_ok["calls"][0]["rate_limit_retries"] == 2

    # 2) Exhausts all 3 backoff retries (20s, 40s, 80s <= 180s total) -> verdict='error'
    sleeps.clear()
    rl_hits.clear()
    attempts = 0

    async def always_429(cfg, prompt, timeout):
        nonlocal attempts
        attempts += 1
        raise Mock429Error(
            "Too many requests. Your current concurrency is 10, "
            "which exceeds your concurrency limit of 5"
        )

    res_err, meta_err = await evaluate_cycle_with_ai(
        _sample_cycle(t0, rise_pct=35.0),
        bars,
        [],
        None,
        always_429,
        now=now,
        on_rate_limit=rl_hits.append,
        sleep=fake_sleep,
    )
    assert res_err.valid is False
    assert res_err.verdict == "error"
    assert attempts == 4
    assert len(sleeps) == 3
    assert sum(sleeps) <= cycle_review.RATE_LIMIT_MAX_BACKOFF_SECONDS + 1e-6
    assert 80.0 * 0.85 <= sleeps[2] <= 80.0 * 1.15
    assert meta_err["calls"][0]["rate_limit_retries"] == 3


def test_adaptive_concurrency_halves_min_two_and_grows_slowly():
    ctrl = cycle_review._AdaptiveConcurrency(
        12, min_slots=2, reduce_cooldown=5.0, grow_every=3
    )
    assert ctrl.current == 12

    # Burst of 429s at t=10 halves once (12 -> 6); duplicate at t=11 is debounced
    assert ctrl.on_rate_limit(10.0) == 6
    assert ctrl.on_rate_limit(11.0) == 6
    # After cooldown, halves again: 6 -> 3 -> 2 -> stays at floor 2
    assert ctrl.on_rate_limit(16.0) == 3
    assert ctrl.on_rate_limit(22.0) == 2
    assert ctrl.on_rate_limit(30.0) == 2

    # Slowly grows back +1 after every 3 consecutive clean successes
    assert ctrl.on_success() == 2
    assert ctrl.on_success() == 2
    assert ctrl.on_success() == 3
    assert ctrl.on_success() == 3
    assert ctrl.on_success() == 3
    assert ctrl.on_success() == 4
    # A new 429 resets streak and halves again
    assert ctrl.on_rate_limit(40.0) == 2
    assert ctrl.success_streak == 0

    # Single-slot caller keeps floor 1
    single = cycle_review._AdaptiveConcurrency(1, min_slots=2)
    assert single.on_rate_limit(0.0) == 1


async def test_run_pending_no_ai_key_is_noop():
    class ExplodingDB:
        async def fetchval(self, *args, **kwargs):
            raise AssertionError("DB must not be touched when AI key is absent")

    settings = Settings(
        _env_file=None,
        venue="binance",
        ai_settings_dir="/nonexistent-ai-settings",
    )
    assert settings.ai_config() is None
    res = await run_pending(ExplodingDB(), settings)
    assert res["processed"] == 0
    assert res["skipped"] == "no_ai_key"


def test_cli_arguments_review_and_undo():
    assert cycle_review.DEFAULT_CONCURRENCY == 4
    assert cycle_review.MAX_CONCURRENCY == 12
    rev_args = cycle_review.arguments(
        ["--backlog", "--dry-run", "--limit", "5", "--concurrency", "12"]
    )
    assert rev_args.backlog is True
    assert rev_args.recheck is False
    assert rev_args.export is None
    assert rev_args.apply_responses is False
    assert rev_args.dry_run is True
    assert rev_args.limit == 5
    assert rev_args.concurrency == 12

    recheck_args = cycle_review.arguments(["--recheck", "--dry-run"])
    assert recheck_args.recheck is True
    assert recheck_args.dry_run is True

    export_args = cycle_review.arguments(["--export", "3"])
    assert export_args.export == 3
    assert export_args.apply_responses is False

    apply_args = cycle_review.arguments(["--apply-responses"])
    assert apply_args.apply_responses is True
    assert apply_args.export is None

    undo_id = undo_cycle_review.arguments(["--review-id", "7", "--dry-run"])
    assert undo_id.review_id == 7
    assert undo_id.all is False
    assert undo_id.dry_run is True

    undo_all = undo_cycle_review.arguments(["--all"])
    assert undo_all.all is True
    assert undo_all.review_id is None


async def test_host_claude_helper_command_parsing_and_limit_detection(tmp_path):
    import importlib.util
    from pathlib import Path

    ops_dir = Path(__file__).resolve().parents[1] / "ops" / "claude_cycle_review"
    helper_path = ops_dir / "claude_cycle_review_helper.py"
    service_text = (ops_dir / "claude-cycle-review.service").read_text()
    assert "/root/.local/bin" in service_text
    assert "CLAUDE_BIN=/root/.local/bin/claude" in service_text

    spec = importlib.util.spec_from_file_location(
        "claude_cycle_review_helper", helper_path
    )
    assert spec is not None and spec.loader is not None
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)

    assert helper.VERDICT_JSON_SCHEMA == cycle_review.VERDICT_JSON_SCHEMA
    assert "merge_next" in helper.VERDICT_JSON_SCHEMA["properties"]["verdict"]["enum"]
    assert cycle_review.CLAIM_LEASE_DURATION == timedelta(minutes=30)
    cmd = helper.build_claude_command(
        claude_bin="/root/.local/bin/claude",
        model="claude-opus-5-5",
        system_prompt="sys",
    )
    assert "-p" in cmd
    assert "--bare" not in cmd
    assert "--safe-mode" in cmd
    assert "--strict-mcp-config" in cmd
    assert "--no-session-persistence" in cmd
    assert cmd[cmd.index("--tools") + 1] == ""
    assert cmd[cmd.index("--model") + 1] == "claude-opus-5-5"
    assert cmd[cmd.index("--output-format") + 1] == "json"

    # Parse structured_output envelope
    v1, e1, is_err1, is_json1 = helper.extract_verdict_object(
        json.dumps(
            {
                "type": "result",
                "is_error": False,
                "structured_output": {
                    "verdict": "keep",
                    "error": "none",
                    "start": "P1",
                    "top": "P2",
                    "end": "P3",
                    "reason": "准确",
                },
            }
        )
    )
    assert (e1, is_err1, is_json1) == (None, False, True)
    assert v1 is not None and v1["verdict"] == "keep"

    # Fallback: fenced JSON in result string
    v2, e2, is_err2, is_json2 = helper.extract_verdict_object(
        json.dumps(
            {
                "type": "result",
                "is_error": False,
                "result": (
                    '```json\n{"verdict":"reject","error":"bounce",'
                    '"start":"","top":"","end":"","reason":"反抽"}\n```'
                ),
            }
        )
    )
    assert (e2, is_err2, is_json2) == (None, False, True)
    assert v2 is not None and v2["verdict"] == "reject"

    # is_error envelope with usage limit vs bare "429" token count
    v3, e3, is_err3, is_json3 = helper.extract_verdict_object(
        json.dumps({"is_error": True, "result": "You've hit your usage limit"})
    )
    assert v3 is None and is_err3 is True and is_json3 is True and e3 is not None
    assert helper.is_subscription_limit(e3) is True
    assert helper.is_subscription_limit("HTTP 429 Too many requests") is True
    assert helper.is_subscription_limit("status 429") is True
    assert helper.is_subscription_limit("rate limit exceeded") is True
    exact_5h = "You've hit your 5-hour limit · resets 12pm (UTC)"
    assert helper.is_subscription_limit(exact_5h) is True
    assert helper.is_subscription_limit("You've hit your weekly limit") is True
    assert helper.is_subscription_limit("plan limit · resets 3pm") is True
    # Bare "429" (e.g. token counts or session IDs) must NOT trigger limit detection!
    assert helper.is_subscription_limit('{"output_tokens": 429, "id": "429"}') is False
    assert helper.is_subscription_limit("normal syntax failure") is False

    # Fake CLI returning the exact 5-hour limit message triggers exit-75 limit_hit
    fake_5h = tmp_path / "fake_claude_5h.py"
    fake_5h.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "print(json.dumps({'is_error': True, 'result': "
        "\"You've hit your 5-hour limit · resets 12pm (UTC)\"}))\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    fake_5h.chmod(0o755)
    outputs_5h, hit_5h = await helper.process_batch(
        [
            {
                "cycle_id": 11,
                "symbol": "LIM-USDT-SWAP",
                "system_prompt": "s",
                "user_prompt": "u",
            }
        ],
        claude_bin=str(fake_5h),
        parallel=1,
        timeout=5.0,
    )
    assert hit_5h is True
    assert outputs_5h == []

    # Missing binary -> caught as per-item OSError/FileNotFoundError (no crash/strand)
    outputs_missing, hit_missing = await helper.process_batch(
        [
            {
                "cycle_id": 1,
                "symbol": "A-USDT-SWAP",
                "system_prompt": "s",
                "user_prompt": "u",
            },
            {
                "cycle_id": 2,
                "symbol": "B-USDT-SWAP",
                "system_prompt": "s",
                "user_prompt": "u",
            },
        ],
        claude_bin="/nonexistent-claude-bin-xyz",
        parallel=2,
        timeout=5.0,
    )
    assert hit_missing is False
    assert len(outputs_missing) == 2
    assert all("FileNotFoundError" in item["error"] for item in outputs_missing)

    # Non-error JSON envelope containing bare 429 token count with missing verdict
    # must produce a normal error item, NOT a false subscription-limit exit 75.
    fake_cli = tmp_path / "fake_claude.sh"
    fake_cli.write_text(
        "#!/usr/bin/env bash\n"
        'printf \'{"type":"result","is_error":false,"usage":{"output_tokens":429}}\'\n'
        "exit 1\n"
    )
    fake_cli.chmod(0o755)
    outputs_tok, hit_tok = await helper.process_batch(
        [
            {
                "cycle_id": 9,
                "symbol": "C-USDT-SWAP",
                "system_prompt": "s",
                "user_prompt": "u",
            }
        ],
        claude_bin=str(fake_cli),
        parallel=1,
        timeout=5.0,
    )
    assert hit_tok is False
    assert len(outputs_tok) == 1
    assert "error" in outputs_tok[0]

    # Real HTTP 429 on stderr DOES trigger subscription-limit flag (hit_limit=True)
    fake_limit = tmp_path / "fake_claude_limit.sh"
    fake_limit.write_text(
        '#!/usr/bin/env bash\necho "HTTP 429: rate limit exceeded" >&2\nexit 1\n'
    )
    fake_limit.chmod(0o755)
    outputs_lim, hit_lim = await helper.process_batch(
        [
            {
                "cycle_id": 10,
                "symbol": "D-USDT-SWAP",
                "system_prompt": "s",
                "user_prompt": "u",
            }
        ],
        claude_bin=str(fake_limit),
        parallel=1,
        timeout=5.0,
    )
    assert hit_lim is True
    assert outputs_lim == []


async def test_json_mode_text_thinking_enabled_vs_disabled(monkeypatch):
    from langchain_core.runnables import RunnableLambda

    seen_kwargs: list[dict] = []
    seen_client_timeouts: list[float] = []

    class FakeChatOpenAI:
        def __init__(self, **kwargs):
            seen_kwargs.append(kwargs)

        def bind(self, **kwargs):
            return RunnableLambda(
                lambda _messages: SimpleNamespace(content='{"ok": true}')
            )

    class FakeAsyncClient:
        def __init__(self, *, timeout):
            seen_client_timeouts.append(timeout)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class FakePrompt:
        def __or__(self, other):
            return other

    monkeypatch.setattr(analysis_service, "ChatOpenAI", FakeChatOpenAI)
    monkeypatch.setattr(analysis_service.httpx, "AsyncClient", FakeAsyncClient)
    cfg = SimpleNamespace(
        model="deepseek-v4-pro",
        api_key=SimpleNamespace(get_secret_value=lambda: "secret"),
        base_url="https://example.invalid/v1",
    )

    assert cycle_review.REVIEW_TIMEOUT_SECONDS == 420.0
    out_call = await cycle_review.call_review_ai(cfg, "test prompt")
    assert out_call == {"ok": True}
    assert seen_client_timeouts[-1] == 420.0
    assert seen_kwargs[-1]["timeout"] == 420.0
    assert "temperature" not in seen_kwargs[-1]
    assert seen_kwargs[-1]["extra_body"] == {"thinking": {"type": "enabled"}}
    assert seen_kwargs[-1]["max_retries"] == 1

    out_on = await analysis_service.json_mode_text(
        cfg, FakePrompt(), {}, 420.0, deepseek=True, thinking=True, max_retries=1
    )
    assert json.loads(out_on) == {"ok": True}
    assert seen_client_timeouts[-1] == 420.0
    assert seen_kwargs[-1]["timeout"] == 420.0
    assert "temperature" not in seen_kwargs[-1]
    assert seen_kwargs[-1]["extra_body"] == {"thinking": {"type": "enabled"}}
    assert seen_kwargs[-1]["max_retries"] == 1

    out_off = await analysis_service.json_mode_text(
        cfg, FakePrompt(), {}, 45.0, deepseek=True
    )
    assert json.loads(out_off) == {"ok": True}
    assert seen_kwargs[-1]["temperature"] == 0
    assert seen_kwargs[-1]["extra_body"] == {"thinking": {"type": "disabled"}}


# ---------------------------------------------------------------------------
# Disposable TimescaleDB integration tests
# ---------------------------------------------------------------------------


async def _write_hourly(conn, symbol: str, bars: list[dict]):
    await conn.executemany(
        "INSERT INTO bn.feature_hourly "
        "(symbol, hour, open, high, low, close, volume_usd, oi_usd, "
        "long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes, "
        "oi_minutes, funding_minutes, basis_minutes, obi_minutes) "
        "VALUES ($1, $2, $3, $4, $5, $6, 1000000, 5000000, "
        "0, 0, 60, 60, 0, 60, 0, 0, 0) "
        "ON CONFLICT (symbol, hour) DO UPDATE SET open=EXCLUDED.open, "
        "high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close",
        [(symbol, r["hour"], r["open"], r["high"], r["low"], r["close"]) for r in bars],
    )


async def _write_minute(conn, symbol: str, minute: datetime, price: float = 100.0):
    await conn.execute(
        """
        INSERT INTO bn.market_features_1m
            (symbol, time, price_close, is_final, quality, coverage,
             age_seconds, source_flags)
        VALUES ($1, $2, $3, TRUE, 1, 1, 0, 0)
        ON CONFLICT (symbol, time) DO NOTHING
        """,
        symbol,
        minute,
        price,
    )


def _bn_settings():
    config = SimpleNamespace(
        provider="deepseek",
        model="deepseek-v4-pro",
        api_key=SimpleNamespace(get_secret_value=lambda: "test-deepseek-key"),
        base_url="https://api.deepseek.invalid/v1",
    )
    return SimpleNamespace(
        venue="binance",
        is_binance_venue=True,
        ai_config=lambda: config,
        ai_timeout_seconds=30,
    )


@pytest.fixture
async def rev_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    ref_minutes: list[datetime] = []
    try:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_review_lessons")
        await conn.execute("DELETE FROM bn.library_cycle_feedback")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        yield conn, symbols, ref_minutes
    finally:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_review_lessons")
        await conn.execute("DELETE FROM bn.library_cycle_feedback")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        if symbols:
            await conn.execute(
                "DELETE FROM bn.feature_hourly WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
                symbols,
            )
        if ref_minutes:
            await conn.execute(
                "DELETE FROM bn.market_features_1m "
                "WHERE symbol = 'BTC-USDT-SWAP' AND time = ANY($1::timestamptz[])",
                ref_minutes,
            )
        await conn.close()


async def _insert_complete_cycle(
    conn,
    symbol: str,
    *,
    start_at: datetime,
    start_price: float,
    trigger_at: datetime,
    extreme_at: datetime,
    extreme_price: float,
    low_at: datetime,
    low_price: float,
    end_at: datetime,
    evaluated_at: datetime,
    copied_through: datetime,
    snapshot_through: datetime,
    status: str = "complete",
) -> dict:
    move_pct = extreme_price / start_price - 1.0
    fall_pct = 100.0 * (1.0 - low_price / extreme_price)
    hours_up = (extreme_at - start_at) / HOUR
    hours_down = (low_at - extreme_at) / HOUR
    kind = "fast" if extreme_at - start_at <= DAY else "multi"
    row = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down,
            copied_through, snapshot_through, profile, sources
        ) VALUES (
            $1, 'up', $2, $3,
            $4, $5, $6,
            $7, $8, $9, $10,
            $11, 'round_trip', $12,
            $13, $14, $15, $16,
            $17, $18, $19::jsonb, ARRAY['detector']
        )
        RETURNING *
        """,
        symbol,
        kind,
        status,
        start_at,
        start_price,
        trigger_at,
        extreme_at,
        extreme_price,
        low_at,
        low_price,
        end_at,
        evaluated_at,
        move_pct,
        fall_pct,
        hours_up,
        hours_down,
        copied_through,
        snapshot_through,
        json.dumps(
            {
                "pre": {"price_change_pct": 1.0},
                "launch": {"price_change_pct": 25.0},
                "rise": {"price_change_pct": 60.0},
                "top": {"price_change_pct": 0.0},
                "fall": {"price_change_pct": -31.0},
            }
        ),
    )
    return dict(row)


async def test_detector_guard_stuck_open_cycle_preserves_reviewed_and_rejected(rev_db):
    """Advisor A1: stuck open cycle pulls start back >48h; reviewed rows stay intact."""
    conn, symbols, _ = rev_db
    adj_sym = f"ADJGRD-{uuid4().hex[:6]}-USDT-SWAP"
    rej_sym = f"REJGRD-{uuid4().hex[:6]}-USDT-SWAP"
    stuck_sym = f"STUCK-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([adj_sym, rej_sym, stuck_sym])

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)

    def pump_bars(base_t: datetime):
        bars = [_bar(base_t, i, 100.0) for i in range(25)]
        bars.append(_bar(base_t, 25, 130.0))
        bars.append(_bar(base_t, 30, 160.0))
        bars.append(_bar(base_t, 31, 100.0))
        bars.extend(_bar(base_t, 31 + h, 100.0) for h in range(1, 200))
        return bars

    await _write_hourly(conn, adj_sym, pump_bars(t0))
    await _write_hourly(conn, rej_sym, pump_bars(t0))
    # Stuck open cycle on another symbol whose evaluated_at is 8 days ago
    await _write_hourly(conn, stuck_sym, [_bar(t0, i, 100.0) for i in range(30)])
    await conn.execute(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 100.0, $3,
            $4, 150.0, NULL, NULL,
            NULL, NULL, $5,
            0.5, NULL, 2.0, NULL, ARRAY['detector']
        )
        """,
        stuck_sym,
        t0 + 10 * HOUR,
        t0 + 12 * HOUR,
        t0 + 14 * HOUR,
        t0 + 20 * HOUR,
    )

    # First run detects adj_sym & rej_sym cycles and completes them after 48h dump tail
    t_complete = t0 + 82 * HOUR + timedelta(minutes=16)
    await cycles_mod.run(conn, t_complete, venue="binance")
    adj_row = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE symbol = $1", adj_sym
        )
    )
    rej_row = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE symbol = $1", rej_sym
        )
    )
    assert adj_row["status"] == "complete"
    assert rej_row["status"] == "complete"

    # Manually mark adj_row adjusted + review, and rej_row rejected + review
    adjusted_start = adj_row["start_at"] - 6 * HOUR
    await conn.execute(
        "UPDATE bn.library_cycles SET start_at = $2, start_price = 92.0 WHERE id = $1",
        adj_row["id"],
        adjusted_start,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) VALUES "
        "($1, $2, $3, 'adjust', 'start', 'deepseek-v4-pro', 'cycle-review-v2', TRUE)",
        adj_row["id"],
        adj_sym,
        adj_row["trigger_at"],
    )
    await conn.execute(
        "UPDATE bn.library_cycles SET status = 'rejected' WHERE id = $1",
        rej_row["id"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) VALUES "
        "($1, $2, $3, 'reject', 'bounce', 'deepseek-v4-pro', 'cycle-review-v2', TRUE)",
        rej_row["id"],
        rej_sym,
        rej_row["trigger_at"],
    )

    # Run cycles.run 9 days later: stuck_sym pulls global start back >48h!
    t_later = t0 + 210 * HOUR + timedelta(minutes=16)
    await cycles_mod.run(conn, t_later, venue="binance")

    adj_after = await conn.fetchrow(
        "SELECT status, start_at, start_price FROM bn.library_cycles WHERE id = $1",
        adj_row["id"],
    )
    rej_after = await conn.fetchrow(
        "SELECT status FROM bn.library_cycles WHERE id = $1",
        rej_row["id"],
    )
    assert adj_after["status"] == "complete"
    assert adj_after["start_at"] == adjusted_start
    assert adj_after["start_price"] == pytest.approx(92.0)
    assert rej_after["status"] == "rejected"


async def test_gate_reverse_chronological_and_extend_across_rejected_bounce(rev_db):
    """Advisor D: Cycle 1 waits for Cycle 2; rejected Cycle 2 lets Cycle 1 extend."""
    conn, symbols, _ = rev_db
    sym = f"REVORD-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 240)),
    ]
    await _write_hourly(conn, sym, bars)

    now = t0 + 300 * HOUR
    # Cycle 1: h0 (100) -> h12 (160) -> h24 (110)
    c1 = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    # Cycle 2 (bounce): h24 (110) -> h36 (140) -> h48 (95)
    c2 = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0 + 24 * HOUR,
        start_price=110.0,
        trigger_at=t0 + 28 * HOUR,
        extreme_at=t0 + 36 * HOUR,
        extreme_price=140.0,
        low_at=t0 + 48 * HOUR,
        low_price=95.0,
        end_at=t0 + 48 * HOUR,
        evaluated_at=t0 + 96 * HOUR,
        copied_through=t0 + 220 * HOUR,
        snapshot_through=t0 + 220 * HOUR,
    )

    order_seen: list[str] = []

    async def mock_ai(cfg, prompt, timeout):
        # Match only the current-cycle header line (not the neighbours block!)
        current_line = next(
            line for line in prompt.splitlines() if line.startswith("程序当前划分：")
        )
        if (
            "顶 12-02 20:00 140" in current_line
        ):  # Cycle 2 (UTC 12-02 12:00 = BJT 20:00)
            order_seen.append("c2")
            return {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "下跌途中的反抽",
            }
        assert "顶 12-01 20:00 160" in current_line
        order_seen.append("c1")
        assert "[rejected]" in prompt
        # Find exact pivot numbers for P(start=h0), P(top=h12), P(end=h48)
        piv_s = piv_t = piv_e = None
        for line in prompt.splitlines():
            if line.startswith("P") and " L " in line and "12-01 08:00" in line:
                piv_s = line.split()[0]
            if line.startswith("P") and " H " in line and "12-01 20:00" in line:
                piv_t = line.split()[0]
            if line.startswith("P") and " L " in line and "12-03 08:00" in line:
                piv_e = line.split()[0]
        assert piv_s and piv_t and piv_e
        return {
            "verdict": "adjust",
            "error": "end",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "吸收反抽并延长结束点到真正低点",
        }

    report = await run_pending(
        conn, _bn_settings(), provider=mock_ai, now=now, concurrency=2
    )
    assert report["processed"] == 2
    assert [d["cycle_id"] for d in report["details"]] == [c2["id"], c1["id"]]
    assert order_seen == ["c2", "c1"]

    # Second tick must be a complete no-op (never re-picks reviewed cycles)
    report2 = await run_pending(
        conn, _bn_settings(), provider=mock_ai, now=now, concurrency=2
    )
    assert report2["processed"] == 0
    assert order_seen == ["c2", "c1"]
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews WHERE cycle_id = ANY($1)",
            [c1["id"], c2["id"]],
        )
        == 2
    )

    c2_after = await conn.fetchrow(
        "SELECT status FROM bn.library_cycles WHERE id = $1", c2["id"]
    )
    c1_after = await conn.fetchrow(
        "SELECT status, end_at, low_price FROM bn.library_cycles WHERE id = $1",
        c1["id"],
    )
    assert c2_after["status"] == "rejected"
    assert c1_after["status"] == "complete"
    assert c1_after["end_at"] == t0 + 48 * HOUR
    assert c1_after["low_price"] == pytest.approx(95.0)


async def test_apply_adjust_reject_minutes_labels_live_events_and_undo_roundtrip(
    rev_db,
):
    """Apply adjust & reject, verify minutes copy, live events untouched, and undo."""
    import httpx
    from fastapi import FastAPI

    from backend.api.dependencies import get_db
    from backend.api.routes.library_cycles import router

    conn, symbols, ref_minutes = rev_db
    adj_sym = f"ADJLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    rej_sym = f"REJLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([adj_sym, rej_sym])

    # Post-live timestamps (>= 2026-12-21 09:00 UTC)
    t0 = LIVE_HOURLY_START + 24 * HOUR  # 2026-12-22 09:00 UTC
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 240)),
    ]
    await _write_hourly(conn, adj_sym, bars)
    await _write_hourly(conn, rej_sym, bars)

    old_ws, old_we = case_window(t0, t0 + 24 * HOUR, earliest=t0 - 120 * HOUR)
    assert old_we - old_ws == CASE_MIN_WINDOW
    c_adj = await _insert_complete_cycle(
        conn,
        adj_sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=old_we,
        snapshot_through=old_we,
    )
    c_rej = await _insert_complete_cycle(
        conn,
        rej_sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=old_we,
        snapshot_through=old_we,
    )

    # Seed a late minute after old win_end (for adjust forward copy) + BTC ref,
    # and live signal rows (cycle_type_events + case_anchors) that MUST NOT be touched!
    late_min = old_we + 6 * HOUR  # inside adjusted new win_end (t0 + 108h)
    await _write_minute(conn, adj_sym, late_min, 105.0)
    await _write_minute(conn, "BTC-USDT-SWAP", late_min, 90000.0)
    ref_minutes.append(late_min)

    # Seed one minute for c_rej so we verify reject keeps minute copies
    rej_min = t0 + 6 * HOUR
    await _write_minute(conn, rej_sym, rej_min, 125.0)
    await conn.execute(
        "INSERT INTO bn.library_cycle_minutes (cycle_id, symbol, time, price_close, "
        "is_final, quality, coverage, age_seconds, source_flags) "
        "VALUES ($1, $2, $3, 125.0, TRUE, 1, 1, 0, 0)",
        c_rej["id"],
        rej_sym,
        rej_min,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_analyses (cycle_id, status) "
        "VALUES ($1, 'pending')",
        c_rej["id"],
    )
    await conn.execute(
        "INSERT INTO bn.cycle_type_events "
        "(cycle_id, symbol, kind, type, first_at, price_at, "
        "ref_high, ref_high_at, entry_bar_time) "
        "VALUES ($1, $2, 'rise', 's2_rocket', $3, 130.0, 130.0, $3, $3)",
        c_adj["id"],
        adj_sym,
        t0 + 6 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.case_anchors "
        "(side, symbol, cycle_id, anchor_kind, anchor_hour, entry_price) "
        "VALUES ('long', $2, $1, 'chk0', $3, 160.0)",
        c_adj["id"],
        adj_sym,
        t0 + 12 * HOUR,
    )

    now = t0 + 300 * HOUR

    async def mock_ai(cfg, prompt, timeout):
        if rej_sym.removesuffix("-USDT-SWAP") in prompt:
            return {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "假反弹",
            }
        # Extend end to h48 (95)
        piv_s = piv_t = piv_e = None
        for line in prompt.splitlines():
            if line.startswith("P") and " L " in line and "100" in line:
                piv_s = piv_s or line.split()[0]
            if line.startswith("P") and " H " in line and "160" in line:
                piv_t = line.split()[0]
            if line.startswith("P") and " L " in line and "95" in line:
                piv_e = line.split()[0]
        return {
            "verdict": "adjust",
            "error": "end",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "延长结束点到真正底部",
        }

    # Note: c_rej has rise_pct=60% (>=50%), so tie-breaker runs and agrees (both reject)
    res = await run_pending(conn, _bn_settings(), provider=mock_ai, now=now)
    assert res["processed"] == 2
    assert res["verdicts"] == {"adjust": 1, "reject": 1}

    # Verify adjust applied cleanly
    adj_after = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c_adj["id"]
    )
    assert adj_after["trigger_at"] == c_adj["trigger_at"]  # NEVER modified!
    assert adj_after["end_at"] == t0 + 48 * HOUR
    assert adj_after["low_price"] == pytest.approx(95.0)
    assert adj_after["fall_type"] is not None
    assert adj_after["st_type_basis"] is not None
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_minutes "
            "WHERE cycle_id = $1 AND time = $2",
            c_adj["id"],
            late_min,
        )
        == 1
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_reference_minutes "
            "WHERE symbol = 'BTC-USDT-SWAP' AND time = $1",
            late_min,
        )
        == 1
    )
    # Live tables untouched
    assert (
        await conn.fetchval(
            "SELECT type FROM bn.cycle_type_events WHERE cycle_id = $1",
            c_adj["id"],
        )
        == "s2_rocket"
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.case_anchors WHERE cycle_id = $1", c_adj["id"]
        )
        == 1
    )
    # Analysis reset/enqueued to pending for adjusted live cycle
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            c_adj["id"],
        )
        == "pending"
    )

    # Verify reject kept row + minutes, deleted pending analysis, hidden from API
    rej_after = await conn.fetchrow(
        "SELECT status FROM bn.library_cycles WHERE id = $1", c_rej["id"]
    )
    assert rej_after["status"] == "rejected"
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_minutes WHERE cycle_id = $1",
            c_rej["id"],
        )
        == 1
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            c_rej["id"],
        )
        == 0
    )

    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance")
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: conn
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get(f"/library/cycles/{c_rej['id']}")).status_code == 404
        assert (await client.get(f"/library/cycles/{c_adj['id']}")).status_code == 200

    # Undo dry-run changes nothing; real undo restores both cycles
    adj_rev_id = await conn.fetchval(
        "SELECT id FROM bn.library_cycle_reviews WHERE cycle_id = $1", c_adj["id"]
    )
    dry_undo = await undo_cycle_review.run_undo(
        conn, review_id=adj_rev_id, dry_run=True, now=now
    )
    assert dry_undo["undone_count"] == 1
    assert (
        await conn.fetchval(
            "SELECT end_at FROM bn.library_cycles WHERE id = $1", c_adj["id"]
        )
        == t0 + 48 * HOUR
    )

    real_undo = await undo_cycle_review.run_undo(conn, undo_all=True, now=now)
    assert real_undo["undone_count"] == 2
    adj_restored = await conn.fetchrow(
        "SELECT status, end_at, low_price FROM bn.library_cycles WHERE id = $1",
        c_adj["id"],
    )
    rej_restored = await conn.fetchrow(
        "SELECT status FROM bn.library_cycles WHERE id = $1", c_rej["id"]
    )
    assert adj_restored["status"] == "complete"
    assert adj_restored["end_at"] == t0 + 24 * HOUR
    assert adj_restored["low_price"] == pytest.approx(110.0)
    assert rej_restored["status"] == "complete"
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews WHERE applied IS TRUE"
        )
        == 0
    )


async def test_adjust_pulling_start_into_pre_live_clears_labels_and_analysis(rev_db):
    """Advisor C3: pulling start before LIVE_HOURLY_START clears labels & analysis."""
    conn, symbols, _ = rev_db
    sym = f"PRECLR-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)

    # Pre-live true start at LIVE_HOURLY_START - 6h; detector started at +3h
    pre_t = LIVE_HOURLY_START - 6 * HOUR
    bars = [
        *(_bar(pre_t, h, 100.0) for h in range(-120, 0)),
        _bar(pre_t, 0, 90.0),
        _bar(pre_t, 9, 110.0),  # LIVE_HOURLY_START + 3h
        _bar(pre_t, 18, 170.0),
        _bar(pre_t, 30, 100.0),
        *(_bar(pre_t, h, 102.0) for h in range(31, 220)),
    ]
    await _write_hourly(conn, sym, bars)

    old_ws, old_we = case_window(
        LIVE_HOURLY_START + 3 * HOUR,
        pre_t + 30 * HOUR,
        earliest=pre_t - 120 * HOUR,
    )
    cyc = await _insert_complete_cycle(
        conn,
        sym,
        start_at=LIVE_HOURLY_START + 3 * HOUR,
        start_price=110.0,
        trigger_at=LIVE_HOURLY_START + 5 * HOUR,
        extreme_at=pre_t + 18 * HOUR,
        extreme_price=170.0,
        low_at=pre_t + 30 * HOUR,
        low_price=100.0,
        end_at=pre_t + 30 * HOUR,
        evaluated_at=pre_t + 78 * HOUR,
        copied_through=old_we,
        snapshot_through=old_we,
    )
    # Seed a minute in [new_ws, old_ws) to prove adjust backfills earlier minutes too
    early_min = old_ws - 2 * HOUR
    await _write_minute(conn, sym, early_min, 100.0)
    await conn.execute(
        "UPDATE bn.library_cycles SET fall_type='f1_waterfall', "
        "fall_type_basis='full', rise_type='s1_slow', top_type='t1_blowoff', "
        "st_type_basis='full' WHERE id = $1",
        cyc["id"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_analyses (cycle_id, status) "
        "VALUES ($1, 'pending')",
        cyc["id"],
    )

    now = pre_t + 260 * HOUR

    async def mock_ai(cfg, prompt, timeout):
        piv_s = piv_t = piv_e = None
        for line in prompt.splitlines():
            if line.startswith("P") and " L " in line and " 90" in line:
                piv_s = line.split()[0]
            if line.startswith("P") and " H " in line and " 170" in line:
                piv_t = line.split()[0]
            if line.startswith("P") and " L " in line and " 100" in line:
                piv_e = line.split()[0]
        return {
            "verdict": "adjust",
            "error": "start",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "起点在更早低点",
        }

    res = await run_pending(conn, _bn_settings(), provider=mock_ai, now=now)
    assert res["processed"] == 1
    assert res["verdicts"] == {"adjust": 1}

    after = await conn.fetchrow(
        "SELECT start_at, fall_type, fall_type_basis, rise_type, "
        "top_type, st_type_basis FROM bn.library_cycles WHERE id = $1",
        cyc["id"],
    )
    assert after["start_at"] == pre_t
    assert after["fall_type"] is None
    assert after["fall_type_basis"] is None
    assert after["rise_type"] is None
    assert after["top_type"] is None
    assert after["st_type_basis"] is None
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_minutes "
            "WHERE cycle_id = $1 AND time = $2",
            cyc["id"],
            early_min,
        )
        == 1
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            cyc["id"],
        )
        == 0
    )


async def test_analysis_gate_binance_only_after_keep_or_adjust_not_rejected(rev_db):
    """Req 7: Binance cycle_analysis runs only after applied keep/adjust."""
    import httpx
    from fastapi import FastAPI

    from backend.api.dependencies import get_db
    from backend.api.routes.library_cycles import router

    conn, symbols, _ = rev_db
    s_unrev = f"ANUNREV-{uuid4().hex[:6]}-USDT-SWAP"
    s_rej = f"ANREJ-{uuid4().hex[:6]}-USDT-SWAP"
    s_keep = f"ANKEEP-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_unrev, s_rej, s_keep])

    t0 = LIVE_HOURLY_START + 24 * HOUR
    bars = [*(_bar(t0, h, 100.0) for h in range(-120, 0)), *_wave_bars(t0)]
    for s in (s_unrev, s_rej, s_keep):
        await _write_hourly(conn, s, bars)

    c_unrev = await _insert_complete_cycle(
        conn,
        s_unrev,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_rej = await _insert_complete_cycle(
        conn,
        s_rej,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
        status="rejected",
    )
    c_keep = await _insert_complete_cycle(
        conn,
        s_keep,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    # Insert reviews for c_rej (reject) and c_keep (keep); leave c_unrev unreviewed
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) VALUES "
        "($1, $2, $3, 'reject', 'bounce', 'deepseek-v4-pro', 'cycle-review-v2', TRUE)",
        c_rej["id"],
        s_rej,
        c_rej["trigger_at"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) VALUES "
        "($1, $2, $3, 'keep', 'none', 'deepseek-v4-pro', 'cycle-review-v2', TRUE)",
        c_keep["id"],
        s_keep,
        c_keep["trigger_at"],
    )

    # Seed pending analyses on all three (simulating stale rows for unreviewed/rejected)
    for cid in (c_unrev["id"], c_rej["id"], c_keep["id"]):
        await conn.execute(
            "INSERT INTO bn.library_cycle_analyses (cycle_id, status) "
            "VALUES ($1, 'pending')",
            cid,
        )

    async def fake_story(cfg, payload, timeout):
        return {
            "overview": "测试币种在当日完成拉升回落。",
            "phases": [
                {"phase": "蓄势", "text": "横盘蓄势。"},
                {"phase": "起爆", "text": "放量起爆。"},
                {"phase": "拉升", "text": "持续拉升。"},
                {"phase": "见顶", "text": "冲高回落。"},
                {"phase": "下跌", "text": "回吐涨幅。"},
            ],
        }

    done = await cycle_analysis.run_pending(conn, _bn_settings(), provider=fake_story)
    assert done == 1
    statuses = dict(
        await conn.fetch("SELECT cycle_id, status FROM bn.library_cycle_analyses")
    )
    assert statuses[c_keep["id"]] == "completed"
    assert statuses[c_unrev["id"]] == "pending"
    assert statuses[c_rej["id"]] == "pending"

    # API regenerate endpoint enforces the same gate on Binance
    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance")
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: conn
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (
            await client.post(f"/library/cycles/{c_unrev['id']}/analysis")
        ).status_code == 404
        assert (
            await client.post(f"/library/cycles/{c_rej['id']}/analysis")
        ).status_code == 404
        assert (
            await client.post(f"/library/cycles/{c_keep['id']}/analysis")
        ).status_code == 202


async def test_backfill_replace_preserves_and_reapplies_reviews_and_dry_run_backlog(
    rev_db,
):
    """Req 8 & 9: dry-run writes nothing; backfill --replace re-applies reviews."""
    conn, symbols, _ = rev_db
    s_rej = f"BFREJ-{uuid4().hex[:6]}-USDT-SWAP"
    s_adj = f"BFADJ-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_rej, s_adj])

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)

    def pump_with_earlier_low(base_t: datetime):
        bars = [_bar(base_t, i, 100.0) for i in range(-120, 0)]
        bars.append(_bar(base_t, 0, 85.0))  # true base 6h before detector start (h6)
        for h in range(1, 30):
            # Gradual climb 85 -> 100 (never >= 1.2x 24h low)
            bars.append(_bar(base_t, h, 85.0 + 15.0 * (h / 30.0)))
        bars.append(_bar(base_t, 30, 128.0))  # trigger >= 1.2 * 24h low (h6=88)
        bars.append(_bar(base_t, 35, 165.0))  # top
        bars.append(_bar(base_t, 38, 86.0))  # round_trip dump <= 88
        bars.extend(_bar(base_t, i, 96.0) for i in range(39, 260))
        return bars

    await _write_hourly(conn, s_rej, pump_with_earlier_low(t0))
    await _write_hourly(conn, s_adj, pump_with_earlier_low(t0))

    now = t0 + 280 * HOUR
    first_bf = await cycles_backfill.backfill(
        conn,
        now,
        apply=True,
        venue="binance",
        replace=True,
        start=t0 - 120 * HOUR,
    )
    assert first_bf["total"] == 2
    assert first_bf["counts_by_status"]["rejected"] == 0

    async def mock_ai(cfg, prompt, timeout):
        if s_rej.removesuffix("-USDT-SWAP") in prompt:
            return {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "反弹",
            }
        piv_s = piv_t = piv_e = None
        for line in prompt.splitlines():
            if line.startswith("P") and " L " in line and " 85" in line:
                piv_s = line.split()[0]
            if line.startswith("P") and " H " in line and " 165" in line:
                piv_t = line.split()[0]
            if line.startswith("P") and " L " in line and " 86" in line:
                piv_e = line.split()[0]
        return {
            "verdict": "adjust",
            "error": "start",
            "start": piv_s,
            "top": piv_t,
            "end": piv_e,
            "reason": "起涨点应前移至真正低点",
        }

    # 1) Dry-run backlog evaluates both cycles and writes NOTHING to DB
    dry_rev = await run_pending(
        conn, _bn_settings(), provider=mock_ai, now=now, dry_run=True
    )
    assert dry_rev["processed"] == 2
    assert dry_rev["dry_run"] is True
    assert await conn.fetchval("SELECT count(*) FROM bn.library_cycle_reviews") == 0

    # 2) Real run writes both reviews (adjust + reject)
    real_rev = await run_pending(
        conn, _bn_settings(), provider=mock_ai, now=now, dry_run=False
    )
    assert real_rev["processed"] == 2
    assert real_rev["verdicts"] == {"reject": 1, "adjust": 1}

    # 3) Backfill --replace deletes bn.library_cycles (ON DELETE SET NULL on reviews),
    #    rebuilds cycles, and re-applies stored reviews with 0 AI calls!
    rebuilt = await cycles_backfill.backfill(
        conn,
        now,
        apply=True,
        venue="binance",
        replace=True,
        start=t0 - 120 * HOUR,
    )
    assert rebuilt["reviews_reapplied"] == {
        "matched": 2,
        "keep": 0,
        "adjust": 1,
        "reject": 1,
    }
    assert rebuilt["counts_by_status"]["rejected"] == 1
    assert rebuilt["counts_by_status"]["complete"] == 1

    rej_row = await conn.fetchrow(
        "SELECT id, status FROM bn.library_cycles WHERE symbol = $1", s_rej
    )
    adj_row = await conn.fetchrow(
        "SELECT id, status, start_at, start_price "
        "FROM bn.library_cycles WHERE symbol = $1",
        s_adj,
    )
    assert rej_row["status"] == "rejected"
    assert adj_row["status"] == "complete"
    assert adj_row["start_at"] == t0
    assert adj_row["start_price"] == pytest.approx(85.0)
    # Review rows were preserved and re-linked to the new cycle_ids!
    linked_rej = await conn.fetchval(
        "SELECT cycle_id FROM bn.library_cycle_reviews WHERE symbol = $1", s_rej
    )
    linked_adj = await conn.fetchval(
        "SELECT cycle_id FROM bn.library_cycle_reviews WHERE symbol = $1", s_adj
    )
    assert linked_rej == rej_row["id"]
    assert linked_adj == adj_row["id"]


async def test_error_verdict_cooldown_max_three_and_next_cycle_deferral(rev_db):
    """Advisor note 4: transient AI errors retry after 1h (max 3 rows)."""
    conn, symbols, _ = rev_db
    sym_pair = f"ERRPAIR-{uuid4().hex[:6]}-USDT-SWAP"
    sym_cap = f"ERRCAP-{uuid4().hex[:6]}-USDT-SWAP"
    sym_inv = f"ERRINV-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([sym_pair, sym_cap, sym_inv])

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 240)),
    ]
    for s in (sym_pair, sym_cap, sym_inv):
        await _write_hourly(conn, s, bars)

    # Pair on sym_pair: c1 (earlier) + c2 (later bounce within 30d)
    c1 = await _insert_complete_cycle(
        conn,
        sym_pair,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c2 = await _insert_complete_cycle(
        conn,
        sym_pair,
        start_at=t0 + 24 * HOUR,
        start_price=110.0,
        trigger_at=t0 + 28 * HOUR,
        extreme_at=t0 + 36 * HOUR,
        extreme_price=140.0,
        low_at=t0 + 48 * HOUR,
        low_price=95.0,
        end_at=t0 + 48 * HOUR,
        evaluated_at=t0 + 96 * HOUR,
        copied_through=t0 + 220 * HOUR,
        snapshot_through=t0 + 220 * HOUR,
    )
    # Independent cycle on sym_cap that will keep timing out (hits max 3 error rows)
    c_cap = await _insert_complete_cycle(
        conn,
        sym_cap,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    # Independent cycle on sym_inv that fails validation -> permanent 'invalid'
    c_inv = await _insert_complete_cycle(
        conn,
        sym_inv,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    fail_pair_once = True
    seen_ids: list[str] = []

    async def flaky_ai(cfg, prompt, timeout):
        nonlocal fail_pair_once
        if sym_cap.removesuffix("-USDT-SWAP") in prompt:
            seen_ids.append("cap")
            raise TimeoutError("simulated 503 outage")
        if sym_inv.removesuffix("-USDT-SWAP") in prompt:
            seen_ids.append("inv")
            return {"verdict": "not-a-verdict"}
        current_line = next(
            line for line in prompt.splitlines() if line.startswith("程序当前划分：")
        )
        if "顶 12-02 20:00 140" in current_line:
            seen_ids.append("c2")
            if fail_pair_once:
                fail_pair_once = False
                raise RuntimeError("transient 502 bad gateway")
            return {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "反抽",
            }
        seen_ids.append("c1")
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "准确",
        }

    t_run = t0 + 300 * HOUR
    # Tick 1 at T: c2 -> error #1 (c1 deferred!), c_cap -> error #1, c_inv -> invalid
    r1 = await run_pending(conn, _bn_settings(), provider=flaky_ai, now=t_run)
    assert r1["processed"] == 3
    assert r1["verdicts"] == {"error": 2, "invalid": 1}
    assert "c1" not in seen_ids

    # Tick 2 at T + 30m (inside 1h cooldown): NOTHING eligible (c1 still deferred!)
    r2 = await run_pending(
        conn, _bn_settings(), provider=flaky_ai, now=t_run + timedelta(minutes=30)
    )
    assert r2["processed"] == 0

    # Tick 3 at T + 61m: c2 re-picked -> reject, unblocking c1 -> keep;
    # c_cap -> error #2; c_inv stays permanently invalid (NOT re-picked!)
    r3 = await run_pending(
        conn, _bn_settings(), provider=flaky_ai, now=t_run + timedelta(minutes=61)
    )
    assert r3["processed"] == 3
    assert r3["verdicts"] == {"reject": 1, "keep": 1, "error": 1}
    assert seen_ids.count("inv") == 2  # only initial + 1 immediate retry in Tick 1

    # Tick 4 at T + 122m: c_cap -> error #3 (hits cap)
    r4 = await run_pending(
        conn, _bn_settings(), provider=flaky_ai, now=t_run + timedelta(minutes=122)
    )
    assert r4["processed"] == 1
    assert r4["verdicts"] == {"error": 1}

    # Tick 5 at T + 200m: c_cap now has 3 error rows -> NOT re-picked!
    r5 = await run_pending(
        conn, _bn_settings(), provider=flaky_ai, now=t_run + timedelta(minutes=200)
    )
    assert r5["processed"] == 0

    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews "
            "WHERE cycle_id = $1 AND verdict = 'error'",
            c_cap["id"],
        )
        == 3
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c2["id"]
        )
        == "rejected"
    )
    assert (
        await conn.fetchval(
            "SELECT verdict FROM bn.library_cycle_reviews "
            "WHERE cycle_id = $1 AND applied IS TRUE",
            c1["id"],
        )
        == "keep"
    )
    assert (
        await conn.fetchval(
            "SELECT verdict FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            c_inv["id"],
        )
        == "invalid"
    )


async def test_reapply_stored_reviews_skips_open_cycle(rev_db):
    """Advisor note 1: reapply_stored_reviews only matches complete cycles."""
    conn, symbols, _ = rev_db
    sym = f"OPENREAP-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    open_id = await conn.fetchval(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 100.0, $3,
            $4, 150.0, NULL, NULL,
            NULL, NULL, $4,
            0.5, NULL, 4.0, NULL, ARRAY['detector']
        )
        RETURNING id
        """,
        sym,
        t0,
        t0 + 2 * HOUR,
        t0 + 4 * HOUR,
    )
    # Seed a stored applied 'reject' review matching (sym, trigger_at)
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) VALUES (NULL, $1, $2, 'reject', "
        "'bounce', 'deepseek-v4-pro', 'cycle-review-v3', TRUE)",
        sym,
        t0 + 2 * HOUR,
    )

    summary = await cycle_review.reapply_stored_reviews(
        conn, t0 + 10 * DAY, venue="binance"
    )
    assert summary == {"matched": 0, "keep": 0, "adjust": 0, "reject": 0}
    status = await conn.fetchval(
        "SELECT status FROM bn.library_cycles WHERE id = $1", open_id
    )
    assert status == "open"


async def test_recheck_cli_rejects_baseline_failures_and_clears_span_wick_invalid(
    rev_db,
):
    """Fix 2 item 3: --recheck (no AI) rejects OG/TOWNS failures, drops BANK invalid."""
    conn, symbols, _ = rev_db
    s_og = f"RCOG-{uuid4().hex[:6]}-USDT-SWAP"
    s_towns = f"RCTOWNS-{uuid4().hex[:6]}-USDT-SWAP"
    s_bank = f"RCBANK-{uuid4().hex[:6]}-USDT-SWAP"
    s_other = f"RCOTH-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_og, s_towns, s_bank, s_other])

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    now = t0 + 300 * HOUR

    # OG-like bars: lower-wick start + 9% close rise
    og_bars = [
        *(_bar(t0, h, 1.45) for h in range(-120, 0)),
        _bar(t0, 0, 1.58, open_p=1.45, high=1.707, low=1.334),
        *(_bar(t0, h, 1.44) for h in range(1, 200)),
    ]
    # TOWNS-like bars: non-wick start, +12% close rise only
    towns_bars = [
        *(_bar(t0, h, 100.0) for h in range(-120, 1)),
        _bar(t0, 6, 112.0, open_p=108.0, high=135.0, low=107.0),
        *(_bar(t0, h, 100.0) for h in range(7, 200)),
    ]
    # Healthy bars for BANK and OTHER (passes baseline)
    good_bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]
    await _write_hourly(conn, s_og, og_bars)
    await _write_hourly(conn, s_towns, towns_bars)
    await _write_hourly(conn, s_bank, good_bars)
    await _write_hourly(conn, s_other, good_bars)

    c_og = await _insert_complete_cycle(
        conn,
        s_og,
        start_at=t0,
        start_price=1.334,
        trigger_at=t0,
        extreme_at=t0,
        extreme_price=1.707,
        low_at=t0 + 6 * HOUR,
        low_price=1.44,
        end_at=t0 + 6 * HOUR,
        evaluated_at=t0 + 54 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_towns = await _insert_complete_cycle(
        conn,
        s_towns,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 2 * HOUR,
        extreme_at=t0 + 6 * HOUR,
        extreme_price=135.0,
        low_at=t0 + 12 * HOUR,
        low_price=100.0,
        end_at=t0 + 12 * HOUR,
        evaluated_at=t0 + 60 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_bank = await _insert_complete_cycle(
        conn,
        s_bank,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_other = await _insert_complete_cycle(
        conn,
        s_other,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    # Seed review rows matching the 4 live scenarios
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, prompt_version, "
        "raw, applied) VALUES "
        "($1, $2, $3, 'invalid', 'start', 'deepseek-v4-pro', 'cycle-review-v3', "
        "$4::jsonb, FALSE)",
        c_og["id"],
        s_og,
        c_og["trigger_at"],
        json.dumps({"calls": [{"validation_error": "start_moved_too_early"}]}),
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, prompt_version, "
        "raw, applied) VALUES "
        "($1, $2, $3, 'keep', 'none', 'deepseek-v4-pro', 'cycle-review-v3', "
        "$4::jsonb, TRUE)",
        c_towns["id"],
        s_towns,
        c_towns["trigger_at"],
        json.dumps({"calls": [{"response": {"verdict": "keep"}}]}),
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, prompt_version, "
        "raw, applied) VALUES "
        "($1, $2, $3, 'invalid', 'top', 'deepseek-v4-pro', 'cycle-review-v3', "
        "$4::jsonb, FALSE)",
        c_bank["id"],
        s_bank,
        c_bank["trigger_at"],
        json.dumps(
            {
                "calls": [
                    {"validation_error": "top_exceeded_in_span"},
                    {"validation_error": "start_undercut_before_top"},
                ]
            }
        ),
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, prompt_version, "
        "raw, applied) VALUES "
        "($1, $2, $3, 'invalid', 'start', 'deepseek-v4-pro', 'cycle-review-v3', "
        "$4::jsonb, FALSE)",
        c_other["id"],
        s_other,
        c_other["trigger_at"],
        json.dumps({"calls": [{"validation_error": "start_moved_too_early"}]}),
    )

    # 1) --recheck --dry-run writes nothing
    dry = await cycle_review.recheck_reviews(conn, now=now, dry_run=True)
    assert dry["mode"] == "dry-run"
    assert dry["scanned"] == 4
    assert dry["rejected_rule_fail"] == 2
    assert dry["deleted_invalid"] == 1
    assert dry["kept"] == 1
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_og["id"]
        )
        == "complete"
    )
    assert await conn.fetchval("SELECT count(*) FROM bn.library_cycle_reviews") == 4

    # 2) --recheck apply rejects OG + TOWNS, deletes BANK invalid, leaves OTHER invalid
    applied = await cycle_review.recheck_reviews(conn, now=now, dry_run=False)
    assert applied["mode"] == "apply"
    assert applied["rejected_rule_fail"] == 2
    assert applied["deleted_invalid"] == 1
    assert applied["kept"] == 1

    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_og["id"]
        )
        == "rejected"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_towns["id"]
        )
        == "rejected"
    )
    og_rev = await conn.fetchrow(
        "SELECT id, verdict, error, reason, raw, applied FROM bn.library_cycle_reviews "
        "WHERE cycle_id = $1 AND applied IS TRUE",
        c_og["id"],
    )
    assert og_rev["verdict"] == "reject"
    assert og_rev["error"] == "rule_fail"
    assert "起涨点是插针" in og_rev["reason"]
    og_raw = (
        json.loads(og_rev["raw"]) if isinstance(og_rev["raw"], str) else og_rev["raw"]
    )
    assert og_raw["calls"][0]["validation_error"] == "start_moved_too_early"

    # BANK's invalid row was deleted so the normal queue will pick it up again
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            c_bank["id"],
        )
        == 0
    )
    # OTHER's non-span invalid row stays intact
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews "
            "WHERE cycle_id = $1 AND verdict = 'invalid'",
            c_other["id"],
        )
        == 1
    )

    # 3) Idempotent second run changes nothing
    second = await cycle_review.recheck_reviews(conn, now=now, dry_run=False)
    assert second["rejected_rule_fail"] == 0
    assert second["deleted_invalid"] == 0

    # 4) Undo restores OG cleanly
    undone = await undo_cycle_review.run_undo(conn, review_id=og_rev["id"], now=now)
    assert undone["undone_count"] == 1
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_og["id"]
        )
        == "complete"
    )


async def test_continuous_worker_pool_refills_immediately_and_uses_real_reviewed_at(
    rev_db,
):
    """Continuous worker pool refills freed slots before slow calls finish, preserves
    per-symbol reverse order, and stamps reviewed_at with real insert-time now().
    """
    conn, symbols, _ = rev_db
    s_slow = f"POOLSLOW-{uuid4().hex[:6]}-USDT-SWAP"
    s_pair = f"POOLPAIR-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_slow, s_pair])

    # Historical timestamps well before real wall-clock now() (>48h final).
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    t_slow = t0 + 48 * HOUR
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]
    slow_bars = [
        *(_bar(t_slow, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t_slow),
        *(_bar(t_slow, h, 105.0) for h in range(61, 200)),
    ]
    await _write_hourly(conn, s_slow, slow_bars)
    await _write_hourly(conn, s_pair, bars)

    # Newest trigger_at -> s_slow starts in initial concurrency=2 slots with c2.
    c_slow = await _insert_complete_cycle(
        conn,
        s_slow,
        start_at=t_slow,
        start_price=100.0,
        trigger_at=t_slow + 4 * HOUR,
        extreme_at=t_slow + 12 * HOUR,
        extreme_price=160.0,
        low_at=t_slow + 24 * HOUR,
        low_price=110.0,
        end_at=t_slow + 24 * HOUR,
        evaluated_at=t_slow + 72 * HOUR,
        copied_through=t_slow + 200 * HOUR,
        snapshot_through=t_slow + 200 * HOUR,
    )
    c_pair_1 = await _insert_complete_cycle(
        conn,
        s_pair,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_pair_2 = await _insert_complete_cycle(
        conn,
        s_pair,
        start_at=t0 + 24 * HOUR,
        start_price=110.0,
        trigger_at=t0 + 28 * HOUR,
        extreme_at=t0 + 36 * HOUR,
        extreme_price=140.0,
        low_at=t0 + 48 * HOUR,
        low_price=95.0,
        end_at=t0 + 48 * HOUR,
        evaluated_at=t0 + 96 * HOUR,
        copied_through=t0 + 220 * HOUR,
        snapshot_through=t0 + 220 * HOUR,
    )

    allow_slow_finish = asyncio.Event()
    events: list[str] = []

    async def staggered_ai(cfg, prompt, timeout):
        if s_slow.removesuffix("-USDT-SWAP") in prompt:
            events.append("slow_start")
            # Would deadlock under wave+gather: only released once pair_1 refills!
            await asyncio.wait_for(allow_slow_finish.wait(), timeout=5.0)
            await asyncio.sleep(0.05)
            events.append("slow_end")
            return {
                "verdict": "keep",
                "error": "none",
                "start": "P1",
                "top": "P2",
                "end": "P3",
                "reason": "ok",
            }
        current_line = next(
            line for line in prompt.splitlines() if line.startswith("程序当前划分：")
        )
        if "顶 12-02 20:00 140" in current_line:
            events.append("pair2")
            return {
                "verdict": "reject",
                "error": "bounce",
                "start": "",
                "top": "",
                "end": "",
                "reason": "反抽",
            }
        # pair1 is refilled immediately after pair2 applies, while slow is still active!
        events.append("pair1")
        assert "[rejected]" in prompt
        await asyncio.sleep(0.01)
        allow_slow_finish.set()
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "ok",
        }

    # now=None -> production path: reviewed_at uses real DB now() at insert time.
    report = await run_pending(
        conn, _bn_settings(), provider=staggered_ai, now=None, concurrency=2
    )
    assert report["processed"] == 3
    assert report["verdicts"] == {"reject": 1, "keep": 2}
    # pair2 applied -> pair1 refilled and ran BEFORE slow finished!
    assert events.index("pair2") < events.index("pair1") < events.index("slow_end")

    # Verify reviewed_at reflects real apply order (not identical run_start timestamp)
    times = dict(
        await conn.fetch(
            "SELECT cycle_id, reviewed_at FROM bn.library_cycle_reviews "
            "WHERE cycle_id = ANY($1)",
            [c_slow["id"], c_pair_1["id"], c_pair_2["id"]],
        )
    )
    assert times[c_pair_2["id"]] < times[c_pair_1["id"]] < times[c_slow["id"]]


async def test_run_pending_429_reduces_concurrency_retries_without_error_row(rev_db):
    """Pool halves concurrency on 429 and retries cleanly without writing error rows."""
    conn, symbols, _ = rev_db
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]

    # Seed 8 eligible symbols + 1 symbol that always hits 429 (exhausts backoff)
    ok_syms = [f"RLOK{i}-{uuid4().hex[:5]}-USDT-SWAP" for i in range(8)]
    fail_sym = f"RLFAIL-{uuid4().hex[:5]}-USDT-SWAP"
    all_syms = [*ok_syms, fail_sym]
    symbols.extend(all_syms)

    cycle_ids: dict[str, int] = {}
    for idx, sym in enumerate(all_syms):
        await _write_hourly(conn, sym, bars)
        row = await _insert_complete_cycle(
            conn,
            sym,
            start_at=t0,
            start_price=100.0,
            trigger_at=t0 + (4 + idx) * HOUR,
            extreme_at=t0 + 12 * HOUR,
            extreme_price=160.0,
            low_at=t0 + 24 * HOUR,
            low_price=110.0,
            end_at=t0 + 24 * HOUR,
            evaluated_at=t0 + 72 * HOUR,
            copied_through=t0 + 200 * HOUR,
            snapshot_through=t0 + 200 * HOUR,
        )
        cycle_ids[sym] = row["id"]

    active = 0
    sleep_calls: list[float] = []

    async def fast_sleep(delay: float):
        sleep_calls.append(delay)
        await asyncio.sleep(0.01)

    async def mock_429_provider(cfg, prompt, timeout):
        nonlocal active
        if fail_sym.removesuffix("-USDT-SWAP") in prompt:
            raise RuntimeError(
                "Error 429: Too many requests. Your current concurrency is 6, "
                "which exceeds your concurrency limit of 3"
            )
        active += 1
        try:
            if active > 3:
                raise RuntimeError(
                    f"429 Too many requests. Your current concurrency is {active}, "
                    "which exceeds your concurrency limit of 3"
                )
            await asyncio.sleep(0.02)
            return {
                "verdict": "keep",
                "error": "none",
                "start": "P1",
                "top": "P2",
                "end": "P3",
                "reason": "ok",
            }
        finally:
            active -= 1

    report = await run_pending(
        conn,
        _bn_settings(),
        provider=mock_429_provider,
        now=t0 + 300 * HOUR,
        concurrency=6,
        sleep=fast_sleep,
    )
    assert report["processed"] == 9
    assert report["verdicts"] == {"keep": 8, "error": 1}
    assert report["rate_limit_events"] >= 4
    assert report["final_concurrency"] < 6
    assert len(sleep_calls) >= 4

    # All 8 ok_syms succeeded with ZERO error rows; only fail_sym wrote an error row
    ok_ids = [cycle_ids[s] for s in ok_syms]
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews "
            "WHERE cycle_id = ANY($1) AND verdict = 'error'",
            ok_ids,
        )
        == 0
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews "
            "WHERE cycle_id = ANY($1) AND verdict = 'keep' AND applied IS TRUE",
            ok_ids,
        )
        == 8
    )
    assert (
        await conn.fetchval(
            "SELECT verdict FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            cycle_ids[fail_sym],
        )
        == "error"
    )


async def test_run_pending_deadline_stops_new_calls_and_drains_in_flight(rev_db):
    """Tick deadline stops starting new calls while letting in-flight calls finish."""
    conn, symbols, _ = rev_db
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]
    syms = [f"BUDGET{i}-{uuid4().hex[:5]}-USDT-SWAP" for i in range(3)]
    symbols.extend(syms)

    cycle_ids: list[int] = []
    for idx, sym in enumerate(syms):
        await _write_hourly(conn, sym, bars)
        row = await _insert_complete_cycle(
            conn,
            sym,
            start_at=t0,
            start_price=100.0,
            trigger_at=t0 + (4 + idx) * HOUR,
            extreme_at=t0 + 12 * HOUR,
            extreme_price=160.0,
            low_at=t0 + 24 * HOUR,
            low_price=110.0,
            end_at=t0 + 24 * HOUR,
            evaluated_at=t0 + 72 * HOUR,
            copied_through=t0 + 200 * HOUR,
            snapshot_through=t0 + 200 * HOUR,
        )
        cycle_ids.append(row["id"])

    fake_now = 0.0
    started_count = 0
    both_started = asyncio.Event()
    seen_timeouts: list[float] = []

    def fake_clock() -> float:
        return fake_now

    async def slow_in_flight_ai(cfg, prompt, timeout):
        nonlocal fake_now, started_count
        seen_timeouts.append(timeout)
        started_count += 1
        if started_count == 2:
            fake_now = cycle_review.TICK_BUDGET_SECONDS + 10.0
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=5.0)
        return {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "ok",
        }

    report = await run_pending(
        conn,
        _bn_settings(),
        provider=slow_in_flight_ai,
        now=t0 + 300 * HOUR,
        clock=fake_clock,
        budget_seconds=cycle_review.TICK_BUDGET_SECONDS,
        concurrency=2,
    )
    assert report["processed"] == 2
    assert report["verdicts"] == {"keep": 2}
    assert seen_timeouts == [420.0, 420.0]

    reviewed = await conn.fetchval(
        "SELECT count(*) FROM bn.library_cycle_reviews "
        "WHERE cycle_id = ANY($1) AND verdict = 'keep' AND applied IS TRUE",
        cycle_ids,
    )
    assert reviewed == 2


async def test_export_lease_excludes_active_claims_and_reclaims_after_expiry(rev_db):
    """--export leases claimed cycles for 20m, preserves per-symbol order, reclaims."""
    conn, symbols, _ = rev_db
    s_pair = f"EXPPAIR-{uuid4().hex[:5]}-USDT-SWAP"
    s_solo = f"EXPSOLO-{uuid4().hex[:5]}-USDT-SWAP"
    symbols.extend([s_pair, s_solo])

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]
    await _write_hourly(conn, s_pair, bars)
    await _write_hourly(conn, s_solo, bars)

    c1 = await _insert_complete_cycle(
        conn,
        s_pair,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c2 = await _insert_complete_cycle(
        conn,
        s_pair,
        start_at=t0 + 24 * HOUR,
        start_price=110.0,
        trigger_at=t0 + 28 * HOUR,
        extreme_at=t0 + 36 * HOUR,
        extreme_price=140.0,
        low_at=t0 + 48 * HOUR,
        low_price=95.0,
        end_at=t0 + 48 * HOUR,
        evaluated_at=t0 + 96 * HOUR,
        copied_through=t0 + 220 * HOUR,
        snapshot_through=t0 + 220 * HOUR,
    )
    c3 = await _insert_complete_cycle(
        conn,
        s_solo,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 10 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    t_now = t0 + 300 * HOUR
    # First exporter takes 1 (newest eligible = c2)
    b1 = await cycle_review.export_review_tasks(conn, 1, now=t_now)
    assert len(b1) == 1
    assert b1[0]["cycle_id"] == c2["id"]
    assert b1[0]["attempt"] == 1
    assert b1[0]["stage"] == "initial"
    assert b1[0]["prompt_version"] == cycle_review.PROMPT_VERSION
    assert b1[0]["system_prompt"] == SYSTEM_PROMPT

    # Second concurrent exporter within 30m lease gets ONLY c3 (c2 leased, c1 deferred)
    b2 = await cycle_review.export_review_tasks(
        conn, 3, now=t_now + timedelta(minutes=5)
    )
    assert [item["cycle_id"] for item in b2] == [c3["id"]]
    assert c1["id"] not in [item["cycle_id"] for item in b2]

    # Third exporter at +25m (still inside 30m lease) gets nothing
    b3 = await cycle_review.export_review_tasks(
        conn, 3, now=t_now + timedelta(minutes=25)
    )
    assert b3 == []

    # After 30m lease expires (+36m), both c2 and c3 are reclaimable again
    b4 = await cycle_review.export_review_tasks(
        conn, 3, now=t_now + timedelta(minutes=36)
    )
    assert {item["cycle_id"] for item in b4} == {c2["id"], c3["id"]}


async def test_apply_exported_responses_retry_tiebreaker_cap_and_error(rev_db):
    """--apply-responses handles keep, invalid retry, tie-breaker, cap, and error."""
    conn, symbols, _ = rev_db
    s_keep = f"APKEEP-{uuid4().hex[:5]}-USDT-SWAP"
    s_inv = f"APINV-{uuid4().hex[:5]}-USDT-SWAP"
    s_tb_ok = f"APTBOK-{uuid4().hex[:5]}-USDT-SWAP"
    s_tb_no = f"APTBNO-{uuid4().hex[:5]}-USDT-SWAP"
    s_err = f"APERR-{uuid4().hex[:5]}-USDT-SWAP"
    symbols.extend([s_keep, s_inv, s_tb_ok, s_tb_no, s_err])

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    bars = [
        *(_bar(t0, h, 102.0) for h in range(-120, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 200)),
    ]
    cycles: dict[str, dict] = {}
    for idx, sym in enumerate([s_keep, s_inv, s_tb_ok, s_tb_no, s_err]):
        await _write_hourly(conn, sym, bars)
        cycles[sym] = await _insert_complete_cycle(
            conn,
            sym,
            start_at=t0,
            start_price=100.0,
            trigger_at=t0 + (4 + idx) * HOUR,
            extreme_at=t0 + 12 * HOUR,
            extreme_price=160.0,  # rise_pct=60% >= 50% -> tie-breaker on reject
            low_at=t0 + 24 * HOUR,
            low_price=110.0,
            end_at=t0 + 24 * HOUR,
            evaluated_at=t0 + 72 * HOUR,
            copied_through=t0 + 200 * HOUR,
            snapshot_through=t0 + 200 * HOUR,
        )

    t_now = t0 + 300 * HOUR
    # Export all 5 initial prompts
    batch1 = await cycle_review.export_review_tasks(conn, 10, now=t_now)
    assert len(batch1) == 5

    keep_resp = {
        "verdict": "keep",
        "error": "none",
        "start": "P1",
        "top": "P2",
        "end": "P3",
        "reason": "划分准确",
    }
    rej_resp = {
        "verdict": "reject",
        "error": "bounce",
        "start": "",
        "top": "",
        "end": "",
        "reason": "反弹假周期",
    }
    bad_resp = {"verdict": "not_a_verdict"}

    # Round 1:
    # - s_keep -> applied immediately with claude model
    # - s_inv -> requeued (attempt 2, invalid_retry)
    # - s_tb_ok -> invalid first -> requeued (attempt 2, invalid_retry)
    # - s_tb_no -> high-risk reject -> requeued (attempt 2, tiebreaker)
    # - s_err -> error recorded, claim deleted
    r1 = await cycle_review.apply_exported_responses(
        conn,
        [
            {"cycle_id": cycles[s_keep]["id"], "response": keep_resp},
            {"cycle_id": cycles[s_inv]["id"], "response": bad_resp},
            {"cycle_id": cycles[s_tb_ok]["id"], "response": bad_resp},
            {"cycle_id": cycles[s_tb_no]["id"], "response": rej_resp},
            {"cycle_id": cycles[s_err]["id"], "error": "TimeoutError: 600s"},
        ],
        now=t_now,
    )
    assert r1["applied"] == 2
    assert r1["requeued"] == 3
    assert r1["verdicts"] == {"keep": 1, "error": 1}

    # Verify claude model label stored
    keep_model = await conn.fetchval(
        "SELECT model FROM bn.library_cycle_reviews WHERE cycle_id = $1",
        cycles[s_keep]["id"],
    )
    assert keep_model == cycle_review.CLAUDE_REVIEW_MODEL

    # Round 2 export: picks up the 3 requeued cycles at attempt=2
    batch2 = await cycle_review.export_review_tasks(conn, 10, now=t_now)
    by_id2 = {item["cycle_id"]: item for item in batch2}
    assert set(by_id2) == {
        cycles[s_inv]["id"],
        cycles[s_tb_ok]["id"],
        cycles[s_tb_no]["id"],
    }
    assert by_id2[cycles[s_inv]["id"]]["attempt"] == 2
    assert by_id2[cycles[s_inv]["id"]]["stage"] == "invalid_retry"
    assert by_id2[cycles[s_tb_ok]["id"]]["attempt"] == 2
    assert by_id2[cycles[s_tb_ok]["id"]]["stage"] == "invalid_retry"
    assert by_id2[cycles[s_tb_no]["id"]]["attempt"] == 2
    assert by_id2[cycles[s_tb_no]["id"]]["stage"] == "tiebreaker"

    # Round 2 apply:
    # - s_inv -> still invalid -> finalized as verdict='invalid'
    # - s_tb_ok -> valid high-risk reject -> requeued for attempt 3 (tiebreaker)
    # - s_tb_no -> keep disagrees with reject -> downgraded to keep and applied
    r2 = await cycle_review.apply_exported_responses(
        conn,
        [
            {"cycle_id": cycles[s_inv]["id"], "response": bad_resp},
            {"cycle_id": cycles[s_tb_ok]["id"], "response": rej_resp},
            {"cycle_id": cycles[s_tb_no]["id"], "response": keep_resp},
        ],
        now=t_now,
    )
    assert r2["applied"] == 2
    assert r2["requeued"] == 1
    assert r2["verdicts"] == {"invalid": 1, "keep": 1}

    # Round 3 export: ONLY s_tb_ok at attempt=3, stage="tiebreaker"
    batch3 = await cycle_review.export_review_tasks(conn, 10, now=t_now)
    assert len(batch3) == 1
    assert batch3[0]["cycle_id"] == cycles[s_tb_ok]["id"]
    assert batch3[0]["attempt"] == 3
    assert batch3[0]["stage"] == "tiebreaker"

    # Round 3 apply: agrees on reject -> finalized as rejected (attempt cap = 3)
    r3 = await cycle_review.apply_exported_responses(
        conn,
        [{"cycle_id": cycles[s_tb_ok]["id"], "response": rej_resp}],
        now=t_now,
    )
    assert r3["applied"] == 1
    assert r3["requeued"] == 0
    assert r3["verdicts"] == {"reject": 1}

    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1",
            cycles[s_tb_ok]["id"],
        )
        == "rejected"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1",
            cycles[s_tb_no]["id"],
        )
        == "complete"
    )
    assert (
        await conn.fetchval("SELECT count(*) FROM bn.library_cycle_review_claims") == 0
    )


async def test_recheck_scans_applied_adjust_for_rebound_and_apply_exported_rebound(
    rev_db,
):
    """--recheck scans applied adjust for 7d rebound; export/apply enforces it too."""
    conn, symbols, _ = rev_db
    s_reb = f"REBADJ-{uuid4().hex[:6]}-USDT-SWAP"
    s_pump = f"PMPADJ-{uuid4().hex[:6]}-USDT-SWAP"
    s_new = f"NEWADJ-{uuid4().hex[:6]}-USDT-SWAP"
    s_exp = f"REBEXP-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_reb, s_pump, s_new, s_exp])

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now = t0 + 300 * HOUR

    # Peak 0.058 at -140h (between 5d and 7d before start): proves 7d bar fetch.
    prior_168h = [
        _bar(t0, h, 0.058 if h == -140 else (0.044 if h == -1 else 0.050))
        for h in range(-168, 0)
    ]
    reb_bars = [
        *prior_168h,
        _bar(t0, 0, 0.040),
        _bar(t0, 12, 0.0519),
        _bar(t0, 24, 0.042),
        *(_bar(t0, h, 0.043) for h in range(25, 200)),
    ]
    pump_bars = [
        *prior_168h,
        _bar(t0, 0, 0.040),
        _bar(t0, 12, 0.066),
        _bar(t0, 24, 0.046),
        *(_bar(t0, h, 0.047) for h in range(25, 200)),
    ]
    new_bars = [
        *(_bar(t0, h, 0.080) for h in range(-48, 0)),
        _bar(t0, 0, 0.040),
        _bar(t0, 12, 0.0519),
        _bar(t0, 24, 0.042),
        *(_bar(t0, h, 0.043) for h in range(25, 200)),
    ]
    await _write_hourly(conn, s_reb, reb_bars)
    await _write_hourly(conn, s_pump, pump_bars)
    await _write_hourly(conn, s_new, new_bars)
    await _write_hourly(conn, s_exp, reb_bars)

    async def _seed_cycle(sym: str, top_p: float, low_p: float) -> dict:
        return await _insert_complete_cycle(
            conn,
            sym,
            start_at=t0,
            start_price=0.040,
            trigger_at=t0 + 4 * HOUR,
            extreme_at=t0 + 12 * HOUR,
            extreme_price=top_p,
            low_at=t0 + 24 * HOUR,
            low_price=low_p,
            end_at=t0 + 24 * HOUR,
            evaluated_at=t0 + 72 * HOUR,
            copied_through=t0 + 200 * HOUR,
            snapshot_through=t0 + 200 * HOUR,
        )

    c_reb = await _seed_cycle(s_reb, 0.0519, 0.042)
    c_pump = await _seed_cycle(s_pump, 0.066, 0.046)
    c_new = await _seed_cycle(s_new, 0.0519, 0.042)
    c_exp = await _seed_cycle(s_exp, 0.0519, 0.042)

    for cyc, sym in ((c_reb, s_reb), (c_pump, s_pump), (c_new, s_new)):
        await conn.execute(
            "INSERT INTO bn.library_cycle_reviews "
            "(cycle_id, symbol, trigger_at, verdict, error, model, prompt_version, "
            "raw, applied) VALUES "
            "($1, $2, $3, 'adjust', 'start', 'deepseek-v4-pro', 'cycle-review-v3', "
            "$4::jsonb, TRUE)",
            cyc["id"],
            sym,
            cyc["trigger_at"],
            json.dumps({"calls": [{"response": {"verdict": "adjust"}}]}),
        )

    # 1) --recheck --dry-run scans all 3 applied adjust reviews and flags only s_reb
    dry = await cycle_review.recheck_reviews(conn, now=now, dry_run=True)
    assert dry["scanned"] == 3
    assert dry["rejected_rule_fail"] == 1
    assert dry["kept"] == 2
    assert dry["details"][0]["symbol"] == s_reb
    assert dry["details"][0]["error"] == "rebound"
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_reb["id"]
        )
        == "complete"
    )

    # 2) --recheck apply rejects s_reb with error='rebound', keeps s_pump and s_new
    applied = await cycle_review.recheck_reviews(conn, now=now, dry_run=False)
    assert applied["scanned"] == 3
    assert applied["rejected_rule_fail"] == 1
    assert applied["kept"] == 2
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_reb["id"]
        )
        == "rejected"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_pump["id"]
        )
        == "complete"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_new["id"]
        )
        == "complete"
    )
    reb_rev = await conn.fetchrow(
        "SELECT verdict, error, reason FROM bn.library_cycle_reviews "
        "WHERE cycle_id = $1 AND applied IS TRUE",
        c_reb["id"],
    )
    assert reb_rev["verdict"] == "reject"
    assert reb_rev["error"] == "rebound"
    assert "0.0519" in reb_rev["reason"]
    assert "0.058" in reb_rev["reason"]

    # 3) export + apply_exported_responses also fetches 7d prior bars and rejects
    #    s_exp with error='rebound' even when host Claude responds keep.
    exported = await cycle_review.export_review_tasks(conn, 10, now=now)
    assert [e["cycle_id"] for e in exported] == [c_exp["id"]]
    assert exported[0]["prompt_version"] == "cycle-review-v7"
    res_exp = await cycle_review.apply_exported_responses(
        conn,
        [
            {
                "cycle_id": c_exp["id"],
                "response": {
                    "verdict": "keep",
                    "error": "none",
                    "start": "P1",
                    "top": "P2",
                    "end": "P3",
                    "reason": "ok",
                },
            }
        ],
        now=now,
    )
    assert res_exp["applied"] == 1
    assert res_exp["verdicts"] == {"reject": 1}
    exp_rev = await conn.fetchrow(
        "SELECT verdict, error, reason FROM bn.library_cycle_reviews "
        "WHERE cycle_id = $1 AND applied IS TRUE",
        c_exp["id"],
    )
    assert exp_rev["verdict"] == "reject"
    assert exp_rev["error"] == "rebound"
    assert "0.0519" in exp_rev["reason"]
    assert "0.058" in exp_rev["reason"]


async def test_binance_completed_routes_hide_unreviewed_cycles_and_keep_open_unchanged(
    rev_db,
):
    """Binance 已完成 list/stats/detail show only applied keep/adjust reviews."""
    import httpx
    from fastapi import FastAPI

    from backend.api.dependencies import get_db
    from backend.api.routes.library_cycles import router

    conn, symbols, _ = rev_db
    syms = {
        k: f"HIDE{k.upper()}-{uuid4().hex[:5]}-USDT-SWAP"
        for k in (
            "keep",
            "adj",
            "unrev",
            "err",
            "inv",
            "unapp",
            "rej",
            "open_ok",
            "open_reb",
        )
    }
    symbols.extend(syms.values())

    t0 = LIVE_HOURLY_START + 48 * HOUR
    bars = [*(_bar(t0, h, 100.0) for h in range(-120, 0)), *_wave_bars(t0)]
    for sym in syms.values():
        await _write_hourly(conn, sym, bars)

    async def _seed(
        sym: str, *, extreme_price: float = 160.0, status: str = "complete"
    ):
        return await _insert_complete_cycle(
            conn,
            sym,
            start_at=t0,
            start_price=100.0,
            trigger_at=t0 + 4 * HOUR,
            extreme_at=t0 + 12 * HOUR,
            extreme_price=extreme_price,
            low_at=t0 + 24 * HOUR,
            low_price=110.0,
            end_at=t0 + 24 * HOUR,
            evaluated_at=t0 + 72 * HOUR,
            copied_through=t0 + 200 * HOUR,
            snapshot_through=t0 + 200 * HOUR,
            status=status,
        )

    c_keep = await _seed(syms["keep"], extreme_price=160.0)  # +60%
    c_adj = await _seed(syms["adj"], extreme_price=250.0)  # +150%
    c_unrev = await _seed(syms["unrev"], extreme_price=160.0)
    c_err = await _seed(syms["err"], extreme_price=160.0)
    c_inv = await _seed(syms["inv"], extreme_price=160.0)
    c_unapp = await _seed(syms["unapp"], extreme_price=160.0)
    c_rej = await _seed(syms["rej"], extreme_price=160.0, status="rejected")

    for cyc, sym, verdict, applied in (
        (c_keep, syms["keep"], "keep", True),
        (c_adj, syms["adj"], "adjust", True),
        (c_err, syms["err"], "error", False),
        (c_inv, syms["inv"], "invalid", False),
        (c_unapp, syms["unapp"], "keep", False),
        (c_rej, syms["rej"], "reject", True),
    ):
        await conn.execute(
            "INSERT INTO bn.library_cycle_reviews "
            "(cycle_id, symbol, trigger_at, verdict, error, model, "
            "prompt_version, applied) VALUES "
            "($1, $2, $3, $4, 'none', 'claude-opus-5-5', 'cycle-review-v4', $5)",
            cyc["id"],
            sym,
            cyc["trigger_at"],
            verdict,
            applied,
        )

    # Open cycles: one passed Decision 64 gate, one gated rebound (open unchanged)
    for sym, prior_hi, brk in (
        (syms["open_ok"], 100.0, t0 + 4 * HOUR),
        (syms["open_reb"], 200.0, None),
    ):
        await conn.execute(
            """
            INSERT INTO bn.library_cycles (
                symbol, direction, kind, status,
                start_at, start_price, trigger_at,
                extreme_at, extreme_price, evaluated_at,
                move_pct, prior_high_close, breakout_at, sources
            ) VALUES (
                $1, 'up', 'fast', 'open',
                $2, 100.0, $3,
                $4, 160.0, $4,
                0.6, $5, $6, ARRAY['detector']
            )
            """,
            sym,
            t0,
            t0 + 4 * HOUR,
            t0 + 12 * HOUR,
            prior_hi,
            brk,
        )

    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance")
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: conn

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        listed = (await client.get("/library/cycles")).json()
        assert listed["total"] == 2
        assert {item["id"] for item in listed["cycles"]} == {
            c_keep["id"],
            c_adj["id"],
        }

        stats = (await client.get("/library/cycles/stats")).json()
        assert stats["total"] == 2
        assert sum(b["count"] for b in stats["by_rise"]) == 2
        assert stats["open"]["total"] == 1

        assert (await client.get(f"/library/cycles/{c_keep['id']}")).status_code == 200
        assert (await client.get(f"/library/cycles/{c_adj['id']}")).status_code == 200
        for hidden in (c_unrev, c_err, c_inv, c_unapp, c_rej):
            assert (
                await client.get(f"/library/cycles/{hidden['id']}")
            ).status_code == 404


def test_30d_far_context_aggregation_short_history_and_unchanged_limits():
    """30d context: <=138 4h OHLC+vol bars, short-history note, unchanged rules."""
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    now = t0 + 100 * HOUR

    # 1) Full 30 days (720h) before start + wave bars.
    #    Use known OHLC + volume in first 4h bucket [-720..-717] to verify aggregation.
    full_prior = []
    for h in range(-720, 0):
        if h == -720:
            full_prior.append(
                {
                    "hour": t0 + h * HOUR,
                    "open": 10.0,
                    "high": 12.0,
                    "low": 9.5,
                    "close": 11.0,
                    "volume_usd": 100_000.0,
                }
            )
        elif h == -719:
            full_prior.append(
                {
                    "hour": t0 + h * HOUR,
                    "open": 11.0,
                    "high": 15.0,
                    "low": 10.5,
                    "close": 14.0,
                    "volume_usd": 250_000.0,
                }
            )
        elif h == -718:
            full_prior.append(
                {
                    "hour": t0 + h * HOUR,
                    "open": 14.0,
                    "high": 14.5,
                    "low": 8.0,
                    "close": 9.0,
                    "volume_usd": 150_000.0,
                }
            )
        elif h == -717:
            full_prior.append(
                {
                    "hour": t0 + h * HOUR,
                    "open": 9.0,
                    "high": 11.5,
                    "low": 8.5,
                    "close": 10.5,
                    "volume_usd": 500_000.0,
                }
            )
        else:
            # Far context has a huge spike at -500h (200.0) that MUST NOT affect
            # the 7-day rebound rule or create movable pivots!
            p = 200.0 if h == -500 else 100.0
            full_prior.append({**_bar(t0, h, p), "volume_usd": 200_000.0})

    bars_30d = [*full_prior, *_wave_bars(t0)]
    cyc = _sample_cycle(t0)

    agg = cycle_review.aggregate_far_context_4h(bars_30d, t0, cutoff=now)
    assert len(agg) == 138  # exactly 23 days * 6 4h bars
    assert agg[0]["hour"] == t0 - 720 * HOUR
    assert agg[0]["open"] == pytest.approx(10.0)
    assert agg[0]["high"] == pytest.approx(15.0)
    assert agg[0]["low"] == pytest.approx(8.0)
    assert agg[0]["close"] == pytest.approx(10.5)
    assert agg[0]["volume_usd"] == pytest.approx(1_000_000.0)

    prompt, pivots, all_bars = build_review_prompt(cyc, bars_30d, [], now=now)
    assert "起涨前 8–30 天背景，4 小时 K 线，只作背景，不得把起点挪到这里" in prompt
    assert "前置数据只有" not in prompt
    assert "10 15 8 10.5 1.00M" in prompt
    # Pivots stay strictly in [start - 7d, end] (far context cannot be picked as start)
    assert all(p.time >= t0 - 7 * DAY for p in pivots)
    # 7-day rebound rule unchanged: -500h spike (200) is >7d old, so top 160 passes!
    ok_base, _, _ = cycle_review.check_detector_baseline(cyc, all_bars)
    assert ok_base is True

    # Validation limits unchanged: moving start >48h earlier still fails!
    early_bars = [
        *(_bar(t0, h, 100.0) for h in range(-168, -72)),
        _bar(t0, -72, 80.0),
        *(_bar(t0, h, 100.0) for h in range(-71, 0)),
        *_wave_bars(t0),
    ]
    _, e_pivs, e_tuples = build_review_prompt(cyc, early_bars, [], now=now)
    piv_early = next(
        f"P{i}"
        for i, p in enumerate(e_pivs, 1)
        if p.kind == "L" and p.time == t0 - 72 * HOUR
    )
    piv_top = next(
        f"P{i}"
        for i, p in enumerate(e_pivs, 1)
        if p.kind == "H" and p.time == t0 + 12 * HOUR
    )
    piv_end = next(
        f"P{i}"
        for i, p in enumerate(e_pivs, 1)
        if p.kind == "L" and p.time == t0 + 24 * HOUR
    )
    res_early = validate_and_snap_verdict(
        cyc,
        {
            "verdict": "adjust",
            "error": "start",
            "start": piv_early,
            "top": piv_top,
            "end": piv_end,
            "reason": "too early",
        },
        e_pivs,
        e_tuples,
        now=now,
    )
    assert res_early.valid is False
    assert res_early.validation_error == "start_moved_too_early"

    # 2) Short history (15 days before start): shows existing 8d far context + notice
    bars_15d = [
        *({**_bar(t0, h, 100.0), "volume_usd": 50_000.0} for h in range(-360, 0)),
        *_wave_bars(t0),
    ]
    agg_15 = cycle_review.aggregate_far_context_4h(bars_15d, t0, cutoff=now)
    assert len(agg_15) == 48  # (15 - 7) * 6 = 48 4h bars
    prompt_15, _, _ = build_review_prompt(cyc, bars_15d, [], now=now)
    assert "起涨前 8–30 天背景，4 小时 K 线，只作背景，不得把起点挪到这里" in prompt_15
    assert "前置数据只有 15 天" in prompt_15

    # 3) Very short history (5 days before start): states notice with no far bars
    bars_5d = [
        *({**_bar(t0, h, 100.0), "volume_usd": 50_000.0} for h in range(-120, 0)),
        *_wave_bars(t0),
    ]
    prompt_5, _, _ = build_review_prompt(cyc, bars_5d, [], now=now)
    assert "前置数据只有 5 天" in prompt_5


async def test_load_cycle_context_reads_30d_bars_and_keeps_neighbours_window(rev_db):
    """_load_cycle_context loads 30d prior bars while keeping neighbours at 9d."""
    conn, symbols, _ = rev_db
    sym = f"CTX30D-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)

    t0 = LIVE_HOURLY_START + 800 * HOUR
    now = t0 + 300 * HOUR
    bars = [
        *(_bar(t0, h, 100.0) for h in range(-720, 0)),
        *_wave_bars(t0),
        *(_bar(t0, h, 105.0) for h in range(61, 220)),
    ]
    await _write_hourly(conn, sym, bars)

    # An older neighbour 20 days before start (outside PRIOR_BAR_PAD=9d)
    await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0 - 22 * DAY,
        start_price=100.0,
        trigger_at=t0 - 22 * DAY + 4 * HOUR,
        extreme_at=t0 - 21 * DAY,
        extreme_price=140.0,
        low_at=t0 - 20 * DAY,
        low_price=100.0,
        end_at=t0 - 20 * DAY,
        evaluated_at=t0 - 18 * DAY,
        copied_through=t0 - 10 * DAY,
        snapshot_through=t0 - 10 * DAY,
    )
    target = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    loaded_bars, loaded_nbs = await cycle_review._load_cycle_context(conn, target, now)
    assert loaded_bars[0]["hour"] == t0 - 30 * DAY
    assert "volume_usd" in loaded_bars[0]
    assert loaded_nbs == []  # 20d-old neighbour stays outside unchanged 9d window

    exported = await cycle_review.export_review_tasks(conn, 5, now=now)
    target_exp = next(e for e in exported if e["cycle_id"] == target["id"])
    assert target_exp["prompt_version"] == "cycle-review-v7"
    assert (
        "起涨前 8–30 天背景，4 小时 K 线，只作背景，不得把起点挪到这里"
        in target_exp["user_prompt"]
    )
    assert "前置数据只有" not in target_exp["user_prompt"]


def test_prior_14d_soft_context_line_conditions_and_wicks():
    """Soft 14d prior-high context line: thresholds, close-vs-high, wick exclusion."""
    assert cycle_review.REBOUND_LOOKBACK == 7 * DAY
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)

    def _cycle(*, start_p: float = 100.0, top_p: float = 135.0, rise_pct: float = 35.0):
        return {
            "id": 273,
            "symbol": "IDOL-USDT-SWAP",
            "status": "complete",
            "start_at": t0,
            "start_price": start_p,
            "trigger_at": t0 + 2 * HOUR,
            "extreme_at": t0 + 12 * HOUR,
            "extreme_price": top_p,
            "top_at": t0 + 12 * HOUR,
            "top_price": top_p,
            "low_at": t0 + 24 * HOUR,
            "low_price": 105.0,
            "end_at": t0 + 24 * HOUR,
            "rise_pct": rise_pct,
            "fall_pct": 22.2,
        }

    def _base_bars(*, top_high: float = 135.0, top_close: float = 130.0):
        # Quiet 7d base (closes <= 120 so 7d rebound rule passes cleanly)
        rows = [_bar(t0, h, 105.0) for h in range(-168, 0)]
        rows.extend(
            [
                _bar(t0, 0, 100.0),
                _bar(t0, 6, 118.0),
                _bar(t0, 12, top_close, open_p=126.0, high=top_high, low=125.0),
                _bar(t0, 18, 112.0),
                _bar(t0, 24, 105.0),
            ]
        )
        return rows

    # 1) Both conditions hold (prior 14d close 156 >= 130 * 1.15=149.5, rise 35% < 50%)
    bars_trigger = [_bar(t0, -240, 156.0), *_base_bars()]
    prompt, _, _ = build_review_prompt(_cycle(rise_pct=35.0), bars_trigger)
    assert (
        "14-day prior high close 156 is 20% above this cycle's top; "
        "the rise may be a dead-cat bounce inside a longer downtrend; "
        "judge with the 30-day context "
        "(reject if it is a bounce, keep if it is an independent pump)."
    ) in prompt
    # Soft hint only: 7d hard baseline check still passes cleanly.
    ok, _, _ = cycle_review.check_detector_baseline(
        _cycle(rise_pct=35.0), cycle_review._bar_tuples(bars_trigger)
    )
    assert ok is True

    # 2) Absent when rise_pct >= 50 (even though prior 14d close is +20% above top)
    prompt_big_rise, _, _ = build_review_prompt(_cycle(rise_pct=50.0), bars_trigger)
    assert "14-day prior high close" not in prompt_big_rise

    # 3) Absent when prior 14d close < 1.15 * top_close (148 < 149.5)
    bars_below_ratio = [_bar(t0, -240, 148.0), *_base_bars()]
    prompt_low_prior, _, _ = build_review_prompt(
        _cycle(rise_pct=35.0), bars_below_ratio
    )
    assert "14-day prior high close" not in prompt_low_prior

    # 4) Uses close, not high:
    #    4a) Prior bar high=170 but close=140 (< 149.5) -> absent
    bars_prior_high_only = [
        _bar(t0, -240, 140.0, open_p=139.0, high=170.0, low=138.0),
        *_base_bars(),
    ]
    prompt_prior_hi, _, _ = build_review_prompt(
        _cycle(rise_pct=35.0), bars_prior_high_only
    )
    assert "14-day prior high close" not in prompt_prior_hi

    #    4b) Top bar has high=136 (> top_close=130) and non-wick (136 <= 130*1.05):
    #        prior close 151 >= 130*1.15 (149.5) but < 136*1.15 (156.4) -> appears!
    bars_top_close = [
        _bar(t0, -240, 151.0),
        *_base_bars(top_high=136.0, top_close=130.0),
    ]
    prompt_top_close, _, _ = build_review_prompt(_cycle(rise_pct=35.0), bars_top_close)
    assert (
        "14-day prior high close 151 is 16% above this cycle's top" in prompt_top_close
    )

    # 5) Wick bar in prior 14d is NOT counted (even when its close >= 1.15 * top_close):
    #    5a) Upper-wick bar: high=175 > max(open,close)*1.05 = 160*1.05 = 168
    bars_upper_wick = [
        _bar(t0, -240, 160.0, open_p=158.0, high=175.0, low=157.0),
        *_base_bars(),
    ]
    prompt_uwick, _, _ = build_review_prompt(_cycle(rise_pct=35.0), bars_upper_wick)
    assert "14-day prior high close" not in prompt_uwick

    #    5b) Lower-wick bar: min(open,close)=158 > low*1.05 = 140*1.05 = 147
    bars_lower_wick = [
        _bar(t0, -240, 160.0, open_p=158.0, high=161.0, low=140.0),
        *_base_bars(),
    ]
    prompt_lwick, _, _ = build_review_prompt(_cycle(rise_pct=35.0), bars_lower_wick)
    assert "14-day prior high close" not in prompt_lwick

    # 6) Older than 14 days (e.g. 20 days ago) does not trigger the 14d line
    bars_20d = [_bar(t0, -480, 200.0), *_base_bars()]
    prompt_20d, _, _ = build_review_prompt(_cycle(rise_pct=35.0), bars_20d)
    assert "14-day prior high close" not in prompt_20d


def test_parse_cycle_ids_and_cli_arg():
    assert cycle_review.parse_cycle_ids(None) is None
    assert cycle_review.parse_cycle_ids("273, 481, 194, 273") == [273, 481, 194]
    args = cycle_review.arguments(["--export", "10", "--cycle-ids", "273,481,194"])
    assert args.export == 10
    assert args.cycle_ids == "273,481,194"
    with pytest.raises(ValueError):
        cycle_review.parse_cycle_ids("")
    with pytest.raises(ValueError):
        cycle_review.parse_cycle_ids("273,abc")
    with pytest.raises(ValueError):
        cycle_review.parse_cycle_ids("0")


async def test_export_and_apply_targeted_cycle_ids_rereview(rev_db):
    """--cycle-ids exports reviewed cycles with v6 prompt and supersedes applied."""
    conn, symbols, _ = rev_db
    s_bounce = f"RE14B-{uuid4().hex[:6]}-USDT-SWAP"
    s_pump = f"RE14P-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_bounce, s_pump])

    t0 = LIVE_HOURLY_START + 40 * DAY
    now = t0 + 10 * DAY

    # s_bounce: +35% pump with a 10d-earlier non-wick close 156 (+20% > top close 130)
    bounce_bars = [
        *(_bar(t0, h, 156.0 if h == -240 else 105.0) for h in range(-360, 0)),
        _bar(t0, 0, 100.0),
        _bar(t0, 6, 118.0),
        _bar(t0, 12, 130.0, open_p=126.0, high=135.0, low=125.0),
        _bar(t0, 18, 112.0),
        _bar(t0, 24, 105.0),
    ]
    await _write_hourly(conn, s_bounce, bounce_bars)

    # s_pump: +70% independent pump (no 14d warning)
    pump_bars = [
        *(_bar(t0, h, 105.0) for h in range(-360, 0)),
        _bar(t0, 0, 100.0),
        _bar(t0, 6, 135.0),
        _bar(t0, 12, 170.0),
        _bar(t0, 18, 130.0),
        _bar(t0, 24, 110.0),
    ]
    await _write_hourly(conn, s_pump, pump_bars)

    c_bounce = await _insert_complete_cycle(
        conn,
        s_bounce,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 2 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=135.0,
        low_at=t0 + 24 * HOUR,
        low_price=105.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c_pump = await _insert_complete_cycle(
        conn,
        s_pump,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 2 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=170.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )

    # Seed prior applied v5 keep reviews on both cycles
    for cyc in (c_bounce, c_pump):
        await conn.execute(
            "INSERT INTO bn.library_cycle_reviews "
            "(cycle_id, symbol, trigger_at, verdict, error, model, "
            "prompt_version, applied) "
            "VALUES ($1, $2, $3, 'keep', 'none', 'claude-opus-5-5', "
            "'cycle-review-v5', TRUE)",
            cyc["id"],
            cyc["symbol"],
            cyc["trigger_at"],
        )

    # Normal export skips already-reviewed cycles
    assert await cycle_review.export_review_tasks(conn, 10, now=now) == []

    # Targeted export claims both in order with v6 + soft 14d hint on c_bounce only.
    exported = await cycle_review.export_review_tasks(
        conn, 10, cycle_ids=[c_bounce["id"], c_pump["id"]], now=now
    )
    assert [e["cycle_id"] for e in exported] == [c_bounce["id"], c_pump["id"]]
    assert all(e["prompt_version"] == "cycle-review-v7" for e in exported)
    assert all(e["is_rereview"] is True for e in exported)
    assert (
        "14-day prior high close 156 is 20% above this cycle's top"
        in (exported[0]["user_prompt"])
    )
    assert "14-day prior high close" not in exported[1]["user_prompt"]

    # Apply via the normal --apply-responses path (claim carries force_rereview).
    report = await cycle_review.apply_exported_responses(
        conn,
        [
            {
                "cycle_id": c_bounce["id"],
                "response": {
                    "verdict": "reject",
                    "error": "bounce",
                    "start": "",
                    "top": "",
                    "end": "",
                    "reason": "14天前高远高于本轮顶点，属于下跌途中的反抽",
                },
            },
            {
                "cycle_id": c_pump["id"],
                "response": {
                    "verdict": "keep",
                    "error": "none",
                    "start": "P1",
                    "top": "P2",
                    "end": "P3",
                    "reason": "独立拉升周期，边界准确",
                },
            },
        ],
        now=now,
    )
    assert report["applied"] == 2
    assert report["verdicts"] == {"reject": 1, "keep": 1}

    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_bounce["id"]
        )
        == "rejected"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycles WHERE id = $1", c_pump["id"]
        )
        == "complete"
    )

    # Prior v5 reviews preserved with applied=FALSE; new v6 reviews applied=TRUE
    for cid, expected_verdict in ((c_bounce["id"], "reject"), (c_pump["id"], "keep")):
        revs = await conn.fetch(
            "SELECT verdict, prompt_version, applied FROM bn.library_cycle_reviews "
            "WHERE cycle_id = $1 ORDER BY id ASC",
            cid,
        )
        assert [(r["verdict"], r["prompt_version"], r["applied"]) for r in revs] == [
            ("keep", "cycle-review-v5", False),
            (expected_verdict, "cycle-review-v7", True),
        ]
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_review_claims "
            "WHERE cycle_id = ANY($1::bigint[])",
            [c_bounce["id"], c_pump["id"]],
        )
        == 0
    )


def test_binding_user_flag_prompt_and_merge_next_validation():
    """Part C unit: binding prompt, superseded filter, and merge_next guardrails."""
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    bars = _wave_bars(t0)
    cyc = _sample_cycle(t0)
    next_open = {
        "id": 102,
        "symbol": "TEST-USDT-SWAP",
        "status": "open",
        "start_at": t0 + 24 * HOUR,
        "start_price": 110.0,
        "trigger_at": t0 + 30 * HOUR,
        "extreme_at": t0 + 36 * HOUR,
        "extreme_price": 195.0,
        "top_at": t0 + 36 * HOUR,
        "top_price": 195.0,
        "low_at": None,
        "low_price": None,
        "end_at": None,
    }
    superseded_nb = {
        "id": 103,
        "symbol": "TEST-USDT-SWAP",
        "status": "superseded",
        "start_at": t0 + 24 * HOUR,
        "start_price": 108.0,
        "trigger_at": t0 + 28 * HOUR,
        "extreme_at": t0 + 32 * HOUR,
        "extreme_price": 170.0,
        "top_at": t0 + 32 * HOUR,
        "top_price": 170.0,
        "low_at": t0 + 34 * HOUR,
        "low_price": 100.0,
        "end_at": t0 + 34 * HOUR,
    }
    prompt, pivots, kept_bars = build_review_prompt(
        cyc,
        bars,
        [superseded_nb, next_open],
        now=t0 + 60 * HOUR,
        user_feedback={"note": "跌完又反弹了", "prev_verdict": "adjust"},
    )
    assert "权威纠偏" in prompt
    assert "绝不能返回 keep" in prompt
    assert "merge_next" in prompt
    assert "195" in prompt
    assert "[superseded]" not in prompt

    merge_resp = {
        "verdict": "merge_next",
        "error": "end",
        "start": "",
        "top": "",
        "end": "",
        "reason": "急跌后立刻反弹创出新高，与下一周期合并",
    }

    # Forbidden without open user feedback
    r_no_fb = validate_and_snap_verdict(
        cyc,
        merge_resp,
        pivots,
        kept_bars,
        [next_open],
        now=t0 + 60 * HOUR,
        has_open_user_feedback=False,
    )
    assert r_no_fb.valid is False
    assert r_no_fb.validation_error == "merge_next_requires_user_feedback"

    # Forbidden when next cycle is > 48h after this.end_at or rejected/superseded
    far_next = {**next_open, "start_at": t0 + 73 * HOUR}
    rej_next = {**next_open, "status": "rejected", "end_at": t0 + 40 * HOUR}
    for bad_nbs in ([], [far_next], [rej_next], [superseded_nb]):
        r_bad = validate_and_snap_verdict(
            cyc,
            merge_resp,
            pivots,
            kept_bars,
            bad_nbs,
            now=t0 + 80 * HOUR,
            has_open_user_feedback=True,
        )
        assert r_bad.valid is False
        assert r_bad.validation_error == "merge_next_no_eligible_next_cycle"

    # Allowed under open user feedback with eligible open/complete next within 48h
    r_ok = validate_and_snap_verdict(
        cyc,
        merge_resp,
        pivots,
        kept_bars,
        [superseded_nb, next_open],
        now=t0 + 60 * HOUR,
        has_open_user_feedback=True,
    )
    assert r_ok.valid is True
    assert r_ok.verdict == "merge_next"
    assert r_ok.merge_next_cycle_id == 102


async def test_merge_next_into_open_cycle_guard_eligibility_and_undo(rev_db):
    """Part C DB: merge_next (open next), detector guard, post-close review, undo."""
    conn, symbols, _ = rev_db
    sym = f"MNOPEN-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now_merge = t0 + 120 * HOUR

    # Build hourly bars: pump 100->160, crash to 95 at h24, rebound to 200 at h36,
    # then later drop below 100 at h125 and stay below for >48h -> completes!
    bars = [_bar(t0, h, 100.0) for h in range(-168, 1)]
    bars.extend(_wave_bars(t0)[1:36])
    bars.append(_bar(t0, 36, 195.0, high=200.0, low=150.0))
    for h in range(37, 122):
        bars.append(_bar(t0, h, 165.0, high=175.0, low=155.0))
    await _write_hourly(conn, sym, bars)
    await _write_minute(conn, sym, t0 + 12 * HOUR, 160.0)
    await _write_minute(conn, sym, t0 + 36 * HOUR, 200.0)

    c1 = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=160.0,
        low_at=t0 + 24 * HOUR,
        low_price=95.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 40 * HOUR,
        copied_through=t0 + 200 * HOUR,
        snapshot_through=t0 + 200 * HOUR,
    )
    c2 = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at,
            move_pct, hours_up, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 95.0, $3, $3, 200.0, $4,
            1.105, 12, ARRAY['detector']
        ) RETURNING *
        """,
        sym,
        t0 + 24 * HOUR,
        t0 + 36 * HOUR,
        t0 + 120 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_analyses (cycle_id, status) "
        "VALUES ($1, 'pending')",
        c1["id"],
    )
    await conn.execute(
        "UPDATE bn.library_cycles "
        "SET fall_type = 'f1_waterfall', rise_type = 's1_slow' "
        "WHERE id = $1",
        c1["id"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '跌完又反弹了，应该合并')",
        c1["id"],
        sym,
        c1["trigger_at"],
    )

    exported = await cycle_review.export_review_tasks(conn, 10, now=now_merge)
    assert [e["cycle_id"] for e in exported] == [c1["id"]]
    assert "权威纠偏" in exported[0]["user_prompt"]
    assert "200" in exported[0]["user_prompt"]

    report = await cycle_review.apply_exported_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "response": {
                    "verdict": "merge_next",
                    "error": "end",
                    "start": "",
                    "top": "",
                    "end": "",
                    "reason": "按用户反馈与后续进行中周期合并",
                },
            }
        ],
        now=now_merge,
    )
    assert report["applied"] == 1
    assert report["verdicts"] == {"merge_next": 1}

    c1_open = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    c2_sup = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c2["id"]
    )
    assert c1_open["status"] == "open"
    assert c1_open["start_at"] == t0
    assert c1_open["extreme_at"] == t0 + 36 * HOUR
    assert c1_open["extreme_price"] == pytest.approx(200.0)
    assert c1_open["end_at"] is None
    assert c1_open["low_at"] is None
    assert c1_open["low_price"] is None
    assert c1_open["fall_pct"] is None
    assert c1_open["hours_down"] is None
    assert c1_open["fall_type"] is None
    assert c1_open["rise_type"] is None
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            c1["id"],
        )
        == 0
    )
    assert c2_sup["status"] == "superseded"
    assert c2_sup["end_at"] is not None
    assert "superseded_detector" in c2_sup["sources"]
    assert "detector" not in c2_sup["sources"]

    # 1) Undo restores BOTH c1 (complete) and c2 (open) atomically
    merge_rev_id = await conn.fetchval(
        "SELECT id FROM bn.library_cycle_reviews "
        "WHERE cycle_id = $1 AND verdict = 'merge_next' AND applied IS TRUE",
        c1["id"],
    )
    undo_res = await cycle_review.undo_review(conn, merge_rev_id, now=now_merge)
    assert undo_res is not None
    assert undo_res["merged_next_cycle_id"] == c2["id"]
    c1_undone = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    c2_undone = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c2["id"]
    )
    assert c1_undone["status"] == "complete"
    assert c1_undone["extreme_price"] == pytest.approx(160.0)
    assert c1_undone["end_at"] == t0 + 24 * HOUR
    assert c2_undone["status"] == "open"
    assert c2_undone["end_at"] is None
    assert "detector" in c2_undone["sources"]
    assert c2_undone["extreme_price"] == pytest.approx(200.0)

    # 2) Re-merge and verify _BINANCE_REVIEW_GUARD lets detector advance & complete c1,
    #    and ELIGIBLE_CYCLES_SQL picks c1 for a fresh review once it completes!
    await conn.execute(
        "INSERT INTO bn.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '再次确认合并')",
        c1["id"],
        sym,
        c1["trigger_at"],
    )
    await cycle_review.apply_exported_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "response": {
                    "verdict": "merge_next",
                    "error": "end",
                    "start": "",
                    "top": "",
                    "end": "",
                    "reason": "合并进行中周期",
                },
            }
        ],
        now=now_merge,
    )
    # Feed a new higher high at h122 (220), then crash <= 100 at h125 and stay 52h
    more_bars = [
        _bar(t0, 122, 215.0, high=220.0, low=170.0),
        _bar(t0, 125, 92.0, high=110.0, low=88.0),
        *(_bar(t0, h, 96.0, high=102.0, low=90.0) for h in range(126, 180)),
    ]
    await _write_hourly(conn, sym, more_bars)

    # Tick 1 at h124: merged open cycle MUST update extreme_price to 220 (not frozen!)
    await cycles_mod.run(
        conn, t0 + 124 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    c1_tick1 = await conn.fetchrow(
        "SELECT status, extreme_price FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    assert c1_tick1["status"] == "open"
    assert c1_tick1["extreme_price"] == pytest.approx(220.0)

    # Tick 2 at h180: merged cycle completes as round_trip at h125 (low=88)
    await cycles_mod.run(
        conn, t0 + 180 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    c1_done = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    assert c1_done["status"] == "complete"
    assert c1_done["end_at"] == t0 + 125 * HOUR
    assert c1_done["low_price"] == pytest.approx(88.0)

    # Tick 3 (after 7d window + 48h final delay): ELIGIBLE_CYCLES_SQL MUST pick c1
    # for a fresh review despite the earlier open merge_next review row!
    now_final = t0 + 260 * HOUR
    await conn.execute(
        "UPDATE bn.library_cycles SET copied_through = $2, snapshot_through = $2 "
        "WHERE id = $1",
        c1["id"],
        now_final,
    )
    fresh_exp = await cycle_review.export_review_tasks(conn, 10, now=now_final)
    assert c1["id"] in [e["cycle_id"] for e in fresh_exp]


async def test_merge_next_into_complete_cycle_max_extreme_and_undo(rev_db):
    """Part C DB: merge_next (complete next), max extreme, analysis queued, undo."""
    conn, symbols, _ = rev_db
    sym = f"MNDONE-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)
    t0 = LIVE_HOURLY_START + 24 * HOUR
    now = t0 + 260 * HOUR

    bars = [_bar(t0, h, 100.0) for h in range(-168, 1)]
    bars.extend(_wave_bars(t0)[1:])
    bars.append(_bar(t0, 12, 175.0, high=180.0, low=150.0))
    bars.append(_bar(t0, 48, 88.0, high=98.0, low=85.0))
    await _write_hourly(conn, sym, bars)
    await _write_minute(conn, sym, t0 + 12 * HOUR, 180.0)
    await _write_minute(conn, sym, t0 + 48 * HOUR, 85.0)

    # c1 has HIGHER extreme (180) than c2 (140) -> merged extreme must stay 180!
    c1 = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0,
        start_price=100.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=180.0,
        low_at=t0 + 24 * HOUR,
        low_price=110.0,
        end_at=t0 + 24 * HOUR,
        evaluated_at=t0 + 40 * HOUR,
        copied_through=t0 + 240 * HOUR,
        snapshot_through=t0 + 240 * HOUR,
    )
    c2 = await _insert_complete_cycle(
        conn,
        sym,
        start_at=t0 + 24 * HOUR,
        start_price=110.0,
        trigger_at=t0 + 30 * HOUR,
        extreme_at=t0 + 36 * HOUR,
        extreme_price=140.0,
        low_at=t0 + 48 * HOUR,
        low_price=85.0,
        end_at=t0 + 48 * HOUR,
        evaluated_at=t0 + 72 * HOUR,
        copied_through=t0 + 240 * HOUR,
        snapshot_through=t0 + 240 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '后续那段反弹和继续跌是同一轮')",
        c1["id"],
        sym,
        c1["trigger_at"],
    )

    report = await cycle_review.apply_exported_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "response": {
                    "verdict": "merge_next",
                    "error": "end",
                    "start": "",
                    "top": "",
                    "end": "",
                    "reason": "合并后续已结束周期，保留更高顶点并延长结束点",
                },
            }
        ],
        now=now,
    )
    assert report["applied"] == 1
    assert report["verdicts"] == {"merge_next": 1}

    c1_after = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    c2_after = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c2["id"]
    )
    assert c1_after["status"] == "complete"
    assert c1_after["start_at"] == t0
    assert c1_after["extreme_at"] == t0 + 12 * HOUR
    assert c1_after["extreme_price"] == pytest.approx(180.0)  # max(180, 140)
    assert c1_after["end_at"] == t0 + 48 * HOUR
    assert c1_after["low_at"] == t0 + 48 * HOUR
    assert c1_after["low_price"] == pytest.approx(85.0)
    assert c1_after["fall_pct"] == pytest.approx(100.0 * (1 - 85.0 / 180.0))
    assert c1_after["hours_down"] == pytest.approx(36.0)
    assert c2_after["status"] == "superseded"
    assert "superseded_detector" in c2_after["sources"]

    # Analysis queued for merged complete cycle (post-live)
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            c1["id"],
        )
        == "pending"
    )
    # Not re-picked by ELIGIBLE_CYCLES_SQL (already reviewed post-completion)
    assert await cycle_review.export_review_tasks(conn, 10, now=now) == []

    # Undo atomically restores BOTH c1 and c2
    rev_id = await conn.fetchval(
        "SELECT id FROM bn.library_cycle_reviews "
        "WHERE cycle_id = $1 AND verdict = 'merge_next' AND applied IS TRUE",
        c1["id"],
    )
    undo_res = await cycle_review.undo_review(conn, rev_id, now=now)
    assert undo_res is not None
    assert undo_res["merged_next_cycle_id"] == c2["id"]

    c1_restored = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c1["id"]
    )
    c2_restored = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE id = $1", c2["id"]
    )
    assert c1_restored["status"] == "complete"
    assert c1_restored["end_at"] == t0 + 24 * HOUR
    assert c1_restored["low_price"] == pytest.approx(110.0)
    assert c2_restored["status"] == "complete"
    assert c2_restored["end_at"] == t0 + 48 * HOUR
    assert c2_restored["extreme_price"] == pytest.approx(140.0)
    assert "detector" in c2_restored["sources"]

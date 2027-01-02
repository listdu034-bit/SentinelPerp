"""Unit tests for Matching v4 engine (289-bar window, whole ledgers, Sec 4 & 5)."""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_AGE_BARS,
    V4_AGE_HOURS,
    V4_BASE_DENOM,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_CLS_NEVER_MOVED,
    V4_LOW_WEIGHT_BARS,
    V4_PT_FAILED,
    V4_PT_GOOD_FALLING,
    V4_PT_GOOD_RISING,
    V4_PT_GOOD_TOP,
    V4_PT_NEVER_MOVED,
    V4_TOP_PRE_BARS,
    V4_TOP_STEP_BARS,
)
from backend.library_match.dist import FULL_MASK_G6, FULL_MASK_G7
from backend.library_match.refs import DetectedCycleRecord, HourlyDetectorTimeline
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    V4_WINDOW_BARS,
    extract_window_289_checked,
)
from backend.library_match.v4_dist import (
    best_ledger_gap_v4_numba,
    dtw_weighted_v4_numba,
    rel_norm_scale_v4,
    v4_gap_h0_numba,
    v4_l_bounds,
    v4_shift_for_hold,
    window_movement_norm_v4_numba,
)
from backend.library_match.v4_engine import (
    V4ActivePosition,
    evaluate_v4_buy,
    evaluate_v4_open_position,
)
from backend.library_match.v4_library import (
    V4AgeThresholdRow,
    V4LibrarySnapshot,
    V4PostCache,
    V4ThresholdCurve,
)
from backend.library_match.v4_refs import (
    V4LedgerCatalog,
    V4LedgerItem,
    V4PointItem,
    _sample_never_moved_v4,
    check_v4_rise_test,
    compute_5x_trigger_mask_24h_numba,
    generate_points_for_ledger,
)
from tests.test_library_match_engine import _copy_coin_curve, _make_synthetic_store


def _make_flat_thresholds(t75: float, t50: float) -> V4ThresholdCurve:
    rows = [
        V4AgeThresholdRow(
            age_hours=h,
            age_bars=b,
            n_coins=25,
            n_cycles=25,
            n_points=50,
            t75=t75,
            t50=t50,
            carried_forward=False,
        )
        for h, b in zip(V4_AGE_HOURS, V4_AGE_BARS)
    ]
    return V4ThresholdCurve(spot_rows=list(rows), nospot_rows=list(rows))


def _build_v4_snapshot_from_points(
    store: MarketStore,
    pts: list[V4PointItem],
    *,
    t75: float = 1.5,
    t50: float = 0.8,
    version_bj: str = "2027-01-01",
    version_epoch: int | None = None,
) -> V4LibrarySnapshot:
    v_ep = (
        version_epoch
        if version_epoch is not None
        else store.idx_to_time(store.n_bars - 1) + DECISION_DELAY_SEC
    )
    raw_list: list[np.ndarray] = []
    mask_list: list[np.ndarray] = []
    hspot_list: list[int] = []
    bases_list = []
    valid_pts: list[V4PointItem] = []

    for pt in pts:
        w, _ = extract_window_289_checked(
            store,
            pt.coin_idx,
            pt.point_bar,
            decision_time=pt.point_epoch + DECISION_DELAY_SEC,
            allow_zero_spot_fallback=True,
        )
        assert w is not None, f"Failed to extract window for {pt}"
        pt.point_id = len(valid_pts)
        valid_pts.append(pt)
        raw_list.append(w.features)
        mask_list.append(w.valid_mask)
        hspot_list.append(1 if w.has_spot else 0)
        bases_list.append(w.base)

    pt_raw = np.stack(raw_list, axis=0).astype(np.float32)
    pt_mask = np.stack(mask_list, axis=0).astype(np.uint32)
    pt_has_spot = np.array(hspot_list, dtype=np.uint8)
    pt_coins = np.array([p.coin_idx for p in valid_pts], dtype=np.int32)
    pt_cls = np.array([p.cls for p in valid_pts], dtype=np.int32)
    pt_kinds = np.array([p.point_kind for p in valid_pts], dtype=np.int32)
    pt_cycle_ids = np.array([p.ledger_group_id for p in valid_pts], dtype=np.int64)
    pt_avail_post = np.array(
        [max(0, p.post_end_bar - p.point_bar) for p in valid_pts], dtype=np.int32
    )
    pt_norm6 = np.array(
        [
            float(window_movement_norm_v4_numba(pt_raw[i], pt_mask[i], 6))
            for i in range(len(valid_pts))
        ],
        dtype=np.float32,
    )
    pt_norm7 = np.array(
        [
            float(window_movement_norm_v4_numba(pt_raw[i], pt_mask[i], 7))
            if pt_has_spot[i]
            else float(pt_norm6[i])
            for i in range(len(valid_pts))
        ],
        dtype=np.float32,
    )
    pt_in_buy_pool = np.array(
        [0 if p.point_kind == V4_PT_NEVER_MOVED else 1 for p in valid_pts],
        dtype=np.uint8,
    )
    good_rising_idx = np.flatnonzero(
        (pt_kinds == V4_PT_GOOD_RISING) & (pt_in_buy_pool == 1)
    ).astype(np.int32)
    other_idx = np.flatnonzero(
        (pt_kinds != V4_PT_GOOD_RISING) & (pt_in_buy_pool == 1)
    ).astype(np.int32)
    buy_idx = np.flatnonzero(pt_in_buy_pool == 1).astype(np.int32)
    bad_idx = np.flatnonzero(
        (pt_kinds == V4_PT_FAILED) | (pt_kinds == V4_PT_NEVER_MOVED)
    ).astype(np.int32)

    return V4LibrarySnapshot(
        version_bj=version_bj,
        version_epoch=v_ep,
        items=valid_pts,
        pt_raw=pt_raw,
        pt_mask=pt_mask,
        pt_has_spot=pt_has_spot,
        pt_coins=pt_coins,
        pt_cls=pt_cls,
        pt_kinds=pt_kinds,
        pt_cycle_ids=pt_cycle_ids,
        pt_avail_post=pt_avail_post,
        pt_bases=bases_list,
        pt_norm6=pt_norm6,
        pt_norm7=pt_norm7,
        pt_in_buy_pool=pt_in_buy_pool,
        good_rising_indices=good_rising_idx,
        other_indices=other_idx,
        buy_indices=buy_idx,
        bad_indices=bad_idx,
        thresholds=_make_flat_thresholds(t75, t50),
        build_drops={},
    )


def test_v4_gap_formula_handmade_and_entry_boundary_weight() -> None:
    """Hand-calculated gap formula incl. exact weight continuity across bar 288->289."""
    # 1) H = 0 (289 bars): q0 = 0 (M=0), r0 = 1 (M=1) => d_abs = 1.0,
    #    RMS scale = sqrt(0.5*(0^2 + 1^2)) = sqrt(0.5) => d_rel = sqrt(2)!
    q0 = np.zeros((V4_WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    r0 = np.ones((V4_WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    m7 = np.full(V4_WINDOW_BARS, FULL_MASK_G7, dtype=np.uint32)
    m6 = np.full(V4_WINDOW_BARS, FULL_MASK_G6, dtype=np.uint32)

    assert float(window_movement_norm_v4_numba(q0, m7, 7)) == pytest.approx(0.0)
    assert float(window_movement_norm_v4_numba(r0, m7, 7)) == pytest.approx(
        1.0, abs=1e-5
    )
    assert float(v4_gap_h0_numba(q0, m7, r0, m7, 7)) == pytest.approx(
        math.sqrt(2.0), abs=1e-5
    )
    assert float(v4_gap_h0_numba(q0, m6, r0, m6, 6)) == pytest.approx(
        math.sqrt(2.0), abs=1e-5
    )
    # Symmetry: d_rel(Q, R) == d_rel(R, Q)
    assert float(v4_gap_h0_numba(r0, m7, q0, m7, 7)) == pytest.approx(
        math.sqrt(2.0), abs=1e-5
    )
    # Floor 0.25: tiny curves (M=0.05) divide by floor 0.25
    q_tiny = np.full((V4_WINDOW_BARS, N_FEATURES_ALL), 0.05, dtype=np.float32)
    r_tiny = np.full((V4_WINDOW_BARS, N_FEATURES_ALL), -0.05, dtype=np.float32)
    assert float(rel_norm_scale_v4(np.float32(0.05), np.float32(0.05))) == (
        pytest.approx(0.25)
    )
    assert float(v4_gap_h0_numba(q_tiny, m7, r_tiny, m7, 7)) == pytest.approx(
        0.10 / 0.25, abs=1e-5
    )

    # 2) Separate low-weight (0..239, w=1) vs high-weight (240..288, w=4) regions
    #    Use unique ramp so optimal warping path is strictly diagonal (i == j).
    ramp = np.arange(V4_WINDOW_BARS, dtype=np.float32)[:, None] * np.float32(10.0)
    q_diag = np.broadcast_to(ramp, (V4_WINDOW_BARS, N_FEATURES_ALL)).copy()
    r_low = q_diag.copy()
    r_low[:V4_LOW_WEIGHT_BARS, :] += np.float32(1.0)
    d_low_abs = float(dtw_weighted_v4_numba(q_diag, m7, r_low, m7, 7, 12))
    assert d_low_abs == pytest.approx(math.sqrt(240.0 / float(V4_BASE_DENOM)), abs=1e-5)

    r_high = q_diag.copy()
    r_high[V4_LOW_WEIGHT_BARS:, :] += np.float32(1.0)
    d_high_abs = float(dtw_weighted_v4_numba(q_diag, m7, r_high, m7, 7, 12))
    assert d_high_abs == pytest.approx(
        math.sqrt(196.0 / float(V4_BASE_DENOM)), abs=1e-5
    )
    assert d_low_abs * d_low_abs + d_high_abs * d_high_abs == pytest.approx(
        1.0, abs=1e-5
    )
    # Scale invariance above floor: doubling both curves keeps d_rel identical!
    d_rel_1x = float(v4_gap_h0_numba(q_diag, m7, r_high, m7, 7))
    d_rel_2x = float(
        v4_gap_h0_numba(
            q_diag * np.float32(2.0), m7, r_high * np.float32(2.0), m7, 7
        )
    )
    assert d_rel_1x == pytest.approx(d_rel_2x, abs=1e-5)

    # 3) Entry boundary continuity (bar 288 vs bar 289): BOTH carry weight 4,
    #    and denom transitions smoothly from 436 (H=0) to 440 (H=1)!
    ramp_h1 = np.arange(V4_WINDOW_BARS + 1, dtype=np.float32)[:, None] * np.float32(
        10.0
    )
    q_h1 = np.broadcast_to(ramp_h1, (V4_WINDOW_BARS + 1, N_FEATURES_ALL)).copy()
    m_h1 = np.full(V4_WINDOW_BARS + 1, FULL_MASK_G7, dtype=np.uint32)

    r_b288 = q_h1.copy()
    r_b288[288, :] += np.float32(1.0)  # last pre-entry bar (weight 4)
    r_b289 = q_h1.copy()
    r_b289[289, :] += np.float32(1.0)  # first post-entry bar (weight 4)
    r_b100 = q_h1.copy()
    r_b100[100, :] += np.float32(1.0)  # early bar (weight 1)

    d_288 = float(dtw_weighted_v4_numba(q_h1, m_h1, r_b288, m_h1, 7, 12))
    d_289 = float(dtw_weighted_v4_numba(q_h1, m_h1, r_b289, m_h1, 7, 12))
    d_100 = float(dtw_weighted_v4_numba(q_h1, m_h1, r_b100, m_h1, 7, 12))
    assert d_288 == pytest.approx(math.sqrt(4.0 / 440.0), abs=1e-5)
    assert d_289 == pytest.approx(math.sqrt(4.0 / 440.0), abs=1e-5)
    assert d_288 == pytest.approx(d_289, abs=1e-6)
    assert d_100 == pytest.approx(math.sqrt(1.0 / 440.0), abs=1e-5)

    # 4) Verify L bounds and warping shift formula
    assert v4_l_bounds(1, 100) == (1, 6)
    assert v4_l_bounds(5, 100) == (3, 10)
    assert v4_l_bounds(12, 18) == (6, 18)
    assert v4_shift_for_hold(0) == 12
    assert v4_shift_for_hold(12) == 12
    assert v4_shift_for_hold(36) == 18
    assert v4_shift_for_hold(96) == 24

    # 5) Reference post completeness: incomplete r_post[:L] is skipped
    m_bad_post = m_h1.copy()
    m_bad_post[289] &= ~np.uint32(1 << 4)  # missing OI on L=1 (0% < 90%)
    d_bad, l_bad = best_ledger_gap_v4_numba(q_h1, m_h1, q_h1, m_bad_post, 7)
    assert l_bad == -1 and not math.isfinite(float(d_bad))


def test_v4_fast_search_identical_to_brute_force_h0_and_held(tmp_path: Path) -> None:
    """Lossless fast search must match brute force identically at H=0 and H>=1."""
    store = _make_synthetic_store(tmp_path, n_coins=16, n_bars=420)
    bar_idx = 340
    bar_ep = store.idx_to_time(bar_idx)
    post_end = 405
    post_end_ep = store.idx_to_time(post_end)
    dt_ep = bar_ep + DECISION_DELAY_SEC

    # Make coins 1..3 close to coin 0 (good_rising), coins 4..6 medium,
    # coins 7..15 mix of good_top, good_falling, failed, never_moved.
    for c in (1, 2, 3):
        _copy_coin_curve(store, 0, c, post_end + 1, scale=1.0)
        oi = store.get_coin_series("oi", c, 0, post_end + 1)
        ramp = np.linspace(1.0, 1.0 + 0.015 * c, post_end + 1, dtype=np.float32)
        store.set_coin_slice("oi", c, 0, oi * ramp)

    pts: list[V4PointItem] = []
    for c in range(1, 16):
        if c <= 6:
            p_kind, cls_id = V4_PT_GOOD_RISING, V4_CLS_GOOD
        elif c <= 8:
            p_kind, cls_id = V4_PT_GOOD_TOP, V4_CLS_GOOD
        elif c <= 10:
            p_kind, cls_id = V4_PT_GOOD_FALLING, V4_CLS_GOOD
        elif c <= 13:
            p_kind, cls_id = V4_PT_FAILED, V4_CLS_FAILED
        else:
            p_kind, cls_id = V4_PT_NEVER_MOVED, V4_CLS_NEVER_MOVED
        pts.append(
            V4PointItem(
                point_id=-1,
                ledger_id=c,
                cls=cls_id,
                point_kind=p_kind,
                symbol=store.symbols[c],
                coin_idx=c,
                point_bar=bar_idx,
                point_epoch=bar_ep,
                post_end_bar=post_end,
                post_end_epoch=post_end_ep,
                known_at=post_end_ep + DECISION_DELAY_SEC,
                cycle_id=100 + c if cls_id == V4_CLS_GOOD else None,
                top_zone_start=store.idx_to_time(bar_idx + 40),
                peak_epoch=store.idx_to_time(bar_idx + 45),
            )
        )

    snap = _build_v4_snapshot_from_points(store, pts, t75=0.8, t50=0.45)

    # 1) Buy search parity across ALL 16 coins (fast vs brute, full_top3=True & False)
    for c in range(store.n_coins):
        ev_f, st_f, top_f, _ = evaluate_v4_buy(
            store,
            snap,
            c,
            bar_idx,
            dt_ep,
            use_fast=True,
            full_top3=False,
            skip_rise_test=True,
        )
        ev_b, st_b, top_b, _ = evaluate_v4_buy(
            store, snap, c, bar_idx, dt_ep, use_fast=False, skip_rise_test=True
        )
        assert st_f == st_b
        assert (ev_f is None) == (ev_b is None)
        if ev_f is not None and ev_b is not None:
            assert ev_f.primary.point_idx == ev_b.primary.point_idx
            assert ev_f.dist == pytest.approx(ev_b.dist, abs=1e-5)
            assert [m.point_idx for m in top_f] == [m.point_idx for m in top_b]

        _, _, top_full, _ = evaluate_v4_buy(
            store,
            snap,
            c,
            bar_idx,
            dt_ep,
            use_fast=True,
            full_top3=True,
            skip_rise_test=True,
        )
        assert [m.point_idx for m in top_full] == [m.point_idx for m in top_b]
        for mf, mb in zip(top_full, top_b):
            assert mf.dist == pytest.approx(mb.dist, abs=1e-5)

    # 2) Held-ledger parity across Steps 1, 2, 3 at multiple ages H
    w0, r0 = extract_window_289_checked(store, 0, bar_idx, decision_time=dt_ep)
    assert w0 is not None and r0 == "ok"
    cache = V4PostCache(store)
    for h in (1, 6, 12, 24):
        chk_b = bar_idx + h
        chk_dt = store.idx_to_time(chk_b) + DECISION_DELAY_SEC
        # Start on a distant good cycle (idx=5, coin=6) to exercise Steps 2 & 3!
        pos_f = V4ActivePosition(
            pick_id=1,
            coin_idx=0,
            symbol=store.symbols[0],
            decision_bar=bar_idx - 1,
            entry_fill_bar=bar_idx,
            entry_price=store.get_close(0, bar_idx),
            entry_version=snap.version_bj,
            base_24h=w0,
            current_point_idx=5,
            current_cycle_id=snap.items[5].ledger_group_id,
        )
        pos_b = V4ActivePosition(
            pick_id=1,
            coin_idx=0,
            symbol=store.symbols[0],
            decision_bar=bar_idx - 1,
            entry_fill_bar=bar_idx,
            entry_price=store.get_close(0, bar_idx),
            entry_version=snap.version_bj,
            base_24h=w0,
            current_point_idx=5,
            current_cycle_id=snap.items[5].ledger_group_id,
        )
        dec_f = evaluate_v4_open_position(
            store, snap, cache, pos_f, chk_b, chk_dt, use_fast=True
        )
        dec_b = evaluate_v4_open_position(
            store, snap, cache, pos_b, chk_b, chk_dt, use_fast=False
        )
        assert dec_f.exit_reason == dec_b.exit_reason
        assert dec_f.action == dec_b.action
        assert dec_f.step_used == dec_b.step_used
        assert dec_f.matched_point_idx == dec_b.matched_point_idx
        assert dec_f.matched_l == dec_b.matched_l
        if dec_f.gap is not None and dec_b.gap is not None:
            assert dec_f.gap == pytest.approx(dec_b.gap, abs=1e-5)


def test_v4_no_lookahead_cut_data_after_known_at_identical_library(
    tmp_path: Path,
) -> None:
    """Cutting ALL data after version_epoch must yield the exact same v4 library."""
    t0 = 1797811200  # 2026-12-21 00:00 UTC
    n_bars_full = 2500
    version_bar = 1900
    version_ep = t0 + version_bar * BAR_SEC + DECISION_DELAY_SEC

    store_full = _make_synthetic_store(
        tmp_path / "full", n_coins=4, n_bars=n_bars_full, t0_epoch=t0
    )
    # Plant a 5x volume spike on coin 1 at bar 350 (known_at = 1790 < 1900) and
    # another on coin 2 at bar 600 (known_at = 2040 > 1900 -> MUST NOT appear!).
    oi_ramp = np.linspace(1000.0, 1200.0, 30, dtype=np.float32)
    store_full.set_coin_slice("volume_usd", 1, 340, 500_000.0, 355)
    store_full.set_coin_slice("oi", 1, 330, oi_ramp)
    store_full.set_coin_slice("volume_usd", 2, 595, 500_000.0, 610)
    store_full.set_coin_slice("oi", 2, 585, oi_ramp)
    store_full.save_dirty(reload_mmap=True)

    # Truncated store: cuts EVERYTHING after version_bar!
    store_cut = MarketStore.load(
        tmp_path / "full" / "m5", mmap=True, cutoff_epoch=t0 + version_bar * BAR_SEC
    )

    # Timeline with one complete cycle before version_ep and one AFTER version_ep
    c1_start = t0 + 300 * BAR_SEC
    c1_end = t0 + 420 * BAR_SEC
    c2_start = t0 + 2000 * BAR_SEC
    c2_end = t0 + 2200 * BAR_SEC
    rec1 = DetectedCycleRecord(
        symbol=store_full.symbols[0],
        start_at=c1_start,
        trigger_at=c1_start + 3600,
        extreme_at=c1_start + 7200,
        end_at=c1_end,
        end_reason="round_trip",
        finished_at=c1_end + 3600,
        status="complete",
        prior_high_close=None,
        breakout_at=None,
    )
    rec2 = DetectedCycleRecord(
        symbol=store_full.symbols[1],
        start_at=c2_start,
        trigger_at=c2_start + 3600,
        extreme_at=c2_start + 7200,
        end_at=c2_end,
        end_reason="round_trip",
        finished_at=c2_end + 3600,
        status="complete",
        prior_high_close=None,
        breakout_at=None,
    )
    tl_full = HourlyDetectorTimeline(
        {store_full.symbols[0]: [rec1], store_full.symbols[1]: [rec2]},
        max_hour_epoch=t0 + n_bars_full * BAR_SEC,
    )
    tl_cut = HourlyDetectorTimeline(
        {store_full.symbols[0]: [rec1]},
        max_hour_epoch=t0 + version_bar * BAR_SEC,
    )

    def _bj_str(ep: int) -> str:
        return datetime.fromtimestamp(ep + 8 * 3600, tz=UTC).strftime("%m-%d %H:%M")

    rep1 = {
        "cycle_id": 1,
        "symbol": store_full.symbols[0],
        "window_bj": f"{_bj_str(c1_start)}–{_bj_str(c1_end + BAR_SEC)}",
        "top_check": {"peak_t": _bj_str(c1_start + 7200)},
        "legs": [
            {"name": "主升", "t": f"{_bj_str(c1_start)}–{_bj_str(c1_start + 5400)}"},
            {
                "name": "冲顶",
                "t": f"{_bj_str(c1_start + 5400)}–{_bj_str(c1_start + 7200)}",
            },
            {"name": "主跌", "t": f"{_bj_str(c1_start + 7200)}–{_bj_str(c1_end)}"},
        ],
    }
    known_map = {
        "1": {
            "cycle_id": 1,
            "symbol": store_full.symbols[0],
            "known_at": c1_end + 3600,
            "db_start_at": c1_start,
            "db_end_at": c1_end,
            "db_trigger_at": c1_start + 3600,
            "end_reason": "round_trip",
        }
    }

    cat_full = V4LedgerCatalog.build_from_data(
        store_full,
        timeline=tl_full,
        reports=[rep1],
        known_by_cycle_id=known_map,
        daily_quota=2,
    )
    cat_cut = V4LedgerCatalog.build_from_data(
        store_cut,
        timeline=tl_cut,
        reports=[rep1],
        known_by_cycle_id=known_map,
        daily_quota=2,
    )
    snap_full = V4LibrarySnapshot.build(
        "2026-12-28", version_ep, cat_full, store_full, compute_thresholds=False
    )
    snap_cut = V4LibrarySnapshot.build(
        "2026-12-28", version_ep, cat_cut, store_cut, compute_thresholds=False
    )

    assert len(snap_full.items) > 0
    assert [it.stable_key for it in snap_full.items] == [
        it.stable_key for it in snap_cut.items
    ]
    assert np.array_equal(snap_full.pt_raw, snap_cut.pt_raw, equal_nan=True)
    assert np.array_equal(snap_full.pt_mask, snap_cut.pt_mask)
    assert np.array_equal(snap_full.pt_kinds, snap_cut.pt_kinds)


def test_v4_own_coin_excluded_in_buy_and_held_steps(tmp_path: Path) -> None:
    """Own coin must NEVER match itself in buy check, Step 2, or Step 3."""
    store = _make_synthetic_store(tmp_path, n_coins=6, n_bars=400)
    bar_idx = 340
    bar_ep = store.idx_to_time(bar_idx)
    post_end = 390
    post_end_ep = store.idx_to_time(post_end)
    dt_ep = bar_ep + DECISION_DELAY_SEC

    # Put exact copies of coin 0 ONLY on coin 0 itself; other coins are distant!
    for c in range(1, 6):
        cl = store.get_coin_series("close", c, 0, post_end + 1)
        ramp = np.exp(np.linspace(0.0, 0.8 * c, post_end + 1)).astype(np.float32)
        store.set_coin_slice("close", c, 0, cl * ramp)
        store.set_coin_slice("open", c, 0, cl * ramp * np.float32(0.999))
        store.set_coin_slice("high", c, 0, cl * ramp * np.float32(1.01))
        store.set_coin_slice("low", c, 0, cl * ramp * np.float32(0.99))

    pts = [
        V4PointItem(
            point_id=-1,
            ledger_id=0,
            cls=V4_CLS_GOOD,
            point_kind=V4_PT_GOOD_RISING,
            symbol=store.symbols[0],
            coin_idx=0,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
            cycle_id=10,
            top_zone_start=store.idx_to_time(bar_idx + 40),
            peak_epoch=store.idx_to_time(bar_idx + 45),
        ),
        V4PointItem(
            point_id=-1,
            ledger_id=1,
            cls=V4_CLS_FAILED,
            point_kind=V4_PT_FAILED,
            symbol=store.symbols[0],
            coin_idx=0,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
        ),
        *[
            V4PointItem(
                point_id=-1,
                ledger_id=c + 1,
                cls=V4_CLS_GOOD,
                point_kind=V4_PT_GOOD_RISING,
                symbol=store.symbols[c],
                coin_idx=c,
                point_bar=bar_idx,
                point_epoch=bar_ep,
                post_end_bar=post_end,
                post_end_epoch=post_end_ep,
                known_at=post_end_ep + DECISION_DELAY_SEC,
                cycle_id=20 + c,
                top_zone_start=store.idx_to_time(bar_idx + 40),
                peak_epoch=store.idx_to_time(bar_idx + 45),
            )
            for c in range(1, 5)
        ],
    ]
    snap = _build_v4_snapshot_from_points(store, pts, t75=0.1, t50=0.05)

    ev, st, top3, _ = evaluate_v4_buy(
        store,
        snap,
        0,
        bar_idx,
        dt_ep,
        use_fast=True,
        full_top3=True,
        skip_rise_test=True,
    )
    assert ev is None and st == "no_buy"
    assert all(m.symbol != store.symbols[0] for m in top3)

    # Held coin 0: neither Step 2 (own good) nor Step 3 (own failed) may match coin 0!
    w0, _ = extract_window_289_checked(store, 0, bar_idx, decision_time=dt_ep)
    assert w0 is not None
    pos = V4ActivePosition(
        pick_id=1,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=bar_idx - 1,
        entry_fill_bar=bar_idx,
        entry_price=store.get_close(0, bar_idx),
        entry_version=snap.version_bj,
        base_24h=w0,
        current_point_idx=2,  # coin 1 (distant -> fails Step 1)
        current_cycle_id=21,
    )
    b6_dt = store.idx_to_time(bar_idx + 6) + DECISION_DELAY_SEC
    dec = evaluate_v4_open_position(
        store, snap, V4PostCache(store), pos, bar_idx + 6, b6_dt
    )
    assert dec.step_used == 3 and dec.exit_reason == "unlike_all"


def test_v4_step_order_good_before_bad_and_no_return_to_left_cycle(
    tmp_path: Path,
) -> None:
    """Strict order good before bad; never return to a cycle already left."""
    store = _make_synthetic_store(tmp_path, n_coins=6, n_bars=420)
    bar_idx = 340
    bar_ep = store.idx_to_time(bar_idx)
    post_end = 400
    post_end_ep = store.idx_to_time(post_end)
    dt_ep = bar_ep + DECISION_DELAY_SEC

    # Coin 0 = held coin.
    # Coin 1 = Cycle A (initially far after entry -> triggers Step 2).
    # Coin 2 = Cycle B (good_rising, moderate match <= T50).
    # Coin 3 = Failed bad ledger (EXACT 0.0 match -> even closer than Cycle B!).
    _copy_coin_curve(store, 0, 1, post_end + 1, scale=1.0)
    _copy_coin_curve(store, 0, 2, post_end + 1, scale=1.0)
    _copy_coin_curve(store, 0, 3, post_end + 1, scale=1.0)

    # Make Cycle A (coin 1) diverge strongly on post bars 341..350
    cl1 = store.get_coin_series("close", 1, bar_idx + 1, post_end + 1)
    store.set_coin_slice("close", 1, bar_idx + 1, cl1 * np.float32(3.0))
    store.set_coin_slice("open", 1, bar_idx + 1, cl1 * np.float32(2.99))
    store.set_coin_slice("high", 1, bar_idx + 1, cl1 * np.float32(3.02))
    store.set_coin_slice("low", 1, bar_idx + 1, cl1 * np.float32(2.98))

    # Give Cycle B (coin 2) a small perturbation (dist ~0.08 <= T50=0.4) while
    # Bad coin 3 has dist == 0.0 (< dist(Cycle B))!
    oi2 = store.get_coin_series("oi", 2, bar_idx + 1, post_end + 1)
    store.set_coin_slice("oi", 2, bar_idx + 1, oi2 * np.float32(1.05))

    pts = [
        V4PointItem(
            point_id=-1,
            ledger_id=1,
            cls=V4_CLS_GOOD,
            point_kind=V4_PT_GOOD_RISING,
            symbol=store.symbols[1],
            coin_idx=1,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
            cycle_id=101,
            top_zone_start=store.idx_to_time(bar_idx + 50),
            peak_epoch=store.idx_to_time(bar_idx + 55),
        ),
        V4PointItem(
            point_id=-1,
            ledger_id=2,
            cls=V4_CLS_GOOD,
            point_kind=V4_PT_GOOD_RISING,
            symbol=store.symbols[2],
            coin_idx=2,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
            cycle_id=102,
            top_zone_start=store.idx_to_time(bar_idx + 50),
            peak_epoch=store.idx_to_time(bar_idx + 55),
        ),
        V4PointItem(
            point_id=-1,
            ledger_id=3,
            cls=V4_CLS_FAILED,
            point_kind=V4_PT_FAILED,
            symbol=store.symbols[3],
            coin_idx=3,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
        ),
    ]
    snap = _build_v4_snapshot_from_points(store, pts, t75=0.5, t50=0.4)
    w0, _ = extract_window_289_checked(store, 0, bar_idx, decision_time=dt_ep)
    assert w0 is not None
    cache = V4PostCache(store)
    pos = V4ActivePosition(
        pick_id=1,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=bar_idx - 1,
        entry_fill_bar=bar_idx,
        entry_price=store.get_close(0, bar_idx),
        entry_version=snap.version_bj,
        base_24h=w0,
        current_point_idx=0,  # Cycle A (101)
        current_cycle_id=101,
    )

    # 1) Order: Good (Step 2, Cycle B <= T50) MUST win before Bad (Step 3, dist 0.0)!
    b1 = bar_idx + 10
    dec1 = evaluate_v4_open_position(
        store, snap, cache, pos, b1, store.idx_to_time(b1) + DECISION_DELAY_SEC
    )
    assert dec1.exit_reason is None and dec1.action == "hold_switched"
    assert dec1.step_used == 2 and dec1.matched_cycle_id == 102
    assert dec1.switched_from_cycle_id == 101
    assert 101 in pos.left_cycle_ids and pos.current_cycle_id == 102

    # 2) No return to a left cycle: restore Cycle A (101) to exact match and make
    #    Cycle B (102) diverge strongly -> MUST NOT return to 101; falls to Step 3!
    _copy_coin_curve(store, 0, 1, post_end + 1, scale=1.0)
    cl2 = store.get_coin_series("close", 2, bar_idx + 1, post_end + 1)
    store.set_coin_slice("close", 2, bar_idx + 1, cl2 * np.float32(3.0))
    store.set_coin_slice("open", 2, bar_idx + 1, cl2 * np.float32(2.99))
    store.set_coin_slice("high", 2, bar_idx + 1, cl2 * np.float32(3.02))
    store.set_coin_slice("low", 2, bar_idx + 1, cl2 * np.float32(2.98))
    cache.clear()

    b2 = bar_idx + 12
    dec2 = evaluate_v4_open_position(
        store, snap, cache, pos, b2, store.idx_to_time(b2) + DECISION_DELAY_SEC
    )
    assert dec2.step_used == 3 and dec2.exit_reason == "like_failed"
    assert dec2.action == "sell_like_failed"


def test_v4_missing_newest_ratios_still_judged_and_buy_3of3_t50_and_mmap(
    tmp_path: Path,
) -> None:
    """Missing newest ratios at H=1..3 judged; 3-of-3 & T50(0) buy; mmap roundtrip."""
    store = _make_synthetic_store(tmp_path, n_coins=8, n_bars=400)
    bar_idx = 340
    bar_ep = store.idx_to_time(bar_idx)
    post_end = 380
    post_end_ep = store.idx_to_time(post_end)
    dt_ep = bar_ep + DECISION_DELAY_SEC

    # Coins 1, 2, 3 match coin 0 with increasing OI ramp so rank1=1 < rank2=2 < rank3=3
    for c in (1, 2, 3):
        _copy_coin_curve(store, 0, c, post_end + 1, scale=1.0)
        oi = store.get_coin_series("oi", c, 0, post_end + 1)
        ramp = np.linspace(1.0, 1.0 + 0.02 * c, post_end + 1, dtype=np.float32)
        store.set_coin_slice("oi", c, 0, oi * ramp)

    def _pt(c: int, kind: int, cls_id: int) -> V4PointItem:
        return V4PointItem(
            point_id=-1,
            ledger_id=c,
            cls=cls_id,
            point_kind=kind,
            symbol=store.symbols[c],
            coin_idx=c,
            point_bar=bar_idx,
            point_epoch=bar_ep,
            post_end_bar=post_end,
            post_end_epoch=post_end_ep,
            known_at=post_end_ep + DECISION_DELAY_SEC,
            cycle_id=200 + c if cls_id == V4_CLS_GOOD else None,
            top_zone_start=store.idx_to_time(bar_idx + 2),
            peak_epoch=store.idx_to_time(bar_idx + 3),
        )

    # Case A: ALL 3 of top-3 are good_rising (coins 1, 2, 3) & d0 <= T50(0) => BUY!
    snap_3of3 = _build_v4_snapshot_from_points(
        store,
        [
            _pt(1, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(2, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(3, V4_PT_GOOD_RISING, V4_CLS_GOOD),
        ],
        t75=0.8,
        t50=0.4,
    )
    ev_a, st_a, top_af, _ = evaluate_v4_buy(
        store, snap_3of3, 0, bar_idx, dt_ep, use_fast=True, skip_rise_test=True
    )
    ev_ab, st_ab, top_ab, _ = evaluate_v4_buy(
        store, snap_3of3, 0, bar_idx, dt_ep, use_fast=False, skip_rise_test=True
    )
    assert ev_a is not None and st_a == "buy"
    assert ev_ab is not None and st_ab == "buy"
    assert ev_a.primary.symbol == store.symbols[1]
    assert ev_a.thresh == pytest.approx(0.4)
    assert [m.point_idx for m in top_af] == [m.point_idx for m in top_ab]

    # Case B: only 2 of top-3 are good_rising (coins 1 & 2) + 1 failed => NO BUY!
    snap_2of3 = _build_v4_snapshot_from_points(
        store,
        [
            _pt(1, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(2, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(3, V4_PT_FAILED, V4_CLS_FAILED),
        ],
        t75=0.8,
        t50=0.4,
    )
    ev_b, st_b, _, _ = evaluate_v4_buy(
        store, snap_2of3, 0, bar_idx, dt_ep, use_fast=True, skip_rise_test=True
    )
    ev_bb, st_bb, _, _ = evaluate_v4_buy(
        store, snap_2of3, 0, bar_idx, dt_ep, use_fast=False, skip_rise_test=True
    )
    assert ev_b is None and st_b == "no_buy"
    assert ev_bb is None and st_bb == "no_buy"

    # Case C: 3-of-3 good_rising, but T50(0) < d0 <= T75(0) => NO BUY!
    d0_val = float(ev_a.dist)
    assert d0_val > 0.0
    snap_t50_gate = _build_v4_snapshot_from_points(
        store,
        [
            _pt(1, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(2, V4_PT_GOOD_RISING, V4_CLS_GOOD),
            _pt(3, V4_PT_GOOD_RISING, V4_CLS_GOOD),
        ],
        t75=d0_val * 2.0,
        t50=d0_val * 0.5,
    )
    ev_c, st_c, _, _ = evaluate_v4_buy(
        store, snap_t50_gate, 0, bar_idx, dt_ep, use_fast=True, skip_rise_test=True
    )
    ev_cb, st_cb, _, _ = evaluate_v4_buy(
        store, snap_t50_gate, 0, bar_idx, dt_ep, use_fast=False, skip_rise_test=True
    )
    assert ev_c is None and st_c == "no_buy"
    assert ev_cb is None and st_cb == "no_buy"

    # Missing newest ratios at H = 1, 2, 3 on held coin MUST still be judged!
    w0, _ = extract_window_289_checked(store, 0, bar_idx, decision_time=dt_ep)
    assert w0 is not None
    cache = V4PostCache(store)
    pos = V4ActivePosition(
        pick_id=1,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=bar_idx - 1,
        entry_fill_bar=bar_idx,
        entry_price=store.get_close(0, bar_idx),
        entry_version=snap_3of3.version_bj,
        base_24h=w0,
        current_point_idx=0,  # coin 1 (top_zone_start at bar_idx + 2)
        current_cycle_id=201,
    )
    for h in (1, 2, 3):
        chk_b = bar_idx + h
        chk_dt = store.idx_to_time(chk_b) + DECISION_DELAY_SEC
        for lag_col in ("account_ls_lag", "top_account_ls_lag", "top_position_ls_lag"):
            store.set_coin_slice(lag_col, 0, bar_idx + 1, 99999, chk_b + 1)
        dec = evaluate_v4_open_position(store, snap_3of3, cache, pos, chk_b, chk_dt)
        assert not dec.action.startswith("incomplete_post:")
        assert dec.step_used == 1

    # Severe OI outage on q_post (> 10% and > 1 bar) holds with incomplete_post:oi
    store.set_coin_slice("oi", 0, bar_idx + 1, np.nan, bar_idx + 3)
    dec_out = evaluate_v4_open_position(
        store,
        snap_3of3,
        cache,
        pos,
        bar_idx + 10,
        store.idx_to_time(bar_idx + 10) + DECISION_DELAY_SEC,
    )
    assert dec_out.exit_reason is None and dec_out.action == "incomplete_post:oi"

    # Snapshot mmap save/load roundtrip & rule_version gate
    lib_root = tmp_path / "v4_lib"
    v_dir = snap_3of3.save_immutable(lib_root)
    loaded = V4LibrarySnapshot.load_mmap(v_dir, store.sym_to_idx, store.t0_epoch)
    assert not loaded.pt_raw.flags.writeable
    assert len(loaded.items) == 3
    assert loaded.thresholds.t75_h0(True) == pytest.approx(0.8)
    assert loaded.thresholds.t50_h0(True) == pytest.approx(0.4)

    man_p = v_dir / "manifest.json"
    man = json.loads(man_p.read_text(encoding="utf-8"))
    assert man["rule_version"] == LIBRARY_RULE_VERSION
    man["rule_version"] = LIBRARY_RULE_VERSION - 1
    man_p.write_text(json.dumps(man), encoding="utf-8")
    with pytest.raises(ValueError, match="rule_version"):
        V4LibrarySnapshot.load_mmap(v_dir, store.sym_to_idx, store.t0_epoch)


def test_v4_causal_rise_test_and_48h_history_gate(tmp_path: Path) -> None:
    """Causal 24h rise test: 48h history, price, OI, 4h turnover, and 5x ignition."""
    store = _make_synthetic_store(tmp_path, n_coins=7, n_bars=650)
    b = 600
    # 1) < 48h history -> incomplete:no_48h_history
    ok_short, r_short = check_v4_rise_test(store, 0, 400)
    assert not ok_short and r_short == "incomplete:no_48h_history"

    for c in range(7):
        store.set_coin_slice("open", c, 0, 1.0, 650)
        store.set_coin_slice("close", c, 0, 1.0, 650)
        store.set_coin_slice("high", c, 0, 1.01, 650)
        store.set_coin_slice("low", c, 0, 0.99, 650)
        store.set_coin_slice("oi", c, 0, 100.0, 650)
        store.set_coin_slice("volume_usd", c, 0, 10.0, 650)

    # Coin 0: passes all 4 conditions (recent 5x spike raises 4h mean > 24h median)
    store.set_coin_slice("close", 0, b, 1.15)
    store.set_coin_slice("oi", 0, b - 20, 110.0, b + 1)
    store.set_coin_slice("volume_usd", 0, b - 11, 80.0, b + 1)
    ok0, r0 = check_v4_rise_test(store, 0, b)
    assert ok0 and r0 == "ok"

    # Coin 1: close <= open_0 -> not_rising:price
    store.set_coin_slice("oi", 1, b - 20, 110.0, b + 1)
    store.set_coin_slice("volume_usd", 1, b - 11, 80.0, b + 1)
    ok1, r1 = check_v4_rise_test(store, 1, b)
    assert not ok1 and r1 == "not_rising:price"

    # Coin 2: close > open_0, but oi[b] < oi_0 -> not_rising:oi
    store.set_coin_slice("close", 2, b, 1.15)
    store.set_coin_slice("oi", 2, b, 90.0)
    store.set_coin_slice("volume_usd", 2, b - 11, 80.0, b + 1)
    ok2, r2 = check_v4_rise_test(store, 2, b)
    assert not ok2 and r2 == "not_rising:oi"

    # Coin 3: close > open_0, oi >= oi_0, 4h vol > med_24h, NO 5x spike -> no_ignition
    store.set_coin_slice("close", 3, b, 1.15)
    store.set_coin_slice("oi", 3, b, 110.0)
    store.set_coin_slice("volume_usd", 3, b - 47, 15.0, b + 1)
    ok3, r3 = check_v4_rise_test(store, 3, b)
    assert not ok3 and r3 == "not_rising:no_ignition"

    # Coin 4: missing prior 24h [b-576..b-288] -> incomplete:no_48h_history
    store.set_coin_slice("bar_present", 4, b - 576, 0, b - 500)
    store.set_coin_slice("close", 4, b, 1.15)
    store.set_coin_slice("oi", 4, b - 20, 110.0, b + 1)
    store.set_coin_slice("volume_usd", 4, b - 11, 80.0, b + 1)
    ok4, r4 = check_v4_rise_test(store, 4, b)
    assert not ok4 and r4 == "incomplete:no_48h_history"

    # Coin 5 (Change 3): earlier 5x spike at b-120, but last 4h faded <= 24h median!
    store.set_coin_slice("close", 5, b, 1.15)
    store.set_coin_slice("oi", 5, b - 130, 110.0, b + 1)
    store.set_coin_slice("volume_usd", 5, b - 131, 80.0, b - 119)
    store.set_coin_slice("volume_usd", 5, b - 47, 8.0, b + 1)
    ok5, r5 = check_v4_rise_test(store, 5, b)
    assert not ok5 and r5 == "not_rising:turnover_4h"

    # Coin 6 (Change 3): same earlier 5x spike at b-120, last 4h mean > 24h median -> ok
    store.set_coin_slice("close", 6, b, 1.15)
    store.set_coin_slice("oi", 6, b - 130, 110.0, b + 1)
    store.set_coin_slice("volume_usd", 6, b - 131, 80.0, b - 119)
    store.set_coin_slice("volume_usd", 6, b - 47, 12.0, b + 1)
    ok6, r6 = check_v4_rise_test(store, 6, b)
    assert ok6 and r6 == "ok"


def test_v4_gap_top_zone_2h_shift_and_never_moved_pre24h_exclusion(
    tmp_path: Path,
) -> None:
    """Changes 2 & 4: rising ends climax-2h, top every 30m, nm forbids pre-24h ign."""
    store = _make_synthetic_store(tmp_path, n_coins=2, n_bars=900)

    # Change 2: good_rising ends strictly < climax_start - 2h; good_top every 30m
    # from climax_start - 2h to peak (inclusive); good_falling unchanged.
    start_b = 300
    vis_b = 320
    climax_b = 460  # eff_top_b = 460 - 24 = 436
    peak_b = 475  # 475 - 436 = 39 bars (not divisible by 6 -> peak still included)
    post_end_b = 800
    led = V4LedgerItem(
        ledger_id=0,
        cls=V4_CLS_GOOD,
        symbol=store.symbols[0],
        coin_idx=0,
        start_bar=start_b,
        start_epoch=store.idx_to_time(start_b),
        post_end_bar=post_end_b,
        post_end_epoch=store.idx_to_time(post_end_b),
        known_at=store.idx_to_time(post_end_b) + 3600,
        cycle_id=99,
        visible_rise_bar=vis_b,
        visible_rise_epoch=store.idx_to_time(vis_b),
        top_zone_start=store.idx_to_time(climax_b),
        peak_epoch=store.idx_to_time(peak_b),
    )
    pts = generate_points_for_ledger(led, store)
    rising_bars = [p.point_bar for p in pts if p.point_kind == V4_PT_GOOD_RISING]
    top_bars = [p.point_bar for p in pts if p.point_kind == V4_PT_GOOD_TOP]
    fall_bars = [p.point_bar for p in pts if p.point_kind == V4_PT_GOOD_FALLING]

    eff_top_b = climax_b - V4_TOP_PRE_BARS
    assert rising_bars and max(rising_bars) < eff_top_b
    expected_top = list(range(eff_top_b, peak_b + 1, V4_TOP_STEP_BARS))
    if peak_b not in expected_top:
        expected_top.append(peak_b)
    assert top_bars == expected_top
    assert fall_bars == [peak_b + off for off in (48, 96, 144, 192, 240, 288)]

    # Change 4: _sample_never_moved_v4 forbids any 5x ignition in [b - 24h .. b]
    for c in range(2):
        store.set_coin_slice("open", c, 0, 1.0, 900)
        store.set_coin_slice("close", c, 0, 1.0, 900)
        store.set_coin_slice("oi", c, 0, 100.0, 900)
        store.set_coin_slice("volume_usd", c, 0, 10.0, 900)
    # Put a 5x ignition bar at b=350 on coin 0 (covers pre-24h for b in 350..638)
    store.set_coin_slice("oi", 0, 340, 110.0, 360)
    store.set_coin_slice("volume_usd", 0, 339, 80.0, 351)

    bp_list = [store.get_coin_series("bar_present", c) for c in range(2)]
    pref_list = []
    for c in range(2):
        tm = compute_5x_trigger_mask_24h_numba(
            store.get_coin_series("volume_usd", c),
            store.get_coin_series("oi", c),
            bp_list[c],
        )
        pr = np.zeros(901, dtype=np.int32)
        pr[1:] = np.cumsum(tm, dtype=np.int32)
        pref_list.append(pr)

    pairs, drops = _sample_never_moved_v4(
        store, pref_list, bp_list, daily_quota=20
    )
    assert drops.get("triggered_5x_in_pre24h", 0) > 0
    for c, b in pairs:
        lo_c = max(0, b - (V4_WINDOW_BARS - 1))
        hi_c = min(b + 1440, 899)
        assert int(pref_list[c][hi_c + 1] - pref_list[c][lo_c]) == 0
        if b >= 576:
            ok_r, _ = check_v4_rise_test(store, c, b)
            assert not ok_r

"""Comprehensive unit tests for V7 (Amendments 1 & 2, final)."""

from __future__ import annotations

import math
from datetime import datetime
from pathlib import Path

import numpy as np

from backend.library_match.constants import (
    BAR_SEC,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_CLS_GOOD,
    V4_PT_GOOD_RISING,
    V7_WATCH_MAX_BARS,
)
from backend.library_match.matcher_interface import OpenPickState
from backend.library_match.refs import HourlyDetectorTimeline
from backend.library_match.service import LivePicksService
from backend.library_match.store import FLOAT_FIELDS, MarketStore
from backend.library_match.v4_refs import V4LedgerCatalog, V4LedgerItem
from backend.library_match.v6_engine import V6Matcher
from backend.library_match.v6_library import (
    build_v6_snapshot_streaming_to_disk,
    load_v6_snapshot_mmap,
)
from backend.library_match.v7_states import (
    compute_activity_ratio,
    compute_spot_close_scaled,
    compute_v7_buy_tag,
    evaluate_v7_state,
    is_v7_back_below,
    is_v7_weak_breakdown,
)
from tests.test_library_match_v6_engine import (
    _build_synthetic_store,
    _make_snapshot_from_store,
    _set_field_val,
)
from tests.test_library_match_v6_service import _InMemoryPicksDB


def _make_clean_demand_store(
    tmp_path: Path,
    symbols: list[str],
    *,
    n_bars: int = 720,
    spot_flags: list[bool] | None = None,
) -> MarketStore:
    """Synthetic store where coin 0 is clean NEW_MONEY DEMAND around bars 560..600."""
    store = _build_synthetic_store(
        tmp_path, symbols, n_bars=n_bars, spot_flags=spot_flags
    )
    # Keep account_ls_ratio slightly falling so coin 0 is NOT late_longs by default
    t = np.arange(n_bars, dtype=np.float64)
    for c in range(len(symbols)):
        store.set_coin_slice(
            "account_ls_ratio", c, 0, (1.5 - 0.0005 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_account_ls_ratio", c, 0, (1.4 - 0.0002 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_position_ls_ratio", c, 0, (1.5 + 0.0003 * t).astype(np.float32)
        )
        # Ensure strong activity ratio (> 5x prior 288 median) on 540..620
        vol = np.full(n_bars, 50_000.0, dtype=np.float32)
        vol[540:620] = 400_000.0
        store.set_coin_slice("volume_usd", c, 0, vol)
        store.set_coin_slice("trade_count", c, 0, vol / np.float32(500.0))
        store.set_coin_slice("delta_usd", c, 0, vol * np.float32(0.1))
        # Monotonically rising close on 540..620 so close > close(t-12) & > prior12_high
        px = store.get_coin_series("close", c, 0, n_bars).copy()
        for b in range(540, min(630, n_bars)):
            px[b] = np.float32(10.0 * math.exp(0.002 * (b - 500)))
        for fn in ("open", "high", "low", "close"):
            store.set_coin_slice(fn, c, 0, px)
        # Realistic collector spot_premium = 0.002 (+20 bps)
        if spot_flags is None or spot_flags[c]:
            store.set_coin_slice(
                "spot_premium", c, 0, np.full(n_bars, 0.002, dtype=np.float32)
            )
    return store


def _make_weak_bar(
    store: MarketStore,
    c: int,
    bar: int,
    *,
    story: str = "LONGS_LEAVE",
    drop_px_factor: float = 0.85,
    oi_factor: float = 0.85,
) -> None:
    """Configure `bar` (and 1h window ending at `bar`) as a clean WEAKNESS bar."""
    for fn in ("open", "high", "low", "close"):
        prev_px = float(store.get_close(c, bar - 12))
        _set_field_val(store, fn, c, bar, bar + 1, prev_px * drop_px_factor)
    _set_field_val(store, "delta_usd", c, bar - 11, bar + 1, -50_000.0)
    oi_12 = float(store.get_float("oi", c, bar - 12))
    _set_field_val(store, "oi", c, bar, bar + 1, oi_12 * oi_factor)
    if story == "LONGS_LEAVE":
        # OI down, acc UP, top_pos NOT up
        acc_12 = float(store.get_float("account_ls_ratio", c, bar - 12))
        tpos_12 = float(store.get_float("top_position_ls_ratio", c, bar - 12))
        _set_field_val(store, "account_ls_ratio", c, bar, bar + 1, acc_12 + 0.15)
        _set_field_val(store, "top_position_ls_ratio", c, bar, bar + 1, tpos_12 - 0.10)
    elif story == "LIQUIDATION":
        # OI drop > OI_pull75, acc DOWN (not LONGS_LEAVE!), basis/funding NOT up
        acc_12 = float(store.get_float("account_ls_ratio", c, bar - 12))
        _set_field_val(store, "account_ls_ratio", c, bar, bar + 1, acc_12 - 0.15)
        b_12 = float(store.get_float("basis_last", c, bar - 12))
        f_12 = float(store.get_float("funding_rate", c, bar - 12))
        _set_field_val(store, "basis_last", c, bar, bar + 1, b_12 - 2.0)
        _set_field_val(store, "funding_rate", c, bar, bar + 1, f_12 - 0.0001)


def test_v7_all_four_stories_and_removed_shorts_press(tmp_path: Path):
    """All 4 stories true/false; old SHORTS_PRESS (squeeze pullback) is NOT weakness."""
    store = _make_clean_demand_store(tmp_path, ["A-USDT-SWAP"], n_bars=640)
    b = 580
    dt = store.idx_to_time(b) + DECISION_DELAY_SEC

    # 1) DEMAND -> NEW_MONEY true
    st = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st.demand_ok is True
    assert st.demand_story == "NEW_MONEY"
    assert st.state == "demand"

    # NEW_MONEY false when late_longs (acc up, top_acc up, basis up, fund not down)
    _set_field_val(store, "account_ls_ratio", 0, b, b + 1, 2.0)
    _set_field_val(store, "top_account_ls_ratio", 0, b, b + 1, 2.0)
    _set_field_val(store, "basis_last", 0, b, b + 1, 15.0)
    _set_field_val(store, "funding_rate", 0, b, b + 1, 0.0002)
    st_ll = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_ll.demand_ok is False
    assert st_ll.state == "neutral"

    # 2) DEMAND -> SQUEEZE true (OI <= 0, basis<0 or fund<0 or acc down, tpos >= 0)
    oi_12 = float(store.get_float("oi", 0, b - 12))
    _set_field_val(store, "oi", 0, b, b + 1, oi_12 * 0.98)
    _set_field_val(store, "basis_last", 0, b, b + 1, -5.0)
    st_sq = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_sq.demand_ok is True
    assert st_sq.demand_story == "SQUEEZE"

    # SQUEEZE false when top_position_ls down
    tpos_12 = float(store.get_float("top_position_ls_ratio", 0, b - 12))
    _set_field_val(store, "top_position_ls_ratio", 0, b, b + 1, tpos_12 - 0.1)
    st_sq_f = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_sq_f.demand_ok is False

    # 3) WEAKNESS -> LONGS_LEAVE true & false
    store_w = _make_clean_demand_store(tmp_path / "w", ["A-USDT-SWAP"], n_bars=640)
    _make_weak_bar(store_w, 0, b, story="LONGS_LEAVE", oi_factor=0.98)
    st_w1 = evaluate_v7_state(store_w, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_w1.weakness_ok is True
    assert st_w1.weakness_story == "LONGS_LEAVE"
    assert st_w1.state == "weakness"
    # LONGS_LEAVE false if top_position_ls rises
    tpos_12w = float(store_w.get_float("top_position_ls_ratio", 0, b - 12))
    _set_field_val(store_w, "top_position_ls_ratio", 0, b, b + 1, tpos_12w + 0.2)
    st_w1f = evaluate_v7_state(store_w, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_w1f.weakness_ok is False

    # 4) WEAKNESS -> LIQUIDATION (falling OI > OI_pull75, falling ratio, basis/fund)
    store_l = _make_clean_demand_store(tmp_path / "l", ["A-USDT-SWAP"], n_bars=640)
    _make_weak_bar(store_l, 0, b, story="LIQUIDATION", oi_factor=0.88)  # 12% drop > 5%
    st_liq = evaluate_v7_state(store_l, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_liq.weakness_ok is True
    assert st_liq.weakness_story == "LIQUIDATION"
    assert st_liq.oi_drop_1h is not None and st_liq.oi_drop_1h > 0.05
    # LIQUIDATION false if OI drop <= OI_pull75
    st_liq_f1 = evaluate_v7_state(store_l, 0, b, dt, activity_t=2.0, oi_pull75=0.20)
    assert st_liq_f1.weakness_ok is False
    # LIQUIDATION false if BOTH basis and funding went UP
    _set_field_val(store_l, "basis_last", 0, b, b + 1, 20.0)
    _set_field_val(store_l, "funding_rate", 0, b, b + 1, 0.001)
    st_liq_f2 = evaluate_v7_state(store_l, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_liq_f2.weakness_ok is False

    # 5) Amendment 2 #2: Normal squeeze pullback (old SHORTS_PRESS: OI up, basis down,
    #    account ratio up) MUST NOT be WEAKNESS!
    store_sp = _make_clean_demand_store(tmp_path / "sp", ["A-USDT-SWAP"], n_bars=640)
    for fn in ("open", "high", "low", "close"):
        prev_px = float(store_sp.get_close(0, b - 12))
        _set_field_val(store_sp, fn, 0, b, b + 1, prev_px * 0.95)
    _set_field_val(store_sp, "delta_usd", 0, b - 11, b + 1, -50_000.0)
    oi_12sp = float(store_sp.get_float("oi", 0, b - 12))
    _set_field_val(store_sp, "oi", 0, b, b + 1, oi_12sp * 1.10)  # OI UP
    _set_field_val(store_sp, "basis_last", 0, b, b + 1, -10.0)  # basis DOWN
    acc_12sp = float(store_sp.get_float("account_ls_ratio", 0, b - 12))
    _set_field_val(
        store_sp, "account_ls_ratio", 0, b, b + 1, acc_12sp + 0.15
    )  # ratio UP
    st_sp = evaluate_v7_state(store_sp, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_sp.weakness_ok is False
    assert st_sp.state == "neutral"


def test_v7_spot_price_from_spot_premium_spot_delta_ignored_and_perp_only(
    tmp_path: Path,
):
    """Amendment 2 #4: spot delta ignored; spot price derived from spot_premium."""
    store = _make_clean_demand_store(
        tmp_path, ["PAIRED-USDT-SWAP", "PERP-USDT-SWAP"], spot_flags=[True, False]
    )
    b = 580
    dt = store.idx_to_time(b) + DECISION_DELAY_SEC

    # Formula check: spot_close * mult = perp_close / (1 + spot_premium)
    px = float(store.get_close(0, b))
    _set_field_val(store, "spot_premium", 0, b, b + 1, 0.05)
    assert math.isclose(
        compute_spot_close_scaled(store, 0, b) or 0.0, px / 1.05, rel_tol=1e-5
    )
    _set_field_val(store, "spot_premium", 0, b, b + 1, 0.002)

    # Spot taker delta negative during strong DEMAND run -> STILL DEMAND (stored only!)
    _set_field_val(store, "spot_delta_usd", 0, b - 11, b + 1, -999_000.0)
    st_d = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_d.demand_ok is True
    assert st_d.spot1h is not None and st_d.spot1h < 0.0

    # If spot_premium surges so derived spot_close <= spot_close(t-12) -> DEMAND false!
    _set_field_val(store, "spot_premium", 0, b, b + 1, 0.25)
    st_d_blk = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_d_blk.demand_ok is False

    # Paired coin with missing spot_premium -> spot_price unknown!
    _set_field_val(store, "spot_premium", 0, b, b + 1, float("nan"))
    st_d_unk = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_d_unk.demand_ok is None
    assert "spot_price" in st_d_unk.demand_missing

    # Confirmed unlisted perp-only coin (spot_valid == 0): spot left out cleanly!
    st_perp = evaluate_v7_state(store, 1, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_perp.has_spot_pair is False
    assert st_perp.demand_ok is True
    assert "spot_price" not in st_perp.missing_inputs


def test_v7_each_missing_input_per_rule_isolation_and_ratio_window(tmp_path: Path):
    """Section 5/8 + Amendment 1 #2/#3 + Amendment 2 #8: missing inputs & isolation."""
    b = 580
    # 1) Missing T blocks DEMAND only (NOT back_below, NOT two_weak, NOT LONGS_LEAVE)
    store_t = _make_clean_demand_store(tmp_path / "mt", ["A-USDT-SWAP"], n_bars=640)
    dt = store_t.idx_to_time(b) + DECISION_DELAY_SEC
    st_nt = evaluate_v7_state(store_t, 0, b, dt, activity_t=None, oi_pull75=0.05)
    assert st_nt.demand_ok is None and "activity_t" in st_nt.demand_missing
    assert st_nt.back_below_ready is not None
    assert st_nt.weakness_ok is False

    # On a WEAKNESS bar with missing T, LONGS_LEAVE and two_weak STILL evaluate!
    _make_weak_bar(store_t, 0, b, story="LONGS_LEAVE", oi_factor=0.88)
    st_w_nt = evaluate_v7_state(store_t, 0, b, dt, activity_t=None, oi_pull75=0.05)
    assert st_w_nt.weakness_ok is True
    assert st_w_nt.two_weak_bar_ok is True  # Active NOT required!

    # 2) Missing OI_pull75 blocks LIQUIDATION & two_weak, NOT DEMAND or back_below!
    store_p = _make_clean_demand_store(tmp_path / "mp", ["A-USDT-SWAP"], n_bars=640)
    st_dp = evaluate_v7_state(store_p, 0, b, dt, activity_t=2.0, oi_pull75=None)
    assert st_dp.demand_ok is True  # unaffected!
    _make_weak_bar(store_p, 0, b, story="LIQUIDATION", oi_factor=0.88)
    st_lp = evaluate_v7_state(store_p, 0, b, dt, activity_t=2.0, oi_pull75=None)
    assert st_lp.weakness_ok is None and "oi_pull75" in st_lp.weakness_missing
    assert st_lp.two_weak_bar_ok is None and "oi_pull75" in st_lp.two_weak_missing
    assert st_lp.back_below_ready is True  # back_below does NOT need OI_pull75!

    # 3) Each missing series individually makes DEMAND unknown and names it
    missing_cases = [
        ("close", "price"),
        ("delta_usd", "taker_delta"),
        ("spot_premium", "spot_price"),
        ("oi", "oi"),
        ("basis_last", "basis"),
        ("funding_rate", "funding"),
        ("volume_usd", "activity"),
        ("trade_count", "activity"),
    ]
    for field_name, expected_tag in missing_cases:
        st_m = _make_clean_demand_store(
            tmp_path / f"m_{field_name}", ["A-USDT-SWAP"], n_bars=640
        )
        _set_field_val(st_m, field_name, 0, b, b + 1, float("nan"))
        if field_name == "basis_last":
            _set_field_val(st_m, "basis_avg", 0, b, b + 1, float("nan"))
        ev = evaluate_v7_state(st_m, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
        assert ev.demand_ok is None, f"{field_name} failed to make DEMAND unknown"
        assert expected_tag in ev.demand_missing, f"{field_name} missing {expected_tag}"

    # 4) Delayed ratios (Amendment 2 #8): u in [t-3..t] vs [u-15..u-12]
    st_r = _make_clean_demand_store(tmp_path / "mr", ["A-USDT-SWAP"], n_bars=640)
    # Unpublished on t, t-1, t-2 (lag huge), published at u = t-3 -> STILL VALID!
    _set_field_val(st_r, "account_ls_lag", 0, b - 2, b + 1, 999999)
    ev_u3 = evaluate_v7_state(st_r, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert ev_u3.demand_ok is True
    # Also unpublished at t-3 (all 4 bars t-3..t unpublished) -> UNKNOWN!
    _set_field_val(st_r, "account_ls_lag", 0, b - 3, b + 1, 999999)
    ev_u4 = evaluate_v7_state(st_r, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert ev_u4.demand_ok is None and "account_ls" in ev_u4.demand_missing


def test_v7_exits_squeeze_pullback_holds_liquidation_sells_back_below_and_cycle_over(
    tmp_path: Path,
):
    """Amendment 2 final requirement tests for leaving rules & non-selling guards."""
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP"]
    store = _make_clean_demand_store(tmp_path, syms, n_bars=680)
    dec_bar = 560
    entry_bar = 561
    entry_low = float(
        np.min(store.get_coin_series("close", 0, dec_bar - 12, dec_bar))
    )  # L_entry
    snap = _make_snapshot_from_store(
        store,
        [
            (1, dec_bar, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 566, "D"),
            (2, dec_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 620, "C"),
        ],
        t50_h_val=5.0,
        lag_tau=0.01,  # tiny tau to prove Lag alone NEVER sells!
        activity_t=2.0,
        oi_pull75=0.05,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, dec_bar, store.idx_to_time(dec_bar) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt_iso = datetime.fromtimestamp(store.idx_to_time(dec_bar), tz=UTC).isoformat()

    def _mk_pos(**kw) -> OpenPickState:
        base = dict(
            pick_id=1,
            symbol="LIVE-USDT-SWAP",
            coin_idx=0,
            decision_bar_epoch=store.idx_to_time(dec_bar),
            entry_bar_epoch=store.idx_to_time(entry_bar),
            entry_price=10.0,
            has_spot=True,
            library_version="2027-01-01",
            rule_version=LIBRARY_RULE_VERSION,
            frozen_base=dict(fb),
            current_cycle_id=101,
            current_symbol="R1-USDT-SWAP",
            current_point_at=pt_iso,
            current_point_idx=0,
            entry_low=entry_low,
        )
        base.update(kw)
        return OpenPickState(**base)

    # A) Normal squeeze pullback (OI up, basis down, ratio up, close > L_entry)
    #    MUST NOT sell — even if Lag > tau AND matched cycle hit top!
    b_pb = 566  # R1 hits top_zone_start at 566!
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 0, b_pb - 1, b_pb + 1, entry_low * 1.02)
    _set_field_val(store, "delta_usd", 0, b_pb - 12, b_pb + 1, -50_000.0)
    oi_ref = float(store.get_float("oi", 0, b_pb - 12))
    _set_field_val(store, "oi", 0, b_pb - 1, b_pb + 1, oi_ref * 1.12)  # OI UP
    _set_field_val(store, "basis_last", 0, b_pb - 1, b_pb + 1, -8.0)  # basis DOWN
    acc_ref = float(store.get_float("account_ls_ratio", 0, b_pb - 12))
    _set_field_val(
        store, "account_ls_ratio", 0, b_pb - 1, b_pb + 1, acc_ref + 0.15
    )  # ratio UP
    pos_pb = _mk_pos()
    r_pb = matcher.check_open_pick(
        store, snap, pos_pb, b_pb, store.idx_to_time(b_pb) + DECISION_DELAY_SEC
    )
    assert r_pb.exit_reason is None  # Squeeze pullback + cycle top + Lag NEVER sells!
    assert r_pb.cycle_over_reached is True  # cycle_over flag IS persisted!

    # B) Price alone below L_entry (with positive delta / buy1h) NEVER sells!
    store_p = _make_clean_demand_store(tmp_path / "pa", syms, n_bars=680)
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store_p, fn, 0, 563, 564, entry_low * 0.90)
    _set_field_val(store_p, "delta_usd", 0, 550, 564, 50_000.0)  # buying, not selling
    r_pa = matcher.check_open_pick(
        store_p, snap, _mk_pos(), 563, store_p.idx_to_time(563) + DECISION_DELAY_SEC
    )
    assert r_pa.exit_reason is None

    # C) SHAKEOUT blocks back_below (OI >= 0, acc < 0, top_pos >= 0)
    store_sh = _make_clean_demand_store(tmp_path / "sh", syms, n_bars=680)
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store_sh, fn, 0, 563, 564, entry_low * 0.90)
    _set_field_val(store_sh, "delta_usd", 0, 552, 564, -50_000.0)
    oi_s = float(store_sh.get_float("oi", 0, 563 - 12))
    _set_field_val(store_sh, "oi", 0, 563, 564, oi_s * 1.05)  # d_oi >= 0
    acc_s = float(store_sh.get_float("account_ls_ratio", 0, 563 - 12))
    _set_field_val(store_sh, "account_ls_ratio", 0, 563, 564, acc_s - 0.1)  # d_acc < 0
    tpos_s = float(store_sh.get_float("top_position_ls_ratio", 0, 563 - 12))
    _set_field_val(
        store_sh, "top_position_ls_ratio", 0, 563, 564, tpos_s + 0.1
    )  # d_tpos >= 0
    r_sh = matcher.check_open_pick(
        store_sh, snap, _mk_pos(), 563, store_sh.idx_to_time(563) + DECISION_DELAY_SEC
    )
    assert r_sh.exit_reason is None

    # D) Liquidation dump (falling OI > OI_pull75 AND falling ratio AND falling basis)
    #    DOES sell: (1) back_below (< L_entry), (2) two_weak (>= L_entry, 2 adjacent
    #    bars even with Active == False!), (3) cycle_over when top reached!
    store_ld = _make_clean_demand_store(tmp_path / "ld", syms, n_bars=680)
    # Make Active == False on bars 562..565 to prove two_weak doesn't need Active!
    _set_field_val(store_ld, "volume_usd", 0, 562, 566, 10_000.0)
    _set_field_val(store_ld, "trade_count", 0, 562, 566, 20.0)
    # Set close > L_entry (so back_below does NOT fire) yet < prior12_low!
    high_entry_low = entry_low * 0.50
    _make_weak_bar(
        store_ld, 0, 563, story="LIQUIDATION", drop_px_factor=0.90, oi_factor=0.88
    )
    _make_weak_bar(
        store_ld, 0, 564, story="LIQUIDATION", drop_px_factor=0.86, oi_factor=0.86
    )
    pos_tw = _mk_pos(entry_low=high_entry_low)
    r_tw1 = matcher.check_open_pick(
        store_ld, snap, pos_tw, 563, store_ld.idx_to_time(563) + DECISION_DELAY_SEC
    )
    assert r_tw1.exit_reason is None  # 1 bar only
    assert r_tw1.v7_state == "weakness" and r_tw1.v7_story == "LIQUIDATION"
    assert r_tw1.v7_active is False
    r_tw2 = matcher.check_open_pick(
        store_ld, snap, pos_tw, 564, store_ld.idx_to_time(564) + DECISION_DELAY_SEC
    )
    assert r_tw2.exit_reason == "two_weak"  # 2 adjacent bars sell without Active!

    # Now with real L_entry (close < L_entry): fires back_below immediately on bar 563!
    pos_bb = _mk_pos(entry_low=float(store_ld.get_close(0, 563)) * 1.05)
    r_bb = matcher.check_open_pick(
        store_ld, snap, pos_bb, 563, store_ld.idx_to_time(563) + DECISION_DELAY_SEC
    )
    assert r_bb.exit_reason == "back_below"

    # E) Persisted cycle_over_reached + WEAKNESS -> cycle_over (1 bar & > L_entry)
    pos_co = _mk_pos(entry_low=high_entry_low, cycle_over_reached=True)
    r_co = matcher.check_open_pick(
        store_ld, snap, pos_co, 563, store_ld.idx_to_time(563) + DECISION_DELAY_SEC
    )
    assert r_co.exit_reason == "cycle_over"

    # F) Amendment 2 #6: matched cycle history ends while rising -> switch or ended
    snap_end = _make_snapshot_from_store(
        store,
        [
            (
                1,
                dec_bar,
                dec_bar + 2,
                V4_CLS_GOOD,
                V4_PT_GOOD_RISING,
                101,
                610,
                "D",
            ),  # ends at +2!
            (
                2,
                dec_bar,
                640,
                V4_CLS_GOOD,
                V4_PT_GOOD_RISING,
                102,
                620,
                "C",
            ),  # still rising!
        ],
        t50_h_val=5.0,
        activity_t=2.0,
        oi_pull75=0.05,
    )
    store_sw = _make_clean_demand_store(tmp_path / "sw", syms, n_bars=680)
    pos_sw = _mk_pos()
    r_sw = matcher.check_open_pick(
        store_sw, snap_end, pos_sw, dec_bar + 4, store_sw.idx_to_time(dec_bar + 4) + 595
    )
    assert r_sw.action == "switch"
    assert r_sw.current_cycle_id == 102
    assert pos_sw.switch_count == 1
    assert r_sw.cycle_ended is False

    # With NO switch left (switch_count=1) and history ended -> sets cycle_ended=True!
    pos_ce = _mk_pos(switch_count=1)
    r_ce = matcher.check_open_pick(
        store_sw, snap_end, pos_ce, dec_bar + 4, store_sw.idx_to_time(dec_bar + 4) + 595
    )
    assert r_ce.exit_reason is None
    assert r_ce.cycle_ended is True
    assert pos_ce.cycle_ended is True


async def test_v7_service_watch_lifecycle_cooldown_restart_and_fills(
    tmp_path: Path,
):
    """Full service V7 WATCH lifecycle: mark never buys, straight/recovered, cancel,
    expiry, missing bar, 8h cooldown, restart in WATCH & holding, next-bar entry,
    delayed exit fill flag, and prefix causality."""
    syms = [
        "STR-USDT-SWAP",  # straight route
        "REC-USDT-SWAP",  # recovered route (dip then SQUEEZE confirm with OI < mark_oi)
        "CAN-USDT-SWAP",  # watch cancelled (close < L & buy1h < 0)
        "R1-USDT-SWAP",
        "R2-USDT-SWAP",
        "R3-USDT-SWAP",
        *[f"PAD{i}-USDT-SWAP" for i in range(8)],
    ]
    store = _make_clean_demand_store(tmp_path, syms, n_bars=950)
    # Give R1, R2, R3 matching windows at 580..590
    snap = _make_snapshot_from_store(
        store,
        [
            (3, 581, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 640, "D"),
            (4, 581, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 640, "C"),
            (5, 581, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 640, "S1"),
        ],
        t50_spot=5.0,
        t50_nospot=5.0,
        activity_t=2.0,
        oi_pull75=0.05,
    )
    db = _InMemoryPicksDB()
    svc1 = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )

    # Bar 580: ALL 3 coins mark WATCH — NEVER buy on mark bar!
    s580 = await svc1.run_scan(
        db,
        store.idx_to_time(580),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP", "REC-USDT-SWAP", "CAN-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s580.qualified == 0
    assert set(s580.watch_marks) == {"STR-USDT-SWAP", "REC-USDT-SWAP", "CAN-USDT-SWAP"}
    assert len(db.watches) == 3

    # Setup bar 581:
    # - STR: continues rising with DEMAND -> straight BUY!
    # - REC: dips below M with delta < 0 (> L) -> dip_seen=True, stays in WATCH!
    # - CAN: drops below L with buy1h < 0 -> WATCH cancelled!
    m_rec = db.watches["REC-USDT-SWAP"]["mark_price"]
    l_can = db.watches["CAN-USDT-SWAP"]["watch_low"]
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 1, 581, 582, m_rec * 0.995)  # dip below M, > L
        _set_field_val(store, fn, 2, 581, 582, l_can * 0.95)  # below L -> cancel!
    _set_field_val(store, "delta_usd", 1, 581, 582, -10_000.0)
    _set_field_val(store, "delta_usd", 2, 570, 582, -50_000.0)  # buy1h < 0

    # RESTART service before bar 581 -> WATCHes MUST survive restart!
    svc2 = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    s581 = await svc2.run_scan(
        db,
        store.idx_to_time(581),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP", "REC-USDT-SWAP", "CAN-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s581.buy_symbols == ["STR-USDT-SWAP"]
    assert "STR-USDT-SWAP" not in db.watches  # cleared on buy (Amendment 2 #9)!
    assert "CAN-USDT-SWAP" not in db.watches  # cancelled!
    assert "REC-USDT-SWAP" in db.watches and db.watches["REC-USDT-SWAP"]["dip_seen"]
    p_str = next(p for p in db.picks.values() if p["symbol"] == "STR-USDT-SWAP")
    assert p_str["watch_route"] == "straight"
    assert p_str["mark_story"] == "NEW_MONEY"
    assert p_str["buy_story"] == "NEW_MONEY"
    assert p_str["entry_low"] is not None
    assert p_str["mark_low"] is not None

    # Bar 582:
    # - STR entry fills on exact next bar 582 -> holding!
    # - REC confirms > M with SQUEEZE (even with OI < mark_oi!) -> recovered BUY!
    #   Also negative basis & funding -> tag == "discount"!
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 1, 582, 583, m_rec * 1.04)
    _set_field_val(store, "delta_usd", 1, 582, 583, 200_000.0)
    oi_rec_m = db.watches["REC-USDT-SWAP"]["mark_oi"]
    _set_field_val(store, "oi", 1, 582, 583, oi_rec_m * 0.95)  # OI < mark_oi!
    _set_field_val(store, "basis_last", 1, 582, 583, -5.0)
    _set_field_val(store, "funding_rate", 1, 582, 583, -0.0002)

    s582 = await svc2.run_scan(
        db,
        store.idx_to_time(582),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP", "REC-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p_str["state"] == "holding"
    assert s582.buy_symbols == ["REC-USDT-SWAP"]
    assert "REC-USDT-SWAP" not in db.watches
    p_rec = next(p for p in db.picks.values() if p["symbol"] == "REC-USDT-SWAP")
    assert p_rec["watch_route"] == "recovered"
    assert p_rec["dip_seen"] is True
    assert p_rec["buy_story"] == "SQUEEZE"
    assert p_rec["watch_tag"] == "discount"

    # Bar 583:
    # - REC's next bar (583) MISSING -> entry cancelled immediately (Amendment 1 #5)
    #   AND WATCH remains cleared (Amendment 2 #9)!
    # - Trigger STR back_below liquidation exit on bar 583!
    _set_field_val(store, "bar_present", 1, 583, 584, 0)
    _make_weak_bar(store, 0, 583, story="LIQUIDATION", drop_px_factor=0.70)
    s583 = await svc2.run_scan(
        db,
        store.idx_to_time(583),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP", "REC-USDT-SWAP"] + syms[3:],
        collection_modes_override=[],
    )
    assert p_rec["state"] == "left" and p_rec["exit_reason"] == "entry_missing"
    assert "REC-USDT-SWAP" not in db.watches
    assert p_str["state"] == "left" and p_str["exit_reason"] == "back_below"
    assert p_str["exit_bar"] is None
    assert "STR-USDT-SWAP" in s583.exit_symbols

    # Bar 584: STR's exit bar 584 is MISSING -> still pending exit fill!
    _set_field_val(store, "bar_present", 0, 584, 585, 0)
    await svc2.run_scan(
        db,
        store.idx_to_time(584),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP"] + syms[3:],
        collection_modes_override=[],
    )
    assert p_str["exit_bar"] is None

    # Bar 585: STR's next observed close arrives -> delayed exit fill flagged (delay=1)!
    await svc2.run_scan(
        db,
        store.idx_to_time(585),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP"] + syms[3:],
        collection_modes_override=[],
    )
    assert p_str["exit_bar"] == datetime.fromtimestamp(store.idx_to_time(585), tz=UTC)
    assert p_str["exit_delay_bars"] == 1

    # Bar 586 (inside 8h cooldown after exit at 585): STR MUST NOT start WATCH!
    # Restore DEMAND conditions on STR at bar 586
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 0, 586, 587, 30.0)
    _set_field_val(store, "delta_usd", 0, 575, 587, 100_000.0)
    _set_field_val(store, "oi", 0, 586, 587, 2_000_000.0)
    s586 = await svc2.run_scan(
        db,
        store.idx_to_time(586),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["STR-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert "STR-USDT-SWAP" not in db.watches
    assert s586.watch_marks == []

    # WATCH expiry at 288 bars & missing-bar end of WATCH
    db.watches["CAN-USDT-SWAP"] = {
        "symbol": "CAN-USDT-SWAP",
        "rule_version": LIBRARY_RULE_VERSION,
        "mark_bar": datetime.fromtimestamp(
            store.idx_to_time(586 - V7_WATCH_MAX_BARS), tz=UTC
        ),
        "mark_price": 999.0,
        "watch_low": 0.1,
        "mark_oi": 1_000_000.0,
        "mark_spot_delta": 0.0,
        "mark_story": "NEW_MONEY",
        "dip_seen": False,
        "dip_bar": None,
        "last_checked_bar": datetime.fromtimestamp(store.idx_to_time(585), tz=UTC),
        "last_state": "neutral",
        "last_story": None,
        "last_block_reason": None,
        "last_missing": [],
    }
    db.watches["REC-USDT-SWAP"] = {
        **db.watches["CAN-USDT-SWAP"],
        "symbol": "REC-USDT-SWAP",
        "mark_bar": datetime.fromtimestamp(store.idx_to_time(580), tz=UTC),
    }
    _set_field_val(store, "bar_present", 1, 587, 588, 0)  # missing bar ends REC watch!
    s587 = await svc2.run_scan(
        db,
        store.idx_to_time(587),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["CAN-USDT-SWAP", "REC-USDT-SWAP"] + syms[3:],
        collection_modes_override=[],
    )
    assert "CAN-USDT-SWAP" not in db.watches  # expired (>= 288 bars)
    assert "REC-USDT-SWAP" not in db.watches  # missing bar ended watch!
    assert {"CAN-USDT-SWAP", "REC-USDT-SWAP"}.issubset(set(s587.watch_ended))


def test_v7_prefix_causality_and_library_t_and_oi_pull75_own_coin_excluded(
    tmp_path: Path,
):
    """Prefix causality + rebuild T (rise-gate only) & OI_pull75 (own coin out)."""
    syms = [f"C{i}-USDT-SWAP" for i in range(4)]
    store = _make_clean_demand_store(tmp_path, syms, n_bars=680)

    # Prefix causality: mutating bars > 580 changes NOTHING at bar 580!
    dt580 = store.idx_to_time(580) + DECISION_DELAY_SEC
    st_before = evaluate_v7_state(store, 0, 580, dt580, activity_t=2.0, oi_pull75=0.05)
    act_before = compute_activity_ratio(store, 0, 580)
    tag_before = compute_v7_buy_tag(store, 0, 580, dt580, st_before)
    for fn in FLOAT_FIELDS:
        _set_field_val(store, fn, 0, 581, 680, 999999.0)
    st_after = evaluate_v7_state(store, 0, 580, dt580, activity_t=2.0, oi_pull75=0.05)
    assert st_after == st_before
    assert compute_activity_ratio(store, 0, 580) == act_before
    assert compute_v7_buy_tag(store, 0, 580, dt580, st_after) == tag_before

    # Rebuild T & OI_pull75 with distinct per-coin values to verify own-coin exclusion!
    store2 = _make_clean_demand_store(tmp_path / "s2", syms, n_bars=680)
    # Give each coin a distinct activity multiple and a distinct 1h OI drop on down bars
    for c in range(4):
        mult = 2.0 + 2.0 * c  # 2, 4, 6, 8
        _set_field_val(store2, "volume_usd", c, 560, 620, 50_000.0 * mult)
        _set_field_val(store2, "trade_count", c, 560, 620, 100.0 * mult)
        # Put 4 down-close bars in [580..600] with OI drop = 0.02*(c+1) (2%, 4%, 6%, 8%)
        for db_i in (582, 585, 588, 591):
            px_12 = float(store2.get_close(c, db_i - 12))
            for fn in ("open", "high", "low", "close"):
                _set_field_val(store2, fn, c, db_i, db_i + 1, px_12 * 0.95)
            oi_12 = float(store2.get_float("oi", c, db_i - 12))
            drop = 0.02 * (c + 1)
            _set_field_val(store2, "oi", c, db_i, db_i + 1, oi_12 * (1.0 - drop))

    ver_ep = store2.idx_to_time(650) + DECISION_DELAY_SEC
    ledgers = [
        V4LedgerItem(
            ledger_id=c,
            cls=V4_CLS_GOOD,
            symbol=syms[c],
            coin_idx=c,
            start_bar=540,
            start_epoch=store2.idx_to_time(540),
            post_end_bar=640,
            post_end_epoch=store2.idx_to_time(640),
            known_at=ver_ep - 600,
            cycle_id=100 + c,
            visible_rise_bar=576,
            visible_rise_epoch=store2.idx_to_time(576),
            top_zone_start=store2.idx_to_time(610),
            peak_epoch=store2.idx_to_time(616),
            trigger_epoch=store2.idx_to_time(576),
        )
        for c in range(4)
    ]
    cat = V4LedgerCatalog(ledgers=ledgers, timeline=HourlyDetectorTimeline({}, ver_ep))
    rep = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        cat,
        store2,
        tmp_path / "lib_v7",
        min_coins_h0=2,
        min_coins_age=2,
        n_threads=1,
    )
    snap = load_v6_snapshot_mmap(rep.output_dir, store2.sym_to_idx, store2.t0_epoch)
    assert snap.activity_t is not None and len(snap.activity_coin_medians) == 4
    assert snap.oi_pull75 is not None and len(snap.oi_pull75_coin_vals) == 4
    # Own-coin exclusion: C0 is lowest -> excluding C0 raises median vs excluding C3!
    assert (snap.activity_threshold_for("C0-USDT-SWAP") or 0.0) > (
        snap.activity_threshold_for("C3-USDT-SWAP") or 0.0
    )
    assert (snap.oi_pull75_for("C0-USDT-SWAP") or 0.0) > (
        snap.oi_pull75_for("C3-USDT-SWAP") or 0.0
    )
    # Sanity helpers
    _ = is_v7_back_below, is_v7_weak_breakdown, BAR_SEC


def test_v7_review1_activity_90pct_finite_and_single_basis_field(tmp_path: Path):
    """Review 1: >=90% (260/288) finite bars for activity; single basis field only."""
    store = _make_clean_demand_store(tmp_path, ["A-USDT-SWAP"], n_bars=640)
    b = 580
    dt = store.idx_to_time(b) + DECISION_DELAY_SEC

    # 1) Activity: 28 NaNs in prior 288 -> 260/288 (>=90%) is VALID
    _set_field_val(store, "volume_usd", 0, b - 288, b - 260, float("nan"))
    assert compute_activity_ratio(store, 0, b) is not None
    # 29 NaNs -> 259/288 (<90%) MUST be unknown (None)!
    _set_field_val(store, "volume_usd", 0, b - 260, b - 259, float("nan"))
    assert compute_activity_ratio(store, 0, b) is None
    st_low = evaluate_v7_state(store, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_low.demand_ok is None and "activity" in st_low.demand_missing

    # 2) Basis: missing basis_last at t-12 with finite basis_avg MUST be unknown
    #    (never compare basis_last at t with basis_avg at t-12!)
    store2 = _make_clean_demand_store(tmp_path / "b", ["A-USDT-SWAP"], n_bars=640)
    _set_field_val(store2, "basis_last", 0, b - 12, b - 11, float("nan"))
    _set_field_val(store2, "basis_avg", 0, b - 12, b - 11, 5.0)
    st_b = evaluate_v7_state(store2, 0, b, dt, activity_t=2.0, oi_pull75=0.05)
    assert st_b.demand_ok is None and "basis" in st_b.demand_missing


async def test_v7_review2_watch_gap_cancel_dip_missing_and_last_checked_bar(
    tmp_path: Path,
):
    """Review 2: WATCH replays skipped scans and always saves last_checked_bar."""
    syms = [
        "CAN-USDT-SWAP",  # cancelled during 3-scan gap -> NO buy on recovery!
        "DIP-USDT-SWAP",  # dipped during 3-scan gap -> buys with route='recovered'!
        "MIS-USDT-SWAP",  # missing bar during 3-scan gap -> NO buy on recovery!
        "UNK-USDT-SWAP",  # unknown demand input -> last_checked_bar MUST still save!
        "R1-USDT-SWAP",
        "R2-USDT-SWAP",
        "R3-USDT-SWAP",
        *[f"P{i}-USDT-SWAP" for i in range(6)],
    ]
    store = _make_clean_demand_store(tmp_path, syms, n_bars=700)
    snap = _make_snapshot_from_store(
        store,
        [
            (4, 584, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 640, "D"),
            (5, 584, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 640, "C"),
            (6, 584, 660, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 640, "S1"),
        ],
        t50_spot=5.0,
        t50_nospot=5.0,
        activity_t=2.0,
        oi_pull75=0.05,
    )
    db = _InMemoryPicksDB()
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    # Bar 580: mark all 4 test coins into WATCH
    watch_syms = ["CAN-USDT-SWAP", "DIP-USDT-SWAP", "MIS-USDT-SWAP", "UNK-USDT-SWAP"]
    s0 = await svc.run_scan(
        db,
        store.idx_to_time(580),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=watch_syms,
        collection_modes_override=[],
    )
    assert set(s0.watch_marks) == set(watch_syms)
    m_dip = db.watches["DIP-USDT-SWAP"]["mark_price"]
    l_can = db.watches["CAN-USDT-SWAP"]["watch_low"]

    # On bar 581: make UNK's basis missing (demand input unknown!) ->
    # verify last_checked_bar IS STILL SAVED on bar 581!
    _set_field_val(store, "basis_last", 3, 581, 582, float("nan"))
    await svc.run_scan(
        db,
        store.idx_to_time(581),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["UNK-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert db.watches["UNK-USDT-SWAP"]["last_checked_bar"] == datetime.fromtimestamp(
        store.idx_to_time(581), tz=UTC
    )
    assert "basis" in db.watches["UNK-USDT-SWAP"]["last_missing"]

    # Now SKIP scans 581, 582, 583 for CAN, DIP, MIS (3-scan gap!) and inject events
    # at bar 582 inside the gap:
    # - CAN (0): drops below L with buy1h < 0 at bar 582, then surges > M at bar 584
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 0, 582, 583, l_can * 0.90)
    _set_field_val(store, "delta_usd", 0, 582, 583, -2_000_000.0)
    # Restore strong DEMAND & > M on bar 584 for CAN
    _set_field_val(store, "delta_usd", 0, 583, 585, 2_500_000.0)

    # - DIP (1): dips below M (> L) with delta < 0 at bar 582, recovers > M at bar 584
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 1, 582, 583, m_dip * 0.995)
    _set_field_val(store, "delta_usd", 1, 582, 583, -10_000.0)
    for fn in ("open", "high", "low", "close"):
        _set_field_val(store, fn, 1, 584, 585, m_dip * 1.05)

    # - MIS (2): missing bar at 582, present & > M at 584
    _set_field_val(store, "bar_present", 2, 582, 583, 0)

    # Run scan at bar 584 (after 3-scan gap!):
    s584 = await svc.run_scan(
        db,
        store.idx_to_time(584),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=syms,
        collection_modes_override=[],
    )
    # CAN was cancelled in the gap -> WATCH ended, NEVER bought!
    assert "CAN-USDT-SWAP" not in s584.buy_symbols
    assert "CAN-USDT-SWAP" not in db.watches
    assert "CAN-USDT-SWAP" in s584.watch_ended
    # MIS had missing bar in the gap -> WATCH ended, NEVER bought!
    assert "MIS-USDT-SWAP" not in s584.buy_symbols
    assert "MIS-USDT-SWAP" not in db.watches
    assert "MIS-USDT-SWAP" in s584.watch_ended
    # DIP noted dip in the gap -> bought with route == 'recovered'!
    assert "DIP-USDT-SWAP" in s584.buy_symbols
    p_dip = next(p for p in db.picks.values() if p["symbol"] == "DIP-USDT-SWAP")
    assert p_dip["watch_route"] == "recovered"
    assert p_dip["dip_seen"] is True

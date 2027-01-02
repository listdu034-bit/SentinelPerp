"""Unit tests for Matching v6 engine, story facts, and R1–R10 invariants."""

from __future__ import annotations

import math
from collections.abc import Sequence
from pathlib import Path

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_CLS_NEVER_MOVED,
    V4_PT_FAILED,
    V4_PT_GOOD_RISING,
    V4_PT_NEVER_MOVED,
    V6_AGE_BARS,
    V6_KIND_NAMES,
    V6_LAG_KIND_NAMES,
    V6_LAG_N_KINDS_ALL,
    V6_LAG_N_KINDS_NO_SPOT,
    V6_N_KINDS_ALL,
    V6_N_KINDS_NO_SPOT,
)
from backend.library_match.matcher_interface import OpenPickState
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    V4_WINDOW_BARS,
    extract_window_289_checked,
)
from backend.library_match.v4_refs import V4PointItem
from backend.library_match.v6_engine import (
    _REANCHOR_CH_ARR,
    KIND_FINAL_LEN,
    KIND_FINAL_MAT,
    KIND_PATH_LEN,
    KIND_PATH_MAT,
    KIND_POST_LEN,
    KIND_POST_MAT,
    V6AgeCurves,
    V6LagCurves,
    V6LibrarySnapshot,
    V6Matcher,
    _last_valid_pre_anchor_numba,
    compute_final6_mean_numba,
    compute_kind_norms_289_numba,
    eval_pair_trajectory_every_bar_numba,
    eval_whole_and_post_at_l_numba,
)
from backend.library_match.v6_story import (
    compute_check_story_facts,
    compute_pick_story_facts,
)

T0_EPOCH = 1796083200  # 2026-12-01 00:00:00 UTC


def _build_synthetic_store(
    tmp_path: Path,
    symbols: list[str],
    n_bars: int = 720,
    *,
    spot_flags: list[bool] | None = None,
) -> MarketStore:
    """Create an in-memory MarketStore with clean rising 5m data for unit tests."""
    store = MarketStore.empty(
        tmp_path / "market_5m", t0_epoch=T0_EPOCH, n_bars=n_bars, symbols=list(symbols)
    )
    t = np.arange(n_bars, dtype=np.float64)
    for c in range(len(symbols)):
        has_sp = True if spot_flags is None else bool(spot_flags[c])
        px = (10.0 * np.exp(0.0003 * t + 0.01 * np.sin(t / 15.0))).astype(np.float32)
        oi = (1_000_000.0 * np.exp(0.0002 * t)).astype(np.float32)
        vol = np.full(n_bars, 50_000.0, dtype=np.float32)
        vol[540:620] = 350_000.0
        store.set_coin_slice("bar_present", c, 0, np.ones(n_bars, dtype=np.uint8))
        store.set_coin_slice("open", c, 0, px * np.float32(0.999))
        store.set_coin_slice("high", c, 0, px * np.float32(1.003))
        store.set_coin_slice("low", c, 0, px * np.float32(0.997))
        store.set_coin_slice("close", c, 0, px)
        store.set_coin_slice("oi", c, 0, oi)
        store.set_coin_slice("volume_usd", c, 0, vol)
        store.set_coin_slice("trade_count", c, 0, vol / np.float32(500.0))
        store.set_coin_slice(
            "avg_trade_size_usd", c, 0, np.full(n_bars, 500.0, dtype=np.float32)
        )
        store.set_coin_slice("delta_usd", c, 0, vol * np.float32(0.1))
        store.set_coin_slice(
            "funding_rate", c, 0, np.full(n_bars, 0.00005, dtype=np.float32)
        )
        store.set_coin_slice(
            "funding_interval_hours", c, 0, np.full(n_bars, 8.0, dtype=np.float32)
        )
        store.set_coin_slice("basis_avg", c, 0, np.full(n_bars, 5.0, dtype=np.float32))
        store.set_coin_slice("basis_last", c, 0, np.full(n_bars, 5.0, dtype=np.float32))
        store.set_coin_slice("basis_min", c, 0, np.full(n_bars, 3.0, dtype=np.float32))
        store.set_coin_slice("basis_max", c, 0, np.full(n_bars, 7.0, dtype=np.float32))
        store.set_coin_slice(
            "account_ls_ratio", c, 0, (1.2 + 0.0002 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_position_ls_ratio", c, 0, (1.5 + 0.0003 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_account_ls_ratio", c, 0, (1.3 + 0.00025 * t).astype(np.float32)
        )
        lags = np.full(n_bars, 60, dtype=np.int32)
        store.set_coin_slice("account_ls_lag", c, 0, lags)
        store.set_coin_slice("top_position_ls_lag", c, 0, lags)
        store.set_coin_slice("top_account_ls_lag", c, 0, lags)
        if has_sp:
            store.set_coin_slice("spot_valid", c, 0, np.ones(n_bars, dtype=np.uint8))
            store.set_coin_slice("spot_volume_usd", c, 0, vol * np.float32(0.4))
            store.set_coin_slice("spot_trades", c, 0, vol / np.float32(1000.0))
            store.set_coin_slice("spot_delta_usd", c, 0, vol * np.float32(0.05))
            store.set_coin_slice(
                "spot_share", c, 0, np.full(n_bars, 0.3, dtype=np.float32)
            )
            store.set_coin_slice(
                "spot_premium", c, 0, np.full(n_bars, 2.0, dtype=np.float32)
            )
    return store


def _scale_field(
    store: MarketStore, field: str, c: int, start: int, end: int, factor: float
) -> None:
    arr = store.get_coin_series(field, c, start, end).copy()
    store.set_coin_slice(field, c, start, arr * np.float32(factor))


def _set_field_val(
    store: MarketStore, field: str, c: int, start: int, end: int, val: float
) -> None:
    n = end - start
    if field in ("bar_present", "spot_valid"):
        store.set_coin_slice(field, c, start, np.full(n, int(val), dtype=np.uint8))
    elif field.endswith("_lag"):
        store.set_coin_slice(field, c, start, np.full(n, int(val), dtype=np.int32))
    else:
        store.set_coin_slice(field, c, start, np.full(n, val, dtype=np.float32))


def _make_snapshot_from_store(
    store: MarketStore,
    specs: list[tuple[int, int, int, int, int, int, int | None, str | None]],
    *,
    t50_spot: float = 0.60,
    t50_nospot: float = 0.60,
    c_line: float = 2.0,
    c_whole: float = 2.0,
    t50_h_val: float = 0.60,
    t75_h_val: float = 0.90,
    m_k_val: float = 0.25,
    b50_val: float = 1.0,
    lag_tau: float | None = 0.15,
    lag_dk_vals: Sequence[float] | None = None,
    lag_mid_val: float = 0.0,
    lag_sig_val: float = 0.25,
) -> V6LibrarySnapshot:
    """Build a V6LibrarySnapshot directly from synthetic store points.

    Each spec: (coin_idx, pt_bar, post_end_bar, cls, pt_kind, cid, top_b, rg).
    """
    n = len(specs)
    items: list[V4PointItem] = []
    rgs: list[str | None] = []
    pt_raw = np.full((n, V4_WINDOW_BARS, N_FEATURES_ALL), np.nan, dtype=np.float32)
    pt_mask = np.zeros((n, V4_WINDOW_BARS), dtype=np.uint32)
    pt_m = np.zeros((n, V6_N_KINDS_ALL), dtype=np.float32)
    pt_f6 = np.full((n, N_FEATURES_ALL), np.nan, dtype=np.float32)
    pt_has_spot = np.zeros(n, dtype=np.uint8)
    pt_coins = np.zeros(n, dtype=np.int32)
    pt_cls = np.zeros(n, dtype=np.int32)
    pt_kinds = np.zeros(n, dtype=np.int32)
    pt_bases = []

    ver_ep = store.idx_to_time(store.n_bars - 1) + DECISION_DELAY_SEC
    for i, (c, pb, pe, cls, pk, cid, top_b, rg) in enumerate(specs):
        ep = store.idx_to_time(pb)
        win, _ = extract_window_289_checked(
            store,
            c,
            pb,
            decision_time=ver_ep,
            allow_zero_spot_fallback=True,
            enforce_completeness=False,
        )
        assert win is not None
        pt_raw[i] = win.features
        pt_mask[i] = win.valid_mask
        pt_m[i] = compute_kind_norms_289_numba(
            win.features, KIND_PATH_MAT, KIND_PATH_LEN
        )
        pt_f6[i] = compute_final6_mean_numba(win.features)
        pt_has_spot[i] = 1 if win.has_spot else 0
        pt_coins[i] = c
        pt_cls[i] = cls
        pt_kinds[i] = pk
        pt_bases.append(win.base)
        top_ep = store.idx_to_time(top_b) if top_b is not None else None
        peak_ep = store.idx_to_time(top_b + 6) if top_b is not None else None
        items.append(
            V4PointItem(
                point_id=i,
                ledger_id=cid,
                cls=cls,
                point_kind=pk,
                symbol=store.symbols[c],
                coin_idx=c,
                point_bar=pb,
                point_epoch=ep,
                post_end_bar=pe,
                post_end_epoch=store.idx_to_time(pe),
                known_at=ver_ep,
                cycle_id=cid if cls == V4_CLS_GOOD else None,
                top_zone_start=top_ep,
                peak_epoch=peak_ep,
                tag="test",
            )
        )
        rgs.append(rg)

    bp = np.array(
        [i for i in range(n) if pt_kinds[i] != V4_PT_NEVER_MOVED], dtype=np.int32
    )
    gr = np.array(
        [i for i in range(n) if pt_kinds[i] == V4_PT_GOOD_RISING], dtype=np.int32
    )
    bad = np.array(
        [i for i in range(n) if pt_cls[i] in (V4_CLS_FAILED, V4_CLS_NEVER_MOVED)],
        dtype=np.int32,
    )
    s_c = np.full(N_FEATURES_ALL, 1.0, dtype=np.float32)

    age_arr = np.array(V6_AGE_BARS, dtype=np.int32)
    n_a = age_arr.size
    curves = V6AgeCurves(
        age_bars=age_arr,
        t50=np.full(n_a, t50_h_val, dtype=np.float32),
        t75=np.full(n_a, t75_h_val, dtype=np.float32),
        m_k=np.full((n_a, V6_N_KINDS_ALL), m_k_val, dtype=np.float32),
        b50=np.full(n_a, b50_val, dtype=np.float32),
        c_line=c_line,
        c_whole=c_whole,
    )
    dk_mat = np.zeros((n_a, V6_LAG_N_KINDS_ALL), dtype=np.float32)
    if lag_dk_vals is not None:
        for k, v in enumerate(lag_dk_vals[:V6_LAG_N_KINDS_ALL]):
            dk_mat[:, k] = np.float32(v)
    else:
        # Default R12: price (0), oi (1), activity (2), taker_flow (3) have d_k > 0
        dk_mat[:, 0] = np.float32(0.8)
        dk_mat[:, 1] = np.float32(0.8)
        dk_mat[:, 2] = np.float32(0.4)
        dk_mat[:, 3] = np.float32(0.4)
    lag_curves = V6LagCurves(
        age_bars=age_arr,
        d_k=dk_mat,
        mid=np.full((n_a, V6_LAG_N_KINDS_ALL), lag_mid_val, dtype=np.float32),
        sig=np.full((n_a, V6_LAG_N_KINDS_ALL), lag_sig_val, dtype=np.float32),
        tau=lag_tau,
    )
    return V6LibrarySnapshot(
        version_bj="2027-01-01",
        version_epoch=ver_ep,
        items=items,
        report_groups=rgs,
        pt_raw=pt_raw,
        pt_mask=pt_mask,
        pt_m=pt_m,
        pt_f6=pt_f6,
        pt_has_spot=pt_has_spot,
        pt_coins=pt_coins,
        pt_cls=pt_cls,
        pt_kinds=pt_kinds,
        pt_bases=pt_bases,
        buy_pool_indices=bp,
        good_rising_indices=gr,
        bad_indices=bad,
        s_c=s_c,
        t50_spot=t50_spot,
        t50_nospot=t50_nospot,
        spot_curves=curves,
        nospot_curves=curves,
        spot_lag_curves=lag_curves,
        nospot_lag_curves=lag_curves,
        rule_version=LIBRARY_RULE_VERSION,
    )


def test_v6_causality_future_bars_change_nothing(tmp_path: Path):
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP", "R3-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    bar_idx = 580
    dec_t = store.idx_to_time(bar_idx) + DECISION_DELAY_SEC
    snap = _make_snapshot_from_store(
        store,
        [
            (1, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
    )
    matcher = V6Matcher()
    res1 = matcher.scan_bar(store, snap, [0], bar_idx, dec_t)
    assert len(res1.picks) == 1

    # Violently mutate EVERY bar strictly after bar_idx on coin 0!
    from backend.library_match.store import FLOAT_FIELDS

    for fn in FLOAT_FIELDS:
        _set_field_val(store, fn, 0, bar_idx + 1, store.n_bars, 999999.0)
    res2 = matcher.scan_bar(store, snap, [0], bar_idx, dec_t)
    assert len(res2.picks) == 1
    assert res1.picks[0].entry_dist == res2.picks[0].entry_dist
    assert res1.picks[0].entry_kind_dists == res2.picks[0].entry_kind_dists
    assert res1.picks[0].story_facts == res2.picks[0].story_facts

    # Verify check_open_pick causality at H=3 (bar 584): mutating 585+ changes nothing
    eb = bar_idx + 1
    from datetime import datetime

    from backend.library_match.constants import UTC

    pt580_iso = datetime.fromtimestamp(store.idx_to_time(580), tz=UTC).isoformat()
    # Restore clean bars up to bar 584, mutate 585+
    store2 = _build_synthetic_store(tmp_path / "s2", syms, n_bars=680)
    fb = matcher.freeze_entry_base(
        store2, 0, eb, store2.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pos1 = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store2.idx_to_time(bar_idx),
        entry_bar_epoch=store2.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt580_iso, current_point_idx=0,
    )
    pos2 = OpenPickState(**{**pos1.__dict__, "frozen_base": dict(fb)})
    chk_bar = eb + 3
    chk_dt = store2.idx_to_time(chk_bar) + DECISION_DELAY_SEC
    c1 = matcher.check_open_pick(store2, snap, pos1, chk_bar, chk_dt)
    for fn in FLOAT_FIELDS:
        _set_field_val(store2, fn, 0, chk_bar + 1, store2.n_bars, 123456.0)
    c2 = matcher.check_open_pick(store2, snap, pos2, chk_bar, chk_dt)
    assert c1.action == c2.action
    assert c1.d_whole == c2.d_whole
    assert c1.b_raw == c2.b_raw
    assert c1.lag_value == c2.lag_value
    assert c1.lag_e_k == c2.lag_e_k
    assert c1.lag_behind_kinds == c2.lag_behind_kinds


def test_v6_one_unlike_kind_blocks_buy(tmp_path: Path):
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP", "R3-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    bar_idx = 580
    dec_t = store.idx_to_time(bar_idx) + DECISION_DELAY_SEC
    snap = _make_snapshot_from_store(
        store,
        [
            (1, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
        t50_spot=0.50,
    )
    matcher = V6Matcher()
    # Identical coin buys cleanly
    ok = matcher.scan_bar(store, snap, [0], bar_idx, dec_t)
    assert len(ok.picks) == 1

    # Perturb ONLY ONE kind: whale/crowd split (top_position_ls diverges sharply)
    _scale_field(store, "top_position_ls_ratio", 0, bar_idx - 50, bar_idx + 1, 3.5)
    blocked = matcher.scan_bar(store, snap, [0], bar_idx, dec_t)
    assert len(blocked.picks) == 0
    assert blocked.statuses[0] == "no_buy"
    assert len(blocked.near_misses) == 1
    assert blocked.near_misses[0].worst_kind in ("top_position_ls", "split")


def test_v6_own_coin_never_matched(tmp_path: Path):
    syms = ["SELF-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP", "R3-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    # Give SELF a distinct shape, and put SELF itself in the library with dist=0!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, 520, 581, 1.4)

    bar_idx = 580
    dec_t = store.idx_to_time(bar_idx) + DECISION_DELAY_SEC
    snap = _make_snapshot_from_store(
        store,
        [
            (0, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 999, 630, "A"),  # OWN COIN!
            (1, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
        t50_spot=5.0,
    )
    matcher = V6Matcher()
    res = matcher.scan_bar(store, snap, [0], bar_idx, dec_t)
    assert len(res.picks) == 1
    p = res.picks[0]
    assert p.matched_symbol != "SELF-USDT-SWAP"
    assert all(m.symbol != "SELF-USDT-SWAP" for m in p.top3_matches)


def test_v6_missing_data_never_sells(tmp_path: Path):
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        c_line=0.01,  # tiny c_line that would break if evaluated!
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    from datetime import datetime

    from backend.library_match.constants import UTC

    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )

    # 1. Missing bar -> holds with missing_bar_alert
    _set_field_val(store, "bar_present", 0, eb + 2, eb + 3, 0)
    c_miss = matcher.check_open_pick(
        store, snap, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert c_miss.exit_reason is None
    assert c_miss.action == "missing_bar_alert"

    # 2. Incomplete post (>10% and >1 missing OI bars in post) -> holds, never sells
    _set_field_val(store, "bar_present", 0, eb + 2, eb + 3, 1)
    _set_field_val(store, "oi", 0, eb + 1, eb + 5, float("nan"))
    c_inc = matcher.check_open_pick(
        store, snap, pos, eb + 4, store.idx_to_time(eb + 4) + DECISION_DELAY_SEC
    )
    assert c_inc.exit_reason is None
    assert c_inc.action.startswith("incomplete_post:")

    # 3. Unpublished newest ratios (lag > decision_time) -> never sells or blocks!
    store2 = _build_synthetic_store(tmp_path / "u", syms, n_bars=650)
    for lfn in ("account_ls_lag", "top_position_ls_lag", "top_account_ls_lag"):
        _set_field_val(store2, lfn, 0, eb + 1, eb + 4, 999999)
    snap_ok = _make_snapshot_from_store(
        store2,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        c_line=2.0,
    )
    pos_ok = OpenPickState(
        pick_id=2, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store2.idx_to_time(560),
        entry_bar_epoch=store2.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    c_unpub = matcher.check_open_pick(
        store2, snap_ok, pos_ok, eb + 2, store2.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert c_unpub.exit_reason is None
    assert c_unpub.action == "hold"


def test_v6_post_buy_drift_exits_quickly_while_24h_stays_alike(tmp_path: Path):
    """R12: coin falling behind in price + oi leaves on 2 adjacent bars."""
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "FAIL-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # Coin 0 matches R1 pre-24h, then drops in BOTH price (-25%) & OI (-20%)!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 1, eb + 5, 0.75)
    _scale_field(store, "oi", 0, eb + 1, eb + 5, 0.80)

    snap = _make_snapshot_from_store(
        store,
        [
            (1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
            (2, 560, 620, V4_CLS_FAILED, V4_PT_FAILED, 201, None, None),
        ],
        c_line=1.5,
        c_whole=10.0,
        t75_h_val=0.05,  # strict bad-match line -> exit_unlike_all
        m_k_val=0.20,
        lag_tau=0.10,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    from datetime import datetime

    from backend.library_match.constants import UTC

    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    # Bar H=1: behind in price + oi -> stays on 1 bar, records prev_lag_value
    r1 = matcher.check_open_pick(
        store, snap, pos, eb + 1, store.idx_to_time(eb + 1) + DECISION_DELAY_SEC
    )
    assert r1.exit_reason is None
    assert r1.lag_value is not None and r1.lag_value > 0.10
    assert {"price", "oi"}.issubset(set(r1.lag_behind_kinds))

    # Bar H=2 (adjacent): behind in price + oi on 2 adjacent bars -> leaves!
    r2 = matcher.check_open_pick(
        store, snap, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert r2.exit_reason == "exit_unlike_all"
    assert r2.lag_value is not None and r2.lag_value > 0.10
    assert {"price", "oi"}.issubset(set(r2.lag_behind_kinds))


def test_v6_r12_coin_ahead_of_cycle_never_leaves(tmp_path: Path):
    """Review 6 #2: coin ahead of its cycle NEVER leaves (even if B > c & W > c)."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # Coin 0 surges strongly AHEAD of R1 (+35% price, +30% OI, +3x volume)
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 1, eb + 8, 1.35)
    _scale_field(store, "oi", 0, eb + 1, eb + 8, 1.30)
    _scale_field(store, "volume_usd", 0, eb + 1, eb + 8, 3.0)

    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        c_line=0.01,  # tiny B/W lines to prove B & W no longer cause leaving!
        c_whole=0.01,
        lag_tau=0.05,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    for h in range(1, 6):
        res = matcher.check_open_pick(
            store, snap, pos, eb + h, store.idx_to_time(eb + h) + DECISION_DELAY_SEC
        )
        assert res.exit_reason is None
        assert res.action == "hold"
        assert res.lag_value is not None and res.lag_value < 0.0
        assert res.lag_behind_kinds == []


def test_v6_r12_behind_price_only_never_leaves(tmp_path: Path):
    """Review 6 #2: coin behind in price ONLY never leaves (needs >= 2 kinds)."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # Coin 0 drops -25% in PRICE ONLY; OI & activity stay slightly ahead of R1
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 1, eb + 8, 0.75)
    _scale_field(store, "oi", 0, eb + 1, eb + 8, 1.02)

    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        lag_tau=0.01,  # very low tau so Lag > tau easily, ONLY 2-kind rule blocks!
        lag_dk_vals=[2.0, 0.8, 0.4, 0.4, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    for h in range(1, 6):
        res = matcher.check_open_pick(
            store, snap, pos, eb + h, store.idx_to_time(eb + h) + DECISION_DELAY_SEC
        )
        assert res.exit_reason is None
        assert res.action == "hold"
        assert res.lag_value is not None and res.lag_value > 0.01
        assert res.lag_behind_kinds == ["price"]


def test_v6_right_pair_not_thrown_out_by_one_shaken_bar(tmp_path: Path):
    """R12: behind in price + oi on ONE bar stays; recovers -> never leaves."""
    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # Shake ONLY bar eb+2 (price + oi drop on 1 bar), eb+1 and eb+3 match R1!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 2, eb + 3, 0.70)
    _scale_field(store, "oi", 0, eb + 2, eb + 3, 0.75)

    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        lag_tau=0.10,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    from datetime import datetime

    from backend.library_match.constants import UTC

    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    for h in (1, 2, 3, 4):
        res = matcher.check_open_pick(
            store, snap, pos, eb + h, store.idx_to_time(eb + h) + DECISION_DELAY_SEC
        )
        assert res.exit_reason is None, f"Shaken bar exited right pair at H={h}"
        assert res.action == "hold"


def test_v6_switch_sharp_test_max_one_and_top_sell(tmp_path: Path):
    """Review 6 #2: switch ONLY to a cycle with Lag <= 0 (rejects Lag > 0)."""
    syms = ["LIVE-USDT-SWAP", "OLD-USDT-SWAP", "FASTER-USDT-SWAP", "MATCH-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # OLD & FASTER both run ahead of LIVE (so LIVE lags both: Lag > 0!);
    # MATCH matches LIVE closely (Lag <= 0!) and hits top at bar 566 (+6)!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 1, 561, 575, 1.35)
        _scale_field(store, fn, 2, 561, 575, 1.25)
    _scale_field(store, "oi", 1, 561, 575, 1.30)
    _scale_field(store, "oi", 2, 561, 575, 1.20)

    # First verify: with ONLY FASTER (Lag > 0) as alternative, MUST NOT switch!
    snap_no_le0 = _make_snapshot_from_store(
        store,
        [
            (1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
            (2, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 610, "C"),
        ],
        t50_h_val=5.0,
        lag_tau=0.10,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    from datetime import datetime

    from backend.library_match.constants import UTC

    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos_rej = OpenPickState(
        pick_id=10, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="OLD-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    matcher.check_open_pick(
        store,
        snap_no_le0,
        pos_rej,
        eb + 1,
        store.idx_to_time(eb + 1) + DECISION_DELAY_SEC,
    )
    res_rej = matcher.check_open_pick(
        store,
        snap_no_le0,
        pos_rej,
        eb + 2,
        store.idx_to_time(eb + 2) + DECISION_DELAY_SEC,
    )
    # FASTER has Lag > 0 -> rejected for switch -> leaves instead of switching!
    assert res_rej.action == "exit_unlike_all"
    assert pos_rej.switch_count == 0

    # Now include MATCH (coin 3, cid=103, Lag <= 0, hits top at bar 566): switches!
    snap = _make_snapshot_from_store(
        store,
        [
            (1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
            (2, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 610, "C"),
            (3, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 566, "S1"),
        ],
        t50_h_val=5.0,
        lag_tau=0.10,
    )
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="OLD-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    r1 = matcher.check_open_pick(
        store, snap, pos, eb + 1, store.idx_to_time(eb + 1) + DECISION_DELAY_SEC
    )
    assert r1.action == "hold"
    r2 = matcher.check_open_pick(
        store, snap, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert r2.action == "switch"
    assert r2.exit_reason is None
    assert r2.current_cycle_id == 103  # picked MATCH (Lag <= 0), skipped FASTER!
    assert r2.lag_value is not None and r2.lag_value <= 0.0
    assert pos.switch_count == 1
    assert 101 in pos.left_cycle_ids

    # When MATCH (cid=103) reaches top at +6 (bar 566), immediate sell_top_fall!
    r6 = matcher.check_open_pick(
        store, snap, pos, eb + 6, store.idx_to_time(eb + 6) + DECISION_DELAY_SEC
    )
    assert r6.exit_reason == "sell_top_fall"
    assert r6.action == "sell_top_fall"


def test_v6_story_facts_neutral_funding_and_since_entry():
    feats = np.zeros((300, N_FEATURES_ALL), dtype=np.float32)
    feats[:, 3] = 0.5  # price up
    feats[:, 4] = 0.4  # oi up
    feats[:, 10] = 0.08  # funding = 0.008% (between 0 and 0.01% -> NEUTRAL per R9 #1!)
    feats[:, 13] = 0.15  # positive basis
    feats[:, 17] = np.linspace(0.0, 0.5, 300)  # acc rising
    feats[:, 19] = np.linspace(0.5, 0.1, 300)  # top_pos falling -> handover!

    pick_sf = compute_pick_story_facts(feats[:289], has_spot=False)
    w1 = pick_sf["window_1h"]
    assert w1["funding_state"] == "neutral"
    assert w1["payer"] == "neutral"
    assert w1["handover"] is True
    assert w1["course"] == "C4"

    # Funding > 0.01% (scaled > 0.1001) + positive basis -> longs_pay!
    feats[:, 10] = 0.25
    chk_sf = compute_check_story_facts(feats, entry_idx=288, has_spot=False)
    assert chk_sf["window_1h"]["funding_state"] == "positive"
    assert chk_sf["window_1h"]["payer"] == "longs_pay"
    assert "since_entry" in chk_sf


def test_v6_trajectory_prefix_sum_matches_direct_eval(tmp_path: Path):
    syms = ["A-USDT-SWAP", "B-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    _scale_field(store, "close", 1, 561, 590, 1.05)
    ver_ep = store.idx_to_time(640) + DECISION_DELAY_SEC
    w0, _ = extract_window_289_checked(
        store, 0, 560, decision_time=ver_ep, enforce_completeness=False
    )
    w1, _ = extract_window_289_checked(
        store, 1, 560, decision_time=ver_ep, enforce_completeness=False
    )
    assert w0 is not None and w1 is not None
    from backend.library_match.transform import extract_post_segment

    p0, m0 = extract_post_segment(store, 0, 561, 580, w0.base, decision_time=ver_ep)
    p1, m1 = extract_post_segment(store, 1, 561, 580, w1.base, decision_time=ver_ep)
    qf = np.concatenate([w0.features, p0], axis=0)
    rf = np.concatenate([w1.features, p1], axis=0)
    rm = np.concatenate([w1.valid_mask, m1], axis=0)
    qm = compute_kind_norms_289_numba(w0.features, KIND_PATH_MAT, KIND_PATH_LEN)
    rm_n = compute_kind_norms_289_numba(w1.features, KIND_PATH_MAT, KIND_PATH_LEN)
    s_c = np.full(N_FEATURES_ALL, 1.0, dtype=np.float32)

    max_h = 12
    out_dw = np.full(max_h, np.nan, dtype=np.float32)
    out_dp = np.full((max_h, V6_N_KINDS_ALL), np.nan, dtype=np.float32)
    eval_pair_trajectory_every_bar_numba(
        qf, qm, rf, rm_n, rm, max_h, s_c, V6_N_KINDS_ALL,
        KIND_PATH_MAT, KIND_PATH_LEN, KIND_FINAL_MAT, KIND_FINAL_LEN,
        KIND_POST_MAT, KIND_POST_LEN, _REANCHOR_CH_ARR, out_dw, out_dp,
    )

    q_anc = _last_valid_pre_anchor_numba(qf, V4_WINDOW_BARS - 1)
    r_anc = _last_valid_pre_anchor_numba(rf, V4_WINDOW_BARS - 1)
    dp_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    wkd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    for h in (1, 2, 5, 6, 12):
        # Compare against direct minimum over candidate Ls
        from backend.library_match.v6_engine import candidate_ls_for_hold

        best_d = float("inf")
        best_p = None
        for lv in candidate_ls_for_hold(h, 20):
            dw, _ = eval_whole_and_post_at_l_numba(
                qf, qm, q_anc, rf, rm_n, r_anc, h, lv, s_c, V6_N_KINDS_ALL,
                KIND_PATH_MAT, KIND_PATH_LEN, KIND_FINAL_MAT, KIND_FINAL_LEN,
                KIND_POST_MAT, KIND_POST_LEN, _REANCHOR_CH_ARR, dp_buf, wkd_buf,
            )
            if float(dw) < best_d:
                best_d = float(dw)
                best_p = dp_buf.copy()
        assert math.isclose(float(out_dw[h - 1]), best_d, rel_tol=1e-5, abs_tol=1e-5)
        assert best_p is not None
        assert np.allclose(out_dp[h - 1], best_p, equal_nan=True, rtol=1e-5, atol=1e-5)


def test_v6_kind_names_include_split_and_spot():
    assert len(V6_KIND_NAMES) == V6_N_KINDS_ALL == 10
    assert V6_N_KINDS_NO_SPOT == 9
    assert V6_KIND_NAMES[8] == "split"
    assert V6_KIND_NAMES[9] == "spot"
    assert len(V6_LAG_KIND_NAMES) == V6_LAG_N_KINDS_ALL == 11
    assert V6_LAG_N_KINDS_NO_SPOT == 10
    assert V6_LAG_KIND_NAMES[2] == "activity"
    assert V6_LAG_KIND_NAMES[3] == "taker_flow"
    assert V6_AGE_BARS == (1, 2, 3, 6, 12, 24, 48, 96, 144, 288, 576, 864, 1152, 1440)
    _ = BAR_SEC
    _ = pytest


def test_v6_review1_resolve_point_idx_requires_exact_epoch(tmp_path: Path):
    """Review 1 #1: reload must match exact point_epoch; no nearest fallback."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    # Reloaded snapshot has cycle 101 at bar 555 and bar 565, NOT bar 560!
    snap_reloaded = _make_snapshot_from_store(
        store,
        [
            (1, 555, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
            (1, 565, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
        ],
    )
    matcher = V6Matcher()
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(561), entry_price=10.0,
        has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base={}, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    # Index 0 is same cycle/symbol but bar 555 != 560 -> MUST return None!
    assert matcher._resolve_point_idx(snap_reloaded, pos) is None

    # When exact bar 560 IS present at shifted index 1, returns 1!
    snap_shifted = _make_snapshot_from_store(
        store,
        [
            (1, 555, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
            (1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D"),
        ],
    )
    assert matcher._resolve_point_idx(snap_shifted, pos) == 1


def test_v6_review1_missing_library_point_rebuilds_or_holds_never_sells(tmp_path: Path):
    """Review 1 #2: dropped point rebuilds from store; if that fails -> hold."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "OTHER-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    # Today's snapshot no longer contains R1 (only OTHER)!
    snap_without_r1 = _make_snapshot_from_store(
        store,
        [(2, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 202, 610, "C")],
        c_line=2.0,
        c_whole=10.0,
        m_k_val=0.25,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_ep = store.idx_to_time(560)
    pt560_iso = datetime.fromtimestamp(pt560_ep, tz=UTC).isoformat()

    # Case A: persisted matched_ref_meta rebuilds R1 from store -> evaluates & holds!
    pos_reb = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=pt560_ep, entry_bar_epoch=store.idx_to_time(eb),
        entry_price=10.0, has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=None,
        matched_ref_meta={
            "symbol": "R1-USDT-SWAP",
            "point_epoch": pt560_ep,
            "cycle_id": 101,
            "top_zone_start": store.idx_to_time(610),
            "peak_epoch": store.idx_to_time(616),
            "post_end_epoch": store.idx_to_time(620),
            "known_at": snap_without_r1.version_epoch,
            "has_spot": True,
        },
    )
    res_reb = matcher.check_open_pick(
        store,
        snap_without_r1,
        pos_reb,
        eb + 2,
        store.idx_to_time(eb + 2) + DECISION_DELAY_SEC,
    )
    assert res_reb.exit_reason is None
    assert res_reb.action == "hold"
    assert res_reb.d_whole is not None

    # Case B: matched point cannot be rebuilt -> hold matched_cycle_missing!
    pos_gone = OpenPickState(
        pick_id=2, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=pt560_ep, entry_bar_epoch=store.idx_to_time(eb),
        entry_price=10.0, has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=999, current_symbol="GONE-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=None,
        matched_ref_meta={
            "symbol": "GONE-USDT-SWAP",
            "point_epoch": pt560_ep,
            "post_end_epoch": store.idx_to_time(620),
        },
    )
    res_gone = matcher.check_open_pick(
        store,
        snap_without_r1,
        pos_gone,
        eb + 2,
        store.idx_to_time(eb + 2) + DECISION_DELAY_SEC,
    )
    assert res_gone.exit_reason is None
    assert res_gone.action == "matched_cycle_missing"


def test_v6_review1_adjacent_bars_required_across_missing_gap(tmp_path: Path):
    """Review 1 #3 + R12: Lag requires 2 strictly adjacent 5m bars across gaps."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    eb = 561
    # Coin falls behind in price + oi on eb+1, eb+2 is MISSING, eb+3 & eb+4 behind.
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 1, eb + 6, 0.75)
    _scale_field(store, "oi", 0, eb + 1, eb + 6, 0.80)
    _set_field_val(store, "bar_present", 0, eb + 2, eb + 3, 0)

    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        lag_tau=0.10,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb),
        entry_price=10.0, has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    # H=1: single bar records prev_lag_value & prev_eval_bar_epoch = eb+1, holds
    r1 = matcher.check_open_pick(
        store, snap, pos, eb + 1, store.idx_to_time(eb + 1) + DECISION_DELAY_SEC
    )
    assert r1.exit_reason is None
    assert pos.prev_eval_bar_epoch == store.idx_to_time(eb + 1)

    # H=2: missing bar -> holds, prev_eval_bar_epoch stays eb+1
    r2 = matcher.check_open_pick(
        store, snap, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert r2.action == "missing_bar_alert"
    assert pos.prev_eval_bar_epoch == store.idx_to_time(eb + 1)

    # H=3: NOT adjacent to eb+1 -> MUST HOLD!
    r3 = matcher.check_open_pick(
        store, snap, pos, eb + 3, store.idx_to_time(eb + 3) + DECISION_DELAY_SEC
    )
    assert r3.exit_reason is None
    assert r3.action == "hold"
    assert pos.prev_eval_bar_epoch == store.idx_to_time(eb + 3)

    # H=4: ADJACENT to eb+3 -> Lag > tau on 2 adjacent bars -> EXITS!
    r4 = matcher.check_open_pick(
        store, snap, pos, eb + 4, store.idx_to_time(eb + 4) + DECISION_DELAY_SEC
    )
    assert r4.exit_reason == "exit_unlike_all"
    assert r4.lag_value is not None and r4.lag_value > 0.10


def test_v6_review1_missing_exit_line_never_silent(tmp_path: Path):
    """Review 1 #4 + R12: missing tau holds with action='line_missing'."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=650)
    eb = 561
    snap_noline = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        lag_tau=None,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb),
        entry_price=10.0, has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    res = matcher.check_open_pick(
        store, snap_noline, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert res.exit_reason is None
    assert res.action == "line_missing"
    assert "line_missing:tau" in res.post_breach_kinds


def test_v6_r11_two_bar_gap_does_break(tmp_path: Path):
    """R12: while 1 bar behind stays, 2 adjacent bars behind in price+oi leaves."""
    from datetime import datetime

    from backend.library_match.constants import UTC

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    eb = 561
    # Clean on eb+1; behind in price + oi on BOTH eb+2 AND eb+3!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, eb + 2, eb + 4, 0.70)
    _scale_field(store, "oi", 0, eb + 2, eb + 4, 0.75)

    snap = _make_snapshot_from_store(
        store,
        [(1, 560, 620, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 610, "D")],
        lag_tau=0.10,
    )
    matcher = V6Matcher()
    fb = matcher.freeze_entry_base(
        store, 0, eb, store.idx_to_time(eb) + DECISION_DELAY_SEC
    )
    assert fb is not None
    pt560_iso = datetime.fromtimestamp(store.idx_to_time(560), tz=UTC).isoformat()
    pos = OpenPickState(
        pick_id=1, symbol="LIVE-USDT-SWAP", coin_idx=0,
        decision_bar_epoch=store.idx_to_time(560),
        entry_bar_epoch=store.idx_to_time(eb),
        entry_price=10.0, has_spot=True, library_version="2027-01-01", rule_version=6,
        frozen_base=fb, current_cycle_id=101, current_symbol="R1-USDT-SWAP",
        current_point_at=pt560_iso, current_point_idx=0,
    )
    r1 = matcher.check_open_pick(
        store, snap, pos, eb + 1, store.idx_to_time(eb + 1) + DECISION_DELAY_SEC
    )
    assert r1.exit_reason is None
    r2 = matcher.check_open_pick(
        store, snap, pos, eb + 2, store.idx_to_time(eb + 2) + DECISION_DELAY_SEC
    )
    assert r2.exit_reason is None  # 1 bar behind -> stays!
    r3 = matcher.check_open_pick(
        store, snap, pos, eb + 3, store.idx_to_time(eb + 3) + DECISION_DELAY_SEC
    )
    assert r3.exit_reason == "exit_unlike_all"  # 2 adjacent bars behind -> leaves!


def test_v6_prefilter_pre_lb_is_strictly_lossless():
    """Prefilter lower bound MUST never skip a candidate with D_whole(H) <= cutoff."""
    from backend.library_match.v6_engine import (
        candidate_ls_for_hold,
        prefilter_candidates_by_pre_lb_numba,
    )

    rng = np.random.default_rng(123)
    n_cands = 12
    h = 12
    qf = rng.normal(0.0, 1.0, size=(V4_WINDOW_BARS + h, N_FEATURES_ALL)).astype(
        np.float32
    )
    qm = compute_kind_norms_289_numba(
        qf[:V4_WINDOW_BARS], KIND_PATH_MAT, KIND_PATH_LEN
    )
    q_anc = _last_valid_pre_anchor_numba(qf, V4_WINDOW_BARS - 1)
    s_c = np.full(N_FEATURES_ALL, 1.0, dtype=np.float32)

    r_fulls = [
        (qf + rng.normal(0.0, 0.1 + 0.25 * i, size=qf.shape)).astype(np.float32)
        for i in range(n_cands)
    ]
    pt_raw = np.stack([rf[:V4_WINDOW_BARS] for rf in r_fulls], axis=0)
    pt_m = np.stack(
        [
            compute_kind_norms_289_numba(pt_raw[i], KIND_PATH_MAT, KIND_PATH_LEN)
            for i in range(n_cands)
        ],
        axis=0,
    )
    pt_coins = np.arange(1, n_cands + 1, dtype=np.int32)
    pt_hs = np.ones(n_cands, dtype=np.uint8)
    cands = np.arange(n_cands, dtype=np.int32)

    dp_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    wkd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    exact_dw = []
    for i in range(n_cands):
        r_anc = _last_valid_pre_anchor_numba(r_fulls[i], V4_WINDOW_BARS - 1)
        best_d = float("inf")
        for lv in candidate_ls_for_hold(h, h):
            dw, _ = eval_whole_and_post_at_l_numba(
                qf, qm, q_anc, r_fulls[i], pt_m[i], r_anc, h, lv, s_c,
                V6_N_KINDS_ALL, KIND_PATH_MAT, KIND_PATH_LEN,
                KIND_FINAL_MAT, KIND_FINAL_LEN, KIND_POST_MAT, KIND_POST_LEN,
                _REANCHOR_CH_ARR, dp_buf, wkd_buf,
            )
            if float(dw) < best_d:
                best_d = float(dw)
        exact_dw.append(best_d)

    cutoff = float(np.median(exact_dw))
    kept_idx, kept_lb = prefilter_candidates_by_pre_lb_numba(
        qf[:V4_WINDOW_BARS], qm, 0, 1, h, cutoff, cands, pt_raw, pt_m,
        pt_coins, pt_hs, V6_N_KINDS_ALL, KIND_PATH_MAT, KIND_PATH_LEN,
    )
    kept_set = set(kept_idx.tolist())
    for i, dw in enumerate(exact_dw):
        if dw <= cutoff:
            assert i in kept_set
    for ci, lb in zip(kept_idx.tolist(), kept_lb.tolist()):
        assert lb <= exact_dw[ci] + 1e-4

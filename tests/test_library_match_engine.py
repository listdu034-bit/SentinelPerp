"""Unit tests for the ported audited library-match engine (no DB required).

Covers:
  - Parity between pruned search and brute-force unpruned search (buys included).
  - Same-coin multi-class at rank 2..9 & direct eval_exact_top9_full_numba Fix B.
  - Post-buy pruning with varied non-constant bars + fallback_sell via top_d[4]>thresh.
  - Missing-ratio trailing bar counts in pick `missing` (Review 1 #7).
  - Year rollover (Dec 31 -> Jan 01) in BJ timestamp parsing and daily versions.
  - Hard boundary: zero imports from backend.trading, backend.exchange, or SDKs.
"""

from __future__ import annotations

import ast
from datetime import datetime
from pathlib import Path

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    CLS_CONTINUE_RISE,
    CLS_FAILED_PUMP,
    CLS_FALLING,
    CLS_NEAR_TOP,
    CLS_NORMAL,
    DECISION_DELAY_SEC,
    UTC,
)
from backend.library_match.dist import (
    _eval_unpruned_top9_numba,
    best_post_continuation_numba,
    eval_exact_top9_full_numba,
    eval_pruned_buy_full_numba,
    preweight_g7,
)
from backend.library_match.engine import (
    ActivePosition,
    _missing_groups_for_window,
    evaluate_coin_buy,
    evaluate_open_position,
)
from backend.library_match.library import LibrarySnapshot, TransformCache
from backend.library_match.refs import (
    ReferenceItem,
    _window_passes_gap_check,
    parse_bj_mmdd_hhmm,
    version_for_decision_time,
)
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    WINDOW_BARS,
    BaseParams,
    extract_window_577_checked,
)


def _make_synthetic_store(
    tmp_path: Path,
    n_coins: int = 16,
    n_bars: int = 700,
    *,
    t0_epoch: int = 1797811200,
    seed: int = 42,
) -> MarketStore:
    rng = np.random.default_rng(seed)
    symbols = [f"SYN{i:02d}-USDT-SWAP" for i in range(n_coins)]
    store = MarketStore.empty(
        tmp_path / "m5", t0_epoch=t0_epoch, n_bars=n_bars, symbols=symbols
    )
    t_grid = np.linspace(0.0, 4.0 * np.pi, n_bars, dtype=np.float32)

    for c in range(n_coins):
        drift = 0.0005 * ((c % 5) - 2)
        wave = 0.08 * np.sin(t_grid + 0.35 * c) + 0.03 * np.cos(2.0 * t_grid + c)
        close = (
            (10.0 + c) * np.exp(drift * np.arange(n_bars, dtype=np.float32) + wave)
        ).astype(np.float32)
        vol = (
            (50_000.0 + 2_000.0 * c) * (1.0 + 0.4 * np.abs(np.sin(t_grid + 0.2 * c)))
        ).astype(np.float32)
        tc = (200.0 + 20.0 * rng.random(n_bars)).astype(np.float32)
        delta = (vol * (0.2 * np.sin(t_grid + c))).astype(np.float32)
        b_avg = (5.0 * np.sin(t_grid + c)).astype(np.float32)

        store.set_coin_slice("open", c, 0, close * np.float32(0.998))
        store.set_coin_slice("high", c, 0, close * np.float32(1.006))
        store.set_coin_slice("low", c, 0, close * np.float32(0.994))
        store.set_coin_slice("close", c, 0, close)
        store.set_coin_slice("bar_present", c, 0, 1, n_bars)
        store.set_coin_slice(
            "oi", c, 0, ((1000.0 + 50.0 * c) * np.exp(0.05 * np.sin(t_grid + c)))
        )
        store.set_coin_slice("volume_usd", c, 0, vol)
        store.set_coin_slice("trade_count", c, 0, tc)
        store.set_coin_slice("avg_trade_size_usd", c, 0, vol / np.maximum(tc, 1.0))
        store.set_coin_slice("delta_usd", c, 0, delta)
        store.set_coin_slice("funding_rate", c, 0, 0.0001 * np.cos(t_grid + c))
        store.set_coin_slice("funding_interval_hours", c, 0, 8.0, n_bars)
        store.set_coin_slice("basis_avg", c, 0, b_avg)
        store.set_coin_slice("basis_last", c, 0, b_avg + 0.5)
        store.set_coin_slice("basis_min", c, 0, b_avg - 1.0)
        store.set_coin_slice("basis_max", c, 0, b_avg + 1.0)
        store.set_coin_slice("account_ls_ratio", c, 0, 1.2 + 0.1 * np.sin(t_grid + c))
        store.set_coin_slice(
            "top_account_ls_ratio", c, 0, 1.3 + 0.1 * np.cos(t_grid + c)
        )
        store.set_coin_slice(
            "top_position_ls_ratio", c, 0, 1.4 + 0.1 * np.sin(t_grid + 0.5 * c)
        )
        store.set_coin_slice("account_ls_lag", c, 0, 300, n_bars)
        store.set_coin_slice("top_account_ls_lag", c, 0, 300, n_bars)
        store.set_coin_slice("top_position_ls_lag", c, 0, 300, n_bars)
        if c % 2 == 0:
            store.set_coin_slice("spot_valid", c, 0, 1, n_bars)
            store.set_coin_slice("spot_volume_usd", c, 0, vol * np.float32(0.4))
            store.set_coin_slice("spot_trades", c, 0, tc * np.float32(0.5))
            store.set_coin_slice("spot_delta_usd", c, 0, delta * np.float32(0.3))
            store.set_coin_slice("spot_share", c, 0, 0.30 + 0.02 * np.sin(t_grid))
            store.set_coin_slice("spot_premium", c, 0, 0.002 * np.sin(t_grid + c))
        else:
            store.set_coin_slice("spot_valid", c, 0, 0, n_bars)
    return store


def _copy_coin_curve(
    store: MarketStore, src_c: int, dst_c: int, end_excl: int, scale: float
) -> None:
    scaled_fields = (
        "open",
        "high",
        "low",
        "close",
        "oi",
        "volume_usd",
        "trade_count",
        "avg_trade_size_usd",
        "delta_usd",
        "spot_volume_usd",
        "spot_trades",
        "spot_delta_usd",
    )
    direct_fields = (
        "funding_rate",
        "funding_interval_hours",
        "basis_avg",
        "basis_last",
        "basis_min",
        "basis_max",
        "account_ls_ratio",
        "top_account_ls_ratio",
        "top_position_ls_ratio",
        "spot_share",
        "spot_premium",
    )
    for field in scaled_fields:
        vals = store.get_coin_series(field, src_c, 0, end_excl)
        store.set_coin_slice(field, dst_c, 0, vals * np.float32(scale))
    for field in direct_fields:
        vals = store.get_coin_series(field, src_c, 0, end_excl)
        store.set_coin_slice(field, dst_c, 0, vals)
    store.set_coin_slice("spot_valid", dst_c, 0, 1, end_excl)


def _build_snapshot_from_windows(
    store: MarketStore,
    entries: list[tuple[int, int, int, int | None, int | None, int | None]],
    *,
    thresh_spot: float = 2.0,
    thresh_nospot: float = 2.0,
    version_bj: str = "2027-01-01",
    version_epoch: int | None = None,
) -> LibrarySnapshot:
    """Build a LibrarySnapshot from explicit (cls, coin_idx, bar_idx, tz, pk, pe)."""
    items: list[ReferenceItem] = []
    raws: list[np.ndarray] = []
    w7s: list[np.ndarray] = []
    masks: list[np.ndarray] = []
    hspots: list[int] = []
    coins: list[int] = []
    clss: list[int] = []
    bases: list[BaseParams] = []
    v_ep = version_epoch or (store.idx_to_time(store.n_bars - 1) + DECISION_DELAY_SEC)

    for rid, (cls_v, c, b, tz, pk, pe) in enumerate(entries):
        ep = store.idx_to_time(b)
        win, reason = extract_window_577_checked(
            store, c, b, decision_time=ep + DECISION_DELAY_SEC
        )
        assert win is not None, f"window extraction failed: {reason}"
        items.append(
            ReferenceItem(
                ref_id=rid,
                cls=cls_v,
                symbol=store.symbols[c],
                coin_idx=c,
                bar_idx=b,
                epoch=ep,
                known_at=ep,
                cycle_id=100 + rid if cls_v in (0, 1, 2) else None,
                tag="synthetic",
                top_zone_start=tz,
                peak_epoch=pk,
                post_end_epoch=pe,
            )
        )
        raws.append(win.features)
        w7s.append(preweight_g7(win.features))
        masks.append(win.valid_mask)
        hspots.append(1 if win.has_spot else 0)
        coins.append(c)
        clss.append(cls_v)
        bases.append(win.base)

    ref_cls = np.array(clss, dtype=np.int32)
    return LibrarySnapshot(
        version_bj=version_bj,
        version_epoch=v_ep,
        items=items,
        ref_raw=np.stack(raws, axis=0),
        ref_w7=np.stack(w7s, axis=0),
        ref_mask=np.stack(masks, axis=0),
        ref_has_spot=np.array(hspots, dtype=np.uint8),
        ref_coins=np.array(coins, dtype=np.int32),
        ref_cls=ref_cls,
        rise_indices=np.flatnonzero(ref_cls == CLS_CONTINUE_RISE).astype(np.int32),
        non_rise_indices=np.flatnonzero(ref_cls != CLS_CONTINUE_RISE).astype(np.int32),
        ref_bases=bases,
        thresh_spot=thresh_spot,
        thresh_nospot=thresh_nospot,
        n_rise_spot_coins=10,
        n_rise_nospot_coins=10,
    )


def test_parity_pruned_vs_unpruned_buys_and_non_buys(tmp_path: Path) -> None:
    """Service pruned search matches brute-force unpruned search on buys & non-buys."""
    store = _make_synthetic_store(tmp_path, n_coins=16, n_bars=640)
    bar_idx = 620
    for c in range(1, 8):
        _copy_coin_curve(store, 0, c, bar_idx + 1, 1.0 + 0.002 * c)

    entries: list[tuple[int, int, int, int | None, int | None, int | None]] = []
    for c in range(1, 8):
        entries.append((CLS_CONTINUE_RISE, c, bar_idx - 2, None, None, None))
    for c in range(8, 16):
        cls_v = [CLS_NEAR_TOP, CLS_FALLING, CLS_FAILED_PUMP, CLS_NORMAL][c % 4]
        entries.append((cls_v, c, bar_idx - 4, None, None, None))

    snap = _build_snapshot_from_windows(
        store, entries, thresh_spot=0.5, thresh_nospot=0.5
    )

    n_buys = 0
    for c in range(store.n_coins):
        ev_p, st_p, _ = evaluate_coin_buy(store, snap, c, bar_idx, use_pruning=True)
        ev_u, st_u, _ = evaluate_coin_buy(store, snap, c, bar_idx, use_pruning=False)
        assert st_p == st_u
        assert (ev_p is None) == (ev_u is None)
        if ev_p is not None and ev_u is not None:
            n_buys += 1
            assert [m.ref_id for m in ev_p.matches] == [m.ref_id for m in ev_u.matches]
            assert np.allclose(
                [m.dist for m in ev_p.matches],
                [m.dist for m in ev_u.matches],
                atol=1e-5,
            )
    assert n_buys >= 1, "Expected at least one planted buy in parity fixture"


def test_same_coin_rank_2_to_9_and_exact_top9_eps_prune() -> None:
    """REAUDIT §3 #1: same-coin multi-class at rank 2..9 & direct eval_exact_top9."""
    full_mask = np.uint32((1 << 22) - 1)
    q_raw = np.zeros((WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    q_w7 = preweight_g7(q_raw)
    q_mask = np.full(WINDOW_BARS, full_mask, dtype=np.uint32)

    specs = [
        (1, CLS_CONTINUE_RISE, 0.10),
        (2, CLS_CONTINUE_RISE, 0.20),
        (3, CLS_CONTINUE_RISE, 0.30),
        (4, CLS_CONTINUE_RISE, 0.40),
        (5, CLS_CONTINUE_RISE, 0.50),
        (6, CLS_CONTINUE_RISE, 1.00008),
        (6, CLS_FALLING, 1.00000),  # strictly closer within EPS_PRUNE at rank 6!
        (7, CLS_NEAR_TOP, 1.10),
        (8, CLS_FAILED_PUMP, 1.20),
        (9, CLS_NORMAL, 1.30),
        (10, CLS_CONTINUE_RISE, 1.40),
    ]
    n_refs = len(specs)
    ref_raw = np.zeros((n_refs, WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    ref_w7 = np.zeros((n_refs, WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    ref_mask = np.full((n_refs, WINDOW_BARS), full_mask, dtype=np.uint32)
    ref_has_spot = np.zeros(n_refs, dtype=np.uint8)
    ref_coins = np.array([s[0] for s in specs], dtype=np.int32)
    ref_cls = np.array([s[1] for s in specs], dtype=np.int32)
    for i, (_, _, dist_val) in enumerate(specs):
        ref_raw[i, :, :22] = np.float32(dist_val)
        ref_w7[i] = preweight_g7(ref_raw[i])

    rise_idx = np.flatnonzero(ref_cls == CLS_CONTINUE_RISE).astype(np.int32)
    non_idx = np.flatnonzero(ref_cls != CLS_CONTINUE_RISE).astype(np.int32)

    tr_ex, td_ex, tc_ex, _, _ = eval_exact_top9_full_numba(
        q_raw,
        q_w7,
        q_mask,
        False,
        0,
        ref_raw,
        ref_w7,
        ref_mask,
        ref_has_spot,
        ref_coins,
        ref_cls,
        12,
    )
    all_idx = np.arange(n_refs, dtype=np.int32)
    tr_un, td_un, tc_un, _ = _eval_unpruned_top9_numba(
        q_raw,
        q_w7,
        q_mask,
        False,
        all_idx,
        ref_raw,
        ref_w7,
        ref_mask,
        ref_has_spot,
        ref_coins,
        ref_cls,
    )
    assert np.array_equal(tr_ex, tr_un)
    assert np.array_equal(tc_ex, tc_un)
    assert int(tr_ex[5]) == 6 and int(tc_ex[5]) == CLS_FALLING
    assert np.allclose(td_ex, td_un, atol=1e-5)

    qual, _, _, _, _, _ = eval_pruned_buy_full_numba(
        q_raw,
        q_w7,
        q_mask,
        False,
        0,
        ref_raw,
        ref_w7,
        ref_mask,
        ref_has_spot,
        ref_coins,
        ref_cls,
        rise_idx,
        non_idx,
        np.float32(2.0),
        12,
    )
    assert qual is False


def test_post_buy_pruning_varied_bars_and_fallback_sell_thresh(tmp_path: Path) -> None:
    """REAUDIT §3 #3: varied post-buy bars & fallback_sell via top_d[4] > thresh."""
    store = _make_synthetic_store(tmp_path, n_coins=14, n_bars=680, seed=99)
    entry_bar = 600
    check_bar = 612
    entry_ep = store.idx_to_time(entry_bar)
    check_ep = store.idx_to_time(check_bar)

    base_win, reason = extract_window_577_checked(
        store, 0, entry_bar, decision_time=entry_ep + DECISION_DELAY_SEC
    )
    assert base_win is not None and reason == "ok"

    entries_hold = []
    for c in range(1, 7):
        ep = store.idx_to_time(entry_bar)
        entries_hold.append(
            (
                CLS_CONTINUE_RISE,
                c,
                entry_bar,
                ep + 40 * BAR_SEC,
                ep + 50 * BAR_SEC,
                ep + 60 * BAR_SEC,
            )
        )
    for c in range(7, 11):
        ep = store.idx_to_time(entry_bar)
        entries_hold.append(
            (CLS_FAILED_PUMP, c, entry_bar, None, None, ep + 60 * BAR_SEC)
        )

    snap_hold = _build_snapshot_from_windows(
        store,
        entries_hold,
        thresh_spot=2.5,
        thresh_nospot=2.5,
        version_epoch=store.idx_to_time(679) + DECISION_DELAY_SEC,
    )
    tcache = TransformCache(store)
    pos = ActivePosition(
        pick_id=1,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=entry_bar - 1,
        entry_fill_bar=entry_bar,
        entry_price=store.get_close(0, entry_bar),
        entry_version=snap_hold.version_bj,
        base_48h=base_win,
        base_w7=preweight_g7(base_win.features),
    )

    ex_ev, action, matches = evaluate_open_position(
        store, snap_hold, tcache, pos, check_bar, check_ep + DECISION_DELAY_SEC
    )
    assert ex_ev is None and action == "hold"
    assert len(matches) == 9
    assert all(m.dist > 0.01 for m in matches)

    q_post = base_win.features[:12]
    r_idx = next(i for i in range(len(snap_hold.items)) if snap_hold.ref_has_spot[i])
    r_post = snap_hold.ref_raw[r_idx, :24]
    d_unp, l_unp = best_post_continuation_numba(
        q_post,
        preweight_g7(q_post),
        base_win.valid_mask[:12],
        r_post,
        preweight_g7(r_post),
        snap_hold.ref_mask[r_idx, :24],
        7,
        np.float32(1e30),
    )
    d_prn, l_prn = best_post_continuation_numba(
        q_post,
        preweight_g7(q_post),
        base_win.valid_mask[:12],
        r_post,
        preweight_g7(r_post),
        snap_hold.ref_mask[r_idx, :24],
        7,
        np.float32(float(d_unp) + 0.01),
    )
    assert l_unp > 0 and l_unp == l_prn and d_unp == pytest.approx(d_prn, abs=1e-5)

    entries_fb = [
        (CLS_CONTINUE_RISE, c, entry_bar, None, None, None) for c in range(1, 11)
    ]
    snap_fb_sell = _build_snapshot_from_windows(
        store,
        entries_fb,
        thresh_spot=0.001,
        thresh_nospot=0.001,
        version_epoch=store.idx_to_time(679) + DECISION_DELAY_SEC,
    )
    pos.dist_48h_cache.clear()
    ex_fb, act_fb, fb_matches = evaluate_open_position(
        store, snap_fb_sell, tcache, pos, check_bar, check_ep + DECISION_DELAY_SEC
    )
    assert ex_fb is not None
    assert act_fb == "fallback_sell"
    assert ex_fb.reason == "fallback_sell"
    assert len(fb_matches) == 9
    assert sum(1 for m in fb_matches if m.cls == CLS_CONTINUE_RISE) == 9
    assert fb_matches[4].dist > 0.001

    snap_fb_hold = _build_snapshot_from_windows(
        store,
        entries_fb,
        thresh_spot=float(fb_matches[4].dist) + 0.5,
        thresh_nospot=float(fb_matches[4].dist) + 0.5,
        version_epoch=store.idx_to_time(679) + DECISION_DELAY_SEC,
    )
    ex_fb2, act_fb2, _ = evaluate_open_position(
        store, snap_fb_hold, tcache, pos, check_bar, check_ep + DECISION_DELAY_SEC
    )
    assert ex_fb2 is None and act_fb2 == "fallback_hold"


def test_missing_ratio_newest_bar_counts_in_pick(tmp_path: Path) -> None:
    """Review 1 #7: pick `missing` reports how many newest bars lacked each ratio."""
    store = _make_synthetic_store(tmp_path, n_coins=2, n_bars=610)
    bar_idx = 600
    # Delay ratios on newest 2 bars for account_ls, 3 bars for top_account_ls,
    # and 1 bar for top_position_ls beyond decision cutoff.
    store.set_coin_slice("account_ls_lag", 0, bar_idx - 1, 99999, bar_idx + 1)
    store.set_coin_slice("top_account_ls_lag", 0, bar_idx - 2, 99999, bar_idx + 1)
    store.set_coin_slice("top_position_ls_lag", 0, bar_idx, 99999, bar_idx + 1)
    win, reason = extract_window_577_checked(
        store,
        0,
        bar_idx,
        decision_time=store.idx_to_time(bar_idx) + DECISION_DELAY_SEC,
    )
    assert win is not None and reason == "ok"
    miss = _missing_groups_for_window(win)
    assert "account_ls:2bars" in miss
    assert "top_account_ls:3bars" in miss
    assert "top_position_ls:1bars" in miss


def test_year_rollover_dec31_to_jan01() -> None:
    """Year change across 2026-12-31 / 2027-01-01 without hardcoded years."""
    ref_start = int(datetime(2026, 12, 30, 16, 0, tzinfo=UTC).timestamp())
    ref_end = int(datetime(2027, 1, 2, 4, 0, tzinfo=UTC).timestamp())

    ep_dec31 = parse_bj_mmdd_hhmm("12-31 23:55", ref_start, ref_end)
    ep_jan01 = parse_bj_mmdd_hhmm("01-01 00:05", ref_start, ref_end)
    assert ep_jan01 - ep_dec31 == 600
    assert datetime.fromtimestamp(ep_dec31, tz=UTC) == datetime(
        2026, 12, 31, 15, 55, tzinfo=UTC
    )
    assert datetime.fromtimestamp(ep_jan01, tz=UTC) == datetime(
        2026, 12, 31, 16, 5, tzinfo=UTC
    )

    v_before, _ = version_for_decision_time(
        int(datetime(2026, 12, 31, 16, 4, tzinfo=UTC).timestamp())
    )
    v_after, _ = version_for_decision_time(
        int(datetime(2026, 12, 31, 16, 5, tzinfo=UTC).timestamp())
    )
    assert v_before == "2026-12-31"
    assert v_after == "2027-01-01"


def test_no_trading_or_exchange_imports_in_library_match() -> None:
    """Hard safety guarantee: picks only, never orders or exchange clients."""
    pkg_dir = Path(__file__).resolve().parents[1] / "backend" / "library_match"
    forbidden = ("backend.trading", "backend.exchange", "ccxt", "cryptofeed")
    py_files = sorted(pkg_dir.glob("*.py"))
    assert py_files
    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for bad in forbidden:
                        assert not alias.name.startswith(bad), (
                            f"Forbidden import {alias.name!r} in {path.name}"
                        )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                for bad in forbidden:
                    assert not mod.startswith(bad), (
                        f"Forbidden import from {mod!r} in {path.name}"
                    )


def test_candles_only_reference_excluded_from_library_and_does_not_block_buy(
    tmp_path: Path,
) -> None:
    """Candles-only ref that would be rank 1 (blocking buy) is excluded by the rule."""
    # Coin 0 = live target; coins 1..10 = valid continue_rise refs;
    # coin 11 = candles-only normal ref with identical price+spot & NaN non-spot!
    store = _make_synthetic_store(tmp_path, n_coins=12, n_bars=610)
    bar_idx = 600
    bar_ep = store.idx_to_time(bar_idx)
    dt_ep = bar_ep + DECISION_DELAY_SEC

    # Make coins 1..10 form a symmetric cluster around coin 0 so coin 0 sits at the
    # centroid (median dist < thresh_spot, every ref dist > 0)
    for c in range(1, 11):
        _copy_coin_curve(store, 0, c, bar_idx + 1, scale=1.0)
        oi_vals = store.get_coin_series("oi", c, 0, bar_idx + 1)
        delta_ramp = 0.02 * (c - 5.5)
        ramp = np.linspace(1.0, 1.0 + delta_ramp, bar_idx + 1, dtype=np.float32)
        store.set_coin_slice("oi", c, 0, oi_vals * ramp)

    # Coin 11: EXACT copy of coin 0 price + spot, but all 18 non-spot channels NaN!
    _copy_coin_curve(store, 0, 11, bar_idx + 1, scale=1.0)
    for field in (
        "oi",
        "volume_usd",
        "trade_count",
        "avg_trade_size_usd",
        "delta_usd",
        "funding_rate",
        "funding_interval_hours",
        "basis_avg",
        "basis_last",
        "basis_min",
        "basis_max",
        "account_ls_ratio",
        "top_account_ls_ratio",
        "top_position_ls_ratio",
    ):
        store.set_coin_slice(field, 11, 0, np.nan, bar_idx + 1)

    items = [
        ReferenceItem(
            ref_id=i,
            cls=CLS_CONTINUE_RISE,
            symbol=store.symbols[i],
            coin_idx=i,
            bar_idx=bar_idx,
            epoch=bar_ep,
            known_at=bar_ep,
            tag="主升_mid",
        )
        for i in range(1, 11)
    ]
    candles_item = ReferenceItem(
        ref_id=11,
        cls=CLS_NORMAL,
        symbol=store.symbols[11],
        coin_idx=11,
        bar_idx=bar_idx,
        epoch=bar_ep,
        known_at=bar_ep,
        tag="normal",
    )

    class _Cat:
        def __init__(self, ref_items: list[ReferenceItem]):
            self._items = ref_items

        def as_of(self, version_epoch: int) -> list[ReferenceItem]:
            return list(self._items)

    # 1) WITH the per-kind completeness rule: candles-only ref (coin 11) is rejected
    #    at library build time -> target coin 0 cleanly qualifies as a BUY!
    tcache = TransformCache(store)
    snap_clean = LibrarySnapshot.build(
        "2026-12-30", dt_ep, _Cat([*items, candles_item]), tcache
    )
    assert len(snap_clean.items) == 10
    assert all(it.coin_idx != 11 for it in snap_clean.items)
    ev_clean, st_clean, _ = evaluate_coin_buy(
        store, snap_clean, 0, bar_idx, decision_time=dt_ep, use_pruning=False
    )
    assert ev_clean is not None and st_clean == "buy"
    assert ev_clean.matches[0].cls == CLS_CONTINUE_RISE

    # 2) Prove that WITHOUT the rule (injecting coin 11's price+spot-only window
    #    directly into the snapshot), coin 11 comes out Rank 1 (dist == 0.0, normal)
    #    and BLOCKS the buy!
    w0, r0 = extract_window_577_checked(store, 0, bar_idx, decision_time=dt_ep)
    assert w0 is not None and r0 == "ok"
    co_feat = w0.features.copy()
    co_feat[:, 4:22] = np.nan
    co_mask = w0.valid_mask & np.uint32(0xFC00000F)  # only bits 0..3 & 22..27
    co_w7 = preweight_g7(co_feat)

    snap_poisoned = LibrarySnapshot(
        version_bj=snap_clean.version_bj,
        version_epoch=snap_clean.version_epoch,
        items=[*snap_clean.items, candles_item],
        ref_raw=np.concatenate([snap_clean.ref_raw, co_feat[None, ...]], axis=0),
        ref_w7=np.concatenate([snap_clean.ref_w7, co_w7[None, ...]], axis=0),
        ref_mask=np.concatenate([snap_clean.ref_mask, co_mask[None, ...]], axis=0),
        ref_has_spot=np.concatenate(
            [snap_clean.ref_has_spot, np.array([1], dtype=np.uint8)]
        ),
        ref_coins=np.concatenate(
            [snap_clean.ref_coins, np.array([11], dtype=np.int32)]
        ),
        ref_cls=np.concatenate(
            [snap_clean.ref_cls, np.array([CLS_NORMAL], dtype=np.int32)]
        ),
        rise_indices=snap_clean.rise_indices,
        non_rise_indices=np.array([len(snap_clean.items)], dtype=np.int32),
        ref_bases=[*snap_clean.ref_bases, w0.base],
        thresh_spot=snap_clean.thresh_spot,
        thresh_nospot=snap_clean.thresh_nospot,
        n_rise_spot_coins=snap_clean.n_rise_spot_coins,
        n_rise_nospot_coins=snap_clean.n_rise_nospot_coins,
    )
    ev_poisoned, st_poisoned, _ = evaluate_coin_buy(
        store, snap_poisoned, 0, bar_idx, decision_time=dt_ep, use_pruning=False
    )
    assert ev_poisoned is None and st_poisoned == "no_buy"


def test_post_buy_completeness_r_post_q_post_and_unpublished_ratios_at_h123(
    tmp_path: Path,
) -> None:
    """Post-buy rules: incomplete r_post skipped; q_post outage holds; H=1..3 judged."""
    # Coin 0 = held coin; coins 1..5 = complete failed_pump refs;
    # coin 6 = failed_pump ref with incomplete r_post (NaN OI after ref bar).
    store = _make_synthetic_store(tmp_path, n_coins=7, n_bars=660)
    entry_bar = 600
    entry_ep = store.idx_to_time(entry_bar)
    post_end_ep = store.idx_to_time(650)

    # Give coins 1..6 matching 48h & post segments, then corrupt coin 6's post OI
    for c in range(1, 7):
        _copy_coin_curve(store, 0, c, 655, scale=1.0 + 0.002 * c)
    store.set_coin_slice("oi", 6, entry_bar + 1, np.nan, 655)

    items = [
        ReferenceItem(
            ref_id=c,
            cls=CLS_FAILED_PUMP,
            symbol=store.symbols[c],
            coin_idx=c,
            bar_idx=entry_bar,
            epoch=entry_ep,
            known_at=entry_ep,
            tag="failed",
            post_end_epoch=post_end_ep,
        )
        for c in range(1, 7)
    ]

    class _Cat:
        def as_of(self, version_epoch: int) -> list[ReferenceItem]:
            return list(items)

    v_ep = store.idx_to_time(655) + DECISION_DELAY_SEC
    tcache = TransformCache(store)
    snap = LibrarySnapshot.build("2026-12-30", v_ep, _Cat(), tcache)
    assert len(snap.items) == 6  # coin 6 passed 48h pre-window!

    base_win, r_base = extract_window_577_checked(
        store, 0, entry_bar, decision_time=entry_ep + DECISION_DELAY_SEC
    )
    assert base_win is not None and r_base == "ok"
    pos = ActivePosition(
        pick_id=1,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=entry_bar - 1,
        entry_fill_bar=entry_bar,
        entry_price=store.get_close(0, entry_bar),
        entry_version=snap.version_bj,
        base_48h=base_win,
        base_w7=preweight_g7(base_win.features),
    )

    # 1) At H = 1, 2, 3 with ALL 3 ratios unpublished on held coin's post bars,
    #    held coin is STILL judged immediately (exits wrong_buy), and coin 6
    #    (incomplete r_post OI) is excluded from matches!
    for h in (1, 2, 3):
        chk_b = entry_bar + h
        chk_dt = store.idx_to_time(chk_b) + DECISION_DELAY_SEC
        for lag_col in ("account_ls_lag", "top_account_ls_lag", "top_position_ls_lag"):
            store.set_coin_slice(lag_col, 0, entry_bar + 1, 99999, chk_b + 1)
        ex, act, matches = evaluate_open_position(
            store, snap, tcache, pos, chk_b, chk_dt
        )
        assert ex is not None and ex.reason == "wrong_buy" and act == "wrong_buy"
        assert len(matches) == 5
        assert all(m.symbol != store.symbols[6] for m in matches)
    # Restore lags
    for lag_col in ("account_ls_lag", "top_account_ls_lag", "top_position_ls_lag"):
        store.set_coin_slice(lag_col, 0, entry_bar + 1, 300, entry_bar + 20)

    # 2) At H = 10: 1 missing OI bar (10%, not > 1 bar) is still judged;
    #    2 missing OI bars (20% > 10% AND > 1 bar) => hold + incomplete_post:oi!
    chk_10 = entry_bar + 10
    chk_10_dt = store.idx_to_time(chk_10) + DECISION_DELAY_SEC
    saved_oi = store.get_coin_series("oi", 0, entry_bar + 1, chk_10 + 1).copy()

    store.set_coin_slice("oi", 0, entry_bar + 1, np.nan, entry_bar + 2)  # 1 missing
    ex_1, act_1, _ = evaluate_open_position(store, snap, tcache, pos, chk_10, chk_10_dt)
    assert ex_1 is not None and act_1 == "wrong_buy"

    store.set_coin_slice("oi", 0, entry_bar + 1, np.nan, entry_bar + 3)  # 2 missing
    ex_2, act_2, m_2 = evaluate_open_position(
        store, snap, tcache, pos, chk_10, chk_10_dt
    )
    assert ex_2 is None and act_2 == "incomplete_post:oi" and m_2 == []
    store.set_coin_slice("oi", 0, entry_bar + 1, saved_oi)


def test_fallback_with_missing_data_keeps_holding_and_gap_check_late96(
    tmp_path: Path,
) -> None:
    """Fallback with <5 comparable refs never sells on missing data; refs gap late96."""
    # Refs have no post_end_epoch => k_cnt == 0 (< 5) => enters Section 6 fallback!
    store = _make_synthetic_store(tmp_path, n_coins=11, n_bars=640)
    entry_bar = 600
    entry_ep = store.idx_to_time(entry_bar)
    check_bar = 605
    check_dt = store.idx_to_time(check_bar) + DECISION_DELAY_SEC

    entries = [
        (CLS_CONTINUE_RISE, c, entry_bar, None, None, None) for c in range(1, 11)
    ]
    snap = _build_snapshot_from_windows(
        store,
        entries,
        thresh_spot=2.0,
        thresh_nospot=2.0,
        version_epoch=store.idx_to_time(635) + DECISION_DELAY_SEC,
    )
    tcache = TransformCache(store)
    base_win, r_base = extract_window_577_checked(
        store, 0, entry_bar, decision_time=entry_ep + DECISION_DELAY_SEC
    )
    assert base_win is not None and r_base == "ok"
    pos = ActivePosition(
        pick_id=7,
        coin_idx=0,
        symbol=store.symbols[0],
        decision_bar=entry_bar - 1,
        entry_fill_bar=entry_bar,
        entry_price=store.get_close(0, entry_bar),
        entry_version=snap.version_bj,
        base_48h=base_win,
        base_w7=preweight_g7(base_win.features),
    )

    # Corrupt OI on 60 bars BEFORE entry_bar: q_post (601..605) is 100% valid,
    # so fallback runs and extract_window_577_checked returns incomplete:oi.
    saved_oi = store.get_coin_series("oi", 0, 400, 460).copy()
    store.set_coin_slice("oi", 0, 400, np.nan, 460)
    ex1, act1, m1 = evaluate_open_position(
        store, snap, tcache, pos, check_bar, check_dt
    )
    assert ex1 is None and act1 == "incomplete_post:fallback_incomplete:oi" and m1 == []
    store.set_coin_slice("oi", 0, 400, saved_oi)

    # Same with heavy_gaps in earlier 48h (10 missing bar_present in last 96 before 601)
    store.set_coin_slice("bar_present", 0, 550, 0, 560)
    ex2, act2, m2 = evaluate_open_position(
        store, snap, tcache, pos, check_bar, check_dt
    )
    assert ex2 is None and act2 == "incomplete_post:fallback_heavy_gaps" and m2 == []
    store.set_coin_slice("bar_present", 0, 550, 1, 560)

    # Same with no_history (first hour of 48h window ending at check_bar missing)
    s_48h = check_bar - (WINDOW_BARS - 1)
    store.set_coin_slice("bar_present", 0, s_48h, 0, s_48h + 12)
    ex3, act3, m3 = evaluate_open_position(
        store, snap, tcache, pos, check_bar, check_dt
    )
    assert ex3 is None and act3 == "incomplete_post:fallback_no_history" and m3 == []
    store.set_coin_slice("bar_present", 0, s_48h, 1, s_48h + 12)

    # Fix 4: refs._window_passes_gap_check enforces last-96 <= 9 missing bars too
    bp = np.ones(600, dtype=np.uint8)
    bp[550:559] = 0  # 9 missing in last 96 => pass
    assert _window_passes_gap_check(bp, 599) is True
    bp[559] = 0  # 10 missing in last 96 => fail
    assert _window_passes_gap_check(bp, 599) is False

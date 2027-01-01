"""Unit tests for the ported audited library-match engine (no DB required).

Covers:
  - Parity between pruned search and brute-force unpruned search (buys included).
  - Same-coin multi-class at rank 2..9 & direct eval_exact_top9_full_numba Fix B.
  - Post-buy pruning with varied non-constant bars + fallback_sell via top_d[4]>thresh.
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
    evaluate_coin_buy,
    evaluate_open_position,
)
from backend.library_match.library import LibrarySnapshot, TransformCache
from backend.library_match.refs import (
    ReferenceItem,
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
    a = store.arrays
    t_grid = np.linspace(0.0, 4.0 * np.pi, n_bars, dtype=np.float32)

    for c in range(n_coins):
        # Distinct smooth price/volume curves per coin
        drift = 0.0005 * ((c % 5) - 2)
        wave = 0.08 * np.sin(t_grid + 0.35 * c) + 0.03 * np.cos(2.0 * t_grid + c)
        close = (10.0 + c) * np.exp(drift * np.arange(n_bars, dtype=np.float32) + wave)
        close = close.astype(np.float32)
        a["open"][c] = close * np.float32(0.998)
        a["high"][c] = close * np.float32(1.006)
        a["low"][c] = close * np.float32(0.994)
        a["close"][c] = close
        a["bar_present"][c] = 1
        a["oi"][c] = (1000.0 + 50.0 * c) * np.exp(0.05 * np.sin(t_grid + c))
        a["volume_usd"][c] = (50_000.0 + 2_000.0 * c) * (
            1.0 + 0.4 * np.abs(np.sin(t_grid + 0.2 * c))
        )
        a["trade_count"][c] = 200.0 + 20.0 * rng.random(n_bars)
        a["avg_trade_size_usd"][c] = a["volume_usd"][c] / np.maximum(
            a["trade_count"][c], 1.0
        )
        a["delta_usd"][c] = a["volume_usd"][c] * (0.2 * np.sin(t_grid + c))
        a["funding_rate"][c] = 0.0001 * np.cos(t_grid + c)
        a["funding_interval_hours"][c] = 8.0
        a["basis_avg"][c] = 5.0 * np.sin(t_grid + c)
        a["basis_last"][c] = 5.0 * np.sin(t_grid + c) + 0.5
        a["basis_min"][c] = a["basis_avg"][c] - 1.0
        a["basis_max"][c] = a["basis_avg"][c] + 1.0
        a["account_ls_ratio"][c] = 1.2 + 0.1 * np.sin(t_grid + c)
        a["top_account_ls_ratio"][c] = 1.3 + 0.1 * np.cos(t_grid + c)
        a["top_position_ls_ratio"][c] = 1.4 + 0.1 * np.sin(t_grid + 0.5 * c)
        a["account_ls_lag"][c] = 300
        a["top_account_ls_lag"][c] = 300
        a["top_position_ls_lag"][c] = 300
        if c % 2 == 0:
            a["spot_valid"][c] = 1
            a["spot_volume_usd"][c] = a["volume_usd"][c] * np.float32(0.4)
            a["spot_trades"][c] = a["trade_count"][c] * np.float32(0.5)
            a["spot_delta_usd"][c] = a["delta_usd"][c] * np.float32(0.3)
            a["spot_share"][c] = 0.30 + 0.02 * np.sin(t_grid)
            a["spot_premium"][c] = 0.002 * np.sin(t_grid + c)
        else:
            a["spot_valid"][c] = 0
    return store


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
    # Plant coin 0's exact curve (with tiny distinct perturbations) onto coins 1..7
    # so coin 0 triggers a genuine BUY (>=6/9 rise, rank-1 rise, median <= thresh).
    a = store.arrays
    for c in range(1, 8):
        scale = np.float32(1.0 + 0.002 * c)
        for field in (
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
        ):
            a[field][c, : bar_idx + 1] = a[field][0, : bar_idx + 1] * scale
        for field in (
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
        ):
            a[field][c, : bar_idx + 1] = a[field][0, : bar_idx + 1]
        a["spot_valid"][c, : bar_idx + 1] = 1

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
    # Construct synthetic transformed windows directly so exact distances are known:
    # Query = all zeros (full mask, no spot, G=6).
    # For constant feature vector v in channels 0..21:
    #   d_early/sqrt(481) = |v|, d_late/sqrt(96) = |v|, pair_distance_48h = |v|.
    full_mask = np.uint32((1 << 22) - 1)
    q_raw = np.zeros((WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
    q_w7 = preweight_g7(q_raw)
    q_mask = np.full(WINDOW_BARS, full_mask, dtype=np.uint32)

    # 11 refs:
    # - Coin 1: rise at d=0.10 (rank 1)
    # - Coins 2..5: rise at d=0.20, 0.30, 0.40, 0.50 (ranks 2..5)
    # - Coin 6 (SAME COIN MULTI-CLASS at rank 6!):
    #     rise at d=1.00008 AND falling at d=1.00000 (diff=8e-5 < EPS_PRUNE=1e-4!)
    # - Coin 7: rise at d=1.10 (rank 7)
    # - Coins 8..10: non-rise at d=1.20, 1.30, 1.40 (ranks 8..10)
    # With coin 6 resolving to falling (1.00000 < 1.00008), top-9 has ONLY 5 rise
    # coins (coins 1,2,3,4,5 + coin 7? wait: coins 1..5 = 5 rise + coin 7 = 6 rise!
    # Put coin 7 as non-rise so coin 6 is the tiebreaker between 6 rise and 5 rise!)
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

    # 1) Direct eval_exact_top9_full_numba picks coin 6's falling ref (idx 6)
    tr_ex, td_ex, tc_ex, tcn_ex, _ = eval_exact_top9_full_numba(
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

    # 2) eval_pruned_buy_full_numba must reject buy because rank-6 coin 6 is FALLING ->
    # only 5/9 rise (an inverted Fix B would skip idx 6 and wrongly buy).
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
    check_bar = 612  # H = 12 post-buy bars (varied non-constant sine/cosine curves!)
    entry_ep = store.idx_to_time(entry_bar)
    check_ep = store.idx_to_time(check_bar)

    base_win, reason = extract_window_577_checked(
        store, 0, entry_bar, decision_time=entry_ep + DECISION_DELAY_SEC
    )
    assert base_win is not None and reason == "ok"

    # Build 10 varied post-buy references (coins 1..10):
    # - 6 continue_rise with top_zone_start far ahead -> still_rising (hold)
    # - 4 failed_pump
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
        entry_price=float(store.arrays["close"][0, entry_bar]),
        entry_version=snap_hold.version_bj,
        base_48h=base_win,
        base_w7=preweight_g7(base_win.features),
    )

    # Confirm distances are genuinely non-zero (varied bars, not constant zeros!)
    ex_ev, action, matches = evaluate_open_position(
        store, snap_hold, tcache, pos, check_bar, check_ep + DECISION_DELAY_SEC
    )
    assert ex_ev is None and action == "hold"
    assert len(matches) == 9
    assert all(m.dist > 0.01 for m in matches)

    # Verify best_post_continuation_numba pruning matches unpruned cap_post_norm=inf
    q_post = base_win.features[:12]
    r_post = snap_hold.ref_raw[0, :24]
    d_unp, l_unp = best_post_continuation_numba(
        q_post,
        preweight_g7(q_post),
        base_win.valid_mask[:12],
        r_post,
        preweight_g7(r_post),
        snap_hold.ref_mask[0, :24],
        7,
        np.float32(1e30),
    )
    d_prn, l_prn = best_post_continuation_numba(
        q_post,
        preweight_g7(q_post),
        base_win.valid_mask[:12],
        r_post,
        preweight_g7(r_post),
        snap_hold.ref_mask[0, :24],
        7,
        np.float32(float(d_unp) + 0.01),
    )
    assert l_unp == l_prn and d_unp == pytest.approx(d_prn, abs=1e-5)

    # Now test Section 6 < 5 fallback_sell specifically via top_d[4] > thresh
    # (9 continue_rise refs with NO post_end_epoch -> K=0 < 5 -> fallback path,
    # n_rise=9 >= 5, but thresh=0.001 < top_d[4] -> MUST return fallback_sell!)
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

    # Raise thresh above top_d[4] -> same fixture now returns fallback_hold!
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


def test_year_rollover_dec31_to_jan01() -> None:
    """Year change across 2026-12-31 / 2027-01-01 without hardcoded years."""
    # Cycle spans 2026-12-30 16:00 UTC (12-31 00:00 BJ) to 2027-01-02 04:00 UTC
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

    # Daily BJ 00:05 version rollover across year change:
    # 2027-01-01 00:04 BJ == 2026-12-31 16:04 UTC -> still 2026-12-31
    # 2027-01-01 00:05 BJ == 2026-12-31 16:05 UTC -> switches to 2027-01-01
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

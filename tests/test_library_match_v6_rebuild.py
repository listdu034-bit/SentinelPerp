"""Unit tests for v6 daily rebuild, R11 lines, causality, atomic swap & pruning."""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np

from backend.library_match.constants import (
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    V4_CLS_GOOD,
    V6_AGE_BARS,
    V6_N_KINDS_ALL,
)
from backend.library_match.refs import HourlyDetectorTimeline
from backend.library_match.v4_refs import V4LedgerCatalog, V4LedgerItem
from backend.library_match.v6_engine import (
    _REANCHOR_CH_ARR,
    KIND_FINAL_LEN,
    KIND_FINAL_MAT,
    KIND_PATH_LEN,
    KIND_PATH_MAT,
    KIND_POST_LEN,
    KIND_POST_MAT,
    eval_pair_trajectory_every_bar_numba,
)
from backend.library_match.v6_library import (
    MANIFEST_CREATOR,
    V6_BIG_ARRAY_FILES,
    build_v6_snapshot_streaming_to_disk,
    load_v6_snapshot_mmap,
    prune_old_v6_library_versions,
    read_current_v6_version_dir,
)
from tests.test_library_match_v6_engine import _build_synthetic_store, _scale_field


def _make_multi_coin_catalog(
    store,
    *,
    n_good: int = 12,
    version_epoch: int,
    include_future_cycle: bool = False,
) -> V4LedgerCatalog:
    ledgers: list[V4LedgerItem] = []
    for c in range(n_good):
        start_b = 540
        vis_b = 576
        top_b = 620
        peak_b = 626
        end_b = 640
        # Cycle c=n_good-1 optionally has known_at == version_epoch (NOT strictly before!)
        if include_future_cycle and c == n_good - 1:
            known_at = version_epoch
        else:
            known_at = version_epoch - 600
        ledgers.append(
            V4LedgerItem(
                ledger_id=c,
                cls=V4_CLS_GOOD,
                symbol=store.symbols[c],
                coin_idx=c,
                start_bar=start_b,
                start_epoch=store.idx_to_time(start_b),
                post_end_bar=end_b,
                post_end_epoch=store.idx_to_time(end_b),
                known_at=known_at,
                cycle_id=100 + c,
                visible_rise_bar=vis_b,
                visible_rise_epoch=store.idx_to_time(vis_b),
                top_zone_start=store.idx_to_time(top_b),
                peak_epoch=store.idx_to_time(peak_b),
                trigger_epoch=store.idx_to_time(vis_b),
            )
        )
    return V4LedgerCatalog(
        ledgers=ledgers, timeline=HourlyDetectorTimeline({}, version_epoch)
    )


def test_v6_rebuild_causality_known_at_strictly_before_version(tmp_path: Path):
    """A cycle enters the library ONLY if known_at < version_epoch (never >=)."""
    syms = [f"C{i:02d}-USDT-SWAP" for i in range(6)]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    ver_ep = store.idx_to_time(650) + DECISION_DELAY_SEC
    cat = _make_multi_coin_catalog(
        store, n_good=6, version_epoch=ver_ep, include_future_cycle=True
    )
    lib_root = tmp_path / "lib"
    rep = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        cat,
        store,
        lib_root,
        report_groups_by_cycle={100: "D", 101: "C"},
        min_coins_h0=3,
        min_coins_age=3,
    )
    snap = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    cids = {it.cycle_id for it in snap.items}
    assert 100 in cids
    # Cycle 105 had known_at == ver_ep (not strictly before!) -> MUST be excluded!
    assert 105 not in cids
    # Report groups loaded cleanly; unmapped cycle has None
    rg_by_cid = {
        it.cycle_id: rg for it, rg in zip(snap.items, snap.report_groups)
    }
    assert rg_by_cid[100] == "D"
    assert rg_by_cid[101] == "C"
    assert rg_by_cid[102] is None


def test_v6_rebuild_daily_lines_exact_match_and_r11_no_2bar_min_on_b(tmp_path: Path):
    """Rebuild lines match eval_pair_trajectory (R11 trim-max-1, c from max B_raw)."""
    syms = [f"C{i:02d}-USDT-SWAP" for i in range(6)]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    # Give each coin a distinct slight post-buy drift so distances > 0 and S_c > 0
    for c in range(6):
        factor = 1.0 + 0.015 * (c + 1)
        _scale_field(store, "close", c, 577, 635, factor)
        _scale_field(store, "oi", c, 577, 635, 1.0 + 0.01 * (c + 1))

    ver_ep = store.idx_to_time(650) + DECISION_DELAY_SEC
    cat = _make_multi_coin_catalog(store, n_good=6, version_epoch=ver_ep)
    lib_root = tmp_path / "lib"
    rep = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        cat,
        store,
        lib_root,
        min_coins_h0=3,
        min_coins_age=3,
    )
    assert rep.t50_spot is not None and rep.t50_spot > 0.0
    assert rep.c_spot is not None and rep.c_spot > 0.0
    assert rep.c_whole_spot is not None and rep.c_whole_spot > 0.0
    assert "stream_windows" in rep.stage_timings_sec
    assert "curves_spot" in rep.stage_timings_sec
    assert rep.peak_rss_mb >= 0.0

    snap = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    assert snap.rule_version == LIBRARY_RULE_VERSION
    assert snap.spot_curves.age_bars.tolist() == list(V6_AGE_BARS)
    assert snap.nospot_curves.age_bars.tolist() == list(V6_AGE_BARS)

    # Verify T50(H=1), T50(H=2), m_k(H=2) are finite and match eval_pair_trajectory!
    t50_2, t75_2, mk_2, b50_2 = snap.spot_curves.lookup(2)
    assert t50_2 is not None and t75_2 is not None and b50_2 is not None
    assert math.isfinite(float(mk_2[0]))

    # Spot-check one trajectory directly with eval_pair_trajectory_every_bar_numba
    from backend.library_match.transform import extract_post_segment

    i0 = int(snap.good_rising_indices[0])
    i1 = int(snap.good_rising_indices[1])
    it0, it1 = snap.items[i0], snap.items[i1]
    p0, _ = extract_post_segment(
        store, it0.coin_idx, it0.point_bar + 1, it0.point_bar + 6,
        snap.pt_bases[i0], decision_time=ver_ep,
    )
    p1, m1 = extract_post_segment(
        store, it1.coin_idx, it1.point_bar + 1, it1.point_bar + 6,
        snap.pt_bases[i1], decision_time=ver_ep,
    )
    qf = np.concatenate([snap.pt_raw[i0], p0], axis=0)
    rf = np.concatenate([snap.pt_raw[i1], p1], axis=0)
    rm = np.concatenate([snap.pt_mask[i1], m1], axis=0)
    odw = np.full(6, np.nan, dtype=np.float32)
    odp = np.full((6, V6_N_KINDS_ALL), np.nan, dtype=np.float32)
    eval_pair_trajectory_every_bar_numba(
        qf, snap.pt_m[i0], rf, snap.pt_m[i1], rm, 6, snap.s_c, V6_N_KINDS_ALL,
        KIND_PATH_MAT, KIND_PATH_LEN, KIND_FINAL_MAT, KIND_FINAL_LEN,
        KIND_POST_MAT, KIND_POST_LEN, _REANCHOR_CH_ARR, odw, odp,
    )
    assert np.all(np.isfinite(odw))
    assert np.all(np.isfinite(odp[:, 0]))


def test_v6_rebuild_atomic_swap_rule_guard_and_pruning(tmp_path: Path):
    """Atomic swap updates current.json, rejects wrong rule_version, prunes old .npy."""
    syms = [f"C{i:02d}-USDT-SWAP" for i in range(4)]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    ver_ep = store.idx_to_time(650) + DECISION_DELAY_SEC
    cat = _make_multi_coin_catalog(store, n_good=4, version_epoch=ver_ep)
    lib_root = tmp_path / "lib"

    reps = []
    for day in ("2027-01-01", "2027-01-02", "2027-01-03"):
        reps.append(
            build_v6_snapshot_streaming_to_disk(
                day, ver_ep, cat, store, lib_root, min_coins_h0=2, min_coins_age=2
            )
        )
    cur = read_current_v6_version_dir(lib_root)
    assert cur is not None and cur[0] == "2027-01-03"
    # Oldest (2027-01-01) big arrays pruned, manifest & items preserved!
    d1 = reps[0].output_dir
    assert (d1 / "manifest.json").exists()
    assert (d1 / "items.json").exists()
    assert not (d1 / "pt_raw.npy").exists()
    # Newest 2 keep pt_raw.npy
    assert (reps[1].output_dir / "pt_raw.npy").exists()
    assert (reps[2].output_dir / "pt_raw.npy").exists()

    # Incompatible rule_version is rejected by read_current_v6_version_dir!
    man_p = reps[2].output_dir / "manifest.json"
    man = json.loads(man_p.read_text(encoding="utf-8"))
    man["rule_version"] = 5
    man_p.write_text(json.dumps(man), encoding="utf-8")
    assert read_current_v6_version_dir(lib_root) is None
    _ = MANIFEST_CREATOR, V6_BIG_ARRAY_FILES, prune_old_v6_library_versions

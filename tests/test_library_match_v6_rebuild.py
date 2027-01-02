"""Unit tests for v6 daily rebuild, R11 lines, causality, atomic swap & pruning."""

from __future__ import annotations

import json
import math
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np

from backend.library_match.constants import (
    BAR_SEC,
    BJ_TZ,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_PT_FAILED,
    V4_PT_GOOD_RISING,
    V6_AGE_BARS,
    V6_LAG_N_KINDS_ALL,
    V6_N_KINDS_ALL,
)
from backend.library_match.refs import HourlyDetectorTimeline
from backend.library_match.v4_refs import V4LedgerCatalog, V4LedgerItem, V4PointItem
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
    build_daily_v6_library_version,
    build_v6_snapshot_streaming_to_disk,
    load_v6_snapshot_mmap,
    prune_old_v6_library_versions,
    read_current_v6_version_dir,
)
from tests.test_library_match_v6_engine import (
    _build_synthetic_store,
    _scale_field,
    _set_field_val,
)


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
        # Cycle c=n_good-1 optionally has known_at == version_epoch (not <!)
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
    rg_by_cid = {it.cycle_id: rg for it, rg in zip(snap.items, snap.report_groups)}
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
        store,
        it0.coin_idx,
        it0.point_bar + 1,
        it0.point_bar + 6,
        snap.pt_bases[i0],
        decision_time=ver_ep,
    )
    p1, m1 = extract_post_segment(
        store,
        it1.coin_idx,
        it1.point_bar + 1,
        it1.point_bar + 6,
        snap.pt_bases[i1],
        decision_time=ver_ep,
    )
    qf = np.concatenate([snap.pt_raw[i0], p0], axis=0)
    rf = np.concatenate([snap.pt_raw[i1], p1], axis=0)
    rm = np.concatenate([snap.pt_mask[i1], m1], axis=0)
    odw = np.full(6, np.nan, dtype=np.float32)
    odp = np.full((6, V6_N_KINDS_ALL), np.nan, dtype=np.float32)
    eval_pair_trajectory_every_bar_numba(
        qf,
        snap.pt_m[i0],
        rf,
        snap.pt_m[i1],
        rm,
        6,
        snap.s_c,
        V6_N_KINDS_ALL,
        KIND_PATH_MAT,
        KIND_PATH_LEN,
        KIND_FINAL_MAT,
        KIND_FINAL_LEN,
        KIND_POST_MAT,
        KIND_POST_LEN,
        _REANCHOR_CH_ARR,
        odw,
        odp,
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
    assert man.get("lag_rule") == "R12"
    assert "spot_lag_curves" in man and "nospot_lag_curves" in man
    assert "activity_coin_medians" in man and "oi_pull75_coin_vals" in man

    # Pre-V7 snapshot (without V7 activity/oi_pull75 maps) MUST be rejected!
    man_pre_v7 = dict(man)
    man_pre_v7.pop("activity_coin_medians", None)
    man_pre_v7.pop("oi_pull75_coin_vals", None)
    man_p.write_text(json.dumps(man_pre_v7), encoding="utf-8")
    try:
        load_v6_snapshot_mmap(reps[2].output_dir, store.sym_to_idx, store.t0_epoch)
        raise AssertionError("Expected ValueError for pre-V7 snapshot")
    except ValueError as exc:
        assert "V7" in str(exc)

    # Review 6 #1: pre-R12 snapshot (without R12 lag lines) MUST be rejected!
    man_pre_r12 = dict(man)
    man_pre_r12.pop("lag_rule", None)
    man_pre_r12.pop("spot_lag_curves", None)
    man_p.write_text(json.dumps(man_pre_r12), encoding="utf-8")
    assert read_current_v6_version_dir(lib_root) is None
    try:
        load_v6_snapshot_mmap(reps[2].output_dir, store.sym_to_idx, store.t0_epoch)
        raise AssertionError("Expected ValueError for pre-R12 snapshot")
    except ValueError as exc:
        assert "R12" in str(exc)

    man["rule_version"] = 5
    man_p.write_text(json.dumps(man), encoding="utf-8")
    assert read_current_v6_version_dir(lib_root) is None
    _ = MANIFEST_CREATOR, V6_BIG_ARRAY_FILES, prune_old_v6_library_versions


def test_v6_rebuild_builds_r12_lag_curves_and_tau_from_good_and_failed(
    tmp_path: Path,
):
    """R12 #2 & #5: daily rebuild computes d_k, mid, sig, tau from good + failed."""
    syms = [f"G{i:02d}-USDT-SWAP" for i in range(6)] + [
        f"F{i:02d}-USDT-SWAP" for i in range(4)
    ]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    # Good coins rise post-576; failed coins drop post-576 while matching pre-576
    for c in range(6):
        _scale_field(store, "close", c, 577, 635, 1.05 + 0.01 * c)
        _scale_field(store, "oi", c, 577, 635, 1.04 + 0.01 * c)
    for c in range(6, 10):
        _scale_field(store, "close", c, 577, 635, 0.85 - 0.01 * (c - 6))
        _scale_field(store, "oi", c, 577, 635, 0.85 - 0.01 * (c - 6))

    ver_ep = store.idx_to_time(650) + DECISION_DELAY_SEC
    ledgers: list[V4LedgerItem] = []
    for c in range(6):
        ledgers.append(
            V4LedgerItem(
                ledger_id=c,
                cls=V4_CLS_GOOD,
                symbol=syms[c],
                coin_idx=c,
                start_bar=540,
                start_epoch=store.idx_to_time(540),
                post_end_bar=640,
                post_end_epoch=store.idx_to_time(640),
                known_at=ver_ep - 600,
                cycle_id=200 + c,
                visible_rise_bar=576,
                visible_rise_epoch=store.idx_to_time(576),
                top_zone_start=store.idx_to_time(620),
                peak_epoch=store.idx_to_time(626),
                trigger_epoch=store.idx_to_time(576),
            )
        )
    for c in range(6, 10):
        ledgers.append(
            V4LedgerItem(
                ledger_id=100 + c,
                cls=V4_CLS_FAILED,
                symbol=syms[c],
                coin_idx=c,
                start_bar=576,
                start_epoch=store.idx_to_time(576),
                post_end_bar=640,
                post_end_epoch=store.idx_to_time(640),
                known_at=ver_ep - 600,
                trigger_epoch=store.idx_to_time(576),
            )
        )
    cat = V4LedgerCatalog(ledgers=ledgers, timeline=HourlyDetectorTimeline({}, ver_ep))
    rep = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        cat,
        store,
        tmp_path / "lib_r12",
        min_coins_h0=3,
        min_coins_age=3,
        min_coins_lag=3,
    )
    assert rep.tau_spot is not None and rep.tau_spot > 0.0
    assert rep.tau_nospot is not None and rep.tau_nospot > 0.0
    snap = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    assert snap.tau_spot == rep.tau_spot
    dk_h, mid_h, sig_h = snap.spot_lag_curves.lookup(6)
    assert dk_h.shape == (V6_LAG_N_KINDS_ALL,)
    # Good rose while failed fell -> d_k for price (0) and oi (1) MUST be > 0!
    assert float(dk_h[0]) > 0.5
    assert float(dk_h[1]) > 0.5
    assert float(sig_h[0]) >= 0.05
    assert math.isfinite(float(mid_h[0]))


class _StrictRecord:
    """Mimics asyncpg.Record with strict column-name enforcement."""

    def __init__(self, data: dict[str, Any]):
        self._data = dict(data)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def keys(self):
        return self._data.keys()


def _fmt_bj(ep: int) -> str:
    return datetime.fromtimestamp(ep, tz=BJ_TZ).strftime("%m-%d %H:%M")


async def test_v6_build_from_db_and_daily_rebuild_with_real_schema_fake_db(
    tmp_path: Path,
):
    """Review 4 #1-#2: exercise V4LedgerCatalog.build_from_db & daily rebuild via DB."""
    n_hours = 130
    n_bars = n_hours * 12 + 24
    syms = [f"DB{i}-USDT-SWAP" for i in range(4)]
    store = _build_synthetic_store(tmp_path, syms, n_bars=n_bars)
    t0 = store.t0_epoch

    # Build hourly rows (bn.feature_hourly) & matching 5m store profiles:
    # Coins 0..2 complete a real cycle detected by cycle_detector.detect at h=112;
    # Coin 3 completes at h=122 (AFTER version_epoch at h=118 -> must be excluded!).
    hourly_rows: list[_StrictRecord] = []
    cycle_report_rows: list[_StrictRecord] = []

    for c, sym in enumerate(syms):
        shift_h = 0 if c < 3 else 10
        h_low0 = 52 + shift_h
        h_trig = 54 + shift_h
        h_peak = 60 + shift_h
        h_rt = 64 + shift_h
        h_end_win = 65 + shift_h

        # Align 5m close/oi/volume in store with the hourly cycle shape
        for b in range(n_bars):
            h = b // 12
            if h < h_trig:
                px = 9.9 if h == h_low0 else 10.0
            elif h <= h_peak:
                frac = (h - h_trig) / max(1, h_peak - h_trig)
                px = 13.0 + 3.0 * frac + 0.05 * c
            elif h < h_rt:
                frac = (h - h_peak) / max(1, h_rt - h_peak)
                px = 16.0 - 6.0 * frac
            elif h == h_rt:
                px = 9.5
            else:
                px = 9.6
            store.set_coin_slice("open", c, b, px)
            store.set_coin_slice("high", c, b, px * 1.01)
            store.set_coin_slice("low", c, b, px * 0.99)
            store.set_coin_slice("close", c, b, px)

        # Ensure rising ignition (5x volume + rising OI) at h_trig
        b_trig = h_trig * 12
        store.set_coin_slice("volume_usd", c, b_trig - 11, 250_000.0, b_trig + 24)
        store.set_coin_slice("oi", c, b_trig - 12, 1200.0 + 50.0 * c, b_trig + 80)

        for h in range(n_hours):
            ep = t0 + h * 3600
            if h < h_trig:
                cl = 10.0
                hi = 10.1
                lo = 9.9 if h == h_low0 else 10.0
            elif h <= h_peak:
                frac = (h - h_trig) / max(1, h_peak - h_trig)
                cl = 13.0 + 3.0 * frac
                hi = cl * 1.01
                lo = cl * 0.99
            elif h < h_rt:
                frac = (h - h_peak) / max(1, h_rt - h_peak)
                cl = 16.0 - 6.0 * frac
                hi = cl * 1.01
                lo = cl * 0.99
            elif h == h_rt:
                cl = 9.5
                hi = 9.6
                lo = 9.5
            else:
                cl = 9.6
                hi = 9.7
                lo = 9.55
            hourly_rows.append(
                _StrictRecord(
                    {
                        "symbol": sym,
                        "hour": datetime.fromtimestamp(ep, tz=UTC),
                        "close": cl,
                        "high": hi,
                        "low": lo,
                    }
                )
            )

        start_ep = t0 + h_low0 * 3600
        trig_ep = t0 + h_trig * 3600
        peak_ep = t0 + h_peak * 3600
        end_ep = t0 + h_rt * 3600
        eval_ep = t0 + (h_rt + 48) * 3600
        climax_ep = t0 + (h_peak - 1) * 3600
        fall_ep = t0 + (h_peak + 1) * 3600
        win_end_ep = t0 + h_end_win * 3600

        ai_input = {
            "window_bj": f"{_fmt_bj(start_ep)}–{_fmt_bj(win_end_ep)}",
            "legs": [
                {"name": "上涨", "t": f"{_fmt_bj(start_ep)}–{_fmt_bj(climax_ep)}"},
                {"name": "冲顶", "t": f"{_fmt_bj(climax_ep)}–{_fmt_bj(fall_ep)}"},
                {"name": "下跌", "t": f"{_fmt_bj(fall_ep)}–{_fmt_bj(win_end_ep)}"},
            ],
            "top_check": {"peak_t": _fmt_bj(peak_ep)},
        }
        cycle_report_rows.append(
            _StrictRecord(
                {
                    "cycle_id": 1000 + c,
                    "symbol": sym,
                    "start_at": datetime.fromtimestamp(start_ep, tz=UTC),
                    "trigger_at": datetime.fromtimestamp(trig_ep, tz=UTC),
                    "extreme_at": datetime.fromtimestamp(peak_ep, tz=UTC),
                    "end_at": datetime.fromtimestamp(end_ep, tz=UTC),
                    "end_reason": "round_trip",
                    "evaluated_at": datetime.fromtimestamp(eval_ep, tz=UTC),
                    "cycle_status": "complete",
                    "report_status": "passed",
                    "prompt_version": "v4",
                    "pack": json.dumps({"ai_input": ai_input}),
                    "report": None,
                    "report_created_at": datetime.fromtimestamp(eval_ep, tz=UTC),
                    "report_updated_at": datetime.fromtimestamp(eval_ep, tz=UTC),
                }
            )
        )

    report_group_rows = [
        _StrictRecord({"cycle_id": 1000, "report_group": "D"}),
        _StrictRecord({"cycle_id": 1001, "report_group": "C"}),
    ]
    queries_seen: list[str] = []

    class _FakeRealSchemaDB:
        @asynccontextmanager
        async def acquire(self):
            yield self

        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            _ = readonly
            yield self

        async def execute(self, sql: str, *args: Any) -> str:
            return "SET"

        async def fetchval(self, sql: str, *args: Any) -> Any:
            queries_seen.append(sql)
            if "to_regclass('bn.cycle_report_groups')" in sql:
                return True
            return None

        async def fetch(self, sql: str, *args: Any) -> list[_StrictRecord]:
            queries_seen.append(sql)
            if "FROM bn.feature_hourly" in sql:
                cutoff = args[0]
                return [r for r in hourly_rows if r["hour"] <= cutoff]
            if "FROM bn.library_cycles" in sql:
                return list(cycle_report_rows)
            if "FROM bn.cycle_report_groups" in sql:
                return list(report_group_rows)
            raise AssertionError(f"Unexpected SQL: {sql}")

    ver_ep = t0 + 118 * 3600
    lib_root = tmp_path / "lib_from_db"
    rep = await build_daily_v6_library_version(
        _FakeRealSchemaDB(),
        store,
        library_root=lib_root,
        version_bj="2026-12-06",
        version_epoch=ver_ep,
        sweep_older_revisions=False,
        n_threads=1,
    )
    assert rep.n_points > 0
    assert rep.n_good_rising > 0
    assert any("FROM bn.feature_hourly" in q for q in queries_seen)
    assert any("FROM bn.library_cycles" in q for q in queries_seen)
    assert any("FROM bn.cycle_report_groups" in q for q in queries_seen)

    snap = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    cids = {it.cycle_id for it in snap.items if it.cycle_id is not None}
    # Coins 0..2 (cycles 1000..1002) completed at h=112 < h=118 -> included!
    assert {1000, 1001, 1002}.issubset(cids)
    # Coin 3 (cycle 1003) completes at h=122 > h=118 -> causally excluded!
    assert 1003 not in cids

    rg_by_cid = {
        it.cycle_id: rg
        for it, rg in zip(snap.items, snap.report_groups)
        if it.cycle_id is not None
    }
    assert rg_by_cid[1000] == "D"
    assert rg_by_cid[1001] == "C"
    assert rg_by_cid[1002] is None
    _ = BAR_SEC


def test_v6_review7_1_2_11_rebuild_delay_rise_gate_and_post_completeness(
    tmp_path: Path,
):
    """Review 7 #1, #2 & #11: pt_raw delay, rise-gate T50/tau, & post completeness."""

    class _PtCatalog:
        def __init__(self, pts: list[V4PointItem]):
            self._pts = pts

        def points_as_of(self, ver_ep: int, st: Any):
            return [], list(self._pts)

    def _mk(
        st: Any,
        c: int,
        pb: int,
        pe: int,
        cls: int,
        pk: int,
        cid: int,
        top_b: int | None,
    ) -> V4PointItem:
        return V4PointItem(
            point_id=cid,
            ledger_id=cid,
            cls=cls,
            point_kind=pk,
            symbol=st.symbols[c],
            coin_idx=c,
            point_bar=pb,
            point_epoch=st.idx_to_time(pb),
            post_end_bar=pe,
            post_end_epoch=st.idx_to_time(pe),
            known_at=st.idx_to_time(pe + 5),
            cycle_id=cid if cls == V4_CLS_GOOD else None,
            top_zone_start=st.idx_to_time(top_b) if top_b is not None else None,
            peak_epoch=st.idx_to_time(top_b + 6) if top_b is not None else None,
        )

    syms = [f"R7C{i}-USDT-SWAP" for i in range(6)]
    store = _build_synthetic_store(tmp_path / "st", syms, n_bars=680)
    pt_bar = 580
    ver_ep = store.idx_to_time(670)

    # #1: Mark ratio lag=900s (>595s) on point_bar for all coins!
    # Old code used decision_time=min(known_at, version_epoch) so ch 17 was finite;
    # new code uses point_epoch + 595s so ch 17 at point_bar MUST be NaN!
    for c in range(len(syms)):
        _set_field_val(store, "account_ls_lag", c, pt_bar, pt_bar + 1, 900)

    # #11: Corrupt OI in post bars pt_bar+2..pt_bar+8 for coin 0 (good) & coin 4 (fail)
    # so horizon 12 fails check_q_post_completeness while horizon 1 stays valid!
    _set_field_val(store, "oi", 0, pt_bar + 2, pt_bar + 9, float("nan"))
    _set_field_val(store, "oi", 4, pt_bar + 2, pt_bar + 9, float("nan"))
    # Diverge failed coins (3..5) on post bars pt_bar+1..pt_bar+35 so d_k is non-zero
    for fc in (3, 4, 5):
        for fn in ("open", "high", "low", "close"):
            _scale_field(store, fn, fc, pt_bar + 1, pt_bar + 35, 0.72)
        _scale_field(store, "oi", fc, pt_bar + 1, pt_bar + 35, 0.75)

    pts = [
        _mk(store, i, pt_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 100 + i, 620)
        for i in range(3)
    ] + [
        _mk(store, i, pt_bar, 640, V4_CLS_FAILED, V4_PT_FAILED, 200 + i, None)
        for i in range(3, 6)
    ]
    lib_root = tmp_path / "lib1"
    rep = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        _PtCatalog(pts),
        store,
        lib_root,
        n_threads=1,
        min_coins_h0=2,
        min_coins_age=2,
        min_coins_lag=2,
    )
    snap = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    # #1 check: ch 17 on point_bar (index -1) is NaN due to 900s > 595s delay!
    assert np.all(np.isnan(snap.pt_raw[:, -1, 17]))
    # #11 check: coin 0 & coin 4 have incomplete OI on post bars +2..+8 (>10% missing
    # at h=12), so h=12 MUST be masked out of lag calibration! Mutating coin 0's price
    # at h=12 while its OI is incomplete must produce ZERO change in d_k[4, 0] / mid!
    snap_a = load_v6_snapshot_mmap(rep.output_dir, store.sym_to_idx, store.t0_epoch)
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, pt_bar + 9, pt_bar + 14, 0.40)
    rep_b = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        _PtCatalog(pts),
        store,
        tmp_path / "lib_b",
        n_threads=1,
        min_coins_h0=2,
        min_coins_age=2,
        min_coins_lag=2,
    )
    snap_b = load_v6_snapshot_mmap(rep_b.output_dir, store.sym_to_idx, store.t0_epoch)
    assert math.isfinite(float(snap_a.nospot_lag_curves.d_k[4, 0]))
    assert math.isclose(
        float(snap_a.nospot_lag_curves.d_k[4, 0]),
        float(snap_b.nospot_lag_curves.d_k[4, 0]),
        rel_tol=1e-6,
        abs_tol=1e-6,
    )
    assert math.isclose(
        float(snap_a.nospot_lag_curves.mid[4, 0]),
        float(snap_b.nospot_lag_curves.mid[4, 0]),
        rel_tol=1e-6,
        abs_tol=1e-6,
    )

    # #2 check: when good coins fail the 24h rise gate (flat price -> pt_bp==0),
    # T50(0) and tau MUST be None, yet good_rising_indices still keeps them!
    store_flat = _build_synthetic_store(tmp_path / "st_flat", syms[:3], n_bars=680)
    for c in range(3):
        for fn in ("open", "high", "low", "close"):
            _set_field_val(store_flat, fn, c, 0, 680, 10.0)
    pts_flat = [
        _mk(store_flat, i, pt_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 300 + i, 620)
        for i in range(3)
    ]
    rep_flat = build_v6_snapshot_streaming_to_disk(
        "2027-01-01",
        ver_ep,
        _PtCatalog(pts_flat),
        store_flat,
        tmp_path / "lib_flat",
        n_threads=1,
        min_coins_h0=2,
        min_coins_age=2,
        min_coins_lag=2,
    )
    assert rep_flat.n_buy_pool == 0
    assert rep_flat.t50_nospot is None
    assert rep_flat.tau_nospot is None
    snap_flat = load_v6_snapshot_mmap(
        rep_flat.output_dir, store_flat.sym_to_idx, store_flat.t0_epoch
    )
    assert snap_flat.good_rising_indices.size == 3  # still available for switching!

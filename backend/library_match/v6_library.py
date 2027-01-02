"""Matching v6 daily immutable library rebuild, mmap loader, and atomic swap.

Implements R1–R11 daily rebuild (target <= 20 min at nice -n 19, <= 4 GB RAM):
  1. Causal catalog strictly filtered to `known_at < version_epoch`, plus
     report groups loaded from `bn.cycle_report_groups` (empty for new cycles).
  2. Stream 289-bar windows one point at a time straight to mmap `.npy` files.
  3. Per-channel fixed scale `S_c = P90(X_c) - P10(X_c)` across rise-passing
     buy-pool windows (R10 #2, used ONLY for `d_post_k`).
  4. H=0 nearest `good_rising` peer `q*` on another coin (spot: 10 kinds,
     spot-only peers; no_spot: 9 kinds, all peers) and buy line `T50(0)`.
  5. Exact 14-point age grid (`V6_AGE_BARS = 1..1440`) and every-5m-bar
     (`H = 1..576`) `c` & `c_whole` using `eval_pair_trajectory_every_bar_numba`
     (R10 #1–#3, R11 trim-max-1 `d_post_k`, `c` from running max of `B_raw`,
     `c_whole` from running max of 2-bar `W_eff`).
  6. Atomic staging -> version dir swap, `current.json` / `in_use.json` update,
     and retention pruning (keep newest 2 big array dirs; keep manifests forever).
"""

from __future__ import annotations

import asyncio
import gc
import json
import math
import os
import shutil
import sys
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_CLS_NEVER_MOVED,
    V4_MIN_COINS_AGE,
    V4_MIN_COINS_H0,
    V4_PHASE_RISING,
    V4_PT_FAILED,
    V4_PT_GOOD_RISING,
    V4_PT_NEVER_MOVED,
    V6_AGE_BARS,
    V6_LAG_MIN_BEHIND_KINDS,
    V6_LAG_MIN_COINS,
    V6_LAG_N_KINDS_ALL,
    V6_LAG_N_KINDS_NO_SPOT,
    V6_LAG_RULE_TAG,
    V6_LAG_SIG_FLOOR,
    V6_LAG_TAU_FLOOR,
    V6_MAX_AGE_BARS,
    V6_MK_FLOOR,
    V6_N_KINDS_ALL,
    V6_N_KINDS_NO_SPOT,
)
from backend.library_match.db import db_transaction
from backend.library_match.store import DEFAULT_STATEMENT_TIMEOUT_SQL, MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    V4_WINDOW_BARS,
    BaseParams,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_289_checked,
    post_completeness_valid_prefix,
)
from backend.library_match.v4_refs import (
    V4LedgerCatalog,
    V4PointItem,
    check_v4_rise_test,
)
from backend.library_match.v6_engine import (
    _REANCHOR_CH_ARR,
    KIND_FINAL_LEN,
    KIND_FINAL_MAT,
    KIND_PATH_LEN,
    KIND_PATH_MAT,
    KIND_POST_LEN,
    KIND_POST_MAT,
    LAG_KIND_LEN,
    LAG_KIND_MAT,
    V6AgeCurves,
    V6LagCurves,
    V6LibrarySnapshot,
    _last_valid_pre_anchor_numba,
    candidate_ls_for_hold,
    compute_final6_mean_numba,
    compute_h0_nearest_good_peers_chunk_numba,
    compute_kind_norms_289_numba,
    compute_lag_scores_matrix,
    compute_lag_u_for_ages_numba,
    compute_lag_u_traj_numba,
    eval_pair_trajectory_every_bar_numba,
    eval_whole_and_post_at_l_numba,
)
from backend.library_match.v7_states import compute_activity_ratio

log = structlog.get_logger(__name__)

MANIFEST_CREATOR = "bn-picks"
V6_BIG_ARRAY_FILES: tuple[str, ...] = (
    "pt_raw.npy",
    "pt_mask.npy",
    "pt_m.npy",
    "pt_f6.npy",
    "pt_has_spot.npy",
    "pt_cls.npy",
    "pt_kinds.npy",
    "pt_bases.npy",
    "pt_in_buy_pool.npy",
)

FETCH_REPORT_GROUPS_SQL = """
SELECT cycle_id, report_group
FROM bn.cycle_report_groups
"""

CHECK_REPORT_GROUPS_TABLE_SQL = """
SELECT to_regclass('bn.cycle_report_groups') IS NOT NULL
"""


@dataclass
class RebuildReport:
    """Per-stage timings and peak memory for a v6 daily rebuild."""

    version_bj: str
    version_epoch: int
    output_dir: Path
    n_points: int
    n_buy_pool: int
    n_good_rising: int
    t50_spot: float | None
    t50_nospot: float | None
    c_spot: float | None
    c_nospot: float | None
    c_whole_spot: float | None
    c_whole_nospot: float | None
    tau_spot: float | None = None
    tau_nospot: float | None = None
    activity_t: float | None = None
    oi_pull75: float | None = None
    stage_timings_sec: dict[str, float] = field(default_factory=dict)
    stage_rss_mb: dict[str, float] = field(default_factory=dict)
    total_seconds: float = 0.0
    peak_rss_mb: float = 0.0


def current_memory_mb() -> float:
    """Read Linux process PSS (or VmRSS fallback) in MiB."""
    try:
        for line in Path("/proc/self/smaps_rollup").read_text("utf-8").splitlines():
            if line.startswith("Pss:"):
                return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        pass
    try:
        for line in Path("/proc/self/status").read_text("utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        pass
    return 0.0


def _atomic_write_json(path: Path, payload: Any) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def _atomic_save_npy(path: Path, arr: np.ndarray) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        np.save(f, arr)
    os.replace(tmp, path)


def _shrink_memmap_file(path: Path, n_valid: int, chunk: int = 256) -> None:
    """Stream-copy first `n_valid` rows into a trimmed `.npy` file."""
    src = np.load(path, mmap_mode="r")
    if src.shape[0] == n_valid:
        return
    tmp = path.parent / f".{path.name}.trim.{os.getpid()}"
    out_shape = (n_valid, *src.shape[1:])
    dst = np.lib.format.open_memmap(tmp, mode="w+", dtype=src.dtype, shape=out_shape)
    for start in range(0, n_valid, chunk):
        end = min(start + chunk, n_valid)
        dst[start:end] = src[start:end]
    dst.flush()
    del dst, src
    os.replace(tmp, path)


def _unique_version_dir(library_root: Path, version_bj: str) -> Path:
    final_dir = library_root / version_bj
    if not final_dir.exists():
        return final_dir
    suffix = int(datetime.now(tz=UTC).timestamp())
    cand = library_root / f"{version_bj}_{suffix}"
    n_try = 1
    while cand.exists():
        cand = library_root / f"{version_bj}_{suffix}_{n_try}"
        n_try += 1
    return cand


def _read_protected_dir_names(
    library_root: Path, extra_in_use: Sequence[str] = ()
) -> set[str]:
    protected = {str(x) for x in extra_in_use if x}
    for fname in ("current.json", "in_use.json"):
        p = library_root / fname
        if not p.exists():
            continue
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(data, Mapping) and data.get("dir"):
                protected.add(str(data["dir"]))
        except (OSError, ValueError):
            continue
    return protected


def mark_v6_version_in_use(library_root: Path, version_dir: Path) -> None:
    library_root = Path(library_root)
    library_root.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(
        library_root / "in_use.json",
        {
            "dir": version_dir.name,
            "marked_at": datetime.now(tz=UTC).isoformat(),
            "pid": os.getpid(),
        },
    )


def prune_old_v6_library_versions(
    library_root: Path,
    *,
    keep_newest: int = 2,
    in_use_dirs: Sequence[str] = (),
) -> list[str]:
    """Delete big `.npy` arrays from older `bn-picks` versions; keep manifests."""
    library_root = Path(library_root)
    if not library_root.exists():
        return []
    protected = _read_protected_dir_names(library_root, extra_in_use=in_use_dirs)
    owned: list[tuple[int, str, str, Path]] = []
    for child in library_root.iterdir():
        if not child.is_dir() or child.name.startswith("."):
            continue
        man_path = child / "manifest.json"
        if not man_path.exists():
            continue
        try:
            man = json.loads(man_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(man, Mapping) or man.get("created_by") != MANIFEST_CREATOR:
            continue
        v_ep = int(man.get("version_epoch") or 0)
        built_at = str(man.get("built_at") or "")
        owned.append((v_ep, built_at, child.name, child))

    owned.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
    for _, _, name, _ in owned[: max(1, int(keep_newest))]:
        protected.add(name)

    pruned: list[str] = []
    for _, _, name, dpath in owned:
        if name in protected:
            continue
        removed_any = False
        for fname in V6_BIG_ARRAY_FILES:
            fpath = dpath / fname
            if fpath.exists():
                try:
                    fpath.unlink()
                    removed_any = True
                except OSError:
                    pass
        if removed_any:
            pruned.append(name)
    return pruned


def read_current_v6_version_dir(
    library_root: Path,
    *,
    required_rule_version: int | None = LIBRARY_RULE_VERSION,
) -> tuple[str, Path] | None:
    """Return `(version_bj, version_dir)` from `current.json` if valid & v6."""
    ptr = Path(library_root) / "current.json"
    if not ptr.exists():
        return None
    try:
        data = json.loads(ptr.read_text(encoding="utf-8"))
        v_dir = Path(library_root) / str(data["dir"])
        man_path = v_dir / "manifest.json"
        if not (man_path.exists() and (v_dir / "pt_raw.npy").exists()):
            return None
        if required_rule_version is not None:
            man = json.loads(man_path.read_text(encoding="utf-8"))
            found = man.get("rule_version")
            if found != required_rule_version:
                log.warning(
                    "v6_library_incompatible_rule_version",
                    dir=v_dir.name,
                    found_rule=found,
                    required_rule=required_rule_version,
                )
                return None
            # Review 6 #1: snapshots without R12 lines MUST be rebuilt, never used!
            if (
                man.get("lag_rule") != V6_LAG_RULE_TAG
                or "spot_lag_curves" not in man
                or "nospot_lag_curves" not in man
            ):
                log.warning(
                    "v6_library_missing_r12_lag_lines",
                    dir=v_dir.name,
                    lag_rule=man.get("lag_rule"),
                )
                return None
        return str(data["version_bj"]), v_dir
    except (ValueError, KeyError, OSError):
        return None


def _compute_s_c_channelwise(
    pt_raw: np.ndarray,
    buy_pool_indices: np.ndarray,
) -> np.ndarray:
    """Compute per-channel S_c = P90(X_c) - P10(X_c) across buy-pool (R10 #2)."""
    s_c = np.full(N_FEATURES_ALL, np.nan, dtype=np.float32)
    if buy_pool_indices.size == 0:
        return s_c
    bp = buy_pool_indices
    for ch in range(N_FEATURES_ALL):
        # Gather 1 channel at a time to keep RAM tiny (<30 MB)
        vals = np.asarray(pt_raw[bp, :, ch], dtype=np.float32).ravel()
        fin = vals[np.isfinite(vals)]
        if fin.size >= 10:
            p10, p90 = np.percentile(fin, [10.0, 90.0])
            diff = float(p90 - p10)
            s_c[ch] = np.float32(diff if diff > 1e-6 else np.nan)
    return s_c


def _cycle_percentile(
    values_by_cycle: Mapping[int, list[float]],
    pct: float,
    coins_present: set[int],
    min_coins: int,
) -> float | None:
    if len(coins_present) < min_coins or not values_by_cycle:
        return None
    meds = np.array(
        [float(np.median(vs)) for vs in values_by_cycle.values() if vs],
        dtype=np.float64,
    )
    if meds.size == 0:
        return None
    return float(np.percentile(meds, pct))


def fit_v6_lag_curves_from_u(
    *,
    good_grid_u: list[list[dict[int, list[float]]]],
    good_grid_coins: list[list[set[int]]],
    fail_grid_u: list[list[dict[int, list[float]]]],
    fail_grid_coins: list[list[set[int]]],
    good_u_trajs: Sequence[tuple[int, int, np.ndarray]],
    n_lag_kinds: int,
    min_coins_lag: int = V6_LAG_MIN_COINS,
    min_coins_tau: int = V4_MIN_COINS_AGE,
) -> V6LagCurves:
    """Build R12 14-point lag curves (d_k, mid, sig) and daily tau (R12 #2 & #5)."""
    age_arr = np.array(V6_AGE_BARS, dtype=np.int32)
    n_ages = age_arr.size
    dk_arr = np.full((n_ages, V6_LAG_N_KINDS_ALL), np.nan, dtype=np.float32)
    mid_arr = np.full((n_ages, V6_LAG_N_KINDS_ALL), np.nan, dtype=np.float32)
    sig_arr = np.full((n_ages, V6_LAG_N_KINDS_ALL), np.nan, dtype=np.float32)

    prev_dk: list[float | None] = [None] * V6_LAG_N_KINDS_ALL
    prev_mid: list[float | None] = [None] * V6_LAG_N_KINDS_ALL
    prev_sig: list[float | None] = [None] * V6_LAG_N_KINDS_ALL

    for gp in range(n_ages):
        for k in range(n_lag_kinds):
            g_coins = good_grid_coins[gp][k]
            f_coins = fail_grid_coins[gp][k]
            g_map = good_grid_u[gp][k]
            f_map = fail_grid_u[gp][k]
            if (
                len(g_coins) >= min_coins_lag
                and len(f_coins) >= min_coins_lag
                and g_map
                and f_map
            ):
                g_meds = np.array(
                    [float(np.median(vs)) for vs in g_map.values() if vs],
                    dtype=np.float64,
                )
                f_meds = np.array(
                    [float(np.median(vs)) for vs in f_map.values() if vs],
                    dtype=np.float64,
                )
                if g_meds.size > 0 and f_meds.size > 0:
                    mu_g = float(np.median(g_meds))
                    mu_f = float(np.median(f_meds))
                    q75, q25 = np.percentile(g_meds, [75.0, 25.0])
                    sg = max(float(q75 - q25) / 1.349, V6_LAG_SIG_FLOOR)
                    prev_dk[k] = (mu_g - mu_f) / sg
                    prev_mid[k] = 0.5 * (mu_g + mu_f)
                    prev_sig[k] = sg
            if prev_dk[k] is not None and prev_mid[k] is not None:
                assert prev_sig[k] is not None
                dk_arr[gp, k] = np.float32(prev_dk[k])
                mid_arr[gp, k] = np.float32(prev_mid[k])
                sig_arr[gp, k] = np.float32(prev_sig[k])

    curves_no_tau = V6LagCurves(
        age_bars=age_arr, d_k=dk_arr, mid=mid_arr, sig=sig_arr, tau=None
    )
    if not np.any(np.isfinite(dk_arr[:, :n_lag_kinds])) or not good_u_trajs:
        return curves_no_tau

    # Pre-interpolate (d_k, mid, sig) for every 5m bar H=1..576
    dk_every = np.full((V6_MAX_AGE_BARS, n_lag_kinds), np.nan, dtype=np.float64)
    mid_every = np.full((V6_MAX_AGE_BARS, n_lag_kinds), np.nan, dtype=np.float64)
    sig_every = np.full((V6_MAX_AGE_BARS, n_lag_kinds), np.nan, dtype=np.float64)
    for h_s in range(1, V6_MAX_AGE_BARS + 1):
        dv, mv, sv = curves_no_tau.lookup(h_s)
        dk_every[h_s - 1] = dv[:n_lag_kinds].astype(np.float64)
        mid_every[h_s - 1] = mv[:n_lag_kinds].astype(np.float64)
        sig_every[h_s - 1] = sv[:n_lag_kinds].astype(np.float64)

    # R12 #5: per good cycle median of running max min(Lag(H-1), Lag(H))
    # (only bars meeting the 2-kind condition) over H = 2..min(576, rising bars)
    max_le_by_cyc: dict[int, list[float]] = defaultdict(list)
    coins_tau: set[int] = set()
    for qc, q_cid, u_traj in good_u_trajs:
        n_h = min(u_traj.shape[0], V6_MAX_AGE_BARS)
        if n_h < 2:
            continue
        _, lag_vec, behind_mask = compute_lag_scores_matrix(
            u_traj[:n_h, :n_lag_kinds],
            dk_every[:n_h],
            mid_every[:n_h],
            sig_every[:n_h],
        )
        beh_cnt = behind_mask.sum(axis=1)
        x_vec = np.where(
            beh_cnt >= V6_LAG_MIN_BEHIND_KINDS,
            lag_vec,
            np.where(np.isfinite(lag_vec), -9.0, np.nan),
        )
        le_vec = np.minimum(x_vec[1:], x_vec[:-1])
        fin_le = le_vec[np.isfinite(le_vec)]
        if fin_le.size > 0:
            coins_tau.add(qc)
            max_le_by_cyc[q_cid].append(float(np.max(fin_le)))

    raw_tau = _cycle_percentile(max_le_by_cyc, 75.0, coins_tau, min_coins_tau)
    tau = max(V6_LAG_TAU_FLOOR, raw_tau) if raw_tau is not None else None
    return V6LagCurves(age_bars=age_arr, d_k=dk_arr, mid=mid_arr, sig=sig_arr, tau=tau)


def _compute_group_h0_and_curves(
    *,
    store: MarketStore,
    items: list[V4PointItem],
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_m: np.ndarray,
    pt_f6: np.ndarray,
    pt_coins: np.ndarray,
    pt_bases: list[BaseParams],
    s_c: np.ndarray,
    gr_indices: np.ndarray,
    peer_indices: np.ndarray,
    fail_indices: np.ndarray,
    n_kinds: int,
    n_lag_kinds: int,
    version_epoch: int,
    n_threads: int = 4,
    min_coins_h0: int = V4_MIN_COINS_H0,
    min_coins_age: int = V4_MIN_COINS_AGE,
    min_coins_lag: int = V6_LAG_MIN_COINS,
) -> tuple[float | None, V6AgeCurves, V6LagCurves]:
    """Compute H=0 T50, 14-pt age curves, c/c_whole, AND R12 lag curves + tau."""
    age_arr = np.array(V6_AGE_BARS, dtype=np.int32)
    n_ages = age_arr.size
    empty_curves = V6AgeCurves(
        age_bars=age_arr,
        t50=np.full(n_ages, np.nan, dtype=np.float32),
        t75=np.full(n_ages, np.nan, dtype=np.float32),
        m_k=np.full((n_ages, V6_N_KINDS_ALL), np.nan, dtype=np.float32),
        b50=np.full(n_ages, np.nan, dtype=np.float32),
        c_line=None,
        c_whole=None,
    )
    empty_lag = V6LagCurves.empty()
    m_q = gr_indices.size
    if m_q == 0 or peer_indices.size == 0:
        return None, empty_curves, empty_lag

    # 1. H=0 nearest good_rising peer on another coin (multi-threaded Numba)
    d1 = np.full(m_q, np.float32(np.inf), dtype=np.float32)
    i1 = np.full(m_q, np.int32(-1), dtype=np.int32)
    step = max(1, (m_q + n_threads - 1) // n_threads)
    tasks = [
        (
            t * step,
            min(m_q, (t + 1) * step),
            gr_indices,
            peer_indices,
            pt_raw,
            pt_m,
            pt_f6,
            pt_coins,
            n_kinds,
            KIND_PATH_MAT,
            KIND_PATH_LEN,
            KIND_FINAL_MAT,
            KIND_FINAL_LEN,
            d1,
            i1,
        )
        for t in range(n_threads)
        if t * step < m_q
    ]
    with ThreadPoolExecutor(max_workers=n_threads) as ex:
        list(ex.map(lambda a: compute_h0_nearest_good_peers_chunk_numba(*a), tasks))

    by_cyc_h0: dict[int, list[float]] = defaultdict(list)
    coins_h0: set[int] = set()
    for pos in range(m_q):
        dv = float(d1[pos])
        if math.isfinite(dv):
            qi = int(gr_indices[pos])
            coins_h0.add(int(pt_coins[qi]))
            by_cyc_h0[items[qi].ledger_group_id].append(dv)
    t50_0 = _cycle_percentile(by_cyc_h0, 50.0, coins_h0, min_coins_h0)

    # 2. Evaluate EVERY (p, q*) pair across H = 1..min(576, rising_bars) via exact
    #    eval_pair_trajectory_every_bar_numba AND extra grid points (864, 1152, 1440)
    extra_grid = [h for h in V6_AGE_BARS if h > V6_MAX_AGE_BARS]
    grid_to_pos = {h: idx for idx, h in enumerate(V6_AGE_BARS)}

    # Collect per-grid-age values for T50, T75, m_k
    grid_dw: list[dict[int, list[float]]] = [defaultdict(list) for _ in range(n_ages)]
    grid_coins: list[set[int]] = [set() for _ in range(n_ages)]
    grid_dp: list[list[dict[int, list[float]]]] = [
        [defaultdict(list) for _ in range(V6_N_KINDS_ALL)] for _ in range(n_ages)
    ]

    # Store per-pair trajectories (H=1..max_h_p <= 576) for pass 2 (B_raw, W_eff, c)
    pair_trajs: list[tuple[int, int, np.ndarray, np.ndarray]] = []
    # Also store extra-grid (H > 576) d_post for B50(H) at 864/1152/1440
    extra_dp_list: list[tuple[int, int, int, np.ndarray]] = []

    # R12 #2 & #5: good_rising & failed lag u_k on 14-pt grid + every-bar good u_traj
    good_grid_u: list[list[dict[int, list[float]]]] = [
        [defaultdict(list) for _ in range(V6_LAG_N_KINDS_ALL)] for _ in range(n_ages)
    ]
    good_grid_coins: list[list[set[int]]] = [
        [set() for _ in range(V6_LAG_N_KINDS_ALL)] for _ in range(n_ages)
    ]
    fail_grid_u: list[list[dict[int, list[float]]]] = [
        [defaultdict(list) for _ in range(V6_LAG_N_KINDS_ALL)] for _ in range(n_ages)
    ]
    fail_grid_coins: list[list[set[int]]] = [
        [set() for _ in range(V6_LAG_N_KINDS_ALL)] for _ in range(n_ages)
    ]
    good_u_trajs: list[tuple[int, int, np.ndarray]] = []
    extra_age_arr = np.array(extra_grid, dtype=np.int32)

    dp_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    wkd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

    for pos in range(m_q):
        qi = int(gr_indices[pos])
        pi = int(i1[pos])
        if pi < 0:
            continue
        it_q = items[qi]
        it_r = items[pi]
        # Rising horizon for query p and peer q*
        q_avail = min(
            it_q.post_end_bar - it_q.point_bar, store.n_bars - 1 - it_q.point_bar
        )
        r_avail = min(
            it_r.post_end_bar - it_r.point_bar, store.n_bars - 1 - it_r.point_bar
        )
        if q_avail < 1 or r_avail < 1:
            continue

        # Count consecutive rising bars on query p (up to 1440)
        max_q_rising = 0
        cap_q = min(q_avail, int(V6_AGE_BARS[-1]))
        for h_s in range(1, cap_q + 1):
            if it_q.phase_at_post_len(h_s) == V4_PHASE_RISING:
                max_q_rising = h_s
            else:
                break
        if max_q_rising < 1:
            continue

        # Extract query & peer continuations once
        q_post_r, q_post_m = extract_post_segment(
            store,
            it_q.coin_idx,
            it_q.point_bar + 1,
            it_q.point_bar + max_q_rising,
            pt_bases[qi],
            decision_time=version_epoch,
            per_bar_decision_delay=DECISION_DELAY_SEC,
        )
        r_cap = min(r_avail, max(6, round(1.33 * max_q_rising) + 2))
        r_post_r, r_post_m = extract_post_segment(
            store,
            it_r.coin_idx,
            it_r.point_bar + 1,
            it_r.point_bar + r_cap,
            pt_bases[pi],
            decision_time=version_epoch,
            per_bar_decision_delay=DECISION_DELAY_SEC,
        )
        q_full = np.concatenate([pt_raw[qi], q_post_r], axis=0)
        r_full = np.concatenate([pt_raw[pi], r_post_r], axis=0)
        r_mask_full = np.concatenate([pt_mask[pi], r_post_m], axis=0)

        h_traj = min(max_q_rising, V6_MAX_AGE_BARS)
        # Filter out query horizons where q_post fails completeness
        out_dw = np.full(h_traj, np.nan, dtype=np.float32)
        out_dp = np.full((h_traj, V6_N_KINDS_ALL), np.nan, dtype=np.float32)
        eval_pair_trajectory_every_bar_numba(
            q_full,
            pt_m[qi],
            r_full,
            pt_m[pi],
            r_mask_full,
            h_traj,
            s_c,
            n_kinds,
            KIND_PATH_MAT,
            KIND_PATH_LEN,
            KIND_FINAL_MAT,
            KIND_FINAL_LEN,
            KIND_POST_MAT,
            KIND_POST_LEN,
            _REANCHOR_CH_ARR,
            out_dw,
            out_dp,
        )

        # Mask bars where q_post[:h] fails core completeness or peer not rising at h
        valid_h_max = 0
        for h_s in range(1, h_traj + 1):
            if it_r.phase_at_post_len(
                min(h_s, r_cap)
            ) != V4_PHASE_RISING or check_q_post_completeness(q_post_m[:h_s]):
                out_dw[h_s - 1] = np.nan
                out_dp[h_s - 1, :] = np.nan
            elif math.isfinite(float(out_dw[h_s - 1])):
                valid_h_max = h_s

        qc = int(pt_coins[qi])
        q_cid = it_q.ledger_group_id
        # R12 #2/#5 + Rev 7 #3/#11: reuse good peer (D <= T50(0)), compare x_Q(H) vs
        # x_R(min(H, r_last_rising)), masking incomplete post horizons on both sides.
        if t50_0 is not None and float(d1[pos]) <= t50_0:
            r_last_rising = it_r.last_rising_post_bar(r_cap)
            if r_last_rising >= 1:
                q_ok = post_completeness_valid_prefix(q_post_m)
                r_ok = post_completeness_valid_prefix(r_post_m[:r_last_rising])
                h_u_traj = min(max_q_rising, V6_MAX_AGE_BARS)
                u_traj = np.full(
                    (h_u_traj, V6_LAG_N_KINDS_ALL), np.nan, dtype=np.float32
                )
                compute_lag_u_traj_numba(
                    q_full,
                    r_full,
                    h_u_traj,
                    r_last_rising,
                    s_c,
                    n_lag_kinds,
                    LAG_KIND_MAT,
                    LAG_KIND_LEN,
                    u_traj,
                )
                for h_s in range(1, h_u_traj + 1):
                    hr = h_s if h_s <= r_last_rising else r_last_rising
                    if (not q_ok[h_s - 1]) or (not r_ok[hr - 1]):
                        u_traj[h_s - 1, :] = np.nan
                if h_u_traj >= 2:
                    good_u_trajs.append((qc, q_cid, u_traj))
                for h_g in V6_AGE_BARS:
                    if h_g > h_u_traj:
                        break
                    gp = grid_to_pos[h_g]
                    for k in range(n_lag_kinds):
                        uv = float(u_traj[h_g - 1, k])
                        if math.isfinite(uv):
                            good_grid_coins[gp][k].add(qc)
                            good_grid_u[gp][k][q_cid].append(uv)
                if extra_age_arr.size > 0 and max_q_rising >= int(extra_age_arr[0]):
                    u_ex = np.full(
                        (extra_age_arr.size, V6_LAG_N_KINDS_ALL),
                        np.nan,
                        dtype=np.float32,
                    )
                    compute_lag_u_for_ages_numba(
                        q_full,
                        r_full,
                        extra_age_arr,
                        max_q_rising,
                        r_last_rising,
                        s_c,
                        n_lag_kinds,
                        LAG_KIND_MAT,
                        LAG_KIND_LEN,
                        u_ex,
                    )
                    for ei, h_e in enumerate(extra_grid):
                        if h_e > max_q_rising:
                            break
                        hr = h_e if h_e <= r_last_rising else r_last_rising
                        if (not q_ok[h_e - 1]) or (not r_ok[hr - 1]):
                            continue
                        gp = grid_to_pos[h_e]
                        for k in range(n_lag_kinds):
                            uv = float(u_ex[ei, k])
                            if math.isfinite(uv):
                                good_grid_coins[gp][k].add(qc)
                                good_grid_u[gp][k][q_cid].append(uv)

        if valid_h_max > 0:
            pair_trajs.append((qc, q_cid, out_dw[:valid_h_max], out_dp[:valid_h_max]))
            for h_g in V6_AGE_BARS:
                if h_g > valid_h_max:
                    break
                gp = grid_to_pos[h_g]
                dw_v = float(out_dw[h_g - 1])
                if math.isfinite(dw_v):
                    grid_coins[gp].add(qc)
                    grid_dw[gp][q_cid].append(dw_v)
                    for k in range(n_kinds):
                        dp_v = float(out_dp[h_g - 1, k])
                        if math.isfinite(dp_v):
                            grid_dp[gp][k][q_cid].append(dp_v)

        # Extra grid points > 576 (864, 1152, 1440)
        if extra_grid and max_q_rising >= extra_grid[0]:
            q_anc = _last_valid_pre_anchor_numba(q_full, V4_WINDOW_BARS - 1)
            r_anc = _last_valid_pre_anchor_numba(r_full, V4_WINDOW_BARS - 1)
            r_av_full = r_full.shape[0] - V4_WINDOW_BARS
            for h_e in extra_grid:
                if (
                    h_e > max_q_rising
                    or it_r.phase_at_post_len(min(h_e, r_av_full)) != V4_PHASE_RISING
                ):
                    break
                if check_q_post_completeness(q_post_m[:h_e]):
                    continue
                cands = candidate_ls_for_hold(h_e, r_av_full)
                best_dw_e = float("inf")
                best_dp_e: np.ndarray | None = None
                for lv in cands:
                    r_seg_m = r_mask_full[V4_WINDOW_BARS : V4_WINDOW_BARS + lv]
                    if check_q_post_completeness(r_seg_m):
                        continue
                    dw_f, _ = eval_whole_and_post_at_l_numba(
                        q_full,
                        pt_m[qi],
                        q_anc,
                        r_full,
                        pt_m[pi],
                        r_anc,
                        h_e,
                        lv,
                        s_c,
                        n_kinds,
                        KIND_PATH_MAT,
                        KIND_PATH_LEN,
                        KIND_FINAL_MAT,
                        KIND_FINAL_LEN,
                        KIND_POST_MAT,
                        KIND_POST_LEN,
                        _REANCHOR_CH_ARR,
                        dp_buf,
                        wkd_buf,
                    )
                    if math.isfinite(float(dw_f)) and float(dw_f) < best_dw_e:
                        best_dw_e = float(dw_f)
                        best_dp_e = dp_buf.copy()
                if best_dp_e is not None and math.isfinite(best_dw_e):
                    gp = grid_to_pos[h_e]
                    grid_coins[gp].add(qc)
                    grid_dw[gp][q_cid].append(best_dw_e)
                    for k in range(n_kinds):
                        dp_v = float(best_dp_e[k])
                        if math.isfinite(dp_v):
                            grid_dp[gp][k][q_cid].append(dp_v)
                    extra_dp_list.append((qc, q_cid, gp, best_dp_e))

    # 3. Aggregate 14-pt grid T50(H), T75(H), m_k(H) with carry-forward < min_coins_age
    t50_arr = np.full(n_ages, np.nan, dtype=np.float32)
    t75_arr = np.full(n_ages, np.nan, dtype=np.float32)
    mk_arr = np.full((n_ages, V6_N_KINDS_ALL), np.nan, dtype=np.float32)

    prev_t50: float | None = None
    prev_t75: float | None = None
    prev_mk: list[float | None] = [None] * V6_N_KINDS_ALL

    for gp in range(n_ages):
        t50_v = _cycle_percentile(grid_dw[gp], 50.0, grid_coins[gp], min_coins_age)
        t75_v = _cycle_percentile(grid_dw[gp], 75.0, grid_coins[gp], min_coins_age)
        if t50_v is not None:
            prev_t50 = t50_v
        if t75_v is not None:
            prev_t75 = t75_v
        if prev_t50 is not None:
            t50_arr[gp] = np.float32(prev_t50)
        if prev_t75 is not None:
            t75_arr[gp] = np.float32(prev_t75)

        for k in range(n_kinds):
            mv = _cycle_percentile(grid_dp[gp][k], 50.0, grid_coins[gp], min_coins_age)
            if mv is not None:
                prev_mk[k] = mv
            if prev_mk[k] is not None:
                mk_arr[gp, k] = np.float32(prev_mk[k])

    # Build temporary curves for exact linear interpolation of T50(H) and m_k(H)
    tmp_curves = V6AgeCurves(
        age_bars=age_arr,
        t50=t50_arr,
        t75=t75_arr,
        m_k=mk_arr,
        b50=np.full(n_ages, np.nan, dtype=np.float32),
        c_line=None,
        c_whole=None,
    )

    # Pre-interpolate T50(H) and m_k(H) for every 5m bar H=1..576 (R10 #3)
    t50_every = np.full(V6_MAX_AGE_BARS, np.nan, dtype=np.float64)
    mk_every = np.full((V6_MAX_AGE_BARS, V6_N_KINDS_ALL), np.nan, dtype=np.float64)
    for h_s in range(1, V6_MAX_AGE_BARS + 1):
        tv, _, mkv, _ = tmp_curves.lookup(h_s)
        if tv is not None and tv > 0.0:
            t50_every[h_s - 1] = tv
        mk_every[h_s - 1] = mkv.astype(np.float64)

    # 4. Pass 2: compute B50(H) on 14-point grid, plus c (running max B_raw, R11)
    #    and c_whole (running max of 2-bar W_eff, R10 #3 + R11) over EVERY 5m bar!
    grid_braw: list[dict[int, list[float]]] = [defaultdict(list) for _ in range(n_ages)]
    grid_b_coins: list[set[int]] = [set() for _ in range(n_ages)]

    max_b_by_cyc: dict[int, list[float]] = defaultdict(list)
    coins_max_b: set[int] = set()
    max_w_by_cyc: dict[int, list[float]] = defaultdict(list)
    coins_max_w: set[int] = set()

    floor_mk = float(V6_MK_FLOOR)  # 0.05 per R10 #2
    for qc, q_cid, dw_arr, dp_mat in pair_trajs:
        n_h = dw_arr.shape[0]
        pair_max_b = -1.0
        pair_max_w = -1.0
        prev_w_raw = math.nan
        prev_valid_h = -10

        for h_s in range(1, n_h + 1):
            dw_v = float(dw_arr[h_s - 1])
            t50_v = float(t50_every[h_s - 1])
            # B_raw(H) = max_k (d_post_k(H) / max(m_k(H), 0.05))
            b_raw = math.nan
            for k in range(n_kinds):
                dp_v = float(dp_mat[h_s - 1, k])
                mv = float(mk_every[h_s - 1, k])
                if math.isfinite(dp_v) and math.isfinite(mv):
                    denom = mv if mv > floor_mk else floor_mk
                    rat = dp_v / denom
                    if not math.isfinite(b_raw) or rat > b_raw:
                        b_raw = rat

            if math.isfinite(b_raw):
                gp_opt = grid_to_pos.get(h_s)
                if gp_opt is not None:
                    grid_b_coins[gp_opt].add(qc)
                    grid_braw[gp_opt][q_cid].append(b_raw)
                # R11: c is built from max over H = 2..min(576, rising) of B_raw(H)
                if h_s >= 2 and b_raw > pair_max_b:
                    pair_max_b = b_raw

            if math.isfinite(dw_v) and math.isfinite(t50_v) and t50_v > 0.0:
                w_raw = dw_v / t50_v
                # W_eff keeps 2-bar adjacent minimum!
                if h_s >= 2 and prev_valid_h == h_s - 1 and math.isfinite(prev_w_raw):
                    w_eff = w_raw if w_raw < prev_w_raw else prev_w_raw
                    if w_eff > pair_max_w:
                        pair_max_w = w_eff
                prev_w_raw = w_raw
                prev_valid_h = h_s
            else:
                prev_w_raw = math.nan

        if pair_max_b >= 0.0:
            coins_max_b.add(qc)
            max_b_by_cyc[q_cid].append(pair_max_b)
        if pair_max_w >= 0.0:
            coins_max_w.add(qc)
            max_w_by_cyc[q_cid].append(pair_max_w)

    # Extra grid points > 576 for B50(H)
    for qc, q_cid, gp, dp_vec in extra_dp_list:
        b_raw = math.nan
        for k in range(n_kinds):
            dp_v = float(dp_vec[k])
            mv = float(mk_arr[gp, k])
            if math.isfinite(dp_v) and math.isfinite(mv):
                denom = mv if mv > floor_mk else floor_mk
                rat = dp_v / denom
                if not math.isfinite(b_raw) or rat > b_raw:
                    b_raw = rat
        if math.isfinite(b_raw):
            grid_b_coins[gp].add(qc)
            grid_braw[gp][q_cid].append(b_raw)

    b50_arr = np.full(n_ages, np.nan, dtype=np.float32)
    prev_b50: float | None = None
    for gp in range(n_ages):
        bv = _cycle_percentile(grid_braw[gp], 50.0, grid_b_coins[gp], min_coins_age)
        if bv is not None:
            prev_b50 = bv
        if prev_b50 is not None:
            b50_arr[gp] = np.float32(prev_b50)

    c_line = _cycle_percentile(max_b_by_cyc, 75.0, coins_max_b, min_coins_age)
    c_whole = _cycle_percentile(max_w_by_cyc, 75.0, coins_max_w, min_coins_age)

    curves = V6AgeCurves(
        age_bars=age_arr,
        t50=t50_arr,
        t75=t75_arr,
        m_k=mk_arr,
        b50=b50_arr,
        c_line=c_line,
        c_whole=c_whole,
    )

    # 5. R12 #2: nearest good_rising peer for failed buy-pool points (cutoff T50(0))
    if t50_0 is not None and fail_indices.size > 0:
        m_f = fail_indices.size
        df1 = np.full(m_f, np.float32(np.inf), dtype=np.float32)
        if1 = np.full(m_f, np.int32(-1), dtype=np.int32)
        f_cut = np.float32(t50_0 + 1e-5)
        f_step = max(1, (m_f + n_threads - 1) // n_threads)
        f_tasks = [
            (
                t * f_step,
                min(m_f, (t + 1) * f_step),
                fail_indices,
                peer_indices,
                pt_raw,
                pt_m,
                pt_f6,
                pt_coins,
                n_kinds,
                KIND_PATH_MAT,
                KIND_PATH_LEN,
                KIND_FINAL_MAT,
                KIND_FINAL_LEN,
                df1,
                if1,
                f_cut,
            )
            for t in range(n_threads)
            if t * f_step < m_f
        ]
        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            list(
                ex.map(lambda a: compute_h0_nearest_good_peers_chunk_numba(*a), f_tasks)
            )

        u_f_buf = np.full((n_ages, V6_LAG_N_KINDS_ALL), np.nan, dtype=np.float32)
        for pos in range(m_f):
            pi = int(if1[pos])
            if pi < 0 or not math.isfinite(float(df1[pos])) or float(df1[pos]) > t50_0:
                continue
            qi = int(fail_indices[pos])
            it_q = items[qi]
            it_r = items[pi]
            q_av = min(
                it_q.post_end_bar - it_q.point_bar,
                store.n_bars - 1 - it_q.point_bar,
                int(V6_AGE_BARS[-1]),
            )
            r_av = min(
                it_r.post_end_bar - it_r.point_bar,
                store.n_bars - 1 - it_r.point_bar,
                int(V6_AGE_BARS[-1]),
            )
            r_last_rising = it_r.last_rising_post_bar(r_av)
            if q_av < 1 or r_last_rising < 1:
                continue
            q_pr, q_pm = extract_post_segment(
                store,
                it_q.coin_idx,
                it_q.point_bar + 1,
                it_q.point_bar + q_av,
                pt_bases[qi],
                decision_time=version_epoch,
                per_bar_decision_delay=DECISION_DELAY_SEC,
            )
            r_pr, r_pm = extract_post_segment(
                store,
                it_r.coin_idx,
                it_r.point_bar + 1,
                it_r.point_bar + r_last_rising,
                pt_bases[pi],
                decision_time=version_epoch,
                per_bar_decision_delay=DECISION_DELAY_SEC,
            )
            q_ok_f = post_completeness_valid_prefix(q_pm)
            r_ok_f = post_completeness_valid_prefix(r_pm)
            qf_f = np.concatenate([pt_raw[qi], q_pr], axis=0)
            rf_f = np.concatenate([pt_raw[pi], r_pr], axis=0)
            u_f_buf.fill(np.nan)
            compute_lag_u_for_ages_numba(
                qf_f,
                rf_f,
                age_arr,
                q_av,
                r_last_rising,
                s_c,
                n_lag_kinds,
                LAG_KIND_MAT,
                LAG_KIND_LEN,
                u_f_buf,
            )
            fc = int(pt_coins[qi])
            f_ev = it_q.ledger_group_id
            for gp in range(n_ages):
                h_g = int(age_arr[gp])
                if h_g > q_av:
                    break
                hr = h_g if h_g <= r_last_rising else r_last_rising
                if (not q_ok_f[h_g - 1]) or (not r_ok_f[hr - 1]):
                    continue
                for k in range(n_lag_kinds):
                    uv = float(u_f_buf[gp, k])
                    if math.isfinite(uv):
                        fail_grid_coins[gp][k].add(fc)
                        fail_grid_u[gp][k][f_ev].append(uv)

    lag_curves = fit_v6_lag_curves_from_u(
        good_grid_u=good_grid_u,
        good_grid_coins=good_grid_coins,
        fail_grid_u=fail_grid_u,
        fail_grid_coins=fail_grid_coins,
        good_u_trajs=good_u_trajs,
        n_lag_kinds=n_lag_kinds,
        min_coins_lag=min_coins_lag,
        min_coins_tau=min_coins_age,
    )
    return t50_0, curves, lag_curves


def build_v6_snapshot_streaming_to_disk(
    version_bj: str,
    version_epoch: int,
    catalog: V4LedgerCatalog,
    store: MarketStore,
    library_root: Path,
    *,
    report_groups_by_cycle: Mapping[int, str] | None = None,
    n_threads: int = 4,
    min_coins_h0: int = V4_MIN_COINS_H0,
    min_coins_age: int = V4_MIN_COINS_AGE,
    min_coins_lag: int = V6_LAG_MIN_COINS,
    update_current_pointer: bool = True,
) -> RebuildReport:
    """Stream-build a daily v6 snapshot into staging, then atomically swap."""
    t_total0 = time.perf_counter()
    stage_timings: dict[str, float] = {}
    stage_rss: dict[str, float] = {}
    peak_rss = current_memory_mb()

    def _mark(stage: str, t_s: float) -> None:
        nonlocal peak_rss
        dt = round(time.perf_counter() - t_s, 2)
        mem = current_memory_mb()
        if mem > peak_rss:
            peak_rss = mem
        stage_timings[stage] = dt
        stage_rss[stage] = mem
        log.info(
            "v6_rebuild_stage",
            stage=stage,
            seconds=dt,
            rss_mb=mem,
            peak_rss_mb=peak_rss,
        )
        print(
            f"[v6_rebuild] stage={stage} time={dt:.2f}s rss={mem:.1f}MB "
            f"peak={peak_rss:.1f}MB",
            flush=True,
        )

    library_root = Path(library_root)
    library_root.mkdir(parents=True, exist_ok=True)
    rg_map = report_groups_by_cycle or {}

    # Stage 1: causal points strictly before version_epoch (known_at < version_epoch)
    t_s = time.perf_counter()
    raw_ledgers, raw_pts = catalog.points_as_of(version_epoch, store)
    good_ledgers = [
        lg
        for lg in raw_ledgers
        if int(lg.cls) == V4_CLS_GOOD and int(lg.known_at) < int(version_epoch)
    ]
    pts = [
        it
        for it in raw_pts
        if int(it.known_at) < int(version_epoch)
        and int(it.post_end_epoch) + DECISION_DELAY_SEC <= int(it.known_at)
    ]
    _mark("causal_points", t_s)

    # Stage 2: stream 289-bar windows straight into staging mmap files
    t_s = time.perf_counter()
    staging_dir = library_root / f".staging_v6_{os.getpid()}_{int(time.time())}"
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)

    try:
        n_cand = len(pts)
        raw_path = staging_dir / "pt_raw.npy"
        mask_path = staging_dir / "pt_mask.npy"
        m_path = staging_dir / "pt_m.npy"
        f6_path = staging_dir / "pt_f6.npy"
        hs_path = staging_dir / "pt_has_spot.npy"
        cls_path = staging_dir / "pt_cls.npy"
        knd_path = staging_dir / "pt_kinds.npy"
        bas_path = staging_dir / "pt_bases.npy"
        bp_path = staging_dir / "pt_in_buy_pool.npy"

        mm_raw = np.lib.format.open_memmap(
            raw_path,
            mode="w+",
            dtype=np.float32,
            shape=(n_cand, V4_WINDOW_BARS, N_FEATURES_ALL),
        )
        mm_mask = np.lib.format.open_memmap(
            mask_path, mode="w+", dtype=np.uint32, shape=(n_cand, V4_WINDOW_BARS)
        )
        mm_m = np.lib.format.open_memmap(
            m_path, mode="w+", dtype=np.float32, shape=(n_cand, V6_N_KINDS_ALL)
        )
        mm_f6 = np.lib.format.open_memmap(
            f6_path, mode="w+", dtype=np.float32, shape=(n_cand, N_FEATURES_ALL)
        )
        mm_hs = np.lib.format.open_memmap(
            hs_path, mode="w+", dtype=np.uint8, shape=(n_cand,)
        )
        mm_cls = np.lib.format.open_memmap(
            cls_path, mode="w+", dtype=np.int32, shape=(n_cand,)
        )
        mm_knd = np.lib.format.open_memmap(
            knd_path, mode="w+", dtype=np.int32, shape=(n_cand,)
        )
        mm_bas = np.lib.format.open_memmap(
            bas_path, mode="w+", dtype=np.float64, shape=(n_cand, 14)
        )
        mm_bp = np.lib.format.open_memmap(
            bp_path, mode="w+", dtype=np.uint8, shape=(n_cand,)
        )

        valid_items: list[V4PointItem] = []
        valid_rgs: list[str | None] = []
        valid_bases: list[BaseParams] = []
        valid_coins: list[int] = []
        n_valid = 0

        for it in pts:
            cidx = store.sym_to_idx.get(it.symbol)
            if cidx is None:
                continue
            win, _ = extract_window_289_checked(
                store,
                cidx,
                it.point_bar,
                decision_time=min(
                    int(it.point_epoch) + DECISION_DELAY_SEC, int(version_epoch)
                ),
                allow_zero_spot_fallback=True,
                enforce_completeness=True,
            )
            if win is None:
                continue

            mm_raw[n_valid] = win.features
            mm_mask[n_valid] = win.valid_mask
            mm_m[n_valid] = compute_kind_norms_289_numba(
                win.features, KIND_PATH_MAT, KIND_PATH_LEN
            )
            mm_f6[n_valid] = compute_final6_mean_numba(win.features)
            mm_hs[n_valid] = 1 if win.has_spot else 0
            mm_cls[n_valid] = it.cls
            mm_knd[n_valid] = it.point_kind
            mm_bas[n_valid] = win.base.to_array()

            in_bp = 0
            if it.point_kind != V4_PT_NEVER_MOVED:
                rise_ok, _ = check_v4_rise_test(store, cidx, it.point_bar)
                if rise_ok:
                    in_bp = 1
            mm_bp[n_valid] = in_bp

            valid_items.append(it)
            rg = rg_map.get(int(it.cycle_id)) if it.cycle_id is not None else None
            valid_rgs.append(rg)
            valid_bases.append(win.base)
            valid_coins.append(cidx)
            n_valid += 1

        for mm in (mm_raw, mm_mask, mm_m, mm_f6, mm_hs, mm_cls, mm_knd, mm_bas, mm_bp):
            mm.flush()
        del mm_raw, mm_mask, mm_m, mm_f6, mm_hs, mm_cls, mm_knd, mm_bas, mm_bp
        gc.collect()

        all_paths = (
            raw_path,
            mask_path,
            m_path,
            f6_path,
            hs_path,
            cls_path,
            knd_path,
            bas_path,
            bp_path,
        )
        for fp in all_paths:
            _shrink_memmap_file(fp, n_valid)
        _mark("stream_windows", t_s)

        # Reload trimmed arrays read-only mmap for Stages 3–5
        pt_raw = np.load(raw_path, mmap_mode="r")
        pt_mask = np.load(mask_path, mmap_mode="r")
        pt_m = np.load(m_path, mmap_mode="r")
        pt_f6 = np.load(f6_path, mmap_mode="r")
        pt_hs = np.load(hs_path)
        pt_knd = np.load(knd_path)
        pt_bp = np.load(bp_path)
        pt_coins = np.array(valid_coins, dtype=np.int32)

        buy_pool_idx = np.flatnonzero(pt_bp == 1).astype(np.int32)
        # Review 7 #2: T50(0), lines & tau use rise-passing (pt_bp == 1) good points
        # (switching in live still uses all good_rising_indices).
        gr_all_idx = np.flatnonzero(
            (pt_knd == V4_PT_GOOD_RISING) & (pt_bp == 1)
        ).astype(np.int32)
        gr_spot_idx = np.flatnonzero(
            (pt_knd == V4_PT_GOOD_RISING) & (pt_bp == 1) & (pt_hs == 1)
        ).astype(np.int32)
        fail_all_idx = np.flatnonzero((pt_knd == V4_PT_FAILED) & (pt_bp == 1)).astype(
            np.int32
        )
        fail_spot_idx = np.flatnonzero(
            (pt_knd == V4_PT_FAILED) & (pt_bp == 1) & (pt_hs == 1)
        ).astype(np.int32)

        # Stage 3: fixed per-channel scale S_c (R10 #2), V7 Activity T & OI_pull75
        # Amendment 2 #7: T from rising points past the rise gate (gr_all_idx).
        # Amendment 2 #1: OI_pull75 per coin (75th pct of 1h OI drop on down bars
        # between start and top zone of complete cycles), median over other coins.
        t_s = time.perf_counter()
        s_c = _compute_s_c_channelwise(pt_raw, buy_pool_idx)
        act_by_sym: dict[str, list[float]] = defaultdict(list)
        for qi_i in gr_all_idx.tolist():
            it_g = valid_items[int(qi_i)]
            act_v = compute_activity_ratio(store, it_g.coin_idx, it_g.point_bar)
            if act_v is not None and math.isfinite(act_v):
                act_by_sym[it_g.symbol].append(act_v)
        activity_coin_medians: dict[str, float] = {
            sym: round(float(np.median(vals)), 6)
            for sym, vals in sorted(act_by_sym.items())
            if vals
        }
        activity_t: float | None = (
            round(float(np.median(list(activity_coin_medians.values()))), 6)
            if len(activity_coin_medians) >= min_coins_h0
            else None
        )

        # Compute OI_pull75 per coin from complete cycles [start_bar .. top_zone)
        oi_drops_by_sym: dict[str, dict[int, float]] = defaultdict(dict)
        if good_ledgers:
            for lg in good_ledgers:
                c_lg = store.sym_to_idx.get(lg.symbol)
                if c_lg is None:
                    continue
                top_ep = (
                    lg.top_zone_start
                    if lg.top_zone_start is not None
                    else (
                        lg.peak_epoch
                        if lg.peak_epoch is not None
                        else lg.post_end_epoch
                    )
                )
                b_lo = max(12, int(lg.start_bar))
                b_hi = min(store.n_bars, store.time_to_idx(int(top_ep)))
                if b_hi <= b_lo:
                    continue
                cl_s = store.get_coin_series("close", c_lg, b_lo - 12, b_hi)
                oi_s = store.get_coin_series("oi", c_lg, b_lo - 12, b_hi)
                for off in range(b_hi - b_lo):
                    c1 = float(cl_s[off + 12])
                    c0 = float(cl_s[off])
                    o1 = float(oi_s[off + 12])
                    o0 = float(oi_s[off])
                    if (
                        math.isfinite(c1)
                        and math.isfinite(c0)
                        and c1 < c0
                        and math.isfinite(o1)
                        and math.isfinite(o0)
                        and o1 > 0.0
                        and o0 > 0.0
                    ):
                        oi_drops_by_sym[lg.symbol][b_lo + off] = max(
                            0.0, 1.0 - (o1 / o0)
                        )
        else:
            # Fallback when catalog has no separate ledger list (synthetic unit tests)
            cyc_spans: dict[tuple[str, int], tuple[int, int, int]] = {}
            for it_g in valid_items:
                if it_g.point_kind != V4_PT_GOOD_RISING or it_g.coin_idx < 0:
                    continue
                top_ep = (
                    it_g.top_zone_start
                    if it_g.top_zone_start is not None
                    else (
                        it_g.peak_epoch
                        if it_g.peak_epoch is not None
                        else it_g.post_end_epoch
                    )
                )
                b_hi = min(store.n_bars, store.time_to_idx(int(top_ep)))
                key = (it_g.symbol, it_g.ledger_group_id)
                prev_sp = cyc_spans.get(key)
                if prev_sp is None:
                    cyc_spans[key] = (it_g.coin_idx, it_g.point_bar, b_hi)
                else:
                    cyc_spans[key] = (
                        it_g.coin_idx,
                        min(prev_sp[1], it_g.point_bar),
                        max(prev_sp[2], b_hi),
                    )
            for (sym, _), (c_lg, b_s, b_hi) in cyc_spans.items():
                b_lo = max(12, b_s)
                if b_hi <= b_lo:
                    continue
                cl_s = store.get_coin_series("close", c_lg, b_lo - 12, b_hi)
                oi_s = store.get_coin_series("oi", c_lg, b_lo - 12, b_hi)
                for off in range(b_hi - b_lo):
                    c1 = float(cl_s[off + 12])
                    c0 = float(cl_s[off])
                    o1 = float(oi_s[off + 12])
                    o0 = float(oi_s[off])
                    if (
                        math.isfinite(c1)
                        and math.isfinite(c0)
                        and c1 < c0
                        and math.isfinite(o1)
                        and math.isfinite(o0)
                        and o1 > 0.0
                        and o0 > 0.0
                    ):
                        oi_drops_by_sym[sym][b_lo + off] = max(0.0, 1.0 - (o1 / o0))

        oi_pull75_coin_vals: dict[str, float] = {
            sym: round(float(np.percentile(list(bmap.values()), 75.0)), 6)
            for sym, bmap in sorted(oi_drops_by_sym.items())
            if bmap
        }
        oi_pull75: float | None = (
            round(float(np.median(list(oi_pull75_coin_vals.values()))), 6)
            if len(oi_pull75_coin_vals) >= min_coins_h0
            else None
        )
        _mark("scale_s_c", t_s)

        # Stage 4 & 5: H=0 T50, 14-point age curves, c/c_whole, & R12 lag curves + tau
        t_s = time.perf_counter()
        t50_spot, spot_curves, spot_lag_curves = _compute_group_h0_and_curves(
            store=store,
            items=valid_items,
            pt_raw=pt_raw,
            pt_mask=pt_mask,
            pt_m=pt_m,
            pt_f6=pt_f6,
            pt_coins=pt_coins,
            pt_bases=valid_bases,
            s_c=s_c,
            gr_indices=gr_spot_idx,
            peer_indices=gr_spot_idx,
            fail_indices=fail_spot_idx,
            n_kinds=V6_N_KINDS_ALL,
            n_lag_kinds=V6_LAG_N_KINDS_ALL,
            version_epoch=version_epoch,
            n_threads=n_threads,
            min_coins_h0=min_coins_h0,
            min_coins_age=min_coins_age,
            min_coins_lag=min_coins_lag,
        )
        _mark("curves_spot", t_s)

        t_s = time.perf_counter()
        t50_nospot, nospot_curves, nospot_lag_curves = _compute_group_h0_and_curves(
            store=store,
            items=valid_items,
            pt_raw=pt_raw,
            pt_mask=pt_mask,
            pt_m=pt_m,
            pt_f6=pt_f6,
            pt_coins=pt_coins,
            pt_bases=valid_bases,
            s_c=s_c,
            gr_indices=gr_all_idx,
            peer_indices=gr_all_idx,
            fail_indices=fail_all_idx,
            n_kinds=V6_N_KINDS_NO_SPOT,
            n_lag_kinds=V6_LAG_N_KINDS_NO_SPOT,
            version_epoch=version_epoch,
            n_threads=n_threads,
            min_coins_h0=min_coins_h0,
            min_coins_age=min_coins_age,
            min_coins_lag=min_coins_lag,
        )
        _mark("curves_nospot", t_s)

        del pt_raw, pt_mask, pt_m, pt_f6
        gc.collect()

        # Stage 6: write metadata + atomic swap + prune
        t_s = time.perf_counter()
        _atomic_write_json(
            staging_dir / "items.json", [it.to_dict() for it in valid_items]
        )
        _atomic_write_json(staging_dir / "report_groups.json", valid_rgs)
        total_sec = round(time.perf_counter() - t_total0, 2)
        total_gr_all = int(np.count_nonzero(pt_knd == V4_PT_GOOD_RISING))
        total_gr_spot = int(
            np.count_nonzero((pt_knd == V4_PT_GOOD_RISING) & (pt_hs == 1))
        )
        manifest = {
            "created_by": MANIFEST_CREATOR,
            "rule_version": LIBRARY_RULE_VERSION,
            "lag_rule": V6_LAG_RULE_TAG,
            "version_bj": version_bj,
            "version_epoch": int(version_epoch),
            "built_at": datetime.now(tz=UTC).isoformat(),
            "n_points": n_valid,
            "n_buy_pool": int(buy_pool_idx.size),
            "n_good_rising": total_gr_all,
            "n_good_rising_spot": total_gr_spot,
            "n_good_rising_buy_pool": int(gr_all_idx.size),
            "n_good_rising_buy_pool_spot": int(gr_spot_idx.size),
            "s_c": [
                round(float(x), 6) if math.isfinite(float(x)) else None
                for x in s_c.tolist()
            ],
            "t50_spot": round(t50_spot, 6) if t50_spot is not None else None,
            "t50_nospot": round(t50_nospot, 6) if t50_nospot is not None else None,
            "spot_curves": spot_curves.to_dict(),
            "nospot_curves": nospot_curves.to_dict(),
            "spot_lag_curves": spot_lag_curves.to_dict(),
            "nospot_lag_curves": nospot_lag_curves.to_dict(),
            "activity_t": activity_t,
            "activity_coin_medians": activity_coin_medians,
            "oi_pull75": oi_pull75,
            "oi_pull75_coin_vals": oi_pull75_coin_vals,
            "stage_timings_sec": stage_timings,
            "stage_rss_mb": stage_rss,
            "total_seconds": total_sec,
            "peak_rss_mb": peak_rss,
        }
        _atomic_write_json(staging_dir / "manifest.json", manifest)

        final_dir = _unique_version_dir(library_root, version_bj)
        os.replace(staging_dir, final_dir)
        if update_current_pointer:
            _atomic_write_json(
                library_root / "current.json",
                {
                    "version_bj": version_bj,
                    "version_epoch": int(version_epoch),
                    "rule_version": LIBRARY_RULE_VERSION,
                    "dir": final_dir.name,
                    "updated_at": datetime.now(tz=UTC).isoformat(),
                },
            )
            prune_old_v6_library_versions(library_root, keep_newest=2)
        _mark("atomic_swap", t_s)
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    total_sec = round(time.perf_counter() - t_total0, 2)
    print(
        f"[v6_rebuild] COMPLETE version={version_bj} pts={n_valid} "
        f"bp={buy_pool_idx.size} total={total_sec:.2f}s peak_rss={peak_rss:.1f}MB "
        f"T50=({t50_spot}, {t50_nospot}) "
        f"tau=({spot_lag_curves.tau}, {nospot_lag_curves.tau})",
        flush=True,
    )
    return RebuildReport(
        version_bj=version_bj,
        version_epoch=version_epoch,
        output_dir=final_dir,
        n_points=n_valid,
        n_buy_pool=int(buy_pool_idx.size),
        n_good_rising=total_gr_all,
        t50_spot=t50_spot,
        t50_nospot=t50_nospot,
        c_spot=spot_curves.c_line,
        c_nospot=nospot_curves.c_line,
        c_whole_spot=spot_curves.c_whole,
        c_whole_nospot=nospot_curves.c_whole,
        tau_spot=spot_lag_curves.tau,
        tau_nospot=nospot_lag_curves.tau,
        activity_t=activity_t,
        oi_pull75=oi_pull75,
        stage_timings_sec=stage_timings,
        stage_rss_mb=stage_rss,
        total_seconds=total_sec,
        peak_rss_mb=peak_rss,
    )


def load_v6_snapshot_mmap(
    snapshot_dir: Path,
    sym_to_idx: Mapping[str, int],
    t0_epoch: int,
) -> V6LibrarySnapshot:
    """Load an immutable v6 snapshot read-only via mmap (rejects wrong/pre-R12)."""
    snapshot_dir = Path(snapshot_dir)
    man = json.loads((snapshot_dir / "manifest.json").read_text(encoding="utf-8"))
    found_rule = man.get("rule_version")
    if found_rule != LIBRARY_RULE_VERSION:
        raise ValueError(
            f"Incompatible library rule_version={found_rule} "
            f"(expected {LIBRARY_RULE_VERSION}) in {snapshot_dir}"
        )
    if (
        man.get("lag_rule") != V6_LAG_RULE_TAG
        or "spot_lag_curves" not in man
        or "nospot_lag_curves" not in man
        or "activity_coin_medians" not in man
        or "oi_pull75_coin_vals" not in man
    ):
        raise ValueError(
            f"Library snapshot missing V7/R12 lines in {snapshot_dir}; rebuild"
        )
    raw_items = json.loads((snapshot_dir / "items.json").read_text(encoding="utf-8"))
    items = [V4PointItem.from_dict(d) for d in raw_items]
    rg_path = snapshot_dir / "report_groups.json"
    if rg_path.exists():
        rgs = json.loads(rg_path.read_text(encoding="utf-8"))
    else:
        rgs = [None] * len(items)

    pt_raw = np.load(snapshot_dir / "pt_raw.npy", mmap_mode="r")
    pt_mask = np.load(snapshot_dir / "pt_mask.npy", mmap_mode="r")
    pt_m = np.load(snapshot_dir / "pt_m.npy", mmap_mode="r")
    pt_f6 = np.load(snapshot_dir / "pt_f6.npy", mmap_mode="r")
    pt_has_spot = np.load(snapshot_dir / "pt_has_spot.npy")
    pt_cls = np.load(snapshot_dir / "pt_cls.npy")
    pt_kinds = np.load(snapshot_dir / "pt_kinds.npy")
    pt_bases_arr = np.load(snapshot_dir / "pt_bases.npy")
    pt_bp = np.load(snapshot_dir / "pt_in_buy_pool.npy")

    pt_coins = np.array([sym_to_idx.get(it.symbol, -1) for it in items], dtype=np.int32)
    pt_bases = [BaseParams.from_array(pt_bases_arr[i]) for i in range(len(items))]

    # Sync item coin_idx and bar indices with current store t0_epoch
    for it in items:
        it.coin_idx = int(sym_to_idx.get(it.symbol, -1))
        it.point_bar = (int(it.point_epoch) - int(t0_epoch)) // 300
        it.post_end_bar = (int(it.post_end_epoch) - int(t0_epoch)) // 300

    buy_pool_idx = np.flatnonzero(pt_bp == 1).astype(np.int32)
    gr_idx = np.flatnonzero(pt_kinds == V4_PT_GOOD_RISING).astype(np.int32)
    bad_idx = np.flatnonzero(
        (pt_cls == V4_CLS_FAILED) | (pt_cls == V4_CLS_NEVER_MOVED)
    ).astype(np.int32)

    s_c_raw = man.get("s_c") or []
    s_c = np.array(
        [np.nan if v is None else float(v) for v in s_c_raw], dtype=np.float32
    )
    if s_c.size != N_FEATURES_ALL:
        s_c = np.full(N_FEATURES_ALL, np.nan, dtype=np.float32)

    spot_curves = V6AgeCurves.from_dict(man.get("spot_curves") or {})
    nospot_curves = V6AgeCurves.from_dict(man.get("nospot_curves") or {})
    spot_lag_curves = V6LagCurves.from_dict(man.get("spot_lag_curves") or {})
    nospot_lag_curves = V6LagCurves.from_dict(man.get("nospot_lag_curves") or {})
    t50_spot = float(man["t50_spot"]) if man.get("t50_spot") is not None else None
    t50_nospot = float(man["t50_nospot"]) if man.get("t50_nospot") is not None else None
    act_meds_raw = man.get("activity_coin_medians") or {}
    activity_coin_medians = {
        str(k): float(v)
        for k, v in act_meds_raw.items()
        if v is not None and math.isfinite(float(v))
    }
    activity_t = float(man["activity_t"]) if man.get("activity_t") is not None else None
    oi_p75_raw = man.get("oi_pull75_coin_vals") or {}
    oi_pull75_coin_vals = {
        str(k): float(v)
        for k, v in oi_p75_raw.items()
        if v is not None and math.isfinite(float(v))
    }
    oi_pull75 = float(man["oi_pull75"]) if man.get("oi_pull75") is not None else None

    return V6LibrarySnapshot(
        version_bj=str(man["version_bj"]),
        version_epoch=int(man["version_epoch"]),
        items=items,
        report_groups=list(rgs),
        pt_raw=pt_raw,
        pt_mask=pt_mask,
        pt_m=pt_m,
        pt_f6=pt_f6,
        pt_has_spot=pt_has_spot,
        pt_coins=pt_coins,
        pt_cls=pt_cls,
        pt_kinds=pt_kinds,
        pt_bases=pt_bases,
        buy_pool_indices=buy_pool_idx,
        good_rising_indices=gr_idx,
        bad_indices=bad_idx,
        s_c=s_c,
        t50_spot=t50_spot,
        t50_nospot=t50_nospot,
        spot_curves=spot_curves,
        nospot_curves=nospot_curves,
        spot_lag_curves=spot_lag_curves,
        nospot_lag_curves=nospot_lag_curves,
        activity_t=activity_t,
        activity_coin_medians=activity_coin_medians,
        oi_pull75=oi_pull75,
        oi_pull75_coin_vals=oi_pull75_coin_vals,
        rule_version=LIBRARY_RULE_VERSION,
        snapshot_dir=snapshot_dir,
    )


async def fetch_report_groups_from_db(db: Any) -> dict[int, str]:
    """Load cycle_id -> report_group from `bn.cycle_report_groups` if present."""
    try:
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            exists = await conn.fetchval(CHECK_REPORT_GROUPS_TABLE_SQL)
            if not exists:
                return {}
            rows = await conn.fetch(FETCH_REPORT_GROUPS_SQL)
        return {
            int(r["cycle_id"]): str(r["report_group"])
            for r in rows
            if r["cycle_id"] is not None and r["report_group"]
        }
    except Exception:
        log.warning("v6_fetch_report_groups_failed", exc_info=True)
        return {}


async def build_daily_v6_library_version(
    db: Any,
    store: MarketStore,
    *,
    library_root: Path,
    version_bj: str,
    version_epoch: int,
    sweep_older_revisions: bool = False,
    n_threads: int = 4,
    update_current_pointer: bool = True,
) -> RebuildReport:
    """Build and atomically persist a daily immutable v6 library version."""
    if sweep_older_revisions:
        await store.sync_revisions_day_by_day(db, before_epoch=version_epoch)
    catalog = await V4LedgerCatalog.build_from_db(
        db,
        store,
        version_epoch=version_epoch,
        sampling_log_path=library_root / "v6_nm_sampling.json",
    )
    rg_map = await fetch_report_groups_from_db(db)
    rep = build_v6_snapshot_streaming_to_disk(
        version_bj,
        version_epoch,
        catalog,
        store,
        library_root,
        report_groups_by_cycle=rg_map,
        n_threads=n_threads,
        update_current_pointer=update_current_pointer,
    )
    del catalog
    gc.collect()
    return rep


async def spawn_low_priority_v6_library_build(
    *,
    cache_dir: Path,
    version_bj: str,
    version_epoch: int,
    database_url: str,
) -> asyncio.subprocess.Process:
    """Launch daily v6 library build in a low-priority subprocess (nice -n 19)."""
    env = dict(os.environ)
    env["DATABASE_URL"] = database_url
    env["OPENBLAS_NUM_THREADS"] = "1"
    env["OMP_NUM_THREADS"] = "1"
    env["MKL_NUM_THREADS"] = "1"

    def _set_low_priority() -> None:
        try:
            os.nice(19)
        except OSError:
            pass

    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "backend.library_match.main",
        "--build-library",
        "--cache-dir",
        str(cache_dir),
        "--version-bj",
        version_bj,
        "--version-epoch",
        str(version_epoch),
        env=env,
        preexec_fn=_set_low_priority,
    )

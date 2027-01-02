"""Matching v4 immutable mmap library snapshot, age-dependent T75/T50, and post cache.

Memory design (total 4-process scan RSS/PSS well under 5 GB):
  - Stores ONLY ``pt_raw.npy`` (float32, ~1.6 GB for ~50k points) and
    ``pt_mask.npy`` (uint32, ~58 MB) mapped read-only from disk — NO separate
    ``pt_w7.npy`` copy (weights applied on the fly in ``v4_dist.py``).
  - Post-buy continuations are extracted on demand from mmap-backed
    ``MarketStore`` ONLY for the small subset of candidates surviving the
    lossless pre-window LB_Keogh screen, cached in a bounded LRU ``V4PostCache``.
  - Writes ``rule_version = LIBRARY_RULE_VERSION`` into ``manifest.json`` and
    refuses to load snapshots with mismatched rule versions.
"""

from __future__ import annotations

import gc
import json
import math
import os
import shutil
from collections import Counter, OrderedDict
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_AGE_BARS,
    V4_AGE_HOURS,
    V4_MIN_COINS_AGE,
    V4_MIN_COINS_H0,
    V4_PHASE_RISING,
    V4_PT_FAILED,
    V4_PT_GOOD_RISING,
    V4_PT_NEVER_MOVED,
)
from backend.library_match.library import (
    MANIFEST_CREATOR,
    _atomic_save_npy,
    _atomic_write_json,
    _shrink_memmap_file,
    _unique_version_dir,
)
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    N_FEATURES_NO_SPOT,
    V4_WINDOW_BARS,
    BaseParams,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_289_checked,
)
from backend.library_match.v4_dist import (
    build_peer_rev_full_envs_chunk_numba,
    compute_h0_peer_top2_chunk_numba,
    compute_v4_age_min_dists_chunk_numba,
    window_movement_norm_v4_numba,
)
from backend.library_match.v4_refs import (
    V4LedgerCatalog,
    V4PointItem,
    check_v4_rise_test,
)

log = structlog.get_logger(__name__)

V4_BIG_ARRAY_FILES: tuple[str, ...] = (
    "pt_raw.npy",
    "pt_mask.npy",
    "pt_has_spot.npy",
    "pt_cls.npy",
    "pt_kinds.npy",
    "pt_bases.npy",
    "pt_norm6.npy",
    "pt_norm7.npy",
    "pt_in_buy_pool.npy",
)


@dataclass
class V4AgeThresholdRow:
    age_hours: int
    age_bars: int
    n_coins: int
    n_cycles: int
    n_points: int
    t75: float | None
    t50: float | None
    carried_forward: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> V4AgeThresholdRow:
        return cls(
            age_hours=int(d["age_hours"]),
            age_bars=int(d["age_bars"]),
            n_coins=int(d["n_coins"]),
            n_cycles=int(d["n_cycles"]),
            n_points=int(d["n_points"]),
            t75=float(d["t75"]) if d.get("t75") is not None else None,
            t50=float(d["t50"]) if d.get("t50") is not None else None,
            carried_forward=bool(d.get("carried_forward", False)),
        )


@dataclass
class V4ThresholdCurve:
    """Spot & no-spot age-dependent T75 / T50 curves with linear interpolation."""

    spot_rows: list[V4AgeThresholdRow]
    nospot_rows: list[V4AgeThresholdRow]

    def _rows(self, has_spot: bool) -> list[V4AgeThresholdRow]:
        return self.spot_rows if has_spot else self.nospot_rows

    def t75_h0(self, has_spot: bool) -> float | None:
        rows = self._rows(has_spot)
        return rows[0].t75 if rows else None

    def t50_h0(self, has_spot: bool) -> float | None:
        rows = self._rows(has_spot)
        return rows[0].t50 if rows else None

    def lookup(
        self, hold_bars: int, has_spot: bool
    ) -> tuple[float | None, float | None]:
        """Return linearly interpolated ``(T75(H), T50(H))`` for ``hold_bars >= 0``."""
        rows = self._rows(has_spot)
        if not rows or rows[0].t75 is None or rows[0].t50 is None:
            return None, None
        h = max(0, int(hold_bars))
        if h <= rows[0].age_bars:
            return rows[0].t75, rows[0].t50
        if h >= rows[-1].age_bars:
            return rows[-1].t75, rows[-1].t50
        for i in range(len(rows) - 1):
            r0 = rows[i]
            r1 = rows[i + 1]
            if r0.age_bars <= h <= r1.age_bars:
                if r0.t75 is None or r1.t75 is None or r0.t50 is None or r1.t50 is None:
                    return r0.t75, r0.t50
                span = float(r1.age_bars - r0.age_bars)
                alpha = (float(h - r0.age_bars) / span) if span > 0 else 0.0
                t75 = r0.t75 + alpha * (r1.t75 - r0.t75)
                t50 = r0.t50 + alpha * (r1.t50 - r0.t50)
                return float(t75), float(t50)
        return rows[-1].t75, rows[-1].t50

    def to_dict(self) -> dict[str, Any]:
        return {
            "spot": [r.to_dict() for r in self.spot_rows],
            "nospot": [r.to_dict() for r in self.nospot_rows],
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> V4ThresholdCurve:
        return cls(
            spot_rows=[V4AgeThresholdRow.from_dict(x) for x in d.get("spot", ())],
            nospot_rows=[V4AgeThresholdRow.from_dict(x) for x in d.get("nospot", ())],
        )


class V4PostCache:
    """Bounded LRU cache of transformed reference continuations ``[pt-288..end]``."""

    def __init__(self, store: MarketStore, *, max_entries: int = 2048):
        self.store = store
        self.max_entries = max(64, int(max_entries))
        self._cache: OrderedDict[
            tuple[int, int, int], tuple[np.ndarray, np.ndarray]
        ] = OrderedDict()

    def clear(self) -> None:
        self._cache.clear()

    def get_full_ledger(
        self,
        pt_idx: int,
        item: V4PointItem,
        pre_raw: np.ndarray,
        pre_mask: np.ndarray,
        base: BaseParams,
        *,
        max_post_bars: int | None = None,
        version_epoch: int | None = None,
    ) -> tuple[np.ndarray, np.ndarray]:
        """Return ``(full_raw[289+P, 28], full_mask[289+P])`` up to max_post_bars."""
        s_bar = item.point_bar + 1
        cap_ep = item.post_end_epoch
        if version_epoch is not None:
            max_bar_ep = ((version_epoch - DECISION_DELAY_SEC) // BAR_SEC) * BAR_SEC
            if max_bar_ep < cap_ep:
                cap_ep = max_bar_ep
        e_bar = min(self.store.time_to_idx(cap_ep), self.store.n_bars - 1)
        if max_post_bars is not None:
            e_bar = min(e_bar, item.point_bar + int(max_post_bars))
        if e_bar < s_bar:
            return pre_raw, pre_mask

        dt_end = self.store.idx_to_time(e_bar) + DECISION_DELAY_SEC
        if version_epoch is not None and dt_end > version_epoch:
            dt_end = version_epoch
        key = (pt_idx, e_bar, dt_end)
        hit = self._cache.get(key)
        if hit is not None:
            self._cache.move_to_end(key)
            return hit

        post_raw, post_mask = extract_post_segment(
            self.store,
            item.coin_idx,
            s_bar,
            e_bar,
            base,
            decision_time=dt_end,
        )
        full_raw = np.concatenate([pre_raw, post_raw], axis=0)
        full_mask = np.concatenate([pre_mask, post_mask], axis=0)
        self._cache[key] = (full_raw, full_mask)
        if len(self._cache) > self.max_entries:
            self._cache.popitem(last=False)
        return full_raw, full_mask


def _aggregate_cycle_medians_percentiles(
    pt_indices: Sequence[int],
    min_dists: Sequence[float],
    items: Sequence[V4PointItem],
) -> tuple[float | None, float | None, int]:
    """Take median peer distance per cycle first, then 75th & 50th percentiles."""
    by_cycle: dict[int, list[float]] = {}
    for p_idx, d in zip(pt_indices, min_dists):
        if not math.isfinite(d):
            continue
        cid = items[p_idx].ledger_group_id
        by_cycle.setdefault(cid, []).append(float(d))
    if not by_cycle:
        return None, None, 0
    cyc_meds = np.array(
        [float(np.median(vals)) for vals in by_cycle.values()], dtype=np.float64
    )
    return (
        float(np.percentile(cyc_meds, 75)),
        float(np.percentile(cyc_meds, 50)),
        len(by_cycle),
    )


def compute_h0_peer_top2_for_group(
    group_pt_indices: np.ndarray,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_coins: np.ndarray,
    n_groups: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Compute exact 1st & 2nd distinct-coin peer distances at H = 0 for a group.

    Enables instant O(N) exact leave-one-coin-out T75(0) recomputation in
    Self-Check Item 2 without re-running pairwise DTW 512 times.
    """
    m = int(group_pt_indices.shape[0])
    d1 = np.full(m, np.float32(np.inf), dtype=np.float32)
    c1 = np.full(m, -1, dtype=np.int32)
    d2 = np.full(m, np.float32(np.inf), dtype=np.float32)
    c2 = np.full(m, -1, dtype=np.int32)
    if m < 2:
        return d1, c1, d2, c2
    if m >= 64:
        chunks = [np.arange(r, m, 4, dtype=np.int32) for r in range(4)]
        with ThreadPoolExecutor(max_workers=4) as ex:
            list(
                ex.map(
                    lambda ch: compute_h0_peer_top2_chunk_numba(
                        ch,
                        group_pt_indices,
                        pt_raw,
                        pt_mask,
                        pt_coins,
                        n_groups,
                        d1,
                        c1,
                        d2,
                        c2,
                    ),
                    chunks,
                )
            )
    else:
        a_all = np.arange(m, dtype=np.int32)
        compute_h0_peer_top2_chunk_numba(
            a_all,
            group_pt_indices,
            pt_raw,
            pt_mask,
            pt_coins,
            n_groups,
            d1,
            c1,
            d2,
            c2,
        )
    return d1, c1, d2, c2


def compute_v4_thresholds_for_group(
    store: MarketStore,
    items: Sequence[V4PointItem],
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_has_spot: np.ndarray,
    pt_coins: np.ndarray,
    pt_avail_post: np.ndarray,
    pt_bases: Sequence[BaseParams],
    group_rising_indices: np.ndarray,
    *,
    has_spot: bool,
    version_epoch: int,
    post_cache: V4PostCache | None = None,
) -> list[V4AgeThresholdRow]:
    """Compute Section 5 age-dependent T75 & T50 rows for spot or no-spot group."""
    n_groups = 7 if has_spot else 6
    cache = (
        post_cache if post_cache is not None else V4PostCache(store, max_entries=4096)
    )
    rows: list[V4AgeThresholdRow] = []
    prev_t75: float | None = None
    prev_t50: float | None = None

    for age_h, age_b in zip(V4_AGE_HOURS, V4_AGE_BARS):
        if age_b == 0:
            elig_list = [int(i) for i in group_rising_indices.tolist()]
            n_coins = len({int(pt_coins[i]) for i in elig_list})
            n_cycles = len({items[i].ledger_group_id for i in elig_list})
            if n_coins < V4_MIN_COINS_H0:
                rows.append(
                    V4AgeThresholdRow(
                        age_hours=age_h,
                        age_bars=age_b,
                        n_coins=n_coins,
                        n_cycles=n_cycles,
                        n_points=len(elig_list),
                        t75=None,
                        t50=None,
                        carried_forward=False,
                    )
                )
                continue
            elig_arr = np.array(elig_list, dtype=np.int32)
            d1, _, _, _ = compute_h0_peer_top2_for_group(
                elig_arr, pt_raw, pt_mask, pt_coins, n_groups
            )
            t75, t50, n_cyc_used = _aggregate_cycle_medians_percentiles(
                elig_list, d1.tolist(), items
            )
            prev_t75, prev_t50 = t75, t50
            rows.append(
                V4AgeThresholdRow(
                    age_hours=age_h,
                    age_bars=age_b,
                    n_coins=n_coins,
                    n_cycles=n_cyc_used,
                    n_points=len(elig_list),
                    t75=t75,
                    t50=t50,
                    carried_forward=False,
                )
            )
            continue

        # H > 0: only points STILL in PHASE_RISING after age_b bars (with valid q_post)
        elig_list = []
        q_ledgers: dict[int, tuple[np.ndarray, np.ndarray]] = {}
        for i in group_rising_indices.tolist():
            it = items[i]
            if int(pt_avail_post[i]) < age_b:
                continue
            if it.phase_at_post_len(age_b) != V4_PHASE_RISING:
                continue
            f_raw, f_mask = cache.get_full_ledger(
                i,
                it,
                pt_raw[i],
                pt_mask[i],
                pt_bases[i],
                max_post_bars=age_b,
                version_epoch=version_epoch,
            )
            if f_raw.shape[0] < V4_WINDOW_BARS + age_b:
                continue
            if check_q_post_completeness(f_mask[V4_WINDOW_BARS:]):
                continue
            elig_list.append(int(i))
            q_ledgers[int(i)] = (f_raw, f_mask)

        n_coins = len({int(pt_coins[i]) for i in elig_list})
        n_cycles = len({items[i].ledger_group_id for i in elig_list})
        if prev_t75 is None or n_coins < V4_MIN_COINS_AGE:
            rows.append(
                V4AgeThresholdRow(
                    age_hours=age_h,
                    age_bars=age_b,
                    n_coins=n_coins,
                    n_cycles=n_cycles,
                    n_points=len(elig_list),
                    t75=prev_t75,
                    t50=prev_t50,
                    carried_forward=prev_t75 is not None,
                )
            )
            continue

        hi_l_max = max(6, 2 * age_b)
        lo_req = max(1, (age_b + 1) // 2)
        n_feat = N_FEATURES_ALL if has_spot else N_FEATURES_NO_SPOT
        m_elig = len(elig_list)
        len_q = V4_WINDOW_BARS + age_b
        max_r_len = V4_WINDOW_BARS + hi_l_max

        # Pack all eligible queries & peer continuations into contiguous arrays
        q_raw_all = np.empty((m_elig, len_q, N_FEATURES_ALL), dtype=np.float32)
        q_mask_all = np.empty((m_elig, len_q), dtype=np.uint32)
        r_raw_all = np.zeros((m_elig, max_r_len, N_FEATURES_ALL), dtype=np.float32)
        r_mask_all = np.zeros((m_elig, max_r_len), dtype=np.uint32)
        r_lens = np.empty(m_elig, dtype=np.int32)
        elig_coins = np.empty(m_elig, dtype=np.int32)

        for k_e, p_idx in enumerate(elig_list):
            qr, qm = q_ledgers[p_idx]
            q_raw_all[k_e] = qr[:len_q]
            q_mask_all[k_e] = qm[:len_q]
            elig_coins[k_e] = int(pt_coins[p_idx])
            r_it = items[p_idx]
            rr, rm = cache.get_full_ledger(
                p_idx,
                r_it,
                pt_raw[p_idx],
                pt_mask[p_idx],
                pt_bases[p_idx],
                max_post_bars=hi_l_max,
                version_epoch=version_epoch,
            )
            rl = min(max_r_len, rr.shape[0])
            r_raw_all[k_e, :rl] = rr[:rl]
            r_mask_all[k_e, :rl] = rm[:rl]
            r_lens[k_e] = rl

        # 1 bucket if span <= 24, 2 halves if <= 64, else 4 tight buckets
        if hi_l_max - lo_req <= 24 or age_b < lo_req:
            b_lo = np.array([lo_req], dtype=np.int32)
            b_hi = np.array([hi_l_max], dtype=np.int32)
        elif hi_l_max - lo_req <= 64:
            b_lo = np.array([lo_req, age_b + 1], dtype=np.int32)
            b_hi = np.array([age_b, hi_l_max], dtype=np.int32)
        else:
            m_lo = max(lo_req, (lo_req + age_b) // 2)
            m_hi = min(hi_l_max, (age_b + 1 + hi_l_max) // 2)
            raw_b = [
                (m_lo, age_b),
                (age_b + 1, m_hi),
                (lo_req, m_lo - 1),
                (m_hi + 1, hi_l_max),
            ]
            kept_b = [(a, b) for a, b in raw_b if a <= b]
            b_lo = np.array([a for a, _ in kept_b], dtype=np.int32)
            b_hi = np.array([b for _, b in kept_b], dtype=np.int32)

        nb = int(b_lo.shape[0])
        u_r_all = np.zeros((m_elig, nb, len_q, n_feat), dtype=np.float32)
        l_r_all = np.zeros((m_elig, nb, len_q, n_feat), dtype=np.float32)
        ev_r_all = np.zeros((m_elig, nb, len_q, n_feat), dtype=np.uint8)

        n_threads = 4 if m_elig >= 32 else 1
        step_p = (m_elig + n_threads - 1) // n_threads
        p_ranges = [
            (t * step_p, min(m_elig, (t + 1) * step_p))
            for t in range(n_threads)
            if t * step_p < m_elig
        ]
        if n_threads > 1:
            env_tasks = [
                (
                    a0,
                    a1,
                    r_raw_all,
                    r_mask_all,
                    r_lens,
                    age_b,
                    b_lo,
                    b_hi,
                    n_feat,
                    u_r_all,
                    l_r_all,
                    ev_r_all,
                )
                for a0, a1 in p_ranges
            ]
            with ThreadPoolExecutor(max_workers=n_threads) as ex:
                list(
                    ex.map(
                        lambda t: build_peer_rev_full_envs_chunk_numba(*t), env_tasks
                    )
                )
        else:
            build_peer_rev_full_envs_chunk_numba(
                0,
                m_elig,
                r_raw_all,
                r_mask_all,
                r_lens,
                age_b,
                b_lo,
                b_hi,
                n_feat,
                u_r_all,
                l_r_all,
                ev_r_all,
            )

        out_dists = np.full(m_elig, np.float32(np.inf), dtype=np.float32)
        q_chunks = [
            np.arange(r, m_elig, n_threads, dtype=np.int32)
            for r in range(n_threads)
            if r < m_elig
        ]
        if n_threads > 1:
            q_tasks = [
                (
                    q_ch,
                    q_raw_all,
                    q_mask_all,
                    r_raw_all,
                    r_mask_all,
                    r_lens,
                    elig_coins,
                    b_lo,
                    b_hi,
                    u_r_all,
                    l_r_all,
                    ev_r_all,
                    n_groups,
                    out_dists,
                )
                for q_ch in q_chunks
            ]
            with ThreadPoolExecutor(max_workers=n_threads) as ex:
                list(
                    ex.map(lambda t: compute_v4_age_min_dists_chunk_numba(*t), q_tasks)
                )
        else:
            compute_v4_age_min_dists_chunk_numba(
                q_chunks[0],
                q_raw_all,
                q_mask_all,
                r_raw_all,
                r_mask_all,
                r_lens,
                elig_coins,
                b_lo,
                b_hi,
                u_r_all,
                l_r_all,
                ev_r_all,
                n_groups,
                out_dists,
            )

        min_dists = [float(x) for x in out_dists.tolist()]
        del q_raw_all, q_mask_all, r_raw_all, r_mask_all, u_r_all, l_r_all, ev_r_all
        gc.collect()

        t75, t50, n_cyc_used = _aggregate_cycle_medians_percentiles(
            elig_list, min_dists, items
        )
        if t75 is None or t50 is None:
            t75, t50 = prev_t75, prev_t50
            cf = True
        else:
            prev_t75, prev_t50 = t75, t50
            cf = False
        rows.append(
            V4AgeThresholdRow(
                age_hours=age_h,
                age_bars=age_b,
                n_coins=n_coins,
                n_cycles=n_cyc_used,
                n_points=len(elig_list),
                t75=t75,
                t50=t50,
                carried_forward=cf,
            )
        )
        log.info(
            "v4_threshold_age_done",
            has_spot=has_spot,
            age_hours=age_h,
            n_coins=n_coins,
            n_cycles=n_cyc_used,
            n_points=len(elig_list),
            t75=round(t75, 5) if t75 is not None else None,
            t50=round(t50, 5) if t50 is not None else None,
            carried_forward=cf,
        )

    return rows


@dataclass
class V4LibrarySnapshot:
    version_bj: str
    version_epoch: int
    items: list[V4PointItem]
    pt_raw: np.ndarray  # (N, 289, 28) float32 (mmap-backed on disk)
    pt_mask: np.ndarray  # (N, 289) uint32 (mmap-backed on disk)
    pt_has_spot: np.ndarray  # (N,) uint8
    pt_coins: np.ndarray  # (N,) int32
    pt_cls: np.ndarray  # (N,) int32
    pt_kinds: np.ndarray  # (N,) int32
    pt_cycle_ids: np.ndarray  # (N,) int64 (ledger_group_id)
    pt_avail_post: np.ndarray  # (N,) int32 (post_end_bar - point_bar)
    pt_bases: list[BaseParams]
    pt_norm6: np.ndarray  # (N,) float32 M_6(R; 0)
    pt_norm7: np.ndarray  # (N,) float32 M_7(R; 0)
    pt_in_buy_pool: np.ndarray  # (N,) uint8 (1 iff passes causal 24h rise test & != nm)
    good_rising_indices: np.ndarray  # (N_gr_buy,) int32 (good_rising in buy pool)
    other_indices: np.ndarray  # (N_oth_buy,) int32 (top/falling/failed in buy pool)
    buy_indices: np.ndarray  # (N_buy,) int32 (all points in buy pool)
    bad_indices: np.ndarray  # (N_bad,) int32 (ALL failed + never_moved for Sec 5)
    thresholds: V4ThresholdCurve
    build_drops: dict[str, dict[str, int]]
    snapshot_dir: Path | None = None

    @classmethod
    def build(
        cls,
        version_bj: str,
        version_epoch: int,
        catalog: V4LedgerCatalog,
        store: MarketStore,
        *,
        compute_thresholds: bool = True,
        apply_rise_test: bool = True,
    ) -> V4LibrarySnapshot:
        """Build an in-memory v4 snapshot (used by tests & self-checks)."""
        cat_drops: dict[str, Counter[str]] = {
            "0": Counter(),
            "1": Counter(),
            "2": Counter(),
        }
        _, raw_pts = catalog.points_as_of(version_epoch, store, drop_counter=cat_drops)
        win_drops: dict[str, Counter[str]] = {
            "0": Counter(),
            "1": Counter(),
            "2": Counter(),
        }
        valid_pts: list[V4PointItem] = []
        raw_list: list[np.ndarray] = []
        mask_list: list[np.ndarray] = []
        hspot_list: list[int] = []
        bases_list: list[BaseParams] = []
        norm6_list: list[float] = []
        norm7_list: list[float] = []
        buy_flag_list: list[int] = []

        for pt in raw_pts:
            w, reason = extract_window_289_checked(
                store,
                pt.coin_idx,
                pt.point_bar,
                decision_time=pt.point_epoch + DECISION_DELAY_SEC,
                allow_zero_spot_fallback=True,
            )
            if w is None:
                win_drops[str(pt.cls)][reason] += 1
                continue
            valid_pts.append(pt)
            raw_list.append(w.features)
            mask_list.append(w.valid_mask)
            hspot_list.append(1 if w.has_spot else 0)
            bases_list.append(w.base)
            norm6_list.append(
                float(window_movement_norm_v4_numba(w.features, w.valid_mask, 6))
            )
            norm7_list.append(
                float(window_movement_norm_v4_numba(w.features, w.valid_mask, 7))
                if w.has_spot
                else norm6_list[-1]
            )
            if pt.point_kind == V4_PT_NEVER_MOVED:
                buy_flag_list.append(0)
            elif not apply_rise_test:
                buy_flag_list.append(1)
            else:
                ok_rise, _ = check_v4_rise_test(store, pt.coin_idx, pt.point_bar)
                buy_flag_list.append(1 if ok_rise else 0)

        n_pts = len(valid_pts)
        for i, pt in enumerate(valid_pts):
            pt.point_id = i
        if n_pts > 0:
            pt_raw = np.stack(raw_list, axis=0).astype(np.float32, copy=False)
            pt_mask = np.stack(mask_list, axis=0).astype(np.uint32, copy=False)
        else:
            pt_raw = np.empty((0, V4_WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
            pt_mask = np.empty((0, V4_WINDOW_BARS), dtype=np.uint32)

        pt_has_spot = np.array(hspot_list, dtype=np.uint8)
        pt_coins = np.array([p.coin_idx for p in valid_pts], dtype=np.int32)
        pt_cls = np.array([p.cls for p in valid_pts], dtype=np.int32)
        pt_kinds = np.array([p.point_kind for p in valid_pts], dtype=np.int32)
        pt_cycle_ids = np.array([p.ledger_group_id for p in valid_pts], dtype=np.int64)
        pt_avail_post = np.array(
            [max(0, p.post_end_bar - p.point_bar) for p in valid_pts], dtype=np.int32
        )
        pt_norm6 = np.array(norm6_list, dtype=np.float32)
        pt_norm7 = np.array(norm7_list, dtype=np.float32)
        pt_in_buy_pool = np.array(buy_flag_list, dtype=np.uint8)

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

        if compute_thresholds:
            post_cache = V4PostCache(store, max_entries=4096)
            spot_gr = good_rising_idx[pt_has_spot[good_rising_idx] == 1]
            nospot_gr = good_rising_idx[pt_has_spot[good_rising_idx] == 0]
            spot_rows = compute_v4_thresholds_for_group(
                store,
                valid_pts,
                pt_raw,
                pt_mask,
                pt_has_spot,
                pt_coins,
                pt_avail_post,
                bases_list,
                spot_gr,
                has_spot=True,
                version_epoch=version_epoch,
                post_cache=post_cache,
            )
            nospot_rows = compute_v4_thresholds_for_group(
                store,
                valid_pts,
                pt_raw,
                pt_mask,
                pt_has_spot,
                pt_coins,
                pt_avail_post,
                bases_list,
                nospot_gr,
                has_spot=False,
                version_epoch=version_epoch,
                post_cache=post_cache,
            )
            thresholds = V4ThresholdCurve(spot_rows=spot_rows, nospot_rows=nospot_rows)
        else:
            empty_rows = [
                V4AgeThresholdRow(h, b, 0, 0, 0, None, None)
                for h, b in zip(V4_AGE_HOURS, V4_AGE_BARS)
            ]
            thresholds = V4ThresholdCurve(
                spot_rows=list(empty_rows), nospot_rows=list(empty_rows)
            )

        merged_drops = {
            k: {**dict(cat_drops[k]), **dict(win_drops[k])} for k in ("0", "1", "2")
        }
        return cls(
            version_bj=version_bj,
            version_epoch=version_epoch,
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
            thresholds=thresholds,
            build_drops=merged_drops,
        )

    @classmethod
    def build_streaming_to_disk(
        cls,
        version_bj: str,
        version_epoch: int,
        catalog: V4LedgerCatalog,
        store: MarketStore,
        library_root: Path,
    ) -> Path:
        """Stream v4 comparison points straight to disk-backed mmap files (low RAM)."""
        library_root = Path(library_root)
        library_root.mkdir(parents=True, exist_ok=True)
        stage_dir = library_root / f".staging_v4_{version_bj}_{os.getpid()}"
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir(parents=True, exist_ok=True)

        cat_drops: dict[str, Counter[str]] = {
            "0": Counter(),
            "1": Counter(),
            "2": Counter(),
        }
        _, raw_pts = catalog.points_as_of(version_epoch, store, drop_counter=cat_drops)
        max_n = len(raw_pts)

        mm_raw = np.lib.format.open_memmap(
            stage_dir / "pt_raw.npy",
            mode="w+",
            dtype=np.float32,
            shape=(max_n, V4_WINDOW_BARS, N_FEATURES_ALL),
        )
        mm_mask = np.lib.format.open_memmap(
            stage_dir / "pt_mask.npy",
            mode="w+",
            dtype=np.uint32,
            shape=(max_n, V4_WINDOW_BARS),
        )
        mm_hspot = np.lib.format.open_memmap(
            stage_dir / "pt_has_spot.npy", mode="w+", dtype=np.uint8, shape=(max_n,)
        )
        mm_cls = np.lib.format.open_memmap(
            stage_dir / "pt_cls.npy", mode="w+", dtype=np.int32, shape=(max_n,)
        )
        mm_kinds = np.lib.format.open_memmap(
            stage_dir / "pt_kinds.npy", mode="w+", dtype=np.int32, shape=(max_n,)
        )
        mm_bases = np.lib.format.open_memmap(
            stage_dir / "pt_bases.npy", mode="w+", dtype=np.float64, shape=(max_n, 14)
        )
        mm_norm6 = np.lib.format.open_memmap(
            stage_dir / "pt_norm6.npy", mode="w+", dtype=np.float32, shape=(max_n,)
        )
        mm_norm7 = np.lib.format.open_memmap(
            stage_dir / "pt_norm7.npy", mode="w+", dtype=np.float32, shape=(max_n,)
        )
        mm_buy = np.lib.format.open_memmap(
            stage_dir / "pt_in_buy_pool.npy", mode="w+", dtype=np.uint8, shape=(max_n,)
        )

        valid_pts: list[V4PointItem] = []
        bases_list: list[BaseParams] = []
        written = 0
        for pt in raw_pts:
            w, _ = extract_window_289_checked(
                store,
                pt.coin_idx,
                pt.point_bar,
                decision_time=pt.point_epoch + DECISION_DELAY_SEC,
                allow_zero_spot_fallback=True,
            )
            if w is None:
                continue
            pt.point_id = written
            mm_raw[written] = w.features
            mm_mask[written] = w.valid_mask
            mm_hspot[written] = np.uint8(1 if w.has_spot else 0)
            mm_cls[written] = np.int32(pt.cls)
            mm_kinds[written] = np.int32(pt.point_kind)
            mm_bases[written] = w.base.to_array()
            n6 = window_movement_norm_v4_numba(w.features, w.valid_mask, 6)
            mm_norm6[written] = n6
            mm_norm7[written] = (
                window_movement_norm_v4_numba(w.features, w.valid_mask, 7)
                if w.has_spot
                else n6
            )
            if pt.point_kind == V4_PT_NEVER_MOVED:
                mm_buy[written] = np.uint8(0)
            else:
                ok_rise, _ = check_v4_rise_test(store, pt.coin_idx, pt.point_bar)
                mm_buy[written] = np.uint8(1 if ok_rise else 0)
            valid_pts.append(pt)
            bases_list.append(w.base)
            written += 1

        for mm in (
            mm_raw,
            mm_mask,
            mm_hspot,
            mm_cls,
            mm_kinds,
            mm_bases,
            mm_norm6,
            mm_norm7,
            mm_buy,
        ):
            mm.flush()
        del (
            mm_raw,
            mm_mask,
            mm_hspot,
            mm_cls,
            mm_kinds,
            mm_bases,
            mm_norm6,
            mm_norm7,
            mm_buy,
        )

        if written < max_n:
            for fname in V4_BIG_ARRAY_FILES:
                _shrink_memmap_file(stage_dir / fname, written)

        ro_raw = np.load(stage_dir / "pt_raw.npy", mmap_mode="r")
        ro_mask = np.load(stage_dir / "pt_mask.npy", mmap_mode="r")
        ro_hspot = np.load(stage_dir / "pt_has_spot.npy", mmap_mode="r")
        ro_kinds = np.load(stage_dir / "pt_kinds.npy", mmap_mode="r")
        ro_buy = np.load(stage_dir / "pt_in_buy_pool.npy", mmap_mode="r")
        pt_coins = np.array([p.coin_idx for p in valid_pts], dtype=np.int32)
        pt_avail_post = np.array(
            [max(0, p.post_end_bar - p.point_bar) for p in valid_pts], dtype=np.int32
        )
        good_rising_idx = np.flatnonzero(
            (ro_kinds == V4_PT_GOOD_RISING) & (ro_buy == 1)
        ).astype(np.int32)
        spot_gr = good_rising_idx[ro_hspot[good_rising_idx] == 1]
        nospot_gr = good_rising_idx[ro_hspot[good_rising_idx] == 0]

        post_cache = V4PostCache(store, max_entries=4096)
        thresholds = V4ThresholdCurve(
            spot_rows=compute_v4_thresholds_for_group(
                store,
                valid_pts,
                ro_raw,
                ro_mask,
                ro_hspot,
                pt_coins,
                pt_avail_post,
                bases_list,
                spot_gr,
                has_spot=True,
                version_epoch=version_epoch,
                post_cache=post_cache,
            ),
            nospot_rows=compute_v4_thresholds_for_group(
                store,
                valid_pts,
                ro_raw,
                ro_mask,
                ro_hspot,
                pt_coins,
                pt_avail_post,
                bases_list,
                nospot_gr,
                has_spot=False,
                version_epoch=version_epoch,
                post_cache=post_cache,
            ),
        )
        del ro_raw, ro_mask, ro_hspot, ro_kinds

        _atomic_write_json(stage_dir / "items.json", [pt.to_dict() for pt in valid_pts])
        manifest = {
            "created_by": MANIFEST_CREATOR,
            "format": "v4_ledgers_v1",
            "rule_version": LIBRARY_RULE_VERSION,
            "version_bj": version_bj,
            "version_epoch": int(version_epoch),
            "n_points": written,
            "n_good_rising": int(len(good_rising_idx)),
            "thresholds": thresholds.to_dict(),
            "built_at": datetime.now(tz=UTC).isoformat(),
            "files": [*V4_BIG_ARRAY_FILES, "items.json", "manifest.json"],
        }
        _atomic_write_json(stage_dir / "manifest.json", manifest)

        final_dir = _unique_version_dir(library_root, version_bj)
        os.replace(stage_dir, final_dir)
        _atomic_write_json(
            library_root / "current.json",
            {
                "version_bj": version_bj,
                "version_epoch": int(version_epoch),
                "dir": final_dir.name,
            },
        )
        gc.collect()
        return final_dir

    def save_immutable(self, library_root: Path) -> Path:
        """Persist in-memory v4 snapshot atomically to disk."""
        library_root = Path(library_root)
        library_root.mkdir(parents=True, exist_ok=True)
        stage_dir = library_root / f".staging_v4_{self.version_bj}_{os.getpid()}"
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir(parents=True, exist_ok=True)

        _atomic_save_npy(stage_dir / "pt_raw.npy", self.pt_raw)
        _atomic_save_npy(stage_dir / "pt_mask.npy", self.pt_mask)
        _atomic_save_npy(stage_dir / "pt_has_spot.npy", self.pt_has_spot)
        _atomic_save_npy(stage_dir / "pt_cls.npy", self.pt_cls)
        _atomic_save_npy(stage_dir / "pt_kinds.npy", self.pt_kinds)
        bases_arr = (
            np.vstack([b.to_array() for b in self.pt_bases]).astype(np.float64)
            if self.pt_bases
            else np.empty((0, 14), dtype=np.float64)
        )
        _atomic_save_npy(stage_dir / "pt_bases.npy", bases_arr)
        _atomic_save_npy(stage_dir / "pt_norm6.npy", self.pt_norm6)
        _atomic_save_npy(stage_dir / "pt_norm7.npy", self.pt_norm7)
        _atomic_save_npy(stage_dir / "pt_in_buy_pool.npy", self.pt_in_buy_pool)

        _atomic_write_json(
            stage_dir / "items.json", [pt.to_dict() for pt in self.items]
        )
        manifest = {
            "created_by": MANIFEST_CREATOR,
            "format": "v4_ledgers_v1",
            "rule_version": LIBRARY_RULE_VERSION,
            "version_bj": self.version_bj,
            "version_epoch": int(self.version_epoch),
            "n_points": len(self.items),
            "n_good_rising": int(len(self.good_rising_indices)),
            "thresholds": self.thresholds.to_dict(),
            "built_at": datetime.now(tz=UTC).isoformat(),
            "files": [*V4_BIG_ARRAY_FILES, "items.json", "manifest.json"],
        }
        _atomic_write_json(stage_dir / "manifest.json", manifest)

        final_dir = _unique_version_dir(library_root, self.version_bj)
        os.replace(stage_dir, final_dir)
        _atomic_write_json(
            library_root / "current.json",
            {
                "version_bj": self.version_bj,
                "version_epoch": int(self.version_epoch),
                "dir": final_dir.name,
            },
        )
        self.snapshot_dir = final_dir
        return final_dir

    @classmethod
    def load_mmap(
        cls,
        version_dir: Path,
        store_sym_to_idx: Mapping[str, int],
        store_t0_epoch: int,
    ) -> V4LibrarySnapshot:
        """Load an immutable v4 library snapshot via read-only mmap."""
        version_dir = Path(version_dir)
        manifest = json.loads((version_dir / "manifest.json").read_text("utf-8"))
        found_rule = manifest.get("rule_version")
        if found_rule != LIBRARY_RULE_VERSION:
            raise ValueError(
                f"Incompatible v4 library rule_version: found={found_rule!r}, "
                f"required={LIBRARY_RULE_VERSION}"
            )
        raw_items = json.loads((version_dir / "items.json").read_text("utf-8"))
        items = [V4PointItem.from_dict(d) for d in raw_items]

        pt_coins = np.empty(len(items), dtype=np.int32)
        pt_cycle_ids = np.empty(len(items), dtype=np.int64)
        pt_avail_post = np.empty(len(items), dtype=np.int32)
        for i, item in enumerate(items):
            cidx = store_sym_to_idx.get(item.symbol, -1)
            item.coin_idx = cidx
            item.point_bar = (item.point_epoch - int(store_t0_epoch)) // BAR_SEC
            item.post_end_bar = (item.post_end_epoch - int(store_t0_epoch)) // BAR_SEC
            pt_coins[i] = cidx
            pt_cycle_ids[i] = item.ledger_group_id
            pt_avail_post[i] = max(0, item.post_end_bar - item.point_bar)

        pt_raw = np.load(version_dir / "pt_raw.npy", mmap_mode="r")
        pt_mask = np.load(version_dir / "pt_mask.npy", mmap_mode="r")
        pt_has_spot = np.load(version_dir / "pt_has_spot.npy", mmap_mode="r")
        pt_cls = np.load(version_dir / "pt_cls.npy", mmap_mode="r")
        pt_kinds = np.load(version_dir / "pt_kinds.npy", mmap_mode="r")
        bases_arr = np.load(version_dir / "pt_bases.npy")
        pt_bases = [BaseParams.from_array(bases_arr[i]) for i in range(len(items))]
        pt_norm6 = np.load(version_dir / "pt_norm6.npy", mmap_mode="r")
        pt_norm7 = np.load(version_dir / "pt_norm7.npy", mmap_mode="r")
        pt_in_buy_pool = np.load(version_dir / "pt_in_buy_pool.npy", mmap_mode="r")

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

        return cls(
            version_bj=str(manifest["version_bj"]),
            version_epoch=int(manifest["version_epoch"]),
            items=items,
            pt_raw=pt_raw,
            pt_mask=pt_mask,
            pt_has_spot=pt_has_spot,
            pt_coins=pt_coins,
            pt_cls=pt_cls,
            pt_kinds=pt_kinds,
            pt_cycle_ids=pt_cycle_ids,
            pt_avail_post=pt_avail_post,
            pt_bases=pt_bases,
            pt_norm6=pt_norm6,
            pt_norm7=pt_norm7,
            pt_in_buy_pool=pt_in_buy_pool,
            good_rising_indices=good_rising_idx,
            other_indices=other_idx,
            buy_indices=buy_idx,
            bad_indices=bad_idx,
            thresholds=V4ThresholdCurve.from_dict(manifest["thresholds"]),
            build_drops={},
            snapshot_dir=version_dir,
        )

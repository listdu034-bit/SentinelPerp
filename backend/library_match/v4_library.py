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
    V4_WINDOW_BARS,
    BaseParams,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_289_checked,
)
from backend.library_match.v4_dist import (
    best_ledger_gap_v4_numba,
    compute_h0_peer_top2_numba,
    screen_pre_lb_v4_numba,
)
from backend.library_match.v4_refs import V4LedgerCatalog, V4PointItem

log = structlog.get_logger(__name__)

V4_BIG_ARRAY_FILES: tuple[str, ...] = (
    "pt_raw.npy",
    "pt_mask.npy",
    "pt_has_spot.npy",
    "pt_cls.npy",
    "pt_kinds.npy",
    "pt_bases.npy",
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
    return compute_h0_peer_top2_numba(
        group_pt_indices, pt_raw, pt_mask, pt_coins, n_groups
    )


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

        elig_arr = np.array(elig_list, dtype=np.int32)
        zero_excl = np.zeros(pt_raw.shape[0], dtype=np.uint8)
        hi_l_max = max(6, 2 * age_b)
        min_dists: list[float] = []

        for p_idx in elig_list:
            q_raw, q_mask = q_ledgers[p_idx]
            own_c = int(pt_coins[p_idx])
            surv_idx, surv_lb = screen_pre_lb_v4_numba(
                q_raw,
                q_mask,
                has_spot,
                own_c,
                elig_arr,
                pt_raw,
                pt_mask,
                pt_has_spot,
                pt_coins,
                pt_avail_post,
                zero_excl,
                np.float32(1e30),
            )
            denom = float(436 + 4 * age_b)
            best_d = np.float32(np.inf)
            for s_k in range(surv_idx.shape[0]):
                if np.isfinite(best_d):
                    cap_c = (float(best_d) * (1.0 + 1e-5) + 1e-5) ** 2 * denom
                    if float(surv_lb[s_k]) > cap_c:
                        break
                r_idx = int(surv_idx[s_k])
                r_it = items[r_idx]
                r_full_raw, r_full_mask = cache.get_full_ledger(
                    r_idx,
                    r_it,
                    pt_raw[r_idx],
                    pt_mask[r_idx],
                    pt_bases[r_idx],
                    max_post_bars=hi_l_max,
                    version_epoch=version_epoch,
                )
                d, seg_l = best_ledger_gap_v4_numba(
                    q_raw, q_mask, r_full_raw, r_full_mask, n_groups, best_d
                )
                if seg_l >= 1 and np.isfinite(d) and d < best_d:
                    best_d = d
            min_dists.append(float(best_d))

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
    good_rising_indices: np.ndarray  # (N_gr,) int32
    other_indices: np.ndarray  # (N_oth,) int32 (top, falling, failed, never_moved)
    bad_indices: np.ndarray  # (N_bad,) int32 (failed, never_moved)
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
    ) -> V4LibrarySnapshot:
        """Build an in-memory v4 snapshot (used by tests & self-checks)."""
        cat_drops: dict[str, Counter[str]] = {
            "0": Counter(),
            "1": Counter(),
            "2": Counter(),
        }
        _, raw_pts = catalog.points_as_of(
            version_epoch, store, drop_counter=cat_drops
        )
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

        good_rising_idx = np.flatnonzero(pt_kinds == V4_PT_GOOD_RISING).astype(np.int32)
        other_idx = np.flatnonzero(pt_kinds != V4_PT_GOOD_RISING).astype(np.int32)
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
            good_rising_indices=good_rising_idx,
            other_indices=other_idx,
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
        _, raw_pts = catalog.points_as_of(
            version_epoch, store, drop_counter=cat_drops
        )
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
            valid_pts.append(pt)
            bases_list.append(w.base)
            written += 1

        for mm in (mm_raw, mm_mask, mm_hspot, mm_cls, mm_kinds, mm_bases):
            mm.flush()
        del mm_raw, mm_mask, mm_hspot, mm_cls, mm_kinds, mm_bases

        if written < max_n:
            for fname in V4_BIG_ARRAY_FILES:
                _shrink_memmap_file(stage_dir / fname, written)

        ro_raw = np.load(stage_dir / "pt_raw.npy", mmap_mode="r")
        ro_mask = np.load(stage_dir / "pt_mask.npy", mmap_mode="r")
        ro_hspot = np.load(stage_dir / "pt_has_spot.npy", mmap_mode="r")
        ro_kinds = np.load(stage_dir / "pt_kinds.npy", mmap_mode="r")
        pt_coins = np.array([p.coin_idx for p in valid_pts], dtype=np.int32)
        pt_avail_post = np.array(
            [max(0, p.post_end_bar - p.point_bar) for p in valid_pts], dtype=np.int32
        )
        good_rising_idx = np.flatnonzero(ro_kinds == V4_PT_GOOD_RISING).astype(np.int32)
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

        _atomic_write_json(
            stage_dir / "items.json", [pt.to_dict() for pt in valid_pts]
        )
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

        good_rising_idx = np.flatnonzero(pt_kinds == V4_PT_GOOD_RISING).astype(np.int32)
        other_idx = np.flatnonzero(pt_kinds != V4_PT_GOOD_RISING).astype(np.int32)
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
            good_rising_indices=good_rising_idx,
            other_indices=other_idx,
            bad_indices=bad_idx,
            thresholds=V4ThresholdCurve.from_dict(manifest["thresholds"]),
            build_drops={},
            snapshot_dir=version_dir,
        )

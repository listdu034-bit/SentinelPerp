"""Immutable daily library snapshots, streaming mmap builder, and version pruning.

Review 1 fixes implemented:
  - Item 5 (Retention): keep big ``.npy`` arrays ONLY for the newest 2 versions
    plus any version currently in use (``current.json`` / ``in_use.json``);
    preserve ``manifest.json`` and ``items.json`` for ALL versions forever;
    only ever touch directories created by this service (``created_by == 'bn-picks'``).
  - Item 6 (Memory during build): write reference arrays straight into disk-backed
    mmap files via ``open_memmap`` ONE reference at a time so scanner + builder
    combined stay well under the 6 GB container memory limit.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import shutil
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    CLS_CONTINUE_RISE,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
)
from backend.library_match.dist import (
    compute_similarity_threshold,
    pair_distance_48h_numba,
    preweight_g7,
)
from backend.library_match.refs import ReferenceCatalog, ReferenceItem
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    WINDOW_BARS,
    BaseParams,
    TransformedWindow,
    extract_post_segment,
    extract_window_577_checked,
)

log = structlog.get_logger(__name__)

MANIFEST_CREATOR = "bn-picks"
BIG_ARRAY_FILES: tuple[str, ...] = (
    "ref_raw.npy",
    "ref_w7.npy",
    "ref_mask.npy",
    "ref_has_spot.npy",
    "ref_cls.npy",
    "ref_bases.npy",
)


def _atomic_save_npy(path: Path, arr: np.ndarray) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        np.save(f, arr)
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


def _atomic_write_json(path: Path, payload: Any) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


class TransformCache:
    """Caches ONLY historical reference windows & post-segments (never live bars)."""

    def __init__(self, store: MarketStore):
        self.store = store
        self._win: dict[
            tuple[int, int], tuple[TransformedWindow, np.ndarray] | None
        ] = {}
        self._post: dict[
            tuple[int, int, int, int], tuple[np.ndarray, np.ndarray, np.ndarray]
        ] = {}
        self._pair_d: dict[tuple[str, int, str, int, int], float] = {}

    def clear_windows(self) -> None:
        """Drop cached 577-bar windows before fork to keep RSS under 4 GB."""
        self._win.clear()

    def invalidate_bars(self, revised_bars: Iterable[tuple[str, int]]) -> int:
        """Drop any cached reference windows, posts, or pair distances affected."""
        dropped = 0
        rev_list = list(revised_bars)
        if not rev_list:
            return 0
        rev_by_sym: dict[str, list[int]] = {}
        for sym, ep in rev_list:
            rev_by_sym.setdefault(sym, []).append(int(ep))

        for key in list(self._win.keys()):
            cidx, bidx = key
            sym = self.store.symbols[cidx]
            eps = rev_by_sym.get(sym)
            if not eps:
                continue
            end_ep = self.store.idx_to_time(bidx)
            start_ep = end_ep - (WINDOW_BARS - 1) * BAR_SEC
            if any(start_ep <= ep <= end_ep for ep in eps):
                del self._win[key]
                dropped += 1

        for key in list(self._post.keys()):
            cidx, ref_bidx, e_bar, _ = key
            sym = self.store.symbols[cidx]
            eps = rev_by_sym.get(sym)
            if not eps:
                continue
            lo_ep = self.store.idx_to_time(max(0, ref_bidx - (WINDOW_BARS - 1)))
            hi_ep = self.store.idx_to_time(e_bar)
            if any(lo_ep <= ep <= hi_ep for ep in eps):
                del self._post[key]
                dropped += 1

        for key in list(self._pair_d.keys()):
            sym_a, ep_a, sym_b, ep_b, _ = key
            hit_a = any(
                ep_a - (WINDOW_BARS - 1) * BAR_SEC <= ep <= ep_a
                for ep in rev_by_sym.get(sym_a, ())
            )
            hit_b = any(
                ep_b - (WINDOW_BARS - 1) * BAR_SEC <= ep <= ep_b
                for ep in rev_by_sym.get(sym_b, ())
            )
            if hit_a or hit_b:
                del self._pair_d[key]
                dropped += 1
        return dropped

    def get_window(
        self, coin_idx: int, bar_idx: int
    ) -> tuple[TransformedWindow, np.ndarray] | None:
        key = (coin_idx, bar_idx)
        if key not in self._win:
            ep = self.store.idx_to_time(bar_idx)
            w, _ = extract_window_577_checked(
                self.store,
                coin_idx,
                bar_idx,
                decision_time=ep + DECISION_DELAY_SEC,
                allow_zero_spot_fallback=True,
            )
            self._win[key] = None if w is None else (w, preweight_g7(w.features))
        return self._win[key]

    def get_post(
        self,
        ref: ReferenceItem,
        base: BaseParams,
        version_epoch: int | None = None,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray] | None:
        """Extract reference continuation strictly bounded by version_epoch."""
        if ref.post_end_epoch is None:
            return None
        s_bar = ref.bar_idx + 1
        cap_ep = ref.post_end_epoch
        if version_epoch is not None:
            max_bar_ep = ((version_epoch - DECISION_DELAY_SEC) // BAR_SEC) * BAR_SEC
            if max_bar_ep < cap_ep:
                cap_ep = max_bar_ep
        e_bar = min(self.store.time_to_idx(cap_ep), self.store.n_bars - 1)
        if e_bar < s_bar:
            return None
        dt_end = self.store.idx_to_time(e_bar) + DECISION_DELAY_SEC
        if version_epoch is not None and dt_end > version_epoch:
            dt_end = version_epoch
        key = (ref.coin_idx, ref.bar_idx, e_bar, dt_end)
        if key not in self._post:
            raw, mask = extract_post_segment(
                self.store, ref.coin_idx, s_bar, e_bar, base, decision_time=dt_end
            )
            w7 = preweight_g7(raw)
            self._post[key] = (raw, w7, mask)
        return self._post[key]


def _compute_group_threshold(
    items: list[ReferenceItem],
    ref_raw: np.ndarray,
    ref_w7: np.ndarray,
    ref_mask: np.ndarray,
    ref_coins: np.ndarray,
    sub_idx: np.ndarray,
    n_groups: int,
    pair_cache: dict[tuple[str, int, str, int, int], float] | None = None,
) -> tuple[float | None, int]:
    if len(sub_idx) == 0:
        return None, 0
    sub_coins = ref_coins[sub_idx]
    n_unique = int(len(np.unique(sub_coins)))
    if n_unique < 10:
        return None, n_unique

    m_cnt = len(sub_idx)
    mat = np.full((m_cnt, m_cnt), np.float32(np.inf), dtype=np.float32)
    for a in range(m_cnt):
        ia = int(sub_idx[a])
        it_a = items[ia]
        ca = int(sub_coins[a])
        for b in range(a + 1, m_cnt):
            cb = int(sub_coins[b])
            if ca == cb:
                continue
            ib = int(sub_idx[b])
            it_b = items[ib]
            d: float | None = None
            key: tuple[str, int, str, int, int] | None = None
            if pair_cache is not None:
                ka = (it_a.symbol, it_a.epoch)
                kb = (it_b.symbol, it_b.epoch)
                key = (
                    (ka[0], ka[1], kb[0], kb[1], n_groups)
                    if ka < kb
                    else (kb[0], kb[1], ka[0], ka[1], n_groups)
                )
                d = pair_cache.get(key)
            if d is None:
                d = float(
                    pair_distance_48h_numba(
                        ref_raw[ia],
                        ref_w7[ia],
                        ref_mask[ia],
                        ref_raw[ib],
                        ref_w7[ib],
                        ref_mask[ib],
                        n_groups,
                    )
                )
                if pair_cache is not None and key is not None:
                    pair_cache[key] = d
            mat[a, b] = np.float32(d)
            mat[b, a] = np.float32(d)

    return compute_similarity_threshold(mat, sub_coins), n_unique


def _shrink_memmap_file(path: Path, n_valid: int, chunk: int = 256) -> None:
    """Stream-copy first ``n_valid`` rows into a trimmed .npy file (low RAM)."""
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


@dataclass
class LibrarySnapshot:
    version_bj: str
    version_epoch: int
    items: list[ReferenceItem]
    ref_raw: np.ndarray  # (N, 577, 28) float32 (mmap-backed in live service)
    ref_w7: np.ndarray  # (N, 577, 28) float32 (mmap-backed in live service)
    ref_mask: np.ndarray  # (N, 577) uint32 (mmap-backed in live service)
    ref_has_spot: np.ndarray  # (N,) uint8
    ref_coins: np.ndarray  # (N,) int32
    ref_cls: np.ndarray  # (N,) int32
    rise_indices: np.ndarray  # (N_rise,) int32
    non_rise_indices: np.ndarray  # (N_non,) int32
    ref_bases: list[BaseParams]
    thresh_spot: float | None
    thresh_nospot: float | None
    n_rise_spot_coins: int
    n_rise_nospot_coins: int
    snapshot_dir: Path | None = None

    @classmethod
    def build(
        cls,
        version_bj: str,
        version_epoch: int,
        catalog: ReferenceCatalog,
        tcache: TransformCache,
    ) -> LibrarySnapshot:
        """Build an in-memory snapshot (used by small tests/fixtures)."""
        raw_items = catalog.as_of(version_epoch)
        valid_items: list[ReferenceItem] = []
        wins: list[tuple[TransformedWindow, np.ndarray]] = []
        for item in raw_items:
            res = tcache.get_window(item.coin_idx, item.bar_idx)
            if res is None:
                continue
            valid_items.append(item)
            wins.append(res)

        n_refs = len(valid_items)
        ref_raw = np.empty((n_refs, WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
        ref_w7 = np.empty((n_refs, WINDOW_BARS, N_FEATURES_ALL), dtype=np.float32)
        ref_mask = np.empty((n_refs, WINDOW_BARS), dtype=np.uint32)
        ref_has_spot = np.empty(n_refs, dtype=np.uint8)
        ref_coins = np.empty(n_refs, dtype=np.int32)
        ref_cls = np.empty(n_refs, dtype=np.int32)
        ref_bases: list[BaseParams] = []

        for i, (item, (w, w7)) in enumerate(zip(valid_items, wins)):
            ref_raw[i] = w.features
            ref_w7[i] = w7
            ref_mask[i] = w.valid_mask
            ref_has_spot[i] = np.uint8(1 if w.has_spot else 0)
            ref_coins[i] = item.coin_idx
            ref_cls[i] = item.cls
            ref_bases.append(w.base)

        rise_indices = np.flatnonzero(ref_cls == CLS_CONTINUE_RISE).astype(np.int32)
        non_rise_indices = np.flatnonzero(ref_cls != CLS_CONTINUE_RISE).astype(np.int32)

        thresh_spot, n_spot_coins = _compute_group_threshold(
            valid_items,
            ref_raw,
            ref_w7,
            ref_mask,
            ref_coins,
            np.flatnonzero((ref_cls == CLS_CONTINUE_RISE) & (ref_has_spot == 1)),
            7,
            tcache._pair_d,
        )
        thresh_nospot, n_nospot_coins = _compute_group_threshold(
            valid_items,
            ref_raw,
            ref_w7,
            ref_mask,
            ref_coins,
            np.flatnonzero((ref_cls == CLS_CONTINUE_RISE) & (ref_has_spot == 0)),
            6,
            tcache._pair_d,
        )

        tcache.clear_windows()
        return cls(
            version_bj=version_bj,
            version_epoch=version_epoch,
            items=valid_items,
            ref_raw=ref_raw,
            ref_w7=ref_w7,
            ref_mask=ref_mask,
            ref_has_spot=ref_has_spot,
            ref_coins=ref_coins,
            ref_cls=ref_cls,
            rise_indices=rise_indices,
            non_rise_indices=non_rise_indices,
            ref_bases=ref_bases,
            thresh_spot=thresh_spot,
            thresh_nospot=thresh_nospot,
            n_rise_spot_coins=n_spot_coins,
            n_rise_nospot_coins=n_nospot_coins,
        )

    @classmethod
    def build_streaming_to_disk(
        cls,
        version_bj: str,
        version_epoch: int,
        catalog: ReferenceCatalog,
        store: MarketStore,
        library_root: Path,
    ) -> Path:
        """Stream references ONE AT A TIME straight into mmap files (Review 1 #6).

        Never holds the full library arrays or a window cache in RAM during the
        daily build, keeping scanner + builder combined peak memory well < 6 GB.
        """
        library_root = Path(library_root)
        library_root.mkdir(parents=True, exist_ok=True)
        stage_dir = library_root / f".staging_{version_bj}_{os.getpid()}"
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir(parents=True, exist_ok=True)

        raw_items = catalog.as_of(version_epoch)
        max_n = len(raw_items)

        mm_raw = np.lib.format.open_memmap(
            stage_dir / "ref_raw.npy",
            mode="w+",
            dtype=np.float32,
            shape=(max_n, WINDOW_BARS, N_FEATURES_ALL),
        )
        mm_w7 = np.lib.format.open_memmap(
            stage_dir / "ref_w7.npy",
            mode="w+",
            dtype=np.float32,
            shape=(max_n, WINDOW_BARS, N_FEATURES_ALL),
        )
        mm_mask = np.lib.format.open_memmap(
            stage_dir / "ref_mask.npy",
            mode="w+",
            dtype=np.uint32,
            shape=(max_n, WINDOW_BARS),
        )
        mm_hspot = np.lib.format.open_memmap(
            stage_dir / "ref_has_spot.npy",
            mode="w+",
            dtype=np.uint8,
            shape=(max_n,),
        )
        mm_cls = np.lib.format.open_memmap(
            stage_dir / "ref_cls.npy",
            mode="w+",
            dtype=np.int32,
            shape=(max_n,),
        )
        mm_bases = np.lib.format.open_memmap(
            stage_dir / "ref_bases.npy",
            mode="w+",
            dtype=np.float64,
            shape=(max_n, 14),
        )

        valid_items: list[ReferenceItem] = []
        ref_coins_list: list[int] = []
        written = 0
        for item in raw_items:
            ep = store.idx_to_time(item.bar_idx)
            w, _ = extract_window_577_checked(
                store,
                item.coin_idx,
                item.bar_idx,
                decision_time=ep + DECISION_DELAY_SEC,
                allow_zero_spot_fallback=True,
            )
            if w is None:
                continue
            w7 = preweight_g7(w.features)
            mm_raw[written] = w.features
            mm_w7[written] = w7
            mm_mask[written] = w.valid_mask
            mm_hspot[written] = np.uint8(1 if w.has_spot else 0)
            mm_cls[written] = np.int32(item.cls)
            mm_bases[written] = w.base.to_array()
            valid_items.append(item)
            ref_coins_list.append(item.coin_idx)
            written += 1

        for mm in (mm_raw, mm_w7, mm_mask, mm_hspot, mm_cls, mm_bases):
            mm.flush()
        del mm_raw, mm_w7, mm_mask, mm_hspot, mm_cls, mm_bases

        if written < max_n:
            for fname in BIG_ARRAY_FILES:
                _shrink_memmap_file(stage_dir / fname, written)

        # Re-open read-only via mmap to compute thresholds without private RAM
        ro_raw = np.load(stage_dir / "ref_raw.npy", mmap_mode="r")
        ro_w7 = np.load(stage_dir / "ref_w7.npy", mmap_mode="r")
        ro_mask = np.load(stage_dir / "ref_mask.npy", mmap_mode="r")
        ro_hspot = np.load(stage_dir / "ref_has_spot.npy", mmap_mode="r")
        ro_cls = np.load(stage_dir / "ref_cls.npy", mmap_mode="r")
        ref_coins = np.array(ref_coins_list, dtype=np.int32)

        rise_indices = np.flatnonzero(ro_cls == CLS_CONTINUE_RISE).astype(np.int32)
        non_rise_indices = np.flatnonzero(ro_cls != CLS_CONTINUE_RISE).astype(np.int32)

        thresh_spot, n_spot_coins = _compute_group_threshold(
            valid_items,
            ro_raw,
            ro_w7,
            ro_mask,
            ref_coins,
            np.flatnonzero((ro_cls == CLS_CONTINUE_RISE) & (ro_hspot == 1)),
            7,
        )
        thresh_nospot, n_nospot_coins = _compute_group_threshold(
            valid_items,
            ro_raw,
            ro_w7,
            ro_mask,
            ref_coins,
            np.flatnonzero((ro_cls == CLS_CONTINUE_RISE) & (ro_hspot == 0)),
            6,
        )
        del ro_raw, ro_w7, ro_mask, ro_hspot, ro_cls

        _atomic_write_json(
            stage_dir / "items.json", [item.to_dict() for item in valid_items]
        )
        manifest = {
            "created_by": MANIFEST_CREATOR,
            "rule_version": LIBRARY_RULE_VERSION,
            "version_bj": version_bj,
            "version_epoch": int(version_epoch),
            "n_refs": written,
            "n_rise": int(len(rise_indices)),
            "n_non_rise": int(len(non_rise_indices)),
            "thresh_spot": thresh_spot,
            "thresh_nospot": thresh_nospot,
            "n_rise_spot_coins": int(n_spot_coins),
            "n_rise_nospot_coins": int(n_nospot_coins),
            "built_at": datetime.now(tz=UTC).isoformat(),
            "files": [*BIG_ARRAY_FILES, "items.json", "manifest.json"],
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
        prune_old_library_versions(library_root, keep_newest=2)
        gc.collect()
        return final_dir

    def save_immutable(self, library_root: Path) -> Path:
        """Write an immutable daily version directory + manifest, then flip pointer."""
        library_root = Path(library_root)
        library_root.mkdir(parents=True, exist_ok=True)
        stage_dir = library_root / f".staging_{self.version_bj}_{os.getpid()}"
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir(parents=True, exist_ok=True)

        _atomic_save_npy(stage_dir / "ref_raw.npy", self.ref_raw)
        _atomic_save_npy(stage_dir / "ref_w7.npy", self.ref_w7)
        _atomic_save_npy(stage_dir / "ref_mask.npy", self.ref_mask)
        _atomic_save_npy(stage_dir / "ref_has_spot.npy", self.ref_has_spot)
        _atomic_save_npy(stage_dir / "ref_cls.npy", self.ref_cls)
        bases_arr = (
            np.vstack([b.to_array() for b in self.ref_bases]).astype(np.float64)
            if self.ref_bases
            else np.empty((0, 14), dtype=np.float64)
        )
        _atomic_save_npy(stage_dir / "ref_bases.npy", bases_arr)

        _atomic_write_json(
            stage_dir / "items.json", [item.to_dict() for item in self.items]
        )
        manifest = {
            "created_by": MANIFEST_CREATOR,
            "rule_version": LIBRARY_RULE_VERSION,
            "version_bj": self.version_bj,
            "version_epoch": int(self.version_epoch),
            "n_refs": len(self.items),
            "n_rise": int(len(self.rise_indices)),
            "n_non_rise": int(len(self.non_rise_indices)),
            "thresh_spot": self.thresh_spot,
            "thresh_nospot": self.thresh_nospot,
            "n_rise_spot_coins": int(self.n_rise_spot_coins),
            "n_rise_nospot_coins": int(self.n_rise_nospot_coins),
            "built_at": datetime.now(tz=UTC).isoformat(),
            "files": [*BIG_ARRAY_FILES, "items.json", "manifest.json"],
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
        prune_old_library_versions(library_root, keep_newest=2)
        return final_dir

    @classmethod
    def load_mmap(
        cls,
        version_dir: Path,
        store_sym_to_idx: Mapping[str, int],
        store_t0_epoch: int,
    ) -> LibrarySnapshot:
        """Load an immutable daily library snapshot via read-only mmap."""
        version_dir = Path(version_dir)
        manifest = json.loads((version_dir / "manifest.json").read_text("utf-8"))
        found_rule = manifest.get("rule_version")
        if found_rule != LIBRARY_RULE_VERSION:
            raise ValueError(
                f"Incompatible library rule_version: found={found_rule!r}, "
                f"required={LIBRARY_RULE_VERSION}"
            )
        raw_items = json.loads((version_dir / "items.json").read_text("utf-8"))
        items = [ReferenceItem.from_dict(d) for d in raw_items]

        ref_coins = np.empty(len(items), dtype=np.int32)
        for i, item in enumerate(items):
            cidx = store_sym_to_idx.get(item.symbol, -1)
            item.coin_idx = cidx
            item.bar_idx = (item.epoch - int(store_t0_epoch)) // BAR_SEC
            ref_coins[i] = cidx

        ref_raw = np.load(version_dir / "ref_raw.npy", mmap_mode="r")
        ref_w7 = np.load(version_dir / "ref_w7.npy", mmap_mode="r")
        ref_mask = np.load(version_dir / "ref_mask.npy", mmap_mode="r")
        ref_has_spot = np.load(version_dir / "ref_has_spot.npy", mmap_mode="r")
        ref_cls = np.load(version_dir / "ref_cls.npy", mmap_mode="r")
        bases_arr = np.load(version_dir / "ref_bases.npy")
        ref_bases = [BaseParams.from_array(bases_arr[i]) for i in range(len(items))]

        rise_indices = np.flatnonzero(ref_cls == CLS_CONTINUE_RISE).astype(np.int32)
        non_rise_indices = np.flatnonzero(ref_cls != CLS_CONTINUE_RISE).astype(np.int32)

        return cls(
            version_bj=str(manifest["version_bj"]),
            version_epoch=int(manifest["version_epoch"]),
            items=items,
            ref_raw=ref_raw,
            ref_w7=ref_w7,
            ref_mask=ref_mask,
            ref_has_spot=ref_has_spot,
            ref_coins=ref_coins,
            ref_cls=ref_cls,
            rise_indices=rise_indices,
            non_rise_indices=non_rise_indices,
            ref_bases=ref_bases,
            thresh_spot=manifest.get("thresh_spot"),
            thresh_nospot=manifest.get("thresh_nospot"),
            n_rise_spot_coins=int(manifest.get("n_rise_spot_coins") or 0),
            n_rise_nospot_coins=int(manifest.get("n_rise_nospot_coins") or 0),
            snapshot_dir=version_dir,
        )


def mark_version_in_use(library_root: Path, version_dir: Path | None) -> None:
    """Record the directory currently mapped by the scanner so pruning keeps it."""
    if version_dir is None:
        return
    library_root = Path(library_root)
    library_root.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(
        library_root / "in_use.json",
        {
            "dir": version_dir.name,
            "pid": os.getpid(),
            "updated_at": datetime.now(tz=UTC).isoformat(),
        },
    )


def _read_protected_dir_names(
    library_root: Path, extra_in_use: Sequence[str] = ()
) -> set[str]:
    protected: set[str] = set(extra_in_use)
    for ptr_name in ("current.json", "in_use.json"):
        ptr = library_root / ptr_name
        if not ptr.exists():
            continue
        try:
            data = json.loads(ptr.read_text(encoding="utf-8"))
            if isinstance(data, Mapping) and data.get("dir"):
                protected.add(str(data["dir"]))
        except (OSError, ValueError):
            pass
    return protected


def prune_old_library_versions(
    library_root: Path,
    *,
    keep_newest: int = 2,
    in_use_dirs: Sequence[str] = (),
) -> list[str]:
    """Delete big ``.npy`` arrays of old versions, keeping manifest & items forever.

    Review 1 #5:
      - Keeps big arrays for the newest ``keep_newest`` (2) versions PLUS any
        version in use (``current.json``, ``in_use.json``, ``in_use_dirs``).
      - Always preserves ``manifest.json`` and ``items.json`` for every version.
      - NEVER touches directories that lack our ``manifest.json`` with
        ``created_by == 'bn-picks'``.
    """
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

    pruned_dirs: list[str] = []
    for _, _, name, dpath in owned:
        if name in protected:
            continue
        removed_any = False
        for fname in BIG_ARRAY_FILES:
            fpath = dpath / fname
            if fpath.exists():
                try:
                    fpath.unlink()
                    removed_any = True
                except OSError:
                    pass
        if removed_any:
            pruned_dirs.append(name)
    if pruned_dirs:
        log.info(
            "library_match_pruned_old_arrays",
            pruned_versions=pruned_dirs,
            kept_versions=sorted(protected),
        )
    return pruned_dirs


def read_current_version_dir(
    library_root: Path,
    *,
    required_rule_version: int | None = LIBRARY_RULE_VERSION,
) -> tuple[str, Path] | None:
    """Return ``(version_bj, version_dir)`` from ``current.json`` if valid & current."""
    ptr = Path(library_root) / "current.json"
    if not ptr.exists():
        return None
    try:
        data = json.loads(ptr.read_text(encoding="utf-8"))
        v_dir = Path(library_root) / str(data["dir"])
        man_path = v_dir / "manifest.json"
        if not (man_path.exists() and (v_dir / "ref_raw.npy").exists()):
            return None
        if required_rule_version is not None:
            manifest = json.loads(man_path.read_text(encoding="utf-8"))
            found_rule = manifest.get("rule_version")
            if found_rule != required_rule_version:
                log.warning(
                    "library_match_incompatible_rule_version",
                    dir=v_dir.name,
                    found_rule=found_rule,
                    required_rule=required_rule_version,
                )
                return None
        return str(data["version_bj"]), v_dir
    except (ValueError, KeyError, OSError):
        return None


async def build_daily_library_version(
    db: Any,
    store: MarketStore,
    *,
    library_root: Path,
    version_bj: str,
    version_epoch: int,
    normal_log_path: Path | None = None,
    sweep_older_revisions: bool = False,
) -> Path:
    """Build and atomically persist a daily immutable library version via streaming."""
    if sweep_older_revisions:
        await store.sync_revisions_day_by_day(db, before_epoch=version_epoch)
    catalog = await ReferenceCatalog.build_from_db(
        db,
        store,
        version_epoch=version_epoch,
        normal_log_path=normal_log_path or (library_root / "normal_log.json"),
    )
    out_dir = LibrarySnapshot.build_streaming_to_disk(
        version_bj, version_epoch, catalog, store, library_root
    )
    del catalog
    gc.collect()
    return out_dir


async def spawn_low_priority_library_build(
    *,
    cache_dir: Path,
    version_bj: str,
    version_epoch: int,
    database_url: str,
) -> asyncio.subprocess.Process:
    """Launch daily library build in a separate low-priority subprocess (nice -n 19)."""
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


def estimate_snapshot_bytes_per_ref() -> int:
    """Exact disk/mmap footprint per reference item in an immutable snapshot."""
    return WINDOW_BARS * N_FEATURES_ALL * 4 * 2 + WINDOW_BARS * 4 + 200

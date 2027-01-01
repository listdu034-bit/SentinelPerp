"""Immutable daily library snapshots, mmap loading, and low-priority builds.

Rulings implemented:
  - Daily version at Beijing 00:05 stored in an immutable directory with
    ``manifest.json`` and atomic ``current.json`` pointer.
  - Library arrays (``ref_raw``, ``ref_w7``, ``ref_mask``) are memory-mapped
    (``mmap_mode='r'``) by the scanner so total RSS stays under 4 GB at 10,446+
    references and forked workers share pages cleanly.
  - ``TransformCache`` only caches immutable historical reference windows /
    post-segments (never live windows), supports invalidation when older rows
    are revised, and clears window caches before fork.
  - Daily version builds run in a separate low-priority subprocess
    (``nice -n 19``) while live scans continue on the previous version; any
    build failure keeps the previous version and logs an error.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import shutil
import sys
from collections.abc import Iterable, Mapping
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


def _atomic_save_npy(path: Path, arr: np.ndarray) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        np.save(f, arr)
    os.replace(tmp, path)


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

        # 1. Drop windows whose [end_ep - 576*300, end_ep] overlaps any revised bar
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

        # 2. Drop post-segments whose [ref_bar - 576 .. e_bar] overlaps any revised bar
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

        # 3. Drop pair distances touching any revised reference window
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
                self.store, coin_idx, bar_idx, decision_time=ep + DECISION_DELAY_SEC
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
    tcache: TransformCache,
) -> tuple[float | None, int]:
    if len(sub_idx) == 0:
        return None, 0
    sub_coins = ref_coins[sub_idx]
    n_unique = int(len(np.unique(sub_coins)))
    if n_unique < 10:
        return None, n_unique

    m_cnt = len(sub_idx)
    mat = np.full((m_cnt, m_cnt), np.float32(np.inf), dtype=np.float32)
    pair_cache = tcache._pair_d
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
            ka = (it_a.symbol, it_a.epoch)
            kb = (it_b.symbol, it_b.epoch)
            k = (
                (ka[0], ka[1], kb[0], kb[1], n_groups)
                if ka < kb
                else (kb[0], kb[1], ka[0], ka[1], n_groups)
            )
            d = pair_cache.get(k)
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
                pair_cache[k] = d
            mat[a, b] = np.float32(d)
            mat[b, a] = np.float32(d)

    return compute_similarity_threshold(mat, sub_coins), n_unique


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
        """Build an in-memory snapshot for ``version_bj`` at ``version_epoch``."""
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
            tcache,
        )
        thresh_nospot, n_nospot_coins = _compute_group_threshold(
            valid_items,
            ref_raw,
            ref_w7,
            ref_mask,
            ref_coins,
            np.flatnonzero((ref_cls == CLS_CONTINUE_RISE) & (ref_has_spot == 0)),
            6,
            tcache,
        )

        # Free window cache immediately so RAM stays compact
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
            "files": [
                "ref_raw.npy",
                "ref_w7.npy",
                "ref_mask.npy",
                "ref_has_spot.npy",
                "ref_cls.npy",
                "ref_bases.npy",
                "items.json",
                "manifest.json",
            ],
        }
        _atomic_write_json(stage_dir / "manifest.json", manifest)

        # Immutable destination: never overwrite an existing version directory
        final_dir = library_root / self.version_bj
        if final_dir.exists():
            suffix = int(datetime.now(tz=UTC).timestamp())
            final_dir = library_root / f"{self.version_bj}_{suffix}"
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
    ) -> LibrarySnapshot:
        """Load an immutable daily library snapshot via read-only mmap."""
        version_dir = Path(version_dir)
        manifest = json.loads((version_dir / "manifest.json").read_text("utf-8"))
        raw_items = json.loads((version_dir / "items.json").read_text("utf-8"))
        items = [ReferenceItem.from_dict(d) for d in raw_items]

        # Remap coin_idx & bar_idx cleanly against current MarketStore coordinates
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


def read_current_version_dir(library_root: Path) -> tuple[str, Path] | None:
    """Return ``(version_bj, version_dir)`` from ``current.json`` if valid."""
    ptr = Path(library_root) / "current.json"
    if not ptr.exists():
        return None
    try:
        data = json.loads(ptr.read_text(encoding="utf-8"))
        v_dir = Path(library_root) / str(data["dir"])
        if (v_dir / "manifest.json").exists():
            return str(data["version_bj"]), v_dir
    except (ValueError, KeyError, OSError):
        return None
    return None


async def build_daily_library_version(
    db: Any,
    store: MarketStore,
    *,
    library_root: Path,
    version_bj: str,
    version_epoch: int,
    normal_log_path: Path | None = None,
) -> Path:
    """Build and atomically persist a daily immutable library version."""
    catalog = await ReferenceCatalog.build_from_db(
        db,
        store,
        version_epoch=version_epoch,
        normal_log_path=normal_log_path or (library_root / "normal_log.json"),
    )
    tcache = TransformCache(store)
    snap = LibrarySnapshot.build(version_bj, version_epoch, catalog, tcache)
    out_dir = snap.save_immutable(library_root)
    del snap, tcache, catalog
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
    # ref_raw (577*28*4) + ref_w7 (577*28*4) + ref_mask (577*4) + misc (~200B)
    return WINDOW_BARS * N_FEATURES_ALL * 4 * 2 + WINDOW_BARS * 4 + 200

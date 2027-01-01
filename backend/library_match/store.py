"""Day-partitioned, appendable, mmap-friendly 5m market feature store.

Design invariants (audited engine + Review 1 fixes #2, #3, #4):
  - Data is stored on disk as UTC day directories ``days/<YYYY-MM-DD>/`` with
    3 compact arrays: ``f32.npy`` ``(day_coins, 288, 23)``, ``lag.npy``
    ``(day_coins, 288, 3)``, and ``flg.npy`` ``(day_coins, 288, 2)`` (~15.6 MB
    per day at 512 coins).
  - Live 5-minute scans ONLY query the last 2 hours from ``bn.market_features_5m``
    (never scanning historical compressed chunks) and ONLY write day files where
    at least one cell actually changed (0 full-store copies, <= 1–2 day files
    written per scan).
  - Older revisions are checked once a day before the daily library build,
    one day per query with pauses, inside the low-priority build process.
  - Concurrent builder consistency: past day files are immutable during live
    scans; updated day files are written atomically via temp + ``os.replace``;
    ``meta.json`` carries a monotonic ``generation`` verified before and after
    loading by the build process.
  - Historical OI shift applies strictly on ``[1794787200, 1797811200)`` with
    boundary ``2026-12-20 23:55 UTC`` set to ``NaN``.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    BARS_PER_DAY,
    MISSING_LAG,
    OI_SHIFT_END,
    OI_SHIFT_START,
    UTC,
)
from backend.library_match.db import db_transaction

log = structlog.get_logger(__name__)

DEFAULT_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '30s'"
DEFAULT_INITIAL_START_EPOCH = 1793836800  # 2026-11-05 00:00:00 UTC

FLOAT_FIELDS: tuple[str, ...] = (
    "open",
    "high",
    "low",
    "close",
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
    "top_position_ls_ratio",
    "top_account_ls_ratio",
    "spot_volume_usd",
    "spot_trades",
    "spot_delta_usd",
    "spot_share",
    "spot_premium",
)
FLOAT_INDEX: dict[str, int] = {name: i for i, name in enumerate(FLOAT_FIELDS)}
N_FLOAT_FIELDS = len(FLOAT_FIELDS)

LAG_FIELDS: tuple[str, ...] = (
    "account_ls_lag",
    "top_position_ls_lag",
    "top_account_ls_lag",
)
LAG_INDEX: dict[str, int] = {name: i for i, name in enumerate(LAG_FIELDS)}
N_LAG_FIELDS = len(LAG_FIELDS)

FLAG_FIELDS: tuple[str, ...] = (
    "bar_present",  # 1 if close is finite > 0, else 0
    "spot_valid",  # 1 if spot_status in ('VALID','ZERO'), 0 if NO_SPOT_PAIR, 2 other
)
FLAG_INDEX: dict[str, int] = {name: i for i, name in enumerate(FLAG_FIELDS)}
N_FLAG_FIELDS = len(FLAG_FIELDS)

ALL_FIELDS: tuple[str, ...] = (*FLOAT_FIELDS, *LAG_FIELDS, *FLAG_FIELDS)

_SELECT_COLUMNS = """
    symbol,
    time,
    open,
    high,
    low,
    close,
    volume_usd,
    delta_usd,
    trade_count,
    avg_trade_size_usd,
    trade_status,
    oi,
    oi_status,
    funding_rate,
    funding_interval_hours,
    funding_status,
    basis_mark_index_bps_avg,
    basis_mark_index_bps_last,
    basis_mark_index_bps_min,
    basis_mark_index_bps_max,
    basis_status,
    account_ls_ratio,
    account_ls_known_at,
    top_position_ls_ratio,
    top_position_ls_known_at,
    top_account_ls_ratio,
    top_account_ls_known_at,
    spot_status,
    spot_volume_usd,
    spot_delta_usd,
    spot_trades,
    spot_share,
    spot_premium,
    updated_at
"""

FETCH_5M_RANGE_SQL = f"""
SELECT {_SELECT_COLUMNS}
FROM bn.market_features_5m
WHERE time >= $1::timestamptz
  AND time < $2::timestamptz
ORDER BY time ASC, symbol ASC
"""

FETCH_MIN_5M_TIME_SQL = "SELECT min(time) FROM bn.market_features_5m"


def _to_epoch(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, (int, float, np.integer, np.floating)):
        fval = float(val)
        return int(fval) if np.isfinite(fval) else None
    if isinstance(val, datetime):
        return int(val.astimezone(UTC).timestamp())
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    return None


def _to_float(val: Any) -> float:
    if val is None:
        return float("nan")
    try:
        f = float(val)
    except (TypeError, ValueError):
        return float("nan")
    return f if np.isfinite(f) else float("nan")


def _same_f32(a: float, b: float) -> bool:
    if np.isnan(a) and np.isnan(b):
        return True
    if np.isnan(a) or np.isnan(b):
        return False
    return abs(a - b) <= 1e-6 * max(1.0, abs(a), abs(b))


def _atomic_save_npy(path: Path, arr: np.ndarray) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        np.save(f, arr)
    size = tmp.stat().st_size
    os.replace(tmp, path)
    return int(size)


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


@dataclass
class DayBlock:
    day_idx: int
    day_key: str
    f32: np.ndarray  # (day_coins, 288, 23) float32
    lag: np.ndarray  # (day_coins, 288, 3) int32
    flg: np.ndarray  # (day_coins, 288, 2) uint8
    oi_raw: np.ndarray | None = None  # (day_coins, 288) float32 when in shift range
    dirty: bool = False

    def ensure_writable(self, min_coins: int) -> None:
        cur_c = int(self.f32.shape[0])
        target_c = max(cur_c, int(min_coins))
        if target_c > cur_c:
            nf = np.full(
                (target_c, BARS_PER_DAY, N_FLOAT_FIELDS), np.nan, dtype=np.float32
            )
            nl = np.full(
                (target_c, BARS_PER_DAY, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32
            )
            ng = np.zeros((target_c, BARS_PER_DAY, N_FLAG_FIELDS), dtype=np.uint8)
            if cur_c > 0:
                nf[:cur_c] = self.f32
                nl[:cur_c] = self.lag
                ng[:cur_c] = self.flg
            self.f32, self.lag, self.flg = nf, nl, ng
            if self.oi_raw is not None:
                no = np.full((target_c, BARS_PER_DAY), np.nan, dtype=np.float32)
                if cur_c > 0:
                    no[:cur_c] = self.oi_raw
                self.oi_raw = no
        else:
            if not self.f32.flags.writeable:
                self.f32 = np.array(self.f32, copy=True)
            if not self.lag.flags.writeable:
                self.lag = np.array(self.lag, copy=True)
            if not self.flg.flags.writeable:
                self.flg = np.array(self.flg, copy=True)
            if self.oi_raw is not None and not self.oi_raw.flags.writeable:
                self.oi_raw = np.array(self.oi_raw, copy=True)


@dataclass
class StoreUpdateResult:
    rows_applied: int = 0
    cells_changed: int = 0
    days_written: list[str] = field(default_factory=list)
    bytes_written: int = 0
    new_symbols: list[str] = field(default_factory=list)
    revised_old_bars: list[tuple[str, int]] = field(default_factory=list)
    max_updated_at_epoch: int | None = None
    dirty_disk: bool = False


class MarketStore:
    """Appendable day-partitioned 5m feature store with mmap-backed day files."""

    def __init__(
        self,
        cache_dir: Path,
        symbols: list[str],
        meta: dict[str, Any],
        days: dict[int, DayBlock] | None = None,
        *,
        cutoff_bar: int | None = None,
    ):
        self.cache_dir = Path(cache_dir)
        self.symbols = list(symbols)
        self.sym_to_idx: dict[str, int] = {s: i for i, s in enumerate(self.symbols)}
        self.meta = dict(meta)
        self._days: dict[int, DayBlock] = dict(days or {})
        self.cutoff_bar = cutoff_bar
        self.generation: int = int(self.meta.get("generation") or 0)

    @property
    def n_coins(self) -> int:
        return len(self.symbols)

    @property
    def n_bars(self) -> int:
        if self.cutoff_bar is not None:
            return self.cutoff_bar + 1
        return int(self.meta.get("n_bars") or 0)

    @property
    def t0_epoch(self) -> int:
        return int(self.meta["t0_epoch"])

    def time_to_idx(self, epoch: int) -> int:
        return (int(epoch) - self.t0_epoch) // BAR_SEC

    def idx_to_time(self, idx: int) -> int:
        return self.t0_epoch + int(idx) * BAR_SEC

    def day_idx_to_key(self, day_idx: int) -> str:
        ep = self.t0_epoch + int(day_idx) * BARS_PER_DAY * BAR_SEC
        return datetime.fromtimestamp(ep, tz=UTC).strftime("%Y-%m-%d")

    def _day_dir(self, day_key: str) -> Path:
        return self.cache_dir / "days" / day_key

    def _day_overlaps_oi_shift(self, day_idx: int) -> bool:
        d_lo = self.t0_epoch + day_idx * BARS_PER_DAY * BAR_SEC
        d_hi = d_lo + BARS_PER_DAY * BAR_SEC
        return d_lo < OI_SHIFT_END and d_hi > OI_SHIFT_START

    @classmethod
    def empty(
        cls,
        cache_dir: Path,
        *,
        t0_epoch: int = DEFAULT_INITIAL_START_EPOCH,
        n_bars: int = 0,
        symbols: Sequence[str] = (),
    ) -> MarketStore:
        cache_dir = Path(cache_dir)
        syms = list(symbols)
        meta: dict[str, Any] = {
            "format": "day_files_v1",
            "n_coins": len(syms),
            "n_bars": int(n_bars),
            "t0_epoch": int(t0_epoch),
            "bar_sec": BAR_SEC,
            "generation": 0,
            "oi_shift_start": OI_SHIFT_START,
            "oi_shift_end": OI_SHIFT_END,
            "last_synced_epoch": None,
            "last_updated_at_epoch": None,
            "day_keys": [],
        }
        store = cls(cache_dir=cache_dir, symbols=syms, meta=meta)
        if n_bars > 0 and len(syms) > 0:
            n_days = (int(n_bars) + BARS_PER_DAY - 1) // BARS_PER_DAY
            for d in range(n_days):
                store._get_or_create_day(d, writable=True)
        return store

    @classmethod
    def load(
        cls,
        cache_dir: Path,
        *,
        mmap: bool = True,
        cutoff_epoch: int | None = None,
    ) -> MarketStore:
        """Load day-partitioned store from disk (lazy mmap_mode='r' per day)."""
        cache_dir = Path(cache_dir)
        symbols = json.loads((cache_dir / "symbols.json").read_text(encoding="utf-8"))
        meta = json.loads((cache_dir / "meta.json").read_text(encoding="utf-8"))

        cutoff_bar = None
        if cutoff_epoch is not None:
            cutoff_bar = (int(cutoff_epoch) - int(meta["t0_epoch"])) // BAR_SEC
            cutoff_bar = max(-1, min(int(meta["n_bars"]) - 1, cutoff_bar))

        store = cls(
            cache_dir=cache_dir,
            symbols=symbols,
            meta=meta,
            cutoff_bar=cutoff_bar,
        )
        store._mmap_default = mmap
        return store

    @classmethod
    def load_consistent(
        cls,
        cache_dir: Path,
        *,
        mmap: bool = True,
        cutoff_epoch: int | None = None,
        max_retries: int = 5,
        retry_sleep_sec: float = 0.05,
    ) -> MarketStore:
        """Load a consistent store snapshot verified via generation check (Item 4).

        Reads ``meta.json`` generation before and after opening all active day
        mmaps; retries if the scanner bumped generation mid-load. Once opened,
        atomic ``os.replace`` on disk keeps already-mapped day inodes frozen.
        """
        cache_dir = Path(cache_dir)
        last_err: Exception | None = None
        for attempt in range(max_retries):
            try:
                meta_before = json.loads(
                    (cache_dir / "meta.json").read_text(encoding="utf-8")
                )
                gen_before = int(meta_before.get("generation") or 0)
                store = cls.load(cache_dir, mmap=mmap, cutoff_epoch=cutoff_epoch)
                # Eagerly open existing day mmaps so their inodes are pinned
                n_days = (store.n_bars + BARS_PER_DAY - 1) // BARS_PER_DAY
                for d in range(n_days):
                    store._load_day_if_exists(d, mmap=mmap)
                meta_after = json.loads(
                    (cache_dir / "meta.json").read_text(encoding="utf-8")
                )
                gen_after = int(meta_after.get("generation") or 0)
                if gen_before == gen_after:
                    return store
                log.info(
                    "library_match_store_generation_retry",
                    attempt=attempt + 1,
                    gen_before=gen_before,
                    gen_after=gen_after,
                )
            except (OSError, ValueError) as exc:
                last_err = exc
            time.sleep(retry_sleep_sec)
        if last_err is not None:
            raise last_err
        return cls.load(cache_dir, mmap=mmap, cutoff_epoch=cutoff_epoch)

    def _load_day_if_exists(
        self, day_idx: int, *, mmap: bool | None = None
    ) -> DayBlock | None:
        blk = self._days.get(day_idx)
        if blk is not None:
            return blk
        day_key = self.day_idx_to_key(day_idx)
        ddir = self._day_dir(day_key)
        f32_p = ddir / "f32.npy"
        if not f32_p.exists():
            return None
        use_mmap = getattr(self, "_mmap_default", True) if mmap is None else mmap
        mode = "r" if use_mmap else None
        oi_p = ddir / "oi_raw.npy"
        blk = DayBlock(
            day_idx=day_idx,
            day_key=day_key,
            f32=np.load(f32_p, mmap_mode=mode),
            lag=np.load(ddir / "lag.npy", mmap_mode=mode),
            flg=np.load(ddir / "flg.npy", mmap_mode=mode),
            oi_raw=np.load(oi_p, mmap_mode=mode) if oi_p.exists() else None,
            dirty=False,
        )
        self._days[day_idx] = blk
        return blk

    def _get_or_create_day(self, day_idx: int, *, writable: bool = False) -> DayBlock:
        blk = self._load_day_if_exists(day_idx)
        if blk is None:
            day_key = self.day_idx_to_key(day_idx)
            c = self.n_coins
            oi_raw = (
                np.full((c, BARS_PER_DAY), np.nan, dtype=np.float32)
                if self._day_overlaps_oi_shift(day_idx)
                else None
            )
            blk = DayBlock(
                day_idx=day_idx,
                day_key=day_key,
                f32=np.full(
                    (c, BARS_PER_DAY, N_FLOAT_FIELDS), np.nan, dtype=np.float32
                ),
                lag=np.full(
                    (c, BARS_PER_DAY, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32
                ),
                flg=np.zeros((c, BARS_PER_DAY, N_FLAG_FIELDS), dtype=np.uint8),
                oi_raw=oi_raw,
                dirty=writable,
            )
            self._days[day_idx] = blk
        if writable:
            blk.ensure_writable(self.n_coins)
            if self._day_overlaps_oi_shift(day_idx) and blk.oi_raw is None:
                blk.oi_raw = np.array(
                    blk.f32[:, :, FLOAT_INDEX["oi"]], dtype=np.float32, copy=True
                )
        return blk

    # --- Fast point & window accessors (used by transform, refs, engine, service) ---

    def get_bar_present(self, coin_idx: int, bar_idx: int) -> int:
        if bar_idx < 0 or bar_idx >= self.n_bars or coin_idx < 0:
            return 0
        blk = self._load_day_if_exists(bar_idx // BARS_PER_DAY)
        if blk is None or coin_idx >= blk.flg.shape[0]:
            return 0
        return int(blk.flg[coin_idx, bar_idx % BARS_PER_DAY, 0])

    def get_spot_valid(self, coin_idx: int, bar_idx: int) -> int:
        if bar_idx < 0 or bar_idx >= self.n_bars or coin_idx < 0:
            return 0
        blk = self._load_day_if_exists(bar_idx // BARS_PER_DAY)
        if blk is None or coin_idx >= blk.flg.shape[0]:
            return 0
        return int(blk.flg[coin_idx, bar_idx % BARS_PER_DAY, 1])

    def get_float(self, field_name: str, coin_idx: int, bar_idx: int) -> float:
        if bar_idx < 0 or bar_idx >= self.n_bars or coin_idx < 0:
            return float("nan")
        blk = self._load_day_if_exists(bar_idx // BARS_PER_DAY)
        if blk is None or coin_idx >= blk.f32.shape[0]:
            return float("nan")
        return float(blk.f32[coin_idx, bar_idx % BARS_PER_DAY, FLOAT_INDEX[field_name]])

    def get_close(self, coin_idx: int, bar_idx: int) -> float:
        return self.get_float("close", coin_idx, bar_idx)

    def get_coin_series(
        self,
        field_name: str,
        coin_idx: int,
        start_bar: int = 0,
        end_bar: int | None = None,
    ) -> np.ndarray:
        """Extract 1D contiguous slice ``[start_bar, end_bar)`` for one coin & field."""
        s = max(0, int(start_bar))
        e = self.n_bars if end_bar is None else min(self.n_bars, int(end_bar))
        length = max(0, e - s)
        if field_name in FLOAT_INDEX:
            fi = FLOAT_INDEX[field_name]
            out = np.full(length, np.nan, dtype=np.float32)
            pos = s
            while pos < e:
                d = pos // BARS_PER_DAY
                off = pos % BARS_PER_DAY
                take = min(BARS_PER_DAY - off, e - pos)
                blk = self._load_day_if_exists(d)
                if blk is not None and coin_idx < blk.f32.shape[0]:
                    out[pos - s : pos - s + take] = blk.f32[
                        coin_idx, off : off + take, fi
                    ]
                pos += take
            return out
        if field_name in LAG_INDEX:
            li = LAG_INDEX[field_name]
            out = np.full(length, MISSING_LAG, dtype=np.int32)
            pos = s
            while pos < e:
                d = pos // BARS_PER_DAY
                off = pos % BARS_PER_DAY
                take = min(BARS_PER_DAY - off, e - pos)
                blk = self._load_day_if_exists(d)
                if blk is not None and coin_idx < blk.lag.shape[0]:
                    out[pos - s : pos - s + take] = blk.lag[
                        coin_idx, off : off + take, li
                    ]
                pos += take
            return out
        gi = FLAG_INDEX[field_name]
        out = np.zeros(length, dtype=np.uint8)
        pos = s
        while pos < e:
            d = pos // BARS_PER_DAY
            off = pos % BARS_PER_DAY
            take = min(BARS_PER_DAY - off, e - pos)
            blk = self._load_day_if_exists(d)
            if blk is not None and coin_idx < blk.flg.shape[0]:
                out[pos - s : pos - s + take] = blk.flg[
                    coin_idx, off : off + take, gi
                ]
            pos += take
        return out

    def extract_coin_window_buffers(
        self, coin_idx: int, s: int, e: int
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Extract contiguous ``(f32[L,23], lag[L,3], flg[L,2])`` for ``[s, e)``."""
        length = e - s
        f32 = np.full((length, N_FLOAT_FIELDS), np.nan, dtype=np.float32)
        lag = np.full((length, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32)
        flg = np.zeros((length, N_FLAG_FIELDS), dtype=np.uint8)
        pos = s
        while pos < e:
            d = pos // BARS_PER_DAY
            off = pos % BARS_PER_DAY
            take = min(BARS_PER_DAY - off, e - pos)
            blk = self._load_day_if_exists(d)
            if blk is not None and coin_idx < blk.f32.shape[0]:
                f32[pos - s : pos - s + take] = blk.f32[coin_idx, off : off + take]
                lag[pos - s : pos - s + take] = blk.lag[coin_idx, off : off + take]
                flg[pos - s : pos - s + take] = blk.flg[coin_idx, off : off + take]
            pos += take
        return f32, lag, flg

    def set_coin_slice(
        self,
        field_name: str,
        coin_idx: int,
        start_bar: int,
        values: np.ndarray | float | int,
        end_bar: int | None = None,
    ) -> None:
        """Mutate a single coin's slice (helper for synthetic tests & fixtures)."""
        s = int(start_bar)
        if np.ndim(values) == 0:
            e = s + 1 if end_bar is None else int(end_bar)
            arr = np.full(e - s, values)
        else:
            arr = np.asarray(values)
            e = s + len(arr) if end_bar is None else int(end_bar)
        if e > int(self.meta.get("n_bars") or 0):
            self.meta["n_bars"] = e
        pos = s
        while pos < e:
            d = pos // BARS_PER_DAY
            off = pos % BARS_PER_DAY
            take = min(BARS_PER_DAY - off, e - pos)
            blk = self._get_or_create_day(d, writable=True)
            chunk = arr[pos - s : pos - s + take]
            if field_name in FLOAT_INDEX:
                blk.f32[coin_idx, off : off + take, FLOAT_INDEX[field_name]] = (
                    chunk.astype(np.float32)
                )
            elif field_name in LAG_INDEX:
                blk.lag[coin_idx, off : off + take, LAG_INDEX[field_name]] = (
                    chunk.astype(np.int32)
                )
            else:
                blk.flg[coin_idx, off : off + take, FLAG_INDEX[field_name]] = (
                    chunk.astype(np.uint8)
                )
            blk.dirty = True
            pos += take
        self.generation += 1

    # --- Incremental row application & OI shift ---

    def _recompute_oi_shift_for_days(
        self, touched_days: set[int], touched_coins: set[int]
    ) -> None:
        """Apply exact OI shift strictly on [OI_SHIFT_START, OI_SHIFT_END).

        Bar ``OI_SHIFT_END - BAR_SEC`` (2026-12-20 23:55 UTC) is ALWAYS NaN.
        Only mutates days intersecting ``touched_days`` (plus ``d - 1`` if bar 0
        of day ``d`` changed inside the shift range).
        """
        i_start = (OI_SHIFT_START - self.t0_epoch) // BAR_SEC
        i_end = (OI_SHIFT_END - self.t0_epoch) // BAR_SEC
        if i_end <= i_start or not touched_days or not touched_coins:
            return
        oi_col = FLOAT_INDEX["oi"]
        affected_days: set[int] = set()
        for d in touched_days:
            if self._day_overlaps_oi_shift(d):
                affected_days.add(d)
            if d > 0 and self._day_overlaps_oi_shift(d - 1):
                affected_days.add(d - 1)

        for d in sorted(affected_days):
            d_lo_bar = d * BARS_PER_DAY
            d_hi_bar = d_lo_bar + BARS_PER_DAY
            if d_hi_bar <= i_start or d_lo_bar >= i_end:
                continue
            blk = self._get_or_create_day(d, writable=True)
            assert blk.oi_raw is not None
            nxt_blk = self._load_day_if_exists(d + 1)
            for c in touched_coins:
                if c >= blk.f32.shape[0]:
                    continue
                for off in range(BARS_PER_DAY):
                    b = d_lo_bar + off
                    if b < i_start or b >= i_end:
                        continue
                    if b == i_end - 1:
                        new_val = np.float32(np.nan)
                    elif off + 1 < BARS_PER_DAY:
                        new_val = blk.oi_raw[c, off + 1]
                    elif (
                        nxt_blk is not None
                        and nxt_blk.oi_raw is not None
                        and c < nxt_blk.oi_raw.shape[0]
                    ):
                        new_val = nxt_blk.oi_raw[c, 0]
                    else:
                        new_val = np.float32(np.nan)
                    if not _same_f32(float(blk.f32[c, off, oi_col]), float(new_val)):
                        blk.f32[c, off, oi_col] = new_val
                        blk.dirty = True

    def apply_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        track_revised_before_epoch: int | None = None,
    ) -> StoreUpdateResult:
        """Apply raw rows into ONLY the touched day blocks; mark dirty iff changed."""
        result = StoreUpdateResult()
        if not rows:
            return result

        parsed: list[tuple[str, int, Mapping[str, Any]]] = []
        max_bar_idx = self.n_bars - 1
        seen_syms: set[str] = set()
        for row in rows:
            ep = _to_epoch(row["time"])
            if ep is None:
                continue
            bidx = self.time_to_idx(ep)
            if bidx < 0:
                continue
            sym = str(row["symbol"])
            seen_syms.add(sym)
            if bidx > max_bar_idx:
                max_bar_idx = bidx
            upd = _to_epoch(row.get("updated_at")) if hasattr(row, "get") else None
            if upd is not None and (
                result.max_updated_at_epoch is None or upd > result.max_updated_at_epoch
            ):
                result.max_updated_at_epoch = upd
            parsed.append((sym, bidx, row))

        if not parsed:
            return result

        new_syms = sorted(s for s in seen_syms if s not in self.sym_to_idx)
        for s in new_syms:
            self.sym_to_idx[s] = len(self.symbols)
            self.symbols.append(s)
        result.new_symbols = new_syms
        if max_bar_idx + 1 > int(self.meta.get("n_bars") or 0):
            self.meta["n_bars"] = max_bar_idx + 1
        self.meta["n_coins"] = self.n_coins

        i_start = (OI_SHIFT_START - self.t0_epoch) // BAR_SEC
        i_end = (OI_SHIFT_END - self.t0_epoch) // BAR_SEC
        shift_days_touched: set[int] = set()
        shift_coins_touched: set[int] = set()

        # Group by day so we only touch affected day blocks
        by_day: dict[int, list[tuple[str, int, Mapping[str, Any]]]] = {}
        for item in parsed:
            by_day.setdefault(item[1] // BARS_PER_DAY, []).append(item)

        new_f = np.empty(N_FLOAT_FIELDS, dtype=np.float32)
        new_l = np.empty(N_LAG_FIELDS, dtype=np.int32)
        new_g = np.empty(N_FLAG_FIELDS, dtype=np.uint8)

        for d_idx, day_rows in by_day.items():
            blk = self._load_day_if_exists(d_idx)
            # Check if we need a fresh block or writable copy only on first change
            for sym, bidx, row in day_rows:
                c = self.sym_to_idx[sym]
                off = bidx % BARS_PER_DAY
                bar_t = self.idx_to_time(bidx)

                # Build clean row vectors in local stack buffers
                for col_i, col in enumerate(("open", "high", "low", "close")):
                    v = _to_float(row[col])
                    new_f[col_i] = (
                        np.float32(v) if (np.isfinite(v) and v > 0) else np.nan
                    )
                new_g[0] = np.uint8(1 if np.isfinite(new_f[3]) else 0)

                oi_ok = str(row["oi_status"] or "") == "VALID"
                oi_v = _to_float(row["oi"])
                oi_clean = (
                    np.float32(oi_v)
                    if (oi_ok and np.isfinite(oi_v) and oi_v > 0)
                    else np.nan
                )
                in_oi_shift = i_start <= bidx < i_end
                new_f[4] = (
                    np.float32(np.nan)
                    if in_oi_shift
                    else oi_clean
                )

                tstat = str(row["trade_status"] or "")
                t_valid = tstat in ("VALID", "ZERO")
                t_zero = tstat == "ZERO"

                vol_v = _to_float(row["volume_usd"])
                new_f[5] = (
                    np.float32(0.0)
                    if t_zero
                    else (
                        np.float32(vol_v)
                        if (t_valid and np.isfinite(vol_v) and vol_v >= 0)
                        else np.nan
                    )
                )
                tc_v = _to_float(row["trade_count"])
                new_f[6] = (
                    np.float32(0.0)
                    if t_zero
                    else (
                        np.float32(tc_v)
                        if (t_valid and np.isfinite(tc_v) and tc_v >= 0)
                        else np.nan
                    )
                )
                ats_v = _to_float(row["avg_trade_size_usd"])
                new_f[7] = (
                    np.float32(ats_v)
                    if (tstat == "VALID" and np.isfinite(ats_v) and ats_v >= 0)
                    else np.nan
                )
                del_v = _to_float(row["delta_usd"])
                new_f[8] = (
                    np.float32(0.0)
                    if t_zero
                    else (
                        np.float32(del_v)
                        if (t_valid and np.isfinite(del_v))
                        else np.nan
                    )
                )

                f_ok = str(row["funding_status"] or "") == "VALID"
                fr_v = _to_float(row["funding_rate"])
                new_f[9] = np.float32(fr_v) if (f_ok and np.isfinite(fr_v)) else np.nan
                fi_v = _to_float(row["funding_interval_hours"])
                new_f[10] = (
                    np.float32(fi_v)
                    if (f_ok and np.isfinite(fi_v) and fi_v > 0)
                    else np.nan
                )

                b_ok = str(row["basis_status"] or "") == "VALID"
                for bi, src in enumerate(
                    (
                        "basis_mark_index_bps_avg",
                        "basis_mark_index_bps_last",
                        "basis_mark_index_bps_min",
                        "basis_mark_index_bps_max",
                    ),
                    start=11,
                ):
                    bv = _to_float(row[src])
                    new_f[bi] = (
                        np.float32(bv) if (b_ok and np.isfinite(bv)) else np.nan
                    )

                for li, (val_col, ka_col) in enumerate(
                    (
                        ("account_ls_ratio", "account_ls_known_at"),
                        ("top_position_ls_ratio", "top_position_ls_known_at"),
                        ("top_account_ls_ratio", "top_account_ls_known_at"),
                    )
                ):
                    rv = _to_float(row[val_col])
                    ka = _to_epoch(row[ka_col])
                    if np.isfinite(rv) and rv > 0 and ka is not None:
                        new_f[15 + li] = np.float32(rv)
                        new_l[li] = np.int32(
                            max(-1_000_000, min(1_999_999_999, int(ka - bar_t)))
                        )
                    else:
                        new_f[15 + li] = np.nan
                        new_l[li] = MISSING_LAG

                sstat = str(row["spot_status"] or "")
                s_valid = sstat in ("VALID", "ZERO")
                s_zero = sstat == "ZERO"
                new_g[1] = np.uint8(
                    1 if s_valid else (0 if sstat == "NO_SPOT_PAIR" else 2)
                )
                svol = _to_float(row["spot_volume_usd"])
                new_f[18] = (
                    np.float32(0.0)
                    if s_zero
                    else (
                        np.float32(svol)
                        if (s_valid and np.isfinite(svol) and svol >= 0)
                        else np.nan
                    )
                )
                stc = _to_float(row["spot_trades"])
                new_f[19] = (
                    np.float32(0.0)
                    if s_zero
                    else (
                        np.float32(stc)
                        if (s_valid and np.isfinite(stc) and stc >= 0)
                        else np.nan
                    )
                )
                sdel = _to_float(row["spot_delta_usd"])
                new_f[20] = (
                    np.float32(0.0)
                    if s_zero
                    else (
                        np.float32(sdel)
                        if (s_valid and np.isfinite(sdel))
                        else np.nan
                    )
                )
                for si, col in enumerate(("spot_share", "spot_premium"), start=21):
                    sv = _to_float(row[col])
                    new_f[si] = (
                        np.float32(sv) if (s_valid and np.isfinite(sv)) else np.nan
                    )

                # Compare against existing cell; skip write if identical!
                row_changed = False
                if blk is None or c >= blk.f32.shape[0]:
                    row_changed = True
                else:
                    old_f = blk.f32[c, off]
                    old_l = blk.lag[c, off]
                    old_g = blk.flg[c, off]
                    for fi in range(N_FLOAT_FIELDS):
                        if in_oi_shift and fi == 4:
                            continue
                        if not _same_f32(float(old_f[fi]), float(new_f[fi])):
                            row_changed = True
                            break
                    if not row_changed and (
                        not np.array_equal(old_l, new_l)
                        or not np.array_equal(old_g, new_g)
                    ):
                        row_changed = True
                    if in_oi_shift and not row_changed:
                        old_raw = (
                            float(blk.oi_raw[c, off])
                            if blk.oi_raw is not None
                            else float("nan")
                        )
                        if not _same_f32(old_raw, float(oi_clean)):
                            row_changed = True

                if not row_changed:
                    continue

                if blk is None:
                    blk = self._get_or_create_day(d_idx, writable=True)
                else:
                    blk.ensure_writable(self.n_coins)
                    if self._day_overlaps_oi_shift(d_idx) and blk.oi_raw is None:
                        blk.oi_raw = np.array(
                            blk.f32[:, :, 4], dtype=np.float32, copy=True
                        )

                if in_oi_shift:
                    assert blk.oi_raw is not None
                    blk.oi_raw[c, off] = oi_clean
                    shift_days_touched.add(d_idx)
                    shift_coins_touched.add(c)
                    # Keep existing shifted f32[4] until _recompute_oi_shift_for_days
                    old_oi_shifted = blk.f32[c, off, 4]
                    blk.f32[c, off] = new_f
                    blk.f32[c, off, 4] = old_oi_shifted
                else:
                    blk.f32[c, off] = new_f
                blk.lag[c, off] = new_l
                blk.flg[c, off] = new_g
                blk.dirty = True
                result.cells_changed += 1
                if (
                    track_revised_before_epoch is not None
                    and bar_t < track_revised_before_epoch
                ):
                    result.revised_old_bars.append((sym, bar_t))

        if shift_days_touched:
            self._recompute_oi_shift_for_days(shift_days_touched, shift_coins_touched)

        result.rows_applied = len(parsed)
        result.dirty_disk = any(b.dirty for b in self._days.values()) or bool(new_syms)
        if result.max_updated_at_epoch is not None:
            prev_u = self.meta.get("last_updated_at_epoch")
            if prev_u is None or result.max_updated_at_epoch > int(prev_u):
                self.meta["last_updated_at_epoch"] = int(result.max_updated_at_epoch)
        return result

    def save_dirty(self, *, reload_mmap: bool = True) -> tuple[list[str], int]:
        """Atomically persist ONLY dirty day blocks + metadata (zero full copy)."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        written_days: list[str] = []
        bytes_written = 0

        for d_idx, blk in sorted(self._days.items()):
            if not blk.dirty:
                continue
            ddir = self._day_dir(blk.day_key)
            bytes_written += _atomic_save_npy(ddir / "f32.npy", blk.f32)
            bytes_written += _atomic_save_npy(ddir / "lag.npy", blk.lag)
            bytes_written += _atomic_save_npy(ddir / "flg.npy", blk.flg)
            if blk.oi_raw is not None:
                bytes_written += _atomic_save_npy(ddir / "oi_raw.npy", blk.oi_raw)
            blk.dirty = False
            written_days.append(blk.day_key)
            if reload_mmap:
                blk.f32 = np.load(ddir / "f32.npy", mmap_mode="r")
                blk.lag = np.load(ddir / "lag.npy", mmap_mode="r")
                blk.flg = np.load(ddir / "flg.npy", mmap_mode="r")
                if blk.oi_raw is not None:
                    blk.oi_raw = np.load(ddir / "oi_raw.npy", mmap_mode="r")

        if written_days or not (self.cache_dir / "meta.json").exists():
            self.generation += 1
            existing_keys = set(self.meta.get("day_keys") or [])
            existing_keys.update(written_days)
            self.meta["day_keys"] = sorted(existing_keys)
            self.meta["n_coins"] = self.n_coins
            self.meta["n_bars"] = self.n_bars
            self.meta["generation"] = self.generation
            _atomic_write_json(self.cache_dir / "symbols.json", self.symbols)
            _atomic_write_json(self.cache_dir / "meta.json", self.meta)
        return written_days, bytes_written

    def save(self) -> None:
        """Persist dirty days (and metadata on first save)."""
        self.save_dirty(reload_mmap=False)

    def reload_mmap(self) -> None:
        """Re-open loaded day blocks read-only via mmap (lowers RSS before fork)."""
        for blk in self._days.values():
            ddir = self._day_dir(blk.day_key)
            if (ddir / "f32.npy").exists():
                blk.f32 = np.load(ddir / "f32.npy", mmap_mode="r")
                blk.lag = np.load(ddir / "lag.npy", mmap_mode="r")
                blk.flg = np.load(ddir / "flg.npy", mmap_mode="r")
                oi_p = ddir / "oi_raw.npy"
                blk.oi_raw = np.load(oi_p, mmap_mode="r") if oi_p.exists() else None
        self.generation += 1

    # --- DB sync methods (using real pool-safe db_transaction!) ---

    async def sync_initial_day_by_day(
        self,
        db: Any,
        *,
        end_epoch: int,
        start_epoch: int | None = None,
        pause_seconds: float = 0.25,
    ) -> StoreUpdateResult:
        """Build or catch up the 5m store day-by-day with bounded queries & pauses."""
        if start_epoch is None:
            last_sync = self.meta.get("last_synced_epoch")
            if last_sync is not None:
                start_epoch = max(self.t0_epoch, int(last_sync) - 2 * 3600)
            else:
                async with db_transaction(db, readonly=True) as conn:
                    await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                    min_t = await conn.fetchval(FETCH_MIN_5M_TIME_SQL)
                if min_t is None:
                    return StoreUpdateResult()
                min_ep = _to_epoch(min_t)
                assert min_ep is not None
                day_floor = (min_ep // 86400) * 86400
                start_epoch = day_floor
                if self.n_bars == 0:
                    self.meta["t0_epoch"] = day_floor

        day_start = (int(start_epoch) // 86400) * 86400
        end_excl = ((int(end_epoch) // BAR_SEC) + 1) * BAR_SEC
        total = StoreUpdateResult()

        cur = day_start
        days_fetched = 0
        while cur < end_excl:
            nxt = min(cur + 86400, end_excl)
            t_lo = datetime.fromtimestamp(cur, tz=UTC)
            t_hi = datetime.fromtimestamp(nxt, tz=UTC)
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await conn.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)
            upd = self.apply_rows(rows)
            total.rows_applied += upd.rows_applied
            total.cells_changed += upd.cells_changed
            total.new_symbols.extend(upd.new_symbols)
            if upd.dirty_disk:
                w_days, w_bytes = self.save_dirty(reload_mmap=True)
                total.days_written.extend(w_days)
                total.bytes_written += w_bytes
                total.dirty_disk = True
            days_fetched += 1
            cur = nxt
            if cur < end_excl and pause_seconds > 0:
                await asyncio.sleep(pause_seconds)

        self.meta["last_synced_epoch"] = int(end_epoch)
        self.save_dirty(reload_mmap=True)
        log.info(
            "library_match_store_synced",
            days_fetched=days_fetched,
            rows=total.rows_applied,
            days_written=len(total.days_written),
            bytes_written=total.bytes_written,
            n_coins=self.n_coins,
            n_bars=self.n_bars,
            new_symbols=len(total.new_symbols),
        )
        return total

    async def refresh_before_scan(
        self,
        db: Any,
        bar_epoch: int,
        *,
        lookback_hours: int = 2,
    ) -> StoreUpdateResult:
        """Refresh ONLY the last 2 hours before each 5m scan (Review 1 #2 & #3).

        Never scans older compressed chunks; only writes day file(s) where at
        least one cell actually changed.
        """
        recent_lo = max(self.t0_epoch, int(bar_epoch) - lookback_hours * 3600)
        recent_hi = int(bar_epoch) + BAR_SEC
        t_lo = datetime.fromtimestamp(recent_lo, tz=UTC)
        t_hi = datetime.fromtimestamp(recent_hi, tz=UTC)

        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            recent_rows = await conn.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)

        res = self.apply_rows(recent_rows)
        self.meta["last_synced_epoch"] = max(
            int(self.meta.get("last_synced_epoch") or 0), int(bar_epoch)
        )
        if res.dirty_disk:
            w_days, w_bytes = self.save_dirty(reload_mmap=True)
            res.days_written = w_days
            res.bytes_written = w_bytes
        return res

    async def sync_revisions_day_by_day(
        self,
        db: Any,
        *,
        before_epoch: int,
        pause_seconds: float = 0.25,
    ) -> StoreUpdateResult:
        """Daily low-priority sweep of past days, one day per query with pauses.

        Replaces per-scan full-history ``updated_at`` queries (Review 1 #2).
        Writes only days where historical values actually changed.
        """
        total = StoreUpdateResult()
        if self.n_bars == 0:
            return total
        end_day_ep = (int(before_epoch) // 86400) * 86400
        cur = (self.t0_epoch // 86400) * 86400
        while cur < end_day_ep:
            nxt = min(cur + 86400, end_day_ep)
            t_lo = datetime.fromtimestamp(cur, tz=UTC)
            t_hi = datetime.fromtimestamp(nxt, tz=UTC)
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await conn.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)
            upd = self.apply_rows(rows, track_revised_before_epoch=end_day_ep)
            total.rows_applied += upd.rows_applied
            total.cells_changed += upd.cells_changed
            total.revised_old_bars.extend(upd.revised_old_bars)
            total.new_symbols.extend(upd.new_symbols)
            if upd.dirty_disk:
                w_days, w_bytes = self.save_dirty(reload_mmap=True)
                total.days_written.extend(w_days)
                total.bytes_written += w_bytes
                total.dirty_disk = True
            cur = nxt
            if cur < end_day_ep and pause_seconds > 0:
                await asyncio.sleep(pause_seconds)
        return total


def estimate_store_daily_growth_bytes(n_coins: int) -> int:
    """Exact disk/mmap footprint added to the 5m store per day."""
    bytes_per_bar_per_coin = (
        N_FLOAT_FIELDS * 4 + N_LAG_FIELDS * 4 + N_FLAG_FIELDS * 1
    )
    return int(n_coins) * BARS_PER_DAY * bytes_per_bar_per_coin

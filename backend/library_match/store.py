"""Day-partitioned, vectorized, concurrent-safe 5m market feature store.

Design invariants:
  - Data is stored on disk as UTC day directories ``days/<YYYY-MM-DD>/`` with
    3 compact arrays: ``f32.npy`` ``(day_coins, 288, 23)``, ``lag.npy``
    ``(day_coins, 288, 3)``, and ``flg.npy`` ``(day_coins, 288, 2)``.
  - ``apply_rows`` is fully vectorized over column arrays (no per-row Python
    cleaning/comparison loop), matching the audited per-row semantics to the
    exact bit.
  - Live 5-minute scans query ONLY the last 2 hours from ``bn.market_features_5m``
    and write ONLY day files where at least one cell actually changed.
  - Daily older-day revision sweep runs once per day before the library build,
    one day per query with pauses, fetching ONLY rows with
    ``updated_at > last_revision_sweep_at`` after the first full sweep
    (persisting ``last_revision_sweep_at`` only after the sweep completes).
  - Concurrent scanner + builder writes are serialized via an exclusive
    ``fcntl.flock`` on ``.store.lock`` with re-read and monotonic merge of
    ``meta.json``, ``symbols.json``, and any concurrently updated day files.
  - Historical OI shift applies strictly on ``[1794787200, 1797811200)`` with
    boundary ``2026-12-20 23:55 UTC`` set to ``NaN``.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import operator
import os
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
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
_EPOCH_SENTINEL = -(1 << 62)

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

_FLOAT_DB_COLS: tuple[str, ...] = (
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
    "basis_mark_index_bps_avg",
    "basis_mark_index_bps_last",
    "basis_mark_index_bps_min",
    "basis_mark_index_bps_max",
    "account_ls_ratio",
    "top_position_ls_ratio",
    "top_account_ls_ratio",
    "spot_volume_usd",
    "spot_trades",
    "spot_delta_usd",
    "spot_share",
    "spot_premium",
)
_LAG_KNOWN_AT_COLS: tuple[str, ...] = (
    "account_ls_known_at",
    "top_position_ls_known_at",
    "top_account_ls_known_at",
)
_STATUS_COLS: tuple[str, ...] = (
    "oi_status",
    "trade_status",
    "funding_status",
    "basis_status",
    "spot_status",
)
_EXTRACT_CHUNK = 4096

# Extract epoch seconds in Postgres to avoid constructing 735k datetime objects/day
_SELECT_COLUMNS = """
    symbol,
    floor(extract(epoch FROM time))::bigint AS time,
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
    floor(extract(epoch FROM account_ls_known_at))::bigint AS account_ls_known_at,
    top_position_ls_ratio,
    floor(extract(epoch FROM top_position_ls_known_at))::bigint
        AS top_position_ls_known_at,
    top_account_ls_ratio,
    floor(extract(epoch FROM top_account_ls_known_at))::bigint
        AS top_account_ls_known_at,
    spot_status,
    spot_volume_usd,
    spot_delta_usd,
    spot_trades,
    spot_share,
    spot_premium,
    floor(extract(epoch FROM updated_at))::bigint AS updated_at
"""

FETCH_5M_RANGE_SQL = f"""
SELECT {_SELECT_COLUMNS}
FROM bn.market_features_5m
WHERE time >= $1::timestamptz
  AND time < $2::timestamptz
ORDER BY time ASC, symbol ASC
"""

FETCH_5M_RANGE_UPDATED_SQL = f"""
SELECT {_SELECT_COLUMNS}
FROM bn.market_features_5m
WHERE time >= $1::timestamptz
  AND time < $2::timestamptz
  AND updated_at > $3::timestamptz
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


def _same_f32_vec(old: np.ndarray, new: np.ndarray) -> np.ndarray:
    """Bit-identical vectorized version of ``_same_f32``."""
    o64 = old.astype(np.float64)
    n64 = new.astype(np.float64)
    o_nan = np.isnan(o64)
    n_nan = np.isnan(n64)
    both_nan = o_nan & n_nan
    either_nan = o_nan | n_nan
    with np.errstate(invalid="ignore"):
        tol = 1e-6 * np.maximum(1.0, np.maximum(np.abs(o64), np.abs(n64)))
        close = (~either_nan) & (np.abs(o64 - n64) <= tol)
    return both_nan | close


def _max_opt(a: Any, b: Any) -> int | None:
    vals = [int(x) for x in (a, b) if x is not None]
    return max(vals) if vals else None


def _col_to_epoch_i64(col: Sequence[Any], n: int) -> tuple[np.ndarray, np.ndarray]:
    """Convert a column of int/float/datetime/str/None into ``(i64, valid_mask)``."""
    sample = None
    for v in col:
        if v is not None:
            sample = v
            break
    if sample is None:
        return np.full(n, _EPOCH_SENTINEL, dtype=np.int64), np.zeros(n, dtype=np.bool_)

    if isinstance(sample, (int, np.integer)):
        try:
            ep = np.fromiter(
                (_EPOCH_SENTINEL if v is None else int(v) for v in col),
                dtype=np.int64,
                count=n,
            )
            return ep, ep != _EPOCH_SENTINEL
        except (TypeError, ValueError):
            pass
    elif isinstance(sample, datetime):
        try:
            ep = np.fromiter(
                (_EPOCH_SENTINEL if v is None else int(v.timestamp()) for v in col),
                dtype=np.int64,
                count=n,
            )
            return ep, ep != _EPOCH_SENTINEL
        except (TypeError, ValueError, AttributeError):
            pass

    ep = np.fromiter(
        (_EPOCH_SENTINEL if (e := _to_epoch(v)) is None else e for v in col),
        dtype=np.int64,
        count=n,
    )
    return ep, ep != _EPOCH_SENTINEL


def _row_col_accessor(first: Any, col_names: Sequence[str]) -> Any:
    """Build a C-level ``operator.itemgetter`` for dict or positional Record rows."""
    if not isinstance(first, dict) and hasattr(first, "keys"):
        keys = list(first.keys())
        if len(keys) == len(first):
            key_to_pos = {k: i for i, k in enumerate(keys)}
            idxs = tuple(key_to_pos[c] for c in col_names)
            return operator.itemgetter(*idxs)
    return operator.itemgetter(*col_names)


def _row_single_key(first: Any, col_name: str) -> Any:
    """Return positional int index for Record-like rows, else column name."""
    if not isinstance(first, dict) and hasattr(first, "keys"):
        keys = list(first.keys())
        if len(keys) == len(first):
            for i, k in enumerate(keys):
                if k == col_name:
                    return i
    return col_name


def _extract_epoch_col(
    rows: Sequence[Any], key: Any, n: int, *, optional_dict: bool = False
) -> tuple[np.ndarray, np.ndarray]:
    """Extract a single epoch column into ``(i64[n], valid[n])``."""
    if optional_dict and isinstance(rows[0], dict) and key not in rows[0]:
        col = [r.get(key) for r in rows]
        return _col_to_epoch_i64(col, n)
    ig = operator.itemgetter(key)
    # Fast path for numeric/None epochs (e.g. bigint from SQL)
    sample = None
    for r in rows:
        v = ig(r)
        if v is not None:
            sample = v
            break
    if sample is None:
        return np.full(n, _EPOCH_SENTINEL, dtype=np.int64), np.zeros(n, dtype=np.bool_)
    if isinstance(sample, (int, float, np.integer, np.floating)):
        try:
            f64 = np.fromiter(map(ig, rows), dtype=np.float64, count=n)
            ok = np.isfinite(f64)
            ep = np.full(n, _EPOCH_SENTINEL, dtype=np.int64)
            ep[ok] = f64[ok].astype(np.int64)
            return ep, ok
        except (TypeError, ValueError):
            pass
    if isinstance(sample, datetime):
        try:
            ep = np.fromiter(
                (
                    _EPOCH_SENTINEL if v is None else int(v.timestamp())
                    for v in map(ig, rows)
                ),
                dtype=np.int64,
                count=n,
            )
            return ep, ep != _EPOCH_SENTINEL
        except (TypeError, ValueError, AttributeError):
            pass
    ep = np.fromiter(
        (_EPOCH_SENTINEL if (e := _to_epoch(v)) is None else e for v in map(ig, rows)),
        dtype=np.int64,
        count=n,
    )
    return ep, ep != _EPOCH_SENTINEL


def _extract_epoch_matrix(
    rows: Sequence[Any], col_names: Sequence[str], n: int
) -> tuple[np.ndarray, np.ndarray]:
    """Extract multiple epoch columns in one cache-friendly chunked pass."""
    k = len(col_names)
    ig = _row_col_accessor(rows[0], col_names)
    f64 = np.empty((n, k), dtype=np.float64)
    try:
        for s in range(0, n, _EXTRACT_CHUNK):
            e = min(s + _EXTRACT_CHUNK, n)
            f64[s:e] = list(map(ig, rows[s:e]))
        ok = np.isfinite(f64)
        ep = np.full((n, k), _EPOCH_SENTINEL, dtype=np.int64)
        ep[ok] = f64[ok].astype(np.int64)
        return ep, ok
    except (TypeError, ValueError):
        ep = np.full((n, k), _EPOCH_SENTINEL, dtype=np.int64)
        ok = np.zeros((n, k), dtype=np.bool_)
        for j, cname in enumerate(col_names):
            c_key = _row_single_key(rows[0], cname)
            ep[:, j], ok[:, j] = _extract_epoch_col(rows, c_key, n)
        return ep, ok


def _extract_float_matrix(rows: Sequence[Any], n: int) -> np.ndarray:
    """Extract all 23 float columns directly into ``(n, 23)`` float64 in C."""
    ig = _row_col_accessor(rows[0], _FLOAT_DB_COLS)
    out = np.empty((n, N_FLOAT_FIELDS), dtype=np.float64)
    for s in range(0, n, _EXTRACT_CHUNK):
        e = min(s + _EXTRACT_CHUNK, n)
        chunk = list(map(ig, rows[s:e]))
        try:
            out[s:e] = chunk
        except (TypeError, ValueError):
            for idx_in_c, tup in enumerate(chunk):
                out[s + idx_in_c] = [_to_float(v) for v in tup]
    out[~np.isfinite(out)] = np.nan
    return out


def _pack_status_tuple(tup: tuple[Any, Any, Any, Any, Any]) -> int:
    oi_s, tr_s, fn_s, bs_s, sp_s = tup
    oi_c = 1 if oi_s == "VALID" else 0
    tr_c = 1 if tr_s == "VALID" else (2 if tr_s == "ZERO" else 0)
    fn_c = 1 if fn_s == "VALID" else 0
    bs_c = 1 if bs_s == "VALID" else 0
    sp_c = (
        1
        if sp_s == "VALID"
        else (2 if sp_s == "ZERO" else (0 if sp_s == "NO_SPOT_PAIR" else 3))
    )
    return oi_c | (tr_c << 1) | (fn_c << 3) | (bs_c << 4) | (sp_c << 5)


class _StatusPackCache(dict):
    """Auto-populating 5-status-tuple -> packed uint8 cache (O(1) C dict lookup)."""

    def __missing__(self, key: tuple[Any, Any, Any, Any, Any]) -> int:
        val = _pack_status_tuple(key)
        if len(self) < 4096:
            self[key] = val
        return val


_STATUS_PACK_CACHE: dict[tuple[Any, Any, Any, Any, Any], int] = _StatusPackCache()


def _extract_status_codes(
    rows: Sequence[Any], n: int
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Extract all 5 status columns in one cache-friendly pass via packed uint8."""
    ig = _row_col_accessor(rows[0], _STATUS_COLS)
    packed = np.fromiter(
        map(_STATUS_PACK_CACHE.__getitem__, map(ig, rows)),
        dtype=np.uint8,
        count=n,
    )
    oi_c = packed & np.uint8(1)
    tr_c = (packed >> np.uint8(1)) & np.uint8(3)
    fn_c = (packed >> np.uint8(3)) & np.uint8(1)
    bs_c = (packed >> np.uint8(4)) & np.uint8(1)
    sp_c = (packed >> np.uint8(5)) & np.uint8(3)
    return oi_c, tr_c, fn_c, bs_c, sp_c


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
    loaded_ino: int | None = None
    dirty_mask: np.ndarray | None = None  # (day_coins, 288) bool of cells we modified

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
            if self.dirty_mask is not None:
                nm = np.zeros((target_c, BARS_PER_DAY), dtype=np.bool_)
                if cur_c > 0:
                    nm[:cur_c] = self.dirty_mask
                self.dirty_mask = nm
        else:
            if not self.f32.flags.writeable:
                self.f32 = np.array(self.f32, copy=True)
            if not self.lag.flags.writeable:
                self.lag = np.array(self.lag, copy=True)
            if not self.flg.flags.writeable:
                self.flg = np.array(self.flg, copy=True)
            if self.oi_raw is not None and not self.oi_raw.flags.writeable:
                self.oi_raw = np.array(self.oi_raw, copy=True)
        if self.dirty_mask is None:
            self.dirty_mask = np.zeros((target_c, BARS_PER_DAY), dtype=np.bool_)

    def mark_cells_dirty(self, c_idx: np.ndarray, off_idx: np.ndarray) -> None:
        if self.dirty_mask is None or self.dirty_mask.shape[0] < self.f32.shape[0]:
            nm = np.zeros((self.f32.shape[0], BARS_PER_DAY), dtype=np.bool_)
            if self.dirty_mask is not None:
                nm[: self.dirty_mask.shape[0]] = self.dirty_mask
            self.dirty_mask = nm
        self.dirty_mask[c_idx, off_idx] = True
        self.dirty = True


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

    @contextmanager
    def _file_lock(self, *, shared: bool = False) -> Iterator[None]:
        """Process-level advisory file lock serializing store metadata/day writes."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        lock_path = self.cache_dir / ".store.lock"
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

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
            "last_revision_sweep_at": None,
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
        """Load a consistent store snapshot under shared flock + generation check."""
        cache_dir = Path(cache_dir)
        lock_path = cache_dir / ".store.lock"
        last_err: Exception | None = None
        for attempt in range(max_retries):
            fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
                meta_before = json.loads(
                    (cache_dir / "meta.json").read_text(encoding="utf-8")
                )
                gen_before = int(meta_before.get("generation") or 0)
                store = cls.load(cache_dir, mmap=mmap, cutoff_epoch=cutoff_epoch)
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
            finally:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)
            time.sleep(retry_sleep_sec)
        if last_err is not None:
            raise last_err
        return cls.load(cache_dir, mmap=mmap, cutoff_epoch=cutoff_epoch)

    def sync_from_disk_if_changed(self) -> list[str]:
        """Pick up metadata, new symbols, or day files written by another process."""
        meta_path = self.cache_dir / "meta.json"
        if not meta_path.exists():
            return []
        with self._file_lock(shared=True):
            try:
                disk_meta = json.loads(meta_path.read_text(encoding="utf-8"))
                disk_gen = int(disk_meta.get("generation") or 0)
            except (OSError, ValueError):
                return []
            if disk_gen <= self.generation:
                return []
            disk_syms = json.loads(
                (self.cache_dir / "symbols.json").read_text(encoding="utf-8")
            )
            self.symbols = list(disk_syms)
            self.sym_to_idx = {s: i for i, s in enumerate(self.symbols)}
            self.meta = dict(disk_meta)
            self.generation = disk_gen

            changed_days: list[str] = []
            for d_idx in list(self._days.keys()):
                blk = self._days[d_idx]
                if blk.dirty:
                    continue
                f32_p = self._day_dir(blk.day_key) / "f32.npy"
                if f32_p.exists():
                    cur_ino = f32_p.stat().st_ino
                    if blk.loaded_ino != cur_ino:
                        del self._days[d_idx]
                        changed_days.append(blk.day_key)
            return changed_days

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
            loaded_ino=f32_p.stat().st_ino,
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

    # --- Fast point & window accessors ---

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
                out[pos - s : pos - s + take] = blk.flg[coin_idx, off : off + take, gi]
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
            blk.mark_cells_dirty(
                np.full(take, coin_idx, dtype=np.intp),
                np.arange(off, off + take, dtype=np.intp),
            )
            pos += take
        self.generation += 1

    # --- Vectorized OI shift & row application ---

    def _recompute_oi_shift_for_days(
        self, touched_days: set[int], touched_coins: np.ndarray
    ) -> None:
        """Vectorized OI shift strictly on [OI_SHIFT_START, OI_SHIFT_END).

        Bar ``OI_SHIFT_END - BAR_SEC`` (2026-12-20 23:55 UTC) is ALWAYS NaN.
        """
        i_start = (OI_SHIFT_START - self.t0_epoch) // BAR_SEC
        i_end = (OI_SHIFT_END - self.t0_epoch) // BAR_SEC
        if i_end <= i_start or not touched_days or touched_coins.size == 0:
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
            coins = touched_coins[touched_coins < blk.f32.shape[0]]
            if coins.size == 0:
                continue

            off_lo = max(0, i_start - d_lo_bar)
            off_hi = min(BARS_PER_DAY, i_end - d_lo_bar)
            width = off_hi - off_lo
            target = np.full((coins.size, width), np.nan, dtype=np.float32)

            # Interior bars borrow oi_raw[c, off + 1] within the same day
            in_hi = min(off_hi, BARS_PER_DAY - 1)
            if in_hi > off_lo:
                target[:, : in_hi - off_lo] = blk.oi_raw[coins, off_lo + 1 : in_hi + 1]

            # Last bar of day (off == 287) borrows bar 0 of day d+1 unless boundary
            if off_hi == BARS_PER_DAY and (d_lo_bar + BARS_PER_DAY - 1) < (i_end - 1):
                nxt_blk = self._load_day_if_exists(d + 1)
                if nxt_blk is not None and nxt_blk.oi_raw is not None:
                    valid_n = coins < nxt_blk.oi_raw.shape[0]
                    if np.any(valid_n):
                        target[valid_n, -1] = nxt_blk.oi_raw[coins[valid_n], 0]

            # Boundary bar 2026-12-20 23:55 UTC (i_end - 1) is ALWAYS NaN
            if d_lo_bar + off_lo <= i_end - 1 < d_lo_bar + off_hi:
                target[:, (i_end - 1) - d_lo_bar - off_lo] = np.nan

            old_slice = blk.f32[coins, off_lo:off_hi, oi_col]
            diff = ~_same_f32_vec(old_slice, target)
            if np.any(diff):
                blk.f32[coins, off_lo:off_hi, oi_col] = target
                ci_local, oi_local = np.nonzero(diff)
                blk.mark_cells_dirty(coins[ci_local], off_lo + oi_local)

    def apply_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        track_revised_before_epoch: int | None = None,
    ) -> StoreUpdateResult:
        """Vectorized row application into ONLY touched day blocks.

        Matches the audited per-row semantics to the exact bit, including
        ``cells_changed``, ``revised_old_bars``, ``new_symbols``, OI shift, and
        boundary bar ``2026-12-20 23:55 UTC`` NaN.
        """
        result = StoreUpdateResult()
        n_raw = len(rows)
        if n_raw == 0:
            return result

        first = rows[0]
        time_key = _row_single_key(first, "time")
        t_ep, t_valid_mask = _extract_epoch_col(rows, time_key, n_raw)
        bidx_all = (t_ep - self.t0_epoch) // BAR_SEC
        keep_mask = t_valid_mask & (bidx_all >= 0)
        if not np.any(keep_mask):
            return result

        if bool(np.all(keep_mask)):
            kept_rows: Sequence[Any] = rows
            n = n_raw
            bidx = bidx_all
        else:
            keep_idx = np.flatnonzero(keep_mask)
            kept_rows = [rows[i] for i in keep_idx.tolist()]
            n = int(keep_idx.size)
            bidx = bidx_all[keep_idx]
            first = kept_rows[0]

        bar_t = self.t0_epoch + bidx * BAR_SEC

        # Extract updated_at watermark
        has_upd_col = (
            "updated_at" in first
            if isinstance(first, dict)
            else hasattr(first, "keys") and "updated_at" in first.keys()
        )
        if has_upd_col:
            upd_key = _row_single_key(first, "updated_at")
            upd_ep, upd_valid = _extract_epoch_col(
                kept_rows, upd_key, n, optional_dict=True
            )
            if np.any(upd_valid):
                result.max_updated_at_epoch = int(np.max(upd_ep[upd_valid]))
        elif isinstance(first, dict):
            upd_ep, upd_valid = _extract_epoch_col(
                kept_rows, "updated_at", n, optional_dict=True
            )
            if np.any(upd_valid):
                result.max_updated_at_epoch = int(np.max(upd_ep[upd_valid]))

        # Extract symbols & append new symbols in sorted order (matching reference)
        sym_key = _row_single_key(first, "symbol")
        raw_syms = list(map(operator.itemgetter(sym_key), kept_rows))
        syms_list = (
            raw_syms if isinstance(raw_syms[0], str) else [str(s) for s in raw_syms]
        )
        sym_to_idx = self.sym_to_idx
        new_syms = sorted({s for s in syms_list if s not in sym_to_idx})
        for s in new_syms:
            sym_to_idx[s] = len(self.symbols)
            self.symbols.append(s)
        result.new_symbols = new_syms

        max_bar = int(np.max(bidx))
        if max_bar + 1 > int(self.meta.get("n_bars") or 0):
            self.meta["n_bars"] = max_bar + 1
        self.meta["n_coins"] = self.n_coins

        coin_idx = np.fromiter(
            map(sym_to_idx.__getitem__, syms_list), dtype=np.int32, count=n
        )

        # --- Bulk column extraction into contiguous NumPy arrays ---
        raw_f = _extract_float_matrix(kept_rows, n)
        oi_c, tr_c, fn_c, bs_c, sp_c = _extract_status_codes(kept_rows, n)
        ka_ep, ka_ok = _extract_epoch_matrix(kept_rows, _LAG_KNOWN_AT_COLS, n)

        # --- Vectorized cleaning rules on (n, 23) float64 ---
        new_l = np.full((n, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32)
        new_g = np.zeros((n, N_FLAG_FIELDS), dtype=np.uint8)

        with np.errstate(invalid="ignore"):
            # Prices (0..3): must be finite > 0
            p_slice = raw_f[:, :4]
            p_slice[p_slice <= 0.0] = np.nan

            # OI (4): VALID & finite > 0
            oi_col = raw_f[:, 4]
            oi_bad = (oi_c != 1) | ~(oi_col > 0.0)
            oi_col[oi_bad] = np.nan
            oi_clean = oi_col.astype(np.float32)

            i_start = (OI_SHIFT_START - self.t0_epoch) // BAR_SEC
            i_end = (OI_SHIFT_END - self.t0_epoch) // BAR_SEC
            in_oi_shift = (bidx >= i_start) & (bidx < i_end)
            oi_col[in_oi_shift] = np.nan

            # Perp trades (5..8): ZERO -> 0.0 for vol/tc/delta, NaN for avg_trade_size
            t_zero = tr_c == 2
            t_strict = tr_c == 1
            t_valid = tr_c != 0

            v5 = raw_f[:, 5]
            v5[(~t_valid) | (v5 < 0.0)] = np.nan
            v5[t_zero] = 0.0

            v6 = raw_f[:, 6]
            v6[(~t_valid) | (v6 < 0.0)] = np.nan
            v6[t_zero] = 0.0

            v7 = raw_f[:, 7]
            v7[(~t_strict) | (v7 < 0.0)] = np.nan

            v8 = raw_f[:, 8]
            v8[~t_valid] = np.nan
            v8[t_zero] = 0.0

            # Funding (9..10)
            f_bad = fn_c != 1
            raw_f[f_bad, 9] = np.nan
            v10 = raw_f[:, 10]
            v10[f_bad | (v10 <= 0.0)] = np.nan

            # Basis (11..14)
            raw_f[bs_c != 1, 11:15] = np.nan

            # Ratios + known_at lags (15..17, lag 0..2)
            for li in range(N_LAG_FIELDS):
                rv = raw_f[:, 15 + li]
                r_ok = np.isfinite(rv) & (rv > 0.0) & ka_ok[:, li]
                rv[~r_ok] = np.nan
                if np.any(r_ok):
                    diff_s = np.clip(
                        ka_ep[r_ok, li] - bar_t[r_ok], -1_000_000, 1_999_999_999
                    )
                    new_l[r_ok, li] = diff_s.astype(np.int32)

            # Spot (18..22, flag 1)
            s_zero = sp_c == 2
            s_valid = (sp_c == 1) | s_zero
            new_g[:, 1] = np.where(s_valid, 1, np.where(sp_c == 0, 0, 2)).astype(
                np.uint8
            )

            v18 = raw_f[:, 18]
            v18[(~s_valid) | (v18 < 0.0)] = np.nan
            v18[s_zero] = 0.0

            v19 = raw_f[:, 19]
            v19[(~s_valid) | (v19 < 0.0)] = np.nan
            v19[s_zero] = 0.0

            v20 = raw_f[:, 20]
            v20[~s_valid] = np.nan
            v20[s_zero] = 0.0

            raw_f[~s_valid, 21:23] = np.nan

        new_f = raw_f.astype(np.float32)
        new_g[:, 0] = np.isfinite(new_f[:, 3]).astype(np.uint8)

        # --- Per-day vectorized diff & indexed assignment ---
        day_arr = (bidx // BARS_PER_DAY).astype(np.int32)
        off_arr = (bidx % BARS_PER_DAY).astype(np.int32)
        _, first_day_idx = np.unique(day_arr, return_index=True)
        unique_days = day_arr[np.sort(first_day_idx)]

        shift_days_touched: set[int] = set()
        shift_coins_parts: list[np.ndarray] = []

        for d_val in unique_days.tolist():
            d_pos = np.flatnonzero(day_arr == d_val)
            c_d = coin_idx[d_pos]
            off_d = off_arr[d_pos]
            keys = c_d.astype(np.int64) * BARS_PER_DAY + off_d.astype(np.int64)
            s_keys = np.sort(keys)
            has_dups = bool(s_keys.size > 1 and np.any(s_keys[1:] == s_keys[:-1]))

            if not has_dups:
                self._apply_day_vectorized(
                    d_val,
                    d_pos,
                    c_d,
                    off_d,
                    bar_t,
                    new_f,
                    new_l,
                    new_g,
                    oi_clean,
                    in_oi_shift,
                    syms_list,
                    track_revised_before_epoch,
                    result,
                    shift_days_touched,
                    shift_coins_parts,
                )
            else:
                # Duplicate (coin, bar) in same batch: preserve exact arrival order
                self._apply_day_with_duplicates(
                    d_val,
                    d_pos,
                    c_d,
                    off_d,
                    bar_t,
                    new_f,
                    new_l,
                    new_g,
                    oi_clean,
                    in_oi_shift,
                    syms_list,
                    track_revised_before_epoch,
                    result,
                    shift_days_touched,
                    shift_coins_parts,
                )

        if shift_days_touched and shift_coins_parts:
            all_shift_coins = np.unique(np.concatenate(shift_coins_parts))
            self._recompute_oi_shift_for_days(shift_days_touched, all_shift_coins)

        result.rows_applied = n
        result.dirty_disk = any(b.dirty for b in self._days.values()) or bool(new_syms)
        if result.max_updated_at_epoch is not None:
            prev_u = self.meta.get("last_updated_at_epoch")
            if prev_u is None or result.max_updated_at_epoch > int(prev_u):
                self.meta["last_updated_at_epoch"] = int(result.max_updated_at_epoch)
        return result

    def _apply_day_vectorized(
        self,
        d_idx: int,
        d_pos: np.ndarray,
        c_d: np.ndarray,
        off_d: np.ndarray,
        bar_t: np.ndarray,
        new_f: np.ndarray,
        new_l: np.ndarray,
        new_g: np.ndarray,
        oi_clean: np.ndarray,
        in_oi_shift: np.ndarray,
        syms_list: list[str],
        track_revised_before_epoch: int | None,
        result: StoreUpdateResult,
        shift_days_touched: set[int],
        shift_coins_parts: list[np.ndarray],
    ) -> None:
        blk = self._load_day_if_exists(d_idx)
        nf_d = new_f[d_pos]
        nl_d = new_l[d_pos]
        ng_d = new_g[d_pos]
        oi_d = oi_clean[d_pos]
        sh_d = in_oi_shift[d_pos]

        if blk is None:
            changed = np.ones(d_pos.size, dtype=np.bool_)
        else:
            existing_c = blk.f32.shape[0]
            in_bounds = c_d < existing_c
            changed = ~in_bounds
            if np.any(in_bounds):
                ib = np.flatnonzero(in_bounds)
                cb = c_d[ib]
                ob = off_d[ib]
                old_f = blk.f32[cb, ob]
                old_l = blk.lag[cb, ob]
                old_g = blk.flg[cb, ob]

                same_f = _same_f32_vec(old_f, nf_d[ib])
                sh_ib = sh_d[ib]
                if np.any(sh_ib):
                    same_f[sh_ib, 4] = True
                row_diff = (
                    ~np.all(same_f, axis=1)
                    | np.any(old_l != nl_d[ib], axis=1)
                    | np.any(old_g != ng_d[ib], axis=1)
                )
                if np.any(sh_ib):
                    if blk.oi_raw is not None:
                        old_raw = blk.oi_raw[cb[sh_ib], ob[sh_ib]]
                    else:
                        n_sh = int(np.count_nonzero(sh_ib))
                        old_raw = np.full(n_sh, np.nan, dtype=np.float32)
                    raw_diff = ~_same_f32_vec(old_raw, oi_d[ib][sh_ib])
                    row_diff[sh_ib] |= raw_diff
                changed[ib] = row_diff

        if not np.any(changed):
            return

        chg_local = np.flatnonzero(changed)
        c_chg = c_d[chg_local]
        off_chg = off_d[chg_local]
        sh_chg = sh_d[chg_local]

        if blk is None:
            blk = self._get_or_create_day(d_idx, writable=True)
        else:
            blk.ensure_writable(self.n_coins)
            if self._day_overlaps_oi_shift(d_idx) and blk.oi_raw is None:
                blk.oi_raw = np.array(blk.f32[:, :, 4], dtype=np.float32, copy=True)

        if np.any(sh_chg):
            assert blk.oi_raw is not None
            old_shifted_oi = blk.f32[c_chg[sh_chg], off_chg[sh_chg], 4].copy()
            blk.f32[c_chg, off_chg] = nf_d[chg_local]
            blk.f32[c_chg[sh_chg], off_chg[sh_chg], 4] = old_shifted_oi
            blk.oi_raw[c_chg[sh_chg], off_chg[sh_chg]] = oi_d[chg_local][sh_chg]
            shift_days_touched.add(d_idx)
            shift_coins_parts.append(c_chg[sh_chg])
        else:
            blk.f32[c_chg, off_chg] = nf_d[chg_local]

        blk.lag[c_chg, off_chg] = nl_d[chg_local]
        blk.flg[c_chg, off_chg] = ng_d[chg_local]
        blk.mark_cells_dirty(c_chg, off_chg)
        result.cells_changed += int(chg_local.size)

        if track_revised_before_epoch is not None:
            orig_pos = d_pos[chg_local]
            bt_chg = bar_t[orig_pos]
            rev_mask = bt_chg < track_revised_before_epoch
            if np.any(rev_mask):
                for p_i in orig_pos[rev_mask].tolist():
                    result.revised_old_bars.append((syms_list[p_i], int(bar_t[p_i])))

    def _apply_day_with_duplicates(
        self,
        d_idx: int,
        d_pos: np.ndarray,
        c_d: np.ndarray,
        off_d: np.ndarray,
        bar_t: np.ndarray,
        new_f: np.ndarray,
        new_l: np.ndarray,
        new_g: np.ndarray,
        oi_clean: np.ndarray,
        in_oi_shift: np.ndarray,
        syms_list: list[str],
        track_revised_before_epoch: int | None,
        result: StoreUpdateResult,
        shift_days_touched: set[int],
        shift_coins_parts: list[np.ndarray],
    ) -> None:
        blk = self._load_day_if_exists(d_idx)
        sh_coins: list[int] = []
        for idx_in_day in range(d_pos.size):
            p_i = int(d_pos[idx_in_day])
            c = int(c_d[idx_in_day])
            off = int(off_d[idx_in_day])
            sh = bool(in_oi_shift[p_i])
            nf = new_f[p_i]
            nl = new_l[p_i]
            ng = new_g[p_i]
            oi_c = oi_clean[p_i]

            row_changed = False
            if blk is None or c >= blk.f32.shape[0]:
                row_changed = True
            else:
                same_f = _same_f32_vec(blk.f32[c, off], nf)
                if sh:
                    same_f[4] = True
                if (
                    not bool(np.all(same_f))
                    or not np.array_equal(blk.lag[c, off], nl)
                    or not np.array_equal(blk.flg[c, off], ng)
                ):
                    row_changed = True
                elif sh:
                    old_r = (
                        float(blk.oi_raw[c, off])
                        if blk.oi_raw is not None
                        else float("nan")
                    )
                    if not _same_f32(old_r, float(oi_c)):
                        row_changed = True

            if not row_changed:
                continue

            if blk is None:
                blk = self._get_or_create_day(d_idx, writable=True)
            else:
                blk.ensure_writable(self.n_coins)
                if self._day_overlaps_oi_shift(d_idx) and blk.oi_raw is None:
                    blk.oi_raw = np.array(blk.f32[:, :, 4], dtype=np.float32, copy=True)

            if sh:
                assert blk.oi_raw is not None
                old_oi_sh = blk.f32[c, off, 4]
                blk.f32[c, off] = nf
                blk.f32[c, off, 4] = old_oi_sh
                blk.oi_raw[c, off] = oi_c
                shift_days_touched.add(d_idx)
                sh_coins.append(c)
            else:
                blk.f32[c, off] = nf
            blk.lag[c, off] = nl
            blk.flg[c, off] = ng
            blk.mark_cells_dirty(
                np.array([c], dtype=np.intp), np.array([off], dtype=np.intp)
            )
            result.cells_changed += 1
            if (
                track_revised_before_epoch is not None
                and int(bar_t[p_i]) < track_revised_before_epoch
            ):
                result.revised_old_bars.append((syms_list[p_i], int(bar_t[p_i])))

        if sh_coins:
            shift_coins_parts.append(np.array(sh_coins, dtype=np.int32))

    # --- Concurrent-safe locked persistence ---

    def _remap_and_merge_day_for_save(
        self,
        blk: DayBlock,
        local_to_merged: np.ndarray,
        merged_n_coins: int,
        need_remap: bool,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray | None]:
        """Prepare a dirty DayBlock for disk write, merging any concurrent changes."""
        ddir = self._day_dir(blk.day_key)
        f32_p = ddir / "f32.npy"
        disk_changed = f32_p.exists() and (
            blk.loaded_ino is None or f32_p.stat().st_ino != blk.loaded_ino
        )

        # If neither remapped nor modified concurrently on disk, write directly
        if not need_remap and not disk_changed:
            return blk.f32, blk.lag, blk.flg, blk.oi_raw

        # Start from latest disk version if present, else empty merged-sized buffers
        target_c = max(merged_n_coins, blk.f32.shape[0])
        if f32_p.exists():
            d_f32 = np.load(f32_p)
            d_lag = np.load(ddir / "lag.npy")
            d_flg = np.load(ddir / "flg.npy")
            oi_p = ddir / "oi_raw.npy"
            d_oi = np.load(oi_p) if oi_p.exists() else None
            target_c = max(target_c, int(d_f32.shape[0]))
            out_f = np.full(
                (target_c, BARS_PER_DAY, N_FLOAT_FIELDS), np.nan, dtype=np.float32
            )
            out_l = np.full(
                (target_c, BARS_PER_DAY, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32
            )
            out_g = np.zeros((target_c, BARS_PER_DAY, N_FLAG_FIELDS), dtype=np.uint8)
            dc = d_f32.shape[0]
            out_f[:dc] = d_f32
            out_l[:dc] = d_lag
            out_g[:dc] = d_flg
            if blk.oi_raw is not None or d_oi is not None:
                out_oi: np.ndarray | None = np.full(
                    (target_c, BARS_PER_DAY), np.nan, dtype=np.float32
                )
                if d_oi is not None:
                    out_oi[: d_oi.shape[0]] = d_oi
            else:
                out_oi = None
        else:
            out_f = np.full(
                (target_c, BARS_PER_DAY, N_FLOAT_FIELDS), np.nan, dtype=np.float32
            )
            out_l = np.full(
                (target_c, BARS_PER_DAY, N_LAG_FIELDS), MISSING_LAG, dtype=np.int32
            )
            out_g = np.zeros((target_c, BARS_PER_DAY, N_FLAG_FIELDS), dtype=np.uint8)
            out_oi = (
                np.full((target_c, BARS_PER_DAY), np.nan, dtype=np.float32)
                if blk.oi_raw is not None
                else None
            )

        # Overlay ONLY cells this writer dirtied (or all rows if dirty_mask absent)
        if blk.dirty_mask is not None and np.any(blk.dirty_mask):
            ci_l, off_l = np.nonzero(blk.dirty_mask)
            ci_m = local_to_merged[ci_l]
            out_f[ci_m, off_l] = blk.f32[ci_l, off_l]
            out_l[ci_m, off_l] = blk.lag[ci_l, off_l]
            out_g[ci_m, off_l] = blk.flg[ci_l, off_l]
            if out_oi is not None and blk.oi_raw is not None:
                out_oi[ci_m, off_l] = blk.oi_raw[ci_l, off_l]
        else:
            n_loc = blk.f32.shape[0]
            dst_c = local_to_merged[:n_loc]
            out_f[dst_c] = blk.f32
            out_l[dst_c] = blk.lag
            out_g[dst_c] = blk.flg
            if out_oi is not None and blk.oi_raw is not None:
                out_oi[dst_c] = blk.oi_raw
        return out_f, out_l, out_g, out_oi

    def save_dirty(
        self, *, reload_mmap: bool = True, force_meta: bool = False
    ) -> tuple[list[str], int]:
        """Atomically persist ONLY dirty day blocks under flock + re-read merge."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        written_days: list[str] = []
        bytes_written = 0

        with self._file_lock(shared=False):
            meta_path = self.cache_dir / "meta.json"
            syms_path = self.cache_dir / "symbols.json"
            disk_meta: dict[str, Any] = {}
            disk_syms: list[str] = []
            if meta_path.exists():
                disk_meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if syms_path.exists():
                disk_syms = json.loads(syms_path.read_text(encoding="utf-8"))

            # Merge symbols monotonically (preserve disk append-only order)
            disk_sym_set = set(disk_syms)
            merged_syms = list(disk_syms) + [
                s for s in self.symbols if s not in disk_sym_set
            ]
            merged_sym_to_idx = {s: i for i, s in enumerate(merged_syms)}
            local_to_merged = np.array(
                [merged_sym_to_idx[s] for s in self.symbols], dtype=np.intp
            )
            need_remap = bool(
                len(self.symbols) > 0
                and not np.array_equal(
                    local_to_merged, np.arange(len(self.symbols), dtype=np.intp)
                )
            )
            has_new_syms = len(merged_syms) > len(disk_syms)

            for d_idx, blk in sorted(self._days.items()):
                if not blk.dirty:
                    continue
                out_f, out_l, out_g, out_oi = self._remap_and_merge_day_for_save(
                    blk, local_to_merged, len(merged_syms), need_remap
                )
                ddir = self._day_dir(blk.day_key)
                bytes_written += _atomic_save_npy(ddir / "f32.npy", out_f)
                bytes_written += _atomic_save_npy(ddir / "lag.npy", out_l)
                bytes_written += _atomic_save_npy(ddir / "flg.npy", out_g)
                if out_oi is not None:
                    bytes_written += _atomic_save_npy(ddir / "oi_raw.npy", out_oi)
                blk.dirty = False
                blk.dirty_mask = None
                blk.loaded_ino = (ddir / "f32.npy").stat().st_ino
                written_days.append(blk.day_key)
                if reload_mmap:
                    blk.f32 = np.load(ddir / "f32.npy", mmap_mode="r")
                    blk.lag = np.load(ddir / "lag.npy", mmap_mode="r")
                    blk.flg = np.load(ddir / "flg.npy", mmap_mode="r")
                    if out_oi is not None:
                        blk.oi_raw = np.load(ddir / "oi_raw.npy", mmap_mode="r")
                else:
                    blk.f32, blk.lag, blk.flg, blk.oi_raw = (
                        out_f,
                        out_l,
                        out_g,
                        out_oi,
                    )

            should_write_meta = (
                bool(written_days)
                or has_new_syms
                or force_meta
                or not meta_path.exists()
            )
            if should_write_meta:
                disk_gen = int(disk_meta.get("generation") or 0)
                new_gen = max(disk_gen, self.generation) + 1
                merged_day_keys = sorted(
                    set(disk_meta.get("day_keys") or [])
                    | set(self.meta.get("day_keys") or [])
                    | set(written_days)
                )
                merged_meta = dict(disk_meta) if disk_meta else dict(self.meta)
                merged_meta.update(
                    {
                        "format": "day_files_v1",
                        "t0_epoch": int(
                            disk_meta.get("t0_epoch", self.meta["t0_epoch"])
                        ),
                        "bar_sec": BAR_SEC,
                        "oi_shift_start": OI_SHIFT_START,
                        "oi_shift_end": OI_SHIFT_END,
                        "n_coins": len(merged_syms),
                        "n_bars": max(
                            int(disk_meta.get("n_bars") or 0),
                            int(self.meta.get("n_bars") or 0),
                        ),
                        "generation": new_gen,
                        "day_keys": merged_day_keys,
                        "last_synced_epoch": _max_opt(
                            disk_meta.get("last_synced_epoch"),
                            self.meta.get("last_synced_epoch"),
                        ),
                        "last_updated_at_epoch": _max_opt(
                            disk_meta.get("last_updated_at_epoch"),
                            self.meta.get("last_updated_at_epoch"),
                        ),
                        "last_revision_sweep_at": _max_opt(
                            disk_meta.get("last_revision_sweep_at"),
                            self.meta.get("last_revision_sweep_at"),
                        ),
                        "last_hourly_revision_sweep_at": _max_opt(
                            disk_meta.get("last_hourly_revision_sweep_at"),
                            self.meta.get("last_hourly_revision_sweep_at"),
                        ),
                    }
                )
                _atomic_write_json(syms_path, merged_syms)
                _atomic_write_json(meta_path, merged_meta)
                self.symbols = merged_syms
                self.sym_to_idx = merged_sym_to_idx
                self.meta = merged_meta
                self.generation = new_gen
                # Drop any non-dirty day blocks whose inode changed on disk
                for d_idx in list(self._days.keys()):
                    b = self._days[d_idx]
                    p = self._day_dir(b.day_key) / "f32.npy"
                    if p.exists() and b.loaded_ino != p.stat().st_ino:
                        del self._days[d_idx]

        return written_days, bytes_written

    def save(self) -> None:
        """Persist dirty days (and metadata on first save)."""
        self.save_dirty(reload_mmap=False)

    def reload_mmap(self) -> None:
        """Re-open loaded day blocks read-only via mmap (lowers RSS before fork)."""
        for blk in self._days.values():
            ddir = self._day_dir(blk.day_key)
            f32_p = ddir / "f32.npy"
            if f32_p.exists():
                blk.f32 = np.load(f32_p, mmap_mode="r")
                blk.lag = np.load(ddir / "lag.npy", mmap_mode="r")
                blk.flg = np.load(ddir / "flg.npy", mmap_mode="r")
                oi_p = ddir / "oi_raw.npy"
                blk.oi_raw = np.load(oi_p, mmap_mode="r") if oi_p.exists() else None
                blk.loaded_ino = f32_p.stat().st_ino
        self.generation += 1

    # --- DB sync methods ---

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
        self.save_dirty(reload_mmap=True, force_meta=True)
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
        """Pick up any disk updates, then refresh ONLY the last 2 hours."""
        self.sync_from_disk_if_changed()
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

    async def refresh_recent_revisions(
        self,
        db: Any,
        bar_epoch: int,
        *,
        days: int = 4,
        overlap_minutes: int = 10,
        pause_seconds: float = 0.05,
        now_epoch: int | None = None,
    ) -> StoreUpdateResult:
        """Hourly late-correction sweep over the last ``days`` UTC days.

        Queries one UTC day at a time via ``FETCH_5M_RANGE_UPDATED_SQL`` using
        ``updated_at > last_successful_hourly_sweep - overlap_minutes``.
        Changes no past decisions; only later bars see revised values.
        """
        total = StoreUpdateResult()
        self.sync_from_disk_if_changed()
        if self.n_bars == 0:
            return total

        sweep_started_at = int(time.time()) if now_epoch is None else int(now_epoch)
        last_sweep = self.meta.get("last_hourly_revision_sweep_at")
        if last_sweep is None:
            last_sweep = self.meta.get("last_revision_sweep_at")
        if last_sweep is not None:
            since_ep = max(0, int(last_sweep) - int(overlap_minutes) * 60)
        else:
            since_ep = max(0, int(bar_epoch) - int(days) * 86400)
        since_dt = datetime.fromtimestamp(since_ep, tz=UTC)

        end_excl = ((int(bar_epoch) // BAR_SEC) + 1) * BAR_SEC
        first_day = max(
            (self.t0_epoch // 86400) * 86400,
            ((int(bar_epoch) - max(0, int(days) - 1) * 86400) // 86400) * 86400,
        )
        cur = first_day
        while cur < end_excl:
            nxt = min(cur + 86400, end_excl)
            t_lo = datetime.fromtimestamp(cur, tz=UTC)
            t_hi = datetime.fromtimestamp(nxt, tz=UTC)
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await conn.fetch(
                    FETCH_5M_RANGE_UPDATED_SQL, t_lo, t_hi, since_dt
                )
            upd = self.apply_rows(rows)
            total.rows_applied += upd.rows_applied
            total.cells_changed += upd.cells_changed
            total.new_symbols.extend(upd.new_symbols)
            if upd.dirty_disk:
                w_days, w_bytes = self.save_dirty(reload_mmap=True)
                total.days_written.extend(w_days)
                total.bytes_written += w_bytes
                total.dirty_disk = True
            cur = nxt
            if cur < end_excl and pause_seconds > 0:
                await asyncio.sleep(pause_seconds)

        self.meta["last_hourly_revision_sweep_at"] = sweep_started_at
        self.save_dirty(reload_mmap=True, force_meta=True)
        return total

    async def sync_revisions_day_by_day(
        self,
        db: Any,
        *,
        before_epoch: int,
        pause_seconds: float = 0.25,
        now_epoch: int | None = None,
    ) -> StoreUpdateResult:
        """Daily low-priority revision sweep: one day per query with pauses.

        First sweep reads all past days; subsequent sweeps fetch ONLY rows with
        ``updated_at > last_revision_sweep_at``. Persists
        ``last_revision_sweep_at`` only after the entire sweep finishes cleanly.
        """
        total = StoreUpdateResult()
        self.sync_from_disk_if_changed()
        if self.n_bars == 0:
            return total

        sweep_started_at = int(time.time()) if now_epoch is None else int(now_epoch)
        last_sweep = self.meta.get("last_revision_sweep_at")
        last_sweep_dt = (
            datetime.fromtimestamp(int(last_sweep), tz=UTC)
            if last_sweep is not None
            else None
        )

        end_day_ep = (int(before_epoch) // 86400) * 86400
        cur = (self.t0_epoch // 86400) * 86400
        while cur < end_day_ep:
            nxt = min(cur + 86400, end_day_ep)
            t_lo = datetime.fromtimestamp(cur, tz=UTC)
            t_hi = datetime.fromtimestamp(nxt, tz=UTC)
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                if last_sweep_dt is None:
                    rows = await conn.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)
                else:
                    rows = await conn.fetch(
                        FETCH_5M_RANGE_UPDATED_SQL, t_lo, t_hi, last_sweep_dt
                    )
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

        # Store sweep watermark ONLY after the entire sweep finished cleanly
        self.meta["last_revision_sweep_at"] = sweep_started_at
        self.save_dirty(reload_mmap=True, force_meta=True)
        return total


def estimate_store_daily_growth_bytes(n_coins: int) -> int:
    """Exact disk/mmap footprint added to the 5m store per day."""
    bytes_per_bar_per_coin = N_FLOAT_FIELDS * 4 + N_LAG_FIELDS * 4 + N_FLAG_FIELDS * 1
    return int(n_coins) * BARS_PER_DAY * bytes_per_bar_per_coin

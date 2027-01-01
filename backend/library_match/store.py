"""Appendable, volume-cached 5-minute market feature store backed by PostgreSQL.

Design invariants (audited engine + live-service rulings):
  - No fixed end date; dynamically appends new bars and newly listed symbols.
    Delisted symbols stay in the store for historical references (their new bars
    have ``bar_present == 0``).
  - Day-by-day initial load from ``bn.market_features_5m`` with explicit time
    bounds, ``statement_timeout``, one day per query, and brief pauses.
  - Historical OI timestamp shift applied ONLY in the derived store on
    ``[1794787200, 1797811200)`` (``2026-11-16 00:00`` to ``2026-12-21 00:00``
    UTC), with boundary bar ``2026-12-20 23:55 UTC`` set to ``NaN`` (zero
    look-ahead).
  - Before each scan, refreshes the last 2 hours (rows are revised by pass 2 /
    late klines / archive ratios) and detects any revised older rows so callers
    can invalidate derived caches.
  - Disk cache uses atomic writes and ``mmap_mode='r'`` loading so forked scan
    workers share pages with minimal RSS.
"""

from __future__ import annotations

import asyncio
import json
import os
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

LAG_FIELDS: tuple[str, ...] = (
    "account_ls_lag",
    "top_position_ls_lag",
    "top_account_ls_lag",
)

FLAG_FIELDS: tuple[str, ...] = (
    "bar_present",  # 1 if close is finite > 0, else 0
    "spot_valid",  # 1 if spot_status in ('VALID','ZERO'), 0 if NO_SPOT_PAIR, 2 other
)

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

FETCH_5M_REVISED_OLD_SQL = f"""
SELECT {_SELECT_COLUMNS}
FROM bn.market_features_5m
WHERE time >= $1::timestamptz
  AND time < $2::timestamptz
  AND updated_at > $3::timestamptz
ORDER BY time ASC, symbol ASC
"""

FETCH_MIN_5M_TIME_SQL = """
SELECT min(time) FROM bn.market_features_5m
"""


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


def _atomic_save_npy(path: Path, arr: np.ndarray) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        np.save(f, arr)
    os.replace(tmp, path)


def _atomic_write_json(path: Path, payload: Any) -> None:
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


@dataclass
class StoreUpdateResult:
    rows_applied: int = 0
    new_symbols: list[str] = field(default_factory=list)
    revised_old_bars: list[tuple[str, int]] = field(default_factory=list)
    max_updated_at_epoch: int | None = None
    dirty_disk: bool = False


@dataclass
class MarketStore:
    """Appendable 5m feature store with mmap-friendly disk cache."""

    cache_dir: Path
    symbols: list[str]
    sym_to_idx: dict[str, int]
    meta: dict[str, Any]
    arrays: dict[str, np.ndarray]
    oi_raw_shift_window: np.ndarray | None = None  # (n_coins, n_shift_bars) float32
    cutoff_bar: int | None = None
    generation: int = 0

    @property
    def n_coins(self) -> int:
        return len(self.symbols)

    @property
    def n_bars(self) -> int:
        return int(self.arrays["close"].shape[1])

    @property
    def t0_epoch(self) -> int:
        return int(self.meta["t0_epoch"])

    def time_to_idx(self, epoch: int) -> int:
        return (int(epoch) - self.t0_epoch) // BAR_SEC

    def idx_to_time(self, idx: int) -> int:
        return self.t0_epoch + int(idx) * BAR_SEC

    @classmethod
    def empty(
        cls,
        cache_dir: Path,
        *,
        t0_epoch: int = DEFAULT_INITIAL_START_EPOCH,
        n_bars: int = 0,
        symbols: Sequence[str] = (),
    ) -> MarketStore:
        """Create an empty writable in-memory store."""
        cache_dir = Path(cache_dir)
        syms = list(symbols)
        sym_to_idx = {s: i for i, s in enumerate(syms)}
        n_coins = len(syms)
        arrays: dict[str, np.ndarray] = {}
        for f in FLOAT_FIELDS:
            arrays[f] = np.full((n_coins, n_bars), np.nan, dtype=np.float32)
        for f in LAG_FIELDS:
            arrays[f] = np.full((n_coins, n_bars), MISSING_LAG, dtype=np.int32)
        arrays["bar_present"] = np.zeros((n_coins, n_bars), dtype=np.uint8)
        arrays["spot_valid"] = np.zeros((n_coins, n_bars), dtype=np.uint8)
        meta: dict[str, Any] = {
            "n_coins": n_coins,
            "n_bars": n_bars,
            "t0_epoch": int(t0_epoch),
            "bar_sec": BAR_SEC,
            "oi_shift_start": OI_SHIFT_START,
            "oi_shift_end": OI_SHIFT_END,
            "last_synced_epoch": None,
            "last_updated_at_epoch": None,
        }
        return cls(
            cache_dir=cache_dir,
            symbols=syms,
            sym_to_idx=sym_to_idx,
            meta=meta,
            arrays=arrays,
        )

    @classmethod
    def load(
        cls,
        cache_dir: Path,
        *,
        mmap: bool = True,
        cutoff_epoch: int | None = None,
    ) -> MarketStore:
        """Load persisted store from disk (mmap_mode='r' by default)."""
        cache_dir = Path(cache_dir)
        symbols = json.loads((cache_dir / "symbols.json").read_text(encoding="utf-8"))
        meta = json.loads((cache_dir / "meta.json").read_text(encoding="utf-8"))
        sym_to_idx = {s: i for i, s in enumerate(symbols)}
        mode = "r" if mmap else None
        arrays: dict[str, np.ndarray] = {}
        for k in ALL_FIELDS:
            arrays[k] = np.load(cache_dir / f"{k}.npy", mmap_mode=mode)

        oi_raw_path = cache_dir / "oi_raw_shift_window.npy"
        oi_raw_shift = (
            np.load(oi_raw_path, mmap_mode=mode) if oi_raw_path.exists() else None
        )

        cutoff_bar = None
        if cutoff_epoch is not None:
            cutoff_bar = (int(cutoff_epoch) - int(meta["t0_epoch"])) // BAR_SEC
            cutoff_bar = max(-1, min(int(meta["n_bars"]) - 1, cutoff_bar))
            arrays = {k: v[:, : cutoff_bar + 1] for k, v in arrays.items()}
        return cls(
            cache_dir=cache_dir,
            symbols=symbols,
            sym_to_idx=sym_to_idx,
            meta=meta,
            arrays=arrays,
            oi_raw_shift_window=oi_raw_shift,
            cutoff_bar=cutoff_bar,
        )

    def _ensure_writable(self) -> None:
        """Copy read-only mmap arrays into writable buffers before mutation."""
        for k in ALL_FIELDS:
            if not self.arrays[k].flags.writeable:
                self.arrays[k] = np.array(self.arrays[k], copy=True)
        if (
            self.oi_raw_shift_window is not None
            and not self.oi_raw_shift_window.flags.writeable
        ):
            self.oi_raw_shift_window = np.array(self.oi_raw_shift_window, copy=True)

    def _shift_bar_bounds(self) -> tuple[int, int]:
        i_start = max(0, (OI_SHIFT_START - self.t0_epoch) // BAR_SEC)
        i_end = max(i_start, (OI_SHIFT_END - self.t0_epoch) // BAR_SEC)
        return i_start, i_end

    def _ensure_shift_buffer(self) -> None:
        i_start, i_end = self._shift_bar_bounds()
        width = max(0, i_end - i_start)
        if width == 0:
            self.oi_raw_shift_window = None
            return
        if self.oi_raw_shift_window is None:
            self.oi_raw_shift_window = np.full(
                (self.n_coins, width), np.nan, dtype=np.float32
            )
            # Backfill from current oi if bars were already populated before buffer
            hi = min(self.n_bars, i_end)
            if hi > i_start and self.n_coins > 0:
                self.oi_raw_shift_window[:, : hi - i_start] = self.arrays["oi"][
                    :, i_start:hi
                ]
        elif self.oi_raw_shift_window.shape != (self.n_coins, width):
            new_buf = np.full((self.n_coins, width), np.nan, dtype=np.float32)
            old_c, old_w = self.oi_raw_shift_window.shape
            new_buf[: min(old_c, self.n_coins), : min(old_w, width)] = (
                self.oi_raw_shift_window[
                    : min(old_c, self.n_coins), : min(old_w, width)
                ]
            )
            self.oi_raw_shift_window = new_buf

    def ensure_capacity(
        self,
        new_symbols: Sequence[str],
        min_n_bars: int,
    ) -> list[str]:
        """Grow coin and/or bar dimensions in place without losing existing data."""
        added: list[str] = []
        for s in new_symbols:
            if s not in self.sym_to_idx:
                self.sym_to_idx[s] = len(self.symbols)
                self.symbols.append(s)
                added.append(s)

        target_coins = len(self.symbols)
        target_bars = max(self.n_bars, int(min_n_bars))
        cur_coins = int(self.arrays["close"].shape[0])
        cur_bars = int(self.arrays["close"].shape[1])

        if target_coins == cur_coins and target_bars == cur_bars:
            return added

        self._ensure_writable()
        for f in FLOAT_FIELDS:
            old = self.arrays[f]
            grown = np.full((target_coins, target_bars), np.nan, dtype=np.float32)
            if cur_coins > 0 and cur_bars > 0:
                grown[:cur_coins, :cur_bars] = old
            self.arrays[f] = grown
        for f in LAG_FIELDS:
            old = self.arrays[f]
            grown = np.full((target_coins, target_bars), MISSING_LAG, dtype=np.int32)
            if cur_coins > 0 and cur_bars > 0:
                grown[:cur_coins, :cur_bars] = old
            self.arrays[f] = grown
        for f in FLAG_FIELDS:
            old = self.arrays[f]
            grown = np.zeros((target_coins, target_bars), dtype=np.uint8)
            if cur_coins > 0 and cur_bars > 0:
                grown[:cur_coins, :cur_bars] = old
            self.arrays[f] = grown

        if self.oi_raw_shift_window is not None:
            self._ensure_shift_buffer()

        self.meta["n_coins"] = target_coins
        self.meta["n_bars"] = target_bars
        return added

    def _recompute_oi_shift(self, coin_indices: set[int] | None = None) -> None:
        """Apply exact OI shift strictly on [OI_SHIFT_START, OI_SHIFT_END).

        Bar ``OI_SHIFT_END - BAR_SEC`` (2026-12-20 23:55 UTC) is ALWAYS set to
        NaN so it never borrows from unshifted 2026-12-21 00:00 UTC.
        """
        i_start, i_end = self._shift_bar_bounds()
        if i_end <= i_start or self.n_bars <= i_start or self.n_coins == 0:
            return
        self._ensure_shift_buffer()
        assert self.oi_raw_shift_window is not None
        width = i_end - i_start
        hi_bar = min(self.n_bars, i_end)
        n_copy = max(0, hi_bar - i_start - 1)
        if coin_indices is None:
            if n_copy > 0:
                self.arrays["oi"][:, i_start : i_start + n_copy] = (
                    self.oi_raw_shift_window[:, 1 : 1 + n_copy]
                )
            if hi_bar >= i_end:
                self.arrays["oi"][:, i_end - 1] = np.nan
            elif hi_bar > i_start:
                # Latest bar inside shift window has no t+300 yet -> NaN
                last_rel = hi_bar - 1 - i_start
                if last_rel + 1 < width:
                    self.arrays["oi"][:, hi_bar - 1] = self.oi_raw_shift_window[
                        :, last_rel + 1
                    ]
                else:
                    self.arrays["oi"][:, hi_bar - 1] = np.nan
        else:
            for c in coin_indices:
                if n_copy > 0:
                    self.arrays["oi"][c, i_start : i_start + n_copy] = (
                        self.oi_raw_shift_window[c, 1 : 1 + n_copy]
                    )
                if hi_bar >= i_end:
                    self.arrays["oi"][c, i_end - 1] = np.nan
                elif hi_bar > i_start:
                    last_rel = hi_bar - 1 - i_start
                    if last_rel + 1 < width:
                        self.arrays["oi"][c, hi_bar - 1] = self.oi_raw_shift_window[
                            c, last_rel + 1
                        ]
                    else:
                        self.arrays["oi"][c, hi_bar - 1] = np.nan

    def apply_rows(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        track_revised_before_epoch: int | None = None,
    ) -> StoreUpdateResult:
        """Apply raw rows from ``bn.market_features_5m`` into the derived arrays.

        Enforces the exact audited cleaning rules (spot ZERO -> 0, trade ZERO -> 0,
        ratio ``known_at`` lag, and OI shift strictly on ``[1794787200, 1797811200)``).
        """
        result = StoreUpdateResult()
        if not rows:
            return result

        parsed: list[tuple[str, int, Mapping[str, Any], int | None]] = []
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
                result.max_updated_at_epoch is None
                or upd > result.max_updated_at_epoch
            ):
                result.max_updated_at_epoch = upd
            parsed.append((sym, bidx, row, upd))

        if not parsed:
            return result

        new_syms = sorted(s for s in seen_syms if s not in self.sym_to_idx)
        result.new_symbols = self.ensure_capacity(new_syms, max_bar_idx + 1)
        self._ensure_writable()

        i_start, i_end = self._shift_bar_bounds()
        touched_shift_coins: set[int] = set()
        a = self.arrays

        for sym, bidx, row, _ in parsed:
            c = self.sym_to_idx[sym]
            bar_t = self.idx_to_time(bidx)
            old_close = float(a["close"][c, bidx])
            old_oi = float(a["oi"][c, bidx])
            old_vol = float(a["volume_usd"][c, bidx])
            old_acc = float(a["account_ls_ratio"][c, bidx])
            old_sp = float(a["spot_volume_usd"][c, bidx])

            # Prices
            for col in ("open", "high", "low", "close"):
                v = _to_float(row[col])
                a[col][c, bidx] = (
                    np.float32(v) if (np.isfinite(v) and v > 0) else np.nan
                )
            close_v = a["close"][c, bidx]
            a["bar_present"][c, bidx] = np.uint8(1 if np.isfinite(close_v) else 0)

            # OI (raw; shifted range stored in oi_raw_shift_window and re-shifted)
            oi_ok = str(row["oi_status"] or "") == "VALID"
            oi_v = _to_float(row["oi"])
            oi_clean = (
                np.float32(oi_v)
                if (oi_ok and np.isfinite(oi_v) and oi_v > 0)
                else np.nan
            )
            if i_start <= bidx < i_end:
                self._ensure_shift_buffer()
                assert self.oi_raw_shift_window is not None
                self.oi_raw_shift_window[c, bidx - i_start] = oi_clean
                touched_shift_coins.add(c)
            else:
                a["oi"][c, bidx] = oi_clean

            # Perp trades
            tstat = str(row["trade_status"] or "")
            t_valid = tstat in ("VALID", "ZERO")
            t_zero = tstat == "ZERO"

            vol_v = _to_float(row["volume_usd"])
            a["volume_usd"][c, bidx] = (
                np.float32(0.0)
                if t_zero
                else (
                    np.float32(vol_v)
                    if (t_valid and np.isfinite(vol_v) and vol_v >= 0)
                    else np.nan
                )
            )
            tc_v = _to_float(row["trade_count"])
            a["trade_count"][c, bidx] = (
                np.float32(0.0)
                if t_zero
                else (
                    np.float32(tc_v)
                    if (t_valid and np.isfinite(tc_v) and tc_v >= 0)
                    else np.nan
                )
            )
            ats_v = _to_float(row["avg_trade_size_usd"])
            a["avg_trade_size_usd"][c, bidx] = (
                np.float32(ats_v)
                if (tstat == "VALID" and np.isfinite(ats_v) and ats_v >= 0)
                else np.nan
            )
            del_v = _to_float(row["delta_usd"])
            a["delta_usd"][c, bidx] = (
                np.float32(0.0)
                if t_zero
                else (np.float32(del_v) if (t_valid and np.isfinite(del_v)) else np.nan)
            )

            # Funding
            f_ok = str(row["funding_status"] or "") == "VALID"
            fr_v = _to_float(row["funding_rate"])
            a["funding_rate"][c, bidx] = (
                np.float32(fr_v) if (f_ok and np.isfinite(fr_v)) else np.nan
            )
            fi_v = _to_float(row["funding_interval_hours"])
            a["funding_interval_hours"][c, bidx] = (
                np.float32(fi_v)
                if (f_ok and np.isfinite(fi_v) and fi_v > 0)
                else np.nan
            )

            # Basis
            b_ok = str(row["basis_status"] or "") == "VALID"
            for dst, src in (
                ("basis_avg", "basis_mark_index_bps_avg"),
                ("basis_last", "basis_mark_index_bps_last"),
                ("basis_min", "basis_mark_index_bps_min"),
                ("basis_max", "basis_mark_index_bps_max"),
            ):
                bv = _to_float(row[src])
                a[dst][c, bidx] = (
                    np.float32(bv) if (b_ok and np.isfinite(bv)) else np.nan
                )

            # Ratios + known_at lags
            for val_col, ka_col, lag_dst in (
                ("account_ls_ratio", "account_ls_known_at", "account_ls_lag"),
                (
                    "top_position_ls_ratio",
                    "top_position_ls_known_at",
                    "top_position_ls_lag",
                ),
                (
                    "top_account_ls_ratio",
                    "top_account_ls_known_at",
                    "top_account_ls_lag",
                ),
            ):
                rv = _to_float(row[val_col])
                ka = _to_epoch(row[ka_col])
                if np.isfinite(rv) and rv > 0 and ka is not None:
                    a[val_col][c, bidx] = np.float32(rv)
                    lag = max(-1_000_000, min(1_999_999_999, int(ka - bar_t)))
                    a[lag_dst][c, bidx] = np.int32(lag)
                else:
                    a[val_col][c, bidx] = np.nan
                    a[lag_dst][c, bidx] = MISSING_LAG

            # Spot: ZERO trades is 0 (not missing); NO_SPOT_PAIR=0, VALID/ZERO=1, else 2
            sstat = str(row["spot_status"] or "")
            s_valid = sstat in ("VALID", "ZERO")
            s_zero = sstat == "ZERO"
            a["spot_valid"][c, bidx] = np.uint8(
                1 if s_valid else (0 if sstat == "NO_SPOT_PAIR" else 2)
            )
            svol = _to_float(row["spot_volume_usd"])
            a["spot_volume_usd"][c, bidx] = (
                np.float32(0.0)
                if s_zero
                else (
                    np.float32(svol)
                    if (s_valid and np.isfinite(svol) and svol >= 0)
                    else np.nan
                )
            )
            stc = _to_float(row["spot_trades"])
            a["spot_trades"][c, bidx] = (
                np.float32(0.0)
                if s_zero
                else (
                    np.float32(stc)
                    if (s_valid and np.isfinite(stc) and stc >= 0)
                    else np.nan
                )
            )
            sdel = _to_float(row["spot_delta_usd"])
            a["spot_delta_usd"][c, bidx] = (
                np.float32(0.0)
                if s_zero
                else (np.float32(sdel) if (s_valid and np.isfinite(sdel)) else np.nan)
            )
            for col in ("spot_share", "spot_premium"):
                sv = _to_float(row[col])
                a[col][c, bidx] = (
                    np.float32(sv) if (s_valid and np.isfinite(sv)) else np.nan
                )

            if (
                track_revised_before_epoch is not None
                and bar_t < track_revised_before_epoch
            ):
                changed = (
                    not _same_f32(old_close, float(a["close"][c, bidx]))
                    or not _same_f32(old_oi, float(a["oi"][c, bidx]))
                    or not _same_f32(old_vol, float(a["volume_usd"][c, bidx]))
                    or not _same_f32(old_acc, float(a["account_ls_ratio"][c, bidx]))
                    or not _same_f32(old_sp, float(a["spot_volume_usd"][c, bidx]))
                )
                if changed:
                    result.revised_old_bars.append((sym, bar_t))

        if touched_shift_coins:
            self._recompute_oi_shift(touched_shift_coins)

        result.rows_applied = len(parsed)
        result.dirty_disk = True
        self.generation += 1
        if result.max_updated_at_epoch is not None:
            prev_u = self.meta.get("last_updated_at_epoch")
            if prev_u is None or result.max_updated_at_epoch > int(prev_u):
                self.meta["last_updated_at_epoch"] = int(result.max_updated_at_epoch)
        return result

    def save(self) -> None:
        """Atomically persist store arrays and metadata to ``cache_dir``."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        for k in ALL_FIELDS:
            _atomic_save_npy(self.cache_dir / f"{k}.npy", self.arrays[k])
        if self.oi_raw_shift_window is not None:
            _atomic_save_npy(
                self.cache_dir / "oi_raw_shift_window.npy", self.oi_raw_shift_window
            )
        self.meta["n_coins"] = self.n_coins
        self.meta["n_bars"] = self.n_bars
        _atomic_write_json(self.cache_dir / "symbols.json", self.symbols)
        _atomic_write_json(self.cache_dir / "meta.json", self.meta)

    def reload_mmap(self) -> None:
        """Re-open persisted arrays read-only via mmap (lowers RSS before fork)."""
        for k in ALL_FIELDS:
            self.arrays[k] = np.load(self.cache_dir / f"{k}.npy", mmap_mode="r")
        oi_raw_path = self.cache_dir / "oi_raw_shift_window.npy"
        if oi_raw_path.exists():
            self.oi_raw_shift_window = np.load(oi_raw_path, mmap_mode="r")
        self.generation += 1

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
                # Re-read 2h overlap from last synced epoch
                start_epoch = max(self.t0_epoch, int(last_sync) - 2 * 3600)
            else:
                async with db.transaction(readonly=True):
                    await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                    min_t = await db.fetchval(FETCH_MIN_5M_TIME_SQL)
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
            async with db.transaction(readonly=True):
                await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await db.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)
            upd = self.apply_rows(rows)
            total.rows_applied += upd.rows_applied
            total.new_symbols.extend(upd.new_symbols)
            total.dirty_disk = total.dirty_disk or upd.dirty_disk
            if upd.max_updated_at_epoch is not None and (
                total.max_updated_at_epoch is None
                or upd.max_updated_at_epoch > total.max_updated_at_epoch
            ):
                total.max_updated_at_epoch = upd.max_updated_at_epoch
            days_fetched += 1
            cur = nxt
            if cur < end_excl and pause_seconds > 0:
                await asyncio.sleep(pause_seconds)

        self.meta["last_synced_epoch"] = int(end_epoch)
        if total.dirty_disk or not (self.cache_dir / "meta.json").exists():
            self.save()
        log.info(
            "library_match_store_synced",
            days_fetched=days_fetched,
            rows=total.rows_applied,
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
        """Append newest bars, refresh last 2 hours, and catch older revised rows."""
        recent_lo = max(self.t0_epoch, int(bar_epoch) - lookback_hours * 3600)
        recent_hi = int(bar_epoch) + BAR_SEC
        t_lo = datetime.fromtimestamp(recent_lo, tz=UTC)
        t_hi = datetime.fromtimestamp(recent_hi, tz=UTC)

        last_upd_ep = self.meta.get("last_updated_at_epoch")
        old_rows: list[Mapping[str, Any]] = []
        async with db.transaction(readonly=True):
            await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            recent_rows = await db.fetch(FETCH_5M_RANGE_SQL, t_lo, t_hi)
            if last_upd_ep is not None and recent_lo > self.t0_epoch:
                old_rows = await db.fetch(
                    FETCH_5M_REVISED_OLD_SQL,
                    datetime.fromtimestamp(self.t0_epoch, tz=UTC),
                    t_lo,
                    datetime.fromtimestamp(int(last_upd_ep), tz=UTC),
                )

        res = StoreUpdateResult()
        if old_rows:
            upd_old = self.apply_rows(old_rows, track_revised_before_epoch=recent_lo)
            res.rows_applied += upd_old.rows_applied
            res.new_symbols.extend(upd_old.new_symbols)
            res.revised_old_bars.extend(upd_old.revised_old_bars)
            res.dirty_disk = res.dirty_disk or upd_old.dirty_disk
            res.max_updated_at_epoch = upd_old.max_updated_at_epoch
        if recent_rows:
            upd_rec = self.apply_rows(recent_rows)
            res.rows_applied += upd_rec.rows_applied
            res.new_symbols.extend(upd_rec.new_symbols)
            res.dirty_disk = res.dirty_disk or upd_rec.dirty_disk
            if upd_rec.max_updated_at_epoch is not None and (
                res.max_updated_at_epoch is None
                or upd_rec.max_updated_at_epoch > res.max_updated_at_epoch
            ):
                res.max_updated_at_epoch = upd_rec.max_updated_at_epoch

        self.meta["last_synced_epoch"] = max(
            int(self.meta.get("last_synced_epoch") or 0), int(bar_epoch)
        )
        return res


def _same_f32(a: float, b: float) -> bool:
    if np.isnan(a) and np.isnan(b):
        return True
    if np.isnan(a) or np.isnan(b):
        return False
    return abs(a - b) <= 1e-6 * max(1.0, abs(a), abs(b))


def estimate_store_daily_growth_bytes(n_coins: int) -> int:
    """Exact disk/memory footprint added to the 5m store per day."""
    bytes_per_bar_per_coin = (
        len(FLOAT_FIELDS) * 4 + len(LAG_FIELDS) * 4 + len(FLAG_FIELDS) * 1
    )
    return int(n_coins) * BARS_PER_DAY * bytes_per_bar_per_coin

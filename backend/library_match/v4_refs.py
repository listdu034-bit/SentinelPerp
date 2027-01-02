"""Matching v4 Section 2 causal whole-ledger & comparison-point catalog.

Reuses ``HourlyDetectorTimeline``, ``parse_bj_mmdd_hhmm``,
``check_oi_non_decreasing``, and ``derive_known_from_db_rows`` from ``refs.py``.
Implements the settled v4 definitions:
  - Good ledgers: all complete cycles with a usable report; anchor is
    ``floor_hour(cycles_db.start_at)``; stored ``[start - 24h, cycle_end]``.
    Comparison points:
      * ``good_rising`` (supports buying): from ``visible_rise`` (earlier of
        first 5x 1h turnover + OI>=0 bar after start_at, or ``trigger_at``) at
        offsets 0, 0.5, 1, 2, 3, 4h then every 2h strictly before ``top_zone_start``.
      * ``good_top`` (opposes buying): ``top_zone_start``, ``peak - 30m``, ``peak``.
      * ``good_falling`` (opposes buying): every 4h for 24h after ``peak``
        (or ``post_end`` if cycle ends < 4h after peak).
  - Failed-pump ledgers: 1h turnover >= 5x 24h median + non-decreasing OI
    (24h cooldown per coin). Anchor IS the trigger bar; stored
    ``[trigger - 24h, trigger + 120h]``, ``known_at = trigger + 120h``.
    Comparison points: 0, 0.5, 1, 2, 4, 8, 16, 24h after trigger (8 points).
  - Never-moved ledgers: fixed daily seed (~30/day => ~1500 ledgers), >= 72h
    same-coin spacing, no 5x trigger in next 120h; stored
    ``[start - 24h, start + 120h]``, ``known_at = start + 120h + 600s``.
    Comparison points: 1 point at ``start``.
  - Both bad classes must not overlap ANY complete, open, pending, or rejected
    cycle across ``[start - 24h, start + 120h]`` as of ``version_epoch``.
  - All continuations satisfy ``post_end + 595s <= known_at``.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import numba
import numpy as np

from backend.library_match.constants import (
    BAR_SEC,
    BARS_PER_DAY,
    UTC,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_CLS_NEVER_MOVED,
    V4_HISTORY_BARS,
    V4_PHASE_BAD,
    V4_PHASE_FALLING,
    V4_PHASE_RISING,
    V4_PHASE_TOP,
    V4_PT_FAILED,
    V4_PT_GOOD_FALLING,
    V4_PT_GOOD_RISING,
    V4_PT_GOOD_TOP,
    V4_PT_NEVER_MOVED,
    V4_TOP_PRE_BARS,
    V4_TOP_STEP_BARS,
    V4_TURNOVER_RECENT_BARS,
)
from backend.library_match.db import db_transaction
from backend.library_match.refs import (
    FAILED_COOLDOWN_BARS,
    FETCH_CYCLE_REPORTS_SQL,
    NORMAL_COOLDOWN_BARS,
    NORMAL_ORIGIN_EPOCH,
    NORMAL_SEED_BASE,
    HourlyDetectorTimeline,
    _cap_post_end,
    _dt_to_epoch,
    derive_known_from_db_rows,
    parse_bj_mmdd_hhmm,
)
from backend.library_match.store import DEFAULT_STATEMENT_TIMEOUT_SQL, MarketStore
from backend.library_match.transform import (
    LATE_BARS,
    MAX_MISSING_LATE_BARS,
    V4_MAX_MISSING_BARS,
    V4_WINDOW_BARS,
)

V4_POST_MAX_SEC = 120 * 3600  # 120 hours
V4_POST_MAX_BARS = V4_POST_MAX_SEC // BAR_SEC  # 1440 bars
V4_NEVER_MOVED_EXTRA_SEC = 600  # known_at = start + 120h + 600s
V4_NORMAL_DAILY_QUOTA = 30  # ~30/day over ~51 eligible days => ~1500 ledgers
V4_NORMAL_SEED_BASE = NORMAL_SEED_BASE + 4000

# Comparison-point bar offsets (in 5m bars)
GOOD_DENSE_OFFSETS_BARS: tuple[int, ...] = (0, 6, 12, 24, 36, 48)  # 0..4h
GOOD_STEP_AFTER_4H_BARS = 24  # every 2h after 4h
GOOD_FALL_OFFSETS_BARS: tuple[int, ...] = (48, 96, 144, 192, 240, 288)  # 4..24h
FAILED_POINT_OFFSETS_BARS: tuple[int, ...] = (
    0,
    6,
    12,
    24,
    48,
    96,
    192,
    288,
)  # 0, 0.5, 1, 2, 4, 8, 16, 24h


@dataclass
class V4LedgerItem:
    ledger_id: int
    cls: int  # 0=good, 1=failed, 2=never_moved
    symbol: str
    coin_idx: int
    start_bar: int
    start_epoch: int
    post_end_bar: int
    post_end_epoch: int
    known_at: int
    cycle_id: int | None = None
    visible_rise_bar: int | None = None
    visible_rise_epoch: int | None = None
    top_zone_start: int | None = None
    peak_epoch: int | None = None
    trigger_epoch: int | None = None

    @property
    def stable_key(self) -> tuple[int, str, int]:
        return (self.cls, self.symbol, self.start_epoch)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> V4LedgerItem:
        return cls(
            ledger_id=int(d["ledger_id"]),
            cls=int(d["cls"]),
            symbol=str(d["symbol"]),
            coin_idx=int(d["coin_idx"]),
            start_bar=int(d["start_bar"]),
            start_epoch=int(d["start_epoch"]),
            post_end_bar=int(d["post_end_bar"]),
            post_end_epoch=int(d["post_end_epoch"]),
            known_at=int(d["known_at"]),
            cycle_id=int(d["cycle_id"]) if d.get("cycle_id") is not None else None,
            visible_rise_bar=(
                int(d["visible_rise_bar"])
                if d.get("visible_rise_bar") is not None
                else None
            ),
            visible_rise_epoch=(
                int(d["visible_rise_epoch"])
                if d.get("visible_rise_epoch") is not None
                else None
            ),
            top_zone_start=(
                int(d["top_zone_start"])
                if d.get("top_zone_start") is not None
                else None
            ),
            peak_epoch=(
                int(d["peak_epoch"]) if d.get("peak_epoch") is not None else None
            ),
            trigger_epoch=(
                int(d["trigger_epoch"]) if d.get("trigger_epoch") is not None else None
            ),
        )


@dataclass
class V4PointItem:
    """One comparison point on a ledger (289-bar window ending at point_bar)."""

    point_id: int
    ledger_id: int
    cls: int  # 0=good, 1=failed, 2=never_moved
    point_kind: int  # 0=good_rising, 1=good_top, 2=good_falling, 3=failed, 4=nm
    symbol: str
    coin_idx: int
    point_bar: int
    point_epoch: int
    post_end_bar: int
    post_end_epoch: int
    known_at: int
    cycle_id: int | None = None
    top_zone_start: int | None = None
    peak_epoch: int | None = None
    tag: str = ""

    @property
    def stable_key(self) -> tuple[int, str, int]:
        return (self.point_kind, self.symbol, self.point_epoch)

    @property
    def ledger_group_id(self) -> int:
        """Stable identifier of the parent cycle/ledger (for no-return tracking)."""
        return self.cycle_id if self.cycle_id is not None else self.ledger_id

    def phase_at_post_len(self, seg_l: int) -> int:
        """Phase of this point's parent ledger at ``point_bar + seg_l``."""
        if self.cls != V4_CLS_GOOD:
            return V4_PHASE_BAD
        t_bar = self.point_epoch + int(seg_l) * BAR_SEC
        peak_ep = (
            self.peak_epoch if self.peak_epoch is not None else self.post_end_epoch
        )
        top_start = self.top_zone_start if self.top_zone_start is not None else peak_ep
        if t_bar < top_start:
            return V4_PHASE_RISING
        if t_bar <= peak_ep:
            return V4_PHASE_TOP
        return V4_PHASE_FALLING

    def last_rising_post_bar(self, r_avail: int) -> int:
        """Largest post bar `l` in `0..r_avail` where phase is still RISING."""
        if self.cls != V4_CLS_GOOD or r_avail < 1:
            return 0
        peak_ep = (
            self.peak_epoch if self.peak_epoch is not None else self.post_end_epoch
        )
        top_start = self.top_zone_start if self.top_zone_start is not None else peak_ep
        diff = int(top_start) - int(self.point_epoch)
        if diff <= BAR_SEC:
            return 0
        return min(int(r_avail), (diff - 1) // BAR_SEC)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> V4PointItem:
        return cls(
            point_id=int(d["point_id"]),
            ledger_id=int(d["ledger_id"]),
            cls=int(d["cls"]),
            point_kind=int(d["point_kind"]),
            symbol=str(d["symbol"]),
            coin_idx=int(d["coin_idx"]),
            point_bar=int(d["point_bar"]),
            point_epoch=int(d["point_epoch"]),
            post_end_bar=int(d["post_end_bar"]),
            post_end_epoch=int(d["post_end_epoch"]),
            known_at=int(d["known_at"]),
            cycle_id=int(d["cycle_id"]) if d.get("cycle_id") is not None else None,
            top_zone_start=(
                int(d["top_zone_start"])
                if d.get("top_zone_start") is not None
                else None
            ),
            peak_epoch=(
                int(d["peak_epoch"]) if d.get("peak_epoch") is not None else None
            ),
            tag=str(d.get("tag") or ""),
        )


@dataclass
class V4CatalogStats:
    """Exact ledger counts and drop reasons per class during catalog construction."""

    good_raw: int = 0
    good_kept: int = 0
    good_dropped: dict[str, int] = field(default_factory=dict)
    failed_raw_triggers: int = 0
    failed_kept: int = 0
    failed_dropped: dict[str, int] = field(default_factory=dict)
    never_moved_sampled: int = 0
    never_moved_kept: int = 0
    never_moved_dropped: dict[str, int] = field(default_factory=dict)


@numba.njit(cache=True)
def _window_passes_gap_check_289(bar_present_coin: np.ndarray, bar_idx: int) -> bool:
    """Require >= 24h history, latest bar, first-hour presence, <=10% gaps (289+96)."""
    if bar_idx < V4_WINDOW_BARS - 1 or bar_idx >= bar_present_coin.shape[0]:
        return False
    if bar_present_coin[bar_idx] == 0:
        return False
    s = bar_idx - (V4_WINDOW_BARS - 1)
    first_h_ok = False
    for k in range(s, s + 12):
        if bar_present_coin[k] != 0:
            first_h_ok = True
            break
    if not first_h_ok:
        return False
    late_start = bar_idx - (LATE_BARS - 1)
    missing = 0
    missing_late = 0
    for k in range(s, bar_idx + 1):
        if bar_present_coin[k] == 0:
            missing += 1
            if missing > V4_MAX_MISSING_BARS:
                return False
            if k >= late_start:
                missing_late += 1
                if missing_late > MAX_MISSING_LATE_BARS:
                    return False
    return True


@numba.njit(cache=True, nogil=True)
def check_oi_non_decreasing_24h(oi_coin: np.ndarray, bar_idx: int) -> bool:
    """Check oi[bar_idx] >= first valid positive oi in [bar_idx - 288 .. bar_idx]."""
    if bar_idx < V4_WINDOW_BARS - 1 or bar_idx >= oi_coin.shape[0]:
        return False
    oi_cur = oi_coin[bar_idx]
    if not np.isfinite(oi_cur) or oi_cur <= 0.0:
        return False
    s = bar_idx - (V4_WINDOW_BARS - 1)
    for k in range(s, bar_idx + 1):
        v = oi_coin[k]
        if np.isfinite(v) and v > 0.0:
            return float(oi_cur) >= float(v)
    return False


@numba.njit(cache=True, nogil=True)
def check_5x_turnover_24h_at_bar(vol_coin: np.ndarray, u: int) -> bool:
    """Test whether 1h turnover ending at u >= 5 * (12 * median_24h(5m vol at u))."""
    if u < V4_WINDOW_BARS - 1 or u >= vol_coin.shape[0]:
        return False
    s_1h = np.float64(0.0)
    n_1h = 0
    for k in range(u - 11, u + 1):
        v = vol_coin[k]
        if np.isfinite(v) and v >= 0.0:
            s_1h += float(v)
            n_1h += 1
    if n_1h < 6:
        return False
    buf = np.empty(V4_WINDOW_BARS, dtype=np.float32)
    cnt = 0
    for k in range(u - (V4_WINDOW_BARS - 1), u + 1):
        v = vol_coin[k]
        if np.isfinite(v) and v >= 0.0:
            buf[cnt] = v
            cnt += 1
    if cnt == 0:
        return False
    sub = buf[:cnt]
    sub.sort()
    mid = cnt // 2
    med = (
        float(sub[mid])
        if cnt % 2 == 1
        else 0.5 * (float(sub[mid - 1]) + float(sub[mid]))
    )
    if med <= 0.0:
        return False
    return s_1h >= 5.0 * 12.0 * med


@numba.njit(cache=True, nogil=True)
def compute_5x_trigger_mask_24h_numba(
    vol_coin: np.ndarray,
    oi_coin: np.ndarray,
    bp_coin: np.ndarray,
) -> np.ndarray:
    """Return uint8[n_bars] where 1 marks a 24h-basis 5x turnover + OI>=0 bar."""
    n_bars = vol_coin.shape[0]
    mask = np.zeros(n_bars, dtype=np.uint8)
    for b in range(V4_WINDOW_BARS - 1, n_bars):
        if bp_coin[b] == 0:
            continue
        if not check_oi_non_decreasing_24h(oi_coin, b):
            continue
        if check_5x_turnover_24h_at_bar(vol_coin, b):
            mask[b] = 1
    return mask


# Rise-test status codes (Sec 2, V4FIX Sec 2 & v4-gap)
V4_RISE_OK = 0
V4_RISE_INCOMPLETE_48H = 1
V4_RISE_FAIL_PRICE = 2
V4_RISE_FAIL_OI = 3
V4_RISE_FAIL_IGNITION = 4
V4_RISE_FAIL_TURNOVER = 5

_V4_RISE_REASONS: dict[int, str] = {
    V4_RISE_OK: "ok",
    V4_RISE_INCOMPLETE_48H: "incomplete:no_48h_history",
    V4_RISE_FAIL_PRICE: "not_rising:price",
    V4_RISE_FAIL_OI: "not_rising:oi",
    V4_RISE_FAIL_IGNITION: "not_rising:no_ignition",
    V4_RISE_FAIL_TURNOVER: "not_rising:turnover_4h",
}


@numba.njit(cache=True, nogil=True)
def check_v4_rise_test_buffers_numba(
    open_b: np.ndarray,
    close_b: np.ndarray,
    oi_b: np.ndarray,
    vol_b: np.ndarray,
    bp_b: np.ndarray,
) -> int:
    """Causal 24h rise test on a 577-bar buffer ``[t - 48h .. t]``.

    Checks:
      0) Prior 24h ``[0..288]`` has >= 1 bar in first hour and <= 28 missing bars
         so the earliest bar ``u = 288`` has a valid 24h baseline (else incomplete).
      1) ``close[576] > open_0`` (first valid open in ``[288..576]``).
      2) ``oi[576] >= oi_0`` (first valid positive OI in ``[288..576]``).
      3) Mean 5m turnover over the last 4h ``[529..576]`` > median 5m turnover
         of the same 24h window ``[288..576]``.
      4) At least one bar ``u in [288..576]`` passes the 24h ignition check
         (``bp[u] != 0``, ``oi[u] >= oi_0(u)``, ``1h vol >= 5x 24h median``).
    """
    if open_b.shape[0] < V4_HISTORY_BARS:
        return V4_RISE_INCOMPLETE_48H

    # 0) 48h history completeness on prior 24h [0..288]
    first_h_ok = False
    for k in range(0, 12):
        if bp_b[k] != 0:
            first_h_ok = True
            break
    if not first_h_ok:
        return V4_RISE_INCOMPLETE_48H
    miss_pre = 0
    for k in range(0, V4_WINDOW_BARS):
        if bp_b[k] == 0:
            miss_pre += 1
            if miss_pre > V4_MAX_MISSING_BARS:
                return V4_RISE_INCOMPLETE_48H

    end_i = V4_HISTORY_BARS - 1  # 576
    win_s = V4_WINDOW_BARS - 1  # 288

    # 1) close[t] > open_0
    c_end = close_b[end_i]
    if not np.isfinite(c_end) or c_end <= 0.0:
        return V4_RISE_FAIL_PRICE
    open_0 = np.float32(-1.0)
    for k in range(win_s, end_i + 1):
        ov = open_b[k]
        if np.isfinite(ov) and ov > 0.0:
            open_0 = ov
            break
    if open_0 <= 0.0 or float(c_end) <= float(open_0):
        return V4_RISE_FAIL_PRICE

    # 2) oi[t] >= oi_0
    if not check_oi_non_decreasing_24h(oi_b, end_i):
        return V4_RISE_FAIL_OI

    # 3) Mean 5m turnover of last 4h > median 5m turnover of same 24h window
    s_4h = np.float64(0.0)
    cnt_4h = 0
    for k in range(end_i - V4_TURNOVER_RECENT_BARS + 1, end_i + 1):
        v = vol_b[k]
        if np.isfinite(v) and v >= 0.0:
            s_4h += float(v)
            cnt_4h += 1
    if cnt_4h == 0:
        return V4_RISE_FAIL_TURNOVER
    buf = np.empty(V4_WINDOW_BARS, dtype=np.float32)
    cnt_24h = 0
    for k in range(win_s, end_i + 1):
        v = vol_b[k]
        if np.isfinite(v) and v >= 0.0:
            buf[cnt_24h] = v
            cnt_24h += 1
    if cnt_24h == 0:
        return V4_RISE_FAIL_TURNOVER
    sub = buf[:cnt_24h]
    sub.sort()
    mid = cnt_24h // 2
    med_24h = (
        float(sub[mid])
        if cnt_24h % 2 == 1
        else 0.5 * (float(sub[mid - 1]) + float(sub[mid]))
    )
    if (s_4h / float(cnt_4h)) <= med_24h:
        return V4_RISE_FAIL_TURNOVER

    # 4) At least one bar u in [288..576] passes 24h ignition (scan newest first)
    for u in range(end_i, win_s - 1, -1):
        if bp_b[u] == 0:
            continue
        if not check_oi_non_decreasing_24h(oi_b, u):
            continue
        if check_5x_turnover_24h_at_bar(vol_b, u):
            return V4_RISE_OK
    return V4_RISE_FAIL_IGNITION


def check_v4_rise_test(
    store: MarketStore, coin_idx: int, bar_idx: int
) -> tuple[bool, str]:
    """Causal Section 2 rise test for a live coin or buy-pool comparison point."""
    if bar_idx < V4_HISTORY_BARS - 1 or bar_idx >= store.n_bars:
        return False, "incomplete:no_48h_history"
    s = bar_idx - (V4_HISTORY_BARS - 1)
    e = bar_idx + 1
    open_b = store.get_coin_series("open", coin_idx, s, e)
    close_b = store.get_coin_series("close", coin_idx, s, e)
    oi_b = store.get_coin_series("oi", coin_idx, s, e)
    vol_b = store.get_coin_series("volume_usd", coin_idx, s, e)
    bp_b = store.get_coin_series("bar_present", coin_idx, s, e)
    code = int(check_v4_rise_test_buffers_numba(open_b, close_b, oi_b, vol_b, bp_b))
    return code == V4_RISE_OK, _V4_RISE_REASONS[code]


@numba.njit(cache=True)
def scan_failed_triggers_with_cooldown_numba(
    trig_mask: np.ndarray,
    bp_coin: np.ndarray,
    cooldown: int = FAILED_COOLDOWN_BARS,
) -> np.ndarray:
    """Select failed-pump trigger bars spaced >= cooldown apart."""
    n_bars = trig_mask.shape[0]
    out = np.empty(n_bars, dtype=np.int32)
    cnt = 0
    last_b = -cooldown - 10
    for b in range(V4_WINDOW_BARS - 1, n_bars):
        if trig_mask[b] == 0:
            continue
        if b - last_b < cooldown:
            continue
        if not _window_passes_gap_check_289(bp_coin, b):
            continue
        out[cnt] = b
        cnt += 1
        last_b = b
    return out[:cnt]


def generate_points_for_ledger(
    ledger: V4LedgerItem,
    store: MarketStore,
) -> list[V4PointItem]:
    """Expand one ledger into its Section 2 comparison points."""
    pts: list[V4PointItem] = []
    n_bars = store.n_bars

    def _add(p_bar: int, p_kind: int, tag: str, seen: set[int]) -> None:
        if p_bar < V4_WINDOW_BARS - 1 or p_bar >= n_bars or p_bar > ledger.post_end_bar:
            return
        if p_bar in seen:
            return
        seen.add(p_bar)
        pts.append(
            V4PointItem(
                point_id=-1,
                ledger_id=ledger.ledger_id,
                cls=ledger.cls,
                point_kind=p_kind,
                symbol=ledger.symbol,
                coin_idx=ledger.coin_idx,
                point_bar=p_bar,
                point_epoch=store.idx_to_time(p_bar),
                post_end_bar=ledger.post_end_bar,
                post_end_epoch=ledger.post_end_epoch,
                known_at=ledger.known_at,
                cycle_id=ledger.cycle_id,
                top_zone_start=ledger.top_zone_start,
                peak_epoch=ledger.peak_epoch,
                tag=tag,
            )
        )

    seen_bars: set[int] = set()
    if ledger.cls == V4_CLS_GOOD:
        vis_b = (
            ledger.visible_rise_bar
            if ledger.visible_rise_bar is not None
            else ledger.start_bar
        )
        peak_ep = (
            ledger.peak_epoch
            if ledger.peak_epoch is not None
            else ledger.post_end_epoch
        )
        top_ep = ledger.top_zone_start if ledger.top_zone_start is not None else peak_ep
        top_b = store.time_to_idx(top_ep)
        peak_b = store.time_to_idx(peak_ep)

        eff_top_b = top_b - V4_TOP_PRE_BARS

        # 1) Rising points: 0, 0.5, 1, 2, 3, 4h then every 2h strictly < climax - 2h
        for off in GOOD_DENSE_OFFSETS_BARS:
            pb = vis_b + off
            if pb < eff_top_b:
                _add(pb, V4_PT_GOOD_RISING, f"rise+{off * 5}m", seen_bars)
        off = GOOD_DENSE_OFFSETS_BARS[-1] + GOOD_STEP_AFTER_4H_BARS
        while vis_b + off < eff_top_b:
            _add(vis_b + off, V4_PT_GOOD_RISING, f"rise+{off * 5}m", seen_bars)
            off += GOOD_STEP_AFTER_4H_BARS

        # 2) Top points: every 30 min from climax - 2h to peak (inclusive)
        top_grid_start = max(ledger.start_bar, eff_top_b)
        pb = top_grid_start
        while pb <= peak_b:
            rel_m = (pb - top_b) * 5
            tag = "peak" if pb == peak_b else f"top{rel_m:+d}m"
            _add(pb, V4_PT_GOOD_TOP, tag, seen_bars)
            pb += V4_TOP_STEP_BARS
        _add(peak_b, V4_PT_GOOD_TOP, "peak", seen_bars)

        # 3) Falling points: every 4h for 24h after peak, or post_end if < 4h
        added_fall = 0
        for off in GOOD_FALL_OFFSETS_BARS:
            pb = peak_b + off
            if pb <= ledger.post_end_bar:
                _add(pb, V4_PT_GOOD_FALLING, f"fall+{off // 12}h", seen_bars)
                added_fall += 1
        if added_fall == 0 and ledger.post_end_bar > peak_b:
            _add(ledger.post_end_bar, V4_PT_GOOD_FALLING, "fall_end", seen_bars)

    elif ledger.cls == V4_CLS_FAILED:
        for off in FAILED_POINT_OFFSETS_BARS:
            pb = ledger.start_bar + off
            if pb <= ledger.post_end_bar:
                _add(pb, V4_PT_FAILED, f"fail+{off * 5}m", seen_bars)
    else:
        _add(ledger.start_bar, V4_PT_NEVER_MOVED, "never_moved", seen_bars)

    return pts


def _extract_good_ledgers(
    store: MarketStore,
    reports: Sequence[Mapping[str, Any]],
    known_by_cycle_id: Mapping[str, Mapping[str, Any]],
    trig_mask_by_coin: Mapping[int, np.ndarray],
) -> tuple[list[V4LedgerItem], Counter[str]]:
    """Build v4 Good ledgers with ``visible_rise_bar`` from usable cycle reports."""
    items: list[V4LedgerItem] = []
    drops: Counter[str] = Counter()
    n_bars = store.n_bars

    for rep in reports:
        cid = int(rep["cycle_id"])
        kinfo = known_by_cycle_id.get(str(cid))
        if kinfo is None:
            drops["unreproducible_known_at"] += 1
            continue
        sym = str(rep["symbol"])
        if sym not in store.sym_to_idx:
            drops["symbol_not_in_store"] += 1
            continue
        cidx = store.sym_to_idx[sym]
        known_at = int(kinfo["known_at"])
        ref_start_ep = int(kinfo["db_start_at"])
        ref_end_ep = int(kinfo["db_end_at"])
        ref_trig_ep = kinfo.get("db_trigger_at")

        # Anchor = first 5m bar of cycles_db.start_at hour
        start_ep = (ref_start_ep // 3600) * 3600
        start_bar = store.time_to_idx(start_ep)
        if start_bar < V4_WINDOW_BARS - 1 or start_bar >= n_bars:
            drops["no_24h_pre_history"] += 1
            continue

        legs = rep.get("legs") or []
        if not legs:
            drops["no_legs_in_report"] += 1
            continue

        win_parts = str(rep["window_bj"]).split("–")
        cycle_end_bar_ep = (
            parse_bj_mmdd_hhmm(win_parts[1], ref_start_ep, ref_end_ep) - BAR_SEC
        )
        post_end_ep = _cap_post_end(cycle_end_bar_ep, known_at)
        post_end_bar = min(store.time_to_idx(post_end_ep), n_bars - 1)
        if post_end_bar <= start_bar:
            drops["no_post_bars"] += 1
            continue
        post_end_ep = store.idx_to_time(post_end_bar)

        peak_ep = parse_bj_mmdd_hhmm(
            rep["top_check"]["peak_t"], ref_start_ep, ref_end_ep
        )
        cd_indices = [i for i, lg in enumerate(legs) if lg.get("name") == "冲顶"]
        if cd_indices:
            cd_start_str, _ = legs[cd_indices[0]]["t"].split("–")
            top_zone_start: int | None = parse_bj_mmdd_hhmm(
                cd_start_str, ref_start_ep, ref_end_ep
            )
        else:
            top_zone_start = peak_ep

        # Visible rise = earlier of (first 5x+OI>=0 bar >= start_bar) or trigger_at
        top_bar = store.time_to_idx(top_zone_start)
        trig_bar_db = (
            store.time_to_idx(int(ref_trig_ep))
            if ref_trig_ep is not None
            else start_bar
        )
        trig_bar_db = max(start_bar, min(trig_bar_db, post_end_bar))
        tmask = trig_mask_by_coin.get(cidx)
        first_5x_bar: int | None = None
        if tmask is not None:
            hi_search = min(max(top_bar, start_bar + 1), n_bars)
            hits = np.flatnonzero(tmask[start_bar:hi_search])
            if hits.size > 0:
                first_5x_bar = start_bar + int(hits[0])
        vis_bar = (
            min(first_5x_bar, trig_bar_db) if first_5x_bar is not None else trig_bar_db
        )
        vis_bar = max(start_bar, min(vis_bar, post_end_bar))

        items.append(
            V4LedgerItem(
                ledger_id=-1,
                cls=V4_CLS_GOOD,
                symbol=sym,
                coin_idx=cidx,
                start_bar=start_bar,
                start_epoch=start_ep,
                post_end_bar=post_end_bar,
                post_end_epoch=post_end_ep,
                known_at=known_at,
                cycle_id=cid,
                visible_rise_bar=vis_bar,
                visible_rise_epoch=store.idx_to_time(vis_bar),
                top_zone_start=top_zone_start,
                peak_epoch=peak_ep,
                trigger_epoch=int(ref_trig_ep) if ref_trig_ep is not None else None,
            )
        )
    return items, drops


def _sample_never_moved_v4(
    store: MarketStore,
    trig_prefix_by_coin: Sequence[np.ndarray],
    bp_by_coin: Sequence[np.ndarray],
    *,
    daily_quota: int = V4_NORMAL_DAILY_QUOTA,
    sampling_log_path: Path | None = None,
) -> tuple[list[tuple[int, int]], Counter[str]]:
    """Causally sample never-moved (coin_idx, start_bar) day-by-day with fixed seeds."""
    n_coins = store.n_coins
    n_bars = store.n_bars
    drops: Counter[str] = Counter()
    if n_coins == 0 or n_bars < V4_WINDOW_BARS:
        return [], drops

    last_bar = np.full(n_coins, -100000, dtype=np.int32)
    persisted: dict[str, list[list[Any]]] = {}
    if sampling_log_path is not None and sampling_log_path.exists():
        try:
            raw = json.loads(sampling_log_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                persisted = raw
        except ValueError:
            persisted = {}

    out: list[tuple[int, int]] = []
    n_days = (n_bars + BARS_PER_DAY - 1) // BARS_PER_DAY
    updated_log = False

    for d in range(n_days):
        day_start = d * BARS_PER_DAY
        day_end = min((d + 1) * BARS_PER_DAY, n_bars)
        if day_end <= V4_WINDOW_BARS:
            continue
        day_ep = store.idx_to_time(day_start)
        day_key = datetime.fromtimestamp(day_ep, tz=UTC).strftime("%Y-%m-%d")

        if day_key in persisted:
            for sym, b_ep in persisted[day_key]:
                cidx = store.sym_to_idx.get(str(sym))
                if cidx is None:
                    continue
                b = store.time_to_idx(int(b_ep))
                if V4_WINDOW_BARS - 1 <= b < n_bars:
                    out.append((cidx, b))
                    last_bar[cidx] = b
            continue

        day_offset = (day_ep - NORMAL_ORIGIN_EPOCH) // 86400
        rng = np.random.default_rng(V4_NORMAL_SEED_BASE + int(day_offset))
        lo_b = max(V4_WINDOW_BARS - 1, day_start)
        if lo_b >= day_end:
            continue

        picks_day: list[list[Any]] = []
        attempts = 0
        max_attempts = max(600, daily_quota * 40)
        while len(picks_day) < daily_quota and attempts < max_attempts:
            attempts += 1
            c = int(rng.integers(0, n_coins))
            b = int(rng.integers(lo_b, day_end))
            if b - int(last_bar[c]) < NORMAL_COOLDOWN_BARS:
                continue
            if not _window_passes_gap_check_289(bp_by_coin[c], b):
                drops["pre_gap_check"] += 1
                continue
            lo_chk = max(0, b - (V4_WINDOW_BARS - 1))
            hi_chk = min(b + V4_POST_MAX_BARS, n_bars - 1)
            pref = trig_prefix_by_coin[c]
            if int(pref[b + 1] - pref[lo_chk]) > 0:
                drops["triggered_5x_in_pre24h"] += 1
                continue
            if int(pref[hi_chk + 1] - pref[b]) > 0:
                drops["triggered_5x_within_120h"] += 1
                continue
            last_bar[c] = b
            ep_b = store.idx_to_time(b)
            out.append((c, b))
            picks_day.append([store.symbols[c], ep_b])

        persisted[day_key] = picks_day
        updated_log = True

    if updated_log and sampling_log_path is not None:
        sampling_log_path.parent.mkdir(parents=True, exist_ok=True)
        sampling_log_path.write_text(
            json.dumps(persisted, indent=2, sort_keys=True), encoding="utf-8"
        )
    return out, drops


class V4LedgerCatalog:
    """Causal v4 whole-ledger & comparison-point catalog."""

    def __init__(
        self,
        ledgers: list[V4LedgerItem],
        timeline: HourlyDetectorTimeline,
        stats: V4CatalogStats | None = None,
    ):
        self.ledgers = ledgers
        self.timeline = timeline
        self.stats = stats or V4CatalogStats()

    def ledgers_as_of(
        self,
        version_epoch: int,
        *,
        drop_counter: dict[str, Counter[str]] | None = None,
    ) -> list[V4LedgerItem]:
        """Return causal ledger subset known at ``version_epoch`` with overlap gate."""
        out: list[V4LedgerItem] = []
        v_ep = int(version_epoch)
        for item in self.ledgers:
            if item.known_at > v_ep:
                if drop_counter is not None:
                    drop_counter[str(item.cls)]["after_version_epoch"] += 1
                continue
            if item.cls in (V4_CLS_FAILED, V4_CLS_NEVER_MOVED):
                win_lo = item.start_epoch - 24 * 3600
                win_hi = item.start_epoch + V4_POST_MAX_SEC
                overlaps, ov_kind = self.timeline.has_cycle_overlap_range_as_of(
                    item.symbol,
                    win_lo,
                    win_hi,
                    v_ep,
                    include_rejected=True,
                )
                if overlaps:
                    if drop_counter is not None:
                        drop_counter[str(item.cls)][f"cycle_overlap_{ov_kind}"] += 1
                    continue
            out.append(item)
        return out

    def points_as_of(
        self,
        version_epoch: int,
        store: MarketStore,
        *,
        drop_counter: dict[str, Counter[str]] | None = None,
    ) -> tuple[list[V4LedgerItem], list[V4PointItem]]:
        """Return ``(causal_ledgers, comparison_points)`` as of ``version_epoch``."""
        kept_ledgers = self.ledgers_as_of(version_epoch, drop_counter=drop_counter)
        all_pts: list[V4PointItem] = []
        for led in kept_ledgers:
            all_pts.extend(generate_points_for_ledger(led, store))
        for i, pt in enumerate(all_pts):
            pt.point_id = i
        return kept_ledgers, all_pts

    @classmethod
    def build_from_data(
        cls,
        store: MarketStore,
        *,
        timeline: HourlyDetectorTimeline,
        reports: Sequence[Mapping[str, Any]],
        known_by_cycle_id: Mapping[str, Mapping[str, Any]],
        daily_quota: int = V4_NORMAL_DAILY_QUOTA,
        sampling_log_path: Path | None = None,
    ) -> V4LedgerCatalog:
        """Build full v4 ledger catalog from store, timeline, and cycle reports."""
        stats = V4CatalogStats()
        stats.good_raw = len(reports)

        n_coins = store.n_coins
        n_bars = store.n_bars
        bp_by_coin: list[np.ndarray] = []
        trig_mask_by_coin: dict[int, np.ndarray] = {}
        trig_prefix_by_coin: list[np.ndarray] = []
        failed_items: list[V4LedgerItem] = []
        failed_drops: Counter[str] = Counter()

        # 1) Precompute per-coin 24h 5x trigger masks (good, failed, never_moved)
        for c in range(n_coins):
            sym = store.symbols[c]
            vol_c = store.get_coin_series("volume_usd", c)
            oi_c = store.get_coin_series("oi", c)
            bp_c = store.get_coin_series("bar_present", c)
            bp_by_coin.append(bp_c)

            tmask = compute_5x_trigger_mask_24h_numba(vol_c, oi_c, bp_c)
            trig_mask_by_coin[c] = tmask
            pref = np.zeros(n_bars + 1, dtype=np.int32)
            pref[1:] = np.cumsum(tmask, dtype=np.int32)
            trig_prefix_by_coin.append(pref)

            trig_bars = scan_failed_triggers_with_cooldown_numba(tmask, bp_c)
            stats.failed_raw_triggers += int(trig_bars.size)
            for tb in trig_bars.tolist():
                trig_ep = store.idx_to_time(tb)
                known_at = trig_ep + V4_POST_MAX_SEC
                post_end_ep = _cap_post_end(trig_ep + V4_POST_MAX_SEC, known_at)
                post_end_bar = min(store.time_to_idx(post_end_ep), n_bars - 1)
                if post_end_bar <= tb:
                    failed_drops["no_post_bars"] += 1
                    continue
                failed_items.append(
                    V4LedgerItem(
                        ledger_id=-1,
                        cls=V4_CLS_FAILED,
                        symbol=sym,
                        coin_idx=c,
                        start_bar=tb,
                        start_epoch=trig_ep,
                        post_end_bar=post_end_bar,
                        post_end_epoch=store.idx_to_time(post_end_bar),
                        known_at=known_at,
                        trigger_epoch=trig_ep,
                    )
                )

        stats.failed_kept = len(failed_items)
        stats.failed_dropped = dict(failed_drops)

        # 2) Good ledgers
        good_items, good_drops = _extract_good_ledgers(
            store, reports, known_by_cycle_id, trig_mask_by_coin
        )
        stats.good_kept = len(good_items)
        stats.good_dropped = dict(good_drops)

        # 3) Never-moved ledgers
        nm_pairs, nm_drops = _sample_never_moved_v4(
            store,
            trig_prefix_by_coin,
            bp_by_coin,
            daily_quota=daily_quota,
            sampling_log_path=sampling_log_path,
        )
        stats.never_moved_sampled = len(nm_pairs)
        nm_items: list[V4LedgerItem] = []
        for c, start_bar in nm_pairs:
            start_ep = store.idx_to_time(start_bar)
            known_at = start_ep + V4_POST_MAX_SEC + V4_NEVER_MOVED_EXTRA_SEC
            post_end_ep = _cap_post_end(start_ep + V4_POST_MAX_SEC, known_at)
            post_end_bar = min(store.time_to_idx(post_end_ep), n_bars - 1)
            if post_end_bar <= start_bar:
                nm_drops["no_post_bars"] += 1
                continue
            nm_items.append(
                V4LedgerItem(
                    ledger_id=-1,
                    cls=V4_CLS_NEVER_MOVED,
                    symbol=store.symbols[c],
                    coin_idx=c,
                    start_bar=start_bar,
                    start_epoch=start_ep,
                    post_end_bar=post_end_bar,
                    post_end_epoch=store.idx_to_time(post_end_bar),
                    known_at=known_at,
                )
            )
        stats.never_moved_kept = len(nm_items)
        stats.never_moved_dropped = dict(nm_drops)

        all_ledgers = [*good_items, *failed_items, *nm_items]
        all_ledgers.sort(key=lambda x: (x.cls, x.start_epoch, x.symbol))
        for i, it in enumerate(all_ledgers):
            it.ledger_id = i
        return cls(ledgers=all_ledgers, timeline=timeline, stats=stats)

    @classmethod
    async def build_from_db(
        cls,
        db: Any,
        store: MarketStore,
        *,
        version_epoch: int,
        daily_quota: int = V4_NORMAL_DAILY_QUOTA,
        sampling_log_path: Path | None = None,
    ) -> V4LedgerCatalog:
        """Build causal v4 catalog directly from TimescaleDB as of ``version_epoch``."""
        timeline = await HourlyDetectorTimeline.from_db(db, version_epoch=version_epoch)
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            cyc_rows = await conn.fetch(FETCH_CYCLE_REPORTS_SQL)

        reports, known_by_cycle_id = derive_known_from_db_rows(timeline, cyc_rows)
        # Attach db_trigger_at from cyc_rows for visible_rise_bar calculation
        trig_by_cid = {
            str(int(r["cycle_id"])): _dt_to_epoch(r["trigger_at"])
            for r in cyc_rows
            if r["cycle_id"] is not None
        }
        for cid_s, info in known_by_cycle_id.items():
            trig_ep = trig_by_cid.get(cid_s)
            if trig_ep is not None:
                info["db_trigger_at"] = int(trig_ep)

        return cls.build_from_data(
            store,
            timeline=timeline,
            reports=reports,
            known_by_cycle_id=known_by_cycle_id,
            daily_quota=daily_quota,
            sampling_log_path=sampling_log_path,
        )

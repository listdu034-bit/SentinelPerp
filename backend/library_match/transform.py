"""Section 3 shared feature transformation (ported identically from audited engine).

One shared Numba-accelerated transform used by historical references and live
evaluation alike. Preserves exact NaN masks for every missing cell and enforces:
  - Per-bar ratio ``known_at <= decision_time`` causality.
  - Spot ``ZERO`` trades = 0 (not missing); ``has_spot`` decided by pair mapping
    (not NO_SPOT_PAIR) plus any finite spot observation in the 48h window.
  - Median == 0: log-ratio and cum-delta channels dividing by that median stay
    NaN for the entire window, for references and live alike.
  - Heavy gaps: a 577-bar window with > 10% missing bars (> 57 bars) is rejected
    with reason ``heavy_gaps``, for references and live alike.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numba
import numpy as np

from backend.library_match.constants import DECISION_DELAY_SEC

WINDOW_BARS = 577  # 48h (576) + latest 5m bar (1)
EARLY_BARS = 481  # first 40h
LATE_BARS = 96  # last 8h
MAX_MISSING_BARS = int(0.10 * WINDOW_BARS)  # 57; > 10% (>= 58) => heavy_gaps
MAX_MISSING_LATE_BARS = int(0.10 * LATE_BARS)  # 9; > 10% (>= 10) => heavy_gaps
MIN_VALID_GROUP_BARS = WINDOW_BARS - MAX_MISSING_BARS  # 520 (>= 90% of 577)
MIN_VALID_LATE_BARS = LATE_BARS - MAX_MISSING_LATE_BARS  # 87 (>= 90% of 96)

# Matching v4 24h window (288 bars + latest 5m bar = 289)
V4_WINDOW_BARS = 289
V4_MAX_MISSING_BARS = int(0.10 * V4_WINDOW_BARS)  # 28; > 10% (>= 29) => heavy_gaps
V4_MIN_VALID_BARS = V4_WINDOW_BARS - V4_MAX_MISSING_BARS  # 261 (>= 90% of 289)
N_FEATURES_NO_SPOT = 22  # groups 0..5
N_FEATURES_ALL = 28  # groups 0..6

# Core channel per required non-spot data kind (>= 90% in both 577 & last 96 bars)
REQUIRED_GROUP_MASKS: tuple[tuple[str, np.uint32], ...] = (
    ("oi", np.uint32(1 << 4)),
    ("trades", np.uint32(1 << 5)),
    ("funding", np.uint32(1 << 10)),
    ("basis", np.uint32((1 << 13) | (1 << 14))),
    ("account_ls", np.uint32(1 << 17)),
    ("top_account_ls", np.uint32(1 << 18)),
    ("top_position_ls", np.uint32(1 << 19)),
)
SPOT_CORE_MASK = np.uint32(1 << 22)

# Core kinds checked on held-coin post-buy continuation q_post (ratios never block)
POST_HELD_CORE_MASKS: tuple[tuple[str, np.uint32], ...] = (
    ("price", np.uint32(1 << 3)),
    ("oi", np.uint32(1 << 4)),
    ("trades", np.uint32(1 << 5)),
    ("funding", np.uint32(1 << 10)),
    ("basis", np.uint32((1 << 13) | (1 << 14))),
)

# Group layout: (start_col, size) for each of the 7 groups
GROUP_STARTS = np.array([0, 4, 5, 10, 13, 17, 22], dtype=np.int32)
GROUP_SIZES = np.array([4, 1, 5, 3, 4, 5, 6], dtype=np.int32)


def _make_weights(n_groups: int) -> np.ndarray:
    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    w = np.empty(n_feat, dtype=np.float32)
    for g in range(n_groups):
        s = int(GROUP_STARTS[g])
        sz = int(GROUP_SIZES[g])
        w[s : s + sz] = np.float32(1.0 / np.sqrt(float(n_groups * sz)))
    return w


WEIGHTS_G6 = _make_weights(6)  # shape (22,)
WEIGHTS_G7 = _make_weights(7)  # shape (28,)
# Exact scaling between G6 and G7 on channels 0..21: w6[c] = sqrt(7/6) * w7[c]
SQRT_7_OVER_6 = np.float32(np.sqrt(7.0 / 6.0))
SQRT_6_OVER_7 = np.float32(np.sqrt(6.0 / 7.0))

INV_LN2 = np.float32(1.0 / np.log(2.0))


@dataclass
class BaseParams:
    """Fixed 48h baseline parameters (used for initial 577-bar window & post-buy)."""

    open_0: float
    oi_0: float
    med_vol: float
    med_tc: float
    med_ats: float
    acc_0: float
    tacc_0: float
    tpos_0: float
    has_spot: bool
    med_svol: float
    med_stc: float
    med_sshare: float
    end_cum_delta: float
    end_cum_sdelta: float

    def to_array(self) -> np.ndarray:
        return np.array(
            [
                self.open_0,
                self.oi_0,
                self.med_vol,
                self.med_tc,
                self.med_ats,
                self.acc_0,
                self.tacc_0,
                self.tpos_0,
                1.0 if self.has_spot else 0.0,
                self.med_svol,
                self.med_stc,
                self.med_sshare,
                self.end_cum_delta,
                self.end_cum_sdelta,
            ],
            dtype=np.float64,
        )

    @classmethod
    def from_array(cls, a: np.ndarray) -> BaseParams:
        return cls(
            open_0=float(a[0]),
            oi_0=float(a[1]),
            med_vol=float(a[2]),
            med_tc=float(a[3]),
            med_ats=float(a[4]),
            acc_0=float(a[5]),
            tacc_0=float(a[6]),
            tpos_0=float(a[7]),
            has_spot=bool(a[8] > 0.5),
            med_svol=float(a[9]),
            med_stc=float(a[10]),
            med_sshare=float(a[11]),
            end_cum_delta=float(a[12]),
            end_cum_sdelta=float(a[13]),
        )


@dataclass
class TransformedWindow:
    features: np.ndarray  # (L, 28) float32, NaN for missing cells
    valid_mask: np.ndarray  # (L,) uint32 bitmask (bit c = 1 iff features[i, c] finite)
    has_spot: bool
    base: BaseParams


@numba.njit(cache=True)
def _first_valid_pos(arr: np.ndarray, s: int, e: int) -> float:
    for i in range(s, e):
        v = arr[i]
        if np.isfinite(v) and v > 0.0:
            return float(v)
    return np.nan


@numba.njit(cache=True)
def _first_valid_ratio(
    arr: np.ndarray,
    lag: np.ndarray,
    s: int,
    e: int,
    t0_epoch: int,
    decision_time: int,
) -> float:
    for i in range(s, e):
        v = arr[i]
        if np.isfinite(v) and v > 0.0:
            bar_t = t0_epoch + i * 300
            if bar_t + int(lag[i]) <= decision_time:
                return float(v)
    return np.nan


@numba.njit(cache=True)
def _nanmedian_slice(arr: np.ndarray, s: int, e: int) -> float:
    buf = np.empty(e - s, dtype=np.float32)
    n = 0
    for i in range(s, e):
        v = arr[i]
        if np.isfinite(v):
            buf[n] = v
            n += 1
    if n == 0:
        return np.nan
    sub = buf[:n]
    sub.sort()
    mid = n // 2
    if n % 2 == 1:
        return float(sub[mid])
    return 0.5 * (float(sub[mid - 1]) + float(sub[mid]))


@numba.njit(cache=True)
def _compute_base_params_numba(
    s: int,
    e: int,  # exclusive, e - s == 577
    t0_epoch: int,
    decision_time: int,
    open_a: np.ndarray,
    oi_a: np.ndarray,
    vol_a: np.ndarray,
    tc_a: np.ndarray,
    ats_a: np.ndarray,
    acc_a: np.ndarray,
    acc_lag: np.ndarray,
    tacc_a: np.ndarray,
    tacc_lag: np.ndarray,
    tpos_a: np.ndarray,
    tpos_lag: np.ndarray,
    spot_valid_a: np.ndarray,
    svol_a: np.ndarray,
    stc_a: np.ndarray,
    sshare_a: np.ndarray,
    sprem_a: np.ndarray,
) -> np.ndarray:
    out = np.full(14, np.nan, dtype=np.float64)
    out[0] = _first_valid_pos(open_a, s, e)
    out[1] = _first_valid_pos(oi_a, s, e)
    out[2] = _nanmedian_slice(vol_a, s, e)
    out[3] = _nanmedian_slice(tc_a, s, e)
    out[4] = _nanmedian_slice(ats_a, s, e)
    out[5] = _first_valid_ratio(acc_a, acc_lag, s, e, t0_epoch, decision_time)
    out[6] = _first_valid_ratio(tacc_a, tacc_lag, s, e, t0_epoch, decision_time)
    out[7] = _first_valid_ratio(tpos_a, tpos_lag, s, e, t0_epoch, decision_time)

    # has_spot belongs to the coin's pair (spot_valid[e-1] != 0, i.e., not NO_SPOT_PAIR)
    # plus any finite spot observation in the 48h window. One ZERO or MISSING bar at
    # e-1 does NOT flip a spot coin to no_spot.
    has_spot = False
    if spot_valid_a[e - 1] != 0:
        for i in range(s, e):
            if (
                np.isfinite(svol_a[i])
                or np.isfinite(stc_a[i])
                or np.isfinite(sshare_a[i])
                or np.isfinite(sprem_a[i])
            ):
                has_spot = True
                break
    out[8] = 1.0 if has_spot else 0.0
    if has_spot:
        out[9] = _nanmedian_slice(svol_a, s, e)
        out[10] = _nanmedian_slice(stc_a, s, e)
        out[11] = _nanmedian_slice(sshare_a, s, e)
    out[12] = 0.0
    out[13] = 0.0
    return out


@numba.njit(cache=True)
def _transform_slice_numba(
    s: int,
    e: int,
    t0_epoch: int,
    decision_time: int,
    per_bar_delay_sec: int,
    base: np.ndarray,
    init_cum_delta: float,
    init_cum_sdelta: float,
    open_a: np.ndarray,
    high_a: np.ndarray,
    low_a: np.ndarray,
    close_a: np.ndarray,
    oi_a: np.ndarray,
    vol_a: np.ndarray,
    tc_a: np.ndarray,
    ats_a: np.ndarray,
    delta_a: np.ndarray,
    fr_a: np.ndarray,
    fi_a: np.ndarray,
    b_avg_a: np.ndarray,
    b_last_a: np.ndarray,
    b_min_a: np.ndarray,
    b_max_a: np.ndarray,
    acc_a: np.ndarray,
    acc_lag: np.ndarray,
    tacc_a: np.ndarray,
    tacc_lag: np.ndarray,
    tpos_a: np.ndarray,
    tpos_lag: np.ndarray,
    svol_a: np.ndarray,
    stc_a: np.ndarray,
    sdelta_a: np.ndarray,
    sshare_a: np.ndarray,
    sprem_a: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, float, float]:
    length = e - s
    feat = np.full((length, N_FEATURES_ALL), np.nan, dtype=np.float32)
    mask = np.zeros(length, dtype=np.uint32)

    open_0 = base[0]
    oi_0 = base[1]
    med_vol = base[2]
    med_tc = base[3]
    med_ats = base[4]
    acc_0 = base[5]
    tacc_0 = base[6]
    tpos_0 = base[7]
    has_spot = base[8] > 0.5
    med_svol = base[9]
    med_stc = base[10]
    med_sshare = base[11]

    has_open0 = np.isfinite(open_0) and open_0 > 0.0
    has_oi0 = np.isfinite(oi_0) and oi_0 > 0.0

    # When median == 0 (or NaN), channels scaling by that median stay NaN.
    has_med_vol = np.isfinite(med_vol) and med_vol > 0.0
    c_vol = 0.1 * med_vol if has_med_vol else 0.0
    d_vol = (med_vol + c_vol) if has_med_vol else 1.0
    d_cdel = (med_vol * 12.0) if has_med_vol else 1.0

    has_med_tc = np.isfinite(med_tc) and med_tc > 0.0
    c_tc = 0.1 * med_tc if has_med_tc else 0.0
    d_tc = (med_tc + c_tc) if has_med_tc else 1.0

    has_med_ats = np.isfinite(med_ats) and med_ats > 0.0
    c_ats = 0.1 * med_ats if has_med_ats else 0.0
    d_ats = (med_ats + c_ats) if has_med_ats else 1.0

    has_acc0 = np.isfinite(acc_0) and acc_0 > 0.0
    has_tacc0 = np.isfinite(tacc_0) and tacc_0 > 0.0
    has_tpos0 = np.isfinite(tpos_0) and tpos_0 > 0.0

    has_med_svol = has_spot and np.isfinite(med_svol) and med_svol > 0.0
    c_svol = 0.1 * med_svol if has_med_svol else 0.0
    d_svol = (med_svol + c_svol) if has_med_svol else 1.0
    d_scdel = (med_svol * 12.0) if has_med_svol else 1.0

    has_med_stc = has_spot and np.isfinite(med_stc) and med_stc > 0.0
    c_stc = 0.1 * med_stc if has_med_stc else 0.0
    d_stc = (med_stc + c_stc) if has_med_stc else 1.0

    has_med_sshare = has_spot and np.isfinite(med_sshare)

    cum_delta = init_cum_delta
    cum_sdelta = init_cum_sdelta

    for k in range(length):
        idx = s + k
        bar_t = t0_epoch + idx * 300
        m = np.uint32(0)

        # Group 0: Price (0..3)
        if has_open0:
            v0 = open_a[idx]
            if np.isfinite(v0) and v0 > 0.0:
                feat[k, 0] = np.float32(np.log(float(v0) / open_0) * 10.0)
                m |= np.uint32(1 << 0)
            v1 = high_a[idx]
            if np.isfinite(v1) and v1 > 0.0:
                feat[k, 1] = np.float32(np.log(float(v1) / open_0) * 10.0)
                m |= np.uint32(1 << 1)
            v2 = low_a[idx]
            if np.isfinite(v2) and v2 > 0.0:
                feat[k, 2] = np.float32(np.log(float(v2) / open_0) * 10.0)
                m |= np.uint32(1 << 2)
            v3 = close_a[idx]
            if np.isfinite(v3) and v3 > 0.0:
                feat[k, 3] = np.float32(np.log(float(v3) / open_0) * 10.0)
                m |= np.uint32(1 << 3)

        # Group 1: OI (4)
        if has_oi0:
            voi = oi_a[idx]
            if np.isfinite(voi) and voi > 0.0:
                feat[k, 4] = np.float32(np.log(float(voi) / oi_0) * 10.0)
                m |= np.uint32(1 << 4)

        # Group 2: Perp trades (5..9)
        v_vol = vol_a[idx]
        if has_med_vol and np.isfinite(v_vol) and v_vol >= 0.0:
            feat[k, 5] = np.float32(np.log((float(v_vol) + c_vol) / d_vol) * INV_LN2)
            m |= np.uint32(1 << 5)

        v_tc = tc_a[idx]
        if has_med_tc and np.isfinite(v_tc) and v_tc >= 0.0:
            feat[k, 6] = np.float32(np.log((float(v_tc) + c_tc) / d_tc) * INV_LN2)
            m |= np.uint32(1 << 6)

        v_ats = ats_a[idx]
        if has_med_ats and np.isfinite(v_ats) and v_ats >= 0.0:
            feat[k, 7] = np.float32(np.log((float(v_ats) + c_ats) / d_ats) * INV_LN2)
            m |= np.uint32(1 << 7)

        v_del = delta_a[idx]
        if np.isfinite(v_vol) and np.isfinite(v_del):
            if v_vol > 0.0:
                ratio = float(v_del) / float(v_vol)
                if ratio > 1.0:
                    ratio = 1.0
                elif ratio < -1.0:
                    ratio = -1.0
                feat[k, 8] = np.float32(ratio)
            else:
                feat[k, 8] = np.float32(0.0)
            m |= np.uint32(1 << 8)

        if np.isfinite(v_del):
            cum_delta += float(v_del)
            if has_med_vol:
                feat[k, 9] = np.float32(np.arcsinh(cum_delta / d_cdel))
                m |= np.uint32(1 << 9)

        # Group 3: Funding (10..12)
        v_fr = fr_a[idx]
        v_fi = fi_a[idx]
        if np.isfinite(v_fr):
            fr_scaled = float(v_fr) * 1000.0
            feat[k, 10] = np.float32(fr_scaled)
            m |= np.uint32(1 << 10)
            if np.isfinite(v_fi) and v_fi > 0.0:
                period_sec = int(round(float(v_fi))) * 3600
                if period_sec > 0 and ((bar_t + 300) % period_sec == 0):
                    feat[k, 11] = np.float32(fr_scaled)
                else:
                    feat[k, 11] = np.float32(0.0)
                m |= np.uint32(1 << 11)
        if np.isfinite(v_fi) and v_fi > 0.0:
            feat[k, 12] = np.float32(4.0 / float(v_fi) - 1.0)
            m |= np.uint32(1 << 12)

        # Group 4: Basis (13..16)
        b0 = b_avg_a[idx]
        if np.isfinite(b0):
            feat[k, 13] = np.float32(float(b0) * 0.01)
            m |= np.uint32(1 << 13)
        b1 = b_last_a[idx]
        if np.isfinite(b1):
            feat[k, 14] = np.float32(float(b1) * 0.01)
            m |= np.uint32(1 << 14)
        b2 = b_min_a[idx]
        if np.isfinite(b2):
            feat[k, 15] = np.float32(float(b2) * 0.01)
            m |= np.uint32(1 << 15)
        b3 = b_max_a[idx]
        if np.isfinite(b3):
            feat[k, 16] = np.float32(float(b3) * 0.01)
            m |= np.uint32(1 << 16)

        # Group 5: Ratios (17..21) with known_at <= eff_dt mask
        eff_dt = decision_time
        if per_bar_delay_sec >= 0:
            bar_cap = bar_t + per_bar_delay_sec
            if bar_cap < eff_dt:
                eff_dt = bar_cap
        r_acc = np.nan
        r_tacc = np.nan
        r_tpos = np.nan
        if has_acc0:
            va = acc_a[idx]
            if np.isfinite(va) and va > 0.0 and (bar_t + int(acc_lag[idx]) <= eff_dt):
                r_acc = np.log(float(va) / acc_0) * 10.0
                feat[k, 17] = np.float32(r_acc)
                m |= np.uint32(1 << 17)
        if has_tacc0:
            vta = tacc_a[idx]
            if (
                np.isfinite(vta)
                and vta > 0.0
                and (bar_t + int(tacc_lag[idx]) <= eff_dt)
            ):
                r_tacc = np.log(float(vta) / tacc_0) * 10.0
                feat[k, 18] = np.float32(r_tacc)
                m |= np.uint32(1 << 18)
        if has_tpos0:
            vtp = tpos_a[idx]
            if (
                np.isfinite(vtp)
                and vtp > 0.0
                and (bar_t + int(tpos_lag[idx]) <= eff_dt)
            ):
                r_tpos = np.log(float(vtp) / tpos_0) * 10.0
                feat[k, 19] = np.float32(r_tpos)
                m |= np.uint32(1 << 19)
        if np.isfinite(r_tpos) and np.isfinite(r_tacc):
            feat[k, 20] = np.float32(r_tpos - r_tacc)
            m |= np.uint32(1 << 20)
        if np.isfinite(r_tacc) and np.isfinite(r_acc):
            feat[k, 21] = np.float32(r_tacc - r_acc)
            m |= np.uint32(1 << 21)

        # Group 6: Spot (22..27)
        if has_spot:
            v_sv = svol_a[idx]
            if has_med_svol and np.isfinite(v_sv) and v_sv >= 0.0:
                feat[k, 22] = np.float32(
                    np.log((float(v_sv) + c_svol) / d_svol) * INV_LN2
                )
                m |= np.uint32(1 << 22)

            v_stc = stc_a[idx]
            if has_med_stc and np.isfinite(v_stc) and v_stc >= 0.0:
                feat[k, 23] = np.float32(
                    np.log((float(v_stc) + c_stc) / d_stc) * INV_LN2
                )
                m |= np.uint32(1 << 23)

            v_sd = sdelta_a[idx]
            if np.isfinite(v_sv) and np.isfinite(v_sd):
                if v_sv > 0.0:
                    sr = float(v_sd) / float(v_sv)
                    if sr > 1.0:
                        sr = 1.0
                    elif sr < -1.0:
                        sr = -1.0
                    feat[k, 24] = np.float32(sr)
                else:
                    feat[k, 24] = np.float32(0.0)
                m |= np.uint32(1 << 24)

            if np.isfinite(v_sd):
                cum_sdelta += float(v_sd)
                if has_med_svol:
                    feat[k, 25] = np.float32(np.arcsinh(cum_sdelta / d_scdel))
                    m |= np.uint32(1 << 25)

            v_sh = sshare_a[idx]
            if has_med_sshare and np.isfinite(v_sh):
                feat[k, 26] = np.float32((float(v_sh) - med_sshare) * 10.0)
                m |= np.uint32(1 << 26)

            v_sp = sprem_a[idx]
            if np.isfinite(v_sp):
                feat[k, 27] = np.float32(float(v_sp) * 100.0)
                m |= np.uint32(1 << 27)

        mask[k] = m

    return feat, mask, cum_delta, cum_sdelta


def extract_window_577_checked(
    store: Any,
    coin_idx: int,
    end_bar: int,
    decision_time: int | None = None,
    *,
    allow_zero_spot_fallback: bool = False,
    enforce_completeness: bool = True,
) -> tuple[TransformedWindow | None, str]:
    """Extract and transform the 577-bar (48h + 5m) window ending at end_bar.

    Returns ``(TransformedWindow, 'ok')`` or ``(None, reason)`` where reason is
    one of ``'no_history'``, ``'missing_bar'``, ``'heavy_gaps'``, or
    ``'incomplete:<kinds>'``.
    Dual 90% rule (full 577 bars AND last 96 bars alone, <= 57 and <= 9 missing):
      - ``bar_present`` must pass both (>= 520/577 and >= 87/96), else ``heavy_gaps``.
      - Core channels per required kind (oi:4, trades:5, funding:10, basis:13|14,
        account_ls:17, top_account_ls:18, top_position_ls:19) must pass both.
      - Spot (core channel 22): coins without a spot pair (``spot_valid == 0``)
        stay no-spot windows. Live coins with a spot pair must pass spot >= 90%
        in both 577 and last 96 (0% spot data on a paired coin is
        ``incomplete:spot``). Historical references before the spot pair was
        listed (``allow_zero_spot_fallback=True``) keep the 0% no-spot fallback.
      - When ``enforce_completeness=False`` (rebuilding the frozen base of an
        already-holding pick), skips gap and per-kind gates so restarts, revised
        bars, or stricter rule versions never freeze checks on open positions.
    """
    if end_bar < WINDOW_BARS - 1 or end_bar >= store.n_bars:
        return None, "no_history"
    if enforce_completeness and store.get_bar_present(coin_idx, end_bar) == 0:
        return None, "missing_bar"
    s = end_bar - (WINDOW_BARS - 1)
    e = end_bar + 1
    f32, lag, flg = store.extract_coin_window_buffers(coin_idx, s, e)
    if enforce_completeness:
        bp_win = flg[:, 0]
        if not np.any(bp_win[:12]):
            return None, "no_history"
        missing_bars = int(WINDOW_BARS - int(np.count_nonzero(bp_win)))
        missing_late = int(LATE_BARS - int(np.count_nonzero(bp_win[-LATE_BARS:])))
        if missing_bars > MAX_MISSING_BARS or missing_late > MAX_MISSING_LATE_BARS:
            return None, "heavy_gaps"

    t0_slice_epoch = store.idx_to_time(s)
    if decision_time is None:
        decision_time = store.idx_to_time(end_bar) + DECISION_DELAY_SEC

    base_arr = _compute_base_params_numba(
        0,
        WINDOW_BARS,
        t0_slice_epoch,
        decision_time,
        f32[:, 0],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        flg[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 21],
        f32[:, 22],
    )
    if not np.isfinite(base_arr[0]):
        return None, "no_history"

    feat, mask, end_cdel, end_csdel = _transform_slice_numba(
        0,
        WINDOW_BARS,
        t0_slice_epoch,
        decision_time,
        -1,
        base_arr,
        0.0,
        0.0,
        f32[:, 0],
        f32[:, 1],
        f32[:, 2],
        f32[:, 3],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 8],
        f32[:, 9],
        f32[:, 10],
        f32[:, 11],
        f32[:, 12],
        f32[:, 13],
        f32[:, 14],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 20],
        f32[:, 21],
        f32[:, 22],
    )
    base_arr[12] = end_cdel
    base_arr[13] = end_csdel

    has_spot = bool(base_arr[8] > 0.5)
    if enforce_completeness:
        # Dual 90% core-channel gate (577 bars AND last 96 bars alone)
        late_mask = mask[-LATE_BARS:]
        missing_kinds: list[str] = []
        for kind_name, gmask in REQUIRED_GROUP_MASKS:
            if (
                int(np.count_nonzero(mask & gmask)) < MIN_VALID_GROUP_BARS
                or int(np.count_nonzero(late_mask & gmask)) < MIN_VALID_LATE_BARS
            ):
                missing_kinds.append(kind_name)

        has_spot_pair = int(flg[-1, 1]) != 0
        if has_spot_pair:
            if not has_spot:
                if not allow_zero_spot_fallback:
                    missing_kinds.append("spot")
            else:
                if (
                    int(np.count_nonzero(mask & SPOT_CORE_MASK)) < MIN_VALID_GROUP_BARS
                    or int(np.count_nonzero(late_mask & SPOT_CORE_MASK))
                    < MIN_VALID_LATE_BARS
                ):
                    missing_kinds.append("spot")

        if missing_kinds:
            return None, "incomplete:" + ",".join(missing_kinds)

    return (
        TransformedWindow(
            features=feat,
            valid_mask=mask,
            has_spot=has_spot,
            base=BaseParams.from_array(base_arr),
        ),
        "ok",
    )


def check_q_post_completeness(q_post_mask: np.ndarray) -> list[str]:
    """Check held-coin post-buy continuation for severe outages (>10% AND >1 bar).

    Checks ONLY price (3), oi (4), trades (5), funding (10), and basis (13|14).
    The three polling ratios (17, 18, 19) are masked equally against every
    reference and never stop a hold/exit judgement.
    """
    hold = int(q_post_mask.shape[0])
    if hold <= 1:
        return []
    max_miss = max(1, hold // 10)
    bad: list[str] = []
    for kind_name, gmask in POST_HELD_CORE_MASKS:
        missing = hold - int(np.count_nonzero(q_post_mask & gmask))
        if missing > max_miss:
            bad.append(kind_name)
    return bad


def post_completeness_valid_prefix(post_mask: np.ndarray) -> np.ndarray:
    """Return bool[n]: `out[h-1]` iff `check_q_post_completeness(post_mask[:h])` ok."""
    n = int(post_mask.shape[0])
    ok = np.ones(n, dtype=np.bool_)
    if n <= 1:
        return ok
    hs = np.arange(1, n + 1, dtype=np.int32)
    max_miss = np.maximum(1, hs // 10)
    for _, gmask in POST_HELD_CORE_MASKS:
        valid_cum = np.cumsum((post_mask & gmask) != 0, dtype=np.int32)
        ok &= (hs - valid_cum) <= max_miss
    ok[0] = True
    return ok


def extract_window_289_with_base(
    store: Any,
    coin_idx: int,
    end_bar: int,
    base: BaseParams,
    decision_time: int | None = None,
) -> tuple[np.ndarray, np.ndarray] | None:
    """Transform 289-bar window `[end_bar - 288 .. end_bar]` with persisted base."""
    if end_bar < V4_WINDOW_BARS - 1 or end_bar >= store.n_bars:
        return None
    s = end_bar - (V4_WINDOW_BARS - 1)
    e = end_bar + 1
    t0_slice_epoch = store.idx_to_time(s)
    if decision_time is None:
        decision_time = store.idx_to_time(end_bar) + DECISION_DELAY_SEC
    f32, lag, _ = store.extract_coin_window_buffers(coin_idx, s, e)
    base_arr = base.to_array()
    feat, mask, _, _ = _transform_slice_numba(
        0,
        V4_WINDOW_BARS,
        t0_slice_epoch,
        decision_time,
        -1,
        base_arr,
        0.0,
        0.0,
        f32[:, 0],
        f32[:, 1],
        f32[:, 2],
        f32[:, 3],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 8],
        f32[:, 9],
        f32[:, 10],
        f32[:, 11],
        f32[:, 12],
        f32[:, 13],
        f32[:, 14],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 20],
        f32[:, 21],
        f32[:, 22],
    )
    return feat, mask


def extract_window_289_checked(
    store: Any,
    coin_idx: int,
    end_bar: int,
    decision_time: int | None = None,
    *,
    allow_zero_spot_fallback: bool = False,
    enforce_completeness: bool = True,
) -> tuple[TransformedWindow | None, str]:
    """V4 Section 3: extract & transform the 289-bar (24h + 5m) window at end_bar.

    Dual 90% core-channel gate:
      - Full 289 bars: <= 28 missing (>= 261 valid) on bar_present and each core kind.
      - Last 96 bars: <= 9 missing (>= 87 valid) on bar_present and each core kind.
      - Spot (channel 22): live paired coins must pass >= 90% on both; historical
        references before spot listing (``allow_zero_spot_fallback=True``) keep
        the 0% no-spot fallback.
    """
    if end_bar < V4_WINDOW_BARS - 1 or end_bar >= store.n_bars:
        return None, "no_history"
    if enforce_completeness and store.get_bar_present(coin_idx, end_bar) == 0:
        return None, "missing_bar"
    s = end_bar - (V4_WINDOW_BARS - 1)
    e = end_bar + 1
    f32, lag, flg = store.extract_coin_window_buffers(coin_idx, s, e)
    if enforce_completeness:
        bp_win = flg[:, 0]
        if not np.any(bp_win[:12]):
            return None, "no_history"
        missing_bars = int(V4_WINDOW_BARS - int(np.count_nonzero(bp_win)))
        missing_late = int(LATE_BARS - int(np.count_nonzero(bp_win[-LATE_BARS:])))
        if missing_bars > V4_MAX_MISSING_BARS or missing_late > MAX_MISSING_LATE_BARS:
            return None, "heavy_gaps"

    t0_slice_epoch = store.idx_to_time(s)
    if decision_time is None:
        decision_time = store.idx_to_time(end_bar) + DECISION_DELAY_SEC

    base_arr = _compute_base_params_numba(
        0,
        V4_WINDOW_BARS,
        t0_slice_epoch,
        decision_time,
        f32[:, 0],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        flg[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 21],
        f32[:, 22],
    )
    if not np.isfinite(base_arr[0]):
        return None, "no_history"

    feat, mask, end_cdel, end_csdel = _transform_slice_numba(
        0,
        V4_WINDOW_BARS,
        t0_slice_epoch,
        decision_time,
        -1,
        base_arr,
        0.0,
        0.0,
        f32[:, 0],
        f32[:, 1],
        f32[:, 2],
        f32[:, 3],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 8],
        f32[:, 9],
        f32[:, 10],
        f32[:, 11],
        f32[:, 12],
        f32[:, 13],
        f32[:, 14],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 20],
        f32[:, 21],
        f32[:, 22],
    )
    base_arr[12] = end_cdel
    base_arr[13] = end_csdel

    has_spot = bool(base_arr[8] > 0.5)
    if enforce_completeness:
        late_mask = mask[-LATE_BARS:]
        missing_kinds: list[str] = []
        for kind_name, gmask in REQUIRED_GROUP_MASKS:
            if (
                int(np.count_nonzero(mask & gmask)) < V4_MIN_VALID_BARS
                or int(np.count_nonzero(late_mask & gmask)) < MIN_VALID_LATE_BARS
            ):
                missing_kinds.append(kind_name)

        has_spot_pair = int(flg[-1, 1]) != 0
        if has_spot_pair:
            if not has_spot:
                if not allow_zero_spot_fallback:
                    missing_kinds.append("spot")
            else:
                if (
                    int(np.count_nonzero(mask & SPOT_CORE_MASK)) < V4_MIN_VALID_BARS
                    or int(np.count_nonzero(late_mask & SPOT_CORE_MASK))
                    < MIN_VALID_LATE_BARS
                ):
                    missing_kinds.append("spot")

        if missing_kinds:
            return None, "incomplete:" + ",".join(missing_kinds)

    return (
        TransformedWindow(
            features=feat,
            valid_mask=mask,
            has_spot=has_spot,
            base=BaseParams.from_array(base_arr),
        ),
        "ok",
    )


def extract_ledger_v4(
    store: Any,
    coin_idx: int,
    start_bar: int,
    post_end_bar: int,
    *,
    pre_decision_time: int | None = None,
    post_decision_time: int | None = None,
    allow_zero_spot_fallback: bool = True,
    enforce_completeness: bool = True,
) -> tuple[TransformedWindow | None, str]:
    """Extract a whole v4 ledger ``[start_bar - 288 .. post_end_bar]`` with fixed base.

    The 289-bar pre-window ``[start_bar - 288 .. start_bar]`` fixes ``BaseParams``
    and is checked under the dual-90% gate; any post bars ``[start_bar+1..post_end]``
    are transformed with that frozen base and concatenated seamlessly.
    """
    win_pre, reason = extract_window_289_checked(
        store,
        coin_idx,
        start_bar,
        decision_time=pre_decision_time,
        allow_zero_spot_fallback=allow_zero_spot_fallback,
        enforce_completeness=enforce_completeness,
    )
    if win_pre is None:
        return None, reason

    capped_end = min(int(post_end_bar), store.n_bars - 1)
    if capped_end <= start_bar:
        return win_pre, "ok"

    post_feat, post_mask = extract_post_segment(
        store,
        coin_idx,
        start_bar + 1,
        capped_end,
        win_pre.base,
        decision_time=post_decision_time,
    )
    full_feat = np.concatenate([win_pre.features, post_feat], axis=0)
    full_mask = np.concatenate([win_pre.valid_mask, post_mask], axis=0)
    return (
        TransformedWindow(
            features=full_feat,
            valid_mask=full_mask,
            has_spot=win_pre.has_spot,
            base=win_pre.base,
        ),
        "ok",
    )


def extract_window_577(
    store: Any,
    coin_idx: int,
    end_bar: int,
    decision_time: int | None = None,
) -> TransformedWindow | None:
    """Convenience wrapper returning TransformedWindow or None."""
    win, _ = extract_window_577_checked(
        store, coin_idx, end_bar, decision_time=decision_time
    )
    return win


def extract_post_segment(
    store: Any,
    coin_idx: int,
    start_bar: int,
    end_bar: int,
    base: BaseParams,
    decision_time: int | None = None,
    *,
    per_bar_decision_delay: int | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Transform bars [start_bar .. end_bar] inclusive using frozen BaseParams.

    When `per_bar_decision_delay` is set (e.g. `DECISION_DELAY_SEC`), each bar `k`
    only sees ratios whose `known_at <= min(decision_time, bar_t + delay)`.
    """
    t0_slice_epoch = store.idx_to_time(start_bar)
    if decision_time is None:
        decision_time = store.idx_to_time(end_bar) + DECISION_DELAY_SEC
    delay_sec = -1 if per_bar_decision_delay is None else int(per_bar_decision_delay)
    f32, lag, _ = store.extract_coin_window_buffers(coin_idx, start_bar, end_bar + 1)
    base_arr = base.to_array()
    feat, mask, _, _ = _transform_slice_numba(
        0,
        end_bar - start_bar + 1,
        t0_slice_epoch,
        decision_time,
        delay_sec,
        base_arr,
        base.end_cum_delta,
        base.end_cum_sdelta,
        f32[:, 0],
        f32[:, 1],
        f32[:, 2],
        f32[:, 3],
        f32[:, 4],
        f32[:, 5],
        f32[:, 6],
        f32[:, 7],
        f32[:, 8],
        f32[:, 9],
        f32[:, 10],
        f32[:, 11],
        f32[:, 12],
        f32[:, 13],
        f32[:, 14],
        f32[:, 15],
        lag[:, 0],
        f32[:, 17],
        lag[:, 2],
        f32[:, 16],
        lag[:, 1],
        f32[:, 18],
        f32[:, 19],
        f32[:, 20],
        f32[:, 21],
        f32[:, 22],
    )
    return feat, mask

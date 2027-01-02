"""Matching v4 exact weighted DTW and lossless low-memory fast search kernels.

Unified weights across Section 4 (H = 0) and Section 5 (H >= 1):
  - Query ledger Q[0 .. 288 + H]:
      w(i) = 1.0 for i < 240  (first 20h, 240 bars)
      w(i) = 4.0 for i >= 240 (last 4h + latest bar + post-buy H bars)
  - Step cost at (i, j) = w(i) * d^2(Q[i], R[j]).
  - Total gap = sqrt(total_cost / (436 + 4 * H)).
  - Warping window: S = 12 at H = 0; S = clip(H // 2, 12, 24) + |H - L| at H >= 1.
  - Zero separate w7 array: all kernels read raw float32 + uint32 mask directly
    and apply WEIGHTS_G7_SQ on the fly, cutting mmap/RAM footprint in half (< 2 GB
    shared across a 4-process scan).
"""

from __future__ import annotations

import numba
import numpy as np

from backend.library_match.constants import (
    V4_BASE_DENOM,
    V4_LOW_WEIGHT_BARS,
    V4_PT_GOOD_RISING,
    V4_REL_NORM_FLOOR,
)
from backend.library_match.dist import (
    FULL_MASK_G6,
    FULL_MASK_G7,
    GROUP_MASKS,
    NO_BMINMAX_G6,
    NO_BMINMAX_G7,
    SCALE_SQ_G6,
    _bar_sq_dist_masked,
)
from backend.library_match.transform import (
    GROUP_SIZES,
    GROUP_STARTS,
    N_FEATURES_ALL,
    N_FEATURES_NO_SPOT,
    V4_WINDOW_BARS,
    WEIGHTS_G7,
)

V4_SHIFT_BUY = 12  # 1 hour at H = 0
V4_POST_WEIGHT = np.float32(4.0)
V4_BASE_DENOM_F32 = np.float32(float(V4_BASE_DENOM))  # 436.0
V4_REL_NORM_FLOOR_F32 = np.float32(float(V4_REL_NORM_FLOOR))  # 0.25
WEIGHTS_G7_SQ = (WEIGHTS_G7.astype(np.float64) ** 2).astype(np.float32)
_PRUNE_REL_EPS = np.float32(1e-5)
_PRUNE_ABS_EPS = np.float32(1e-5)


@numba.njit(cache=True, nogil=True, inline="always")
def _bar_sq_norm_zero_numba(
    row: np.ndarray,
    mask: np.uint32,
    n_groups: int,
) -> np.float32:
    """Exact group-balanced masked squared distance from ``row`` to zero vector."""
    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    full_mask = FULL_MASK_G7 if n_groups == 7 else FULL_MASK_G6
    no_bm_mask = NO_BMINMAX_G7 if n_groups == 7 else NO_BMINMAX_G6
    m = mask & full_mask
    if m == full_mask:
        s = np.float32(0.0)
        for c in range(n_feat):
            v = row[c]
            s += v * v * WEIGHTS_G7_SQ[c]
        return s * sq_scale
    if m == no_bm_mask:
        s = np.float32(0.0)
        for c in range(13):
            v = row[c]
            s += v * v * WEIGHTS_G7_SQ[c]
        v13 = row[13]
        v14 = row[14]
        s += np.float32(2.0) * (
            v13 * v13 * WEIGHTS_G7_SQ[13] + v14 * v14 * WEIGHTS_G7_SQ[14]
        )
        for c in range(17, n_feat):
            v = row[c]
            s += v * v * WEIGHTS_G7_SQ[c]
        return s * sq_scale
    g_valid = 0
    total = np.float32(0.0)
    for g in range(n_groups):
        gm = m & GROUP_MASKS[g]
        if gm == 0:
            continue
        st = GROUP_STARTS[g]
        sz = GROUP_SIZES[g]
        if gm == GROUP_MASKS[g]:
            gs = np.float32(0.0)
            for c in range(st, st + sz):
                v = row[c]
                gs += v * v
            total += gs / np.float32(sz)
            g_valid += 1
        else:
            k = 0
            gs = np.float32(0.0)
            for c in range(st, st + sz):
                if (m >> np.uint32(c)) & np.uint32(1):
                    v = row[c]
                    gs += v * v
                    k += 1
            if k > 0:
                total += gs / np.float32(k)
                g_valid += 1
    if g_valid == 0:
        return np.float32(0.0)
    return total / np.float32(g_valid)


@numba.njit(cache=True, nogil=True)
def window_movement_norm_v4_numba(
    raw: np.ndarray,
    mask: np.ndarray,
    n_groups: int,
) -> np.float32:
    """Weighted RMS movement norm M_G(X) against zero vector (V4FIX Sec 3)."""
    n_len = raw.shape[0]
    n_low = V4_LOW_WEIGHT_BARS if V4_LOW_WEIGHT_BARS < n_len else n_len
    n_high = n_len - n_low
    denom = np.float32(float(n_low) + float(V4_POST_WEIGHT) * float(n_high))
    if denom <= np.float32(0.0):
        return np.float32(0.0)
    acc = np.float32(0.0)
    for i in range(n_len):
        sq = _bar_sq_norm_zero_numba(raw[i], mask[i], n_groups)
        acc += sq * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else sq
    return np.float32(np.sqrt(acc / denom))


@numba.njit(cache=True, nogil=True)
def prefix_zero_cost_v4_numba(
    raw: np.ndarray,
    mask: np.ndarray,
    n_groups: int,
) -> np.ndarray:
    """Prefix sums of ``w(j) * d_G^2(raw[j], 0)`` for O(1) ``M_G(R; L)`` lookup."""
    n_len = raw.shape[0]
    pref = np.zeros(n_len + 1, dtype=np.float32)
    acc = np.float32(0.0)
    for j in range(n_len):
        sq = _bar_sq_norm_zero_numba(raw[j], mask[j], n_groups)
        acc += sq * V4_POST_WEIGHT if j >= V4_LOW_WEIGHT_BARS else sq
        pref[j + 1] = acc
    return pref


@numba.njit(cache=True, nogil=True, inline="always")
def rel_norm_scale_v4(m_q: np.float32, m_r: np.float32) -> np.float32:
    """Symmetric RMS normalization denominator ``max(sqrt((Mq^2+Mr^2)/2), 0.25)``."""
    s = np.float32(np.sqrt(np.float32(0.5) * (m_q * m_q + m_r * m_r)))
    return s if s > V4_REL_NORM_FLOOR_F32 else V4_REL_NORM_FLOOR_F32


@numba.njit(cache=True, inline="always")
def v4_shift_for_hold(hold: int) -> int:
    """Warping window S = clip(H // 2, 12, 24)."""
    s = hold // 2
    if s < 12:
        return 12
    if s > 24:
        return 24
    return s


@numba.njit(cache=True, inline="always")
def v4_l_bounds(hold: int, avail_post: int) -> tuple[int, int]:
    """Return inclusive ``(L_lo, L_hi)`` for held age ``hold >= 1``."""
    lo = (hold + 1) // 2
    if lo < 1:
        lo = 1
    hi = 2 * hold
    if hi < 6:
        hi = 6
    if hi > avail_post:
        hi = avail_post
    return lo, hi


@numba.njit(cache=True, inline="always")
def _bar_sq_dist_raw_fast(
    a_row: np.ndarray,
    b_row: np.ndarray,
    n_feat: int,
    sq_scale: np.float32,
) -> np.float32:
    s = np.float32(0.0)
    for c in range(n_feat):
        d = a_row[c] - b_row[c]
        s += d * d * WEIGHTS_G7_SQ[c]
    return s * sq_scale


@numba.njit(cache=True, inline="always")
def _bar_sq_dist_raw_no_bminmax(
    a_row: np.ndarray,
    b_row: np.ndarray,
    n_feat: int,
    sq_scale: np.float32,
) -> np.float32:
    """Exact fast path when ONLY basis_min (15) and basis_max (16) are missing."""
    s = np.float32(0.0)
    for c in range(13):
        d = a_row[c] - b_row[c]
        s += d * d * WEIGHTS_G7_SQ[c]
    d13 = a_row[13] - b_row[13]
    d14 = a_row[14] - b_row[14]
    s += np.float32(2.0) * (
        d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
    )
    for c in range(17, n_feat):
        d = a_row[c] - b_row[c]
        s += d * d * WEIGHTS_G7_SQ[c]
    return s * sq_scale


@numba.njit(cache=True, nogil=True)
def dtw_weighted_v4_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    max_shift: int,
    low_weight_bars: int = V4_LOW_WEIGHT_BARS,
    high_weight: np.float32 = V4_POST_WEIGHT,
    cap_cost: np.float32 = np.float32(1e30),
) -> np.float32:
    """Exact Section 4 & 5 unified weighted continuous DTW returning total gap.

    Step cost at cell ``(i, j)`` is ``w(i) * d^2(Q[i], R[j])`` where
    ``w(i) = 1`` for ``i < 240`` and ``w(i) = 4`` for ``i >= 240``.
    Denominator = ``240 + 4 * (len(Q) - 240) = 436 + 4 * H``.
    Total gap = ``sqrt(total_cost / denom)``.
    """
    len1 = q_raw.shape[0]
    len2 = r_raw.shape[0]
    n_low = low_weight_bars if low_weight_bars < len1 else len1
    n_high = len1 - n_low
    denom = np.float32(float(n_low) + float(high_weight) * float(n_high))

    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    full_mask = FULL_MASK_G7 if n_groups == 7 else FULL_MASK_G6
    no_bm_mask = NO_BMINMAX_G7 if n_groups == 7 else NO_BMINMAX_G6

    extra_lo = max(0, len2 - len1) + max_shift
    extra_hi = max(0, len1 - len2) + max_shift

    inf = np.float32(1e30)
    prev = np.full(len1, inf, dtype=np.float32)
    curr = np.full(len1, inf, dtype=np.float32)
    has_cap = cap_cost < np.float32(1e29)

    all_full = True
    all_no_bm = True
    for i in range(len1):
        qm = q_mask[i] & full_mask
        if qm != full_mask:
            all_full = False
        if qm != no_bm_mask:
            all_no_bm = False
        if not all_full and not all_no_bm:
            break
    if all_full or all_no_bm:
        for j in range(len2):
            rm = r_mask[j] & full_mask
            if rm != full_mask:
                all_full = False
            if rm != no_bm_mask:
                all_no_bm = False
            if not all_full and not all_no_bm:
                break

    if len1 == len2:
        # Symmetric reverse traversal visits weight-4 bars (240..288) FIRST!
        for j in range(len2 - 1, -1, -1):
            i_lo = j - extra_lo
            if i_lo < 0:
                i_lo = 0
            i_hi = j + extra_hi
            if i_hi >= len1:
                i_hi = len1 - 1

            if i_hi + 1 < len1:
                curr[i_hi + 1] = inf
            min_row = inf
            bm = r_mask[j] & full_mask

            if all_full:
                for i in range(i_hi, i_lo - 1, -1):
                    s = np.float32(0.0)
                    for c in range(n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                    cost = base_c * high_weight if i >= low_weight_bars else base_c
                    if i == len1 - 1 and j == len2 - 1:
                        val = cost
                    else:
                        best = prev[i]
                        if i + 1 < len1:
                            if curr[i + 1] < best:
                                best = curr[i + 1]
                            if prev[i + 1] < best:
                                best = prev[i + 1]
                        val = cost + best
                    curr[i] = val
                    if val < min_row:
                        min_row = val
            elif all_no_bm:
                for i in range(i_hi, i_lo - 1, -1):
                    s = np.float32(0.0)
                    for c in range(13):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    d13 = q_raw[i, 13] - r_raw[j, 13]
                    d14 = q_raw[i, 14] - r_raw[j, 14]
                    s += np.float32(2.0) * (
                        d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
                    )
                    for c in range(17, n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                    cost = base_c * high_weight if i >= low_weight_bars else base_c
                    if i == len1 - 1 and j == len2 - 1:
                        val = cost
                    else:
                        best = prev[i]
                        if i + 1 < len1:
                            if curr[i + 1] < best:
                                best = curr[i + 1]
                            if prev[i + 1] < best:
                                best = prev[i + 1]
                        val = cost + best
                    curr[i] = val
                    if val < min_row:
                        min_row = val
            else:
                b_j = r_raw[j]
                for i in range(i_hi, i_lo - 1, -1):
                    both = q_mask[i] & bm
                    if both == full_mask:
                        s = np.float32(0.0)
                        for c in range(n_feat):
                            dv = q_raw[i, c] - r_raw[j, c]
                            s += dv * dv * WEIGHTS_G7_SQ[c]
                        base_c = s * sq_scale
                    elif both == no_bm_mask:
                        s = np.float32(0.0)
                        for c in range(13):
                            dv = q_raw[i, c] - r_raw[j, c]
                            s += dv * dv * WEIGHTS_G7_SQ[c]
                        d13 = q_raw[i, 13] - r_raw[j, 13]
                        d14 = q_raw[i, 14] - r_raw[j, 14]
                        s += np.float32(2.0) * (
                            d13 * d13 * WEIGHTS_G7_SQ[13]
                            + d14 * d14 * WEIGHTS_G7_SQ[14]
                        )
                        for c in range(17, n_feat):
                            dv = q_raw[i, c] - r_raw[j, c]
                            s += dv * dv * WEIGHTS_G7_SQ[c]
                        base_c = s * sq_scale
                    else:
                        base_c = _bar_sq_dist_masked(q_raw[i], b_j, both, n_groups)
                    cost = base_c * high_weight if i >= low_weight_bars else base_c
                    if i == len1 - 1 and j == len2 - 1:
                        val = cost
                    else:
                        best = prev[i]
                        if i + 1 < len1:
                            if curr[i + 1] < best:
                                best = curr[i + 1]
                            if prev[i + 1] < best:
                                best = prev[i + 1]
                        val = cost + best
                    curr[i] = val
                    if val < min_row:
                        min_row = val

            if has_cap and min_row > cap_cost:
                return np.float32(np.inf)

            if i_lo > 0:
                curr[i_lo - 1] = inf
            tmp = prev
            prev = curr
            curr = tmp
            if i_hi + 1 < len1:
                prev[i_hi + 1] = inf

        ans = prev[0]
        if ans >= np.float32(1e29):
            return np.float32(np.inf)
        return np.float32(np.sqrt(ans / denom))

    for j in range(len2):
        i_lo = j - extra_lo
        if i_lo < 0:
            i_lo = 0
        i_hi = j + extra_hi
        if i_hi >= len1:
            i_hi = len1 - 1

        if i_lo > 0:
            curr[i_lo - 1] = inf
        min_row = inf
        bm = r_mask[j] & full_mask

        if all_full:
            for i in range(i_lo, i_hi + 1):
                s = np.float32(0.0)
                for c in range(n_feat):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                base_c = s * sq_scale
                cost = base_c * high_weight if i >= low_weight_bars else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val
        elif all_no_bm:
            for i in range(i_lo, i_hi + 1):
                s = np.float32(0.0)
                for c in range(13):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                d13 = q_raw[i, 13] - r_raw[j, 13]
                d14 = q_raw[i, 14] - r_raw[j, 14]
                s += np.float32(2.0) * (
                    d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
                )
                for c in range(17, n_feat):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                base_c = s * sq_scale
                cost = base_c * high_weight if i >= low_weight_bars else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val
        else:
            b_j = r_raw[j]
            for i in range(i_lo, i_hi + 1):
                both = q_mask[i] & bm
                if both == full_mask:
                    s = np.float32(0.0)
                    for c in range(n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                elif both == no_bm_mask:
                    s = np.float32(0.0)
                    for c in range(13):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    d13 = q_raw[i, 13] - r_raw[j, 13]
                    d14 = q_raw[i, 14] - r_raw[j, 14]
                    s += np.float32(2.0) * (
                        d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
                    )
                    for c in range(17, n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                else:
                    base_c = _bar_sq_dist_masked(q_raw[i], b_j, both, n_groups)
                cost = base_c * high_weight if i >= low_weight_bars else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val

        if has_cap and min_row > cap_cost:
            return np.float32(np.inf)

        if i_hi + 1 < len1:
            curr[i_hi + 1] = inf
        tmp = prev
        prev = curr
        curr = tmp
        if i_lo > 0:
            prev[i_lo - 1] = inf

    ans = prev[len1 - 1]
    if ans >= np.float32(1e29):
        return np.float32(np.inf)
    return np.float32(np.sqrt(ans / denom))


@numba.njit(cache=True, nogil=True)
def v4_gap_h0_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    cap_gap: np.float32 = np.float32(1e30),
) -> np.float32:
    """Exact Section 4 relative gap at H = 0: d_abs(289, S=12) / RMS_scale."""
    m_q = window_movement_norm_v4_numba(q_raw, q_mask, n_groups)
    m_r = window_movement_norm_v4_numba(r_raw, r_mask, n_groups)
    scale = rel_norm_scale_v4(m_q, m_r)
    if cap_gap < np.float32(1e29):
        c_abs = cap_gap * scale
        c_pad = c_abs * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS * scale
        cap_cost = c_pad * c_pad * V4_BASE_DENOM_F32
    else:
        cap_cost = np.float32(1e30)
    d_abs = dtw_weighted_v4_numba(
        q_raw,
        q_mask,
        r_raw,
        r_mask,
        n_groups,
        V4_SHIFT_BUY,
        V4_LOW_WEIGHT_BARS,
        V4_POST_WEIGHT,
        cap_cost,
    )
    if not np.isfinite(d_abs):
        return np.float32(np.inf)
    return np.float32(d_abs / scale)


@numba.njit(cache=True, nogil=True)
def _best_ledger_gap_range_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    valid_ls: np.ndarray,
    idx_a: int,
    idx_b: int,
    m_q: np.float32,
    r_zero_pref: np.ndarray,
    cap_gap: np.float32,
) -> tuple[np.float32, int]:
    """Exact single-pass wide-band DP returning best relative gap over [idx_a:idx_b]."""
    n_sub = idx_b - idx_a
    if n_sub <= 0:
        return np.float32(np.inf), -1
    len_q = q_raw.shape[0]
    hold = len_q - V4_WINDOW_BARS
    lo_eff = int(valid_ls[idx_a])
    hi_eff = int(valid_ls[idx_b - 1])
    shift = v4_shift_for_hold(hold)
    denom = np.float32(float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(hold))

    # Precompute exact symmetric scale per valid L and max scale in range
    scales = np.empty(n_sub, dtype=np.float32)
    scale_max = V4_REL_NORM_FLOOR_F32
    for k in range(n_sub):
        seg_l = int(valid_ls[idx_a + k])
        r_len_k = V4_WINDOW_BARS + seg_l
        r_denom_k = np.float32(
            float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(seg_l)
        )
        m_r_k = np.float32(np.sqrt(r_zero_pref[r_len_k] / r_denom_k))
        sc_k = rel_norm_scale_v4(m_q, m_r_k)
        scales[k] = sc_k
        if sc_k > scale_max:
            scale_max = sc_k

    max_r = V4_WINDOW_BARS + hi_eff
    max_elo = (hi_eff - hold if hi_eff > hold else 0) + shift
    max_ehi = (hold - lo_eff if hold > lo_eff else 0) + shift

    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    full_mask = FULL_MASK_G7 if n_groups == 7 else FULL_MASK_G6
    no_bm_mask = NO_BMINMAX_G7 if n_groups == 7 else NO_BMINMAX_G6

    all_full = True
    all_no_bm = True
    for i in range(len_q):
        qm = q_mask[i] & full_mask
        if qm != full_mask:
            all_full = False
        if qm != no_bm_mask:
            all_no_bm = False
        if not all_full and not all_no_bm:
            break
    if all_full or all_no_bm:
        for j in range(max_r):
            rm = r_mask[j] & full_mask
            if rm != full_mask:
                all_full = False
            if rm != no_bm_mask:
                all_no_bm = False
            if not all_full and not all_no_bm:
                break

    inf = np.float32(1e30)
    prev = np.full(len_q, inf, dtype=np.float32)
    curr = np.full(len_q, inf, dtype=np.float32)
    wide_end = np.full(max_r, inf, dtype=np.float32)

    cur_cap = cap_gap
    has_cap = np.isfinite(cur_cap) and cur_cap < np.float32(1e29)
    if has_cap:
        c_abs = cur_cap * scale_max
        c_pad = c_abs * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS * scale_max
        wide_cap_cost = c_pad * c_pad * denom
    else:
        wide_cap_cost = inf

    # L1-cache-resident wide-band DP (ZERO cost_buf malloc / DRAM traffic!)
    j_stop = max_r - 1
    for j in range(max_r):
        i_lo = j - max_elo
        if i_lo < 0:
            i_lo = 0
        i_hi = j + max_ehi
        if i_hi >= len_q:
            i_hi = len_q - 1

        if i_lo > 0:
            curr[i_lo - 1] = inf
        min_row = inf
        bm = r_mask[j] & full_mask

        if all_full:
            for i in range(i_lo, i_hi + 1):
                s = np.float32(0.0)
                for c in range(n_feat):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                base_c = s * sq_scale
                cost = base_c * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val
        elif all_no_bm:
            for i in range(i_lo, i_hi + 1):
                s = np.float32(0.0)
                for c in range(13):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                d13 = q_raw[i, 13] - r_raw[j, 13]
                d14 = q_raw[i, 14] - r_raw[j, 14]
                s += np.float32(2.0) * (
                    d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
                )
                for c in range(17, n_feat):
                    dv = q_raw[i, c] - r_raw[j, c]
                    s += dv * dv * WEIGHTS_G7_SQ[c]
                base_c = s * sq_scale
                cost = base_c * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val
        else:
            b_j = r_raw[j]
            for i in range(i_lo, i_hi + 1):
                both = q_mask[i] & bm
                if both == full_mask:
                    s = np.float32(0.0)
                    for c in range(n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                elif both == no_bm_mask:
                    s = np.float32(0.0)
                    for c in range(13):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    d13 = q_raw[i, 13] - r_raw[j, 13]
                    d14 = q_raw[i, 14] - r_raw[j, 14]
                    s += np.float32(2.0) * (
                        d13 * d13 * WEIGHTS_G7_SQ[13] + d14 * d14 * WEIGHTS_G7_SQ[14]
                    )
                    for c in range(17, n_feat):
                        dv = q_raw[i, c] - r_raw[j, c]
                        s += dv * dv * WEIGHTS_G7_SQ[c]
                    base_c = s * sq_scale
                else:
                    base_c = _bar_sq_dist_masked(q_raw[i], b_j, both, n_groups)
                cost = base_c * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else base_c
                if i == 0 and j == 0:
                    val = cost
                else:
                    best = prev[i]
                    if i > 0:
                        if curr[i - 1] < best:
                            best = curr[i - 1]
                        if prev[i - 1] < best:
                            best = prev[i - 1]
                    val = cost + best
                curr[i] = val
                if val < min_row:
                    min_row = val

        if has_cap and min_row > wide_cap_cost:
            j_stop = j - 1
            break

        if i_hi == len_q - 1:
            wide_end[j] = curr[len_q - 1]
        if i_hi + 1 < len_q:
            curr[i_hi + 1] = inf
        tmp = prev
        prev = curr
        curr = tmp
        if i_lo > 0:
            prev[i_lo - 1] = inf

    surv_l = np.empty(n_sub, dtype=np.int32)
    surv_lb_rel = np.empty(n_sub, dtype=np.float32)
    surv_lb_abs = np.empty(n_sub, dtype=np.float32)
    surv_sc = np.empty(n_sub, dtype=np.float32)
    n_surv = 0
    for k in range(n_sub):
        seg_l = int(valid_ls[idx_a + k])
        end_j = V4_WINDOW_BARS + seg_l - 1
        if end_j > j_stop:
            break
        lb_val = wide_end[end_j]
        if lb_val >= np.float32(1e29):
            continue
        sc_k = scales[k]
        lb_rel_k = np.float32(np.sqrt(lb_val / denom) / sc_k)
        if has_cap:
            c_rel_pad = cur_cap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
            if lb_rel_k > c_rel_pad:
                continue
        surv_l[n_surv] = seg_l
        surv_lb_rel[n_surv] = lb_rel_k
        surv_lb_abs[n_surv] = lb_val
        surv_sc[n_surv] = sc_k
        n_surv += 1

    if n_surv == 0:
        return np.float32(np.inf), -1

    order = np.argsort(surv_lb_rel[:n_surv])
    best_d = np.float32(np.inf)
    best_l = -1

    for p in range(n_surv):
        o = int(order[p])
        seg_l = int(surv_l[o])
        lb_rel_k = surv_lb_rel[o]
        lb_val = surv_lb_abs[o]
        sc_k = surv_sc[o]

        if np.isfinite(cur_cap) and cur_cap < np.float32(1e29):
            c_rel_pad = cur_cap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
            if lb_rel_k > c_rel_pad:
                break
            c_abs = c_rel_pad * sc_k
            cap_cost = c_abs * c_abs * denom
        else:
            cap_cost = inf

        extra_lo_s = (seg_l - hold if seg_l > hold else 0) + shift
        extra_hi_s = (hold - seg_l if hold > seg_l else 0) + shift
        r_end = V4_WINDOW_BARS + seg_l

        if extra_lo_s == max_elo and extra_hi_s == max_ehi:
            d_rel = lb_rel_k
        else:
            d_abs = dtw_weighted_v4_numba(
                q_raw,
                q_mask,
                r_raw[:r_end],
                r_mask[:r_end],
                n_groups,
                shift,
                V4_LOW_WEIGHT_BARS,
                V4_POST_WEIGHT,
                cap_cost,
            )
            if np.isfinite(d_abs):
                d_rel = np.float32(d_abs / sc_k)
            else:
                d_rel = np.float32(np.inf)

        if np.isfinite(d_rel):
            if d_rel < best_d or (d_rel == best_d and (best_l < 0 or seg_l < best_l)):
                best_d = d_rel
                best_l = seg_l
                if d_rel < cur_cap:
                    cur_cap = d_rel

    return best_d, best_l


@numba.njit(cache=True, nogil=True)
def _collect_valid_ls_numba(
    r_mask: np.ndarray,
    lo: int,
    hi: int,
    n_groups: int,
) -> tuple[np.ndarray, int]:
    """Return ``(valid_ls, n_valid)`` passing 90% per-core-kind completeness."""
    n_chk = 9 if n_groups == 7 else 8
    pref = np.zeros((hi + 1, n_chk), dtype=np.int32)
    m_price = np.uint32(1 << 3)
    m_oi = np.uint32(1 << 4)
    m_trd = np.uint32(1 << 5)
    m_fnd = np.uint32(1 << 10)
    m_bas = np.uint32((1 << 13) | (1 << 14))
    m_acc = np.uint32(1 << 17)
    m_tacc = np.uint32(1 << 18)
    m_tpos = np.uint32(1 << 19)
    m_spot = np.uint32(1 << 22)
    for k in range(hi):
        rm = r_mask[V4_WINDOW_BARS + k]
        pref[k + 1, 0] = pref[k, 0] + (1 if (rm & m_price) != 0 else 0)
        pref[k + 1, 1] = pref[k, 1] + (1 if (rm & m_oi) != 0 else 0)
        pref[k + 1, 2] = pref[k, 2] + (1 if (rm & m_trd) != 0 else 0)
        pref[k + 1, 3] = pref[k, 3] + (1 if (rm & m_fnd) != 0 else 0)
        pref[k + 1, 4] = pref[k, 4] + (1 if (rm & m_bas) != 0 else 0)
        pref[k + 1, 5] = pref[k, 5] + (1 if (rm & m_acc) != 0 else 0)
        pref[k + 1, 6] = pref[k, 6] + (1 if (rm & m_tacc) != 0 else 0)
        pref[k + 1, 7] = pref[k, 7] + (1 if (rm & m_tpos) != 0 else 0)
        if n_chk == 9:
            pref[k + 1, 8] = pref[k, 8] + (1 if (rm & m_spot) != 0 else 0)

    valid_ls = np.empty(hi - lo + 1, dtype=np.int32)
    n_valid = 0
    for seg_l in range(lo, hi + 1):
        req_10 = 9 * seg_l
        ok = True
        for g in range(n_chk):
            if pref[seg_l, g] * 10 < req_10:
                ok = False
                break
        if ok:
            valid_ls[n_valid] = seg_l
            n_valid += 1
    return valid_ls, n_valid


@numba.njit(cache=True, nogil=True)
def best_ledger_gap_v4_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    cap_gap: np.float32 = np.float32(1e30),
) -> tuple[np.float32, int]:
    """Find best valid continuation length ``L`` and exact weighted gap for Q vs R.

    Checks ``r_post[:L]`` >= 90% per core kind (price:3, oi:4, trades:5,
    funding:10, basis:13|14, acc:17, tacc:18, tpos:19, plus spot:22 if G=7).
    Returns ``(inf, -1)`` if no ``L`` in ``[L_lo, L_hi]`` is complete.
    """
    len_q = q_raw.shape[0]
    len_r = r_raw.shape[0]
    hold = len_q - V4_WINDOW_BARS
    if hold <= 0:
        d0 = v4_gap_h0_numba(
            q_raw[:V4_WINDOW_BARS],
            q_mask[:V4_WINDOW_BARS],
            r_raw[:V4_WINDOW_BARS],
            r_mask[:V4_WINDOW_BARS],
            n_groups,
            cap_gap,
        )
        return d0, 0

    avail_post = len_r - V4_WINDOW_BARS
    lo, hi = v4_l_bounds(hold, avail_post)
    if lo > hi:
        return np.float32(np.inf), -1

    valid_ls, n_valid = _collect_valid_ls_numba(r_mask, lo, hi, n_groups)
    if n_valid == 0:
        return np.float32(np.inf), -1

    m_q = window_movement_norm_v4_numba(q_raw, q_mask, n_groups)
    r_end_max = V4_WINDOW_BARS + int(valid_ls[n_valid - 1])
    r_zero_pref = prefix_zero_cost_v4_numba(
        r_raw[:r_end_max], r_mask[:r_end_max], n_groups
    )

    return _best_ledger_gap_range_numba(
        q_raw,
        q_mask,
        r_raw,
        r_mask,
        n_groups,
        valid_ls,
        0,
        n_valid,
        m_q,
        r_zero_pref,
        cap_gap,
    )


@numba.njit(cache=True, nogil=True)
def build_v4_bucket_envs_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    n_feat: int,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
]:
    """Prebuild 4 center-out full-ledger Keogh envelopes for H >= 1 screening.

    Splits ``[L_lo_max, L_hi_max]`` into up to 4 disjoint buckets ordered from
    ``L ~ H`` outward so each bucket has a much tighter full-ledger LB_Keogh
    (including weight-4 post bars!) and a narrower wide-band DP.
    """
    hold = q_raw.shape[0] - V4_WINDOW_BARS
    lo_all = (hold + 1) // 2
    if lo_all < 1:
        lo_all = 1
    hi_all = 2 * hold
    if hi_all < 6:
        hi_all = 6
    shift = v4_shift_for_hold(hold)

    # 4 center-out disjoint buckets covering [lo_all, hi_all]
    mid_lo = hold - (hold // 4)
    if mid_lo < lo_all:
        mid_lo = lo_all
    mid_hi = hold + (hold // 2)
    if mid_hi > hi_all:
        mid_hi = hi_all

    raw_lo = np.array([mid_lo, hold + 1, lo_all, mid_hi + 1], dtype=np.int32)
    raw_hi = np.array([hold, mid_hi, mid_lo - 1, hi_all], dtype=np.int32)

    b_lo = np.empty(4, dtype=np.int32)
    b_hi = np.empty(4, dtype=np.int32)
    b_len = np.empty(4, dtype=np.int32)
    nb = 0
    max_env = 0
    for k in range(4):
        la = int(raw_lo[k])
        lb = int(raw_hi[k])
        if la < lo_all:
            la = lo_all
        if lb > hi_all:
            lb = hi_all
        if la <= lb:
            b_lo[nb] = la
            b_hi[nb] = lb
            el = V4_WINDOW_BARS + la
            b_len[nb] = el
            if el > max_env:
                max_env = el
            nb += 1

    u_arr = np.zeros((nb, max_env, n_feat), dtype=np.float32)
    l_arr = np.zeros((nb, max_env, n_feat), dtype=np.float32)
    ev_arr = np.zeros((nb, max_env, n_feat), dtype=np.uint8)
    wm_arr = np.ones((nb, max_env), dtype=np.float32)

    for b in range(nb):
        la = int(b_lo[b])
        lb = int(b_hi[b])
        el = int(b_len[b])
        elo = (lb - hold if lb > hold else 0) + shift
        ehi = (hold - la if hold > la else 0) + shift
        u, lv, ev, wm = build_raw_weighted_keogh_env_numba(
            q_raw, q_mask, elo, ehi, el, n_feat
        )
        u_arr[b, :el] = u
        l_arr[b, :el] = lv
        ev_arr[b, :el] = ev
        wm_arr[b, :el] = wm

    return b_lo[:nb], b_hi[:nb], b_len[:nb], u_arr, l_arr, ev_arr, wm_arr


@numba.njit(cache=True, nogil=True)
def best_ledger_gap_bucketed_v4_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    b_lo: np.ndarray,
    b_hi: np.ndarray,
    b_len: np.ndarray,
    u_arr: np.ndarray,
    l_arr: np.ndarray,
    ev_arr: np.ndarray,
    wm_arr: np.ndarray,
    cap_gap: np.float32,
) -> tuple[np.float32, int]:
    """Exact lossless bucketed gap using prebuilt full-ledger Keogh envelopes."""
    len_q = q_raw.shape[0]
    len_r = r_raw.shape[0]
    hold = len_q - V4_WINDOW_BARS
    if hold <= 0:
        d0 = v4_gap_h0_numba(
            q_raw[:V4_WINDOW_BARS],
            q_mask[:V4_WINDOW_BARS],
            r_raw[:V4_WINDOW_BARS],
            r_mask[:V4_WINDOW_BARS],
            n_groups,
            cap_gap,
        )
        return d0, 0

    avail_post = len_r - V4_WINDOW_BARS
    lo, hi = v4_l_bounds(hold, avail_post)
    if lo > hi:
        return np.float32(np.inf), -1

    valid_ls, n_valid = _collect_valid_ls_numba(r_mask, lo, hi, n_groups)
    if n_valid == 0:
        return np.float32(np.inf), -1

    m_q = window_movement_norm_v4_numba(q_raw, q_mask, n_groups)
    r_end_max = V4_WINDOW_BARS + int(valid_ls[n_valid - 1])
    r_zero_pref = prefix_zero_cost_v4_numba(
        r_raw[:r_end_max], r_mask[:r_end_max], n_groups
    )

    denom = np.float32(float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(hold))
    best_d = np.float32(np.inf)
    best_l = -1
    cur_cap = cap_gap
    nb = b_lo.shape[0]

    for b in range(nb):
        la = int(b_lo[b])
        lb = int(b_hi[b])
        if la > hi or lb < lo:
            continue
        ia = 0
        while ia < n_valid and valid_ls[ia] < la:
            ia += 1
        ib = ia
        while ib < n_valid and valid_ls[ib] <= lb:
            ib += 1
        if ia >= ib:
            continue

        # Full-ledger LB_Keogh check scaled by max RMS norm in bucket [ia, ib)
        if np.isfinite(cur_cap) and cur_cap < np.float32(1e29):
            sc_max = V4_REL_NORM_FLOOR_F32
            for k in range(ia, ib):
                sl_k = int(valid_ls[k])
                rd_k = np.float32(
                    float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(sl_k)
                )
                mr_k = np.float32(np.sqrt(r_zero_pref[V4_WINDOW_BARS + sl_k] / rd_k))
                sc_k = rel_norm_scale_v4(m_q, mr_k)
                if sc_k > sc_max:
                    sc_max = sc_k
            c_abs = cur_cap * sc_max
            c_pad = c_abs * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS * sc_max
            cap_cost = c_pad * c_pad * denom
            el = int(b_len[b])
            lb_c = weighted_lb_keogh_raw_capped_numba(
                u_arr[b, :el],
                l_arr[b, :el],
                ev_arr[b, :el],
                wm_arr[b, :el],
                r_raw,
                r_mask,
                n_groups,
                cap_cost,
            )
            if not np.isfinite(lb_c) or lb_c > cap_cost:
                continue

        d_b, l_b = _best_ledger_gap_range_numba(
            q_raw,
            q_mask,
            r_raw,
            r_mask,
            n_groups,
            valid_ls,
            ia,
            ib,
            m_q,
            r_zero_pref,
            cur_cap,
        )
        if l_b >= 1 and np.isfinite(d_b):
            if d_b < best_d or (d_b == best_d and (best_l < 0 or l_b < best_l)):
                best_d = d_b
                best_l = l_b
                if d_b < cur_cap:
                    cur_cap = d_b

    return best_d, best_l


@numba.njit(cache=True, nogil=True)
def build_raw_weighted_keogh_env_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    max_elo: int,
    max_ehi: int,
    len_env: int,
    n_feat: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Build exact unweighted Keogh envelope over Q for j in [0, len_env) + w_min(j).

    Every valid warping path visits each ``j in [0, len_env)`` at some
    ``i in [max(0, j - max_elo), min(len(Q)-1, j + max_ehi)]`` with
    ``w(i) >= 4`` whenever ``j - max_elo >= 240`` else ``w(i) >= 1``.
    """
    len_q = q_raw.shape[0]
    upper = np.empty((len_env, n_feat), dtype=np.float32)
    lower = np.empty((len_env, n_feat), dtype=np.float32)
    env_valid = np.zeros((len_env, n_feat), dtype=np.uint8)
    w_min = np.ones(len_env, dtype=np.float32)

    for j in range(len_env):
        lo = j - max_elo
        if lo >= V4_LOW_WEIGHT_BARS:
            w_min[j] = V4_POST_WEIGHT
        if lo < 0:
            lo = 0
        hi = j + max_ehi
        if hi >= len_q:
            hi = len_q - 1
        if lo > hi:
            continue
        for c in range(n_feat):
            bit = np.uint32(1 << c)
            all_v = True
            u = np.float32(-1e30)
            lv = np.float32(1e30)
            for i in range(lo, hi + 1):
                if (q_mask[i] & bit) == 0:
                    all_v = False
                    break
                v = q_raw[i, c]
                if v > u:
                    u = v
                if v < lv:
                    lv = v
            if all_v:
                env_valid[j, c] = 1
                upper[j, c] = u
                lower[j, c] = lv
    return upper, lower, env_valid, w_min


@numba.njit(cache=True, nogil=True)
def weighted_lb_keogh_raw_capped_numba(
    upper: np.ndarray,
    lower: np.ndarray,
    env_valid: np.ndarray,
    w_min: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    cap_cost_raw: np.float32,
) -> np.float32:
    """Strict lower bound on weighted DTW total cost reading ONLY ``r_raw``.

    Iterates ``j`` in reverse order so high-weight (4x) post bars abort first.
    """
    len_env, dim = upper.shape
    thresh_acc = (
        cap_cost_raw if n_groups == 7 else (cap_cost_raw * np.float32(6.0 / 7.0))
    )
    acc = np.float32(0.0)
    for j in range(len_env - 1, -1, -1):
        rm = r_mask[j]
        wj = w_min[j]
        row_acc = np.float32(0.0)
        for c in range(dim):
            if env_valid[j, c] and ((rm >> np.uint32(c)) & np.uint32(1)):
                v = r_raw[j, c]
                if v > upper[j, c]:
                    d = v - upper[j, c]
                    row_acc += d * d * WEIGHTS_G7_SQ[c]
                elif v < lower[j, c]:
                    d = lower[j, c] - v
                    row_acc += d * d * WEIGHTS_G7_SQ[c]
        acc += wj * row_acc
        if acc > thresh_acc:
            return np.float32(np.inf)
    if n_groups == 6:
        acc *= SCALE_SQ_G6
    return acc


@numba.njit(cache=True, inline="always")
def _insert_top3(
    top_d: np.ndarray,
    top_r: np.ndarray,
    top_kind: np.ndarray,
    top_coin: np.ndarray,
    top_n: int,
    d_val: np.float32,
    r: int,
    kind_val: int,
    c: int,
) -> int:
    """Maintain top-3 distinct coins sorted by (distance, point_idx)."""
    pos = -1
    for m in range(top_n):
        if top_coin[m] == c:
            pos = m
            break
    if pos >= 0:
        if d_val < top_d[pos] or (d_val == top_d[pos] and r < top_r[pos]):
            top_d[pos] = d_val
            top_r[pos] = r
            top_kind[pos] = kind_val
            while pos > 0 and (
                top_d[pos] < top_d[pos - 1]
                or (top_d[pos] == top_d[pos - 1] and top_r[pos] < top_r[pos - 1])
            ):
                td = top_d[pos - 1]
                top_d[pos - 1] = top_d[pos]
                top_d[pos] = td
                tr = top_r[pos - 1]
                top_r[pos - 1] = top_r[pos]
                top_r[pos] = tr
                tk = top_kind[pos - 1]
                top_kind[pos - 1] = top_kind[pos]
                top_kind[pos] = tk
                tc = top_coin[pos - 1]
                top_coin[pos - 1] = top_coin[pos]
                top_coin[pos] = tc
                pos -= 1
        return top_n

    if top_n < 3:
        ins = top_n
        top_n += 1
    elif d_val < top_d[2] or (d_val == top_d[2] and r < top_r[2]):
        ins = 2
    else:
        return top_n

    top_d[ins] = d_val
    top_r[ins] = r
    top_kind[ins] = kind_val
    top_coin[ins] = c
    while ins > 0 and (
        top_d[ins] < top_d[ins - 1]
        or (top_d[ins] == top_d[ins - 1] and top_r[ins] < top_r[ins - 1])
    ):
        td = top_d[ins - 1]
        top_d[ins - 1] = top_d[ins]
        top_d[ins] = td
        tr = top_r[ins - 1]
        top_r[ins - 1] = top_r[ins]
        top_r[ins] = tr
        tk = top_kind[ins - 1]
        top_kind[ins - 1] = top_kind[ins]
        top_kind[ins] = tk
        tc = top_coin[ins - 1]
        top_coin[ins - 1] = top_coin[ins]
        top_coin[ins] = tc
        ins -= 1
    return top_n


@numba.njit(cache=True, nogil=True)
def eval_v4_buy_top3_brute_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    own_coin: int,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_has_spot: np.ndarray,
    pt_coins: np.ndarray,
    pt_kinds: np.ndarray,
    pt_norm6: np.ndarray,
    pt_norm7: np.ndarray,
    buy_indices: np.ndarray,
    n_coins: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, int, np.float32, int]:
    """Exact unpruned brute-force Section 4 top-3 distinct-coin relative-gap search.

    Returns ``(top3_r, top3_d, top3_kind, top3_coin, best_good_r, best_good_d, dtw)``.
    """
    q_m6 = window_movement_norm_v4_numba(q_raw, q_mask, 6)
    q_m7 = window_movement_norm_v4_numba(q_raw, q_mask, 7) if q_has_spot else q_m6

    top_r = np.full(3, -1, dtype=np.int32)
    top_d = np.full(3, np.float32(np.inf), dtype=np.float32)
    top_kind = np.full(3, -1, dtype=np.int32)
    top_coin = np.full(3, -1, dtype=np.int32)
    top_n = 0
    best_good_r = -1
    best_good_d = np.float32(np.inf)
    dtw_cnt = 0

    for idx_k in range(buy_indices.shape[0]):
        r = int(buy_indices[idx_k])
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        sc = (
            rel_norm_scale_v4(q_m7, pt_norm7[r])
            if ng == 7
            else rel_norm_scale_v4(q_m6, pt_norm6[r])
        )
        d_abs = dtw_weighted_v4_numba(
            q_raw,
            q_mask,
            pt_raw[r],
            pt_mask[r],
            ng,
            V4_SHIFT_BUY,
            V4_LOW_WEIGHT_BARS,
            V4_POST_WEIGHT,
            np.float32(1e30),
        )
        dtw_cnt += 1
        if not np.isfinite(d_abs):
            continue
        d = np.float32(d_abs / sc)
        k = int(pt_kinds[r])
        if k == V4_PT_GOOD_RISING:
            if d < best_good_d or (
                d == best_good_d and (best_good_r < 0 or r < best_good_r)
            ):
                best_good_d = d
                best_good_r = r
        top_n = _insert_top3(top_d, top_r, top_kind, top_coin, top_n, d, r, k, c)

    return (
        top_r[:top_n],
        top_d[:top_n],
        top_kind[:top_n],
        top_coin[:top_n],
        best_good_r,
        best_good_d,
        dtw_cnt,
    )


@numba.njit(cache=True, nogil=True)
def eval_v4_buy_top3_fast_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    own_coin: int,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_has_spot: np.ndarray,
    pt_coins: np.ndarray,
    pt_kinds: np.ndarray,
    pt_norm6: np.ndarray,
    pt_norm7: np.ndarray,
    good_rising_indices: np.ndarray,
    other_indices: np.ndarray,
    thresh_h0: np.float32,
    n_coins: int,
    full_top3: bool = False,
) -> tuple[bool, np.ndarray, np.ndarray, np.ndarray, np.ndarray, int, np.float32, int]:
    """Lossless LB_Keogh + cap-pruned Section 4 top-3 relative-gap buy search."""
    q_m6 = window_movement_norm_v4_numba(q_raw, q_mask, 6)
    q_m7 = window_movement_norm_v4_numba(q_raw, q_mask, 7) if q_has_spot else q_m6

    u6, l6, ev6, wm6 = build_raw_weighted_keogh_env_numba(
        q_raw, q_mask, V4_SHIFT_BUY, V4_SHIFT_BUY, V4_WINDOW_BARS, N_FEATURES_NO_SPOT
    )
    if q_has_spot:
        u7, l7, ev7, wm7 = build_raw_weighted_keogh_env_numba(
            q_raw, q_mask, V4_SHIFT_BUY, V4_SHIFT_BUY, V4_WINDOW_BARS, N_FEATURES_ALL
        )
    else:
        u7, l7, ev7, wm7 = u6, l6, ev6, wm6

    top_r = np.full(3, -1, dtype=np.int32)
    top_d = np.full(3, np.float32(np.inf), dtype=np.float32)
    top_kind = np.full(3, -1, dtype=np.int32)
    top_coin = np.full(3, -1, dtype=np.int32)
    top_n = 0
    coin_best_d = np.full(n_coins, np.float32(np.inf), dtype=np.float32)
    best_good_r = -1
    best_good_d = np.float32(np.inf)
    dtw_cnt = 0

    # Phase 1: good_rising buy-pool points first
    for idx_k in range(good_rising_indices.shape[0]):
        r = int(good_rising_indices[idx_k])
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        sc = (
            rel_norm_scale_v4(q_m7, pt_norm7[r])
            if ng == 7
            else rel_norm_scale_v4(q_m6, pt_norm6[r])
        )

        cap_d = coin_best_d[c]
        if top_n == 3 and top_d[2] < cap_d:
            cap_d = top_d[2]

        if np.isfinite(cap_d):
            c_abs = cap_d * sc
            c_pad = c_abs * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS * sc
            cap_cost = c_pad * c_pad * V4_BASE_DENOM_F32
            lb_c = (
                weighted_lb_keogh_raw_capped_numba(
                    u7, l7, ev7, wm7, pt_raw[r], pt_mask[r], 7, cap_cost
                )
                if ng == 7
                else weighted_lb_keogh_raw_capped_numba(
                    u6, l6, ev6, wm6, pt_raw[r], pt_mask[r], 6, cap_cost
                )
            )
            if not np.isfinite(lb_c) or lb_c > cap_cost:
                continue
        else:
            cap_cost = np.float32(1e30)

        d_abs = dtw_weighted_v4_numba(
            q_raw,
            q_mask,
            pt_raw[r],
            pt_mask[r],
            ng,
            V4_SHIFT_BUY,
            V4_LOW_WEIGHT_BARS,
            V4_POST_WEIGHT,
            cap_cost,
        )
        dtw_cnt += 1
        if np.isfinite(d_abs):
            d = np.float32(d_abs / sc)
            if d < best_good_d or (
                d == best_good_d and (best_good_r < 0 or r < best_good_r)
            ):
                best_good_d = d
                best_good_r = r
            if d < coin_best_d[c]:
                coin_best_d[c] = d
                top_n = _insert_top3(
                    top_d, top_r, top_kind, top_coin, top_n, d, r, V4_PT_GOOD_RISING, c
                )

    if (not full_top3) and (top_n < 2 or top_d[0] > thresh_h0):
        return (
            False,
            top_r[:top_n],
            top_d[:top_n],
            top_kind[:top_n],
            top_coin[:top_n],
            best_good_r,
            best_good_d,
            dtw_cnt,
        )

    # Phase 2: non-rising buy-pool points (good top/falling, failed passing rise test)
    for idx_k in range(other_indices.shape[0]):
        r = int(other_indices[idx_k])
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        sc = (
            rel_norm_scale_v4(q_m7, pt_norm7[r])
            if ng == 7
            else rel_norm_scale_v4(q_m6, pt_norm6[r])
        )

        cap_d = coin_best_d[c]
        if top_n == 3 and top_d[2] < cap_d:
            cap_d = top_d[2]

        if np.isfinite(cap_d):
            c_abs = cap_d * sc
            c_pad = c_abs * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS * sc
            cap_cost = c_pad * c_pad * V4_BASE_DENOM_F32
            lb_c = (
                weighted_lb_keogh_raw_capped_numba(
                    u7, l7, ev7, wm7, pt_raw[r], pt_mask[r], 7, cap_cost
                )
                if ng == 7
                else weighted_lb_keogh_raw_capped_numba(
                    u6, l6, ev6, wm6, pt_raw[r], pt_mask[r], 6, cap_cost
                )
            )
            if not np.isfinite(lb_c) or lb_c > cap_cost:
                continue
        else:
            cap_cost = np.float32(1e30)

        d_abs = dtw_weighted_v4_numba(
            q_raw,
            q_mask,
            pt_raw[r],
            pt_mask[r],
            ng,
            V4_SHIFT_BUY,
            V4_LOW_WEIGHT_BARS,
            V4_POST_WEIGHT,
            cap_cost,
        )
        dtw_cnt += 1
        if np.isfinite(d_abs):
            d = np.float32(d_abs / sc)
            if d < coin_best_d[c]:
                coin_best_d[c] = d
                k_val = int(pt_kinds[r])
                top_n = _insert_top3(
                    top_d, top_r, top_kind, top_coin, top_n, d, r, k_val, c
                )
                if not full_top3:
                    if top_kind[0] != V4_PT_GOOD_RISING:
                        return (
                            False,
                            top_r[:top_n],
                            top_d[:top_n],
                            top_kind[:top_n],
                            top_coin[:top_n],
                            best_good_r,
                            best_good_d,
                            dtw_cnt,
                        )
                    if top_n == 3:
                        non_rise = 0
                        for m in range(3):
                            if top_kind[m] != V4_PT_GOOD_RISING:
                                non_rise += 1
                        if non_rise >= 2:
                            return (
                                False,
                                top_r[:top_n],
                                top_d[:top_n],
                                top_kind[:top_n],
                                top_coin[:top_n],
                                best_good_r,
                                best_good_d,
                                dtw_cnt,
                            )

    qual = False
    if top_n == 3 and top_kind[0] == V4_PT_GOOD_RISING and top_d[0] <= thresh_h0:
        n_rise = 0
        for m in range(3):
            if top_kind[m] == V4_PT_GOOD_RISING:
                n_rise += 1
        if n_rise >= 2:
            qual = True

    return (
        qual,
        top_r[:top_n],
        top_d[:top_n],
        top_kind[:top_n],
        top_coin[:top_n],
        best_good_r,
        best_good_d,
        dtw_cnt,
    )


@numba.njit(cache=True, nogil=True)
def screen_pre_lb_v4_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    own_coin: int,
    cand_indices: np.ndarray,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_has_spot: np.ndarray,
    pt_coins: np.ndarray,
    pt_avail_post: np.ndarray,
    excluded_mask: np.ndarray,
    cap_gap: np.float32,
) -> tuple[np.ndarray, np.ndarray]:
    """Pre-window ordering over ``j=0..288`` for H >= 1 relative-gap searches.

    Note: because ``M_G(R; L)`` depends on post-buy movement, pre-window LB on
    ``0..288`` is used strictly for candidate ordering (returning ``0.0`` as
    the safe lower-bound key so no candidate with large post-buy movement can
    ever be falsely pruned before loading its continuation).
    """
    hold = q_raw.shape[0] - V4_WINDOW_BARS
    if hold <= 0:
        return np.empty(0, dtype=np.int32), np.empty(0, dtype=np.float32)

    lo_req = (hold + 1) // 2
    if lo_req < 1:
        lo_req = 1
    hi_max = 2 * hold
    if hi_max < 6:
        hi_max = 6

    shift = v4_shift_for_hold(hold)
    max_elo = max(0, hi_max - hold) + shift
    max_ehi = max(0, hold - lo_req) + shift

    u6, l6, ev6, wm6 = build_raw_weighted_keogh_env_numba(
        q_raw, q_mask, max_elo, max_ehi, V4_WINDOW_BARS, N_FEATURES_NO_SPOT
    )
    if q_has_spot:
        u7, l7, ev7, wm7 = build_raw_weighted_keogh_env_numba(
            q_raw, q_mask, max_elo, max_ehi, V4_WINDOW_BARS, N_FEATURES_ALL
        )
    else:
        u7, l7, ev7, wm7 = u6, l6, ev6, wm6

    n_c = cand_indices.shape[0]
    surv_idx = np.empty(n_c, dtype=np.int32)
    sort_key = np.empty(n_c, dtype=np.float32)
    cnt = 0
    inf32 = np.float32(1e30)

    for k in range(n_c):
        r = int(cand_indices[k])
        if pt_coins[r] == own_coin or excluded_mask[r] != 0:
            continue
        if pt_avail_post[r] < lo_req:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        lb_c = (
            weighted_lb_keogh_raw_capped_numba(
                u7, l7, ev7, wm7, pt_raw[r], pt_mask[r], 7, inf32
            )
            if ng == 7
            else weighted_lb_keogh_raw_capped_numba(
                u6, l6, ev6, wm6, pt_raw[r], pt_mask[r], 6, inf32
            )
        )
        surv_idx[cnt] = r
        sort_key[cnt] = lb_c if np.isfinite(lb_c) else inf32
        cnt += 1

    if cnt <= 1:
        return surv_idx[:cnt], np.zeros(cnt, dtype=np.float32)
    order = np.argsort(sort_key[:cnt])
    return surv_idx[:cnt][order], np.zeros(cnt, dtype=np.float32)


@numba.njit(cache=True, nogil=True)
def compute_h0_peer_top2_chunk_numba(
    a_indices: np.ndarray,
    group_pt_indices: np.ndarray,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_coins: np.ndarray,
    n_groups: int,
    d1: np.ndarray,
    c1: np.ndarray,
    d2: np.ndarray,
    c2: np.ndarray,
) -> None:
    """Compute exact 1st & 2nd distinct-coin relative peer gaps at H = 0."""
    m = group_pt_indices.shape[0]
    if m < 2:
        return
    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    inf32 = np.float32(1e30)

    norms = np.empty(m, dtype=np.float32)
    for k in range(m):
        ik = int(group_pt_indices[k])
        norms[k] = window_movement_norm_v4_numba(pt_raw[ik], pt_mask[ik], n_groups)

    lbs_rel = np.empty(m, dtype=np.float32)
    for ai in range(a_indices.shape[0]):
        a = int(a_indices[ai])
        ia = int(group_pt_indices[a])
        ca = int(pt_coins[ia])
        ma = norms[a]
        q_raw = pt_raw[ia]
        q_mask = pt_mask[ia]
        u, lv, ev, wm = build_raw_weighted_keogh_env_numba(
            q_raw, q_mask, V4_SHIFT_BUY, V4_SHIFT_BUY, V4_WINDOW_BARS, n_feat
        )
        for b in range(m):
            ib = int(group_pt_indices[b])
            if int(pt_coins[ib]) == ca:
                lbs_rel[b] = inf32
                continue
            sc = rel_norm_scale_v4(ma, norms[b])
            lb_c = weighted_lb_keogh_raw_capped_numba(
                u, lv, ev, wm, pt_raw[ib], pt_mask[ib], n_groups, inf32
            )
            lbs_rel[b] = (
                np.float32(np.sqrt(lb_c / V4_BASE_DENOM_F32) / sc)
                if np.isfinite(lb_c)
                else inf32
            )
        order = np.argsort(lbs_rel)
        best1_d = np.float32(np.inf)
        best1_c = -1
        best2_d = np.float32(np.inf)
        best2_c = -1

        for k in range(m):
            b = int(order[k])
            lb_r = lbs_rel[b]
            if lb_r >= np.float32(1e29):
                break
            ib = int(group_pt_indices[b])
            cb = int(pt_coins[ib])
            sc = rel_norm_scale_v4(ma, norms[b])
            cap_d = best2_d
            if np.isfinite(cap_d):
                cp_rel = cap_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
                if lb_r > cp_rel:
                    break
                c_abs = cp_rel * sc
                cap_cost = c_abs * c_abs * V4_BASE_DENOM_F32
            else:
                cap_cost = inf32
            d_abs = dtw_weighted_v4_numba(
                q_raw,
                q_mask,
                pt_raw[ib],
                pt_mask[ib],
                n_groups,
                V4_SHIFT_BUY,
                V4_LOW_WEIGHT_BARS,
                V4_POST_WEIGHT,
                cap_cost,
            )
            if not np.isfinite(d_abs):
                continue
            d = np.float32(d_abs / sc)
            if cb == best1_c:
                if d < best1_d:
                    best1_d = d
            elif d < best1_d:
                best2_d = best1_d
                best2_c = best1_c
                best1_d = d
                best1_c = cb
            elif cb == best2_c:
                if d < best2_d:
                    best2_d = d
            elif d < best2_d:
                best2_d = d
                best2_c = cb

        d1[a] = best1_d
        c1[a] = best1_c
        d2[a] = best2_d
        c2[a] = best2_c


@numba.njit(cache=True, nogil=True)
def compute_h0_peer_top2_numba(
    group_pt_indices: np.ndarray,
    pt_raw: np.ndarray,
    pt_mask: np.ndarray,
    pt_coins: np.ndarray,
    n_groups: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Compute exact 1st & 2nd distinct-coin peer distances at H = 0 in Numba."""
    m = group_pt_indices.shape[0]
    d1 = np.full(m, np.float32(np.inf), dtype=np.float32)
    c1 = np.full(m, -1, dtype=np.int32)
    d2 = np.full(m, np.float32(np.inf), dtype=np.float32)
    c2 = np.full(m, -1, dtype=np.int32)
    if m < 2:
        return d1, c1, d2, c2
    a_all = np.arange(m, dtype=np.int32)
    compute_h0_peer_top2_chunk_numba(
        a_all, group_pt_indices, pt_raw, pt_mask, pt_coins, n_groups, d1, c1, d2, c2
    )
    return d1, c1, d2, c2


@numba.njit(cache=True, nogil=True)
def build_peer_rev_full_envs_chunk_numba(
    p_start: int,
    p_end: int,
    r_raw_all: np.ndarray,
    r_mask_all: np.ndarray,
    r_lens: np.ndarray,
    hold: int,
    b_lo: np.ndarray,
    b_hi: np.ndarray,
    n_feat: int,
    u_out: np.ndarray,
    l_out: np.ndarray,
    ev_out: np.ndarray,
) -> None:
    """Build exact full-length reverse Keogh envelopes of peers R (rows 0..288+H)."""
    len_q = V4_WINDOW_BARS + hold
    shift = v4_shift_for_hold(hold)
    nb = b_lo.shape[0]

    for p in range(p_start, p_end):
        r_len = int(r_lens[p])
        av = r_len - V4_WINDOW_BARS
        for b in range(nb):
            la = int(b_lo[b])
            lb = int(b_hi[b])
            if av < la:
                continue
            hi_cap = lb if lb < av else av
            max_j_b = V4_WINDOW_BARS + hi_cap - 1
            elo = (hi_cap - hold if hi_cap > hold else 0) + shift
            ehi = (hold - la if hold > la else 0) + shift

            for i in range(len_q):
                j_lo = i - ehi
                if j_lo < 0:
                    j_lo = 0
                j_hi = i + elo
                if j_hi > max_j_b:
                    j_hi = max_j_b
                if j_lo > j_hi:
                    continue
                for c in range(n_feat):
                    bit = np.uint32(1 << c)
                    all_v = True
                    u = np.float32(-1e30)
                    lv = np.float32(1e30)
                    for j in range(j_lo, j_hi + 1):
                        if (r_mask_all[p, j] & bit) == 0:
                            all_v = False
                            break
                        v = r_raw_all[p, j, c]
                        if v > u:
                            u = v
                        if v < lv:
                            lv = v
                    if all_v:
                        ev_out[p, b, i, c] = 1
                        u_out[p, b, i, c] = u
                        l_out[p, b, i, c] = lv


@numba.njit(cache=True, nogil=True, inline="always")
def _rev_full_lb_cost_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    u_r: np.ndarray,
    l_r: np.ndarray,
    ev_r: np.ndarray,
    n_groups: int,
    cap_cost_raw: np.float32,
) -> np.float32:
    """Exact full-length reverse LB_Keogh summing Q rows i = 288+H down to 0."""
    len_q, dim = u_r.shape
    thresh_acc = (
        cap_cost_raw if n_groups == 7 else (cap_cost_raw * np.float32(6.0 / 7.0))
    )
    acc = np.float32(0.0)
    for i in range(len_q - 1, -1, -1):
        qm = q_mask[i]
        wi = V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else np.float32(1.0)
        row_acc = np.float32(0.0)
        for c in range(dim):
            if ev_r[i, c] and ((qm >> np.uint32(c)) & np.uint32(1)):
                v = q_raw[i, c]
                if v > u_r[i, c]:
                    d = v - u_r[i, c]
                    row_acc += d * d * WEIGHTS_G7_SQ[c]
                elif v < l_r[i, c]:
                    d = l_r[i, c] - v
                    row_acc += d * d * WEIGHTS_G7_SQ[c]
        acc += wi * row_acc
        if acc > thresh_acc:
            return np.float32(np.inf)
    if n_groups == 6:
        acc *= SCALE_SQ_G6
    return acc


@numba.njit(cache=True, nogil=True)
def compute_v4_age_min_dists_chunk_numba(
    q_indices: np.ndarray,
    q_raw_all: np.ndarray,
    q_mask_all: np.ndarray,
    r_raw_all: np.ndarray,
    r_mask_all: np.ndarray,
    r_lens: np.ndarray,
    coins: np.ndarray,
    b_lo: np.ndarray,
    b_hi: np.ndarray,
    u_r_all: np.ndarray,
    l_r_all: np.ndarray,
    ev_r_all: np.ndarray,
    n_groups: int,
    out_dists: np.ndarray,
) -> None:
    """Pure-Numba lossless 1-NN relative peer distances at age H >= 1."""
    m = r_lens.shape[0]
    len_q = q_raw_all.shape[1]
    max_r_len = r_raw_all.shape[1]
    hold = len_q - V4_WINDOW_BARS
    lo_all = (hold + 1) // 2
    if lo_all < 1:
        lo_all = 1
    nb = b_lo.shape[0]
    denom = np.float32(float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(hold))
    inf32 = np.float32(1e30)

    # Precompute peer zero-cost prefixes & max M_G(R; L) per (peer, bucket)
    r_zpref_all = np.zeros((m, max_r_len + 1), dtype=np.float32)
    peer_max_mr = np.zeros((m, nb), dtype=np.float32)
    for p in range(m):
        rl = int(r_lens[p])
        zp = prefix_zero_cost_v4_numba(
            r_raw_all[p, :rl], r_mask_all[p, :rl], n_groups
        )
        r_zpref_all[p, : rl + 1] = zp
        av = rl - V4_WINDOW_BARS
        for b in range(nb):
            la = int(b_lo[b])
            lb = int(b_hi[b])
            if av < la:
                continue
            hi_c = lb if lb < av else av
            mx = np.float32(0.0)
            for sl in range(la, hi_c + 1):
                rd = np.float32(
                    float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(sl)
                )
                mv = np.float32(np.sqrt(zp[V4_WINDOW_BARS + sl] / rd))
                if mv > mx:
                    mx = mv
            peer_max_mr[p, b] = mx

    peer_lb = np.empty(m, dtype=np.float32)
    peer_b_lb = np.empty((m, nb), dtype=np.float32)

    for qi in range(q_indices.shape[0]):
        a = int(q_indices[qi])
        own_c = int(coins[a])
        q_raw = q_raw_all[a]
        q_mask = q_mask_all[a]
        m_q = window_movement_norm_v4_numba(q_raw, q_mask, n_groups)

        for p in range(m):
            if int(coins[p]) == own_c or int(r_lens[p]) - V4_WINDOW_BARS < lo_all:
                peer_lb[p] = inf32
                for b in range(nb):
                    peer_b_lb[p, b] = inf32
                continue
            av = int(r_lens[p]) - V4_WINDOW_BARS
            best_lb_p = inf32
            for b in range(nb):
                if av < int(b_lo[b]):
                    peer_b_lb[p, b] = inf32
                    continue
                lv_cost = _rev_full_lb_cost_numba(
                    q_raw,
                    q_mask,
                    u_r_all[p, b],
                    l_r_all[p, b],
                    ev_r_all[p, b],
                    n_groups,
                    inf32,
                )
                if np.isfinite(lv_cost):
                    sc_max = rel_norm_scale_v4(m_q, peer_max_mr[p, b])
                    lv_rel = np.float32(np.sqrt(lv_cost / denom) / sc_max)
                else:
                    lv_rel = inf32
                peer_b_lb[p, b] = lv_rel
                if lv_rel < best_lb_p:
                    best_lb_p = lv_rel
            peer_lb[p] = best_lb_p

        order = np.argsort(peer_lb)
        best_d = np.float32(np.inf)

        for k in range(m):
            p = int(order[k])
            lb_p = peer_lb[p]
            if lb_p >= np.float32(1e29):
                break
            if np.isfinite(best_d):
                cp_rel = best_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
                if lb_p > cp_rel:
                    break

            r_len = int(r_lens[p])
            av = r_len - V4_WINDOW_BARS
            lo_p, hi_p = v4_l_bounds(hold, av)
            if lo_p > hi_p:
                continue
            valid_ls, n_valid = _collect_valid_ls_numba(
                r_mask_all[p, :r_len], lo_p, hi_p, n_groups
            )
            if n_valid == 0:
                continue

            for b in range(nb):
                if np.isfinite(best_d):
                    cp_rel = (
                        best_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
                    )
                    if peer_b_lb[p, b] > cp_rel:
                        continue
                la = int(b_lo[b])
                lb = int(b_hi[b])
                if la > hi_p or lb < lo_p:
                    continue
                ia = 0
                while ia < n_valid and valid_ls[ia] < la:
                    ia += 1
                ib = ia
                while ib < n_valid and valid_ls[ib] <= lb:
                    ib += 1
                if ia >= ib:
                    continue
                d_b, l_b = _best_ledger_gap_range_numba(
                    q_raw,
                    q_mask,
                    r_raw_all[p, :r_len],
                    r_mask_all[p, :r_len],
                    n_groups,
                    valid_ls,
                    ia,
                    ib,
                    m_q,
                    r_zpref_all[p, : r_len + 1],
                    best_d,
                )
                if l_b >= 1 and np.isfinite(d_b) and d_b < best_d:
                    best_d = d_b

        out_dists[a] = best_d

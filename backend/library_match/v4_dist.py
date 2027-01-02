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
)
from backend.library_match.dist import (
    FULL_MASK_G6,
    FULL_MASK_G7,
    NO_BMINMAX_G6,
    NO_BMINMAX_G7,
    SCALE_SQ_G6,
    _bar_sq_dist_masked,
)
from backend.library_match.transform import (
    N_FEATURES_ALL,
    N_FEATURES_NO_SPOT,
    V4_WINDOW_BARS,
    WEIGHTS_G7,
)

V4_SHIFT_BUY = 12  # 1 hour at H = 0
V4_POST_WEIGHT = np.float32(4.0)
V4_BASE_DENOM_F32 = np.float32(float(V4_BASE_DENOM))  # 436.0
WEIGHTS_G7_SQ = (WEIGHTS_G7.astype(np.float64) ** 2).astype(np.float32)
_PRUNE_REL_EPS = np.float32(1e-5)
_PRUNE_ABS_EPS = np.float32(1e-5)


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


@numba.njit(cache=True)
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
    for i in range(len1):
        if (q_mask[i] & full_mask) != full_mask:
            all_full = False
            break
    if all_full:
        for j in range(len2):
            if (r_mask[j] & full_mask) != full_mask:
                all_full = False
                break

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
        b_j = r_raw[j]

        if all_full:
            for i in range(i_lo, i_hi + 1):
                base_c = _bar_sq_dist_raw_fast(q_raw[i], b_j, n_feat, sq_scale)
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
            for i in range(i_lo, i_hi + 1):
                both = q_mask[i] & bm
                if both == full_mask:
                    base_c = _bar_sq_dist_raw_fast(q_raw[i], b_j, n_feat, sq_scale)
                elif both == no_bm_mask:
                    base_c = _bar_sq_dist_raw_no_bminmax(
                        q_raw[i], b_j, n_feat, sq_scale
                    )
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


@numba.njit(cache=True)
def v4_gap_h0_numba(
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    cap_gap: np.float32 = np.float32(1e30),
) -> np.float32:
    """Exact Section 4 gap at H = 0: weighted DTW(289, S=12) / sqrt(436)."""
    if cap_gap < np.float32(1e29):
        c_pad = cap_gap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
        cap_cost = c_pad * c_pad * V4_BASE_DENOM_F32
    else:
        cap_cost = np.float32(1e30)
    return dtw_weighted_v4_numba(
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


@numba.njit(cache=True)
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

    # Collect valid L in [lo, hi] passing 90% per-core-kind completeness
    n_l_span = hi - lo + 1
    valid_ls = np.empty(n_l_span, dtype=np.int32)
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
    if n_valid == 0:
        return np.float32(np.inf), -1

    lo_eff = int(valid_ls[0])
    hi_eff = int(valid_ls[n_valid - 1])
    shift = v4_shift_for_hold(hold)
    denom = np.float32(float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(hold))

    # Single-pass wide-band DP computes cell costs ONCE + exact lower bound per L.
    max_r = V4_WINDOW_BARS + hi_eff
    max_elo = (hi_eff - hold if hi_eff > hold else 0) + shift
    max_ehi = (hold - lo_eff if hold > lo_eff else 0) + shift
    band_w = max_elo + max_ehi + 1

    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    full_mask = FULL_MASK_G7 if n_groups == 7 else FULL_MASK_G6
    no_bm_mask = NO_BMINMAX_G7 if n_groups == 7 else NO_BMINMAX_G6

    all_full = True
    for i in range(len_q):
        if (q_mask[i] & full_mask) != full_mask:
            all_full = False
            break
    if all_full:
        for j in range(max_r):
            if (r_mask[j] & full_mask) != full_mask:
                all_full = False
                break

    inf = np.float32(1e30)
    prev = np.full(len_q, inf, dtype=np.float32)
    curr = np.full(len_q, inf, dtype=np.float32)
    cost_buf = np.empty((max_r, band_w), dtype=np.float32)
    wide_end = np.full(max_r, inf, dtype=np.float32)

    cur_cap = cap_gap
    has_cap = np.isfinite(cur_cap) and cur_cap < np.float32(1e29)
    if has_cap:
        c_pad = cur_cap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
        wide_cap_cost = c_pad * c_pad * denom
    else:
        wide_cap_cost = inf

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
        b_j = r_raw[j]
        base_off = max_elo - j

        if all_full:
            for i in range(i_lo, i_hi + 1):
                base_c = _bar_sq_dist_raw_fast(q_raw[i], b_j, n_feat, sq_scale)
                cost = base_c * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else base_c
                cost_buf[j, i + base_off] = cost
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
            for i in range(i_lo, i_hi + 1):
                both = q_mask[i] & bm
                if both == full_mask:
                    base_c = _bar_sq_dist_raw_fast(q_raw[i], b_j, n_feat, sq_scale)
                elif both == no_bm_mask:
                    base_c = _bar_sq_dist_raw_no_bminmax(
                        q_raw[i], b_j, n_feat, sq_scale
                    )
                else:
                    base_c = _bar_sq_dist_masked(q_raw[i], b_j, both, n_groups)
                cost = base_c * V4_POST_WEIGHT if i >= V4_LOW_WEIGHT_BARS else base_c
                cost_buf[j, i + base_off] = cost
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

    # Gather surviving valid L values whose wide lower bound <= wide_cap_cost
    surv_l = np.empty(n_valid, dtype=np.int32)
    surv_lb = np.empty(n_valid, dtype=np.float32)
    n_surv = 0
    for k in range(n_valid):
        seg_l = int(valid_ls[k])
        end_j = V4_WINDOW_BARS + seg_l - 1
        if end_j > j_stop:
            break
        lb_val = wide_end[end_j]
        if lb_val >= np.float32(1e29):
            continue
        if has_cap and lb_val > wide_cap_cost:
            continue
        surv_l[n_surv] = seg_l
        surv_lb[n_surv] = lb_val
        n_surv += 1

    if n_surv == 0:
        return np.float32(np.inf), -1

    # Sort surviving L by ascending lower bound so exact cap tightens immediately
    order = np.argsort(surv_lb[:n_surv])
    best_d = np.float32(np.inf)
    best_l = -1

    for p in range(n_surv):
        o = int(order[p])
        seg_l = int(surv_l[o])
        lb_val = surv_lb[o]

        if np.isfinite(cur_cap) and cur_cap < np.float32(1e29):
            c_pad = cur_cap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
            cap_cost = c_pad * c_pad * denom
            if lb_val > cap_cost:
                break
            use_cap = True
        else:
            cap_cost = inf
            use_cap = False

        # Exact DP for seg_l reading cached cell costs from cost_buf (O(1) lookup)
        extra_lo_s = (seg_l - hold if seg_l > hold else 0) + shift
        extra_hi_s = (hold - seg_l if hold > seg_l else 0) + shift
        r_end = V4_WINDOW_BARS + seg_l

        if extra_lo_s == max_elo and extra_hi_s == max_ehi:
            ans = lb_val
        else:
            for ii in range(len_q):
                prev[ii] = inf
                curr[ii] = inf
            pruned = False
            for j in range(r_end):
                i_lo = j - extra_lo_s
                if i_lo < 0:
                    i_lo = 0
                i_hi = j + extra_hi_s
                if i_hi >= len_q:
                    i_hi = len_q - 1
                if i_lo > 0:
                    curr[i_lo - 1] = inf
                min_row = inf
                base_off = max_elo - j
                for i in range(i_lo, i_hi + 1):
                    cost = cost_buf[j, i + base_off]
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
                if use_cap and min_row > cap_cost:
                    pruned = True
                    break
                if i_hi + 1 < len_q:
                    curr[i_hi + 1] = inf
                tmp = prev
                prev = curr
                curr = tmp
                if i_lo > 0:
                    prev[i_lo - 1] = inf
            if pruned:
                continue
            ans = prev[len_q - 1]

        if ans >= np.float32(1e29):
            continue
        d = np.float32(np.sqrt(ans / denom))
        if np.isfinite(d):
            if d < best_d or (d == best_d and (best_l < 0 or seg_l < best_l)):
                best_d = d
                best_l = seg_l
                if d < cur_cap:
                    cur_cap = d

    return best_d, best_l


@numba.njit(cache=True)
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


@numba.njit(cache=True)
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
    """Strict lower bound on weighted DTW total cost reading ONLY ``r_raw``."""
    len_env, dim = upper.shape
    thresh_acc = (
        cap_cost_raw if n_groups == 7 else (cap_cost_raw * np.float32(6.0 / 7.0))
    )
    acc = np.float32(0.0)
    for j in range(len_env):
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


@numba.njit(cache=True)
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
    n_coins: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, int, np.float32, int]:
    """Exact unpruned brute-force Section 4 top-3 distinct-coin search.

    Returns ``(top3_r, top3_d, top3_kind, top3_coin, best_good_r, best_good_d, dtw)``.
    """
    n_pts = pt_raw.shape[0]
    top_r = np.full(3, -1, dtype=np.int32)
    top_d = np.full(3, np.float32(np.inf), dtype=np.float32)
    top_kind = np.full(3, -1, dtype=np.int32)
    top_coin = np.full(3, -1, dtype=np.int32)
    top_n = 0
    best_good_r = -1
    best_good_d = np.float32(np.inf)
    dtw_cnt = 0

    for r in range(n_pts):
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        d = v4_gap_h0_numba(q_raw, q_mask, pt_raw[r], pt_mask[r], ng, np.float32(1e30))
        dtw_cnt += 1
        if not np.isfinite(d):
            continue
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


@numba.njit(cache=True)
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
    good_rising_indices: np.ndarray,
    other_indices: np.ndarray,
    thresh_h0: np.float32,
    n_coins: int,
    full_top3: bool = False,
) -> tuple[bool, np.ndarray, np.ndarray, np.ndarray, np.ndarray, int, np.float32, int]:
    """Lossless LB_Keogh + cap-pruned Section 4 top-3 distinct-coin buy search.

    Buy rule (Sec 4):
      - Among the nearest 3 distinct coins (excluding own_coin), Rank 1 is
        ``V4_PT_GOOD_RISING``, at least 2 of the 3 are ``V4_PT_GOOD_RISING``,
        and ``top3_d[0] <= thresh_h0``.
    When ``full_top3=False`` (fast live scan):
      - Phase 1 scans ONLY ``good_rising_indices`` (~8% of points); if
        ``top_n < 2`` or ``top_d[0] > thresh_h0``, returns ``False`` immediately
        without touching ``other_indices``!
      - Phase 2 scans ``other_indices`` with tight cap ``min(top_d[2], coin_best_d[c])``
        and early-aborts as soon as Rank 1 is non-rising or >= 2 of top-3 are
        non-rising!
    When ``full_top3=True`` (self-check diagnostics):
      - Returns the EXACT global top-3 distinct coins and ``best_good_r``
        identical to brute force even when ``qual == False``.
    """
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

    # Phase 1: good_rising points first
    for idx_k in range(good_rising_indices.shape[0]):
        r = int(good_rising_indices[idx_k])
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6

        cap_d = coin_best_d[c]
        if top_n == 3 and top_d[2] < cap_d:
            cap_d = top_d[2]
        if (not full_top3) and top_n == 0 and thresh_h0 < cap_d:
            # Need at least 1 good_rising point <= thresh_h0 for Rank 1
            pass

        if np.isfinite(cap_d):
            c_pad = cap_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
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

        d = dtw_weighted_v4_numba(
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
        if np.isfinite(d):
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

    # Phase 2: non-rising points (good top/falling, failed, never_moved)
    for idx_k in range(other_indices.shape[0]):
        r = int(other_indices[idx_k])
        c = int(pt_coins[r])
        if c == own_coin or c < 0 or c >= n_coins:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6

        cap_d = coin_best_d[c]
        if top_n == 3 and top_d[2] < cap_d:
            cap_d = top_d[2]

        if np.isfinite(cap_d):
            c_pad = cap_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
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

        d = dtw_weighted_v4_numba(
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
        if np.isfinite(d) and d < coin_best_d[c]:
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


@numba.njit(cache=True)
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
    """Lossless pre-window LB_Keogh screen over ``j=0..288`` for H >= 1 searches.

    Returns ``(surviving_pt_indices, pre_lb_costs)`` sorted by ``pre_lb_cost``
    ascending. Every candidate whose pre-window LB cost exceeds
    ``cap_gap^2 * (436 + 4*H)`` is mathematically guaranteed to have exact gap
    ``> cap_gap`` for ALL ``L in [L_lo, L_hi]``, so its post-continuation never
    even needs to be loaded from disk!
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
    denom = np.float32(float(V4_BASE_DENOM) + float(V4_POST_WEIGHT) * float(hold))

    has_cap = np.isfinite(cap_gap) and cap_gap < np.float32(1e29)
    if has_cap:
        c_pad = cap_gap * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
        cap_cost = c_pad * c_pad * denom
    else:
        cap_cost = np.float32(1e30)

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
    surv_lb = np.empty(n_c, dtype=np.float32)
    cnt = 0

    for k in range(n_c):
        r = int(cand_indices[k])
        if pt_coins[r] == own_coin or excluded_mask[r] != 0:
            continue
        if pt_avail_post[r] < lo_req:
            continue
        ng = 7 if (q_has_spot and (pt_has_spot[r] != 0)) else 6
        lb_c = (
            weighted_lb_keogh_raw_capped_numba(
                u7, l7, ev7, wm7, pt_raw[r], pt_mask[r], 7, cap_cost
            )
            if ng == 7
            else weighted_lb_keogh_raw_capped_numba(
                u6, l6, ev6, wm6, pt_raw[r], pt_mask[r], 6, cap_cost
            )
        )
        if np.isfinite(lb_c) and lb_c <= cap_cost:
            surv_idx[cnt] = r
            surv_lb[cnt] = lb_c
            cnt += 1

    if cnt <= 1:
        return surv_idx[:cnt], surv_lb[:cnt]
    order = np.argsort(surv_lb[:cnt])
    return surv_idx[:cnt][order], surv_lb[:cnt][order]


@numba.njit(cache=True)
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

    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    for a in range(m):
        ia = int(group_pt_indices[a])
        ca = int(pt_coins[ia])
        q_raw = pt_raw[ia]
        q_mask = pt_mask[ia]
        u, lv, ev, wm = build_raw_weighted_keogh_env_numba(
            q_raw, q_mask, V4_SHIFT_BUY, V4_SHIFT_BUY, V4_WINDOW_BARS, n_feat
        )
        best1_d = np.float32(np.inf)
        best1_c = -1
        best2_d = np.float32(np.inf)
        best2_c = -1

        for b in range(m):
            ib = int(group_pt_indices[b])
            cb = int(pt_coins[ib])
            if cb == ca:
                continue
            cap_d = best2_d
            if np.isfinite(cap_d):
                cp = cap_d * (np.float32(1.0) + _PRUNE_REL_EPS) + _PRUNE_ABS_EPS
                cap_cost = cp * cp * V4_BASE_DENOM_F32
                lb = weighted_lb_keogh_raw_capped_numba(
                    u, lv, ev, wm, pt_raw[ib], pt_mask[ib], n_groups, cap_cost
                )
                if not np.isfinite(lb) or lb > cap_cost:
                    continue
            else:
                cap_cost = np.float32(1e30)
            d = dtw_weighted_v4_numba(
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
            if not np.isfinite(d):
                continue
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
    return d1, c1, d2, c2

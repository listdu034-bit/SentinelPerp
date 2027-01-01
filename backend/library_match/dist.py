"""Section 4 masked multi-dimensional DTW and exact full-library pruned search.

Ported identically from the audited engine (zero coarse filter, single G7-weighted
``ref_w7`` with exact 7/6 scaling for G=6, Fix B ``EPS_PRUNE`` sign).
"""

from __future__ import annotations

import numba
import numpy as np

from backend.library_match.constants import CLS_CONTINUE_RISE
from backend.library_match.transform import (
    EARLY_BARS,
    GROUP_SIZES,
    GROUP_STARTS,
    LATE_BARS,
    N_FEATURES_ALL,
    N_FEATURES_NO_SPOT,
    WEIGHTS_G7,
)

EARLY_SHIFT = 24  # 2 hours
LATE_SHIFT = 12  # 1 hour
INV_SQRT_EARLY = np.float32(1.0 / np.sqrt(float(EARLY_BARS)))
INV_SQRT_LATE = np.float32(1.0 / np.sqrt(float(LATE_BARS)))
SQRT_EARLY = np.float32(np.sqrt(float(EARLY_BARS)))
SQRT_LATE = np.float32(np.sqrt(float(LATE_BARS)))
SCALE_SQ_G6 = np.float32(7.0 / 6.0)
FULL_MASK_G6 = np.uint32((1 << N_FEATURES_NO_SPOT) - 1)
FULL_MASK_G7 = np.uint32((1 << N_FEATURES_ALL) - 1)
BMINMAX_BITS = np.uint32((1 << 15) | (1 << 16))
NO_BMINMAX_G6 = FULL_MASK_G6 & ~BMINMAX_BITS
NO_BMINMAX_G7 = FULL_MASK_G7 & ~BMINMAX_BITS

GROUP_MASKS = np.array(
    [((1 << int(GROUP_SIZES[g])) - 1) << int(GROUP_STARTS[g]) for g in range(7)],
    dtype=np.uint32,
)


@numba.njit(cache=True, inline="always")
def _bar_sq_dist_fast(
    aw_row: np.ndarray,
    bw_row: np.ndarray,
    n_feat: int,
    sq_scale: np.float32,
) -> np.float32:
    s = np.float32(0.0)
    for c in range(n_feat):
        d = aw_row[c] - bw_row[c]
        s += d * d
    return s * sq_scale


@numba.njit(cache=True, inline="always")
def _bar_sq_dist_no_bminmax(
    aw_row: np.ndarray,
    bw_row: np.ndarray,
    n_feat: int,
    sq_scale: np.float32,
) -> np.float32:
    """Exact fast path when ONLY basis_min (15) and basis_max (16) are missing."""
    s = np.float32(0.0)
    for c in range(13):
        d = aw_row[c] - bw_row[c]
        s += d * d
    d13 = aw_row[13] - bw_row[13]
    d14 = aw_row[14] - bw_row[14]
    s += np.float32(2.0) * (d13 * d13 + d14 * d14)
    for c in range(17, n_feat):
        d = aw_row[c] - bw_row[c]
        s += d * d
    return s * sq_scale


@numba.njit(cache=True, inline="always")
def _bar_sq_dist_masked(
    a_row: np.ndarray,
    b_row: np.ndarray,
    both_mask: np.uint32,
    n_groups: int,
) -> np.float32:
    """General group-balanced masked squared distance between two bars."""
    g_valid = 0
    total = np.float32(0.0)
    for g in range(n_groups):
        gm = both_mask & GROUP_MASKS[g]
        if gm == 0:
            continue
        s = GROUP_STARTS[g]
        sz = GROUP_SIZES[g]
        if gm == GROUP_MASKS[g]:
            gs = np.float32(0.0)
            for c in range(s, s + sz):
                d = a_row[c] - b_row[c]
                gs += d * d
            total += gs / np.float32(sz)
            g_valid += 1
        else:
            k = 0
            gs = np.float32(0.0)
            for c in range(s, s + sz):
                if (both_mask >> np.uint32(c)) & np.uint32(1):
                    d = a_row[c] - b_row[c]
                    gs += d * d
                    k += 1
            if k > 0:
                total += gs / np.float32(k)
                g_valid += 1
    if g_valid == 0:
        return np.float32(0.0)
    return total / np.float32(g_valid)


@numba.njit(cache=True)
def preweight_g7(feat: np.ndarray) -> np.ndarray:
    """Return single G7-weighted float32 array (L, 28) with 0.0 where NaN.

    For G=6 comparisons (channels 0..21), exact squared distance is
    ``(7/6) * sum(diff^2)``, eliminating a separate ``ref_w6`` array.
    """
    length = feat.shape[0]
    out = np.zeros((length, N_FEATURES_ALL), dtype=np.float32)
    for i in range(length):
        for c in range(N_FEATURES_ALL):
            v = feat[i, c]
            if np.isfinite(v):
                out[i, c] = v * WEIGHTS_G7[c]
    return out


@numba.njit(cache=True)
def dtw_masked_numba(
    a_raw: np.ndarray,
    a_w7: np.ndarray,
    a_mask: np.ndarray,
    b_raw: np.ndarray,
    b_w7: np.ndarray,
    b_mask: np.ndarray,
    n_groups: int,
    max_shift: int,
    cap_sq: np.float32 = np.float32(1e30),
    suffix_lb_sq: np.ndarray | None = None,
) -> np.float32:
    """Exact Sakoe-Chiba masked DTW matching dtaidistance(..., window=max_shift+1)."""
    len1 = a_raw.shape[0]
    len2 = b_raw.shape[0]
    n_feat = N_FEATURES_ALL if n_groups == 7 else N_FEATURES_NO_SPOT
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    full_mask = FULL_MASK_G7 if n_groups == 7 else FULL_MASK_G6
    no_bm_mask = NO_BMINMAX_G7 if n_groups == 7 else NO_BMINMAX_G6

    extra_lo = max(0, len2 - len1) + max_shift
    extra_hi = max(0, len1 - len2) + max_shift

    inf = np.float32(1e30)
    prev = np.full(len1, inf, dtype=np.float32)
    curr = np.full(len1, inf, dtype=np.float32)
    has_cap = cap_sq < np.float32(1e29)
    has_lb = suffix_lb_sq is not None

    all_full = True
    for i in range(len1):
        if (a_mask[i] & full_mask) != full_mask:
            all_full = False
            break
    if all_full:
        for j in range(len2):
            if (b_mask[j] & full_mask) != full_mask:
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
        bm = b_mask[j] & full_mask

        if all_full:
            bw_j = b_w7[j]
            for i in range(i_lo, i_hi + 1):
                cost = _bar_sq_dist_fast(a_w7[i], bw_j, n_feat, sq_scale)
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
            b_j = b_raw[j]
            bw_j = b_w7[j]
            for i in range(i_lo, i_hi + 1):
                both = a_mask[i] & bm
                if both == full_mask:
                    cost = _bar_sq_dist_fast(a_w7[i], bw_j, n_feat, sq_scale)
                elif both == no_bm_mask:
                    cost = _bar_sq_dist_no_bminmax(a_w7[i], bw_j, n_feat, sq_scale)
                else:
                    cost = _bar_sq_dist_masked(a_raw[i], b_j, both, n_groups)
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

        if has_cap:
            rem = suffix_lb_sq[j + 1] if (has_lb and j + 1 < len2) else np.float32(0.0)
            if min_row + rem > cap_sq:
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
    return np.float32(np.sqrt(ans))


@numba.njit(cache=True)
def build_keogh_envelopes(
    q_w7: np.ndarray,
    q_mask: np.ndarray,
    max_shift: int,
    n_feat: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Build exact LB_Keogh upper/lower envelopes on G7-weighted query segment."""
    length = q_w7.shape[0]
    upper = np.empty((length, n_feat), dtype=np.float32)
    lower = np.empty((length, n_feat), dtype=np.float32)
    env_valid = np.zeros((length, n_feat), dtype=np.uint8)
    for j in range(length):
        k0 = j - max_shift
        if k0 < 0:
            k0 = 0
        k1 = j + max_shift
        if k1 >= length:
            k1 = length - 1
        all_m = np.uint32(0xFFFFFFFF)
        for k in range(k0, k1 + 1):
            all_m &= q_mask[k]
        for c in range(n_feat):
            if (all_m >> np.uint32(c)) & np.uint32(1):
                mx = q_w7[k0, c]
                mn = mx
                for k in range(k0 + 1, k1 + 1):
                    v = q_w7[k, c]
                    if v > mx:
                        mx = v
                    if v < mn:
                        mn = v
                upper[j, c] = mx
                lower[j, c] = mn
                env_valid[j, c] = np.uint8(1)
            else:
                upper[j, c] = np.float32(0.0)
                lower[j, c] = np.float32(0.0)
    return upper, lower, env_valid


@numba.njit(cache=True)
def lb_keogh_with_suffix(
    upper: np.ndarray,
    lower: np.ndarray,
    env_valid: np.ndarray,
    r_w7: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    suffix_out: np.ndarray,
) -> np.float32:
    """Compute exact LB_Keogh (rescaled by 7/6 when n_groups==6) + suffix array."""
    length, dim = upper.shape
    sq_scale = np.float32(1.0) if n_groups == 7 else SCALE_SQ_G6
    acc = np.float32(0.0)
    suffix_out[length] = np.float32(0.0)
    for j in range(length - 1, -1, -1):
        rm = r_mask[j]
        s = np.float32(0.0)
        for c in range(dim):
            if env_valid[j, c] and ((rm >> np.uint32(c)) & np.uint32(1)):
                v = r_w7[j, c]
                if v > upper[j, c]:
                    d = v - upper[j, c]
                    s += d * d
                elif v < lower[j, c]:
                    d = lower[j, c] - v
                    s += d * d
        acc += s * sq_scale
        suffix_out[j] = acc
    return np.float32(np.sqrt(acc))


@numba.njit(cache=True)
def lb_keogh_scalar(
    upper: np.ndarray,
    lower: np.ndarray,
    env_valid: np.ndarray,
    r_w7: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
) -> np.float32:
    """Fast scalar LB_Keogh (exact for G=6 and G=7 using G7-weighted arrays)."""
    length, dim = upper.shape
    acc = np.float32(0.0)
    for j in range(length):
        rm = r_mask[j]
        for c in range(dim):
            if env_valid[j, c] and ((rm >> np.uint32(c)) & np.uint32(1)):
                v = r_w7[j, c]
                if v > upper[j, c]:
                    d = v - upper[j, c]
                    acc += d * d
                elif v < lower[j, c]:
                    d = lower[j, c] - v
                    acc += d * d
    if n_groups == 6:
        acc *= SCALE_SQ_G6
    return np.float32(np.sqrt(acc))


@numba.njit(cache=True)
def lb_keogh_capped(
    upper: np.ndarray,
    lower: np.ndarray,
    env_valid: np.ndarray,
    r_w7: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
    cap_sq_raw: np.float32,
) -> np.float32:
    """Fast LB_Keogh that early-breaks once accumulated squared LB > cap_sq_raw."""
    length, dim = upper.shape
    thresh_acc = cap_sq_raw if n_groups == 7 else (cap_sq_raw * np.float32(6.0 / 7.0))
    acc = np.float32(0.0)
    for j in range(length):
        rm = r_mask[j]
        for c in range(dim):
            if env_valid[j, c] and ((rm >> np.uint32(c)) & np.uint32(1)):
                v = r_w7[j, c]
                if v > upper[j, c]:
                    d = v - upper[j, c]
                    acc += d * d
                elif v < lower[j, c]:
                    d = lower[j, c] - v
                    acc += d * d
        if acc > thresh_acc:
            return np.float32(np.inf)
    if n_groups == 6:
        acc *= SCALE_SQ_G6
    return np.float32(np.sqrt(acc))


@numba.njit(cache=True)
def pair_distance_48h_numba(
    q_raw: np.ndarray,
    q_w7: np.ndarray,
    q_mask: np.ndarray,
    r_raw: np.ndarray,
    r_w7: np.ndarray,
    r_mask: np.ndarray,
    n_groups: int,
) -> np.float32:
    """Exact Section 4.2 distance: 0.5*DTW(early 481)/sqrt(481)+0.5*DTW(late)/sqrt."""
    d_early = dtw_masked_numba(
        q_raw[:EARLY_BARS],
        q_w7[:EARLY_BARS],
        q_mask[:EARLY_BARS],
        r_raw[:EARLY_BARS],
        r_w7[:EARLY_BARS],
        r_mask[:EARLY_BARS],
        n_groups,
        EARLY_SHIFT,
    )
    d_late = dtw_masked_numba(
        q_raw[EARLY_BARS:],
        q_w7[EARLY_BARS:],
        q_mask[EARLY_BARS:],
        r_raw[EARLY_BARS:],
        r_w7[EARLY_BARS:],
        r_mask[EARLY_BARS:],
        n_groups,
        LATE_SHIFT,
    )
    return np.float32(0.5) * (d_early * INV_SQRT_EARLY + d_late * INV_SQRT_LATE)


@numba.njit(cache=True)
def _eval_unpruned_top9_numba(
    q_raw: np.ndarray,
    q_w7: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    cand_indices: np.ndarray,
    ref_raw: np.ndarray,
    ref_w7: np.ndarray,
    ref_mask: np.ndarray,
    ref_has_spot: np.ndarray,
    ref_coins: np.ndarray,
    ref_cls: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Unpruned exact evaluation of all candidates -> top 9 distinct coins."""
    n_c = cand_indices.shape[0]
    dists = np.empty(n_c, dtype=np.float32)
    for k in range(n_c):
        r = cand_indices[k]
        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        dists[k] = pair_distance_48h_numba(
            q_raw, q_w7, q_mask, ref_raw[r], ref_w7[r], ref_mask[r], ng
        )
    order = np.argsort(dists)
    top_r = np.full(9, -1, dtype=np.int32)
    top_d = np.full(9, np.float32(np.inf), dtype=np.float32)
    top_cls = np.full(9, -1, dtype=np.int32)
    top_coin = np.full(9, -1, dtype=np.int32)
    found = 0
    for idx in range(n_c):
        k = order[idx]
        d = dists[k]
        if not np.isfinite(d):
            continue
        r = cand_indices[k]
        coin = ref_coins[r]
        dup = False
        for m in range(found):
            if top_coin[m] == coin:
                dup = True
                break
        if dup:
            continue
        top_r[found] = r
        top_d[found] = d
        top_cls[found] = ref_cls[r]
        top_coin[found] = coin
        found += 1
        if found == 9:
            break
    return top_r[:found], top_d[:found], top_cls[:found], top_coin[:found]


@numba.njit(cache=True, inline="always")
def _insert_top9(
    top_d: np.ndarray,
    top_r: np.ndarray,
    top_cls: np.ndarray,
    top_coin: np.ndarray,
    top_n: int,
    d_val: np.float32,
    r: int,
    cls_val: int,
    c: int,
) -> int:
    pos = -1
    for m in range(top_n):
        if top_coin[m] == c:
            pos = m
            break
    if pos >= 0:
        if d_val < top_d[pos]:
            top_d[pos] = d_val
            top_r[pos] = r
            top_cls[pos] = cls_val
            while pos > 0 and top_d[pos] < top_d[pos - 1]:
                td = top_d[pos - 1]
                top_d[pos - 1] = top_d[pos]
                top_d[pos] = td
                tr = top_r[pos - 1]
                top_r[pos - 1] = top_r[pos]
                top_r[pos] = tr
                tc = top_cls[pos - 1]
                top_cls[pos - 1] = top_cls[pos]
                top_cls[pos] = tc
                tcn = top_coin[pos - 1]
                top_coin[pos - 1] = top_coin[pos]
                top_coin[pos] = tcn
                pos -= 1
    elif top_n < 9 or d_val < top_d[8]:
        ins = top_n if top_n < 9 else 8
        top_d[ins] = d_val
        top_r[ins] = r
        top_cls[ins] = cls_val
        top_coin[ins] = c
        if top_n < 9:
            top_n += 1
        while ins > 0 and top_d[ins] < top_d[ins - 1]:
            td = top_d[ins - 1]
            top_d[ins - 1] = top_d[ins]
            top_d[ins] = td
            tr = top_r[ins - 1]
            top_r[ins - 1] = top_r[ins]
            top_r[ins] = tr
            tc = top_cls[ins - 1]
            top_cls[ins - 1] = top_cls[ins]
            top_cls[ins] = tc
            tcn = top_coin[ins - 1]
            top_coin[ins - 1] = top_coin[ins]
            top_coin[ins] = tcn
            ins -= 1
    return top_n


@numba.njit(cache=True)
def eval_exact_top9_full_numba(
    q_raw: np.ndarray,
    q_w7: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    exclude_coin: int,
    ref_raw: np.ndarray,
    ref_w7: np.ndarray,
    ref_mask: np.ndarray,
    ref_has_spot: np.ndarray,
    ref_coins: np.ndarray,
    ref_cls: np.ndarray,
    n_coins_total: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, int]:
    """Exact full-library top-9 distinct-coin search (no coarse filter)."""
    n_refs = ref_raw.shape[0]
    eps_prune = np.float32(1e-4)

    u6_e, l6_e, v6_e = build_keogh_envelopes(
        q_w7[:EARLY_BARS], q_mask[:EARLY_BARS], EARLY_SHIFT, N_FEATURES_NO_SPOT
    )
    u6_l, l6_l, v6_l = build_keogh_envelopes(
        q_w7[EARLY_BARS:], q_mask[EARLY_BARS:], LATE_SHIFT, N_FEATURES_NO_SPOT
    )
    if q_has_spot:
        u7_e, l7_e, v7_e = build_keogh_envelopes(
            q_w7[:EARLY_BARS], q_mask[:EARLY_BARS], EARLY_SHIFT, N_FEATURES_ALL
        )
        u7_l, l7_l, v7_l = build_keogh_envelopes(
            q_w7[EARLY_BARS:], q_mask[EARLY_BARS:], LATE_SHIFT, N_FEATURES_ALL
        )
    else:
        u7_e, l7_e, v7_e = u6_e, l6_e, v6_e
        u7_l, l7_l, v7_l = u6_l, l6_l, v6_l

    lb_e = np.full(n_refs, np.float32(np.inf), dtype=np.float32)
    lb_comb = np.full(n_refs, np.float32(np.inf), dtype=np.float32)
    for r in range(n_refs):
        if ref_coins[r] == exclude_coin:
            continue
        use7 = q_has_spot and (ref_has_spot[r] != 0)
        if use7:
            le = lb_keogh_scalar(
                u7_e, l7_e, v7_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 7
            )
            ll = lb_keogh_scalar(
                u7_l, l7_l, v7_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 7
            )
        else:
            le = lb_keogh_scalar(
                u6_e, l6_e, v6_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 6
            )
            ll = lb_keogh_scalar(
                u6_l, l6_l, v6_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 6
            )
        lb_e[r] = le
        lb_comb[r] = np.float32(0.5) * (le * INV_SQRT_EARLY + ll * INV_SQRT_LATE)

    order = np.argsort(lb_comb)
    coin_best_d = np.full(n_coins_total, np.float32(np.inf), dtype=np.float32)
    top_d = np.full(9, np.float32(np.inf), dtype=np.float32)
    top_r = np.full(9, -1, dtype=np.int32)
    top_cls = np.full(9, -1, dtype=np.int32)
    top_coin = np.full(9, -1, dtype=np.int32)
    top_n = 0
    dtw_cnt = 0
    suf_buf = np.empty(EARLY_BARS + 1, dtype=np.float32)

    for idx in range(n_refs):
        r = int(order[idx])
        cur_lb = lb_comb[r]
        if not np.isfinite(cur_lb):
            break
        if top_n == 9 and cur_lb > top_d[8] + eps_prune:
            break
        c = int(ref_coins[r])
        if cur_lb > coin_best_d[c] + eps_prune:
            continue

        pair_cap = coin_best_d[c]
        if top_n == 9 and top_d[8] < pair_cap:
            pair_cap = top_d[8]

        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        dl = dtw_masked_numba(
            q_raw[EARLY_BARS:],
            q_w7[EARLY_BARS:],
            q_mask[EARLY_BARS:],
            ref_raw[r, EARLY_BARS:],
            ref_w7[r, EARLY_BARS:],
            ref_mask[r, EARLY_BARS:],
            ng,
            LATE_SHIFT,
        )
        lt = np.float32(0.5) * (lb_e[r] * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
        if np.isfinite(pair_cap) and lt > pair_cap + eps_prune:
            continue

        if np.isfinite(pair_cap):
            rem_early = (pair_cap + eps_prune) * np.float32(2.0) - dl * INV_SQRT_LATE
            if rem_early <= np.float32(0.0):
                continue
            cap_early = rem_early * SQRT_EARLY
            cap_sq = cap_early * cap_early
        else:
            cap_sq = np.float32(1e30)

        if ng == 7:
            lb_keogh_with_suffix(
                u7_e,
                l7_e,
                v7_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                7,
                suf_buf,
            )
        else:
            lb_keogh_with_suffix(
                u6_e,
                l6_e,
                v6_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                6,
                suf_buf,
            )
        de = dtw_masked_numba(
            q_raw[:EARLY_BARS],
            q_w7[:EARLY_BARS],
            q_mask[:EARLY_BARS],
            ref_raw[r, :EARLY_BARS],
            ref_w7[r, :EARLY_BARS],
            ref_mask[r, :EARLY_BARS],
            ng,
            EARLY_SHIFT,
            cap_sq,
            suf_buf,
        )
        dtw_cnt += 1
        if not np.isfinite(de):
            continue
        d_val = np.float32(0.5) * (de * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
        if d_val < coin_best_d[c]:
            coin_best_d[c] = d_val
            top_n = _insert_top9(
                top_d, top_r, top_cls, top_coin, top_n, d_val, r, int(ref_cls[r]), c
            )

    return top_r[:top_n], top_d[:top_n], top_cls[:top_n], top_coin[:top_n], dtw_cnt


@numba.njit(cache=True)
def eval_pruned_buy_full_numba(
    q_raw: np.ndarray,
    q_w7: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    exclude_coin: int,
    ref_raw: np.ndarray,
    ref_w7: np.ndarray,
    ref_mask: np.ndarray,
    ref_has_spot: np.ndarray,
    ref_coins: np.ndarray,
    ref_cls: np.ndarray,
    rise_indices: np.ndarray,
    non_rise_indices: np.ndarray,
    thresh: np.float32,
    n_coins_total: int,
) -> tuple[bool, np.ndarray, np.ndarray, np.ndarray, np.ndarray, int]:
    """Provably exact full-library Section 5 buy evaluator (zero coarse filter)."""
    empty_i = np.empty(0, dtype=np.int32)
    empty_f = np.empty(0, dtype=np.float32)
    n_rise = rise_indices.shape[0]
    n_non = non_rise_indices.shape[0]
    if not np.isfinite(thresh) or n_rise < 6 or (n_rise + n_non) < 9:
        return False, empty_i, empty_f, empty_i, empty_i, 0

    eps_prune = np.float32(1e-4)

    u6_e, l6_e, v6_e = build_keogh_envelopes(
        q_w7[:EARLY_BARS], q_mask[:EARLY_BARS], EARLY_SHIFT, N_FEATURES_NO_SPOT
    )
    u6_l, l6_l, v6_l = build_keogh_envelopes(
        q_w7[EARLY_BARS:], q_mask[EARLY_BARS:], LATE_SHIFT, N_FEATURES_NO_SPOT
    )
    if q_has_spot:
        u7_e, l7_e, v7_e = build_keogh_envelopes(
            q_w7[:EARLY_BARS], q_mask[:EARLY_BARS], EARLY_SHIFT, N_FEATURES_ALL
        )
        u7_l, l7_l, v7_l = build_keogh_envelopes(
            q_w7[EARLY_BARS:], q_mask[EARLY_BARS:], LATE_SHIFT, N_FEATURES_ALL
        )
    else:
        u7_e, l7_e, v7_e = u6_e, l6_e, v6_e
        u7_l, l7_l, v7_l = u6_l, l6_l, v6_l

    # --- Phase A: Screen ALL continue_rise refs ---
    r_lb_e = np.full(n_rise, np.float32(np.inf), dtype=np.float32)
    r_lb_comb = np.full(n_rise, np.float32(np.inf), dtype=np.float32)
    r_lb_tight = np.full(n_rise, np.float32(np.inf), dtype=np.float32)
    r_d_late = np.full(n_rise, np.float32(-1.0), dtype=np.float32)
    r_exact = np.full(n_rise, np.float32(-1.0), dtype=np.float32)

    seen_c = np.zeros(n_coins_total, dtype=np.uint8)
    n_rise_coins_avail = 0
    seen_th = np.zeros(n_coins_total, dtype=np.uint8)
    n_rise_th_lb = 0

    for k in range(n_rise):
        r = int(rise_indices[k])
        c = int(ref_coins[r])
        if c == exclude_coin:
            continue
        if seen_c[c] == 0:
            seen_c[c] = 1
            n_rise_coins_avail += 1
        use7 = q_has_spot and (ref_has_spot[r] != 0)
        if use7:
            le = lb_keogh_scalar(
                u7_e, l7_e, v7_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 7
            )
            ll = lb_keogh_scalar(
                u7_l, l7_l, v7_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 7
            )
        else:
            le = lb_keogh_scalar(
                u6_e, l6_e, v6_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 6
            )
            ll = lb_keogh_scalar(
                u6_l, l6_l, v6_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 6
            )
        lc = np.float32(0.5) * (le * INV_SQRT_EARLY + ll * INV_SQRT_LATE)
        r_lb_e[k] = le
        r_lb_comb[k] = lc
        r_lb_tight[k] = lc
        if lc <= thresh + eps_prune and seen_th[c] == 0:
            seen_th[c] = 1
            n_rise_th_lb += 1

    if n_rise_coins_avail < 6 or n_rise_th_lb < 2:
        return False, empty_i, empty_f, empty_i, empty_i, 0

    seen_th[:] = 0
    n_rise_th_tight = 0
    for k in range(n_rise):
        if r_lb_comb[k] <= thresh + eps_prune:
            r = int(rise_indices[k])
            ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
            dl = dtw_masked_numba(
                q_raw[EARLY_BARS:],
                q_w7[EARLY_BARS:],
                q_mask[EARLY_BARS:],
                ref_raw[r, EARLY_BARS:],
                ref_w7[r, EARLY_BARS:],
                ref_mask[r, EARLY_BARS:],
                ng,
                LATE_SHIFT,
            )
            r_d_late[k] = dl
            lt = np.float32(0.5) * (r_lb_e[k] * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
            r_lb_tight[k] = lt
            if lt <= thresh + eps_prune:
                c = int(ref_coins[r])
                if seen_th[c] == 0:
                    seen_th[c] = 1
                    n_rise_th_tight += 1

    if n_rise_th_tight < 2:
        return False, empty_i, empty_f, empty_i, empty_i, 0

    # --- Phase B: Strided non-rise probe for exact Rule-2 fast kill ---
    n_probe = 256 if n_non >= 256 else n_non
    step = n_non // n_probe if n_probe > 0 else 1
    probe_r = np.full(6, -1, dtype=np.int32)
    probe_lb = np.full(6, np.float32(np.inf), dtype=np.float32)
    probe_le = np.full(6, np.float32(np.inf), dtype=np.float32)
    p_cnt = 0
    for p in range(n_probe):
        idx_nr = p * step
        r = int(non_rise_indices[idx_nr])
        if ref_coins[r] == exclude_coin:
            continue
        use7 = q_has_spot and (ref_has_spot[r] != 0)
        if use7:
            le = lb_keogh_scalar(
                u7_e, l7_e, v7_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 7
            )
            ll = lb_keogh_scalar(
                u7_l, l7_l, v7_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 7
            )
        else:
            le = lb_keogh_scalar(
                u6_e, l6_e, v6_e, ref_w7[r, :EARLY_BARS], ref_mask[r, :EARLY_BARS], 6
            )
            ll = lb_keogh_scalar(
                u6_l, l6_l, v6_l, ref_w7[r, EARLY_BARS:], ref_mask[r, EARLY_BARS:], 6
            )
        lc = np.float32(0.5) * (le * INV_SQRT_EARLY + ll * INV_SQRT_LATE)
        if p_cnt < 6 or lc < probe_lb[5]:
            ins = p_cnt if p_cnt < 6 else 5
            probe_lb[ins] = lc
            probe_le[ins] = le
            probe_r[ins] = r
            if p_cnt < 6:
                p_cnt += 1
            while ins > 0 and probe_lb[ins] < probe_lb[ins - 1]:
                tl = probe_lb[ins - 1]
                probe_lb[ins - 1] = probe_lb[ins]
                probe_lb[ins] = tl
                te = probe_le[ins - 1]
                probe_le[ins - 1] = probe_le[ins]
                probe_le[ins] = te
                tr = probe_r[ins - 1]
                probe_r[ins - 1] = probe_r[ins]
                probe_r[ins] = tr
                ins -= 1

    best_probe_r = -1
    best_probe_dl = np.float32(np.inf)
    best_probe_lt = np.float32(np.inf)
    for p in range(p_cnt):
        r = int(probe_r[p])
        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        dl = dtw_masked_numba(
            q_raw[EARLY_BARS:],
            q_w7[EARLY_BARS:],
            q_mask[EARLY_BARS:],
            ref_raw[r, EARLY_BARS:],
            ref_w7[r, EARLY_BARS:],
            ref_mask[r, EARLY_BARS:],
            ng,
            LATE_SHIFT,
        )
        lt = np.float32(0.5) * (probe_le[p] * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
        if lt < best_probe_lt:
            best_probe_lt = lt
            best_probe_dl = dl
            best_probe_r = r

    dtw_early_cnt = 0
    suf_buf = np.empty(EARLY_BARS + 1, dtype=np.float32)

    coin_best_d = np.full(n_coins_total, np.float32(np.inf), dtype=np.float32)
    top_d = np.full(9, np.float32(np.inf), dtype=np.float32)
    top_r = np.full(9, -1, dtype=np.int32)
    top_cls = np.full(9, -1, dtype=np.int32)
    top_coin = np.full(9, -1, dtype=np.int32)
    top_n = 0

    rank1_cap = thresh

    if best_probe_r >= 0:
        r = best_probe_r
        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        de = dtw_masked_numba(
            q_raw[:EARLY_BARS],
            q_w7[:EARLY_BARS],
            q_mask[:EARLY_BARS],
            ref_raw[r, :EARLY_BARS],
            ref_w7[r, :EARLY_BARS],
            ref_mask[r, :EARLY_BARS],
            ng,
            EARLY_SHIFT,
        )
        dtw_early_cnt += 1
        d_probe = np.float32(0.5) * (
            de * INV_SQRT_EARLY + best_probe_dl * INV_SQRT_LATE
        )
        c_p = int(ref_coins[r])
        coin_best_d[c_p] = d_probe
        top_n = _insert_top9(
            top_d, top_r, top_cls, top_coin, top_n, d_probe, r, int(ref_cls[r]), c_p
        )

        threat = False
        for k in range(n_rise):
            rk = int(rise_indices[k])
            if ref_coins[rk] == c_p and r_lb_tight[k] <= d_probe + eps_prune:
                threat = True
                break
        if not threat and d_probe < rank1_cap:
            rank1_cap = d_probe

    rise_order = np.argsort(r_lb_tight)
    found_valid_rank1_rise = False
    for idx in range(n_rise):
        k = int(rise_order[idx])
        if r_lb_tight[k] > rank1_cap + eps_prune:
            break
        r = int(rise_indices[k])
        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        dl = r_d_late[k]
        if dl < np.float32(0.0):
            dl = dtw_masked_numba(
                q_raw[EARLY_BARS:],
                q_w7[EARLY_BARS:],
                q_mask[EARLY_BARS:],
                ref_raw[r, EARLY_BARS:],
                ref_w7[r, EARLY_BARS:],
                ref_mask[r, EARLY_BARS:],
                ng,
                LATE_SHIFT,
            )
            r_d_late[k] = dl
            r_lb_tight[k] = np.float32(0.5) * (
                r_lb_e[k] * INV_SQRT_EARLY + dl * INV_SQRT_LATE
            )
            if r_lb_tight[k] > rank1_cap + eps_prune:
                continue

        rem_early = (rank1_cap + eps_prune) * np.float32(2.0) - dl * INV_SQRT_LATE
        if rem_early <= np.float32(0.0):
            continue
        cap_early = rem_early * SQRT_EARLY
        cap_sq = cap_early * cap_early
        if ng == 7:
            lb_keogh_with_suffix(
                u7_e,
                l7_e,
                v7_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                7,
                suf_buf,
            )
        else:
            lb_keogh_with_suffix(
                u6_e,
                l6_e,
                v6_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                6,
                suf_buf,
            )
        de = dtw_masked_numba(
            q_raw[:EARLY_BARS],
            q_w7[:EARLY_BARS],
            q_mask[:EARLY_BARS],
            ref_raw[r, :EARLY_BARS],
            ref_w7[r, :EARLY_BARS],
            ref_mask[r, :EARLY_BARS],
            ng,
            EARLY_SHIFT,
            cap_sq,
            suf_buf,
        )
        dtw_early_cnt += 1
        if np.isfinite(de):
            d_val = np.float32(0.5) * (de * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
            r_exact[k] = d_val
            c = int(ref_coins[r])
            if d_val < coin_best_d[c]:
                coin_best_d[c] = d_val
                top_n = _insert_top9(
                    top_d,
                    top_r,
                    top_cls,
                    top_coin,
                    top_n,
                    d_val,
                    r,
                    CLS_CONTINUE_RISE,
                    c,
                )
            if d_val <= rank1_cap + eps_prune:
                found_valid_rank1_rise = True
                break
        elif rank1_cap > r_lb_tight[k]:
            r_lb_tight[k] = rank1_cap

    if not found_valid_rank1_rise:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt

    # --- Phase C: Tight U_9 from continue_rise, then capped LB over all non-rise ---
    rise_order2 = np.argsort(r_lb_tight)
    for idx in range(n_rise):
        k = int(rise_order2[idx])
        if r_exact[k] >= np.float32(0.0):
            continue
        cur_lb = r_lb_tight[k]
        if not np.isfinite(cur_lb):
            break
        if top_n == 9 and cur_lb > top_d[8] + eps_prune:
            break
        r = int(rise_indices[k])
        c = int(ref_coins[r])
        if cur_lb > coin_best_d[c] + eps_prune:
            continue
        pair_cap = coin_best_d[c]
        if top_n == 9 and top_d[8] < pair_cap:
            pair_cap = top_d[8]
        ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
        dl = r_d_late[k]
        if dl < np.float32(0.0):
            dl = dtw_masked_numba(
                q_raw[EARLY_BARS:],
                q_w7[EARLY_BARS:],
                q_mask[EARLY_BARS:],
                ref_raw[r, EARLY_BARS:],
                ref_w7[r, EARLY_BARS:],
                ref_mask[r, EARLY_BARS:],
                ng,
                LATE_SHIFT,
            )
            r_d_late[k] = dl
        lt = np.float32(0.5) * (r_lb_e[k] * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
        r_lb_tight[k] = lt
        if np.isfinite(pair_cap) and lt > pair_cap + eps_prune:
            continue
        if np.isfinite(pair_cap):
            rem_early = (pair_cap + eps_prune) * np.float32(2.0) - dl * INV_SQRT_LATE
            if rem_early <= np.float32(0.0):
                continue
            cap_early = rem_early * SQRT_EARLY
            cap_sq = cap_early * cap_early
        else:
            cap_sq = np.float32(1e30)
        if ng == 7:
            lb_keogh_with_suffix(
                u7_e,
                l7_e,
                v7_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                7,
                suf_buf,
            )
        else:
            lb_keogh_with_suffix(
                u6_e,
                l6_e,
                v6_e,
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                6,
                suf_buf,
            )
        de = dtw_masked_numba(
            q_raw[:EARLY_BARS],
            q_w7[:EARLY_BARS],
            q_mask[:EARLY_BARS],
            ref_raw[r, :EARLY_BARS],
            ref_w7[r, :EARLY_BARS],
            ref_mask[r, :EARLY_BARS],
            ng,
            EARLY_SHIFT,
            cap_sq,
            suf_buf,
        )
        dtw_early_cnt += 1
        if np.isfinite(de):
            d_val = np.float32(0.5) * (de * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
            r_exact[k] = d_val
            if d_val < coin_best_d[c]:
                coin_best_d[c] = d_val
                top_n = _insert_top9(
                    top_d,
                    top_r,
                    top_cls,
                    top_coin,
                    top_n,
                    d_val,
                    r,
                    CLS_CONTINUE_RISE,
                    c,
                )

    n_rise_exact_top = 0
    n_rise_le_th = 0
    best_rise_exact = np.float32(np.inf)
    for m in range(top_n):
        if top_cls[m] == CLS_CONTINUE_RISE:
            n_rise_exact_top += 1
            if top_d[m] < best_rise_exact:
                best_rise_exact = top_d[m]
            if top_d[m] <= thresh:
                n_rise_le_th += 1
    if n_rise_exact_top < 6 or n_rise_le_th < 2 or best_rise_exact > thresh:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt

    u_cap = top_d[8] + eps_prune if top_n == 9 else np.float32(1e30)
    surv_r = np.empty(n_non, dtype=np.int32)
    surv_le = np.empty(n_non, dtype=np.float32)
    surv_lb = np.empty(n_non, dtype=np.float32)
    n_surv = 0

    for j in range(n_non):
        r = int(non_rise_indices[j])
        if r == best_probe_r:
            continue
        c = int(ref_coins[r])
        if c == exclude_coin:
            continue
        ref_cap = coin_best_d[c] + eps_prune
        if u_cap < ref_cap:
            ref_cap = u_cap

        use7 = q_has_spot and (ref_has_spot[r] != 0)
        if np.isfinite(ref_cap) and ref_cap < np.float32(1e29):
            cap_l = ref_cap * np.float32(2.0) * SQRT_LATE
            cap_l_sq = cap_l * cap_l
            if use7:
                ll = lb_keogh_capped(
                    u7_l,
                    l7_l,
                    v7_l,
                    ref_w7[r, EARLY_BARS:],
                    ref_mask[r, EARLY_BARS:],
                    7,
                    cap_l_sq,
                )
            else:
                ll = lb_keogh_capped(
                    u6_l,
                    l6_l,
                    v6_l,
                    ref_w7[r, EARLY_BARS:],
                    ref_mask[r, EARLY_BARS:],
                    6,
                    cap_l_sq,
                )
            if not np.isfinite(ll):
                continue
            rem_e = ref_cap * np.float32(2.0) - ll * INV_SQRT_LATE
            if rem_e <= np.float32(0.0):
                continue
            cap_e = rem_e * SQRT_EARLY
            cap_e_sq = cap_e * cap_e
            if use7:
                le = lb_keogh_capped(
                    u7_e,
                    l7_e,
                    v7_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    7,
                    cap_e_sq,
                )
            else:
                le = lb_keogh_capped(
                    u6_e,
                    l6_e,
                    v6_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    6,
                    cap_e_sq,
                )
            if not np.isfinite(le):
                continue
        else:
            if use7:
                ll = lb_keogh_scalar(
                    u7_l,
                    l7_l,
                    v7_l,
                    ref_w7[r, EARLY_BARS:],
                    ref_mask[r, EARLY_BARS:],
                    7,
                )
                le = lb_keogh_scalar(
                    u7_e,
                    l7_e,
                    v7_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    7,
                )
            else:
                ll = lb_keogh_scalar(
                    u6_l,
                    l6_l,
                    v6_l,
                    ref_w7[r, EARLY_BARS:],
                    ref_mask[r, EARLY_BARS:],
                    6,
                )
                le = lb_keogh_scalar(
                    u6_e,
                    l6_e,
                    v6_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    6,
                )
        lc = np.float32(0.5) * (le * INV_SQRT_EARLY + ll * INV_SQRT_LATE)
        if lc <= ref_cap:
            surv_r[n_surv] = r
            surv_le[n_surv] = le
            surv_lb[n_surv] = lc
            n_surv += 1

    if n_surv > 0:
        s_ord = np.argsort(surv_lb[:n_surv])
        for idx in range(n_surv):
            si = int(s_ord[idx])
            cur_lb = surv_lb[si]
            if top_n == 9 and cur_lb > top_d[8] + eps_prune:
                break
            r = int(surv_r[si])
            c = int(ref_coins[r])
            if cur_lb > coin_best_d[c] + eps_prune:
                continue
            pair_cap = coin_best_d[c]
            if top_n == 9 and top_d[8] < pair_cap:
                pair_cap = top_d[8]
            ng = 7 if (q_has_spot and (ref_has_spot[r] != 0)) else 6
            dl = dtw_masked_numba(
                q_raw[EARLY_BARS:],
                q_w7[EARLY_BARS:],
                q_mask[EARLY_BARS:],
                ref_raw[r, EARLY_BARS:],
                ref_w7[r, EARLY_BARS:],
                ref_mask[r, EARLY_BARS:],
                ng,
                LATE_SHIFT,
            )
            lt = np.float32(0.5) * (surv_le[si] * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
            if np.isfinite(pair_cap) and lt > pair_cap + eps_prune:
                continue
            if np.isfinite(pair_cap):
                rem_early = (pair_cap + eps_prune) * np.float32(
                    2.0
                ) - dl * INV_SQRT_LATE
                if rem_early <= np.float32(0.0):
                    continue
                cap_early = rem_early * SQRT_EARLY
                cap_sq = cap_early * cap_early
            else:
                cap_sq = np.float32(1e30)
            if ng == 7:
                lb_keogh_with_suffix(
                    u7_e,
                    l7_e,
                    v7_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    7,
                    suf_buf,
                )
            else:
                lb_keogh_with_suffix(
                    u6_e,
                    l6_e,
                    v6_e,
                    ref_w7[r, :EARLY_BARS],
                    ref_mask[r, :EARLY_BARS],
                    6,
                    suf_buf,
                )
            de = dtw_masked_numba(
                q_raw[:EARLY_BARS],
                q_w7[:EARLY_BARS],
                q_mask[:EARLY_BARS],
                ref_raw[r, :EARLY_BARS],
                ref_w7[r, :EARLY_BARS],
                ref_mask[r, :EARLY_BARS],
                ng,
                EARLY_SHIFT,
                cap_sq,
                suf_buf,
            )
            dtw_early_cnt += 1
            if not np.isfinite(de):
                continue
            d_val = np.float32(0.5) * (de * INV_SQRT_EARLY + dl * INV_SQRT_LATE)
            if d_val < coin_best_d[c]:
                coin_best_d[c] = d_val
                top_n = _insert_top9(
                    top_d,
                    top_r,
                    top_cls,
                    top_coin,
                    top_n,
                    d_val,
                    r,
                    int(ref_cls[r]),
                    c,
                )
                if (
                    top_cls[0] != CLS_CONTINUE_RISE
                    and top_d[0] + eps_prune < best_rise_exact
                ):
                    return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt
                if top_n == 9:
                    nr_cnt = 0
                    for m in range(9):
                        if top_cls[m] != CLS_CONTINUE_RISE:
                            nr_cnt += 1
                    if nr_cnt >= 4:
                        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt

    # Final exact verification of Section 5 Rules 1, 2, 3
    if top_n < 9:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt
    if top_cls[0] != CLS_CONTINUE_RISE:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt
    if top_d[4] > thresh:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt
    n_rise_top = 0
    for m in range(9):
        if top_cls[m] == CLS_CONTINUE_RISE:
            n_rise_top += 1
    if n_rise_top < 6:
        return False, empty_i, empty_f, empty_i, empty_i, dtw_early_cnt
    return True, top_r, top_d, top_cls, top_coin, dtw_early_cnt


@numba.njit(cache=True)
def best_post_continuation_numba(
    q_post_raw: np.ndarray,
    q_post_w7: np.ndarray,
    q_post_mask: np.ndarray,
    r_post_raw: np.ndarray,
    r_post_w7: np.ndarray,
    r_post_mask: np.ndarray,
    n_groups: int,
    cap_post_norm: np.float32 = np.float32(1e30),
) -> tuple[np.float32, int]:
    """Section 6 post-buy continuation match over L in [ceil(H/2), min(2*H, len)]."""
    hold = q_post_raw.shape[0]
    avail = r_post_raw.shape[0]
    lo = (hold + 1) // 2
    if lo < 1:
        lo = 1
    hi = 2 * hold
    if hi > avail:
        hi = avail
    if lo > hi:
        return np.float32(np.inf), -1

    shift = hold // 2
    if shift < 6:
        shift = 6
    elif shift > 24:
        shift = 24

    inv_sqrt_h = np.float32(1.0 / np.sqrt(float(hold)))
    sqrt_h = np.float32(np.sqrt(float(hold)))
    best_d = np.float32(np.inf)
    best_len = -1
    cur_cap = cap_post_norm

    # Precompute prefix valid counts for reference post-buy completeness (>= 90%
    # per core kind on r_post[:seg_len]): price(3), oi(4), trades(5), funding(10),
    # basis(13|14), acc(17), tacc(18), tpos(19), and spot(22) when n_groups == 7.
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
        rm = r_post_mask[k]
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

    for seg_len in range(lo, hi + 1):
        req_valid_10 = 9 * seg_len
        seg_ok = True
        for g in range(n_chk):
            if pref[seg_len, g] * 10 < req_valid_10:
                seg_ok = False
                break
        if not seg_ok:
            continue
        if np.isfinite(cur_cap) and cur_cap < np.float32(1e29):
            c_raw = cur_cap * sqrt_h
            c_sq = c_raw * c_raw
        else:
            c_sq = np.float32(1e30)
        d_raw = dtw_masked_numba(
            q_post_raw,
            q_post_w7,
            q_post_mask,
            r_post_raw[:seg_len],
            r_post_w7[:seg_len],
            r_post_mask[:seg_len],
            n_groups,
            shift,
            c_sq,
            None,
        )
        if np.isfinite(d_raw):
            d_norm = d_raw * inv_sqrt_h
            if d_norm < best_d:
                best_d = d_norm
                best_len = seg_len
                if d_norm < cur_cap:
                    cur_cap = d_norm
    return best_d, best_len


def compute_similarity_threshold(
    dist_matrix: np.ndarray,
    coins: np.ndarray,
) -> float | None:
    """Section 5 Rule 3: 75th percentile of per-ref 9-NN distinct-coin medians."""
    unique_coins = np.unique(coins)
    if len(unique_coins) < 10:
        return None
    n_refs = dist_matrix.shape[0]
    medians = []
    for i in range(n_refs):
        row = dist_matrix[i]
        order = np.argsort(row)
        seen = set()
        top9 = []
        ci = int(coins[i])
        for j in order:
            d = float(row[j])
            if not np.isfinite(d):
                break
            cj = int(coins[j])
            if cj == ci or cj in seen:
                continue
            seen.add(cj)
            top9.append(d)
            if len(top9) == 9:
                break
        if len(top9) == 9:
            medians.append(top9[4])
    if not medians:
        return None
    return float(np.percentile(medians, 75))

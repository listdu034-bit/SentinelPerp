"""Matching v6 structure-first engine (R1–R9, LIBRARY_RULE_VERSION = 6).

Implements:
  - 10 separate kinds (9 when no spot):
      0 price [0..3], 1 oi [4], 2 turnover [5..9],
      3 funding [10..12] (final/post [10,12]),
      4 basis [13..16], 5 account_ls [17], 6 top_account_ls [18],
      7 top_position_ls [19], 8 split [20..21] (R9 #2), 9 spot [22..27].
  - Buy distance D(Q, R) (R1): rigid 289-bar bar-to-bar, weights w=1 on 0..239,
    w=4 on 240..288, pair-own movement Scale A max(sqrt((M_k(Q)^2+M_k(R)^2)/2), 0.25),
    D = max_k max(p_k, f_k) (g_k dropped).
  - Buy rule (Sec 1 + R9 #3): completeness + causal 24h rise gate, nearest 3
    distinct coins (excluding own coin; spot-only for spot coins, all for no-spot),
    all 3 complete cycles, Rank 1 is rising, D <= T50(0).
  - Post-buy check (Sec 2–4 + R1, R2, R3, R9):
      * 3 speed ratios L in {round(0.75*H), H, round(1.33*H)} (L=H for H<=5).
      * D_whole(H; L) with M_k FROZEN on the 24h before entry (R9 #2).
      * d_post_k(H) at L* with fixed daily S_k = P90 - P10 (cumulative channels
        re-anchored to entry, flow/level channels as-is; unpublished ratios skipped).
      * B_raw(H) = max_k (d_post_k(H) / m_k(H)); B_eff(H) = min(B_raw(H), B_raw(H-1))
        for H >= 2 on the SAME cycle.
      * W_raw(H) = D_whole(H) / T50(H); W_eff(H) = min(W_raw(H), W_raw(H-1))
        for H >= 2 on the SAME cycle.
      * Matched cycle hits top/falling -> immediate sell_top_fall.
      * Break when B_eff > c OR W_eff > c_whole (or no valid L left).
      * Switch (at most 1 per pick, never back to left cycle): candidate good
        rising point on another coin with D_whole <= T50(H) AND single-bar
        B_raw <= min(1.5 * B50(H), c) (R9 #2).
      * Else compare bad points (failed + never_moved) by D_whole <= T75(H) ->
        wrong_buy_failed / wrong_buy_never_moved; else exit_unlike_all.
      * Missing data NEVER sells.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import numba
import numpy as np
import structlog

from backend.library_match.constants import (
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_CLS_FAILED,
    V4_CLS_GOOD,
    V4_CLS_NEVER_MOVED,
    V4_LOW_WEIGHT_BARS,
    V4_PHASE_FALLING,
    V4_PHASE_RISING,
    V4_PHASE_TOP,
    V4_PT_FAILED,
    V4_PT_GOOD_FALLING,
    V4_PT_GOOD_RISING,
    V4_PT_GOOD_TOP,
    V4_PT_NEVER_MOVED,
    V4_REL_NORM_FLOOR,
    V6_AGE_BARS,
    V6_KIND_NAMES,
    V6_MAX_SWITCHES,
    V6_MK_FLOOR,
    V6_N_KINDS_ALL,
    V6_N_KINDS_NO_SPOT,
)
from backend.library_match.matcher_interface import (
    BuyPickResult,
    KindComparison,
    LibrarySnapshotHandle,
    MatchedCycleRef,
    NearMissResult,
    OpenPickCheckResult,
    OpenPickState,
    ScanBarResult,
    SwitchEvent,
)
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    V4_WINDOW_BARS,
    BaseParams,
    TransformedWindow,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_289_checked,
)
from backend.library_match.v4_refs import V4PointItem, check_v4_rise_test
from backend.library_match.v6_story import (
    compute_check_story_facts,
    compute_pick_story_facts,
)

log = structlog.get_logger(__name__)

# --- Kind channel tables (compiled into Numba constants) ---
# Exact 10 kinds covering all 28 channels (0..27):
# 0 price [0..3], 1 oi [4], 2 turnover [5..9], 3 funding [10..12] (final/post [10,12]),
# 4 basis [13..16], 5 account_ls [17], 6 top_account_ls [18], 7 top_position_ls [19],
# 8 split [20..21], 9 spot [22..27].
_KIND_PATH_COLS_LIST: tuple[tuple[int, ...], ...] = (
    (0, 1, 2, 3),
    (4,),
    (5, 6, 7, 8, 9),
    (10, 11, 12),
    (13, 14, 15, 16),
    (17,),
    (18,),
    (19,),
    (20, 21),
    (22, 23, 24, 25, 26, 27),
)
_KIND_FINAL_COLS_LIST: tuple[tuple[int, ...], ...] = (
    (0, 1, 2, 3),
    (4,),
    (5, 6, 7, 8, 9),
    (10, 12),  # excludes settlement ch 11
    (13, 14, 15, 16),
    (17,),
    (18,),
    (19,),
    (20, 21),
    (22, 23, 24, 25, 26, 27),
)
# Post-buy channels (same as final: funding excludes settlement ch 11)
_KIND_POST_COLS_LIST = _KIND_FINAL_COLS_LIST

# Channels re-anchored to entry for d_post_k (cumulative / ratio stocks)
_REANCHOR_CH_ARR = np.zeros(N_FEATURES_ALL, dtype=np.uint8)
for _c in (0, 1, 2, 3, 4, 9, 17, 18, 19, 20, 21, 25):
    _REANCHOR_CH_ARR[_c] = 1


def _pack_cols_matrix(
    col_lists: tuple[tuple[int, ...], ...],
) -> tuple[np.ndarray, np.ndarray]:
    max_w = max(len(c) for c in col_lists)
    mat = np.full((len(col_lists), max_w), -1, dtype=np.int32)
    lens = np.zeros(len(col_lists), dtype=np.int32)
    for k, cols in enumerate(col_lists):
        lens[k] = len(cols)
        for j, c in enumerate(cols):
            mat[k, j] = c
    return mat, lens


KIND_PATH_MAT, KIND_PATH_LEN = _pack_cols_matrix(_KIND_PATH_COLS_LIST)
KIND_FINAL_MAT, KIND_FINAL_LEN = _pack_cols_matrix(_KIND_FINAL_COLS_LIST)
KIND_POST_MAT, KIND_POST_LEN = _pack_cols_matrix(_KIND_POST_COLS_LIST)

KIND_UNITS: dict[str, str] = {
    "price": "%",
    "oi": "%",
    "turnover": "x24h",
    "funding": "%",
    "basis": "bp",
    "account_ls": "%",
    "top_account_ls": "%",
    "top_position_ls": "%",
    "split": "pt",
    "spot": "x24h",
}

STAGE_BY_PT_KIND: dict[int, str] = {
    V4_PT_GOOD_RISING: "rising",
    V4_PT_GOOD_TOP: "top",
    V4_PT_GOOD_FALLING: "falling",
    V4_PT_FAILED: "failed",
    V4_PT_NEVER_MOVED: "never_moved",
}

STAGE_BY_PHASE: dict[int, str] = {
    V4_PHASE_RISING: "rising",
    V4_PHASE_TOP: "top",
    V4_PHASE_FALLING: "falling",
}

_POST_W = np.float32(4.0)
_FLOOR_F32 = np.float32(V4_REL_NORM_FLOOR)
_MK_FLOOR = np.float32(V6_MK_FLOOR)  # 0.05 per R10 #2


# --- Numba Core Kernels ---


@numba.njit(cache=True, nogil=True)
def compute_kind_norms_289_numba(
    raw: np.ndarray,
    path_mat: np.ndarray,
    path_len: np.ndarray,
) -> np.ndarray:
    """Weighted RMS movement norm M_k over 289 bars (w=1 on 0..239, w=4 on 240..288)."""
    out = np.zeros(V6_N_KINDS_ALL, dtype=np.float32)
    n_bars = raw.shape[0]
    for k in range(V6_N_KINDS_ALL):
        nc = int(path_len[k])
        num = np.float64(0.0)
        den = np.float64(0.0)
        for i in range(n_bars):
            w = 1.0 if i < V4_LOW_WEIGHT_BARS else 4.0
            row_sq = 0.0
            row_cnt = 0
            for j in range(nc):
                v = raw[i, path_mat[k, j]]
                if np.isfinite(v):
                    vf = float(v)
                    row_sq += vf * vf
                    row_cnt += 1
            if row_cnt > 0:
                num += w * (row_sq / float(row_cnt))
                den += w
        if den > 0.0:
            out[k] = np.float32(math.sqrt(num / den))
    return out


@numba.njit(cache=True, nogil=True)
def compute_final6_mean_numba(raw: np.ndarray) -> np.ndarray:
    """Per-channel nanmean over the last 6 bars of ``raw``."""
    out = np.full(N_FEATURES_ALL, np.nan, dtype=np.float32)
    n_bars = raw.shape[0]
    lo = n_bars - 6 if n_bars >= 6 else 0
    for c in range(N_FEATURES_ALL):
        s = 0.0
        cnt = 0
        for i in range(lo, n_bars):
            v = raw[i, c]
            if np.isfinite(v):
                s += float(v)
                cnt += 1
        if cnt > 0:
            out[c] = np.float32(s / float(cnt))
    return out


@numba.njit(cache=True, nogil=True)
def _scale_a_numba(mq: np.float32, mr: np.float32) -> np.float32:
    sc = np.float32(math.sqrt(0.5 * (float(mq) * float(mq) + float(mr) * float(mr))))
    return sc if sc > _FLOOR_F32 else _FLOOR_F32


@numba.njit(cache=True, nogil=True)
def buy_pair_dist_v6_numba(
    q_raw: np.ndarray,
    q_m: np.ndarray,
    q_f6: np.ndarray,
    r_raw: np.ndarray,
    r_m: np.ndarray,
    r_f6: np.ndarray,
    n_kinds: int,
    path_mat: np.ndarray,
    path_len: np.ndarray,
    final_mat: np.ndarray,
    final_len: np.ndarray,
    cutoff: np.float32,
    out_kd: np.ndarray,
) -> tuple[np.float32, np.int32]:
    """Rigid 289-bar Scale-A worst-kind buy distance D(Q, R) = max_k max(p_k, f_k).

    Early-aborts as soon as any kind exceeds ``cutoff`` (lossless for top-k).
    """
    worst_d = np.float32(0.0)
    worst_k = np.int32(-1)
    any_valid = False
    n_bars = q_raw.shape[0]

    for k in range(n_kinds):
        out_kd[k] = np.float32(np.nan)
        sc = _scale_a_numba(q_m[k], r_m[k])

        # 1. Final-state 6-bar mean gap f_k first (cheap O(1) prune!)
        nfc = int(final_len[k])
        f_sq = 0.0
        f_cnt = 0
        for j in range(nfc):
            c = final_mat[k, j]
            vq = q_f6[c]
            vr = r_f6[c]
            if np.isfinite(vq) and np.isfinite(vr):
                df = float(vq) - float(vr)
                f_sq += df * df
                f_cnt += 1
        fk = (
            np.float32(math.sqrt(f_sq / float(f_cnt)) / float(sc))
            if f_cnt > 0
            else np.float32(-1.0)
        )
        if fk >= cutoff:
            return np.float32(np.inf), np.int32(k)

        # 2. Weighted path gap p_k over 289 bars
        npc = int(path_len[k])
        p_num = 0.0
        p_den = 0.0
        for i in range(n_bars):
            w = 1.0 if i < V4_LOW_WEIGHT_BARS else 4.0
            r_sq = 0.0
            r_cnt = 0
            for j in range(npc):
                c = path_mat[k, j]
                vq = q_raw[i, c]
                vr = r_raw[i, c]
                if np.isfinite(vq) and np.isfinite(vr):
                    df = float(vq) - float(vr)
                    r_sq += df * df
                    r_cnt += 1
            if r_cnt > 0:
                p_num += w * (r_sq / float(r_cnt))
                p_den += w

        if p_den <= 0.0:
            if fk >= 0.0:
                dk = fk
            else:
                continue
        else:
            pk = np.float32(math.sqrt(p_num / p_den) / float(sc))
            dk = pk if (fk < 0.0 or pk >= fk) else fk

        out_kd[k] = dk
        any_valid = True
        if dk > worst_d or worst_k < 0:
            worst_d = dk
            worst_k = np.int32(k)
        if worst_d >= cutoff:
            return np.float32(np.inf), worst_k

    if not any_valid:
        return np.float32(np.inf), np.int32(-1)
    return worst_d, worst_k


@numba.njit(cache=True, nogil=True)
def scan_buy_pool_top3_v6_numba(
    q_raw: np.ndarray,
    q_m: np.ndarray,
    q_f6: np.ndarray,
    q_has_spot: bool,
    q_coin: int,
    pt_raw: np.ndarray,
    pt_m: np.ndarray,
    pt_f6: np.ndarray,
    pt_has_spot: np.ndarray,
    pt_coins: np.ndarray,
    buy_pool_indices: np.ndarray,
    n_coins: int,
    path_mat: np.ndarray,
    path_len: np.ndarray,
    final_mat: np.ndarray,
    final_len: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Return nearest 3 distinct-coin buy-pool points ``(top3_idx, top3_dist)``."""
    n_kinds = V6_N_KINDS_ALL if q_has_spot else V6_N_KINDS_NO_SPOT
    best_d_coin = np.full(n_coins, np.float32(np.inf), dtype=np.float32)
    best_i_coin = np.full(n_coins, np.int32(-1), dtype=np.int32)

    top_d = np.full(3, np.float32(np.inf), dtype=np.float32)
    top_c = np.full(3, np.int32(-1), dtype=np.int32)
    top_i = np.full(3, np.int32(-1), dtype=np.int32)
    kd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

    for k_pos in range(buy_pool_indices.shape[0]):
        idx = int(buy_pool_indices[k_pos])
        rc = int(pt_coins[idx])
        if rc == q_coin or rc < 0 or rc >= n_coins:
            continue
        if q_has_spot and pt_has_spot[idx] == 0:
            continue

        # Cutoff is min(best_d_coin[rc], top_d[2]) when coin isn't already in top 3
        coin_best = best_d_coin[rc]
        cut = top_d[2]
        if coin_best < cut:
            cut = coin_best

        d, _ = buy_pair_dist_v6_numba(
            q_raw,
            q_m,
            q_f6,
            pt_raw[idx],
            pt_m[idx],
            pt_f6[idx],
            n_kinds,
            path_mat,
            path_len,
            final_mat,
            final_len,
            cut,
            kd_buf,
        )
        if not np.isfinite(d) or d >= coin_best:
            continue

        best_d_coin[rc] = d
        best_i_coin[rc] = np.int32(idx)

        # Update top-3 distinct coins
        pos_existing = -1
        for slot in range(3):
            if top_c[slot] == rc:
                pos_existing = slot
                break
        if pos_existing >= 0:
            top_d[pos_existing] = d
            top_i[pos_existing] = np.int32(idx)
        elif d < top_d[2]:
            top_d[2] = d
            top_c[2] = np.int32(rc)
            top_i[2] = np.int32(idx)
        else:
            continue

        # Bubble-sort 3 elements
        for a in range(2):
            for b in range(a + 1, 3):
                if top_d[b] < top_d[a]:
                    td = top_d[a]
                    top_d[a] = top_d[b]
                    top_d[b] = td
                    tc = top_c[a]
                    top_c[a] = top_c[b]
                    top_c[b] = tc
                    ti = top_i[a]
                    top_i[a] = top_i[b]
                    top_i[b] = ti

    return top_i, top_d


@numba.njit(cache=True, nogil=True)
def compute_h0_nearest_good_peers_chunk_numba(
    start_pos: int,
    end_pos: int,
    gr_indices: np.ndarray,
    peer_indices: np.ndarray,
    pt_raw: np.ndarray,
    pt_m: np.ndarray,
    pt_f6: np.ndarray,
    pt_coins: np.ndarray,
    n_kinds: int,
    path_mat: np.ndarray,
    path_len: np.ndarray,
    final_mat: np.ndarray,
    final_len: np.ndarray,
    out_d1: np.ndarray,
    out_i1: np.ndarray,
) -> None:
    """Find H=0 nearest good_rising peer on another coin in [start_pos, end_pos)."""
    kd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
    m_peers = peer_indices.shape[0]
    for q_pos in range(start_pos, end_pos):
        qi = int(gr_indices[q_pos])
        qc = int(pt_coins[qi])
        best_d = np.float32(np.inf)
        best_idx = np.int32(-1)
        for p_pos in range(m_peers):
            pi = int(peer_indices[p_pos])
            if int(pt_coins[pi]) == qc:
                continue
            d, _ = buy_pair_dist_v6_numba(
                pt_raw[qi],
                pt_m[qi],
                pt_f6[qi],
                pt_raw[pi],
                pt_m[pi],
                pt_f6[pi],
                n_kinds,
                path_mat,
                path_len,
                final_mat,
                final_len,
                best_d,
                kd_buf,
            )
            if np.isfinite(d) and d < best_d:
                best_d = d
                best_idx = np.int32(pi)
        out_d1[q_pos] = best_d
        out_i1[q_pos] = best_idx


@numba.njit(cache=True, nogil=True)
def _last_valid_pre_anchor_numba(raw_full: np.ndarray, entry_idx: int) -> np.ndarray:
    """Entry anchor per channel (last finite value in 0..entry_idx)."""
    anc = np.full(N_FEATURES_ALL, np.nan, dtype=np.float32)
    for c in range(N_FEATURES_ALL):
        for i in range(entry_idx, -1, -1):
            v = raw_full[i, c]
            if np.isfinite(v):
                anc[c] = v
                break
    return anc


@numba.njit(cache=True, nogil=True)
def eval_whole_and_post_at_l_numba(
    q_full: np.ndarray,
    q_m_frozen: np.ndarray,
    q_anc: np.ndarray,
    r_full: np.ndarray,
    r_m_frozen: np.ndarray,
    r_anc: np.ndarray,
    h: int,
    l_val: int,
    s_k: np.ndarray,
    n_kinds: int,
    path_mat: np.ndarray,
    path_len: np.ndarray,
    final_mat: np.ndarray,
    final_len: np.ndarray,
    post_mat: np.ndarray,
    post_len: np.ndarray,
    reanchor_ch: np.ndarray,
    out_d_post: np.ndarray,
    out_whole_kd: np.ndarray,
) -> tuple[np.float32, np.int32]:
    """Compute D_whole(H; L) with frozen 24h M_k AND d_post_k(H; L) with S_k."""
    base_len = V4_WINDOW_BARS  # 289
    q_end = base_len + h
    r_end = base_len + l_val

    q_f6 = compute_final6_mean_numba(q_full[:q_end])
    r_f6 = compute_final6_mean_numba(r_full[:r_end])

    worst_w = np.float32(0.0)
    worst_k = np.int32(-1)
    any_w = False

    for k in range(n_kinds):
        out_whole_kd[k] = np.float32(np.nan)
        out_d_post[k] = np.float32(np.nan)
        sc = _scale_a_numba(q_m_frozen[k], r_m_frozen[k])

        # 1. Whole-ledger path p_k over 0..288 + 1..H
        npc = int(path_len[k])
        p_num = 0.0
        p_den = 0.0
        for i in range(base_len):
            w = 1.0 if i < V4_LOW_WEIGHT_BARS else 4.0
            rsq = 0.0
            rcnt = 0
            for j in range(npc):
                c = path_mat[k, j]
                vq = q_full[i, c]
                vr = r_full[i, c]
                if np.isfinite(vq) and np.isfinite(vr):
                    df = float(vq) - float(vr)
                    rsq += df * df
                    rcnt += 1
            if rcnt > 0:
                p_num += w * (rsq / float(rcnt))
                p_den += w

        for step in range(1, h + 1):
            qi = base_len - 1 + step
            if h <= 5 or l_val == h:
                rj = base_len - 1 + step
            else:
                # Linear index mapping j(h) = round(step * L / H), clamped to [1, L]
                js = int((step * l_val * 2 + h) // (2 * h))
                if js < 1:
                    js = 1
                elif js > l_val:
                    js = l_val
                rj = base_len - 1 + js
            rsq = 0.0
            rcnt = 0
            for j in range(npc):
                c = path_mat[k, j]
                vq = q_full[qi, c]
                vr = r_full[rj, c]
                if np.isfinite(vq) and np.isfinite(vr):
                    df = float(vq) - float(vr)
                    rsq += df * df
                    rcnt += 1
            if rcnt > 0:
                p_num += 4.0 * (rsq / float(rcnt))
                p_den += 4.0

        # 2. Final-state 6-bar mean gap f_k
        nfc = int(final_len[k])
        f_sq = 0.0
        f_cnt = 0
        for j in range(nfc):
            c = final_mat[k, j]
            vq = q_f6[c]
            vr = r_f6[c]
            if np.isfinite(vq) and np.isfinite(vr):
                df = float(vq) - float(vr)
                f_sq += df * df
                f_cnt += 1
        fk = (
            np.float32(math.sqrt(f_sq / float(f_cnt)) / float(sc))
            if f_cnt > 0
            else np.float32(-1.0)
        )

        if p_den > 0.0:
            pk = np.float32(math.sqrt(p_num / p_den) / float(sc))
            dk = pk if (fk < 0.0 or pk >= fk) else fk
        elif fk >= 0.0:
            dk = fk
        else:
            dk = np.float32(np.nan)

        if np.isfinite(dk):
            out_whole_kd[k] = dk
            any_w = True
            if dk > worst_w or worst_k < 0:
                worst_w = dk
                worst_k = np.int32(k)

        # 3. Post-buy part alone d_post_k(H; L) scaled by S_c (R10 #2, R11)
        # R11: for H >= 2, drop the ONE post bar with largest squared gap g_h;
        # n < 2 => skipped at that H. H = 1 unchanged.
        n_pc = int(post_len[k])
        post_sum = 0.0
        post_max = 0.0
        post_bars = 0
        for step in range(1, h + 1):
            qi = base_len - 1 + step
            if h <= 5 or l_val == h:
                rj = base_len - 1 + step
            else:
                js = int((step * l_val * 2 + h) // (2 * h))
                if js < 1:
                    js = 1
                elif js > l_val:
                    js = l_val
                rj = base_len - 1 + js
            bsq = 0.0
            bcnt = 0
            for j in range(n_pc):
                c = post_mat[k, j]
                sc_c = float(s_k[c])
                if not np.isfinite(sc_c) or sc_c <= 1e-6:
                    continue
                vq = q_full[qi, c]
                vr = r_full[rj, c]
                if not (np.isfinite(vq) and np.isfinite(vr)):
                    continue
                if reanchor_ch[c] != 0:
                    aq = q_anc[c]
                    ar = r_anc[c]
                    if not (np.isfinite(aq) and np.isfinite(ar)):
                        continue
                    df = (float(vq) - float(aq)) - (float(vr) - float(ar))
                else:
                    df = float(vq) - float(vr)
                bsq += (df / sc_c) * (df / sc_c)
                bcnt += 1
            if bcnt > 0:
                g_h = bsq / float(bcnt)
                post_sum += g_h
                if g_h > post_max:
                    post_max = g_h
                post_bars += 1
        if h == 1:
            if post_bars == 1:
                out_d_post[k] = np.float32(math.sqrt(post_sum))
        elif post_bars >= 2:
            rem = post_sum - post_max
            if rem < 0.0:
                rem = 0.0
            out_d_post[k] = np.float32(math.sqrt(rem / float(post_bars - 1)))

    if not any_w:
        return np.float32(np.inf), np.int32(-1)
    return worst_w, worst_k


@numba.njit(cache=True, nogil=True)
def eval_pair_trajectory_every_bar_numba(
    q_full: np.ndarray,
    q_m_frozen: np.ndarray,
    r_full: np.ndarray,
    r_m_frozen: np.ndarray,
    r_mask_full: np.ndarray,
    max_h: int,
    s_k: np.ndarray,
    n_kinds: int,
    path_mat: np.ndarray,
    path_len: np.ndarray,
    final_mat: np.ndarray,
    final_len: np.ndarray,
    post_mat: np.ndarray,
    post_len: np.ndarray,
    reanchor_ch: np.ndarray,
    out_d_whole: np.ndarray,  # (max_h,)
    out_d_post: np.ndarray,  # (max_h, 10)
) -> None:
    """Evaluate ONE good pair across EVERY 5m bar H=1..max_h using fast prefix sums.

    Pre-entry 289-bar sums are computed ONCE; L=H uses O(1) prefix sums; L=0.75H
    and 1.33H only touch post bars 1..H. Exact numerical match to
    `eval_whole_and_post_at_l_numba`!
    """
    base_len = V4_WINDOW_BARS
    r_avail = r_full.shape[0] - base_len
    if max_h <= 0 or r_avail <= 0:
        return

    q_anc = _last_valid_pre_anchor_numba(q_full, base_len - 1)
    r_anc = _last_valid_pre_anchor_numba(r_full, base_len - 1)

    # Precompute 289-bar pre-entry p_num, p_den per kind ONCE!
    pre_num = np.zeros(V6_N_KINDS_ALL, dtype=np.float64)
    pre_den = np.zeros(V6_N_KINDS_ALL, dtype=np.float64)
    scales = np.zeros(V6_N_KINDS_ALL, dtype=np.float64)
    for k in range(n_kinds):
        scales[k] = float(_scale_a_numba(q_m_frozen[k], r_m_frozen[k]))
        npc = int(path_len[k])
        pn = 0.0
        pd = 0.0
        for i in range(base_len):
            w = 1.0 if i < V4_LOW_WEIGHT_BARS else 4.0
            rsq = 0.0
            rcnt = 0
            for j in range(npc):
                c = path_mat[k, j]
                vq = q_full[i, c]
                vr = r_full[i, c]
                if np.isfinite(vq) and np.isfinite(vr):
                    df = float(vq) - float(vr)
                    rsq += df * df
                    rcnt += 1
            if rcnt > 0:
                pn += w * (rsq / float(rcnt))
                pd += w
        pre_num[k] = pn
        pre_den[k] = pd

    # Prefix sums (and R11 prefix max) for L == H (whole-path post & d_post)
    lh_cap = max_h if max_h < r_avail else r_avail
    eq_p_num = np.zeros((V6_N_KINDS_ALL, lh_cap + 1), dtype=np.float64)
    eq_p_den = np.zeros((V6_N_KINDS_ALL, lh_cap + 1), dtype=np.float64)
    eq_post_sum = np.zeros((V6_N_KINDS_ALL, lh_cap + 1), dtype=np.float64)
    eq_post_max = np.zeros((V6_N_KINDS_ALL, lh_cap + 1), dtype=np.float64)
    eq_post_cnt = np.zeros((V6_N_KINDS_ALL, lh_cap + 1), dtype=np.int32)

    for k in range(n_kinds):
        npc = int(path_len[k])
        n_pc = int(post_len[k])
        for step in range(1, lh_cap + 1):
            idx = base_len - 1 + step
            rsq = 0.0
            rcnt = 0
            for j in range(npc):
                c = path_mat[k, j]
                vq = q_full[idx, c]
                vr = r_full[idx, c]
                if np.isfinite(vq) and np.isfinite(vr):
                    df = float(vq) - float(vr)
                    rsq += df * df
                    rcnt += 1
            if rcnt > 0:
                eq_p_num[k, step] = eq_p_num[k, step - 1] + 4.0 * (rsq / float(rcnt))
                eq_p_den[k, step] = eq_p_den[k, step - 1] + 4.0
            else:
                eq_p_num[k, step] = eq_p_num[k, step - 1]
                eq_p_den[k, step] = eq_p_den[k, step - 1]

            bsq = 0.0
            bcnt = 0
            for j in range(n_pc):
                c = post_mat[k, j]
                sc_c = float(s_k[c])
                if not np.isfinite(sc_c) or sc_c <= 1e-6:
                    continue
                vq = q_full[idx, c]
                vr = r_full[idx, c]
                if not (np.isfinite(vq) and np.isfinite(vr)):
                    continue
                if reanchor_ch[c] != 0:
                    aq = q_anc[c]
                    ar = r_anc[c]
                    if not (np.isfinite(aq) and np.isfinite(ar)):
                        continue
                    df = (float(vq) - float(aq)) - (float(vr) - float(ar))
                else:
                    df = float(vq) - float(vr)
                bsq += (df / sc_c) * (df / sc_c)
                bcnt += 1
            if bcnt > 0:
                g_h = bsq / float(bcnt)
                eq_post_sum[k, step] = eq_post_sum[k, step - 1] + g_h
                pm = eq_post_max[k, step - 1]
                eq_post_max[k, step] = g_h if g_h > pm else pm
                eq_post_cnt[k, step] = eq_post_cnt[k, step - 1] + 1
            else:
                eq_post_sum[k, step] = eq_post_sum[k, step - 1]
                eq_post_max[k, step] = eq_post_max[k, step - 1]
                eq_post_cnt[k, step] = eq_post_cnt[k, step - 1]

    # Precompute r_post validity prefix counts per core mask (3,4,5,10,13|14)
    core_miss = np.zeros((5, r_avail + 1), dtype=np.int32)
    m0 = np.uint32(1 << 3)
    m1 = np.uint32(1 << 4)
    m2 = np.uint32(1 << 5)
    m3 = np.uint32(1 << 10)
    m4 = np.uint32((1 << 13) | (1 << 14))
    for step in range(1, r_avail + 1):
        mk = r_mask_full[base_len - 1 + step]
        core_miss[0, step] = core_miss[0, step - 1] + (0 if (mk & m0) != 0 else 1)
        core_miss[1, step] = core_miss[1, step - 1] + (0 if (mk & m1) != 0 else 1)
        core_miss[2, step] = core_miss[2, step - 1] + (0 if (mk & m2) != 0 else 1)
        core_miss[3, step] = core_miss[3, step - 1] + (0 if (mk & m3) != 0 else 1)
        core_miss[4, step] = core_miss[4, step - 1] + (0 if (mk & m4) != 0 else 1)

    cand_ls = np.empty(3, dtype=np.int32)
    dp_best = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

    for h in range(1, max_h + 1):
        n_cands = 0
        if h <= 5:
            if h <= r_avail:
                cand_ls[0] = np.int32(h)
                n_cands = 1
        else:
            l0 = int(round(0.75 * h))
            l1 = h
            l2 = int(round(1.33 * h))
            for lv in (l0, l1, l2):
                if lv < 1:
                    lv = 1
                if lv > r_avail:
                    lv = r_avail
                dup = False
                for z in range(n_cands):
                    if cand_ls[z] == lv:
                        dup = True
                        break
                if not dup:
                    cand_ls[n_cands] = np.int32(lv)
                    n_cands += 1

        q_f6 = compute_final6_mean_numba(q_full[: base_len + h])
        best_dw = np.float32(np.inf)
        best_lv = -1

        for ci in range(n_cands):
            lv = int(cand_ls[ci])
            # Core completeness check (>10% AND >1 missing)
            max_miss = int(0.10 * lv)
            if max_miss < 1:
                max_miss = 1
            r_bad = False
            for ck in range(5):
                if core_miss[ck, lv] > max_miss:
                    r_bad = True
                    break
            if r_bad:
                continue

            r_f6 = compute_final6_mean_numba(r_full[: base_len + lv])
            dw = np.float32(0.0)
            any_k = False
            for k in range(n_kinds):
                sc = scales[k]
                if lv == h and h <= lh_cap:
                    p_num = pre_num[k] + eq_p_num[k, h]
                    p_den = pre_den[k] + eq_p_den[k, h]
                else:
                    npc = int(path_len[k])
                    p_num = pre_num[k]
                    p_den = pre_den[k]
                    for step in range(1, h + 1):
                        qi = base_len - 1 + step
                        js = int((step * lv * 2 + h) // (2 * h))
                        if js < 1:
                            js = 1
                        elif js > lv:
                            js = lv
                        rj = base_len - 1 + js
                        rsq = 0.0
                        rcnt = 0
                        for j in range(npc):
                            c = path_mat[k, j]
                            vq = q_full[qi, c]
                            vr = r_full[rj, c]
                            if np.isfinite(vq) and np.isfinite(vr):
                                df = float(vq) - float(vr)
                                rsq += df * df
                                rcnt += 1
                        if rcnt > 0:
                            p_num += 4.0 * (rsq / float(rcnt))
                            p_den += 4.0
                nfc = int(final_len[k])
                f_sq = 0.0
                f_cnt = 0
                for j in range(nfc):
                    c = final_mat[k, j]
                    vq = q_f6[c]
                    vr = r_f6[c]
                    if np.isfinite(vq) and np.isfinite(vr):
                        df = float(vq) - float(vr)
                        f_sq += df * df
                        f_cnt += 1
                fk = (
                    np.float32(math.sqrt(f_sq / float(f_cnt)) / sc)
                    if f_cnt > 0
                    else np.float32(-1.0)
                )
                if p_den > 0.0:
                    pk = np.float32(math.sqrt(p_num / p_den) / sc)
                    dk = pk if (fk < 0.0 or pk >= fk) else fk
                elif fk >= 0.0:
                    dk = fk
                else:
                    continue
                any_k = True
                if dk > dw:
                    dw = dk
            if any_k and dw < best_dw:
                best_dw = dw
                best_lv = lv

        if best_lv < 1 or not np.isfinite(best_dw):
            continue

        out_d_whole[h - 1] = best_dw
        # Compute d_post_k at best_lv (per-channel S_c per R10 #2, trim-max-1 per R11)
        for k in range(n_kinds):
            dp_best[k] = np.float32(np.nan)
            if best_lv == h and h <= lh_cap:
                cnt = int(eq_post_cnt[k, h])
                if h == 1:
                    if cnt == 1:
                        dp_best[k] = np.float32(math.sqrt(eq_post_sum[k, 1]))
                elif cnt >= 2:
                    rem = eq_post_sum[k, h] - eq_post_max[k, h]
                    if rem < 0.0:
                        rem = 0.0
                    dp_best[k] = np.float32(math.sqrt(rem / float(cnt - 1)))
            else:
                n_pc = int(post_len[k])
                psum = 0.0
                pmax = 0.0
                pbars = 0
                for step in range(1, h + 1):
                    qi = base_len - 1 + step
                    js = int((step * best_lv * 2 + h) // (2 * h))
                    if js < 1:
                        js = 1
                    elif js > best_lv:
                        js = best_lv
                    rj = base_len - 1 + js
                    bsq = 0.0
                    bcnt = 0
                    for j in range(n_pc):
                        c = post_mat[k, j]
                        sc_c = float(s_k[c])
                        if not np.isfinite(sc_c) or sc_c <= 1e-6:
                            continue
                        vq = q_full[qi, c]
                        vr = r_full[rj, c]
                        if not (np.isfinite(vq) and np.isfinite(vr)):
                            continue
                        if reanchor_ch[c] != 0:
                            aq = q_anc[c]
                            ar = r_anc[c]
                            if not (np.isfinite(aq) and np.isfinite(ar)):
                                continue
                            df = (float(vq) - float(aq)) - (float(vr) - float(ar))
                        else:
                            df = float(vq) - float(vr)
                        bsq += (df / sc_c) * (df / sc_c)
                        bcnt += 1
                    if bcnt > 0:
                        g_h = bsq / float(bcnt)
                        psum += g_h
                        if g_h > pmax:
                            pmax = g_h
                        pbars += 1
                if h == 1:
                    if pbars == 1:
                        dp_best[k] = np.float32(math.sqrt(psum))
                elif pbars >= 2:
                    rem = psum - pmax
                    if rem < 0.0:
                        rem = 0.0
                    dp_best[k] = np.float32(math.sqrt(rem / float(pbars - 1)))
            out_d_post[h - 1, k] = dp_best[k]


# --- Helpers for speed ratios, kind comparisons, path & frozen base ---


def candidate_ls_for_hold(h: int, r_avail: int) -> list[int]:
    """3 speed ratios L in {round(0.75*H), H, round(1.33*H)} (rigid L=H for H<=5)."""
    if r_avail < 1 or h < 1:
        return []
    if h <= 5:
        return [h] if h <= r_avail else []
    out: list[int] = []
    for raw_l in (round(0.75 * h), h, round(1.33 * h)):
        lv = max(1, min(r_avail, int(raw_l)))
        if lv not in out:
            out.append(lv)
    return out


def _real_unit_values_from_289(
    features: np.ndarray, *, has_spot: bool
) -> dict[str, float | None]:
    """Readable latest-bar values per kind (for coin/cycle side-by-side display)."""
    last = features[-1]
    out: dict[str, float | None] = {}

    def _f(ch: int) -> float | None:
        for i in range(features.shape[0] - 1, max(-1, features.shape[0] - 7), -1):
            v = float(features[i, ch])
            if math.isfinite(v):
                return v
        return None

    c_px = _f(3)
    out["price"] = (
        round((math.exp(c_px / 10.0) - 1.0) * 100.0, 2) if c_px is not None else None
    )
    c_oi = _f(4)
    out["oi"] = (
        round((math.exp(c_oi / 10.0) - 1.0) * 100.0, 2) if c_oi is not None else None
    )
    c_vol = _f(5)
    out["turnover"] = (
        round(max(0.0, (2.0**c_vol) * 1.1 - 0.1), 2) if c_vol is not None else None
    )
    c_fr = _f(10)
    out["funding"] = round(c_fr * 0.1, 4) if c_fr is not None else None
    c_bs = _f(13)
    out["basis"] = round(c_bs * 100.0, 1) if c_bs is not None else None
    c_acc = _f(17)
    out["account_ls"] = (
        round((math.exp(c_acc / 10.0) - 1.0) * 100.0, 2) if c_acc is not None else None
    )
    c_tacc = _f(18)
    out["top_account_ls"] = (
        round((math.exp(c_tacc / 10.0) - 1.0) * 100.0, 2)
        if c_tacc is not None
        else None
    )
    c_tpos = _f(19)
    out["top_position_ls"] = (
        round((math.exp(c_tpos / 10.0) - 1.0) * 100.0, 2)
        if c_tpos is not None
        else None
    )
    c_sp0 = _f(20)
    c_sp1 = _f(21)
    if c_sp0 is not None and c_sp1 is not None:
        out["split"] = round(0.5 * (c_sp0 + c_sp1), 2)
    elif c_sp0 is not None:
        out["split"] = round(c_sp0, 2)
    elif c_sp1 is not None:
        out["split"] = round(c_sp1, 2)
    else:
        out["split"] = None
    if has_spot:
        c_sv = _f(22)
        out["spot"] = (
            round(max(0.0, (2.0**c_sv) * 1.1 - 0.1), 2) if c_sv is not None else None
        )
    else:
        out["spot"] = None
    _ = last
    return out


def build_kind_comparisons(
    q_features: np.ndarray,
    r_features: np.ndarray,
    *,
    has_spot: bool,
    entry_kd: np.ndarray | None = None,
    post_kd: np.ndarray | None = None,
    b_ratios: dict[str, float | None] | None = None,
) -> list[KindComparison]:
    """Build 10-kind side-by-side coin vs matched cycle comparison payload."""
    qv = _real_unit_values_from_289(q_features, has_spot=has_spot)
    rv = _real_unit_values_from_289(r_features, has_spot=has_spot)
    n_k = V6_N_KINDS_ALL if has_spot else V6_N_KINDS_NO_SPOT
    out: list[KindComparison] = []
    for k, name in enumerate(V6_KIND_NAMES):
        ed = (
            round(float(entry_kd[k]), 4)
            if (entry_kd is not None and k < n_k and math.isfinite(float(entry_kd[k])))
            else None
        )
        pd = (
            round(float(post_kd[k]), 4)
            if (post_kd is not None and k < n_k and math.isfinite(float(post_kd[k])))
            else None
        )
        br = (
            round(float(b_ratios[name]), 4)
            if (b_ratios is not None and b_ratios.get(name) is not None)
            else None
        )
        out.append(
            KindComparison(
                kind=name,
                coin_val=qv.get(name),
                cycle_val=rv.get(name),
                entry_dist=ed,
                post_dist=pd,
                b_ratio=br,
                unit=KIND_UNITS.get(name),
            )
        )
    return out


def build_overlaid_price_path(
    q_features: np.ndarray,
    r_features: np.ndarray,
    *,
    now_index: int,
    max_points: int = 120,
) -> dict[str, Any]:
    """Downsampled overlaid relative price series (live vs matched cycle)."""
    q_px = np.exp(q_features[:, 3].astype(np.float64) / 10.0)
    r_px = np.exp(r_features[:, 3].astype(np.float64) / 10.0)
    total = max(q_px.shape[0], r_px.shape[0])
    step = max(1, total // max_points)
    live_pts: list[float | None] = []
    best_pts: list[float | None] = []
    for i in range(0, total, step):
        if i < q_px.shape[0] and math.isfinite(float(q_px[i])):
            live_pts.append(round(float(q_px[i]), 5))
        else:
            live_pts.append(None)
        if i < r_px.shape[0] and math.isfinite(float(r_px[i])):
            best_pts.append(round(float(r_px[i]), 5))
        else:
            best_pts.append(None)
    return {
        "live": live_pts,
        "best": best_pts,
        "now_index": min(len(live_pts) - 1, max(0, now_index // step)),
    }


def detect_window_missing_tags(win: TransformedWindow) -> list[str]:
    """Name missing/unpublished data kinds for UI display (R5)."""
    tags: list[str] = []
    if not win.has_spot:
        tags.append("spot")
    last_m = int(win.valid_mask[-1])
    if (last_m & ((1 << 13) | (1 << 14))) == 0:
        tags.append("basis")
    for ch, name in (
        (17, "account_ls"),
        (18, "top_account_ls"),
        (19, "top_position_ls"),
    ):
        miss_tail = 0
        bit = 1 << ch
        n_vm = win.valid_mask.shape[0]
        for i in range(n_vm - 1, max(-1, n_vm - 13), -1):
            if (int(win.valid_mask[i]) & bit) == 0:
                miss_tail += 1
            else:
                break
        if miss_tail > 0:
            tags.append(f"{name}:{miss_tail}bars")
    return tags


# --- Snapshot Curve Container & V6Matcher Implementation ---


@dataclass
class V6AgeCurves:
    """14-point age grid (R10 #1) with linear interpolation + constant c / c_whole."""

    age_bars: np.ndarray  # (14,) int32 — V6_AGE_BARS
    t50: np.ndarray  # (14,) float32 — T50(H)
    t75: np.ndarray  # (14,) float32 — T75(H)
    m_k: np.ndarray  # (14, 10) float32 — median d_post_k(H)
    b50: np.ndarray  # (14,) float32 — median B_raw(H)
    c_line: float | None  # 75th pct of cycle-median running-max B_eff (H=2..576)
    c_whole: float | None  # 75th pct of cycle-median running-max W_eff (H=2..576)

    def lookup(
        self, h: int
    ) -> tuple[float | None, float | None, np.ndarray, float | None]:
        """Linearly interpolate (T50, T75, m_k, B50) on the 14-point grid."""
        if self.age_bars.size == 0 or h < 1:
            return None, None, np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32), None

        def _interp_1d(arr: np.ndarray) -> float | None:
            valid = [i for i in range(arr.size) if math.isfinite(float(arr[i]))]
            if not valid:
                return None
            xs = [int(self.age_bars[i]) for i in valid]
            ys = [float(arr[i]) for i in valid]
            if h <= xs[0]:
                return ys[0]
            if h >= xs[-1]:
                return ys[-1]
            for j in range(len(xs) - 1):
                if xs[j] <= h <= xs[j + 1]:
                    w = (h - xs[j]) / float(xs[j + 1] - xs[j])
                    return ys[j] + w * (ys[j + 1] - ys[j])
            return ys[-1]

        t50_v = _interp_1d(self.t50)
        t75_v = _interp_1d(self.t75)
        b50_v = _interp_1d(self.b50)
        mk_out = np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32)
        for k in range(V6_N_KINDS_ALL):
            v = _interp_1d(self.m_k[:, k])
            if v is not None:
                mk_out[k] = np.float32(v)
        return t50_v, t75_v, mk_out, b50_v

    def to_dict(self) -> dict[str, Any]:
        def _arr(a: np.ndarray) -> list[float | None]:
            return [
                round(float(x), 6) if math.isfinite(float(x)) else None
                for x in a.tolist()
            ]

        return {
            "age_bars": [int(x) for x in self.age_bars.tolist()],
            "t50": _arr(self.t50),
            "t75": _arr(self.t75),
            "m_k": [_arr(self.m_k[i]) for i in range(self.m_k.shape[0])],
            "b50": _arr(self.b50),
            "c_line": round(self.c_line, 6) if self.c_line is not None else None,
            "c_whole": round(self.c_whole, 6) if self.c_whole is not None else None,
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> V6AgeCurves:
        def _to_f32(vals: Sequence[Any]) -> np.ndarray:
            return np.array(
                [np.nan if v is None else float(v) for v in vals], dtype=np.float32
            )

        age_bars = np.array(d.get("age_bars", V6_AGE_BARS), dtype=np.int32)
        m_k_rows = d.get("m_k", [])
        m_k = np.full((age_bars.size, V6_N_KINDS_ALL), np.nan, dtype=np.float32)
        for i, row in enumerate(m_k_rows[: age_bars.size]):
            m_k[i] = _to_f32(row)
        return cls(
            age_bars=age_bars,
            t50=_to_f32(d.get("t50", [])),
            t75=_to_f32(d.get("t75", [])),
            m_k=m_k,
            b50=_to_f32(d.get("b50", [])),
            c_line=float(d["c_line"]) if d.get("c_line") is not None else None,
            c_whole=float(d["c_whole"]) if d.get("c_whole") is not None else None,
        )


@dataclass
class V6LibrarySnapshot:
    """Immutable daily v6 snapshot (mmap-backed in live service)."""

    version_bj: str
    version_epoch: int
    items: list[V4PointItem]
    report_groups: list[str | None]  # aligned 1:1 with items (R9 #5)
    pt_raw: np.ndarray  # (N, 289, 28) float32
    pt_mask: np.ndarray  # (N, 289) uint32
    pt_m: np.ndarray  # (N, 10) float32 — 24h movement norm M_k
    pt_f6: np.ndarray  # (N, 28) float32 — final 6-bar mean
    pt_has_spot: np.ndarray  # (N,) uint8
    pt_coins: np.ndarray  # (N,) int32
    pt_cls: np.ndarray  # (N,) int32
    pt_kinds: np.ndarray  # (N,) int32
    pt_bases: list[BaseParams]
    buy_pool_indices: np.ndarray  # (N_bp,) int32 — rise-passing good+failed
    good_rising_indices: np.ndarray  # (N_gr,) int32 — all good_rising for switch
    bad_indices: np.ndarray  # (N_bad,) int32 — failed + never_moved for Step 3
    s_c: np.ndarray  # (28,) float32 — P90-P10 scale for d_post_k ONLY (R10 #2)
    t50_spot: float | None
    t50_nospot: float | None
    spot_curves: V6AgeCurves
    nospot_curves: V6AgeCurves
    rule_version: int = LIBRARY_RULE_VERSION
    snapshot_dir: Path | None = None

    @property
    def n_points(self) -> int:
        return len(self.items)

    @property
    def c_spot(self) -> float | None:
        return self.spot_curves.c_line

    @property
    def c_nospot(self) -> float | None:
        return self.nospot_curves.c_line

    @property
    def c_whole_spot(self) -> float | None:
        return self.spot_curves.c_whole

    @property
    def c_whole_nospot(self) -> float | None:
        return self.nospot_curves.c_whole


class V6PostCache:
    """Bounded LRU cache of historical reference full continuations."""

    def __init__(self, store: MarketStore, max_entries: int = 2048):
        self.store = store
        self.max_entries = max_entries
        self._cache: dict[tuple[int, int, int], tuple[np.ndarray, np.ndarray]] = {}
        self._order: list[tuple[int, int, int]] = []

    def clear(self) -> None:
        self._cache.clear()
        self._order.clear()

    def get_full_ledger(
        self,
        pt_idx: int,
        item: V4PointItem,
        pt_raw: np.ndarray,
        pt_mask: np.ndarray,
        base: BaseParams,
        *,
        max_post_bars: int,
        version_epoch: int,
    ) -> tuple[np.ndarray, np.ndarray]:
        avail_end = min(
            item.post_end_bar, item.point_bar + max_post_bars, self.store.n_bars - 1
        )
        if avail_end <= item.point_bar:
            return pt_raw, pt_mask
        key = (pt_idx, avail_end, version_epoch)
        hit = self._cache.get(key)
        if hit is not None:
            return hit
        post_raw, post_mask = extract_post_segment(
            self.store,
            item.coin_idx,
            item.point_bar + 1,
            avail_end,
            base,
            decision_time=version_epoch,
        )
        full_raw = np.concatenate([pt_raw, post_raw], axis=0)
        full_mask = np.concatenate([pt_mask, post_mask], axis=0)
        self._cache[key] = (full_raw, full_mask)
        self._order.append(key)
        if len(self._order) > self.max_entries:
            old = self._order.pop(0)
            self._cache.pop(old, None)
        return full_raw, full_mask


def _serialize_frozen_base(win: TransformedWindow, m_k: np.ndarray) -> dict[str, Any]:
    """Serialize frozen 24h entry base + frozen 24h M_k for DB restart."""
    return {
        "rule_version": LIBRARY_RULE_VERSION,
        "has_spot": bool(win.has_spot),
        "base_params": [
            None if not math.isfinite(float(x)) else float(x)
            for x in win.base.to_array().tolist()
        ],
        "m_k_24h": [round(float(x), 6) for x in m_k.tolist()],
    }


def _deserialize_base_params(
    frozen_base: Mapping[str, Any],
) -> tuple[BaseParams, np.ndarray] | None:
    bp = frozen_base.get("base_params")
    mk = frozen_base.get("m_k_24h")
    if not isinstance(bp, list) or len(bp) != 14:
        return None
    arr = np.array([np.nan if x is None else float(x) for x in bp], dtype=np.float64)
    base = BaseParams.from_array(arr)
    if isinstance(mk, list) and len(mk) == V6_N_KINDS_ALL:
        m_arr = np.array([float(x) for x in mk], dtype=np.float32)
    else:
        m_arr = np.zeros(V6_N_KINDS_ALL, dtype=np.float32)
    return base, m_arr


class V6Matcher:
    """Production Matching v6 engine implementing `MatcherProtocol`."""

    rule_version: int = LIBRARY_RULE_VERSION

    def __init__(self) -> None:
        self._post_cache: V6PostCache | None = None
        self._post_cache_store_id: int | None = None

    def close(self) -> None:
        if self._post_cache is not None:
            self._post_cache.clear()
            self._post_cache = None

    def _get_post_cache(self, store: MarketStore) -> V6PostCache:
        sid = id(store)
        if self._post_cache is None or self._post_cache_store_id != sid:
            self._post_cache = V6PostCache(store, max_entries=2048)
            self._post_cache_store_id = sid
        return self._post_cache

    def load_snapshot(
        self,
        snapshot_dir: Path,
        sym_to_idx: Mapping[str, int],
        t0_epoch: int,
    ) -> V6LibrarySnapshot:
        from backend.library_match.v6_library import load_v6_snapshot_mmap

        return load_v6_snapshot_mmap(snapshot_dir, sym_to_idx, t0_epoch)

    def freeze_entry_base(
        self,
        store: MarketStore,
        coin_idx: int,
        entry_bar_idx: int,
        decision_time: int,
        *,
        enforce_completeness: bool = True,
    ) -> dict[str, Any] | None:
        win, _ = extract_window_289_checked(
            store,
            coin_idx,
            entry_bar_idx,
            decision_time=decision_time,
            allow_zero_spot_fallback=not enforce_completeness,
            enforce_completeness=enforce_completeness,
        )
        if win is None:
            return None
        m_k = compute_kind_norms_289_numba(win.features, KIND_PATH_MAT, KIND_PATH_LEN)
        return _serialize_frozen_base(win, m_k)

    def _make_ref_meta(
        self, snap: V6LibrarySnapshot, pt_idx: int
    ) -> dict[str, Any]:
        it = snap.items[pt_idx]
        return {
            "symbol": it.symbol,
            "point_epoch": int(it.point_epoch),
            "cycle_id": it.cycle_id,
            "top_zone_start": it.top_zone_start,
            "peak_epoch": it.peak_epoch,
            "post_end_epoch": int(it.post_end_epoch),
            "known_at": int(it.known_at),
            "has_spot": bool(snap.pt_has_spot[pt_idx] != 0),
            "report_group": (
                snap.report_groups[pt_idx]
                if pt_idx < len(snap.report_groups)
                else None
            ),
        }

    def _make_ref(
        self,
        snap: V6LibrarySnapshot,
        pt_idx: int,
        rank: int,
        dist: float | None,
    ) -> MatchedCycleRef:
        it = snap.items[pt_idx]
        pt_iso = datetime.fromtimestamp(it.point_epoch, tz=UTC).isoformat()
        rg = snap.report_groups[pt_idx] if pt_idx < len(snap.report_groups) else None
        return MatchedCycleRef(
            rank=rank,
            symbol=it.symbol,
            cycle_id=it.cycle_id,
            point_at=pt_iso,
            stage=STAGE_BY_PT_KIND.get(it.point_kind, "unknown"),
            distance=(
                round(float(dist), 5)
                if (dist is not None and math.isfinite(dist))
                else None
            ),
            report_group=rg,
            point_idx=pt_idx,
        )

    def scan_bar(
        self,
        store: MarketStore,
        snapshot: LibrarySnapshotHandle,
        coin_indices: Sequence[int],
        bar_idx: int,
        decision_time: int,
        *,
        n_procs: int = 4,
    ) -> ScanBarResult:
        assert isinstance(snapshot, V6LibrarySnapshot)
        snap = snapshot
        _ = n_procs  # Numba inner scan is <5ms/coin; single-pass avoids fork overhead

        statuses: dict[int, str] = {}
        raw_picks: list[tuple[float, str, BuyPickResult]] = []
        near_cands: list[tuple[float, NearMissResult]] = []
        rise_gate_syms: list[str] = []
        missing_kinds_set: set[str] = set()

        # Check S_c validity across non-spot channels (excluding settlement ch 11)
        sk_invalid = any(
            (not math.isfinite(float(snap.s_c[c])) or float(snap.s_c[c]) <= 1e-6)
            for c in range(22)
            if c != 11
        )

        kd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

        for cidx in coin_indices:
            sym = store.symbols[cidx]
            if store.get_bar_present(cidx, bar_idx) == 0:
                statuses[cidx] = "missing_bar"
                continue

            win, reason = extract_window_289_checked(
                store,
                cidx,
                bar_idx,
                decision_time=decision_time,
                allow_zero_spot_fallback=False,
                enforce_completeness=True,
            )
            if win is None:
                st = reason or "heavy_gaps"
                statuses[cidx] = st
                if st.startswith("incomplete:"):
                    for mk in st.split(":", 1)[1].split(","):
                        if mk:
                            missing_kinds_set.add(mk)
                continue

            # Causal 24h rise gate (Sec 1) — check_v4_rise_test takes 3 args!
            rise_ok, rise_reason = check_v4_rise_test(store, cidx, bar_idx)
            if not rise_ok:
                if rise_reason.startswith("incomplete:"):
                    statuses[cidx] = rise_reason
                    missing_kinds_set.add(rise_reason.split(":", 1)[1])
                else:
                    statuses[cidx] = "rise_gate_failed"
                continue
            rise_gate_syms.append(sym)

            if sk_invalid:
                statuses[cidx] = "unclear_no_thresh"
                continue

            q_hs = bool(win.has_spot)
            t50 = snap.t50_spot if q_hs else snap.t50_nospot
            if t50 is None or not math.isfinite(t50) or t50 <= 0.0:
                statuses[cidx] = "unclear_no_thresh"
                continue

            q_m = compute_kind_norms_289_numba(
                win.features, KIND_PATH_MAT, KIND_PATH_LEN
            )
            q_f6 = compute_final6_mean_numba(win.features)

            top_i, top_d = scan_buy_pool_top3_v6_numba(
                win.features,
                q_m,
                q_f6,
                q_hs,
                cidx,
                snap.pt_raw,
                snap.pt_m,
                snap.pt_f6,
                snap.pt_has_spot,
                snap.pt_coins,
                snap.buy_pool_indices,
                store.n_coins,
                KIND_PATH_MAT,
                KIND_PATH_LEN,
                KIND_FINAL_MAT,
                KIND_FINAL_LEN,
            )

            valid_top = [
                (int(top_i[r]), float(top_d[r]))
                for r in range(3)
                if int(top_i[r]) >= 0 and math.isfinite(float(top_d[r]))
            ]
            if len(valid_top) < 3:
                statuses[cidx] = "no_buy"
                continue

            top3_refs = [
                self._make_ref(snap, pidx, rank=r + 1, dist=dv)
                for r, (pidx, dv) in enumerate(valid_top)
            ]
            r1_idx, d1 = valid_top[0]
            all3_complete = all(
                int(snap.pt_cls[pidx]) == V4_CLS_GOOD for pidx, _ in valid_top
            )
            rank1_rising = int(snap.pt_kinds[r1_idx]) == V4_PT_GOOD_RISING
            closeness = d1 / t50

            n_kinds = V6_N_KINDS_ALL if q_hs else V6_N_KINDS_NO_SPOT
            d_exact, worst_k = buy_pair_dist_v6_numba(
                win.features,
                q_m,
                q_f6,
                snap.pt_raw[r1_idx],
                snap.pt_m[r1_idx],
                snap.pt_f6[r1_idx],
                n_kinds,
                KIND_PATH_MAT,
                KIND_PATH_LEN,
                KIND_FINAL_MAT,
                KIND_FINAL_LEN,
                np.float32(1e30),
                kd_buf,
            )
            worst_kind_name = (
                V6_KIND_NAMES[int(worst_k)]
                if 0 <= int(worst_k) < V6_N_KINDS_ALL
                else None
            )

            if all3_complete and rank1_rising and d1 <= t50:
                statuses[cidx] = "buy"
                entry_kd_map = {
                    V6_KIND_NAMES[k]: (
                        round(float(kd_buf[k]), 4)
                        if (k < n_kinds and math.isfinite(float(kd_buf[k])))
                        else None
                    )
                    for k in range(V6_N_KINDS_ALL)
                }
                k_comps = build_kind_comparisons(
                    win.features,
                    snap.pt_raw[r1_idx],
                    has_spot=q_hs,
                    entry_kd=kd_buf,
                )
                story = compute_pick_story_facts(win.features, has_spot=q_hs)
                path_p = build_overlaid_price_path(
                    win.features, snap.pt_raw[r1_idx], now_index=V4_WINDOW_BARS - 1
                )
                r1_ref = top3_refs[0]
                pick = BuyPickResult(
                    symbol=sym,
                    coin_idx=cidx,
                    has_spot=q_hs,
                    scan_rank=0,  # filled after sorting all picks in scan
                    matched_cycle_id=r1_ref.cycle_id,
                    matched_symbol=r1_ref.symbol,
                    matched_point_at=r1_ref.point_at,
                    matched_stage=r1_ref.stage,
                    matched_point_idx=r1_idx,
                    matched_report_group=r1_ref.report_group,
                    entry_dist=round(float(d_exact), 5),
                    entry_t50=round(float(t50), 5),
                    closeness=round(float(closeness), 5),
                    entry_worst_kind=worst_kind_name,
                    entry_kind_dists=entry_kd_map,
                    kind_comparisons=k_comps,
                    top3_matches=top3_refs,
                    story_facts=story,
                    matched_ref_meta=self._make_ref_meta(snap, r1_idx),
                    missing=detect_window_missing_tags(win),
                    path=path_p,
                )
                raw_picks.append((closeness, sym, pick))
            else:
                statuses[cidx] = "no_buy"
                if not all3_complete:
                    miss_txt = "前3最像含未涨成"
                elif not rank1_rising:
                    miss_txt = f"最像阶段为{top3_refs[0].stage}"
                else:
                    miss_txt = f"{worst_kind_name or '距离'}超线 ({closeness:.2f})"
                near_cands.append(
                    (
                        closeness,
                        NearMissResult(
                            symbol=sym,
                            closeness=round(float(closeness), 4),
                            missing=miss_txt,
                            worst_kind=worst_kind_name,
                            matched_cycle=top3_refs[0],
                            top3_matches=top3_refs,
                        ),
                    )
                )

        # Rank EVERY pick in the scan deterministically by closeness (R4)
        raw_picks.sort(key=lambda x: (x[0], x[1]))
        ranked_picks: list[BuyPickResult] = []
        for rank_idx, (_, _, p) in enumerate(raw_picks, 1):
            ranked_picks.append(
                BuyPickResult(
                    symbol=p.symbol,
                    coin_idx=p.coin_idx,
                    has_spot=p.has_spot,
                    scan_rank=rank_idx,
                    matched_cycle_id=p.matched_cycle_id,
                    matched_symbol=p.matched_symbol,
                    matched_point_at=p.matched_point_at,
                    matched_stage=p.matched_stage,
                    matched_point_idx=p.matched_point_idx,
                    matched_report_group=p.matched_report_group,
                    entry_dist=p.entry_dist,
                    entry_t50=p.entry_t50,
                    closeness=p.closeness,
                    entry_worst_kind=p.entry_worst_kind,
                    entry_kind_dists=p.entry_kind_dists,
                    kind_comparisons=p.kind_comparisons,
                    top3_matches=p.top3_matches,
                    story_facts=p.story_facts,
                    matched_ref_meta=p.matched_ref_meta,
                    missing=p.missing,
                    path=p.path,
                )
            )

        near_cands.sort(key=lambda x: (x[0], x[1].symbol))
        near_misses = [nm for _, nm in near_cands[:5]] if not ranked_picks else []

        return ScanBarResult(
            picks=ranked_picks,
            statuses=statuses,
            near_misses=near_misses,
            rise_gate_passed=len(rise_gate_syms),
            rise_gate_symbols=rise_gate_syms,
            missing_kinds=sorted(missing_kinds_set),
        )

    def _eval_candidate_post(
        self,
        store: MarketStore,
        snap: V6LibrarySnapshot,
        q_full: np.ndarray,
        q_m_frozen: np.ndarray,
        q_anc: np.ndarray,
        h: int,
        pt_idx: int,
        n_kinds: int,
    ) -> tuple[float, int, int, np.ndarray, np.ndarray, np.ndarray] | None:
        """Evaluate one candidate across 3 speed ratios; returns best L*."""
        it = snap.items[pt_idx]
        pc = self._get_post_cache(store)
        max_l = max(6, round(1.33 * h) + 2)
        r_full, r_mask = pc.get_full_ledger(
            pt_idx,
            it,
            snap.pt_raw[pt_idx],
            snap.pt_mask[pt_idx],
            snap.pt_bases[pt_idx],
            max_post_bars=max_l,
            version_epoch=snap.version_epoch,
        )
        r_avail = r_full.shape[0] - V4_WINDOW_BARS
        cands = candidate_ls_for_hold(h, r_avail)
        if not cands:
            return None

        r_anc = _last_valid_pre_anchor_numba(r_full, V4_WINDOW_BARS - 1)
        best_dw = float("inf")
        best_wk = -1
        best_l = -1
        best_dp = np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32)
        best_wkd = np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32)
        dp_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
        wkd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

        for lv in cands:
            if check_q_post_completeness(r_mask[V4_WINDOW_BARS : V4_WINDOW_BARS + lv]):
                continue
            dw_f, wk_i = eval_whole_and_post_at_l_numba(
                q_full,
                q_m_frozen,
                q_anc,
                r_full,
                snap.pt_m[pt_idx],
                r_anc,
                h,
                lv,
                snap.s_c,
                n_kinds,
                KIND_PATH_MAT,
                KIND_PATH_LEN,
                KIND_FINAL_MAT,
                KIND_FINAL_LEN,
                KIND_POST_MAT,
                KIND_POST_LEN,
                _REANCHOR_CH_ARR,
                dp_buf,
                wkd_buf,
            )
            dw = float(dw_f)
            if math.isfinite(dw) and dw < best_dw:
                best_dw = dw
                best_wk = int(wk_i)
                best_l = lv
                best_dp[:] = dp_buf
                best_wkd[:] = wkd_buf

        if best_l < 1 or not math.isfinite(best_dw):
            return None
        return best_dw, best_wk, best_l, best_dp, best_wkd, r_full

    def _eval_rebuilt_ref_post(
        self,
        store: MarketStore,
        snap: V6LibrarySnapshot,
        ref_meta: Mapping[str, Any],
        q_full: np.ndarray,
        q_m_frozen: np.ndarray,
        q_anc: np.ndarray,
        h: int,
        n_kinds: int,
    ) -> tuple[
        str,
        V4PointItem | None,
        tuple[float, int, int, np.ndarray, np.ndarray, np.ndarray] | None,
    ]:
        """Rebuild a dropped library reference from `store` using persisted meta.

        Returns ``(status, rebuilt_item, eval_tuple)`` where status is:
          - ``"ok"``: reference rebuilt and evaluated cleanly
          - ``"no_valid_l"``: reference rebuilt cleanly, but continuation ended
          - ``"missing"``: reference could not be rebuilt from store (NEVER sell!)
        """
        sym = str(ref_meta.get("symbol") or "")
        pt_ep = ref_meta.get("point_epoch")
        pe_ep = ref_meta.get("post_end_epoch")
        if not sym or pt_ep is None or pe_ep is None:
            return "missing", None, None
        rc = store.sym_to_idx.get(sym)
        if rc is None:
            return "missing", None, None
        pt_ep_i = int(pt_ep)
        pe_ep_i = int(pe_ep)
        pt_bar = store.time_to_idx(pt_ep_i)
        pe_bar = store.time_to_idx(pe_ep_i)
        if pt_bar < V4_WINDOW_BARS - 1 or pt_bar >= store.n_bars:
            return "missing", None, None
        known_at = int(ref_meta.get("known_at") or snap.version_epoch)
        dec_cap = min(known_at, snap.version_epoch)
        r_win, _ = extract_window_289_checked(
            store,
            rc,
            pt_bar,
            decision_time=dec_cap,
            allow_zero_spot_fallback=True,
            enforce_completeness=False,
        )
        if r_win is None:
            return "missing", None, None

        r_m_frozen = compute_kind_norms_289_numba(
            r_win.features, KIND_PATH_MAT, KIND_PATH_LEN
        )
        max_l = max(6, round(1.33 * h) + 2)
        avail_end = min(pe_bar, pt_bar + max_l, store.n_bars - 1)
        if avail_end > pt_bar:
            post_raw, post_mask = extract_post_segment(
                store, rc, pt_bar + 1, avail_end, r_win.base, decision_time=dec_cap
            )
            r_full = np.concatenate([r_win.features, post_raw], axis=0)
            r_mask = np.concatenate([r_win.valid_mask, post_mask], axis=0)
        else:
            r_full = r_win.features
            r_mask = r_win.valid_mask

        rebuilt_it = V4PointItem(
            point_id=-1,
            ledger_id=int(ref_meta.get("cycle_id") or 0),
            cls=V4_CLS_GOOD,
            point_kind=V4_PT_GOOD_RISING,
            symbol=sym,
            coin_idx=rc,
            point_bar=pt_bar,
            point_epoch=pt_ep_i,
            post_end_bar=pe_bar,
            post_end_epoch=pe_ep_i,
            known_at=known_at,
            cycle_id=(
                int(ref_meta["cycle_id"])
                if ref_meta.get("cycle_id") is not None
                else None
            ),
            top_zone_start=(
                int(ref_meta["top_zone_start"])
                if ref_meta.get("top_zone_start") is not None
                else None
            ),
            peak_epoch=(
                int(ref_meta["peak_epoch"])
                if ref_meta.get("peak_epoch") is not None
                else None
            ),
            tag="rebuilt",
        )
        r_avail = r_full.shape[0] - V4_WINDOW_BARS
        cands = candidate_ls_for_hold(h, r_avail)
        if not cands:
            return "no_valid_l", rebuilt_it, None

        r_anc = _last_valid_pre_anchor_numba(r_full, V4_WINDOW_BARS - 1)
        best_dw = float("inf")
        best_wk = -1
        best_l = -1
        best_dp = np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32)
        best_wkd = np.full(V6_N_KINDS_ALL, np.nan, dtype=np.float32)
        dp_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)
        wkd_buf = np.empty(V6_N_KINDS_ALL, dtype=np.float32)

        for lv in cands:
            if check_q_post_completeness(r_mask[V4_WINDOW_BARS : V4_WINDOW_BARS + lv]):
                continue
            dw_f, wk_i = eval_whole_and_post_at_l_numba(
                q_full,
                q_m_frozen,
                q_anc,
                r_full,
                r_m_frozen,
                r_anc,
                h,
                lv,
                snap.s_c,
                n_kinds,
                KIND_PATH_MAT,
                KIND_PATH_LEN,
                KIND_FINAL_MAT,
                KIND_FINAL_LEN,
                KIND_POST_MAT,
                KIND_POST_LEN,
                _REANCHOR_CH_ARR,
                dp_buf,
                wkd_buf,
            )
            dw = float(dw_f)
            if math.isfinite(dw) and dw < best_dw:
                best_dw = dw
                best_wk = int(wk_i)
                best_l = lv
                best_dp[:] = dp_buf
                best_wkd[:] = wkd_buf

        if best_l < 1 or not math.isfinite(best_dw):
            return "no_valid_l", rebuilt_it, None
        return "ok", rebuilt_it, (best_dw, best_wk, best_l, best_dp, best_wkd, r_full)

    def _compute_b_raw(
        self, d_post: np.ndarray, m_k: np.ndarray, n_kinds: int
    ) -> tuple[float | None, str | None, dict[str, float | None], dict[str, Any]]:
        """R10 #2: B_raw(H) = max_{k valid}(d_post_k(H) / max(m_k(H), 0.05))."""
        b_raw: float | None = None
        b_kind: str | None = None
        ratios: dict[str, float | None] = {}
        detail: dict[str, Any] = {}
        floor_mk = float(_MK_FLOOR)  # 0.05 per R10 #2
        for k in range(V6_N_KINDS_ALL):
            name = V6_KIND_NAMES[k]
            if k >= n_kinds:
                ratios[name] = None
                continue
            dv = float(d_post[k])
            mv = float(m_k[k])
            if math.isfinite(dv) and math.isfinite(mv):
                denom = mv if mv > floor_mk else floor_mk
                rat = dv / denom
                ratios[name] = round(rat, 4)
                detail[name] = {
                    "d_post": round(dv, 5),
                    "m_k": round(mv, 5),
                    "ratio": round(rat, 4),
                }
                if b_raw is None or rat > b_raw:
                    b_raw = rat
                    b_kind = name
            else:
                ratios[name] = None
        return b_raw, b_kind, ratios, detail

    def check_open_pick(
        self,
        store: MarketStore,
        snapshot: LibrarySnapshotHandle,
        pos: OpenPickState,
        bar_idx: int,
        decision_time: int,
    ) -> OpenPickCheckResult:
        """Evaluate one holding pick at `bar_idx` (Steps 1-3 + R1, R2, R3, R9)."""
        assert isinstance(snapshot, V6LibrarySnapshot)
        snap = snapshot
        cidx = pos.coin_idx
        eb_idx = store.time_to_idx(pos.entry_bar_epoch)
        h = bar_idx - eb_idx

        def _hold_missing(action_str: str) -> OpenPickCheckResult:
            # Review 1 #3: NEVER advance prev_eval_bar_epoch on a missing/skipped bar
            return OpenPickCheckResult(
                action=action_str,
                exit_reason=None,
                current_cycle_id=pos.current_cycle_id,
                current_symbol=pos.current_symbol,
                current_point_at=pos.current_point_at,
                current_point_idx=pos.current_point_idx,
                current_report_group=pos.current_report_group,
                matched_phase=pos.current_stage,
                d_whole=None,
                t75_h=None,
                t50_h=None,
                w_eff=None,
                w_raw=None,
                c_whole=None,
                worst_whole_kind=None,
                b_value=None,
                b_raw=pos.prev_b_raw,
                c_line=None,
                b_breach_kind=None,
                post_kind_dists={},
                kind_comparisons=[],
                post_breach_kinds=[],
                story_facts={},
                eval_bar_epoch=pos.prev_eval_bar_epoch,
                matched_ref_meta=pos.matched_ref_meta,
            )

        # Missing bar NEVER sells (Sec 4 & R9 #4)
        if h < 1 or store.get_bar_present(cidx, bar_idx) == 0:
            return _hold_missing("missing_bar_alert")

        parsed = _deserialize_base_params(pos.frozen_base)
        if parsed is None:
            # Fallback rebuild from store without dropping open pick
            fb = self.freeze_entry_base(
                store,
                cidx,
                eb_idx,
                pos.entry_bar_epoch + DECISION_DELAY_SEC,
                enforce_completeness=False,
            )
            if fb is None:
                return _hold_missing("incomplete_post:frozen_base")
            pos.frozen_base = fb
            parsed = _deserialize_base_params(fb)
            if parsed is None:
                return _hold_missing("incomplete_post:frozen_base")
        base_params, q_m_frozen = parsed

        # Extract 289-bar entry window using frozen base & post segment [eb+1..bar_idx]
        w0, _ = extract_window_289_checked(
            store,
            cidx,
            eb_idx,
            decision_time=pos.entry_bar_epoch + DECISION_DELAY_SEC,
            allow_zero_spot_fallback=True,
            enforce_completeness=False,
        )
        if w0 is None:
            return _hold_missing("incomplete_post:base_window")
        q_post_raw, q_post_mask = extract_post_segment(
            store,
            cidx,
            eb_idx + 1,
            bar_idx,
            base_params,
            decision_time=decision_time,
        )
        # Missing post core kinds NEVER sell (Sec 4 & R9 #4)
        bad_post_kinds = check_q_post_completeness(q_post_mask)
        if bad_post_kinds:
            kind_str = ",".join(bad_post_kinds)
            log.error(
                "v6_incomplete_post_hold",
                pick_id=pos.pick_id,
                symbol=pos.symbol,
                bar_idx=bar_idx,
                missing_kinds=kind_str,
            )
            return _hold_missing(f"incomplete_post:{kind_str}")

        q_full = np.concatenate([w0.features, q_post_raw], axis=0)
        q_anc = _last_valid_pre_anchor_numba(q_full, V4_WINDOW_BARS - 1)
        q_hs = bool(pos.has_spot)
        n_kinds = V6_N_KINDS_ALL if q_hs else V6_N_KINDS_NO_SPOT
        curves = snap.spot_curves if q_hs else snap.nospot_curves
        t50_h, t75_h, m_k_h, b50_h = curves.lookup(h)
        c_line = curves.c_line
        c_whole = curves.c_whole

        # Compute story facts (1h & since-entry — NEVER a gate/exit, R9 #1)
        story = compute_check_story_facts(
            q_full, entry_idx=V4_WINDOW_BARS - 1, has_spot=q_hs
        )

        # Resolve matched point inside snapshot by exact point_epoch (Review 1 #1)
        cur_idx = self._resolve_point_idx(snap, pos)
        cur_it: V4PointItem | None = (
            snap.items[cur_idx] if cur_idx is not None else None
        )
        cur_rg: str | None = (
            snap.report_groups[cur_idx]
            if (cur_idx is not None and cur_idx < len(snap.report_groups))
            else pos.current_report_group
        )
        cur_ref_meta = (
            self._make_ref_meta(snap, cur_idx)
            if cur_idx is not None
            else pos.matched_ref_meta
        )
        if cur_ref_meta is not None:
            pos.matched_ref_meta = cur_ref_meta

        # --- Step 1: Evaluate current matched cycle ---
        if cur_idx is not None:
            cur_eval = self._eval_candidate_post(
                store, snap, q_full, q_m_frozen, q_anc, h, cur_idx, n_kinds
            )
        elif pos.matched_ref_meta is not None:
            # Review 1 #2: rebuild dropped ref from store; if that fails -> hold!
            reb_status, reb_it, reb_eval = self._eval_rebuilt_ref_post(
                store, snap, pos.matched_ref_meta, q_full, q_m_frozen, q_anc, h, n_kinds
            )
            if reb_status == "missing":
                log.error(
                    "v6_matched_cycle_missing",
                    pick_id=pos.pick_id,
                    symbol=pos.symbol,
                    bar_idx=bar_idx,
                    matched_symbol=pos.current_symbol,
                    matched_point_at=pos.current_point_at,
                )
                return _hold_missing("matched_cycle_missing")
            cur_it = reb_it
            cur_eval = reb_eval
        else:
            # Review 1 #2: matched point missing and no meta -> NEVER sell!
            log.error(
                "v6_matched_cycle_missing",
                pick_id=pos.pick_id,
                symbol=pos.symbol,
                bar_idx=bar_idx,
                matched_symbol=pos.current_symbol,
                matched_point_at=pos.current_point_at,
            )
            return _hold_missing("matched_cycle_missing")

        bar_epoch = int(store.idx_to_time(bar_idx))
        # Review 1 #3: 2-bar min requires strictly adjacent 5m bars (bar_idx - 1)
        is_adjacent = (
            pos.prev_eval_bar_epoch is not None
            and store.time_to_idx(pos.prev_eval_bar_epoch) == bar_idx - 1
        )

        broken = False
        breach_kinds: list[str] = []
        dw_cur: float | None = None
        wk_cur_name: str | None = None
        b_raw_cur: float | None = None
        b_eff_cur: float | None = None
        w_raw_cur: float | None = None
        w_eff_cur: float | None = None
        b_kind_cur: str | None = None
        post_detail: dict[str, Any] = {}
        k_comps: list[KindComparison] = []
        path_p: dict[str, Any] | None = None
        phase_str = pos.current_stage

        if cur_eval is None or cur_it is None:
            # Real "no valid L" of an available reference (continuation ended)
            broken = True
            breach_kinds.append("no_valid_continuation")
        else:
            dw_cur, wk_i, best_l, d_post, wkd, r_full = cur_eval
            wk_cur_name = V6_KIND_NAMES[wk_i] if 0 <= wk_i < V6_N_KINDS_ALL else None
            phase_code = cur_it.phase_at_post_len(best_l)
            phase_str = STAGE_BY_PHASE.get(phase_code, "rising")

            b_raw_cur, b_kind_cur, b_ratios, post_detail = self._compute_b_raw(
                d_post, m_k_h, n_kinds
            )
            k_comps = build_kind_comparisons(
                q_full[-V4_WINDOW_BARS:],
                r_full[: V4_WINDOW_BARS + best_l][-V4_WINDOW_BARS:],
                has_spot=q_hs,
                entry_kd=wkd,
                post_kd=d_post,
                b_ratios=b_ratios,
            )
            path_p = build_overlaid_price_path(
                q_full, r_full, now_index=q_full.shape[0] - 1
            )

            # Top / falling on current cycle -> immediate sell_top_fall (NO switch!)
            if phase_code in (V4_PHASE_TOP, V4_PHASE_FALLING):
                return OpenPickCheckResult(
                    action="sell_top_fall",
                    exit_reason="sell_top_fall",
                    current_cycle_id=cur_it.cycle_id,
                    current_symbol=cur_it.symbol,
                    current_point_at=datetime.fromtimestamp(
                        cur_it.point_epoch, tz=UTC
                    ).isoformat(),
                    current_point_idx=cur_idx,
                    current_report_group=cur_rg,
                    matched_phase=phase_str,
                    d_whole=round(dw_cur, 5),
                    t75_h=round(t75_h, 5) if t75_h is not None else None,
                    t50_h=round(t50_h, 5) if t50_h is not None else None,
                    w_eff=None,
                    w_raw=round(dw_cur / t50_h, 4) if (t50_h and t50_h > 0) else None,
                    c_whole=round(c_whole, 4) if c_whole is not None else None,
                    worst_whole_kind=wk_cur_name,
                    b_value=None,
                    b_raw=round(b_raw_cur, 4) if b_raw_cur is not None else None,
                    c_line=round(c_line, 4) if c_line is not None else None,
                    b_breach_kind=b_kind_cur,
                    post_kind_dists=post_detail,
                    kind_comparisons=k_comps,
                    post_breach_kinds=[],
                    story_facts=story,
                    eval_bar_epoch=bar_epoch,
                    matched_ref_meta=cur_ref_meta,
                    path=path_p,
                )

            # R11: break on B_raw(H) > c at H >= 2 (no 2-bar min on B since R11
            # drops the single worst post bar); W_eff keeps 2-bar adjacent min!
            if t50_h is not None and t50_h > 0.0:
                w_raw_cur = dw_cur / t50_h
                if h >= 2 and is_adjacent and pos.prev_w_raw is not None:
                    w_eff_cur = min(w_raw_cur, pos.prev_w_raw)

            if b_raw_cur is not None and h >= 2:
                b_eff_cur = b_raw_cur

            if b_eff_cur is not None and c_line is not None and b_eff_cur > c_line:
                broken = True
                if b_kind_cur:
                    breach_kinds.append(b_kind_cur)
                else:
                    breach_kinds.append("B_raw")
            if w_eff_cur is not None and c_whole is not None and w_eff_cur > c_whole:
                broken = True
                if wk_cur_name and wk_cur_name not in breach_kinds:
                    breach_kinds.append(f"whole:{wk_cur_name}")

        if not broken:
            # Review 1 #4: missing exit line (c/c_whole/T50) must NEVER be silent!
            missing_lines: list[str] = []
            if c_line is None:
                missing_lines.append("c_line")
            if c_whole is None:
                missing_lines.append("c_whole")
            if t50_h is None or t50_h <= 0.0:
                missing_lines.append("t50_h")

            pos.prev_b_raw = b_raw_cur
            pos.prev_w_raw = w_raw_cur
            pos.prev_eval_bar_epoch = bar_epoch

            hold_action = "hold"
            hold_breach: list[str] = []
            if missing_lines:
                hold_action = "line_missing"
                hold_breach = [f"line_missing:{ml}" for ml in missing_lines]
                log.error(
                    "v6_exit_line_missing",
                    pick_id=pos.pick_id,
                    symbol=pos.symbol,
                    bar_idx=bar_idx,
                    missing_lines=missing_lines,
                )

            return OpenPickCheckResult(
                action=hold_action,
                exit_reason=None,
                current_cycle_id=pos.current_cycle_id,
                current_symbol=pos.current_symbol,
                current_point_at=pos.current_point_at,
                current_point_idx=cur_idx,
                current_report_group=cur_rg,
                matched_phase=phase_str,
                d_whole=round(dw_cur, 5) if dw_cur is not None else None,
                t75_h=round(t75_h, 5) if t75_h is not None else None,
                t50_h=round(t50_h, 5) if t50_h is not None else None,
                w_eff=round(w_eff_cur, 4) if w_eff_cur is not None else None,
                w_raw=round(w_raw_cur, 4) if w_raw_cur is not None else None,
                c_whole=round(c_whole, 4) if c_whole is not None else None,
                worst_whole_kind=wk_cur_name,
                b_value=round(b_eff_cur, 4) if b_eff_cur is not None else None,
                b_raw=round(b_raw_cur, 4) if b_raw_cur is not None else None,
                c_line=round(c_line, 4) if c_line is not None else None,
                b_breach_kind=b_kind_cur,
                post_kind_dists=post_detail,
                kind_comparisons=k_comps,
                post_breach_kinds=hold_breach,
                story_facts=story,
                eval_bar_epoch=bar_epoch,
                matched_ref_meta=cur_ref_meta,
                path=path_p,
            )

        # --- Step 2: Switch to another good cycle (max V6_MAX_SWITCHES=1, R3/R9) ---
        banned_cycles = set(pos.left_cycle_ids)
        if pos.current_cycle_id is not None:
            banned_cycles.add(int(pos.current_cycle_id))

        if (
            pos.switch_count < V6_MAX_SWITCHES
            and t50_h is not None
            and c_line is not None
        ):
            b_switch_cap = (
                min(1.5 * b50_h, c_line)
                if (b50_h is not None and math.isfinite(b50_h))
                else c_line
            )
            best_sw: tuple[Any, ...] | None = None
            for cand_idx in snap.good_rising_indices.tolist():
                if int(snap.pt_coins[cand_idx]) == cidx:
                    continue
                if q_hs and snap.pt_has_spot[cand_idx] == 0:
                    continue
                cit = snap.items[cand_idx]
                if cit.cycle_id is not None and int(cit.cycle_id) in banned_cycles:
                    continue
                ev_c = self._eval_candidate_post(
                    store, snap, q_full, q_m_frozen, q_anc, h, cand_idx, n_kinds
                )
                if ev_c is None:
                    continue
                dw_c, wk_c, l_c, dp_c, wkd_c, rf_c = ev_c
                if dw_c > t50_h:
                    continue
                br_c, bk_c, brat_c, pdet_c = self._compute_b_raw(dp_c, m_k_h, n_kinds)
                if br_c is None or br_c > b_switch_cap:
                    continue
                if best_sw is None or dw_c < best_sw[0]:
                    best_sw = (
                        dw_c,
                        cand_idx,
                        wk_c,
                        l_c,
                        dp_c,
                        wkd_c,
                        rf_c,
                        br_c,
                        bk_c,
                        brat_c,
                        pdet_c,
                    )

            if best_sw is not None:
                (
                    dw_s,
                    s_idx,
                    wk_s,
                    l_s,
                    dp_s,
                    wkd_s,
                    rf_s,
                    br_s,
                    bk_s,
                    brat_s,
                    pdet_s,
                ) = best_sw
                sit = snap.items[s_idx]
                s_phase = sit.phase_at_post_len(l_s)
                s_phase_str = STAGE_BY_PHASE.get(s_phase, "rising")
                s_pt_iso = datetime.fromtimestamp(sit.point_epoch, tz=UTC).isoformat()
                s_rg = snap.report_groups[s_idx]
                s_ref_meta = self._make_ref_meta(snap, s_idx)
                sw_ev = SwitchEvent(
                    bar_time=datetime.fromtimestamp(
                        store.idx_to_time(bar_idx), tz=UTC
                    ).isoformat(),
                    hold_minutes=h * 5,
                    from_cycle_id=pos.current_cycle_id,
                    from_symbol=pos.current_symbol,
                    to_cycle_id=sit.cycle_id,
                    to_symbol=sit.symbol,
                    to_point_at=s_pt_iso,
                    to_report_group=s_rg,
                    d_whole=round(dw_s, 5),
                    t50_h=round(t50_h, 5),
                    b_raw=round(br_s, 4),
                    c_line=round(c_line, 4),
                    breach_kind=breach_kinds[0] if breach_kinds else b_kind_cur,
                    to_ref_meta=s_ref_meta,
                )
                s_comps = build_kind_comparisons(
                    q_full[-V4_WINDOW_BARS:],
                    rf_s[: V4_WINDOW_BARS + l_s][-V4_WINDOW_BARS:],
                    has_spot=q_hs,
                    entry_kd=wkd_s,
                    post_kd=dp_s,
                    b_ratios=brat_s,
                )
                s_path = build_overlaid_price_path(
                    q_full, rf_s, now_index=q_full.shape[0] - 1
                )
                if pos.current_cycle_id is not None:
                    pos.left_cycle_ids.append(int(pos.current_cycle_id))
                pos.current_cycle_id = sit.cycle_id
                pos.current_symbol = sit.symbol
                pos.current_point_at = s_pt_iso
                pos.current_point_idx = s_idx
                pos.current_stage = s_phase_str
                pos.current_report_group = s_rg
                pos.matched_ref_meta = s_ref_meta
                pos.switch_count += 1
                pos.switch_history.append(sw_ev.to_dict())
                # Reset 2-bar trackers to the NEW cycle on this bar (R10 #3, Rev 1)
                pos.prev_b_raw = br_s
                pos.prev_w_raw = dw_s / t50_h if t50_h > 0 else None
                pos.prev_eval_bar_epoch = bar_epoch

                if s_phase in (V4_PHASE_TOP, V4_PHASE_FALLING):
                    return OpenPickCheckResult(
                        action="sell_top_fall",
                        exit_reason="sell_top_fall",
                        current_cycle_id=sit.cycle_id,
                        current_symbol=sit.symbol,
                        current_point_at=s_pt_iso,
                        current_point_idx=s_idx,
                        current_report_group=s_rg,
                        matched_phase=s_phase_str,
                        d_whole=round(dw_s, 5),
                        t75_h=round(t75_h, 5) if t75_h is not None else None,
                        t50_h=round(t50_h, 5),
                        w_eff=None,
                        w_raw=round(dw_s / t50_h, 4),
                        c_whole=round(c_whole, 4) if c_whole is not None else None,
                        worst_whole_kind=(
                        V6_KIND_NAMES[wk_s] if 0 <= wk_s < V6_N_KINDS_ALL else None
                    ),
                        b_value=None,
                        b_raw=round(br_s, 4),
                        c_line=round(c_line, 4),
                        b_breach_kind=bk_s,
                        post_kind_dists=pdet_s,
                        kind_comparisons=s_comps,
                        post_breach_kinds=breach_kinds,
                        story_facts=story,
                        eval_bar_epoch=bar_epoch,
                        matched_ref_meta=s_ref_meta,
                        switched_to=sw_ev,
                        path=s_path,
                    )

                return OpenPickCheckResult(
                    action="switch",
                    exit_reason=None,
                    current_cycle_id=sit.cycle_id,
                    current_symbol=sit.symbol,
                    current_point_at=s_pt_iso,
                    current_point_idx=s_idx,
                    current_report_group=s_rg,
                    matched_phase=s_phase_str,
                    d_whole=round(dw_s, 5),
                    t75_h=round(t75_h, 5) if t75_h is not None else None,
                    t50_h=round(t50_h, 5),
                    w_eff=None,
                    w_raw=round(dw_s / t50_h, 4),
                    c_whole=round(c_whole, 4) if c_whole is not None else None,
                    worst_whole_kind=(
                        V6_KIND_NAMES[wk_s] if 0 <= wk_s < V6_N_KINDS_ALL else None
                    ),
                    b_value=None,
                    b_raw=round(br_s, 4),
                    c_line=round(c_line, 4),
                    b_breach_kind=bk_s,
                    post_kind_dists=pdet_s,
                    kind_comparisons=s_comps,
                    post_breach_kinds=breach_kinds,
                    story_facts=story,
                    eval_bar_epoch=bar_epoch,
                    matched_ref_meta=s_ref_meta,
                    switched_to=sw_ev,
                    path=s_path,
                )

        # --- Step 3: Compare bad points (failed + never_moved) by D_whole <= T75(H) ---
        exit_reason = "exit_unlike_all"
        best_bad_dw = float("inf")
        best_bad_cls = -1
        if t75_h is not None and math.isfinite(t75_h):
            for bad_idx in snap.bad_indices.tolist():
                if int(snap.pt_coins[bad_idx]) == cidx:
                    continue
                if q_hs and snap.pt_has_spot[bad_idx] == 0:
                    continue
                ev_b = self._eval_candidate_post(
                    store, snap, q_full, q_m_frozen, q_anc, h, bad_idx, n_kinds
                )
                if ev_b is None:
                    continue
                dw_b = ev_b[0]
                if dw_b <= t75_h and dw_b < best_bad_dw:
                    best_bad_dw = dw_b
                    best_bad_cls = int(snap.pt_cls[bad_idx])
            if best_bad_cls == V4_CLS_FAILED:
                exit_reason = "wrong_buy_failed"
            elif best_bad_cls == V4_CLS_NEVER_MOVED:
                exit_reason = "wrong_buy_never_moved"

        return OpenPickCheckResult(
            action=exit_reason,
            exit_reason=exit_reason,
            current_cycle_id=pos.current_cycle_id,
            current_symbol=pos.current_symbol,
            current_point_at=pos.current_point_at,
            current_point_idx=cur_idx,
            current_report_group=cur_rg,
            matched_phase=phase_str,
            d_whole=round(dw_cur, 5) if dw_cur is not None else None,
            t75_h=round(t75_h, 5) if t75_h is not None else None,
            t50_h=round(t50_h, 5) if t50_h is not None else None,
            w_eff=round(w_eff_cur, 4) if w_eff_cur is not None else None,
            w_raw=round(w_raw_cur, 4) if w_raw_cur is not None else None,
            c_whole=round(c_whole, 4) if c_whole is not None else None,
            worst_whole_kind=wk_cur_name,
            b_value=round(b_eff_cur, 4) if b_eff_cur is not None else None,
            b_raw=round(b_raw_cur, 4) if b_raw_cur is not None else None,
            c_line=round(c_line, 4) if c_line is not None else None,
            b_breach_kind=b_kind_cur,
            post_kind_dists=post_detail,
            kind_comparisons=k_comps,
            post_breach_kinds=breach_kinds,
            story_facts=story,
            eval_bar_epoch=bar_epoch,
            matched_ref_meta=cur_ref_meta,
            path=path_p,
        )

    def _resolve_point_idx(
        self, snap: V6LibrarySnapshot, pos: OpenPickState
    ) -> int | None:
        """Resolve exact matched point by (cycle_id, symbol, exact point_epoch) ONLY.

        Review 1 #1: NEVER falls back to another point or nearest point of a cycle.
        """
        target_ep: int | None = None
        if pos.matched_ref_meta and pos.matched_ref_meta.get("point_epoch") is not None:
            target_ep = int(pos.matched_ref_meta["point_epoch"])
        elif pos.current_point_at:
            try:
                target_ep = int(
                    datetime.fromisoformat(pos.current_point_at).timestamp()
                )
            except ValueError:
                target_ep = None
        if target_ep is None:
            return None

        if (
            pos.current_point_idx is not None
            and 0 <= pos.current_point_idx < len(snap.items)
        ):
            it = snap.items[pos.current_point_idx]
            if (
                it.cycle_id == pos.current_cycle_id
                and (pos.current_symbol is None or it.symbol == pos.current_symbol)
                and int(it.point_epoch) == target_ep
            ):
                return pos.current_point_idx

        for i, it in enumerate(snap.items):
            if (
                it.cycle_id == pos.current_cycle_id
                and (pos.current_symbol is None or it.symbol == pos.current_symbol)
                and int(it.point_epoch) == target_ep
            ):
                return i
        return None

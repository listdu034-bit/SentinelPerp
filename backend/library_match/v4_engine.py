"""Matching v4 Section 4 buy check, Section 5 held-ledger step order, & 4-proc pool.

Buy check (Section 4):
  - 289-bar window with unified weights (bars 0..239 weight 1, bars 240..288 weight 4,
    denominator 436), warping shift 12 (1h).
  - Nearest 3 distinct coins across ALL comparison points (excluding own coin):
    Rank 1 is ``good_rising``, at least 2 of the 3 are ``good_rising``, and
    ``dist[0] <= T75(0)``. Follow Rank 1 after entry.

Held ledger (Section 5, fixed step order):
  - Step 0: check ``q_post`` for severe outage (> 10% AND > 1 bar on price, oi,
    trades, funding, basis); unpublished newest ratios NEVER stop a judgement.
  - Step 1: compare whole ledger against current ``(cycle, point)`` ONLY.
    If ``gap <= T75(H)``: rising -> hold; top/falling -> sell.
  - Step 2: if ``gap > T75(H)`` or current out of continuation, search all OTHER
    good cycles' ``good_rising`` points (excluding own coin and every cycle already
    left in this pick). If best ``<= T50(H)``: switch to it, record the switch,
    and hold/sell by its phase.
  - Step 3: if all other good cycles ``> T50(H)``, search ALL bad comparison points
    (failed + never_moved, excluding own coin). If best ``<= T75(H)``: sell
    ``like_failed`` or ``like_never_moved``; else sell ``unlike_all``.
"""

from __future__ import annotations

import gc
import math
import multiprocessing as mp
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    V4_BASE_DENOM,
    V4_PHASE_NAMES,
    V4_PHASE_RISING,
    V4_PHASE_TOP,
    V4_PT_FAILED,
    V4_PT_GOOD_RISING,
)
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    N_FEATURES_ALL,
    N_FEATURES_NO_SPOT,
    V4_WINDOW_BARS,
    TransformedWindow,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_289_checked,
)
from backend.library_match.v4_dist import (
    best_ledger_gap_bucketed_v4_numba,
    best_ledger_gap_v4_numba,
    build_v4_bucket_envs_numba,
    eval_v4_buy_top3_brute_numba,
    eval_v4_buy_top3_fast_numba,
    screen_pre_lb_v4_numba,
)
from backend.library_match.v4_library import V4LibrarySnapshot, V4PostCache
from backend.library_match.v4_refs import V4PointItem, check_v4_rise_test

log = structlog.get_logger(__name__)


@dataclass
class V4TopMatch:
    point_idx: int
    cycle_id: int | None
    ledger_group_id: int
    point_kind: int
    symbol: str
    point_epoch: int
    dist: float
    tag: str = ""


@dataclass
class V4BuySignal:
    bar_idx: int
    epoch: int
    decision_time: int
    version_bj: str
    symbol: str
    coin_idx: int
    has_spot: bool
    dist: float
    thresh: float
    rank_score: float
    primary: V4TopMatch
    top3: list[V4TopMatch]


@dataclass
class V4SwitchRecord:
    bar_idx: int
    hold_bars: int
    from_cycle_id: int
    from_point_idx: int
    to_cycle_id: int
    to_point_idx: int
    gap: float
    t50: float


@dataclass
class V4ActivePosition:
    """State of one held v4 ledger following a single matched (cycle, point)."""

    pick_id: int | None
    coin_idx: int
    symbol: str
    decision_bar: int
    entry_fill_bar: int
    entry_price: float
    entry_version: str
    base_24h: TransformedWindow
    current_point_idx: int
    current_cycle_id: int
    left_cycle_ids: set[int] = field(default_factory=set)
    switches: list[V4SwitchRecord] = field(default_factory=list)


@dataclass
class V4HoldDecision:
    exit_reason: str | None  # None=hold or top/falling/like_failed/like_nm/unlike_all
    action: str  # hold / hold_switched / sell_* / incomplete_post:*
    hold_bars: int
    step_used: int  # 0=outage, 1=current, 2=switch_good, 3=bad/unlike
    gap: float | None
    t75: float | None
    t50: float | None
    matched_point_idx: int | None = None
    matched_cycle_id: int | None = None
    matched_l: int | None = None
    matched_phase: str | None = None
    switched_from_cycle_id: int | None = None
    dtw_count: int = 0


def _make_top_match(items: Sequence[V4PointItem], r: int, d: float) -> V4TopMatch:
    it = items[r]
    return V4TopMatch(
        point_idx=r,
        cycle_id=it.cycle_id,
        ledger_group_id=it.ledger_group_id,
        point_kind=it.point_kind,
        symbol=it.symbol,
        point_epoch=it.point_epoch,
        dist=float(d),
        tag=it.tag,
    )


def evaluate_v4_buy(
    store: MarketStore,
    snapshot: V4LibrarySnapshot,
    coin_idx: int,
    bar_idx: int,
    decision_time: int | None = None,
    *,
    use_fast: bool = True,
    full_top3: bool = False,
    skip_rise_test: bool = False,
) -> tuple[V4BuySignal | None, str, list[V4TopMatch], int]:
    """Evaluate Section 4 buy rules (with causal 24h rise test & d_rel)."""
    if bar_idx < 0 or bar_idx >= store.n_bars:
        return None, "missing_bar", [], 0
    if store.get_bar_present(coin_idx, bar_idx) == 0:
        return None, "missing_bar", [], 0
    if bar_idx < V4_WINDOW_BARS - 1:
        return None, "no_history", [], 0

    if not skip_rise_test:
        ok_rise, rise_reason = check_v4_rise_test(store, coin_idx, bar_idx)
        if not ok_rise:
            return None, rise_reason, [], 0

    if decision_time is None:
        decision_time = store.idx_to_time(bar_idx) + 595

    win, reason = extract_window_289_checked(
        store,
        coin_idx,
        bar_idx,
        decision_time=decision_time,
        allow_zero_spot_fallback=False,
    )
    if win is None:
        return None, reason, [], 0

    return evaluate_v4_buy_window(
        snapshot,
        win,
        coin_idx=coin_idx,
        symbol=store.symbols[coin_idx],
        bar_idx=bar_idx,
        bar_epoch=store.idx_to_time(bar_idx),
        decision_time=decision_time,
        n_coins=store.n_coins,
        use_fast=use_fast,
        full_top3=full_top3,
    )


def evaluate_v4_buy_window(
    snapshot: V4LibrarySnapshot,
    win: TransformedWindow,
    *,
    coin_idx: int,
    symbol: str,
    bar_idx: int,
    bar_epoch: int,
    decision_time: int,
    n_coins: int,
    use_fast: bool = True,
    full_top3: bool = False,
    thresh_override: float | None = None,
) -> tuple[V4BuySignal | None, str, list[V4TopMatch], int]:
    """Evaluate Section 4 buy rules on an already-transformed 289-bar window."""
    thresh = (
        thresh_override
        if thresh_override is not None
        else snapshot.thresholds.t75_h0(win.has_spot)
    )
    if thresh is None or not math.isfinite(thresh):
        return None, "unclear_no_thresh", [], 0

    if use_fast:
        qual, top_r, top_d, top_k, _, _, _, dtw_cnt = eval_v4_buy_top3_fast_numba(
            win.features,
            win.valid_mask,
            win.has_spot,
            coin_idx,
            snapshot.pt_raw,
            snapshot.pt_mask,
            snapshot.pt_has_spot,
            snapshot.pt_coins,
            snapshot.pt_kinds,
            snapshot.pt_norm6,
            snapshot.pt_norm7,
            snapshot.good_rising_indices,
            snapshot.other_indices,
            np.float32(thresh),
            n_coins,
            full_top3,
        )
    else:
        top_r, top_d, top_k, _, _, _, dtw_cnt = eval_v4_buy_top3_brute_numba(
            win.features,
            win.valid_mask,
            win.has_spot,
            coin_idx,
            snapshot.pt_raw,
            snapshot.pt_mask,
            snapshot.pt_has_spot,
            snapshot.pt_coins,
            snapshot.pt_kinds,
            snapshot.pt_norm6,
            snapshot.pt_norm7,
            snapshot.buy_indices,
            n_coins,
        )
        qual = (
            len(top_r) == 3
            and int(top_k[0]) == V4_PT_GOOD_RISING
            and float(top_d[0]) <= thresh
            and int(np.sum(top_k == V4_PT_GOOD_RISING)) >= 2
        )

    top3 = [
        _make_top_match(snapshot.items, int(r), float(d))
        for r, d in zip(top_r.tolist(), top_d.tolist())
    ]
    if not qual:
        return None, "no_buy", top3, int(dtw_cnt)

    primary = top3[0]
    ev = V4BuySignal(
        bar_idx=bar_idx,
        epoch=bar_epoch,
        decision_time=decision_time,
        version_bj=snapshot.version_bj,
        symbol=symbol,
        coin_idx=coin_idx,
        has_spot=win.has_spot,
        dist=primary.dist,
        thresh=float(thresh),
        rank_score=primary.dist / float(thresh),
        primary=primary,
        top3=top3,
    )
    return ev, "buy", top3, int(dtw_cnt)


def _search_best_in_candidates(
    snapshot: V4LibrarySnapshot,
    post_cache: V4PostCache,
    q_raw: np.ndarray,
    q_mask: np.ndarray,
    q_has_spot: bool,
    own_coin: int,
    cand_indices: np.ndarray,
    excluded_mask: np.ndarray,
    cap_gap: float,
    *,
    use_fast: bool = True,
) -> tuple[int, float, int, int]:
    """Find best matching continuation among ``cand_indices`` within ``cap_gap``.

    Uses lossless pre-window LB_Keogh screening when ``use_fast=True`` so post
    continuations are ONLY loaded from disk for survivors whose pre-LB <= cap.
    Returns ``(best_pt_idx, best_gap, best_l, dtw_cnt)``.
    """
    hold = q_raw.shape[0] - V4_WINDOW_BARS
    lo_req = max(1, (hold + 1) // 2)
    hi_max = max(6, 2 * hold)
    denom = float(V4_BASE_DENOM + 4 * hold)

    if use_fast:
        surv_idx, surv_lb = screen_pre_lb_v4_numba(
            q_raw,
            q_mask,
            q_has_spot,
            own_coin,
            cand_indices,
            snapshot.pt_raw,
            snapshot.pt_mask,
            snapshot.pt_has_spot,
            snapshot.pt_coins,
            snapshot.pt_avail_post,
            excluded_mask,
            np.float32(cap_gap),
        )
    else:
        surv_list = [
            int(r)
            for r in cand_indices.tolist()
            if int(snapshot.pt_coins[r]) != own_coin
            and excluded_mask[r] == 0
            and int(snapshot.pt_avail_post[r]) >= lo_req
        ]
        surv_idx = np.array(surv_list, dtype=np.int32)
        surv_lb = np.zeros(surv_idx.shape[0], dtype=np.float32)

    best_r = -1
    best_d = float("inf")
    best_l = -1
    dtw_cnt = 0

    envs6 = (
        build_v4_bucket_envs_numba(q_raw, q_mask, N_FEATURES_NO_SPOT)
        if use_fast
        else None
    )
    envs7 = (
        build_v4_bucket_envs_numba(q_raw, q_mask, N_FEATURES_ALL)
        if (use_fast and q_has_spot)
        else envs6
    )

    for k in range(surv_idx.shape[0]):
        eff_cap = min(best_d, cap_gap) if use_fast else float("inf")
        if use_fast and math.isfinite(eff_cap):
            cap_c = (eff_cap * (1.0 + 1e-5) + 1e-5) ** 2 * denom
            if float(surv_lb[k]) > cap_c:
                break

        r = int(surv_idx[k])
        it = snapshot.items[r]
        ng = 7 if (q_has_spot and int(snapshot.pt_has_spot[r]) != 0) else 6
        r_full_raw, r_full_mask = post_cache.get_full_ledger(
            r,
            it,
            snapshot.pt_raw[r],
            snapshot.pt_mask[r],
            snapshot.pt_bases[r],
            max_post_bars=hi_max,
            version_epoch=snapshot.version_epoch,
        )
        cap_f32 = np.float32(eff_cap) if math.isfinite(eff_cap) else np.float32(1e30)
        if use_fast and envs6 is not None and envs7 is not None:
            b_lo, b_hi, b_len, u_a, l_a, ev_a, wm_a = envs7 if ng == 7 else envs6
            d_f32, seg_l = best_ledger_gap_bucketed_v4_numba(
                q_raw,
                q_mask,
                r_full_raw,
                r_full_mask,
                ng,
                b_lo,
                b_hi,
                b_len,
                u_a,
                l_a,
                ev_a,
                wm_a,
                cap_f32,
            )
        else:
            d_f32, seg_l = best_ledger_gap_v4_numba(
                q_raw, q_mask, r_full_raw, r_full_mask, ng, cap_f32
            )
        dtw_cnt += 1
        d = float(d_f32)
        if seg_l >= 1 and math.isfinite(d):
            if d < best_d or (d == best_d and (best_r < 0 or r < best_r)):
                best_d = d
                best_r = r
                best_l = int(seg_l)

    return best_r, best_d, best_l, dtw_cnt


def evaluate_v4_open_position(
    store: MarketStore,
    snapshot: V4LibrarySnapshot,
    post_cache: V4PostCache,
    pos: V4ActivePosition,
    bar_idx: int,
    decision_time: int,
    *,
    use_fast: bool = True,
) -> V4HoldDecision:
    """Execute Section 5 step order for one held v4 ledger at ``bar_idx``."""
    hold_bars = bar_idx - pos.entry_fill_bar
    if bar_idx < 0 or bar_idx >= store.n_bars:
        return V4HoldDecision(
            None, "missing_bar_alert", max(0, hold_bars), 0, None, None, None
        )
    if store.get_bar_present(pos.coin_idx, bar_idx) == 0:
        return V4HoldDecision(
            None, "missing_bar_alert", max(0, hold_bars), 0, None, None, None
        )
    if hold_bars < 1:
        return V4HoldDecision(None, "just_filled", 0, 0, None, None, None)

    q_post_raw, q_post_mask = extract_post_segment(
        store,
        pos.coin_idx,
        pos.entry_fill_bar + 1,
        bar_idx,
        pos.base_24h.base,
        decision_time=decision_time,
    )

    # Step 4 / outage gate on q_post: ratios NEVER block judgement (incl. H = 1, 2, 3)
    bad_post = check_q_post_completeness(q_post_mask)
    if bad_post:
        action = "incomplete_post:" + ",".join(bad_post)
        log.error(
            "library_match_v4_incomplete_post",
            symbol=pos.symbol,
            pick_id=pos.pick_id,
            bar_idx=bar_idx,
            hold_bars=hold_bars,
            action=action,
        )
        return V4HoldDecision(None, action, hold_bars, 0, None, None, None)

    q_full_raw = np.concatenate([pos.base_24h.features, q_post_raw], axis=0)
    q_full_mask = np.concatenate([pos.base_24h.valid_mask, q_post_mask], axis=0)
    q_has_spot = pos.base_24h.has_spot
    t75, t50 = snapshot.thresholds.lookup(hold_bars, q_has_spot)
    if t75 is None or t50 is None:
        log.error(
            "library_match_v4_missing_threshold",
            symbol=pos.symbol,
            hold_bars=hold_bars,
            has_spot=q_has_spot,
        )
        return V4HoldDecision(
            None, "incomplete_post:no_thresh", hold_bars, 0, None, None, None
        )

    hi_max = max(6, 2 * hold_bars)
    total_dtw = 0

    # --- Step 1: compare ONLY against the current (cycle, point) ---
    cur_idx = pos.current_point_idx
    if 0 <= cur_idx < len(snapshot.items):
        cur_it = snapshot.items[cur_idx]
        ng_cur = 7 if (q_has_spot and int(snapshot.pt_has_spot[cur_idx]) != 0) else 6
        r_cur_raw, r_cur_mask = post_cache.get_full_ledger(
            cur_idx,
            cur_it,
            snapshot.pt_raw[cur_idx],
            snapshot.pt_mask[cur_idx],
            snapshot.pt_bases[cur_idx],
            max_post_bars=hi_max,
            version_epoch=snapshot.version_epoch,
        )
        d_cur_f32, l_cur = best_ledger_gap_v4_numba(
            q_full_raw,
            q_full_mask,
            r_cur_raw,
            r_cur_mask,
            ng_cur,
            np.float32(t75) if use_fast else np.float32(1e30),
        )
        total_dtw += 1
        d_cur = float(d_cur_f32)
        if l_cur >= 1 and math.isfinite(d_cur) and d_cur <= t75:
            phase = cur_it.phase_at_post_len(l_cur)
            p_name = V4_PHASE_NAMES[phase]
            if phase == V4_PHASE_RISING:
                return V4HoldDecision(
                    exit_reason=None,
                    action="hold",
                    hold_bars=hold_bars,
                    step_used=1,
                    gap=d_cur,
                    t75=t75,
                    t50=t50,
                    matched_point_idx=cur_idx,
                    matched_cycle_id=pos.current_cycle_id,
                    matched_l=int(l_cur),
                    matched_phase=p_name,
                    dtw_count=total_dtw,
                )
            reason = "top" if phase == V4_PHASE_TOP else "falling"
            return V4HoldDecision(
                exit_reason=reason,
                action=f"sell_{reason}",
                hold_bars=hold_bars,
                step_used=1,
                gap=d_cur,
                t75=t75,
                t50=t50,
                matched_point_idx=cur_idx,
                matched_cycle_id=pos.current_cycle_id,
                matched_l=int(l_cur),
                matched_phase=p_name,
                dtw_count=total_dtw,
            )

    # --- Step 2: search other good cycles' good_rising points against T50(H) ---
    n_pts = len(snapshot.items)
    excluded_good = np.zeros(n_pts, dtype=np.uint8)
    banned_cycles = pos.left_cycle_ids | {pos.current_cycle_id}
    for cid in banned_cycles:
        excluded_good[snapshot.pt_cycle_ids == cid] = 1

    best_g_idx, best_g_d, best_g_l, dtw_g = _search_best_in_candidates(
        snapshot,
        post_cache,
        q_full_raw,
        q_full_mask,
        q_has_spot,
        pos.coin_idx,
        snapshot.good_rising_indices,
        excluded_good,
        t50,
        use_fast=use_fast,
    )
    total_dtw += dtw_g
    if best_g_idx >= 0 and math.isfinite(best_g_d) and best_g_d <= t50:
        old_cid = pos.current_cycle_id
        old_pidx = pos.current_point_idx
        new_it = snapshot.items[best_g_idx]
        new_cid = new_it.ledger_group_id
        pos.left_cycle_ids.add(old_cid)
        pos.current_point_idx = best_g_idx
        pos.current_cycle_id = new_cid
        pos.switches.append(
            V4SwitchRecord(
                bar_idx=bar_idx,
                hold_bars=hold_bars,
                from_cycle_id=old_cid,
                from_point_idx=old_pidx,
                to_cycle_id=new_cid,
                to_point_idx=best_g_idx,
                gap=best_g_d,
                t50=t50,
            )
        )
        phase = new_it.phase_at_post_len(best_g_l)
        p_name = V4_PHASE_NAMES[phase]
        if phase == V4_PHASE_RISING:
            return V4HoldDecision(
                exit_reason=None,
                action="hold_switched",
                hold_bars=hold_bars,
                step_used=2,
                gap=best_g_d,
                t75=t75,
                t50=t50,
                matched_point_idx=best_g_idx,
                matched_cycle_id=new_cid,
                matched_l=best_g_l,
                matched_phase=p_name,
                switched_from_cycle_id=old_cid,
                dtw_count=total_dtw,
            )
        reason = "top" if phase == V4_PHASE_TOP else "falling"
        return V4HoldDecision(
            exit_reason=reason,
            action=f"sell_{reason}",
            hold_bars=hold_bars,
            step_used=2,
            gap=best_g_d,
            t75=t75,
            t50=t50,
            matched_point_idx=best_g_idx,
            matched_cycle_id=new_cid,
            matched_l=best_g_l,
            matched_phase=p_name,
            switched_from_cycle_id=old_cid,
            dtw_count=total_dtw,
        )

    # --- Step 3: all other good cycles > T50(H) -> check ALL bad points vs T75(H) ---
    zero_excl = np.zeros(n_pts, dtype=np.uint8)
    best_b_idx, best_b_d, best_b_l, dtw_b = _search_best_in_candidates(
        snapshot,
        post_cache,
        q_full_raw,
        q_full_mask,
        q_has_spot,
        pos.coin_idx,
        snapshot.bad_indices,
        zero_excl,
        t75,
        use_fast=use_fast,
    )
    total_dtw += dtw_b
    if best_b_idx >= 0 and math.isfinite(best_b_d) and best_b_d <= t75:
        b_it = snapshot.items[best_b_idx]
        reason = (
            "like_failed" if b_it.point_kind == V4_PT_FAILED else "like_never_moved"
        )
        return V4HoldDecision(
            exit_reason=reason,
            action=f"sell_{reason}",
            hold_bars=hold_bars,
            step_used=3,
            gap=best_b_d,
            t75=t75,
            t50=t50,
            matched_point_idx=best_b_idx,
            matched_cycle_id=b_it.ledger_group_id,
            matched_l=best_b_l,
            matched_phase="bad",
            dtw_count=total_dtw,
        )

    return V4HoldDecision(
        exit_reason="unlike_all",
        action="sell_unlike_all",
        hold_bars=hold_bars,
        step_used=3,
        gap=best_b_d if math.isfinite(best_b_d) else None,
        t75=t75,
        t50=t50,
        matched_point_idx=best_b_idx if best_b_idx >= 0 else None,
        matched_cycle_id=(
            snapshot.items[best_b_idx].ledger_group_id if best_b_idx >= 0 else None
        ),
        matched_l=best_b_l if best_b_l >= 1 else None,
        matched_phase=None,
        dtw_count=total_dtw,
    )


# --- Zero-copy forked 4-process scan pool for v4 ---

_V4_FORK_STORE: MarketStore | None = None
_V4_FORK_SNAP: V4LibrarySnapshot | None = None


def _v4_worker_scan_chunk(
    args: tuple[list[int], int, int],
) -> tuple[list[V4BuySignal], dict[int, str], int]:
    coin_ids, bar_idx, decision_time = args
    assert _V4_FORK_STORE is not None and _V4_FORK_SNAP is not None
    buys: list[V4BuySignal] = []
    statuses: dict[int, str] = {}
    total_dtw = 0
    for c in coin_ids:
        ev, st, _, dtw_cnt = evaluate_v4_buy(
            _V4_FORK_STORE,
            _V4_FORK_SNAP,
            c,
            bar_idx,
            decision_time=decision_time,
            use_fast=True,
            full_top3=False,
        )
        statuses[c] = st
        total_dtw += dtw_cnt
        if ev is not None:
            buys.append(ev)
    return buys, statuses, total_dtw


class V4ForkScanPool:
    """Zero-copy forked worker pool (<= 4 processes) sharing read-only mmap arrays."""

    def __init__(self, n_procs: int = 4):
        self.n_procs = max(1, min(4, int(n_procs)))
        self._pool: Any = None
        self._bound_gen: int = -1
        self._bound_ver: str = ""

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool.join()
            self._pool = None
        self._bound_gen = -1
        self._bound_ver = ""

    def _ensure_pool(self, store: MarketStore, snapshot: V4LibrarySnapshot) -> None:
        global _V4_FORK_STORE, _V4_FORK_SNAP
        if (
            self._pool is not None
            and self._bound_gen == store.generation
            and self._bound_ver == snapshot.version_bj
        ):
            return
        self.close()
        _V4_FORK_STORE = store
        _V4_FORK_SNAP = snapshot
        gc.collect()
        ctx = mp.get_context("fork")
        self._pool = ctx.Pool(processes=self.n_procs)
        self._bound_gen = store.generation
        self._bound_ver = snapshot.version_bj

    def scan_bar(
        self,
        store: MarketStore,
        snapshot: V4LibrarySnapshot,
        coin_ids: Sequence[int],
        bar_idx: int,
        decision_time: int,
    ) -> tuple[list[V4BuySignal], dict[int, str], int]:
        c_list = list(coin_ids)
        if not c_list:
            return [], {}, 0
        if self.n_procs == 1 or len(c_list) < 8:
            buys: list[V4BuySignal] = []
            statuses: dict[int, str] = {}
            total_dtw = 0
            for c in c_list:
                ev, st, _, dtw_cnt = evaluate_v4_buy(
                    store,
                    snapshot,
                    c,
                    bar_idx,
                    decision_time=decision_time,
                    use_fast=True,
                    full_top3=False,
                )
                statuses[c] = st
                total_dtw += dtw_cnt
                if ev is not None:
                    buys.append(ev)
            buys.sort(key=lambda e: (e.rank_score, e.symbol))
            return buys, statuses, total_dtw

        self._ensure_pool(store, snapshot)
        chunks: list[list[int]] = [[] for _ in range(self.n_procs)]
        for i, c in enumerate(c_list):
            chunks[i % self.n_procs].append(c)
        work = [(ch, bar_idx, decision_time) for ch in chunks if ch]
        buys = []
        statuses = {}
        total_dtw = 0
        for b_part, s_part, d_part in self._pool.map(_v4_worker_scan_chunk, work):
            buys.extend(b_part)
            statuses.update(s_part)
            total_dtw += d_part
        buys.sort(key=lambda e: (e.rank_score, e.symbol))
        return buys, statuses, total_dtw

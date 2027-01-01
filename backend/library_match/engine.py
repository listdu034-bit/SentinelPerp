"""Section 5 buy evaluation, Section 6 hold/exit checks, UI payloads, and 4-proc pool.

Uses ONLY the audited exact functions from ``transform.py`` and ``dist.py`` (no
coarse filter, no second version of any formula).
"""

from __future__ import annotations

import gc
import math
import multiprocessing as mp
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    CLASS_NAMES,
    CLS_CONTINUE_RISE,
    CLS_FAILED_PUMP,
    DECISION_DELAY_SEC,
    PIP_CLASS_MAP,
    UTC,
)
from backend.library_match.dist import (
    _eval_unpruned_top9_numba,
    best_post_continuation_numba,
    eval_exact_top9_full_numba,
    eval_pruned_buy_full_numba,
    pair_distance_48h_numba,
    preweight_g7,
)
from backend.library_match.library import LibrarySnapshot, TransformCache
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    WINDOW_BARS,
    TransformedWindow,
    check_q_post_completeness,
    extract_post_segment,
    extract_window_577_checked,
)

log = structlog.get_logger(__name__)

# Map internal audited exit reasons to bn.live_picks.exit_reason DB literals
EXIT_REASON_DB_MAP: dict[str, str] = {
    "wrong_buy": "wrong_buy",
    "sell_top_fall": "sell_top_fall",
    "split_exit": "split",
    "fallback_sell": "extended",
}


def map_exit_reason_to_db(reason: str) -> str:
    if reason in EXIT_REASON_DB_MAP:
        return EXIT_REASON_DB_MAP[reason]
    if reason.startswith("fallback_sell"):
        return "extended"
    return "split"


@dataclass
class MatchRecord:
    ref_id: int
    cls: int
    cls_name: str
    symbol: str
    ref_epoch: int
    dist: float
    cycle_id: int | None = None
    tag: str = ""
    post_label: str | None = None
    post_L: int | None = None


@dataclass
class BuySignalEvent:
    bar_idx: int
    epoch: int
    decision_time: int
    version_bj: str
    symbol: str
    coin_idx: int
    has_spot: bool
    median_dist: float
    thresh: float
    rank_score: float
    matches: list[MatchRecord]
    missing_groups: list[str] = field(default_factory=list)


@dataclass
class ExitSignalEvent:
    bar_idx: int
    epoch: int
    decision_time: int
    version_bj: str
    symbol: str
    coin_idx: int
    reason: str
    hold_bars: int
    n_comparable: int
    matches: list[MatchRecord]


@dataclass
class NearMissRecord:
    symbol: str
    n_rise: int
    closeness: float | None
    missing: str
    counts: dict[str, int]
    neighbours: list[dict[str, Any]]


@dataclass
class ActivePosition:
    pick_id: int | None
    coin_idx: int
    symbol: str
    decision_bar: int
    entry_fill_bar: int
    entry_price: float
    entry_version: str
    base_48h: TransformedWindow
    base_w7: np.ndarray
    entry_matches: list[MatchRecord] = field(default_factory=list)
    # Keyed by stable (cls, symbol, epoch), never transient ref_id
    dist_48h_cache: dict[tuple[int, str, int], float] = field(default_factory=dict)


def _trailing_missing_count(valid_mask: np.ndarray, bit: int) -> int:
    """Count how many newest consecutive bars at the end of the window lack ``bit``."""
    cnt = 0
    bit_mask = np.uint32(1 << bit)
    for k in range(valid_mask.shape[0] - 1, -1, -1):
        if (valid_mask[k] & bit_mask) == 0:
            cnt += 1
        else:
            break
    return cnt


def _missing_groups_for_window(win: TransformedWindow) -> list[str]:
    """Summarize missing data at decision time (Review 1 #7).

    Reports missing spot, missing basis on latest bar, and for each of the
    three ratios how many of the newest bars lacked it at decision cutoff.
    """
    missing: list[str] = []
    if not win.has_spot:
        missing.append("spot")
    for name, bit in (
        ("account_ls", 17),
        ("top_account_ls", 18),
        ("top_position_ls", 19),
    ):
        n_miss = _trailing_missing_count(win.valid_mask, bit)
        if n_miss > 0:
            missing.append(f"{name}:{n_miss}bars")
    last_m = int(win.valid_mask[-1])
    if (last_m & (((1 << 4) - 1) << 13)) == 0:
        missing.append("basis")
    return missing


def build_counts_payload(matches: Sequence[MatchRecord]) -> dict[str, int]:
    """Build UI ``counts`` JSONB dict compatible with ``backend/api/desk_picks.py``."""
    k = len(matches)
    if any(m.post_label is not None for m in matches):
        n_rise = sum(1 for m in matches if m.post_label == "still_rising")
        n_failed = sum(1 for m in matches if m.post_label == "failed_pump")
        n_top_fall = sum(1 for m in matches if m.post_label in ("at_top", "falling"))
        n_normal = max(0, k - n_rise - n_failed - n_top_fall)
    else:
        n_rise = sum(1 for m in matches if m.cls == CLS_CONTINUE_RISE)
        n_failed = sum(1 for m in matches if m.cls == CLS_FAILED_PUMP)
        n_top_fall = sum(1 for m in matches if m.cls in (1, 2))
        n_normal = sum(1 for m in matches if m.cls == 4)
    return {
        "k": k,
        "rise": n_rise,
        "top_fall": n_top_fall,
        "failed": n_failed,
        "normal": n_normal,
    }


def _ref_later_summary(
    store: MarketStore, snapshot: LibrarySnapshot, ref_idx: int
) -> dict[str, Any] | None:
    if ref_idx < 0 or ref_idx >= len(snapshot.items):
        return None
    item = snapshot.items[ref_idx]
    if item.coin_idx < 0 or item.bar_idx < 0 or item.bar_idx >= store.n_bars:
        return None
    p0 = store.get_close(item.coin_idx, item.bar_idx)
    if not (math.isfinite(p0) and p0 > 0):
        return None
    target_ep = item.peak_epoch or item.post_end_epoch
    if target_ep is None:
        return None
    t_idx = min(store.time_to_idx(target_ep), store.n_bars - 1)
    if t_idx <= item.bar_idx:
        return None
    p1 = store.get_close(item.coin_idx, t_idx)
    if not (math.isfinite(p1) and p1 > 0):
        return None
    pct = round(((p1 - p0) / p0) * 100.0, 2)
    hrs = round((t_idx - item.bar_idx) * BAR_SEC / 3600.0, 1)
    return {"change_pct": pct, "hours": hrs}


def build_neighbours_payload(
    matches: Sequence[MatchRecord],
    *,
    store: MarketStore | None = None,
    snapshot: LibrarySnapshot | None = None,
) -> list[dict[str, Any]]:
    """Build UI ``neighbours`` JSONB list sorted by rank (1..9)."""
    ref_lookup: dict[tuple[int, str, int], int] = {}
    if snapshot is not None:
        for i, it in enumerate(snapshot.items):
            ref_lookup[it.stable_key] = i

    out: list[dict[str, Any]] = []
    for idx, m in enumerate(matches[:9]):
        if m.post_label == "still_rising":
            pip_cls = "rise"
        elif m.post_label == "failed_pump":
            pip_cls = "failed"
        elif m.post_label == "at_top":
            pip_cls = "top"
        elif m.post_label == "falling":
            pip_cls = "fall"
        else:
            pip_cls = PIP_CLASS_MAP.get(m.cls, "normal")

        later = None
        if store is not None and snapshot is not None:
            ridx = ref_lookup.get((m.cls, m.symbol, m.ref_epoch))
            if ridx is not None:
                later = _ref_later_summary(store, snapshot, ridx)

        out.append(
            {
                "rank": idx + 1,
                "symbol": m.symbol,
                "cycle_id": m.cycle_id,
                "class": pip_cls,
                "ref_at": datetime.fromtimestamp(m.ref_epoch, tz=UTC).isoformat(),
                "leg": m.tag or m.cls_name,
                "distance": round(float(m.dist), 4),
                "later": later,
            }
        )
    return out


def build_path_payload(
    store: MarketStore,
    snapshot: LibrarySnapshot,
    coin_idx: int,
    bar_idx: int,
    top_match: MatchRecord | None,
    *,
    entry_bar: int | None = None,
    stride: int = 6,
) -> dict[str, Any] | None:
    """Build normalized overlay curve ``{live, best, now_index}`` for DeskPickDetail."""
    anchor_bar = entry_bar if entry_bar is not None else bar_idx
    start_bar = max(0, anchor_bar - (WINDOW_BARS - 1))
    end_bar = min(bar_idx, store.n_bars - 1)
    if end_bar < start_bar:
        return None
    anchor_px = store.get_close(coin_idx, anchor_bar)
    if not (math.isfinite(anchor_px) and anchor_px > 0):
        return None

    live_series = store.get_coin_series("close", coin_idx, start_bar, end_bar + 1)
    live_pts: list[float | None] = []
    now_index = 0
    for b in range(start_bar, end_bar + 1, stride):
        v = float(live_series[b - start_bar])
        live_pts.append(
            round(v / anchor_px, 4) if (math.isfinite(v) and v > 0) else None
        )
        if b <= anchor_bar:
            now_index = len(live_pts) - 1
    if (end_bar - start_bar) % stride != 0:
        v = float(live_series[-1])
        live_pts.append(
            round(v / anchor_px, 4) if (math.isfinite(v) and v > 0) else None
        )

    best_pts: list[float | None] = []
    if top_match is not None:
        ref_item = next(
            (
                it
                for it in snapshot.items
                if it.cls == top_match.cls
                and it.symbol == top_match.symbol
                and it.epoch == top_match.ref_epoch
            ),
            None,
        )
        if (
            ref_item is not None
            and ref_item.coin_idx >= 0
            and 0 <= ref_item.bar_idx < store.n_bars
        ):
            r_anchor_px = store.get_close(ref_item.coin_idx, ref_item.bar_idx)
            if math.isfinite(r_anchor_px) and r_anchor_px > 0:
                r_start = max(0, ref_item.bar_idx - (WINDOW_BARS - 1))
                r_post_bars = max(72, end_bar - anchor_bar)
                r_end = min(store.n_bars - 1, ref_item.bar_idx + r_post_bars)
                ref_series = store.get_coin_series(
                    "close", ref_item.coin_idx, r_start, r_end + 1
                )
                for b in range(r_start, r_end + 1, stride):
                    v = float(ref_series[b - r_start])
                    best_pts.append(
                        round(v / r_anchor_px, 4)
                        if (math.isfinite(v) and v > 0)
                        else None
                    )

    return {"live": live_pts, "best": best_pts, "now_index": now_index}


def evaluate_coin_buy(
    store: MarketStore,
    snapshot: LibrarySnapshot,
    coin_idx: int,
    bar_idx: int,
    decision_time: int | None = None,
    use_pruning: bool = True,
) -> tuple[BuySignalEvent | None, str, int]:
    """Evaluate Section 5 buy rules over the FULL reference library."""
    if bar_idx < 0 or bar_idx >= store.n_bars:
        return None, "missing_bar", 0
    if store.get_bar_present(coin_idx, bar_idx) == 0:
        return None, "missing_bar", 0
    if bar_idx < WINDOW_BARS - 1:
        return None, "no_history", 0

    if snapshot.thresh_spot is None and snapshot.thresh_nospot is None:
        return None, "unclear_no_thresh", 0
    sv = store.get_spot_valid(coin_idx, bar_idx)
    if sv == 0 and snapshot.thresh_nospot is None:
        return None, "unclear_no_thresh", 0
    if (
        sv == 1
        and snapshot.thresh_spot is None
        and math.isfinite(store.get_float("spot_volume_usd", coin_idx, bar_idx))
    ):
        return None, "unclear_no_thresh", 0

    if decision_time is None:
        decision_time = store.idx_to_time(bar_idx) + DECISION_DELAY_SEC
    win, reason = extract_window_577_checked(
        store, coin_idx, bar_idx, decision_time=decision_time
    )
    if win is None:
        return None, reason, 0

    thresh = snapshot.thresh_spot if win.has_spot else snapshot.thresh_nospot
    if thresh is None or not np.isfinite(thresh):
        return None, "unclear_no_thresh", 0

    q_w7 = preweight_g7(win.features)
    if use_pruning:
        qual, top_r, top_d, top_cls, _, dtw_cnt = eval_pruned_buy_full_numba(
            win.features,
            q_w7,
            win.valid_mask,
            win.has_spot,
            coin_idx,
            snapshot.ref_raw,
            snapshot.ref_w7,
            snapshot.ref_mask,
            snapshot.ref_has_spot,
            snapshot.ref_coins,
            snapshot.ref_cls,
            snapshot.rise_indices,
            snapshot.non_rise_indices,
            np.float32(thresh),
            store.n_coins,
        )
    else:
        all_idx = np.flatnonzero(snapshot.ref_coins != coin_idx).astype(np.int32)
        top_r, top_d, top_cls, _ = _eval_unpruned_top9_numba(
            win.features,
            q_w7,
            win.valid_mask,
            win.has_spot,
            all_idx,
            snapshot.ref_raw,
            snapshot.ref_w7,
            snapshot.ref_mask,
            snapshot.ref_has_spot,
            snapshot.ref_coins,
            snapshot.ref_cls,
        )
        dtw_cnt = int(len(all_idx))
        qual = (
            len(top_r) == 9
            and int(top_cls[0]) == CLS_CONTINUE_RISE
            and float(top_d[4]) <= thresh
            and int(np.sum(top_cls == CLS_CONTINUE_RISE)) >= 6
        )

    if not qual:
        return None, "no_buy", int(dtw_cnt)

    matches = [
        MatchRecord(
            ref_id=snapshot.items[int(r)].ref_id,
            cls=int(c),
            cls_name=CLASS_NAMES[int(c)],
            symbol=snapshot.items[int(r)].symbol,
            ref_epoch=snapshot.items[int(r)].epoch,
            dist=float(d),
            cycle_id=snapshot.items[int(r)].cycle_id,
            tag=snapshot.items[int(r)].tag,
        )
        for r, d, c in zip(top_r, top_d, top_cls)
    ]
    med_d = float(top_d[4])
    ev = BuySignalEvent(
        bar_idx=bar_idx,
        epoch=store.idx_to_time(bar_idx),
        decision_time=decision_time,
        version_bj=snapshot.version_bj,
        symbol=store.symbols[coin_idx],
        coin_idx=coin_idx,
        has_spot=win.has_spot,
        median_dist=med_d,
        thresh=float(thresh),
        rank_score=med_d / float(thresh),
        matches=matches,
        missing_groups=_missing_groups_for_window(win),
    )
    return ev, "buy", int(dtw_cnt)


def describe_near_miss(
    top_cls: np.ndarray,
    top_d: np.ndarray,
    thresh: float,
) -> tuple[int, float | None, str]:
    """Return ``(n_rise, closeness, plain_chinese_missing_reason)`` for a near miss."""
    n_rise = int(np.sum(top_cls == CLS_CONTINUE_RISE))
    med_d = float(top_d[4]) if len(top_d) >= 5 else float("inf")
    closeness = (
        round(med_d / thresh, 4)
        if (math.isfinite(med_d) and thresh > 0 and math.isfinite(thresh))
        else None
    )
    reasons: list[str] = []
    if n_rise < 6:
        reasons.append(f"只有 {n_rise} 段接着涨，要 6 段")
    if len(top_cls) == 0 or int(top_cls[0]) != CLS_CONTINUE_RISE:
        reasons.append("最像的不是接着涨")
    if not math.isfinite(med_d) or med_d > thresh:
        reasons.append(f"距离 {med_d:.2f} 超过阈值 {thresh:.2f}")
    return n_rise, closeness, "；".join(reasons) or "未达标"


def compute_near_misses(
    store: MarketStore,
    snapshot: LibrarySnapshot,
    candidate_coins: Sequence[tuple[int, int]],
    bar_idx: int,
    decision_time: int,
    *,
    limit: int = 5,
    max_probe: int = 12,
) -> list[NearMissRecord]:
    """Compute up to ``limit`` exact top-9 near misses from deepest Phase-C coins."""
    ordered = sorted(candidate_coins, key=lambda x: (-x[0], x[1]))[:max_probe]
    scored: list[tuple[int, float, NearMissRecord]] = []
    for _, c in ordered:
        win, _ = extract_window_577_checked(
            store, c, bar_idx, decision_time=decision_time
        )
        if win is None:
            continue
        thresh = snapshot.thresh_spot if win.has_spot else snapshot.thresh_nospot
        if thresh is None or not np.isfinite(thresh) or thresh <= 0:
            continue
        q_w7 = preweight_g7(win.features)
        top_r, top_d, top_cls, _, _ = eval_exact_top9_full_numba(
            win.features,
            q_w7,
            win.valid_mask,
            win.has_spot,
            c,
            snapshot.ref_raw,
            snapshot.ref_w7,
            snapshot.ref_mask,
            snapshot.ref_has_spot,
            snapshot.ref_coins,
            snapshot.ref_cls,
            store.n_coins,
        )
        if len(top_r) < 5:
            continue
        n_rise, closeness, missing = describe_near_miss(top_cls, top_d, float(thresh))
        matches = [
            MatchRecord(
                ref_id=snapshot.items[int(r)].ref_id,
                cls=int(cls_v),
                cls_name=CLASS_NAMES[int(cls_v)],
                symbol=snapshot.items[int(r)].symbol,
                ref_epoch=snapshot.items[int(r)].epoch,
                dist=float(d_v),
                cycle_id=snapshot.items[int(r)].cycle_id,
                tag=snapshot.items[int(r)].tag,
            )
            for r, d_v, cls_v in zip(top_r, top_d, top_cls)
        ]
        rec = NearMissRecord(
            symbol=store.symbols[c],
            n_rise=n_rise,
            closeness=closeness,
            missing=missing,
            counts=build_counts_payload(matches),
            neighbours=build_neighbours_payload(
                matches, store=store, snapshot=snapshot
            ),
        )
        sort_close = closeness if closeness is not None else 999.0
        scored.append((-n_rise, sort_close, rec))
    scored.sort(key=lambda x: (x[0], x[1], x[2].symbol))
    return [r for _, _, r in scored[:limit]]


def evaluate_open_position(
    store: MarketStore,
    snapshot: LibrarySnapshot,
    tcache: TransformCache,
    pos: ActivePosition,
    bar_idx: int,
    decision_time: int,
) -> tuple[ExitSignalEvent | None, str, list[MatchRecord]]:
    """Evaluate Section 6 hold/exit logic for an open position (full library)."""
    if bar_idx < 0 or bar_idx >= store.n_bars:
        return None, "missing_bar_alert", []
    if store.get_bar_present(pos.coin_idx, bar_idx) == 0:
        return None, "missing_bar_alert", []

    hold_bars = bar_idx - pos.entry_fill_bar
    if hold_bars < 1:
        return None, "just_filled", []

    q_post_raw, q_post_mask = extract_post_segment(
        store,
        pos.coin_idx,
        pos.entry_fill_bar + 1,
        bar_idx,
        pos.base_48h.base,
        decision_time=decision_time,
    )
    bad_post = check_q_post_completeness(q_post_mask)
    if bad_post:
        action = "incomplete_post:" + ",".join(bad_post)
        log.error(
            "library_match_incomplete_post",
            symbol=pos.symbol,
            pick_id=pos.pick_id,
            bar_idx=bar_idx,
            hold_bars=hold_bars,
            action=action,
        )
        return None, action, []
    q_post_w7 = preweight_g7(q_post_raw)

    cand_list: list[tuple[float, int]] = []
    min_post_len = (hold_bars + 1) // 2
    max_causal_ep = ((snapshot.version_epoch - DECISION_DELAY_SEC) // BAR_SEC) * BAR_SEC
    for i, item in enumerate(snapshot.items):
        if item.cls not in (CLS_CONTINUE_RISE, CLS_FAILED_PUMP):
            continue
        if item.coin_idx == pos.coin_idx or item.coin_idx < 0:
            continue
        if item.post_end_epoch is None:
            continue
        eff_end_ep = min(item.post_end_epoch, max_causal_ep)
        avail_len = min(store.time_to_idx(eff_end_ep), store.n_bars - 1) - item.bar_idx
        if avail_len < min_post_len:
            continue
        skey = item.stable_key
        d48 = pos.dist_48h_cache.get(skey)
        if d48 is None:
            ng = 7 if (pos.base_48h.has_spot and (snapshot.ref_has_spot[i] != 0)) else 6
            d48 = float(
                pair_distance_48h_numba(
                    pos.base_48h.features,
                    pos.base_w7,
                    pos.base_48h.valid_mask,
                    snapshot.ref_raw[i],
                    snapshot.ref_w7[i],
                    snapshot.ref_mask[i],
                    ng,
                )
            )
            pos.dist_48h_cache[skey] = d48
        cand_list.append((0.5 * d48, i))

    cand_list.sort(key=lambda x: x[0])
    coin_best: dict[int, tuple[float, int, int, str]] = {}
    top9_worst = float("inf")

    for half_d48, i in cand_list:
        if len(coin_best) >= 9 and half_d48 >= top9_worst:
            break
        item = snapshot.items[i]
        prev = coin_best.get(item.coin_idx)
        coin_cap = prev[0] if prev is not None else float("inf")
        eff_cap = min(top9_worst, coin_cap)
        if half_d48 >= eff_cap:
            continue

        post_data = tcache.get_post(
            item, snapshot.ref_bases[i], version_epoch=snapshot.version_epoch
        )
        if post_data is None:
            continue
        r_raw, r_w7, r_mask = post_data
        ng = 7 if (pos.base_48h.has_spot and (snapshot.ref_has_spot[i] != 0)) else 6
        cap_post = (eff_cap - half_d48) * 2.0 if math.isfinite(eff_cap) else 1e30

        d_post, best_len = best_post_continuation_numba(
            q_post_raw,
            q_post_w7,
            q_post_mask,
            r_raw,
            r_w7,
            r_mask,
            ng,
            np.float32(cap_post),
        )
        if best_len < 0 or not math.isfinite(float(d_post)):
            continue
        tot = half_d48 + 0.5 * float(d_post)
        if tot < coin_cap:
            if item.cls == CLS_FAILED_PUMP:
                lbl = "failed_pump"
            else:
                t_reached = item.epoch + best_len * BAR_SEC
                if item.top_zone_start is not None and t_reached < item.top_zone_start:
                    lbl = "still_rising"
                elif item.peak_epoch is not None and t_reached <= item.peak_epoch:
                    lbl = "at_top"
                else:
                    lbl = "falling"
            coin_best[item.coin_idx] = (tot, i, int(best_len), lbl)
            if len(coin_best) >= 9:
                top9_worst = sorted(v[0] for v in coin_best.values())[8]

    ranked = sorted(coin_best.values(), key=lambda x: x[0])[:9]
    k_cnt = len(ranked)
    if k_cnt >= 5:
        matches = [
            MatchRecord(
                ref_id=snapshot.items[i].ref_id,
                cls=snapshot.items[i].cls,
                cls_name=CLASS_NAMES[snapshot.items[i].cls],
                symbol=snapshot.items[i].symbol,
                ref_epoch=snapshot.items[i].epoch,
                dist=float(tot),
                cycle_id=snapshot.items[i].cycle_id,
                tag=snapshot.items[i].tag,
                post_label=lbl,
                post_L=best_len,
            )
            for tot, i, best_len, lbl in ranked
        ]
        n_rise = sum(1 for m in matches if m.post_label == "still_rising")
        if n_rise * 2 > k_cnt:
            return None, "hold", matches
        n_failed = sum(1 for m in matches if m.post_label == "failed_pump")
        n_top_fall = sum(1 for m in matches if m.post_label in ("at_top", "falling"))
        if n_failed > n_top_fall:
            reason = "wrong_buy"
        elif n_top_fall > n_failed:
            reason = "sell_top_fall"
        else:
            reason = "split_exit"
        return (
            ExitSignalEvent(
                bar_idx=bar_idx,
                epoch=store.idx_to_time(bar_idx),
                decision_time=decision_time,
                version_bj=snapshot.version_bj,
                symbol=pos.symbol,
                coin_idx=pos.coin_idx,
                reason=reason,
                hold_bars=hold_bars,
                n_comparable=k_cnt,
                matches=matches,
            ),
            reason,
            matches,
        )

    # Fewer than 5 comparable post-buy references: Section 6 fallback (full library)
    win, w_reason = extract_window_577_checked(
        store, pos.coin_idx, bar_idx, decision_time=decision_time
    )
    if win is None:
        if w_reason in ("heavy_gaps", "missing_bar") or w_reason.startswith(
            "incomplete:"
        ):
            action = f"incomplete_post:fallback_{w_reason}"
            log.error(
                "library_match_incomplete_post_fallback",
                symbol=pos.symbol,
                pick_id=pos.pick_id,
                bar_idx=bar_idx,
                hold_bars=hold_bars,
                reason=w_reason,
                action=action,
            )
            return None, action, []
        return (
            ExitSignalEvent(
                bar_idx=bar_idx,
                epoch=store.idx_to_time(bar_idx),
                decision_time=decision_time,
                version_bj=snapshot.version_bj,
                symbol=pos.symbol,
                coin_idx=pos.coin_idx,
                reason=f"fallback_sell_{w_reason}",
                hold_bars=hold_bars,
                n_comparable=k_cnt,
                matches=[],
            ),
            "fallback_sell",
            [],
        )

    thresh = snapshot.thresh_spot if win.has_spot else snapshot.thresh_nospot
    q_w7 = preweight_g7(win.features)
    top_r, top_d, top_cls, _, _ = eval_exact_top9_full_numba(
        win.features,
        q_w7,
        win.valid_mask,
        win.has_spot,
        pos.coin_idx,
        snapshot.ref_raw,
        snapshot.ref_w7,
        snapshot.ref_mask,
        snapshot.ref_has_spot,
        snapshot.ref_coins,
        snapshot.ref_cls,
        store.n_coins,
    )
    fb_matches = [
        MatchRecord(
            ref_id=snapshot.items[int(r)].ref_id,
            cls=int(c),
            cls_name=CLASS_NAMES[int(c)],
            symbol=snapshot.items[int(r)].symbol,
            ref_epoch=snapshot.items[int(r)].epoch,
            dist=float(d),
            cycle_id=snapshot.items[int(r)].cycle_id,
            tag=snapshot.items[int(r)].tag,
        )
        for r, d, c in zip(top_r, top_d, top_cls)
    ]
    n_rise = int(np.sum(top_cls == CLS_CONTINUE_RISE))
    if (
        len(top_r) == 9
        and thresh is not None
        and float(top_d[4]) <= thresh
        and n_rise >= 5
    ):
        return None, "fallback_hold", fb_matches
    return (
        ExitSignalEvent(
            bar_idx=bar_idx,
            epoch=store.idx_to_time(bar_idx),
            decision_time=decision_time,
            version_bj=snapshot.version_bj,
            symbol=pos.symbol,
            coin_idx=pos.coin_idx,
            reason="fallback_sell",
            hold_bars=hold_bars,
            n_comparable=k_cnt,
            matches=fb_matches,
        ),
        "fallback_sell",
        fb_matches,
    )


# --- Zero-copy forked 4-process scan pool ---

_FORK_STORE: MarketStore | None = None
_FORK_SNAP: LibrarySnapshot | None = None


def _worker_scan_chunk(
    args: tuple[list[int], int, int],
) -> tuple[list[BuySignalEvent], dict[int, str], list[tuple[int, int]], int]:
    coin_ids, bar_idx, decision_time = args
    assert _FORK_STORE is not None and _FORK_SNAP is not None
    buys: list[BuySignalEvent] = []
    statuses: dict[int, str] = {}
    near_cands: list[tuple[int, int]] = []
    total_dtw = 0
    for c in coin_ids:
        ev, st, dtw_cnt = evaluate_coin_buy(
            _FORK_STORE,
            _FORK_SNAP,
            c,
            bar_idx,
            decision_time=decision_time,
            use_pruning=True,
        )
        statuses[c] = st
        total_dtw += dtw_cnt
        if ev is not None:
            buys.append(ev)
        elif st == "no_buy" and dtw_cnt > 0:
            near_cands.append((dtw_cnt, c))
    return buys, statuses, near_cands, total_dtw


class ForkedScanPool:
    """Manages 4 forked workers sharing mmap-backed store + library read-only."""

    def __init__(self, n_procs: int = 4):
        self.n_procs = max(1, min(int(n_procs), 4))
        self._pool: Any = None
        self._fork_tag: tuple[str, int, int, int] | None = None

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool.join()
            self._pool = None
            self._fork_tag = None

    def _ensure_pool(
        self, store: MarketStore, snapshot: LibrarySnapshot, tcache: TransformCache
    ) -> None:
        tag = (snapshot.version_bj, store.n_coins, store.n_bars, store.generation)
        if self._pool is not None and self._fork_tag == tag:
            return
        self.close()
        tcache.clear_windows()
        gc.collect()
        if store.n_coins > 0 and store.n_bars >= WINDOW_BARS:
            evaluate_coin_buy(store, snapshot, 0, store.n_bars - 1, use_pruning=True)
        global _FORK_STORE, _FORK_SNAP
        _FORK_STORE = store
        _FORK_SNAP = snapshot
        if self.n_procs > 1:
            ctx = mp.get_context("fork")
            self._pool = ctx.Pool(processes=self.n_procs)
        self._fork_tag = tag

    def scan_bar(
        self,
        store: MarketStore,
        snapshot: LibrarySnapshot,
        tcache: TransformCache,
        coin_indices: Sequence[int],
        bar_idx: int,
        decision_time: int,
    ) -> tuple[list[BuySignalEvent], dict[int, str], list[tuple[int, int]], int]:
        """Scan ``coin_indices`` at ``bar_idx`` across up to 4 forked workers."""
        if not coin_indices:
            return [], {}, [], 0
        if self.n_procs == 1 or len(coin_indices) < 4:
            buys: list[BuySignalEvent] = []
            statuses: dict[int, str] = {}
            near_cands: list[tuple[int, int]] = []
            total_dtw = 0
            for c in coin_indices:
                ev, st, dtw_cnt = evaluate_coin_buy(
                    store,
                    snapshot,
                    c,
                    bar_idx,
                    decision_time=decision_time,
                    use_pruning=True,
                )
                statuses[c] = st
                total_dtw += dtw_cnt
                if ev is not None:
                    buys.append(ev)
                elif st == "no_buy" and dtw_cnt > 0:
                    near_cands.append((dtw_cnt, c))
            buys.sort(key=lambda e: (e.rank_score, e.symbol))
            return buys, statuses, near_cands, total_dtw

        self._ensure_pool(store, snapshot, tcache)
        chunks: list[list[int]] = [[] for _ in range(self.n_procs)]
        for i, c in enumerate(coin_indices):
            chunks[i % self.n_procs].append(int(c))
        tasks = [(ch, bar_idx, decision_time) for ch in chunks if ch]
        parts = self._pool.map(_worker_scan_chunk, tasks)

        buys = []
        statuses = {}
        near_cands = []
        total_dtw = 0
        for p_buys, p_st, p_near, p_dtw in parts:
            buys.extend(p_buys)
            statuses.update(p_st)
            near_cands.extend(p_near)
            total_dtw += p_dtw
        buys.sort(key=lambda e: (e.rank_score, e.symbol))
        return buys, statuses, near_cands, total_dtw

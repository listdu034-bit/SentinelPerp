"""Read-only API queries, models, and v6 scorecard for live library-match picks."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from math import isfinite
from statistics import median
from typing import Any, Literal

import asyncpg
from fastapi import HTTPException
from pydantic import BaseModel

from backend.config.settings import venue_cache_key

log = logging.getLogger(__name__)

DESK_PICKS_CACHE_KEY = "api:desk:picks:v2"
DESK_PICK_DETAIL_CACHE_PREFIX = "api:desk:picks:detail:v2:"
DESK_PICKS_CACHE_TTL = 10
PICKS_STALE_AFTER_SECONDS = 12 * 60
LATEST_5M_CLOSE_LOOKBACK = timedelta(hours=2)
PICKS_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '2s'"
PICKS_QUERY_TIMEOUT = 2
RECENT_LEFT_LIMIT = 10
NEAR_MISS_LIMIT = 5
NO_STORE_HEADERS = {"Cache-Control": "no-store"}

V7_RULE_VERSION = 7
V6_RULE_VERSION = V7_RULE_VERSION
V6_FEE_PER_ROUND_TRIP_PCT = 0.30
V6_WIN_RATE_TARGET_PCT = 60.0
WRONG_BUY_REASONS = frozenset(
    {
        "back_below",
        "two_weak",
        "wrong_buy",
        "wrong_buy_failed",
        "wrong_buy_never_moved",
        "exit_unlike_all",
    }
)
EXCLUDED_SCORECARD_REASONS = frozenset({"entry_missing", "rule_changed"})


def _error(code: int, message: str) -> HTTPException:
    return HTTPException(code, message, headers=NO_STORE_HEADERS)


VALID_PIP_CLASSES = frozenset({"rise", "failed", "top", "fall", "normal"})

PICKS_TABLES_EXIST_SQL = """
SELECT to_regclass('bn.live_pick_scans') IS NOT NULL
   AND to_regclass('bn.live_picks') IS NOT NULL
   AND to_regclass('bn.live_pick_checks') IS NOT NULL
"""

FEATURES_5M_EXISTS_SQL = "SELECT to_regclass('bn.market_features_5m') IS NOT NULL"
ORDER_SETTINGS_EXISTS_SQL = "SELECT to_regclass('exchange_order_settings') IS NOT NULL"
WATCHES_TABLE_EXISTS_SQL = "SELECT to_regclass('bn.live_pick_watches') IS NOT NULL"

FETCH_WATCHES_SQL = """
SELECT symbol, rule_version, mark_bar, mark_price, watch_low,
       mark_oi, mark_spot_delta, mark_story, dip_seen, dip_bar,
       last_checked_bar, last_state, last_story, last_block_reason,
       last_missing, updated_at
FROM bn.live_pick_watches
WHERE rule_version = 7
ORDER BY mark_bar DESC, symbol ASC
"""

FETCH_BINANCE_MAX_ORDERS_SQL = """
SELECT max_orders
FROM exchange_order_settings
WHERE exchange = 'binance' AND env = 'live'
LIMIT 1
"""

FIRST_V6_SCAN_TIME_SQL = """
SELECT min(bar_time)
FROM bn.live_pick_scans
WHERE rule_version = 7
"""

LATEST_SCAN_SQL = """
SELECT bar_time, decided_at, library_version, code_commit,
       rule_version, coins_scanned, rise_gate_passed,
       skipped, missing_kinds, qualified, near_misses,
       duration_ms, status, error
FROM bn.live_pick_scans
ORDER BY bar_time DESC
LIMIT 1
"""

_PICK_COLUMNS = """
    id, symbol, decision_bar, decided_at, entry_bar, entry_price,
    library_version, code_commit, rule_version, scan_rank,
    median_distance, threshold, closeness,
    entry_dist, entry_t50, entry_worst_kind,
    entry_kind_dists, entry_kind_comparisons, entry_story_facts, entry_report_group,
    kind_comparisons, top3_matches, story_facts,
    matched_cycle_id, matched_symbol, matched_point_at, matched_stage,
    matched_point_idx, matched_report_group,
    switch_count, switch_history,
    latest_b_value, latest_b_raw, latest_w_eff, latest_w_raw,
    latest_c_line, latest_c_whole, latest_b_kind,
    latest_d_whole, latest_t75_h,
    latest_lag_value, latest_lag_tau, latest_lag_behind_count,
    latest_lag_behind_kinds, latest_lag_e_k,
    hold_minutes, gross_return_pct, funding_rate_sum, net_return_pct,
    post_exit_price_1h, post_exit_price_4h, post_exit_price_24h,
    watch_route, watch_tag, mark_bar, mark_price, mark_low, entry_low,
    mark_story, buy_story, dip_seen, cycle_over_reached, cycle_ended,
    exit_delay_bars, latest_v7_state, latest_v7_story, latest_v7_missing,
    has_spot, missing, neighbours, path, state, counts, last_checked_bar,
    last_price, exit_bar, exit_price, exit_reason, created_at, updated_at
"""

SCAN_PICKS_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE decision_bar = $1
ORDER BY scan_rank ASC NULLS LAST, closeness ASC NULLS LAST, id ASC
"""

OPEN_PICKS_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE state IN ('pending', 'holding')
ORDER BY decision_bar DESC, scan_rank ASC NULLS LAST, closeness ASC NULLS LAST, id ASC
"""

RECENT_LEFT_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE state = 'left'
ORDER BY coalesce(exit_bar, updated_at) DESC, id DESC
LIMIT {RECENT_LEFT_LIMIT}
"""

SCORECARD_V6_PICKS_SQL = """
SELECT id, symbol, decision_bar, entry_bar, entry_price,
       rule_version, scan_rank, state,
       watch_route, watch_tag,
       entry_report_group, entry_worst_kind, entry_story_facts,
       exit_bar, exit_price, exit_reason, hold_minutes,
       gross_return_pct, funding_rate_sum, net_return_pct,
       post_exit_price_1h, post_exit_price_4h, post_exit_price_24h
FROM bn.live_picks
WHERE rule_version = 7
  AND (exit_reason IS NULL OR exit_reason NOT IN ('entry_missing', 'rule_changed'))
ORDER BY decision_bar ASC, scan_rank ASC NULLS LAST, id ASC
"""

LATEST_CHECK_ACTIONS_SQL = """
SELECT DISTINCT ON (pick_id) pick_id, action
FROM bn.live_pick_checks
WHERE pick_id = ANY($1::bigint[])
ORDER BY pick_id, bar_time DESC
"""

PICK_BY_ID_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE id = $1
"""

PICK_CHECKS_SQL = """
SELECT bar_time, counts, action, price, neighbours,
       hold_minutes, current_cycle_id, current_symbol, current_report_group,
       matched_phase, d_whole, t75_h, w_eff, c_whole, worst_whole_kind,
       b_value, b_raw, c_line, b_breach_kind,
       post_kind_dists, kind_comparisons, post_breach_kinds,
       lag_value, lag_tau, lag_e_k, lag_behind_kinds, story_facts,
       v7_state, v7_story, v7_active, v7_missing
FROM bn.live_pick_checks
WHERE pick_id = $1
ORDER BY bar_time ASC
"""

LATEST_5M_CLOSE_SQL = """
SELECT DISTINCT ON (symbol) symbol, close, time
FROM bn.market_features_5m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND close IS NOT NULL
  AND close > 0
ORDER BY symbol, time DESC
"""

PipClass = Literal["rise", "failed", "top", "fall", "normal"]
PickState = Literal["pending", "holding", "left"]
ExitReason = Literal[
    "back_below",
    "two_weak",
    "cycle_over",
    "wrong_buy",
    "wrong_buy_failed",
    "wrong_buy_never_moved",
    "exit_unlike_all",
    "sell_top_fall",
    "split",
    "extended",
    "entry_missing",
    "rule_changed",
]
ScanStatus = Literal["ok", "late", "failed", "not_scanned"]
DeskPicksStatus = Literal["ok", "empty", "late", "failed", "stale", "never_ran"]
VerdictStatus = Literal[
    "accumulating",
    "early_fail",
    "target_reached",
    "below_target_small_losses",
    "failed",
]


class LivePickScanSummary(BaseModel):
    bar_time: datetime
    decided_at: datetime
    library_version: str | None = None
    code_commit: str | None = None
    rule_version: int = V6_RULE_VERSION
    coins_scanned: int
    rise_gate_passed: int = 0
    skipped_count: int
    skipped: list[dict[str, Any]] = []
    missing_kinds: list[str] = []
    qualified: int
    duration_ms: int | None = None
    status: ScanStatus
    error: str | None = None


class NearMissItem(BaseModel):
    symbol: str
    n_rise: int = 0
    closeness: float | None = None
    missing: str | None = None
    worst_kind: str | None = None
    matched_cycle: dict[str, Any] | None = None
    top3_matches: list[dict[str, Any]] = []
    counts: dict[str, Any] | None = None
    neighbours: list[dict[str, Any]] = []


class KindComparisonItem(BaseModel):
    kind: str
    coin_val: float | None = None
    cycle_val: float | None = None
    entry_dist: float | None = None
    post_dist: float | None = None
    b_ratio: float | None = None
    unit: str | None = None


class LivePickSummary(BaseModel):
    id: int
    symbol: str
    decision_bar: datetime
    decided_at: datetime
    entry_bar: datetime | None = None
    entry_price: float | None = None
    library_version: str | None = None
    code_commit: str | None = None
    rule_version: int = V6_RULE_VERSION
    scan_rank: int | None = None
    median_distance: float | None = None
    threshold: float | None = None
    closeness: float | None = None
    entry_dist: float | None = None
    entry_t50: float | None = None
    entry_worst_kind: str | None = None
    entry_kind_dists: dict[str, float | None] = {}
    kind_comparisons: list[KindComparisonItem] = []
    top3_matches: list[dict[str, Any]] = []
    story_facts: dict[str, Any] = {}
    matched_cycle_id: int | None = None
    matched_symbol: str | None = None
    matched_point_at: datetime | None = None
    matched_stage: str | None = None
    matched_report_group: str | None = None
    switch_count: int = 0
    switch_history: list[dict[str, Any]] = []
    latest_b_value: float | None = None
    latest_b_raw: float | None = None
    latest_w_eff: float | None = None
    latest_c_line: float | None = None
    latest_c_whole: float | None = None
    latest_b_kind: str | None = None
    latest_d_whole: float | None = None
    latest_t75_h: float | None = None
    latest_lag_value: float | None = None
    latest_lag_tau: float | None = None
    latest_lag_behind_count: int | None = None
    latest_lag_behind_kinds: list[str] = []
    latest_lag_e_k: dict[str, float | None] = {}
    line_missing_warning: bool = False
    hold_minutes: int | None = None
    gross_return_pct: float | None = None
    funding_rate_sum: float = 0.0
    net_return_pct: float | None = None
    post_exit_price_1h: float | None = None
    post_exit_price_4h: float | None = None
    post_exit_price_24h: float | None = None
    post_exit_1h_pct: float | None = None
    post_exit_4h_pct: float | None = None
    post_exit_24h_pct: float | None = None
    watch_route: str | None = None
    watch_tag: str | None = None
    mark_bar: datetime | None = None
    mark_price: float | None = None
    mark_low: float | None = None
    entry_low: float | None = None
    mark_story: str | None = None
    buy_story: str | None = None
    dip_seen: bool = False
    cycle_over_reached: bool = False
    cycle_ended: bool = False
    exit_delay_bars: int = 0
    latest_v7_state: str | None = None
    latest_v7_story: str | None = None
    latest_v7_missing: list[str] = []
    has_spot: bool = False
    missing: list[Any] = []
    state: PickState
    counts: dict[str, Any] = {}
    pips: list[PipClass] = []
    top_neighbour: dict[str, Any] | None = None
    last_checked_bar: datetime | None = None
    last_price: float | None = None
    latest_close: float | None = None
    latest_close_bar: datetime | None = None
    change_pct: float | None = None
    exit_bar: datetime | None = None
    exit_price: float | None = None
    exit_change_pct: float | None = None
    exit_reason: ExitReason | None = None
    created_at: datetime
    updated_at: datetime


class ScorecardBucket(BaseModel):
    key: str
    count: int
    win_rate_pct: float | None = None
    avg_net_pct: float | None = None
    median_hold_minutes: float | None = None


class PostExitSummary(BaseModel):
    count_1h: int = 0
    med_1h_pct: float | None = None
    count_4h: int = 0
    med_4h_pct: float | None = None
    count_24h: int = 0
    med_24h_pct: float | None = None


class VerdictSampleStats(BaseModel):
    """Frozen verdict sample (first 30 for early stop, or first >=60/14d/25-coin)."""

    closed_count: int = 0
    distinct_coins: int = 0
    span_days: float = 0.0
    win_rate_pct: float | None = None
    profit_factor: float | None = None
    total_net_return_pct: float = 0.0
    first_half_net_pct: float | None = None
    second_half_net_pct: float | None = None
    decided_at: datetime | None = None


class ScorecardStats(BaseModel):
    closed_count: int = 0
    distinct_coins: int = 0
    span_days: float = 0.0
    win_count: int = 0
    loss_count: int = 0
    win_rate_pct: float | None = None
    win_rate_target_pct: float = V6_WIN_RATE_TARGET_PCT
    profit_factor: float | None = None
    fee_per_round_trip_pct: float = V6_FEE_PER_ROUND_TRIP_PCT
    total_gross_return_pct: float = 0.0
    total_fee_pct: float = 0.0
    total_funding_pct: float = 0.0
    total_net_return_pct: float = 0.0
    net_without_best_pct: float | None = None
    avg_win_pct: float | None = None
    avg_loss_pct: float | None = None
    payoff_ratio: float | None = None
    wrong_buy_count: int = 0
    avg_loss_wrong_buy_pct: float | None = None
    median_minutes_to_wrong_buy: float | None = None
    first_30_net_pct: float | None = None
    last_30_net_pct: float | None = None
    verdict_status: VerdictStatus = "accumulating"
    verdict_label: str = "样本积累中"
    verdict_reasons: list[str] = []
    verdict_sample: VerdictSampleStats | None = None
    by_exit_reason: list[ScorecardBucket] = []
    by_worst_kind: list[ScorecardBucket] = []
    by_report_group: list[ScorecardBucket] = []
    by_route: list[ScorecardBucket] = []
    by_tag: list[ScorecardBucket] = []
    by_story_fact: dict[str, list[ScorecardBucket]] = {}
    post_exit_summary: PostExitSummary = PostExitSummary()


class LivePickWatchItem(BaseModel):
    symbol: str
    mark_bar: datetime
    mark_price: float
    watch_low: float
    mark_oi: float
    mark_spot_delta: float | None = None
    mark_story: str
    dip_seen: bool = False
    dip_bar: datetime | None = None
    last_checked_bar: datetime
    last_state: str | None = None
    last_story: str | None = None
    last_block_reason: str | None = None
    last_missing: list[str] = []
    latest_close: float | None = None
    updated_at: datetime | None = None


class LivePickScorecard(BaseModel):
    rule_version: int = V7_RULE_VERSION
    max_concurrent: int | None = None
    max_concurrent_source: str = "not_set"
    all_picks: ScorecardStats = ScorecardStats()
    capped_picks: ScorecardStats | None = None


class DeskPicksResponse(BaseModel):
    as_of: datetime
    status: DeskPicksStatus
    stale: bool = False
    scan_age_seconds: int | None = None
    scan_age_minutes: int | None = None
    latest_scan: LivePickScanSummary | None = None
    watching: list[LivePickWatchItem] = []
    scan_picks: list[LivePickSummary] = []
    open_picks: list[LivePickSummary] = []
    recent_left: list[LivePickSummary] = []
    near_misses: list[NearMissItem] = []
    scorecard: LivePickScorecard = LivePickScorecard()


class LivePickCheckItem(BaseModel):
    bar_time: datetime
    counts: dict[str, Any] = {}
    action: str
    price: float | None = None
    neighbours: list[dict[str, Any]] = []
    hold_minutes: int | None = None
    current_cycle_id: int | None = None
    current_symbol: str | None = None
    current_report_group: str | None = None
    matched_phase: str | None = None
    d_whole: float | None = None
    t75_h: float | None = None
    w_eff: float | None = None
    c_whole: float | None = None
    worst_whole_kind: str | None = None
    b_value: float | None = None
    b_raw: float | None = None
    c_line: float | None = None
    b_breach_kind: str | None = None
    post_kind_dists: dict[str, Any] = {}
    kind_comparisons: list[KindComparisonItem] = []
    post_breach_kinds: list[str] = []
    lag_value: float | None = None
    lag_tau: float | None = None
    lag_e_k: dict[str, float | None] = {}
    lag_behind_kinds: list[str] = []
    story_facts: dict[str, Any] = {}
    v7_state: str | None = None
    v7_story: str | None = None
    v7_active: bool | None = None
    v7_missing: list[str] = []


class DeskPickDetailResponse(BaseModel):
    pick: LivePickSummary
    neighbours: list[dict[str, Any]] = []
    path: dict[str, Any] | None = None
    checks: list[LivePickCheckItem] = []


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if isfinite(num) else None


def _decode_json(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return default
    return value


def _neighbour_rank(item: Mapping[str, Any]) -> int:
    rank = item.get("rank")
    return rank if isinstance(rank, int) and not isinstance(rank, bool) else 999


def _sorted_neighbours(raw: Any) -> list[dict[str, Any]]:
    decoded = _decode_json(raw, [])
    if not isinstance(decoded, list):
        return []
    items = [item for item in decoded if isinstance(item, dict)]
    return sorted(items, key=_neighbour_rank)


def _parse_kind_comparisons(raw: Any) -> list[KindComparisonItem]:
    decoded = _decode_json(raw, [])
    if not isinstance(decoded, list):
        return []
    out: list[KindComparisonItem] = []
    for item in decoded:
        if not isinstance(item, dict) or not item.get("kind"):
            continue
        out.append(
            KindComparisonItem(
                kind=str(item["kind"]),
                coin_val=_finite(item.get("coin_val")),
                cycle_val=_finite(item.get("cycle_val")),
                entry_dist=_finite(item.get("entry_dist")),
                post_dist=_finite(item.get("post_dist")),
                b_ratio=_finite(item.get("b_ratio")),
                unit=str(item["unit"]) if item.get("unit") else None,
            )
        )
    return out


def _extract_pips(
    neighbours: Sequence[Mapping[str, Any]],
    counts: Mapping[str, Any],
) -> list[PipClass]:
    pips: list[PipClass] = []
    for item in neighbours[:9]:
        cls = item.get("class")
        if isinstance(cls, str) and cls in VALID_PIP_CLASSES:
            pips.append(cls)  # type: ignore[arg-type]
    if pips:
        return pips
    rise = max(0, int(counts.get("rise") or 0))
    top_fall = max(0, int(counts.get("top_fall") or 0))
    failed = max(0, int(counts.get("failed") or 0))
    total = min(9, int(counts.get("k") or (rise + top_fall + failed)))
    if total <= 0:
        return []
    base: list[PipClass] = ["rise"] * rise + ["top"] * top_fall + ["failed"] * failed
    synth = base[:total]
    while len(synth) < total:
        synth.append("normal")
    return synth


def _pct_change(base_px: float | None, px: float | None) -> float | None:
    if base_px is None or px is None or base_px <= 0 or px <= 0:
        return None
    return round(((px - base_px) / base_px) * 100.0, 4)


def _row_get(row: Mapping[str, Any], key: str, default: Any = None) -> Any:
    try:
        val = row[key]
        return default if val is None else val
    except (KeyError, IndexError):
        return default


def _build_pick_summary(
    row: Mapping[str, Any],
    latest_closes: Mapping[str, tuple[float, datetime]],
    latest_actions: Mapping[int, str] | None = None,
) -> tuple[LivePickSummary, list[dict[str, Any]]]:
    neighbours = _sorted_neighbours(_row_get(row, "neighbours", []))
    top3_raw = _decode_json(_row_get(row, "top3_matches", []), [])
    top3 = (
        [item for item in top3_raw if isinstance(item, dict)]
        if isinstance(top3_raw, list)
        else []
    )
    counts_raw = _decode_json(_row_get(row, "counts", {}), {})
    counts = counts_raw if isinstance(counts_raw, dict) else {}
    missing_raw = _decode_json(_row_get(row, "missing", []), [])
    missing = missing_raw if isinstance(missing_raw, list) else []
    kd_raw = _decode_json(_row_get(row, "entry_kind_dists", {}), {})
    entry_kd = (
        {str(k): _finite(v) for k, v in kd_raw.items()}
        if isinstance(kd_raw, dict)
        else {}
    )
    k_comps = _parse_kind_comparisons(_row_get(row, "kind_comparisons", []))
    sf_raw = _decode_json(_row_get(row, "story_facts", {}), {})
    story_facts = sf_raw if isinstance(sf_raw, dict) else {}
    sw_raw = _decode_json(_row_get(row, "switch_history", []), [])
    sw_hist = (
        [item for item in sw_raw if isinstance(item, dict)]
        if isinstance(sw_raw, list)
        else []
    )

    pid = int(row["id"])
    symbol = str(row["symbol"])
    entry_price = _finite(_row_get(row, "entry_price"))
    last_price = _finite(_row_get(row, "last_price"))
    exit_price = _finite(_row_get(row, "exit_price"))
    close_pair = latest_closes.get(symbol)
    latest_close = close_pair[0] if close_pair is not None else last_price
    latest_close_bar = close_pair[1] if close_pair is not None else None

    p1h = _finite(_row_get(row, "post_exit_price_1h"))
    p4h = _finite(_row_get(row, "post_exit_price_4h"))
    p24h = _finite(_row_get(row, "post_exit_price_24h"))

    latest_act = (latest_actions or {}).get(pid, "")
    line_missing = latest_act == "line_missing"
    lag_beh_raw = _decode_json(_row_get(row, "latest_lag_behind_kinds", []), [])
    lag_beh = (
        [str(x) for x in lag_beh_raw if x] if isinstance(lag_beh_raw, list) else []
    )
    lag_ek_raw = _decode_json(_row_get(row, "latest_lag_e_k", {}), {})
    lag_ek = (
        {str(k): _finite(v) for k, v in lag_ek_raw.items()}
        if isinstance(lag_ek_raw, dict)
        else {}
    )
    raw_lag_cnt = _row_get(row, "latest_lag_behind_count")
    v7_miss_raw = _decode_json(_row_get(row, "latest_v7_missing", []), [])
    v7_miss = (
        [str(x) for x in v7_miss_raw if x] if isinstance(v7_miss_raw, list) else []
    )

    summary = LivePickSummary(
        id=pid,
        symbol=symbol,
        decision_bar=row["decision_bar"],
        decided_at=row["decided_at"],
        entry_bar=_row_get(row, "entry_bar"),
        entry_price=entry_price,
        library_version=_row_get(row, "library_version"),
        code_commit=_row_get(row, "code_commit"),
        rule_version=int(_row_get(row, "rule_version", V6_RULE_VERSION)),
        scan_rank=(
            int(row["scan_rank"]) if _row_get(row, "scan_rank") is not None else None
        ),
        median_distance=_finite(_row_get(row, "median_distance")),
        threshold=_finite(_row_get(row, "threshold")),
        closeness=_finite(_row_get(row, "closeness")),
        entry_dist=_finite(_row_get(row, "entry_dist")),
        entry_t50=_finite(_row_get(row, "entry_t50")),
        entry_worst_kind=_row_get(row, "entry_worst_kind"),
        entry_kind_dists=entry_kd,
        kind_comparisons=k_comps,
        top3_matches=top3 or neighbours[:3],
        story_facts=story_facts,
        matched_cycle_id=(
            int(row["matched_cycle_id"])
            if _row_get(row, "matched_cycle_id") is not None
            else None
        ),
        matched_symbol=_row_get(row, "matched_symbol"),
        matched_point_at=_row_get(row, "matched_point_at"),
        matched_stage=_row_get(row, "matched_stage"),
        matched_report_group=_row_get(row, "matched_report_group"),
        switch_count=int(_row_get(row, "switch_count", 0)),
        switch_history=sw_hist,
        latest_b_value=_finite(_row_get(row, "latest_b_value")),
        latest_b_raw=_finite(_row_get(row, "latest_b_raw")),
        latest_w_eff=_finite(_row_get(row, "latest_w_eff")),
        latest_c_line=_finite(_row_get(row, "latest_c_line")),
        latest_c_whole=_finite(_row_get(row, "latest_c_whole")),
        latest_b_kind=_row_get(row, "latest_b_kind"),
        latest_d_whole=_finite(_row_get(row, "latest_d_whole")),
        latest_t75_h=_finite(_row_get(row, "latest_t75_h")),
        latest_lag_value=_finite(_row_get(row, "latest_lag_value")),
        latest_lag_tau=_finite(_row_get(row, "latest_lag_tau")),
        latest_lag_behind_count=(int(raw_lag_cnt) if raw_lag_cnt is not None else None),
        latest_lag_behind_kinds=lag_beh,
        latest_lag_e_k=lag_ek,
        line_missing_warning=line_missing,
        hold_minutes=(
            int(row["hold_minutes"])
            if _row_get(row, "hold_minutes") is not None
            else None
        ),
        gross_return_pct=_finite(_row_get(row, "gross_return_pct")),
        funding_rate_sum=float(_finite(_row_get(row, "funding_rate_sum")) or 0.0),
        net_return_pct=_finite(_row_get(row, "net_return_pct")),
        post_exit_price_1h=p1h,
        post_exit_price_4h=p4h,
        post_exit_price_24h=p24h,
        post_exit_1h_pct=_pct_change(exit_price, p1h),
        post_exit_4h_pct=_pct_change(exit_price, p4h),
        post_exit_24h_pct=_pct_change(exit_price, p24h),
        watch_route=_row_get(row, "watch_route"),
        watch_tag=_row_get(row, "watch_tag"),
        mark_bar=_row_get(row, "mark_bar"),
        mark_price=_finite(_row_get(row, "mark_price")),
        mark_low=_finite(_row_get(row, "mark_low")),
        entry_low=_finite(_row_get(row, "entry_low")),
        mark_story=_row_get(row, "mark_story"),
        buy_story=_row_get(row, "buy_story"),
        dip_seen=bool(_row_get(row, "dip_seen", False)),
        cycle_over_reached=bool(_row_get(row, "cycle_over_reached", False)),
        cycle_ended=bool(_row_get(row, "cycle_ended", False)),
        exit_delay_bars=int(_row_get(row, "exit_delay_bars", 0)),
        latest_v7_state=_row_get(row, "latest_v7_state"),
        latest_v7_story=_row_get(row, "latest_v7_story"),
        latest_v7_missing=v7_miss,
        has_spot=bool(_row_get(row, "has_spot", False)),
        missing=missing,
        state=row["state"],
        counts=counts,
        pips=_extract_pips(neighbours, counts),
        top_neighbour=neighbours[0] if neighbours else (top3[0] if top3 else None),
        last_checked_bar=_row_get(row, "last_checked_bar"),
        last_price=last_price,
        latest_close=latest_close,
        latest_close_bar=latest_close_bar,
        change_pct=_pct_change(entry_price, latest_close),
        exit_bar=_row_get(row, "exit_bar"),
        exit_price=exit_price,
        exit_change_pct=_pct_change(entry_price, exit_price),
        exit_reason=_row_get(row, "exit_reason"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )
    return summary, neighbours


def _parse_near_misses(raw: Any) -> list[NearMissItem]:
    decoded = _decode_json(raw, [])
    if not isinstance(decoded, list):
        return []
    items: list[NearMissItem] = []
    for entry in decoded[:NEAR_MISS_LIMIT]:
        if not isinstance(entry, dict) or not entry.get("symbol"):
            continue
        counts = entry.get("counts") if isinstance(entry.get("counts"), dict) else None
        neighbours = _sorted_neighbours(entry.get("neighbours"))
        top3 = _sorted_neighbours(entry.get("top3_matches"))
        mc = (
            entry.get("matched_cycle")
            if isinstance(entry.get("matched_cycle"), dict)
            else None
        )
        raw_missing = entry.get("missing")
        missing_text = str(raw_missing) if raw_missing is not None else None
        items.append(
            NearMissItem(
                symbol=str(entry["symbol"]),
                n_rise=max(0, int(entry.get("n_rise") or 0)),
                closeness=_finite(entry.get("closeness")),
                missing=missing_text,
                worst_kind=(
                    str(entry["worst_kind"]) if entry.get("worst_kind") else None
                ),
                matched_cycle=mc,
                top3_matches=top3,
                counts=counts,
                neighbours=neighbours,
            )
        )
    return items


def _bucket_stats(
    grouped: Mapping[str, list[tuple[float, float | None]]],
) -> list[ScorecardBucket]:
    out: list[ScorecardBucket] = []
    for key in sorted(grouped.keys()):
        vals = grouped[key]
        if not vals:
            continue
        nets = [v[0] for v in vals]
        holds = [v[1] for v in vals if v[1] is not None]
        wins = sum(1 for x in nets if x > 0.0)
        out.append(
            ScorecardBucket(
                key=key,
                count=len(nets),
                win_rate_pct=round(100.0 * wins / len(nets), 1),
                avg_net_pct=round(sum(nets) / len(nets), 2),
                median_hold_minutes=round(median(holds), 1) if holds else None,
            )
        )
    return out


def _prefix_core_metrics(
    entries: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Compute core win/PF/net/wrong-buy metrics on a closed-pick prefix."""
    n = len(entries)
    if n == 0:
        return {
            "n": 0,
            "coins": 0,
            "win_rate": None,
            "pf": None,
            "total_net": 0.0,
            "net_wo_best": None,
            "payoff": None,
            "avg_loss_wb": None,
            "med_min_wb": None,
        }
    nets = [e["net"] for e in entries]
    wins = [x for x in nets if x > 0.0]
    losses = [x for x in nets if x <= 0.0]
    win_rate = 100.0 * len(wins) / n
    sum_win = sum(wins)
    sum_loss_abs = abs(sum(losses))
    pf = (sum_win / sum_loss_abs) if sum_loss_abs > 1e-9 else None
    total_net = sum(nets)
    net_wo_best = (total_net - max(nets)) if n >= 2 else None
    avg_win = (sum(wins) / len(wins)) if wins else None
    avg_loss = (sum(losses) / len(losses)) if losses else None
    payoff = (
        (avg_win / abs(avg_loss))
        if (avg_win is not None and avg_loss is not None and abs(avg_loss) > 1e-9)
        else None
    )
    wb_nets = [e["net"] for e in entries if e["is_wrong_buy"]]
    wb_mins = [
        e["hold_minutes"]
        for e in entries
        if e["is_wrong_buy"] and e["hold_minutes"] is not None
    ]
    return {
        "n": n,
        "coins": len({e["symbol"] for e in entries}),
        "win_rate": win_rate,
        "pf": pf,
        "total_net": total_net,
        "net_wo_best": net_wo_best,
        "payoff": payoff,
        "avg_loss_wb": (sum(wb_nets) / len(wb_nets)) if wb_nets else None,
        "med_min_wb": median(wb_mins) if wb_mins else None,
    }


def _evaluate_frozen_verdict(
    closed_by_exit: Sequence[dict[str, Any]],
    *,
    clock_origin: datetime | None,
    running_span_days: float,
) -> tuple[
    VerdictStatus,
    str,
    list[str],
    float | None,
    float | None,
    VerdictSampleStats | None,
]:
    """Compute frozen verdict (Review 5 #4 & #5): never changes once decided.

    1. 14-day low-volume early stop: measured from `clock_origin` (first v6 scan),
       works even with 0 closed picks, and locks permanently at day 14 if < 5 closed
       by `clock_origin + 14 days`.
    2. 30-pick early stop: evaluated strictly on the first 30 closed picks in exit
       order.
    3. Final verdict: evaluated strictly on the first prefix `k >= 60` in exit order
       where `span_days(exit_k) >= 14.0` and `distinct_coins >= 25`; `first_30` /
       `last_30` are the two halves of that fixed prefix in exit order.
    """
    # 1) 14 days and fewer than 5 closed (works even with 0 closed picks!)
    if clock_origin is not None and running_span_days >= 14.0:
        day14_at = clock_origin + timedelta(days=14)
        by_day14 = [e for e in closed_by_exit if e["exit_bar"] <= day14_at]
        if len(by_day14) < 5:
            m14 = _prefix_core_metrics(by_day14)
            return (
                "early_fail",
                "提前未通过",
                ["14 天不足 5 笔平仓"],
                None,
                None,
                VerdictSampleStats(
                    closed_count=len(by_day14),
                    distinct_coins=m14["coins"],
                    span_days=14.0,
                    win_rate_pct=(
                        round(m14["win_rate"], 1)
                        if m14["win_rate"] is not None
                        else None
                    ),
                    profit_factor=(
                        round(m14["pf"], 2) if m14["pf"] is not None else None
                    ),
                    total_net_return_pct=round(m14["total_net"], 2),
                    decided_at=day14_at,
                ),
            )

    # 2) Early stop on the fixed first 30 closed picks in exit order
    if len(closed_by_exit) >= 30:
        p30 = closed_by_exit[:30]
        m30 = _prefix_core_metrics(p30)
        ef_reasons: list[str] = []
        if m30["win_rate"] is not None and m30["win_rate"] < 25.0:
            ef_reasons.append(f"前30笔胜率 {m30['win_rate']:.1f}% < 25%")
        if m30["pf"] is not None and m30["pf"] < 0.70:
            ef_reasons.append(f"前30笔盈亏比因子 {m30['pf']:.2f} < 0.70")
        if m30["avg_loss_wb"] is not None and m30["avg_loss_wb"] < -8.0:
            ef_reasons.append(f"前30笔买错均亏 {m30['avg_loss_wb']:.2f}% < -8%")
        if m30["med_min_wb"] is not None and m30["med_min_wb"] > 180.0:
            ef_reasons.append(f"前30笔买错识别中位 {m30['med_min_wb']:.0f}m > 180m")
        if ef_reasons:
            span30 = (
                max(
                    0.0,
                    (p30[-1]["exit_bar"] - clock_origin).total_seconds() / 86400.0,
                )
                if clock_origin is not None
                else 0.0
            )
            return (
                "early_fail",
                "提前未通过",
                ef_reasons,
                None,
                None,
                VerdictSampleStats(
                    closed_count=30,
                    distinct_coins=m30["coins"],
                    span_days=round(span30, 1),
                    win_rate_pct=round(m30["win_rate"], 1),
                    profit_factor=(
                        round(m30["pf"], 2) if m30["pf"] is not None else None
                    ),
                    total_net_return_pct=round(m30["total_net"], 2),
                    decided_at=p30[-1]["exit_bar"],
                ),
            )

    # 3) Fixed final verdict prefix: first k >= 60 meeting >= 14 days & >= 25 coins
    if len(closed_by_exit) >= 60 and clock_origin is not None:
        seen_coins: set[str] = {e["symbol"] for e in closed_by_exit[:59]}
        fixed_k: int | None = None
        fixed_span = 0.0
        for idx in range(59, len(closed_by_exit)):
            seen_coins.add(closed_by_exit[idx]["symbol"])
            sp = max(
                0.0,
                (closed_by_exit[idx]["exit_bar"] - clock_origin).total_seconds()
                / 86400.0,
            )
            if sp >= 14.0 and len(seen_coins) >= 25:
                fixed_k = idx + 1
                fixed_span = sp
                break

        if fixed_k is not None:
            vp = closed_by_exit[:fixed_k]
            mv = _prefix_core_metrics(vp)
            half = fixed_k // 2
            first_half = round(sum(e["net"] for e in vp[:half]), 2)
            second_half = round(sum(e["net"] for e in vp[half:]), 2)

            base_pass = (
                (mv["pf"] is None or mv["pf"] >= 1.25)
                and mv["total_net"] > 0.0
                and (mv["net_wo_best"] is not None and mv["net_wo_best"] > 0.0)
                and first_half > 0.0
                and second_half > 0.0
            )
            small_loss_branch = (
                mv["win_rate"] >= 40.0
                and (mv["payoff"] is not None and mv["payoff"] >= 1.8)
                and (mv["avg_loss_wb"] is None or mv["avg_loss_wb"] >= -4.0)
                and (mv["med_min_wb"] is None or mv["med_min_wb"] <= 90.0)
            )
            reasons: list[str] = []
            if base_pass and mv["win_rate"] >= V6_WIN_RATE_TARGET_PCT:
                v_status: VerdictStatus = "target_reached"
                v_label = "达到 60% 目标"
            elif base_pass and small_loss_branch:
                # R7: NEVER shown as reached!
                v_status = "below_target_small_losses"
                v_label = "未达 60% 目标，但止损小"
                reasons.append(f"胜率 {mv['win_rate']:.1f}% < 60% 目标")
            else:
                v_status = "failed"
                v_label = "未通过"
                if mv["total_net"] <= 0.0:
                    reasons.append("净收益 <= 0")
                if mv["pf"] is not None and mv["pf"] < 1.25:
                    reasons.append(f"PF {mv['pf']:.2f} < 1.25")
                if mv["win_rate"] < V6_WIN_RATE_TARGET_PCT:
                    reasons.append(f"胜率 {mv['win_rate']:.1f}% < 60%")
                if first_half <= 0.0 or second_half <= 0.0:
                    reasons.append("前后半程净收益未均为正")

            sample = VerdictSampleStats(
                closed_count=fixed_k,
                distinct_coins=mv["coins"],
                span_days=round(fixed_span, 1),
                win_rate_pct=round(mv["win_rate"], 1),
                profit_factor=(round(mv["pf"], 2) if mv["pf"] is not None else None),
                total_net_return_pct=round(mv["total_net"], 2),
                first_half_net_pct=first_half,
                second_half_net_pct=second_half,
                decided_at=vp[-1]["exit_bar"],
            )
            return v_status, v_label, reasons, first_half, second_half, sample

    return "accumulating", "样本积累中", [], None, None, None


def _compute_stats_for_closed(
    closed: Sequence[Mapping[str, Any]],
    *,
    clock_origin: datetime | None = None,
    as_of: datetime | None = None,
) -> ScorecardStats:
    """Compute Section 7/8, R5-R7, R9 #5 & Review 5 metrics for closed v6 picks."""
    parsed: list[dict[str, Any]] = []
    by_reason: dict[str, list[tuple[float, float | None]]] = defaultdict(list)
    by_kind: dict[str, list[tuple[float, float | None]]] = defaultdict(list)
    by_group: dict[str, list[tuple[float, float | None]]] = defaultdict(list)
    by_route: dict[str, list[tuple[float, float | None]]] = defaultdict(list)
    by_tag: dict[str, list[tuple[float, float | None]]] = defaultdict(list)
    by_story: dict[str, dict[str, list[tuple[float, float | None]]]] = {
        "course": defaultdict(list),
        "payer": defaultdict(list),
        "handover": defaultdict(list),
        "unwind": defaultdict(list),
        "spot_dump": defaultdict(list),
    }
    pe_1h: list[float] = []
    pe_4h: list[float] = []
    pe_24h: list[float] = []

    for r in closed:
        ep = _finite(_row_get(r, "entry_price"))
        xp = _finite(_row_get(r, "exit_price"))
        if ep is None or xp is None or ep <= 0 or xp <= 0:
            continue
        fund = float(_finite(_row_get(r, "funding_rate_sum")) or 0.0)
        gross = _finite(_row_get(r, "gross_return_pct"))
        if gross is None:
            gross = (xp / ep - 1.0) * 100.0
        net = _finite(_row_get(r, "net_return_pct"))
        if net is None:
            net = gross - V6_FEE_PER_ROUND_TRIP_PCT - fund

        dec_dt = _row_get(r, "decision_bar")
        ex_dt = _row_get(r, "exit_bar") or dec_dt
        hm = _finite(_row_get(r, "hold_minutes"))
        if (
            hm is None
            and isinstance(_row_get(r, "entry_bar"), datetime)
            and isinstance(ex_dt, datetime)
        ):
            hm = max(0.0, (ex_dt - r["entry_bar"]).total_seconds() / 60.0)

        reason = str(_row_get(r, "exit_reason") or "unknown")
        is_wb = reason in WRONG_BUY_REASONS
        parsed.append(
            {
                "id": int(r["id"]),
                "symbol": str(r["symbol"]),
                "decision_bar": dec_dt,
                "exit_bar": ex_dt,
                "gross": gross,
                "fund": fund,
                "net": net,
                "hold_minutes": hm,
                "is_wrong_buy": is_wb,
            }
        )

        by_reason[reason].append((net, hm))
        wk = str(_row_get(r, "entry_worst_kind") or "unknown")
        by_kind[wk].append((net, hm))

        # Review 5 #3: group strictly by write-once buy-time columns!
        rg = str(_row_get(r, "entry_report_group") or "未分组")
        by_group[rg].append((net, hm))
        wr = _row_get(r, "watch_route")
        if wr:
            by_route[str(wr)].append((net, hm))
        wt = _row_get(r, "watch_tag")
        if wt:
            by_tag[str(wt)].append((net, hm))

        sf = _decode_json(_row_get(r, "entry_story_facts", {}), {})
        w1 = sf.get("window_1h") if isinstance(sf, dict) else None
        if isinstance(w1, dict):
            if w1.get("course"):
                by_story["course"][str(w1["course"])].append((net, hm))
            if w1.get("payer"):
                by_story["payer"][str(w1["payer"])].append((net, hm))
            for flag in ("handover", "unwind", "spot_dump"):
                if flag in w1:
                    lbl = "yes" if w1[flag] else "no"
                    by_story[flag][lbl].append((net, hm))

        p1 = _pct_change(xp, _finite(_row_get(r, "post_exit_price_1h")))
        p4 = _pct_change(xp, _finite(_row_get(r, "post_exit_price_4h")))
        p24 = _pct_change(xp, _finite(_row_get(r, "post_exit_price_24h")))
        if p1 is not None:
            pe_1h.append(p1)
        if p4 is not None:
            pe_4h.append(p4)
        if p24 is not None:
            pe_24h.append(p24)

    # Sort closed picks in order of their exit for verdict & halves (Review 5 #4)
    closed_by_exit = sorted(parsed, key=lambda e: (e["exit_bar"], e["id"]))

    # Clock origin: first v6 scan (Review 5 #5); fallback to earliest decision_bar
    origin = clock_origin
    if origin is None and closed_by_exit:
        dec_dts = [
            e["decision_bar"]
            for e in closed_by_exit
            if isinstance(e["decision_bar"], datetime)
        ]
        if dec_dts:
            origin = min(dec_dts)

    end_candidates: list[datetime] = []
    if as_of is not None:
        end_candidates.append(as_of)
    if closed_by_exit and isinstance(closed_by_exit[-1]["exit_bar"], datetime):
        end_candidates.append(closed_by_exit[-1]["exit_bar"])
    running_span_days = (
        max(0.0, (max(end_candidates) - origin).total_seconds() / 86400.0)
        if (origin is not None and end_candidates)
        else 0.0
    )

    (
        verdict_status,
        verdict_label,
        reasons,
        first_30,
        last_30,
        verdict_sample,
    ) = _evaluate_frozen_verdict(
        closed_by_exit,
        clock_origin=origin,
        running_span_days=running_span_days,
    )

    n = len(closed_by_exit)
    if n == 0:
        return ScorecardStats(
            span_days=round(running_span_days, 1),
            verdict_status=verdict_status,
            verdict_label=verdict_label,
            verdict_reasons=reasons,
            verdict_sample=verdict_sample,
        )

    nets = [e["net"] for e in closed_by_exit]
    grosses = [e["gross"] for e in closed_by_exit]
    fundings = [e["fund"] for e in closed_by_exit]
    wins = [x for x in nets if x > 0.0]
    losses = [x for x in nets if x <= 0.0]
    m_all = _prefix_core_metrics(closed_by_exit)
    avg_win = (sum(wins) / len(wins)) if wins else None
    avg_loss = (sum(losses) / len(losses)) if losses else None
    wrong_cnt = sum(1 for e in closed_by_exit if e["is_wrong_buy"])

    return ScorecardStats(
        closed_count=n,
        distinct_coins=m_all["coins"],
        span_days=round(running_span_days, 1),
        win_count=len(wins),
        loss_count=len(losses),
        win_rate_pct=round(m_all["win_rate"], 1),
        win_rate_target_pct=V6_WIN_RATE_TARGET_PCT,
        profit_factor=(round(m_all["pf"], 2) if m_all["pf"] is not None else None),
        fee_per_round_trip_pct=V6_FEE_PER_ROUND_TRIP_PCT,
        total_gross_return_pct=round(sum(grosses), 2),
        total_fee_pct=round(V6_FEE_PER_ROUND_TRIP_PCT * n, 2),
        total_funding_pct=round(sum(fundings), 2),
        total_net_return_pct=round(m_all["total_net"], 2),
        net_without_best_pct=(
            round(m_all["net_wo_best"], 2) if m_all["net_wo_best"] is not None else None
        ),
        avg_win_pct=round(avg_win, 2) if avg_win is not None else None,
        avg_loss_pct=round(avg_loss, 2) if avg_loss is not None else None,
        payoff_ratio=(
            round(m_all["payoff"], 2) if m_all["payoff"] is not None else None
        ),
        wrong_buy_count=wrong_cnt,
        avg_loss_wrong_buy_pct=(
            round(m_all["avg_loss_wb"], 2) if m_all["avg_loss_wb"] is not None else None
        ),
        median_minutes_to_wrong_buy=(
            round(m_all["med_min_wb"], 1) if m_all["med_min_wb"] is not None else None
        ),
        first_30_net_pct=first_30,
        last_30_net_pct=last_30,
        verdict_status=verdict_status,
        verdict_label=verdict_label,
        verdict_reasons=reasons,
        verdict_sample=verdict_sample,
        by_exit_reason=_bucket_stats(by_reason),
        by_worst_kind=_bucket_stats(by_kind),
        by_report_group=_bucket_stats(by_group),
        by_route=_bucket_stats(by_route),
        by_tag=_bucket_stats(by_tag),
        by_story_fact={
            fk: _bucket_stats(fmap) for fk, fmap in by_story.items() if fmap
        },
        post_exit_summary=PostExitSummary(
            count_1h=len(pe_1h),
            med_1h_pct=round(median(pe_1h), 2) if pe_1h else None,
            count_4h=len(pe_4h),
            med_4h_pct=round(median(pe_4h), 2) if pe_4h else None,
            count_24h=len(pe_24h),
            med_24h_pct=round(median(pe_24h), 2) if pe_24h else None,
        ),
    )


def compute_v6_scorecard(
    v6_pick_rows: Sequence[Mapping[str, Any]],
    *,
    max_concurrent: int | None,
    first_v6_scan_at: datetime | None = None,
    as_of: datetime | None = None,
) -> LivePickScorecard:
    """Compute uncapped & capped v6 scorecard (R4, R7, Review 3 #1-#2, Review 5 #3-#5).

    Only rule_version == 6 rows excluding entry_missing / rule_changed are counted.
    When max_concurrent is None, capped_picks stays None (never invents 3!).
    """
    filtered = [
        r
        for r in v6_pick_rows
        if int(_row_get(r, "rule_version", 0)) == V6_RULE_VERSION
        and str(_row_get(r, "exit_reason") or "") not in EXCLUDED_SCORECARD_REASONS
    ]
    filtered.sort(
        key=lambda r: (
            r["decision_bar"],
            int(_row_get(r, "scan_rank") or 999999),
            int(r["id"]),
        )
    )
    all_closed = [
        r
        for r in filtered
        if r.get("state") == "left"
        and _finite(_row_get(r, "entry_price")) is not None
        and _finite(_row_get(r, "exit_price")) is not None
    ]
    all_stats = _compute_stats_for_closed(
        all_closed, clock_origin=first_v6_scan_at, as_of=as_of
    )

    capped_stats: ScorecardStats | None = None
    src = "not_set"
    if max_concurrent is not None and max_concurrent >= 1:
        src = "exchange_order_settings"
        active_exits: list[datetime | None] = []
        admitted_closed: list[Mapping[str, Any]] = []
        for r in filtered:
            dec_t = r["decision_bar"]
            active_exits = [ex for ex in active_exits if ex is None or ex > dec_t]
            if len(active_exits) >= max_concurrent:
                continue
            ex_t = r.get("exit_bar") if r.get("state") == "left" else None
            active_exits.append(ex_t)
            if (
                r.get("state") == "left"
                and _finite(_row_get(r, "entry_price")) is not None
                and _finite(_row_get(r, "exit_price")) is not None
            ):
                admitted_closed.append(r)
        capped_stats = _compute_stats_for_closed(
            admitted_closed, clock_origin=first_v6_scan_at, as_of=as_of
        )

    return LivePickScorecard(
        rule_version=V6_RULE_VERSION,
        max_concurrent=max_concurrent,
        max_concurrent_source=src,
        all_picks=all_stats,
        capped_picks=capped_stats,
    )


async def _fetch_binance_max_orders(db: Any) -> int | None:
    """Read user's `max_orders` from `exchange_order_settings` (Review 3 #2).

    Never invents a default; returns None if unset or table absent.
    """
    has_tbl = await db.fetchval(ORDER_SETTINGS_EXISTS_SQL, timeout=PICKS_QUERY_TIMEOUT)
    if not has_tbl:
        return None
    val = await db.fetchval(FETCH_BINANCE_MAX_ORDERS_SQL, timeout=PICKS_QUERY_TIMEOUT)
    if val is None:
        return None
    n = int(val)
    return n if n >= 1 else None


async def _fetch_latest_5m_closes(
    db: Any,
    symbols: Sequence[str],
    *,
    now: datetime,
) -> dict[str, tuple[float, datetime]]:
    unique_symbols = sorted({s for s in symbols if s})
    if not unique_symbols:
        return {}
    has_5m = await db.fetchval(FEATURES_5M_EXISTS_SQL, timeout=PICKS_QUERY_TIMEOUT)
    if not has_5m:
        return {}
    since = now.astimezone(timezone.utc) - LATEST_5M_CLOSE_LOOKBACK
    rows = await db.fetch(
        LATEST_5M_CLOSE_SQL,
        unique_symbols,
        since,
        timeout=PICKS_QUERY_TIMEOUT,
    )
    out: dict[str, tuple[float, datetime]] = {}
    for row in rows:
        close = _finite(row["close"])
        if close is not None and close > 0:
            out[str(row["symbol"])] = (close, row["time"])
    return out


async def _fetch_latest_check_actions(
    db: Any, pick_ids: Sequence[int]
) -> dict[int, str]:
    ids = sorted({int(i) for i in pick_ids if i})
    if not ids:
        return {}
    rows = await db.fetch(LATEST_CHECK_ACTIONS_SQL, ids, timeout=PICKS_QUERY_TIMEOUT)
    return {int(r["pick_id"]): str(r["action"]) for r in rows}


async def _redis_get(redis: Any, key: str) -> str | None:
    if redis is None:
        return None
    try:
        return await redis.get(key)
    except Exception:
        log.debug("Failed to read desk picks cache", exc_info=True)
        return None


async def _redis_set(redis: Any, key: str, value: str, ttl: int) -> None:
    if redis is None:
        return
    try:
        await redis.set(key, value, ex=ttl)
    except Exception:
        log.debug("Failed to write desk picks cache", exc_info=True)


async def read_desk_picks(
    db: Any,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPicksResponse:
    """Read latest live-pick scan, current/open/left picks, near misses & scorecard."""
    cache_key = venue_cache_key(DESK_PICKS_CACHE_KEY, venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPicksResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                PICKS_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            scan_row = await db.fetchrow(LATEST_SCAN_SQL, timeout=PICKS_QUERY_TIMEOUT)
            first_v6_scan_at = await db.fetchval(
                FIRST_V6_SCAN_TIME_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            max_orders = await _fetch_binance_max_orders(db)
            sc_rows = await db.fetch(
                SCORECARD_V6_PICKS_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            scorecard = compute_v6_scorecard(
                sc_rows,
                max_concurrent=max_orders,
                first_v6_scan_at=first_v6_scan_at,
                as_of=as_of,
            )

            has_watches = await db.fetchval(
                WATCHES_TABLE_EXISTS_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            watch_rows = (
                await db.fetch(FETCH_WATCHES_SQL, timeout=PICKS_QUERY_TIMEOUT)
                if has_watches
                else []
            )

            if scan_row is None:
                watch_syms = [str(w["symbol"]) for w in watch_rows]
                watch_closes = await _fetch_latest_5m_closes(db, watch_syms, now=as_of)
                watching_items = [
                    LivePickWatchItem(
                        symbol=str(w["symbol"]),
                        mark_bar=w["mark_bar"],
                        mark_price=float(w["mark_price"]),
                        watch_low=float(w["watch_low"]),
                        mark_oi=float(w["mark_oi"]),
                        mark_spot_delta=_finite(_row_get(w, "mark_spot_delta")),
                        mark_story=str(w["mark_story"]),
                        dip_seen=bool(_row_get(w, "dip_seen", False)),
                        dip_bar=_row_get(w, "dip_bar"),
                        last_checked_bar=w["last_checked_bar"],
                        last_state=_row_get(w, "last_state"),
                        last_story=_row_get(w, "last_story"),
                        last_block_reason=_row_get(w, "last_block_reason"),
                        last_missing=[
                            str(x)
                            for x in _decode_json(_row_get(w, "last_missing", []), [])
                            if x
                        ],
                        latest_close=(
                            watch_closes[str(w["symbol"])][0]
                            if str(w["symbol"]) in watch_closes
                            else None
                        ),
                        updated_at=_row_get(w, "updated_at"),
                    )
                    for w in watch_rows
                ]
                result = DeskPicksResponse(
                    as_of=as_of,
                    status="never_ran",
                    stale=False,
                    scan_age_seconds=None,
                    scan_age_minutes=None,
                    latest_scan=None,
                    watching=watching_items,
                    scan_picks=[],
                    open_picks=[],
                    recent_left=[],
                    near_misses=[],
                    scorecard=scorecard,
                )
            else:
                scan_pick_rows = await db.fetch(
                    SCAN_PICKS_SQL,
                    scan_row["bar_time"],
                    timeout=PICKS_QUERY_TIMEOUT,
                )
                open_pick_rows = await db.fetch(
                    OPEN_PICKS_SQL, timeout=PICKS_QUERY_TIMEOUT
                )
                left_pick_rows = await db.fetch(
                    RECENT_LEFT_SQL, timeout=PICKS_QUERY_TIMEOUT
                )

                all_rows = (*scan_pick_rows, *open_pick_rows, *left_pick_rows)
                all_symbols = [str(r["symbol"]) for r in all_rows] + [
                    str(w["symbol"]) for w in watch_rows
                ]
                latest_closes = await _fetch_latest_5m_closes(
                    db, all_symbols, now=as_of
                )
                open_ids = [int(r["id"]) for r in open_pick_rows]
                latest_actions = await _fetch_latest_check_actions(db, open_ids)
                watching_items = [
                    LivePickWatchItem(
                        symbol=str(w["symbol"]),
                        mark_bar=w["mark_bar"],
                        mark_price=float(w["mark_price"]),
                        watch_low=float(w["watch_low"]),
                        mark_oi=float(w["mark_oi"]),
                        mark_spot_delta=_finite(_row_get(w, "mark_spot_delta")),
                        mark_story=str(w["mark_story"]),
                        dip_seen=bool(_row_get(w, "dip_seen", False)),
                        dip_bar=_row_get(w, "dip_bar"),
                        last_checked_bar=w["last_checked_bar"],
                        last_state=_row_get(w, "last_state"),
                        last_story=_row_get(w, "last_story"),
                        last_block_reason=_row_get(w, "last_block_reason"),
                        last_missing=[
                            str(x)
                            for x in _decode_json(_row_get(w, "last_missing", []), [])
                            if x
                        ],
                        latest_close=(
                            latest_closes[str(w["symbol"])][0]
                            if str(w["symbol"]) in latest_closes
                            else None
                        ),
                        updated_at=_row_get(w, "updated_at"),
                    )
                    for w in watch_rows
                ]

                skipped_raw = _decode_json(_row_get(scan_row, "skipped", []), [])
                skipped = (
                    [item for item in skipped_raw if isinstance(item, dict)]
                    if isinstance(skipped_raw, list)
                    else []
                )
                mk_raw = _decode_json(_row_get(scan_row, "missing_kinds", []), [])
                missing_kinds = (
                    [str(x) for x in mk_raw if x] if isinstance(mk_raw, list) else []
                )
                raw_duration = _row_get(scan_row, "duration_ms")
                duration_ms = int(raw_duration) if raw_duration is not None else None
                latest_scan = LivePickScanSummary(
                    bar_time=scan_row["bar_time"],
                    decided_at=scan_row["decided_at"],
                    library_version=_row_get(scan_row, "library_version"),
                    code_commit=_row_get(scan_row, "code_commit"),
                    rule_version=int(
                        _row_get(scan_row, "rule_version", V6_RULE_VERSION)
                    ),
                    coins_scanned=int(scan_row["coins_scanned"]),
                    rise_gate_passed=int(_row_get(scan_row, "rise_gate_passed", 0)),
                    skipped_count=len(skipped),
                    skipped=skipped,
                    missing_kinds=missing_kinds,
                    qualified=int(scan_row["qualified"]),
                    duration_ms=duration_ms,
                    status=scan_row["status"],
                    error=_row_get(scan_row, "error"),
                )

                decided_at = latest_scan.decided_at.astimezone(timezone.utc)
                age_seconds = max(0, int((as_of - decided_at).total_seconds()))
                age_minutes = age_seconds // 60
                is_stale = age_seconds > PICKS_STALE_AFTER_SECONDS

                scan_picks = [
                    _build_pick_summary(r, latest_closes, latest_actions)[0]
                    for r in scan_pick_rows
                ]
                open_picks = [
                    _build_pick_summary(r, latest_closes, latest_actions)[0]
                    for r in open_pick_rows
                ]
                recent_left = [
                    _build_pick_summary(r, latest_closes, latest_actions)[0]
                    for r in left_pick_rows
                ]
                near_misses = _parse_near_misses(_row_get(scan_row, "near_misses", []))

                if is_stale:
                    status: DeskPicksStatus = "stale"
                elif latest_scan.status == "failed":
                    status = "failed"
                elif latest_scan.status in ("late", "not_scanned"):
                    status = "late"
                elif latest_scan.qualified == 0 and not scan_picks:
                    status = "empty"
                else:
                    status = "ok"

                result = DeskPicksResponse(
                    as_of=as_of,
                    status=status,
                    stale=is_stale,
                    scan_age_seconds=age_seconds,
                    scan_age_minutes=age_minutes,
                    latest_scan=latest_scan,
                    watching=watching_items,
                    scan_picks=scan_picks,
                    open_picks=open_picks,
                    recent_left=recent_left,
                    near_misses=near_misses,
                    scorecard=scorecard,
                )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "实时选币读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read live picks", exc_info=True)
        raise _error(503, "实时选币数据暂不可用") from None

    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result


async def read_desk_pick_detail(
    db: Any,
    pick_id: int,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPickDetailResponse:
    """Read one live pick's matched cycle, 10 kinds, B vs c, switches & checks."""
    if pick_id <= 0:
        raise _error(404, "未找到该选币记录")

    cache_key = venue_cache_key(f"{DESK_PICK_DETAIL_CACHE_PREFIX}{pick_id}", venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPickDetailResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                PICKS_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            row = await db.fetchrow(
                PICK_BY_ID_SQL, pick_id, timeout=PICKS_QUERY_TIMEOUT
            )
            if row is None:
                raise _error(404, "未找到该选币记录")

            check_rows = await db.fetch(
                PICK_CHECKS_SQL, pick_id, timeout=PICKS_QUERY_TIMEOUT
            )
            latest_closes = await _fetch_latest_5m_closes(
                db, [str(row["symbol"])], now=as_of
            )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "选币详情读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read live pick detail id=%s", pick_id, exc_info=True)
        raise _error(503, "选币详情暂不可用") from None

    latest_act = {pick_id: str(check_rows[-1]["action"])} if check_rows else {}
    summary, neighbours = _build_pick_summary(row, latest_closes, latest_act)
    path_raw = _decode_json(_row_get(row, "path"), None)
    path = path_raw if isinstance(path_raw, dict) else None
    checks: list[LivePickCheckItem] = []
    for chk in check_rows:
        cnt_raw = _decode_json(_row_get(chk, "counts", {}), {})
        pkd_raw = _decode_json(_row_get(chk, "post_kind_dists", {}), {})
        pb_raw = _decode_json(_row_get(chk, "post_breach_kinds", []), [])
        lek_raw = _decode_json(_row_get(chk, "lag_e_k", {}), {})
        lbk_raw = _decode_json(_row_get(chk, "lag_behind_kinds", []), [])
        sf_raw = _decode_json(_row_get(chk, "story_facts", {}), {})
        v7m_raw = _decode_json(_row_get(chk, "v7_missing", []), [])
        checks.append(
            LivePickCheckItem(
                bar_time=chk["bar_time"],
                counts=cnt_raw if isinstance(cnt_raw, dict) else {},
                action=str(chk["action"]),
                price=_finite(_row_get(chk, "price")),
                neighbours=_sorted_neighbours(_row_get(chk, "neighbours", [])),
                hold_minutes=(
                    int(chk["hold_minutes"])
                    if _row_get(chk, "hold_minutes") is not None
                    else None
                ),
                current_cycle_id=(
                    int(chk["current_cycle_id"])
                    if _row_get(chk, "current_cycle_id") is not None
                    else None
                ),
                current_symbol=_row_get(chk, "current_symbol"),
                current_report_group=_row_get(chk, "current_report_group"),
                matched_phase=_row_get(chk, "matched_phase"),
                d_whole=_finite(_row_get(chk, "d_whole")),
                t75_h=_finite(_row_get(chk, "t75_h")),
                w_eff=_finite(_row_get(chk, "w_eff")),
                c_whole=_finite(_row_get(chk, "c_whole")),
                worst_whole_kind=_row_get(chk, "worst_whole_kind"),
                b_value=_finite(_row_get(chk, "b_value")),
                b_raw=_finite(_row_get(chk, "b_raw")),
                c_line=_finite(_row_get(chk, "c_line")),
                b_breach_kind=_row_get(chk, "b_breach_kind"),
                post_kind_dists=pkd_raw if isinstance(pkd_raw, dict) else {},
                kind_comparisons=_parse_kind_comparisons(
                    _row_get(chk, "kind_comparisons", [])
                ),
                post_breach_kinds=(
                    [str(x) for x in pb_raw] if isinstance(pb_raw, list) else []
                ),
                lag_value=_finite(_row_get(chk, "lag_value")),
                lag_tau=_finite(_row_get(chk, "lag_tau")),
                lag_e_k=(
                    {str(k): _finite(v) for k, v in lek_raw.items()}
                    if isinstance(lek_raw, dict)
                    else {}
                ),
                lag_behind_kinds=(
                    [str(x) for x in lbk_raw] if isinstance(lbk_raw, list) else []
                ),
                story_facts=sf_raw if isinstance(sf_raw, dict) else {},
                v7_state=_row_get(chk, "v7_state"),
                v7_story=_row_get(chk, "v7_story"),
                v7_active=_row_get(chk, "v7_active"),
                v7_missing=(
                    [str(x) for x in v7m_raw if x] if isinstance(v7m_raw, list) else []
                ),
            )
        )

    result = DeskPickDetailResponse(
        pick=summary,
        neighbours=neighbours,
        path=path,
        checks=checks,
    )
    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result

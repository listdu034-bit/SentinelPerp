"""Live picks service v6: 5m scan loop, DB persistence, restart & buy-back.

Picks only, never orders (R8): zero exchange keys, zero exchange clients, zero
imports from ``backend.trading`` or ``backend.exchange``.
Matching and leaving math live behind `MatcherProtocol` (default: `V6Matcher`).
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import asyncpg
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    BUYBACK_MIN_BARS,
    DECISION_DELAY_SEC,
    EXCLUDED_SYMBOLS,
    HEARTBEAT_STALE_SECONDS,
    MIN_BAR_COVERAGE_RATIO,
    RATIOS_MAX_EXTRA_WAIT_SEC,
    UTC,
    V6_POST_EXIT_OFFSETS_BARS,
    V6_ROUND_TRIP_FEE_PCT,
    V7_EXIT_FILL_MAX_WAIT_BARS,
    V7_LOOKBACK_BARS,
    V7_WATCH_MAX_BARS,
)
from backend.library_match.db import (
    acquire_service_lock as acquire_service_lock,
)
from backend.library_match.db import (
    db_transaction,
)
from backend.library_match.db import (
    release_service_lock as release_service_lock,
)
from backend.library_match.db import (
    verify_service_lock as verify_service_lock,
)
from backend.library_match.matcher_interface import (
    LibrarySnapshotHandle,
    MatcherProtocol,
    OpenPickState,
)
from backend.library_match.refs import version_for_decision_time
from backend.library_match.store import (
    DEFAULT_STATEMENT_TIMEOUT_SQL,
    MarketStore,
    _to_epoch,
)
from backend.library_match.v6_engine import V6Matcher
from backend.library_match.v6_library import (
    build_daily_v6_library_version,
    current_memory_mb,
    mark_v6_version_in_use,
    prune_old_v6_library_versions,
    read_current_v6_version_dir,
    spawn_low_priority_v6_library_build,
)
from backend.library_match.v7_states import (
    V7BarState,
    compute_v7_buy_tag,
    evaluate_v7_state,
)
from backend.storage.collection_modes import mode_at

log = structlog.get_logger(__name__)

DAILY_BUILD_MAX_ATTEMPTS = 3
DAILY_BUILD_RETRY_DELAY_SEC = 30 * 60

# --- SQL statements ---

FETCH_ACTIVE_SYMBOLS_SQL = """
SELECT symbol FROM public.bn_symbols
WHERE status = 'active'
ORDER BY symbol ASC
"""

FETCH_COLLECTION_MODES_SQL = """
SELECT symbol, mode, valid_from, valid_to
FROM public.collection_modes
WHERE valid_to IS NULL OR valid_to > $1::timestamptz
"""

FETCH_BAR_PRICE_COVERAGE_SQL = """
SELECT count(*) FILTER (WHERE close IS NOT NULL AND close > 0) AS n_present
FROM bn.market_features_5m
WHERE time = $1::timestamptz
  AND symbol = ANY($2::text[])
"""

FETCH_LATEST_SCAN_BAR_SQL = """
SELECT bar_time FROM bn.live_pick_scans
ORDER BY bar_time DESC
LIMIT 1
"""

FETCH_OPEN_PICKS_SQL = """
SELECT id, symbol, decision_bar, entry_bar, entry_price, has_spot,
       library_version, rule_version, state, pending_missed_bars,
       exit_signal_bar, exit_bar, exit_reason, frozen_base_json,
       matched_cycle_id, matched_symbol, matched_point_at, matched_stage,
       matched_point_idx, matched_report_group, matched_ref_meta,
       switch_count, switch_history, latest_b_raw, latest_w_raw,
       latest_lag_value, latest_lag_behind_count,
       latest_eval_bar, funding_rate_sum,
       entry_low, cycle_over_reached, cycle_ended
FROM bn.live_picks
WHERE state IN ('pending', 'holding')
   OR (state = 'left' AND exit_signal_bar IS NOT NULL AND exit_bar IS NULL)
ORDER BY id ASC
"""

FETCH_WATCHES_SQL = """
SELECT symbol, rule_version, mark_bar, mark_price, watch_low,
       mark_oi, mark_spot_delta, mark_story, dip_seen, dip_bar,
       last_checked_bar, last_state, last_story, last_block_reason,
       last_missing
FROM bn.live_pick_watches
ORDER BY symbol ASC
"""

UPSERT_WATCH_SQL = """
INSERT INTO bn.live_pick_watches (
    symbol, rule_version, mark_bar, mark_price, watch_low,
    mark_oi, mark_spot_delta, mark_story, dip_seen, dip_bar,
    last_checked_bar, last_state, last_story, last_block_reason,
    last_missing, updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10,
    $11, $12, $13, $14,
    $15::jsonb, $16
)
ON CONFLICT (symbol) DO UPDATE SET
    rule_version = EXCLUDED.rule_version,
    mark_bar = EXCLUDED.mark_bar,
    mark_price = EXCLUDED.mark_price,
    watch_low = EXCLUDED.watch_low,
    mark_oi = EXCLUDED.mark_oi,
    mark_spot_delta = EXCLUDED.mark_spot_delta,
    mark_story = EXCLUDED.mark_story,
    dip_seen = EXCLUDED.dip_seen,
    dip_bar = EXCLUDED.dip_bar,
    last_checked_bar = EXCLUDED.last_checked_bar,
    last_state = EXCLUDED.last_state,
    last_story = EXCLUDED.last_story,
    last_block_reason = EXCLUDED.last_block_reason,
    last_missing = EXCLUDED.last_missing,
    updated_at = EXCLUDED.updated_at
"""

DELETE_WATCH_SQL = """
DELETE FROM bn.live_pick_watches WHERE symbol = $1
"""

FETCH_POST_EXIT_PENDING_SQL = """
SELECT id, symbol, exit_bar, post_exit_price_1h, post_exit_price_4h,
       post_exit_price_24h
FROM bn.live_picks
WHERE state = 'left'
  AND exit_bar IS NOT NULL
  AND exit_reason <> 'entry_missing'
  AND (
      post_exit_price_1h IS NULL
      OR post_exit_price_4h IS NULL
      OR post_exit_price_24h IS NULL
  )
ORDER BY exit_bar ASC
LIMIT 200
"""

FETCH_SYMBOL_STATE_SQL = """
SELECT symbol, last_exit_bar, seen_not_buy_since_exit
FROM bn.live_pick_symbol_state
"""

UPSERT_SCAN_SQL = """
INSERT INTO bn.live_pick_scans (
    bar_time, decided_at, library_version, code_commit, rule_version,
    coins_scanned, rise_gate_passed, skipped, missing_kinds, qualified,
    near_misses, duration_ms, status, error
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8::jsonb, $9::jsonb, $10,
    $11::jsonb, $12, $13, $14
)
ON CONFLICT (bar_time) DO UPDATE SET
    decided_at = EXCLUDED.decided_at,
    library_version = EXCLUDED.library_version,
    code_commit = EXCLUDED.code_commit,
    rule_version = EXCLUDED.rule_version,
    coins_scanned = EXCLUDED.coins_scanned,
    rise_gate_passed = EXCLUDED.rise_gate_passed,
    skipped = EXCLUDED.skipped,
    missing_kinds = EXCLUDED.missing_kinds,
    qualified = EXCLUDED.qualified,
    near_misses = EXCLUDED.near_misses,
    duration_ms = EXCLUDED.duration_ms,
    status = EXCLUDED.status,
    error = EXCLUDED.error
"""

INSERT_MISSED_SCAN_SQL = """
INSERT INTO bn.live_pick_scans (
    bar_time, decided_at, library_version, code_commit, rule_version,
    coins_scanned, rise_gate_passed, skipped, missing_kinds, qualified,
    near_misses, duration_ms, status, error
) VALUES (
    $1, $2, $3, $4, $5,
    0, 0, '[]'::jsonb, '[]'::jsonb, 0,
    '[]'::jsonb, 0, 'not_scanned', $6
)
ON CONFLICT (bar_time) DO NOTHING
"""

INSERT_PICK_SQL = """
INSERT INTO bn.live_picks (
    symbol, decision_bar, decided_at, entry_bar, entry_price,
    library_version, code_commit, rule_version, scan_rank,
    median_distance, threshold, closeness,
    entry_dist, entry_t50, entry_worst_kind,
    entry_kind_dists, entry_kind_comparisons, entry_story_facts, entry_report_group,
    kind_comparisons, top3_matches, story_facts,
    matched_cycle_id, matched_symbol, matched_point_at, matched_stage,
    matched_point_idx, matched_report_group, matched_ref_meta,
    has_spot, missing, neighbours, path, state, counts, updated_at,
    watch_route, watch_tag, mark_bar, mark_price, mark_low, entry_low,
    mark_story, buy_story, dip_seen
) VALUES (
    $1, $2, $3, NULL, NULL,
    $4, $5, $6, $7,
    $8, $9, $10,
    $8, $9, $11,
    $12::jsonb, $13::jsonb, $15::jsonb, $21,
    $13::jsonb, $14::jsonb, $15::jsonb,
    $16, $17, $18, $19,
    $20, $21, $22::jsonb,
    $23, $24::jsonb, $14::jsonb, $25::jsonb, 'pending', '{}'::jsonb, $3,
    $26, $27, $28, $29, $30, $31,
    $32, $33, $34
)
ON CONFLICT (symbol, decision_bar) DO NOTHING
RETURNING id
"""

UPDATE_PICK_ENTRY_FILL_SQL = """
UPDATE bn.live_picks
SET entry_bar = $2,
    entry_price = $3,
    frozen_base_json = $4::jsonb,
    state = 'holding',
    pending_missed_bars = 0,
    last_price = $3,
    updated_at = $5
WHERE id = $1
"""

UPDATE_PICK_PENDING_MISSED_SQL = """
UPDATE bn.live_picks
SET pending_missed_bars = $2,
    updated_at = $3
WHERE id = $1
"""

UPDATE_PICK_DROPPED_ENTRY_SQL = """
UPDATE bn.live_picks
SET state = 'left',
    pending_missed_bars = $2,
    exit_bar = $3,
    exit_price = NULL,
    exit_reason = 'entry_missing',
    updated_at = $4
WHERE id = $1
"""

UPDATE_PICK_RULE_CHANGED_SQL = """
UPDATE bn.live_picks
SET state = 'left',
    last_checked_bar = $2,
    last_price = coalesce($3, last_price),
    exit_signal_bar = $2,
    exit_bar = $2,
    exit_price = $3,
    exit_reason = 'rule_changed',
    hold_minutes = $4,
    gross_return_pct = $5,
    funding_rate_sum = coalesce($6, funding_rate_sum),
    net_return_pct = $7,
    updated_at = $8
WHERE id = $1
"""

UPDATE_PICK_HOLD_CHECK_SQL = """
UPDATE bn.live_picks
SET last_checked_bar = $2,
    last_price = $3,
    matched_cycle_id = coalesce($4, matched_cycle_id),
    matched_symbol = coalesce($5, matched_symbol),
    matched_point_at = coalesce($6, matched_point_at),
    matched_stage = coalesce($7, matched_stage),
    matched_point_idx = coalesce($8, matched_point_idx),
    matched_report_group = $9,
    matched_ref_meta = coalesce($10::jsonb, matched_ref_meta),
    switch_count = $11,
    switch_history = $12::jsonb,
    latest_b_value = $13,
    latest_b_raw = $14,
    latest_w_eff = $15,
    latest_w_raw = $16,
    latest_c_line = $17,
    latest_c_whole = $18,
    latest_b_kind = $19,
    latest_d_whole = $20,
    latest_t75_h = $21,
    latest_eval_bar = $22,
    kind_comparisons = CASE
        WHEN $23::jsonb IS NOT NULL AND jsonb_array_length($23::jsonb) > 0
        THEN $23::jsonb ELSE kind_comparisons END,
    story_facts = CASE
        WHEN $24::jsonb IS NOT NULL AND $24::jsonb <> '{}'::jsonb
        THEN $24::jsonb ELSE story_facts END,
    path = coalesce($25::jsonb, path),
    funding_rate_sum = coalesce($26, funding_rate_sum),
    latest_lag_value = $27,
    latest_lag_tau = $28,
    latest_lag_behind_count = $29,
    latest_lag_behind_kinds = $30::jsonb,
    latest_lag_e_k = $31::jsonb,
    cycle_over_reached = $33,
    cycle_ended = $34,
    latest_v7_state = $35,
    latest_v7_story = $36,
    latest_v7_missing = $37::jsonb,
    updated_at = $32
WHERE id = $1
"""

UPDATE_PICK_EXIT_SIGNAL_SQL = """
UPDATE bn.live_picks
SET state = 'left',
    last_checked_bar = $2,
    last_price = $3,
    matched_cycle_id = coalesce($4, matched_cycle_id),
    matched_symbol = coalesce($5, matched_symbol),
    matched_point_at = coalesce($6, matched_point_at),
    matched_stage = coalesce($7, matched_stage),
    matched_point_idx = coalesce($8, matched_point_idx),
    matched_report_group = $9,
    matched_ref_meta = coalesce($10::jsonb, matched_ref_meta),
    switch_count = $11,
    switch_history = $12::jsonb,
    latest_b_value = $13,
    latest_b_raw = $14,
    latest_w_eff = $15,
    latest_w_raw = $16,
    latest_c_line = $17,
    latest_c_whole = $18,
    latest_b_kind = $19,
    latest_d_whole = $20,
    latest_t75_h = $21,
    latest_eval_bar = $22,
    kind_comparisons = CASE
        WHEN $23::jsonb IS NOT NULL AND jsonb_array_length($23::jsonb) > 0
        THEN $23::jsonb ELSE kind_comparisons END,
    story_facts = CASE
        WHEN $24::jsonb IS NOT NULL AND $24::jsonb <> '{}'::jsonb
        THEN $24::jsonb ELSE story_facts END,
    path = coalesce($25::jsonb, path),
    exit_signal_bar = $2,
    exit_reason = $26,
    latest_lag_value = $27,
    latest_lag_tau = $28,
    latest_lag_behind_count = $29,
    latest_lag_behind_kinds = $30::jsonb,
    latest_lag_e_k = $31::jsonb,
    cycle_over_reached = $33,
    cycle_ended = $34,
    latest_v7_state = $35,
    latest_v7_story = $36,
    latest_v7_missing = $37::jsonb,
    updated_at = $32
WHERE id = $1
"""

UPDATE_PICK_EXIT_FILL_SQL = """
UPDATE bn.live_picks
SET exit_bar = $2,
    exit_price = $3,
    last_price = coalesce($3, last_price),
    hold_minutes = $4,
    gross_return_pct = $5,
    funding_rate_sum = coalesce($6, funding_rate_sum),
    net_return_pct = $7,
    exit_delay_bars = $9,
    updated_at = $8
WHERE id = $1
"""

UPDATE_PICK_POST_EXIT_PRICES_SQL = """
UPDATE bn.live_picks
SET post_exit_price_1h = coalesce($2, post_exit_price_1h),
    post_exit_price_4h = coalesce($3, post_exit_price_4h),
    post_exit_price_24h = coalesce($4, post_exit_price_24h),
    updated_at = $5
WHERE id = $1
"""

UPSERT_CHECK_SQL = """
INSERT INTO bn.live_pick_checks (
    pick_id, bar_time, counts, action, price, neighbours,
    hold_minutes, current_cycle_id, current_symbol, current_report_group,
    matched_phase, d_whole, t75_h, w_eff, c_whole, worst_whole_kind,
    b_value, b_raw, c_line, b_breach_kind,
    post_kind_dists, kind_comparisons, post_breach_kinds,
    lag_value, lag_tau, lag_e_k, lag_behind_kinds, story_facts,
    v7_state, v7_story, v7_active, v7_missing
) VALUES (
    $1, $2, '{}'::jsonb, $3, $4, '[]'::jsonb,
    $5, $6, $7, $8,
    $9, $10, $11, $12, $13, $14,
    $15, $16, $17, $18,
    $19::jsonb, $20::jsonb, $21::jsonb,
    $22, $23, $24::jsonb, $25::jsonb, $26::jsonb,
    $27, $28, $29, $30::jsonb
)
ON CONFLICT (pick_id, bar_time) DO UPDATE SET
    action = EXCLUDED.action,
    price = EXCLUDED.price,
    hold_minutes = EXCLUDED.hold_minutes,
    current_cycle_id = EXCLUDED.current_cycle_id,
    current_symbol = EXCLUDED.current_symbol,
    current_report_group = EXCLUDED.current_report_group,
    matched_phase = EXCLUDED.matched_phase,
    d_whole = EXCLUDED.d_whole,
    t75_h = EXCLUDED.t75_h,
    w_eff = EXCLUDED.w_eff,
    c_whole = EXCLUDED.c_whole,
    worst_whole_kind = EXCLUDED.worst_whole_kind,
    b_value = EXCLUDED.b_value,
    b_raw = EXCLUDED.b_raw,
    c_line = EXCLUDED.c_line,
    b_breach_kind = EXCLUDED.b_breach_kind,
    post_kind_dists = EXCLUDED.post_kind_dists,
    kind_comparisons = EXCLUDED.kind_comparisons,
    post_breach_kinds = EXCLUDED.post_breach_kinds,
    lag_value = EXCLUDED.lag_value,
    lag_tau = EXCLUDED.lag_tau,
    lag_e_k = EXCLUDED.lag_e_k,
    lag_behind_kinds = EXCLUDED.lag_behind_kinds,
    story_facts = EXCLUDED.story_facts,
    v7_state = EXCLUDED.v7_state,
    v7_story = EXCLUDED.v7_story,
    v7_active = EXCLUDED.v7_active,
    v7_missing = EXCLUDED.v7_missing
"""

UPSERT_SYMBOL_STATE_SQL = """
INSERT INTO bn.live_pick_symbol_state (
    symbol, last_exit_bar, seen_not_buy_since_exit, updated_at
) VALUES ($1, $2, $3, $4)
ON CONFLICT (symbol) DO UPDATE SET
    last_exit_bar = EXCLUDED.last_exit_bar,
    seen_not_buy_since_exit = EXCLUDED.seen_not_buy_since_exit,
    updated_at = EXCLUDED.updated_at
"""


@dataclass
class WatchState:
    """Persisted V7 WATCH state (survives restart, cleared on buy/cancel)."""

    symbol: str
    rule_version: int
    mark_bar_epoch: int
    mark_price: float
    watch_low: float
    mark_oi: float
    mark_spot_delta: float | None
    mark_story: str
    dip_seen: bool = False
    dip_bar_epoch: int | None = None
    last_checked_bar_epoch: int | None = None
    last_state: str | None = None
    last_story: str | None = None
    last_block_reason: str | None = None
    last_missing: list[str] = field(default_factory=list)


@dataclass
class SymbolBuybackState:
    last_exit_bar_epoch: int | None = None
    seen_not_buy_since_exit: bool = False

    def in_cooldown(self, bar_epoch: int) -> bool:
        if self.last_exit_bar_epoch is None:
            return False
        bars_since = (int(bar_epoch) - int(self.last_exit_bar_epoch)) // BAR_SEC
        return bars_since < BUYBACK_MIN_BARS

    def can_buy(self, bar_epoch: int) -> bool:
        if self.last_exit_bar_epoch is None:
            return True
        bars_since = (int(bar_epoch) - int(self.last_exit_bar_epoch)) // BAR_SEC
        return self.seen_not_buy_since_exit and bars_since >= BUYBACK_MIN_BARS

    def record_exit(self, exit_bar_epoch: int) -> None:
        self.last_exit_bar_epoch = int(exit_bar_epoch)
        self.seen_not_buy_since_exit = False

    def observe_status(self, status_str: str) -> bool:
        """Genuine non-buy scan only (`no_buy` / `rise_gate_failed`)."""
        if self.last_exit_bar_epoch is None or self.seen_not_buy_since_exit:
            return False
        if status_str in (
            "buy",
            "missing_bar",
            "heavy_gaps",
            "late",
            "unclear_no_thresh",
        ) or status_str.startswith(("incomplete:", "unclear_no_thresh:")):
            return False
        self.seen_not_buy_since_exit = True
        return True


@dataclass
class ScanSummary:
    bar_epoch: int
    status: str
    coins_scanned: int
    qualified: int
    skipped_count: int
    duration_ms: int
    rss_mb: float
    library_version: str | None
    rise_gate_passed: int = 0
    missed_bars_recorded: int = 0
    rule_changed_closed: int = 0
    missing_kinds: list[str] = field(default_factory=list)
    error: str | None = None
    buy_symbols: list[str] = field(default_factory=list)
    exit_symbols: list[str] = field(default_factory=list)
    dropped_pending: list[str] = field(default_factory=list)
    watch_marks: list[str] = field(default_factory=list)
    watch_ended: list[str] = field(default_factory=list)
    watch_count: int = 0


def floor_5m_epoch(epoch: int) -> int:
    return (int(epoch) // BAR_SEC) * BAR_SEC


def current_rss_mb() -> float:
    return current_memory_mb()


def write_heartbeat(
    path: Path,
    *,
    bar_epoch: int,
    decided_at: datetime,
    status: str,
    library_version: str | None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "bar_time": datetime.fromtimestamp(bar_epoch, tz=UTC).isoformat(),
        "decided_at": decided_at.astimezone(UTC).isoformat(),
        "decided_at_epoch": int(decided_at.timestamp()),
        "status": status,
        "library_version": library_version,
    }
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def check_heartbeat_file(
    path: Path,
    *,
    now_epoch: int | None = None,
    max_age_seconds: int = HEARTBEAT_STALE_SECONDS,
) -> tuple[bool, str]:
    if not path.exists():
        return False, "heartbeat_missing"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        ts = int(data["decided_at_epoch"])
    except (OSError, ValueError, KeyError, TypeError):
        return False, "heartbeat_corrupt"
    now = int(time.time()) if now_epoch is None else int(now_epoch)
    age = now - ts
    if age > max_age_seconds:
        return False, f"heartbeat_stale_{age}s"
    return True, f"ok_{age}s"


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, allow_nan=False)


def _decode_json(val: Any, default: Any) -> Any:
    if val is None:
        return default
    if isinstance(val, str):
        try:
            return json.loads(val)
        except ValueError:
            return default
    return val


def _parse_iso_dt(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val)
    except ValueError:
        return None


def _replay_watch_gap(
    store: MarketStore,
    coin_idx: int,
    w: WatchState,
    mark_bar_idx: int,
    bar_idx: int,
) -> str | None:
    """Review 2: walk every skipped bar in (last_checked_bar, bar_idx) in order.

    Ends WATCH on missing bar, expiry (>= 288 bars), or cancel (close < L and
    buy1h < 0); notes any dip (close < M and delta < 0). NEVER buys on older bars.
    """
    last_chk_idx = (
        store.time_to_idx(w.last_checked_bar_epoch)
        if w.last_checked_bar_epoch is not None
        else mark_bar_idx
    )
    start_b = max(mark_bar_idx, last_chk_idx) + 1
    if start_b >= bar_idx:
        return None
    for mid_b in range(start_b, bar_idx):
        if mid_b < 0 or mid_b >= store.n_bars:
            return "missing_bar"
        if store.get_bar_present(coin_idx, mid_b) == 0:
            return "missing_bar"
        if mid_b - mark_bar_idx >= V7_WATCH_MAX_BARS:
            return "watch_expired"
        px = store.get_close(coin_idx, mid_b)
        if not (math.isfinite(px) and px > 0.0):
            continue
        buy1h: float | None = None
        delta_now: float | None = None
        if mid_b >= V7_LOOKBACK_BARS - 1:
            deltas = store.get_coin_series(
                "delta_usd", coin_idx, mid_b - V7_LOOKBACK_BARS + 1, mid_b + 1
            )
            if deltas.size > 0 and math.isfinite(float(deltas[-1])):
                delta_now = float(deltas[-1])
            if deltas.size == V7_LOOKBACK_BARS and bool(
                all(math.isfinite(float(x)) for x in deltas)
            ):
                buy1h = float(sum(float(x) for x in deltas))
        if buy1h is not None and px < w.watch_low and buy1h < 0.0:
            return "watch_below_low"
        if (
            not w.dip_seen
            and delta_now is not None
            and px < w.mark_price
            and delta_now < 0.0
        ):
            w.dip_seen = True
            w.dip_bar_epoch = int(store.idx_to_time(mid_b))
    return None


def _find_first_bar_in_window(
    store: MarketStore,
    coin_idx: int,
    after_bar: int,
    max_bar: int,
    max_wait_bars: int,
) -> tuple[int | None, float | None]:
    hi = min(int(max_bar), int(after_bar) + int(max_wait_bars))
    for k in range(int(after_bar) + 1, hi + 1):
        if store.get_bar_present(coin_idx, k) == 1:
            px = store.get_close(coin_idx, k)
            if math.isfinite(px) and px > 0.0:
                return k, float(px)
    return None, None


def compute_funding_rate_sum_pct(
    store: MarketStore,
    coin_idx: int,
    entry_bar_idx: int,
    end_bar_idx: int,
) -> float:
    """R10 #5: signed pct funding settled in `(entry_bar, end_bar]`, + = long pays."""
    if end_bar_idx <= entry_bar_idx or coin_idx < 0:
        return 0.0
    s = max(0, entry_bar_idx + 1)
    e = min(store.n_bars, end_bar_idx + 1)
    if e <= s:
        return 0.0
    fr = store.get_coin_series("funding_rate", coin_idx, s, e)
    fi = store.get_coin_series("funding_interval_hours", coin_idx, s, e)
    total_pct = 0.0
    for off in range(e - s):
        v_fr = float(fr[off])
        v_fi = float(fi[off])
        if not (math.isfinite(v_fr) and math.isfinite(v_fi) and v_fi > 0.0):
            continue
        period_sec = int(round(v_fi)) * 3600
        bar_t = store.idx_to_time(s + off)
        if period_sec > 0 and ((bar_t + BAR_SEC) % period_sec == 0):
            total_pct += v_fr * 100.0
    return round(total_pct, 5)


def compute_trade_returns(
    entry_price: float | None,
    exit_price: float | None,
    funding_rate_sum_pct: float,
) -> tuple[float | None, float | None]:
    """Return `(gross_return_pct, net_return_pct)` with 0.30% fee + funding (R5)."""
    if (
        entry_price is None
        or exit_price is None
        or entry_price <= 0.0
        or exit_price <= 0.0
    ):
        return None, None
    gross = (exit_price / entry_price - 1.0) * 100.0
    net = gross - V6_ROUND_TRIP_FEE_PCT - funding_rate_sum_pct
    return round(gross, 4), round(net, 4)


class LivePicksService:
    """Orchestrates live 5m v6 scanning, holding checks, restarts & DB writes."""

    def __init__(
        self,
        *,
        store: MarketStore,
        library_root: Path,
        heartbeat_path: Path,
        snapshot: LibrarySnapshotHandle | None = None,
        matcher: MatcherProtocol | None = None,
        code_commit: str | None = None,
        n_procs: int = 4,
        database_url: str | None = None,
    ):
        self.store = store
        self.library_root = Path(library_root)
        self.heartbeat_path = Path(heartbeat_path)
        self.matcher: MatcherProtocol = matcher if matcher is not None else V6Matcher()
        self.snapshot: LibrarySnapshotHandle | None = snapshot
        self.n_procs = max(1, min(4, int(n_procs)))
        env_commit = (os.getenv("GIT_COMMIT") or "").strip() or None
        self.code_commit = code_commit if code_commit is not None else env_commit
        self.database_url = database_url
        self._snapshot_lock = asyncio.Lock()
        self._bg_build_proc: asyncio.subprocess.Process | None = None
        self._bg_build_version: str | None = None
        self._build_attempts: dict[str, int] = {}
        self._build_next_retry_at: dict[str, float] = {}
        # Review 7 #10: protect initial snapshot from pruning before first swap
        if self.snapshot is not None and self.snapshot.snapshot_dir is not None:
            mark_v6_version_in_use(self.library_root, self.snapshot.snapshot_dir)

    def close(self) -> None:
        self.matcher.close()

    def load_latest_snapshot_from_disk(self) -> bool:
        found = read_current_v6_version_dir(
            self.library_root, required_rule_version=self.matcher.rule_version
        )
        if found is None:
            return False
        version_bj, v_dir = found
        if (
            self.snapshot is not None
            and self.snapshot.version_bj == version_bj
            and self.snapshot.snapshot_dir == v_dir
        ):
            return False
        new_snap = self.matcher.load_snapshot(
            v_dir, self.store.sym_to_idx, self.store.t0_epoch
        )
        self.matcher.close()
        self.snapshot = new_snap
        mark_v6_version_in_use(self.library_root, v_dir)
        prune_old_v6_library_versions(
            self.library_root, keep_newest=2, in_use_dirs=(v_dir.name,)
        )
        log.info(
            "v6_library_version_loaded",
            library_version=new_snap.version_bj,
            rule_version=new_snap.rule_version,
            n_points=new_snap.n_points,
            t50_spot=new_snap.t50_spot,
            t50_nospot=new_snap.t50_nospot,
            c_spot=new_snap.c_spot,
            c_nospot=new_snap.c_nospot,
        )
        return True

    def _record_build_failure(self, target_bj: str, now_ep: float, detail: str) -> None:
        attempts = self._build_attempts.get(target_bj, 0) + 1
        self._build_attempts[target_bj] = attempts
        if attempts < DAILY_BUILD_MAX_ATTEMPTS:
            self._build_next_retry_at[target_bj] = now_ep + DAILY_BUILD_RETRY_DELAY_SEC
            next_msg = f"retry_in_{DAILY_BUILD_RETRY_DELAY_SEC}s"
        else:
            self._build_next_retry_at[target_bj] = float("inf")
            next_msg = "waiting_next_day"
        log.error(
            "library_match_daily_build_failed",
            target_version=target_bj,
            attempt=attempts,
            max_attempts=DAILY_BUILD_MAX_ATTEMPTS,
            next_action=next_msg,
            error=detail,
            active_version=(
                self.snapshot.version_bj if self.snapshot is not None else None
            ),
        )

    async def maybe_trigger_or_collect_daily_build(
        self,
        *,
        decision_epoch: int,
        database_url: str,
        use_subprocess: bool = True,
        db: Any = None,
        now_epoch: float | None = None,
    ) -> bool:
        now_ep = time.time() if now_epoch is None else float(now_epoch)
        target_bj, target_ep = version_for_decision_time(decision_epoch)

        if (
            self._bg_build_proc is not None
            and self._bg_build_proc.returncode is not None
        ):
            rc = self._bg_build_proc.returncode
            built_v = self._bg_build_version or target_bj
            self._bg_build_proc = None
            self._bg_build_version = None
            if rc == 0:
                self._build_attempts.pop(built_v, None)
                self._build_next_retry_at.pop(built_v, None)
                async with self._snapshot_lock:
                    self.load_latest_snapshot_from_disk()
                return True
            self._record_build_failure(built_v, now_ep, f"returncode={rc}")

        if self.snapshot is not None and self.snapshot.version_bj == target_bj:
            return False
        if self._bg_build_proc is not None:
            return False

        found = read_current_v6_version_dir(
            self.library_root, required_rule_version=self.matcher.rule_version
        )
        if found is not None and found[0] == target_bj:
            async with self._snapshot_lock:
                self.load_latest_snapshot_from_disk()
            return True

        attempts = self._build_attempts.get(target_bj, 0)
        if attempts >= DAILY_BUILD_MAX_ATTEMPTS:
            return False
        if now_ep < self._build_next_retry_at.get(target_bj, 0.0):
            return False

        if use_subprocess:
            self._bg_build_version = target_bj
            self._bg_build_proc = await spawn_low_priority_v6_library_build(
                cache_dir=self.store.cache_dir.parent,
                version_bj=target_bj,
                version_epoch=target_ep,
                database_url=database_url,
            )
            log.info(
                "library_match_daily_build_started",
                target_version=target_bj,
                attempt=attempts + 1,
                pid=self._bg_build_proc.pid,
            )
            return True
        if db is not None:
            try:
                await build_daily_v6_library_version(
                    db,
                    self.store,
                    library_root=self.library_root,
                    version_bj=target_bj,
                    version_epoch=target_ep,
                    n_threads=self.n_procs,
                )
                self._build_attempts.pop(target_bj, None)
                self._build_next_retry_at.pop(target_bj, None)
                async with self._snapshot_lock:
                    self.load_latest_snapshot_from_disk()
                return True
            except Exception as exc:
                self._record_build_failure(
                    target_bj, now_ep, f"{type(exc).__name__}: {exc}"
                )
        return False

    async def wait_for_bar_ready(
        self,
        db: Any,
        bar_epoch: int,
        eligible_symbols: Sequence[str],
        *,
        max_wait_sec: float = RATIOS_MAX_EXTRA_WAIT_SEC,
        poll_interval_sec: float = 3.0,
    ) -> tuple[float, int]:
        if not eligible_symbols:
            return 0.0, 0
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        deadline = time.monotonic() + max(0.0, float(max_wait_sec))
        n_active = len(eligible_symbols)
        while True:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                row = await conn.fetchrow(
                    FETCH_BAR_PRICE_COVERAGE_SQL, bar_dt, list(eligible_symbols)
                )
            n_present = int(row["n_present"] or 0) if row is not None else 0
            cov = n_present / float(n_active)
            if cov >= MIN_BAR_COVERAGE_RATIO:
                return cov, n_present
            rem = deadline - time.monotonic()
            if rem <= 0:
                return cov, n_present
            await asyncio.sleep(min(poll_interval_sec, rem))

    def _build_open_pick_state_from_row(
        self, r: Mapping[str, Any]
    ) -> OpenPickState | None:
        """Reconstruct `OpenPickState` purely from persisted DB row (restart-safe!)."""
        sym = str(r["symbol"])
        cidx = self.store.sym_to_idx.get(sym)
        entry_ep = _to_epoch(r.get("entry_bar"))
        dec_ep = _to_epoch(r.get("decision_bar"))
        entry_px_raw = r.get("entry_price")
        if cidx is None or entry_ep is None or dec_ep is None or entry_px_raw is None:
            return None
        fb = _decode_json(r.get("frozen_base_json"), {})
        if not isinstance(fb, dict):
            fb = {}
        sw_hist = _decode_json(r.get("switch_history"), [])
        if not isinstance(sw_hist, list):
            sw_hist = []
        left_cids = [
            int(sw["from_cycle_id"])
            for sw in sw_hist
            if isinstance(sw, dict) and sw.get("from_cycle_id") is not None
        ]
        ref_meta = _decode_json(r.get("matched_ref_meta"), None)
        if not isinstance(ref_meta, dict):
            ref_meta = None
        pt_at_raw = r.get("matched_point_at")
        pt_at_iso = (
            pt_at_raw.astimezone(UTC).isoformat()
            if isinstance(pt_at_raw, datetime)
            else (str(pt_at_raw) if pt_at_raw else None)
        )
        return OpenPickState(
            pick_id=int(r["id"]),
            symbol=sym,
            coin_idx=cidx,
            decision_bar_epoch=int(dec_ep),
            entry_bar_epoch=int(entry_ep),
            entry_price=float(entry_px_raw),
            has_spot=bool(r.get("has_spot")),
            library_version=str(r.get("library_version") or ""),
            rule_version=int(r.get("rule_version") or self.matcher.rule_version),
            frozen_base=fb,
            current_cycle_id=(
                int(r["matched_cycle_id"])
                if r.get("matched_cycle_id") is not None
                else None
            ),
            current_symbol=(
                str(r["matched_symbol"]) if r.get("matched_symbol") else None
            ),
            current_point_at=pt_at_iso,
            current_point_idx=(
                int(r["matched_point_idx"])
                if r.get("matched_point_idx") is not None
                else None
            ),
            current_stage=str(r.get("matched_stage") or "rising"),
            current_report_group=(
                str(r["matched_report_group"])
                if r.get("matched_report_group")
                else None
            ),
            matched_ref_meta=ref_meta,
            switch_count=int(r.get("switch_count") or 0),
            switch_history=sw_hist,
            left_cycle_ids=left_cids,
            prev_b_raw=(
                float(r["latest_b_raw"]) if r.get("latest_b_raw") is not None else None
            ),
            prev_w_raw=(
                float(r["latest_w_raw"]) if r.get("latest_w_raw") is not None else None
            ),
            prev_lag_value=(
                float(r["latest_lag_value"])
                if r.get("latest_lag_value") is not None
                else None
            ),
            prev_lag_behind_count=int(r.get("latest_lag_behind_count") or 0),
            prev_eval_bar_epoch=_to_epoch(r.get("latest_eval_bar")),
            entry_low=(
                float(r["entry_low"]) if r.get("entry_low") is not None else None
            ),
            cycle_over_reached=bool(r.get("cycle_over_reached", False)),
            cycle_ended=bool(r.get("cycle_ended", False)),
        )

    async def _record_failed_scan(
        self,
        db: Any,
        *,
        bar_dt: datetime,
        decided_at: datetime,
        lib_ver: str | None,
        dur_ms: int,
        err_msg: str,
    ) -> None:
        short_err = err_msg[:240]
        params = (
            bar_dt,
            decided_at,
            lib_ver,
            self.code_commit,
            self.matcher.rule_version,
            0,
            0,
            "[]",
            "[]",
            0,
            "[]",
            dur_ms,
            "failed",
            short_err,
        )
        try:
            async with db_transaction(db) as conn:
                await conn.execute(UPSERT_SCAN_SQL, *params)
            return
        except Exception:
            pass
        if self.database_url:
            try:
                conn = await asyncpg.connect(self.database_url)
                try:
                    await conn.execute(UPSERT_SCAN_SQL, *params)
                finally:
                    await conn.close()
            except Exception:
                log.exception("library_match_record_failed_scan_error")

    async def run_scan(
        self,
        db: Any,
        bar_epoch: int,
        *,
        now: datetime | None = None,
        skip_wait: bool = False,
        refresh_store: bool = True,
        active_symbols_override: Sequence[str] | None = None,
        collection_modes_override: Sequence[Mapping[str, Any]] | None = None,
    ) -> ScanSummary:
        t0 = time.perf_counter()
        bar_epoch = floor_5m_epoch(bar_epoch)
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        decided_at = (now or datetime.now(tz=UTC)).astimezone(UTC)
        try:
            return await self._run_scan_inner(
                db,
                bar_epoch=bar_epoch,
                bar_dt=bar_dt,
                decided_at=decided_at,
                t0=t0,
                skip_wait=skip_wait,
                refresh_store=refresh_store,
                active_symbols_override=active_symbols_override,
                collection_modes_override=collection_modes_override,
            )
        except Exception as exc:
            dur_ms = int((time.perf_counter() - t0) * 1000)
            lib_ver = self.snapshot.version_bj if self.snapshot is not None else None
            err_msg = f"{type(exc).__name__}: {str(exc)[:200]}"
            log.exception(
                "library_match_scan_failed",
                bar_time=bar_dt.isoformat(),
                error=err_msg,
            )
            await self._record_failed_scan(
                db,
                bar_dt=bar_dt,
                decided_at=decided_at,
                lib_ver=lib_ver,
                dur_ms=dur_ms,
                err_msg=err_msg,
            )
            return ScanSummary(
                bar_epoch=bar_epoch,
                status="failed",
                coins_scanned=0,
                qualified=0,
                skipped_count=0,
                duration_ms=dur_ms,
                rss_mb=current_rss_mb(),
                library_version=lib_ver,
                error=err_msg,
            )

    async def _run_scan_inner(
        self,
        db: Any,
        *,
        bar_epoch: int,
        bar_dt: datetime,
        decided_at: datetime,
        t0: float,
        skip_wait: bool,
        refresh_store: bool,
        active_symbols_override: Sequence[str] | None,
        collection_modes_override: Sequence[Mapping[str, Any]] | None,
    ) -> ScanSummary:
        decision_time = bar_epoch + DECISION_DELAY_SEC
        rule_v = self.matcher.rule_version

        # 1. Active symbols & collection modes
        if active_symbols_override is not None:
            active_symbols = sorted(str(s) for s in active_symbols_override)
        else:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await conn.fetch(FETCH_ACTIVE_SYMBOLS_SQL)
            active_symbols = [str(r["symbol"]) for r in rows]

        if collection_modes_override is not None:
            cm_rows = list(collection_modes_override)
        else:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                cm_rows = list(await conn.fetch(FETCH_COLLECTION_MODES_SQL, bar_dt))

        skipped: list[dict[str, str]] = []
        eligible_symbols: list[str] = []
        for sym in active_symbols:
            cm = mode_at(cm_rows, sym, bar_dt)
            if cm in ("candles_only", "reference"):
                reason = (
                    f"excluded_major,collection_mode_{cm}"
                    if sym in EXCLUDED_SYMBOLS
                    else f"collection_mode_{cm}"
                )
                skipped.append({"symbol": sym, "reason": reason})
                continue
            if sym in EXCLUDED_SYMBOLS:
                skipped.append({"symbol": sym, "reason": "excluded_major"})
                continue
            eligible_symbols.append(sym)

        # 2. Downtime missed bars
        missed_bars: list[int] = []
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            last_bar_dt = await conn.fetchval(FETCH_LATEST_SCAN_BAR_SQL)
        last_bar_ep = _to_epoch(last_bar_dt)
        if last_bar_ep is not None and bar_epoch - last_bar_ep > BAR_SEC:
            cur = last_bar_ep + BAR_SEC
            while cur < bar_epoch:
                missed_bars.append(cur)
                cur += BAR_SEC

        # 3. Wait for price coverage >= 90%
        if not skip_wait and eligible_symbols:
            cov, n_present = await self.wait_for_bar_ready(
                db, bar_epoch, eligible_symbols
            )
        else:
            cov = 1.0
            n_present = len(eligible_symbols)

        # 4. Sync disk day files + refresh last 2 hours
        if refresh_store:
            changed_disk_days = self.store.sync_from_disk_if_changed()
            upd = await self.store.refresh_before_scan(db, bar_epoch)
            if upd.new_symbols or changed_disk_days:
                async with self._snapshot_lock:
                    if self.snapshot is not None:
                        self.matcher.close()
                        if self.snapshot.snapshot_dir is not None:
                            self.snapshot = self.matcher.load_snapshot(
                                self.snapshot.snapshot_dir,
                                self.store.sym_to_idx,
                                self.store.t0_epoch,
                            )

        bar_idx = self.store.time_to_idx(bar_epoch)
        if skip_wait and eligible_symbols:
            n_present = sum(
                1
                for s in eligible_symbols
                if s in self.store.sym_to_idx
                and self.store.get_bar_present(self.store.sym_to_idx[s], bar_idx) == 1
            )
            cov = n_present / float(len(eligible_symbols))

        # 5. Late scan gate (< 90% coverage)
        if eligible_symbols and cov < MIN_BAR_COVERAGE_RATIO:
            late_lib_ver = (
                self.snapshot.version_bj if self.snapshot is not None else None
            )
            err_msg = (
                f"5m price coverage {n_present}/{len(eligible_symbols)} "
                f"({cov * 100:.1f}%) < 90%"
            )
            dur_ms = int((time.perf_counter() - t0) * 1000)
            async with db_transaction(db) as conn:
                for mb in missed_bars:
                    await conn.execute(
                        INSERT_MISSED_SCAN_SQL,
                        datetime.fromtimestamp(mb, tz=UTC),
                        decided_at,
                        late_lib_ver,
                        self.code_commit,
                        rule_v,
                        "downtime_missed_bar",
                    )
                await conn.execute(
                    UPSERT_SCAN_SQL,
                    bar_dt,
                    decided_at,
                    late_lib_ver,
                    self.code_commit,
                    rule_v,
                    0,
                    0,
                    _json_dumps(skipped),
                    _json_dumps(["price"]),
                    0,
                    "[]",
                    dur_ms,
                    "late",
                    err_msg,
                )
            rss = current_rss_mb()
            write_heartbeat(
                self.heartbeat_path,
                bar_epoch=bar_epoch,
                decided_at=decided_at,
                status="late",
                library_version=late_lib_ver,
            )
            return ScanSummary(
                bar_epoch=bar_epoch,
                status="late",
                coins_scanned=0,
                qualified=0,
                skipped_count=len(skipped),
                duration_ms=dur_ms,
                rss_mb=rss,
                library_version=late_lib_ver,
                missed_bars_recorded=len(missed_bars),
                missing_kinds=["price"],
                error=err_msg,
            )

        # 6. Load open picks, persisted WATCHes, post-exit follow-up & buy-back state
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            open_rows = list(await conn.fetch(FETCH_OPEN_PICKS_SQL))
            watch_rows = list(await conn.fetch(FETCH_WATCHES_SQL))
            sym_state_rows = list(await conn.fetch(FETCH_SYMBOL_STATE_SQL))
            post_exit_rows = list(await conn.fetch(FETCH_POST_EXIT_PENDING_SQL))

        buyback_state: dict[str, SymbolBuybackState] = {}
        for r in sym_state_rows:
            buyback_state[str(r["symbol"])] = SymbolBuybackState(
                last_exit_bar_epoch=_to_epoch(r["last_exit_bar"]),
                seen_not_buy_since_exit=bool(r["seen_not_buy_since_exit"]),
            )
        dirty_buyback_syms: set[str] = set()

        watches: dict[str, WatchState] = {}
        watch_upserts: dict[str, WatchState] = {}
        watch_deletes: set[str] = set()
        watch_marks: list[str] = []
        watch_ended: list[str] = []

        for wr in watch_rows:
            wsym = str(wr["symbol"])
            w_rv = int(wr.get("rule_version") or 0)
            mb_ep = _to_epoch(wr.get("mark_bar"))
            if w_rv != rule_v or mb_ep is None:
                watch_deletes.add(wsym)
                continue
            miss_raw = _decode_json(wr.get("last_missing"), [])
            watches[wsym] = WatchState(
                symbol=wsym,
                rule_version=w_rv,
                mark_bar_epoch=int(mb_ep),
                mark_price=float(wr["mark_price"]),
                watch_low=float(wr["watch_low"]),
                mark_oi=float(wr["mark_oi"]),
                mark_spot_delta=(
                    float(wr["mark_spot_delta"])
                    if wr.get("mark_spot_delta") is not None
                    else None
                ),
                mark_story=str(wr.get("mark_story") or ""),
                dip_seen=bool(wr.get("dip_seen", False)),
                dip_bar_epoch=_to_epoch(wr.get("dip_bar")),
                last_checked_bar_epoch=_to_epoch(wr.get("last_checked_bar")),
                last_state=(str(wr["last_state"]) if wr.get("last_state") else None),
                last_story=(str(wr["last_story"]) if wr.get("last_story") else None),
                last_block_reason=(
                    str(wr["last_block_reason"])
                    if wr.get("last_block_reason")
                    else None
                ),
                last_missing=(
                    [str(x) for x in miss_raw if x]
                    if isinstance(miss_raw, list)
                    else []
                ),
            )

        # 6a. Post-exit 1h / 4h / 24h price updates (R6)
        post_exit_updates: list[
            tuple[int, float | None, float | None, float | None]
        ] = []
        for pr in post_exit_rows:
            pid = int(pr["id"])
            sym = str(pr["symbol"])
            cidx = self.store.sym_to_idx.get(sym)
            ex_ep = _to_epoch(pr.get("exit_bar"))
            if cidx is None or ex_ep is None:
                continue
            ex_bar = self.store.time_to_idx(ex_ep)
            vals: dict[str, float | None] = {"1h": None, "4h": None, "24h": None}
            changed = False
            for lbl, off_b in V6_POST_EXIT_OFFSETS_BARS:
                col_key = f"post_exit_price_{lbl}"
                if pr.get(col_key) is not None:
                    continue
                target_b = ex_bar + off_b
                if bar_idx >= target_b and target_b < self.store.n_bars:
                    if self.store.get_bar_present(cidx, target_b) == 1:
                        px = self.store.get_close(cidx, target_b)
                        if math.isfinite(px) and px > 0.0:
                            vals[lbl] = float(px)
                            changed = True
            if changed:
                post_exit_updates.append((pid, vals["1h"], vals["4h"], vals["24h"]))

        # 6b. Open picks: close old-rule as rule_changed; fill entries/exits
        rule_changed_closes: list[dict[str, Any]] = []
        entry_fills: list[tuple[int, datetime, float, dict[str, Any]]] = []
        dropped_pending: list[tuple[int, int, datetime, str]] = []
        exit_fills: list[dict[str, Any]] = []
        hold_checks: list[dict[str, Any]] = []
        exit_signals: list[dict[str, Any]] = []

        active_syms_now: set[str] = set()
        holding_to_check: list[dict[str, Any]] = []

        for r in open_rows:
            pid = int(r["id"])
            sym = str(r["symbol"])
            st = str(r["state"])
            cidx = self.store.sym_to_idx.get(sym)
            row_rule = r.get("rule_version")

            # Close any old-rule open pick cleanly as `rule_changed`
            if st in ("pending", "holding") and row_rule != rule_v:
                cur_px = (
                    self.store.get_close(cidx, bar_idx)
                    if (
                        cidx is not None
                        and self.store.get_bar_present(cidx, bar_idx) == 1
                    )
                    else None
                )
                if cur_px is not None and not (math.isfinite(cur_px) and cur_px > 0.0):
                    cur_px = None
                entry_ep = _to_epoch(r.get("entry_bar"))
                entry_px = (
                    float(r["entry_price"])
                    if r.get("entry_price") is not None
                    else None
                )
                hold_m = (
                    max(0, (bar_epoch - entry_ep) // 60)
                    if entry_ep is not None
                    else None
                )
                fund_sum = (
                    compute_funding_rate_sum_pct(
                        self.store, cidx, self.store.time_to_idx(entry_ep), bar_idx
                    )
                    if (cidx is not None and entry_ep is not None)
                    else 0.0
                )
                gross_r, net_r = compute_trade_returns(entry_px, cur_px, fund_sum)
                rule_changed_closes.append(
                    {
                        "pick_id": pid,
                        "symbol": sym,
                        "price": cur_px,
                        "hold_minutes": hold_m,
                        "gross_return_pct": gross_r,
                        "funding_rate_sum": fund_sum,
                        "net_return_pct": net_r,
                    }
                )
                log.info(
                    "v7_closed_old_rule_pick",
                    pick_id=pid,
                    symbol=sym,
                    old_rule_version=row_rule,
                    new_rule_version=rule_v,
                )
                continue

            # A) Pending exit fill (Amendment 1 #5: next observed close, delay flagged)
            if st == "left":
                active_syms_now.add(sym)
                sig_ep = _to_epoch(r.get("exit_signal_bar"))
                entry_ep = _to_epoch(r.get("entry_bar"))
                entry_px = (
                    float(r["entry_price"])
                    if r.get("entry_price") is not None
                    else None
                )
                if sig_ep is not None and bar_epoch > sig_ep:
                    sig_bar = self.store.time_to_idx(sig_ep)
                    fill_b, fill_px = (
                        _find_first_bar_in_window(
                            self.store,
                            cidx,
                            sig_bar,
                            bar_idx,
                            V7_EXIT_FILL_MAX_WAIT_BARS,
                        )
                        if cidx is not None
                        else (None, None)
                    )
                    if fill_b is not None and fill_px is not None:
                        fill_ep = self.store.idx_to_time(fill_b)
                        delay_bars = max(0, fill_b - (sig_bar + 1))
                        hold_m = (
                            max(0, (fill_ep - entry_ep) // 60)
                            if entry_ep is not None
                            else None
                        )
                        fund_sum = (
                            compute_funding_rate_sum_pct(
                                self.store,
                                cidx,
                                self.store.time_to_idx(entry_ep),
                                fill_b,
                            )
                            if (cidx is not None and entry_ep is not None)
                            else 0.0
                        )
                        gross_r, net_r = compute_trade_returns(
                            entry_px, fill_px, fund_sum
                        )
                        exit_fills.append(
                            {
                                "pick_id": pid,
                                "symbol": sym,
                                "exit_dt": datetime.fromtimestamp(fill_ep, tz=UTC),
                                "exit_price": fill_px,
                                "hold_minutes": hold_m,
                                "gross_return_pct": gross_r,
                                "funding_rate_sum": fund_sum,
                                "net_return_pct": net_r,
                                "exit_delay_bars": delay_bars,
                            }
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(fill_ep)
                        dirty_buyback_syms.add(sym)
                    elif bar_idx >= sig_bar + V7_EXIT_FILL_MAX_WAIT_BARS:
                        drop_ep = sig_ep + V7_EXIT_FILL_MAX_WAIT_BARS * BAR_SEC
                        hold_m = (
                            max(0, (drop_ep - entry_ep) // 60)
                            if entry_ep is not None
                            else None
                        )
                        exit_fills.append(
                            {
                                "pick_id": pid,
                                "symbol": sym,
                                "exit_dt": datetime.fromtimestamp(drop_ep, tz=UTC),
                                "exit_price": None,
                                "hold_minutes": hold_m,
                                "gross_return_pct": None,
                                "funding_rate_sum": None,
                                "net_return_pct": None,
                                "exit_delay_bars": V7_EXIT_FILL_MAX_WAIT_BARS,
                            }
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(drop_ep)
                        dirty_buyback_syms.add(sym)
                continue

            # B) Pending entry fill (Amendment 1 #5 + Amendment 2 #9):
            #    Entry = close of next bar (dec_bar + 1) ONLY; no such bar = cancelled
            #    immediately; WATCH stays cleared on buy and on cancelled entry.
            if st == "pending":
                dec_ep = _to_epoch(r.get("decision_bar"))
                if dec_ep is not None and bar_epoch > dec_ep:
                    dec_bar = self.store.time_to_idx(dec_ep)
                    target_b = dec_bar + 1
                    fill_px: float | None = None
                    if (
                        cidx is not None
                        and target_b <= bar_idx
                        and target_b < self.store.n_bars
                        and self.store.get_bar_present(cidx, target_b) == 1
                    ):
                        px_raw = self.store.get_close(cidx, target_b)
                        if math.isfinite(px_raw) and px_raw > 0.0:
                            fill_px = float(px_raw)

                    target_ep = dec_ep + BAR_SEC
                    target_dt = datetime.fromtimestamp(target_ep, tz=UTC)
                    if fill_px is not None and cidx is not None:
                        # Amendment 2 #9: freeze ledger base at decision_bar
                        fb = self.matcher.freeze_entry_base(
                            self.store,
                            cidx,
                            dec_bar,
                            dec_ep + DECISION_DELAY_SEC,
                            enforce_completeness=True,
                        )
                        if fb is None:
                            dropped_pending.append((pid, 1, target_dt, sym))
                            watch_deletes.add(sym)
                        else:
                            entry_fills.append((pid, target_dt, fill_px, fb))
                            active_syms_now.add(sym)
                            if bar_idx > target_b:
                                holding_to_check.append(
                                    {
                                        **dict(r),
                                        "entry_bar": target_dt,
                                        "entry_price": fill_px,
                                        "frozen_base_json": fb,
                                    }
                                )
                    else:
                        dropped_pending.append((pid, 1, target_dt, sym))
                        watch_deletes.add(sym)
                else:
                    active_syms_now.add(sym)
                continue

            # C) Holding position (exits checked strictly after entry_bar)
            if st == "holding":
                entry_ep = _to_epoch(r.get("entry_bar"))
                active_syms_now.add(sym)
                if entry_ep is not None and bar_epoch > entry_ep:
                    holding_to_check.append(dict(r))

        # Safety net: active picks never carry a concurrent WATCH row
        for sym in active_syms_now:
            if sym in watches:
                watch_deletes.add(sym)
                watches.pop(sym, None)

        # 7 & 8. Guard snapshot & matcher against concurrent daily swap (Rev 7 #10)
        # Capture `snap` and `lib_ver` ONCE after all waits & DB fetches.
        eval_coin_ids: list[int] = []
        confirm_candidates: list[tuple[int, str, WatchState, V7BarState]] = []
        scan_missing_kinds: set[str] = set()

        async with self._snapshot_lock:
            snap = self.snapshot
            if snap is None:
                raise RuntimeError("no_library_snapshot_available")
            lib_ver = snap.version_bj
            if snap.activity_t is None:
                scan_missing_kinds.add("activity_t")

            for r in holding_to_check:
                pid = int(r["id"])
                sym = str(r["symbol"])
                pos = self._build_open_pick_state_from_row(r)
                if pos is None:
                    log.error(
                        "v7_open_pick_reconstruct_failed", pick_id=pid, symbol=sym
                    )
                    continue
                cidx = pos.coin_idx
                has_bar = self.store.get_bar_present(cidx, bar_idx) == 1
                cur_px = self.store.get_close(cidx, bar_idx) if has_bar else None
                if cur_px is not None and not (math.isfinite(cur_px) and cur_px > 0.0):
                    cur_px = None
                hold_m = max(0, (bar_epoch - pos.entry_bar_epoch) // 60)
                fund_so_far = compute_funding_rate_sum_pct(
                    self.store,
                    cidx,
                    self.store.time_to_idx(pos.entry_bar_epoch),
                    bar_idx,
                )

                chk = self.matcher.check_open_pick(
                    self.store, snap, pos, bar_idx, decision_time
                )
                payload = {
                    "pick_id": pid,
                    "symbol": sym,
                    "price": cur_px,
                    "hold_minutes": hold_m,
                    "funding_rate_sum": fund_so_far,
                    "chk": chk,
                    "pos": pos,
                }
                if chk.exit_reason is not None:
                    exit_signals.append(payload)
                else:
                    hold_checks.append(payload)

            # 8. V7 FLAT -> WATCH -> BUY evaluation on non-active eligible coins
            for sym in eligible_symbols:
                if sym in active_syms_now:
                    continue
                cidx = self.store.sym_to_idx.get(sym)
                if cidx is None:
                    if sym in watches:
                        watch_deletes.add(sym)
                        watch_ended.append(sym)
                    skipped.append({"symbol": sym, "reason": "no_history"})
                    continue

                eval_coin_ids.append(cidx)
                act_t = snap.activity_threshold_for(sym)
                oi_p75 = snap.oi_pull75_for(sym)

                # --- Coin currently in WATCH ---
                if sym in watches:
                    w = watches[sym]
                    mark_bar_idx = self.store.time_to_idx(w.mark_bar_epoch)
                    # Same-bar re-run safety: never buy on mark bar
                    if bar_idx <= mark_bar_idx:
                        continue
                    # Review 2: replay skipped bars in (last_checked_bar, bar_idx)
                    # in order before judging present bar (never buy on older bars)
                    gap_end = _replay_watch_gap(
                        self.store, cidx, w, mark_bar_idx, bar_idx
                    )
                    if gap_end is not None:
                        watch_deletes.add(sym)
                        watch_ended.append(sym)
                        if gap_end != "missing_bar":
                            s_st = buyback_state.get(sym)
                            if s_st is not None and s_st.observe_status("no_buy"):
                                dirty_buyback_syms.add(sym)
                        continue
                    # Amendment 1 #4: missing bar ends WATCH immediately
                    if self.store.get_bar_present(cidx, bar_idx) == 0:
                        watch_deletes.add(sym)
                        watch_ended.append(sym)
                        skipped.append({"symbol": sym, "reason": "missing_bar"})
                        continue

                    v7_st = evaluate_v7_state(
                        self.store,
                        cidx,
                        bar_idx,
                        decision_time,
                        activity_t=act_t,
                        oi_pull75=oi_p75,
                    )
                    # Order in WATCH (Amendment 1 #4):
                    # 1) Expiry (288 bars passed)
                    if bar_idx - mark_bar_idx >= V7_WATCH_MAX_BARS:
                        watch_deletes.add(sym)
                        watch_ended.append(sym)
                        s_st = buyback_state.get(sym)
                        if s_st is not None and s_st.observe_status("no_buy"):
                            dirty_buyback_syms.add(sym)
                        continue
                    # 2) Cancel (close < L with buy1h < 0; runs whenever inputs exist)
                    if (
                        v7_st.close is not None
                        and v7_st.buy1h is not None
                        and v7_st.close < w.watch_low
                        and v7_st.buy1h < 0.0
                    ):
                        watch_deletes.add(sym)
                        watch_ended.append(sym)
                        s_st = buyback_state.get(sym)
                        if s_st is not None and s_st.observe_status("no_buy"):
                            dirty_buyback_syms.add(sym)
                        continue
                    # 3) Dip note (close < M with delta < 0; M and L stay)
                    if (
                        not w.dip_seen
                        and v7_st.close is not None
                        and v7_st.delta is not None
                        and v7_st.close < w.mark_price
                        and v7_st.delta < 0.0
                    ):
                        w.dip_seen = True
                        w.dip_bar_epoch = bar_epoch

                    # 4) Confirm 3a + 3b (SQUEEZE exception uses confirming bar's story)
                    cond_3a = (
                        v7_st.demand_ok is True
                        and v7_st.close is not None
                        and v7_st.close > w.mark_price
                    )
                    cond_3b = cond_3a and (
                        (v7_st.oi is not None and v7_st.oi >= w.mark_oi)
                        or v7_st.demand_story == "SQUEEZE"
                    )
                    if cond_3a and not cond_3b:
                        w.last_checked_bar_epoch = bar_epoch
                        w.last_state = v7_st.state
                        w.last_story = v7_st.story
                        w.last_missing = list(v7_st.demand_missing)
                        w.last_block_reason = "oi_below_mark"
                        watch_upserts[sym] = w
                    elif cond_3b:
                        if v7_st.prior12_low is None:
                            w.last_checked_bar_epoch = bar_epoch
                            w.last_state = v7_st.state
                            w.last_story = v7_st.story
                            w.last_missing = list(v7_st.demand_missing) + ["entry_low"]
                            w.last_block_reason = "missing:entry_low"
                            watch_upserts[sym] = w
                        else:
                            confirm_candidates.append((cidx, sym, w, v7_st))
                    else:
                        w.last_checked_bar_epoch = bar_epoch
                        w.last_state = v7_st.state
                        w.last_story = v7_st.story
                        w.last_missing = list(v7_st.demand_missing)
                        w.last_block_reason = (
                            f"missing:{','.join(v7_st.demand_missing)}"
                            if v7_st.demand_ok is None
                            else "wait_confirm"
                        )
                        watch_upserts[sym] = w
                    continue

                # --- Coin currently FLAT ---
                if self.store.get_bar_present(cidx, bar_idx) == 0:
                    skipped.append({"symbol": sym, "reason": "missing_bar"})
                    continue
                s_st = buyback_state.get(sym)
                if s_st is not None and s_st.in_cooldown(bar_epoch):
                    # Amendment 1 #4: No WATCH starts during the 8 h cooldown
                    if s_st.observe_status("no_buy"):
                        dirty_buyback_syms.add(sym)
                    continue

                v7_st = evaluate_v7_state(
                    self.store,
                    cidx,
                    bar_idx,
                    decision_time,
                    activity_t=act_t,
                    oi_pull75=oi_p75,
                )
                if s_st is not None and s_st.observe_status("no_buy"):
                    dirty_buyback_syms.add(sym)

                # FLAT -> WATCH: DEMAND(t) & close > prior12_high (no mark-bar buy)
                if (
                    v7_st.demand_ok is True
                    and v7_st.demand_story is not None
                    and v7_st.close is not None
                    and v7_st.prior12_high is not None
                    and v7_st.prior12_low is not None
                    and v7_st.oi is not None
                    and v7_st.close > v7_st.prior12_high
                ):
                    new_w = WatchState(
                        symbol=sym,
                        rule_version=rule_v,
                        mark_bar_epoch=bar_epoch,
                        mark_price=float(v7_st.close),
                        watch_low=float(v7_st.prior12_low),
                        mark_oi=float(v7_st.oi),
                        mark_spot_delta=v7_st.spot1h,
                        mark_story=v7_st.demand_story,
                        dip_seen=False,
                        dip_bar_epoch=None,
                        last_checked_bar_epoch=bar_epoch,
                        last_state=v7_st.state,
                        last_story=v7_st.demand_story,
                        last_block_reason=None,
                        last_missing=[],
                    )
                    watch_upserts[sym] = new_w
                    watch_marks.append(sym)
                elif v7_st.demand_ok is None and "activity_t" in v7_st.demand_missing:
                    scan_missing_kinds.add("activity_t")

            # 8b. Run V6 library matcher (3c) ONLY for confirming WATCH coins
            if confirm_candidates:
                scan_res = self.matcher.scan_bar(
                    self.store,
                    snap,
                    [c[0] for c in confirm_candidates],
                    bar_idx,
                    decision_time,
                    n_procs=self.n_procs,
                )
            else:
                from backend.library_match.matcher_interface import ScanBarResult

                scan_res = ScanBarResult(
                    picks=[],
                    near_misses=[],
                    statuses={},
                    rise_gate_passed=0,
                    missing_kinds=[],
                )

        for mk in scan_res.missing_kinds:
            scan_missing_kinds.add(mk)

        nm_reason_by_sym: dict[str, str] = {
            nm.symbol: nm.missing for nm in scan_res.near_misses
        }
        cand_by_sym: dict[str, tuple[int, str, WatchState, V7BarState]] = {
            c[1]: c for c in confirm_candidates
        }

        # Preserve dense scan_rank 1..K in matcher's ascending closeness order
        qualified_v7_buys: list[dict[str, Any]] = []
        bought_syms: set[str] = set()
        for ev in scan_res.picks:
            cand = cand_by_sym.get(ev.symbol)
            if cand is None:
                continue
            cidx, sym, w, v7_st = cand
            s_st = buyback_state.get(sym)
            if s_st is not None and not s_st.can_buy(bar_epoch):
                skipped.append({"symbol": sym, "reason": "buyback_cooldown"})
                w.last_checked_bar_epoch = bar_epoch
                w.last_state = v7_st.state
                w.last_story = v7_st.story
                w.last_missing = list(v7_st.demand_missing)
                w.last_block_reason = "buyback_cooldown"
                watch_upserts[sym] = w
                continue

            route = "recovered" if w.dip_seen else "straight"
            tag = compute_v7_buy_tag(self.store, cidx, bar_idx, decision_time, v7_st)
            qualified_v7_buys.append(
                {
                    "ev": ev,
                    "watch_route": route,
                    "watch_tag": tag,
                    "mark_bar": datetime.fromtimestamp(w.mark_bar_epoch, tz=UTC),
                    "mark_price": w.mark_price,
                    "mark_low": w.watch_low,
                    "entry_low": float(v7_st.prior12_low),  # type: ignore[arg-type]
                    "mark_story": w.mark_story,
                    "buy_story": v7_st.demand_story,
                    "dip_seen": w.dip_seen,
                }
            )
            bought_syms.add(sym)
            watch_deletes.add(sym)  # Amendment 2 #9: clear watch on buy!
            watch_upserts.pop(sym, None)

        # Confirming candidates whose 3c failed stay in WATCH with recorded reason
        for cidx, sym, w, v7_st in confirm_candidates:
            if sym in bought_syms or sym in watch_upserts:
                continue
            st_code = scan_res.statuses.get(cidx, "no_buy")
            if st_code in (
                "missing_bar",
                "no_history",
                "heavy_gaps",
                "unclear_no_thresh",
            ) or st_code.startswith(("incomplete:", "unclear_no_thresh:")):
                skipped.append({"symbol": sym, "reason": st_code})
            w.last_checked_bar_epoch = bar_epoch
            w.last_state = v7_st.state
            w.last_story = v7_st.story
            w.last_missing = list(v7_st.demand_missing)
            w.last_block_reason = nm_reason_by_sym.get(sym) or st_code
            watch_upserts[sym] = w

        near_misses_json = [nm.to_dict() for nm in scan_res.near_misses]
        missing_kinds_list = sorted(scan_missing_kinds)
        dur_ms = int((time.perf_counter() - t0) * 1000)

        # 9. Commit scan, watches, picks, checks, post-exit prices & buy-back atomically
        async with db_transaction(db) as conn:
            for mb in missed_bars:
                await conn.execute(
                    INSERT_MISSED_SCAN_SQL,
                    datetime.fromtimestamp(mb, tz=UTC),
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    rule_v,
                    "downtime_missed_bar",
                )
            for pid, p1, p4, p24 in post_exit_updates:
                await conn.execute(
                    UPDATE_PICK_POST_EXIT_PRICES_SQL, pid, p1, p4, p24, decided_at
                )
            for rc in rule_changed_closes:
                await conn.execute(
                    UPDATE_PICK_RULE_CHANGED_SQL,
                    rc["pick_id"],
                    bar_dt,
                    rc["price"],
                    rc["hold_minutes"],
                    rc["gross_return_pct"],
                    rc["funding_rate_sum"],
                    rc["net_return_pct"],
                    decided_at,
                )
                await conn.execute(
                    UPSERT_CHECK_SQL,
                    rc["pick_id"],
                    bar_dt,
                    "exit_rule_changed",
                    rc["price"],
                    rc["hold_minutes"],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "{}",
                    "[]",
                    "[]",
                    None,
                    None,
                    "{}",
                    "[]",
                    "{}",
                    None,
                    None,
                    None,
                    "[]",
                )
            for pid, fill_dt, px, fb in entry_fills:
                await conn.execute(
                    UPDATE_PICK_ENTRY_FILL_SQL,
                    pid,
                    fill_dt,
                    px,
                    _json_dumps(fb),
                    decided_at,
                )
            for pid, missed_n, drop_dt, _ in dropped_pending:
                await conn.execute(
                    UPDATE_PICK_DROPPED_ENTRY_SQL, pid, missed_n, drop_dt, decided_at
                )
            for ef in exit_fills:
                await conn.execute(
                    UPDATE_PICK_EXIT_FILL_SQL,
                    ef["pick_id"],
                    ef["exit_dt"],
                    ef["exit_price"],
                    ef["hold_minutes"],
                    ef["gross_return_pct"],
                    ef["funding_rate_sum"],
                    ef["net_return_pct"],
                    decided_at,
                    ef["exit_delay_bars"],
                )
            for hc in hold_checks:
                chk = hc["chk"]
                pos = hc["pos"]
                kc_json = _json_dumps([k.to_dict() for k in chk.kind_comparisons])
                sf_json = _json_dumps(chk.story_facts)
                v7_miss_json = _json_dumps(chk.v7_missing)
                eval_dt = (
                    datetime.fromtimestamp(chk.eval_bar_epoch, tz=UTC)
                    if chk.eval_bar_epoch is not None
                    else None
                )
                await conn.execute(
                    UPDATE_PICK_HOLD_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    hc["price"],
                    chk.current_cycle_id,
                    chk.current_symbol,
                    _parse_iso_dt(chk.current_point_at),
                    chk.matched_phase,
                    chk.current_point_idx,
                    chk.current_report_group,
                    (
                        _json_dumps(chk.matched_ref_meta)
                        if chk.matched_ref_meta is not None
                        else None
                    ),
                    pos.switch_count,
                    _json_dumps(pos.switch_history),
                    chk.b_value,
                    chk.b_raw,
                    chk.w_eff,
                    chk.w_raw,
                    chk.c_line,
                    chk.c_whole,
                    chk.b_breach_kind,
                    chk.d_whole,
                    chk.t75_h,
                    eval_dt,
                    kc_json,
                    sf_json,
                    _json_dumps(chk.path) if chk.path is not None else None,
                    hc["funding_rate_sum"],
                    chk.lag_value,
                    chk.lag_tau,
                    len(chk.lag_behind_kinds),
                    _json_dumps(chk.lag_behind_kinds),
                    _json_dumps(chk.lag_e_k),
                    decided_at,
                    chk.cycle_over_reached,
                    chk.cycle_ended,
                    chk.v7_state,
                    chk.v7_story,
                    v7_miss_json,
                )
                await conn.execute(
                    UPSERT_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    chk.action,
                    hc["price"],
                    hc["hold_minutes"],
                    chk.current_cycle_id,
                    chk.current_symbol,
                    chk.current_report_group,
                    chk.matched_phase,
                    chk.d_whole,
                    chk.t75_h,
                    chk.w_eff,
                    chk.c_whole,
                    chk.worst_whole_kind,
                    chk.b_value,
                    chk.b_raw,
                    chk.c_line,
                    chk.b_breach_kind,
                    _json_dumps(chk.post_kind_dists),
                    kc_json,
                    _json_dumps(chk.post_breach_kinds),
                    chk.lag_value,
                    chk.lag_tau,
                    _json_dumps(chk.lag_e_k),
                    _json_dumps(chk.lag_behind_kinds),
                    sf_json,
                    chk.v7_state,
                    chk.v7_story,
                    chk.v7_active,
                    v7_miss_json,
                )
            for ex in exit_signals:
                chk = ex["chk"]
                pos = ex["pos"]
                kc_json = _json_dumps([k.to_dict() for k in chk.kind_comparisons])
                sf_json = _json_dumps(chk.story_facts)
                v7_miss_json = _json_dumps(chk.v7_missing)
                eval_dt = (
                    datetime.fromtimestamp(chk.eval_bar_epoch, tz=UTC)
                    if chk.eval_bar_epoch is not None
                    else None
                )
                await conn.execute(
                    UPDATE_PICK_EXIT_SIGNAL_SQL,
                    ex["pick_id"],
                    bar_dt,
                    ex["price"],
                    chk.current_cycle_id,
                    chk.current_symbol,
                    _parse_iso_dt(chk.current_point_at),
                    chk.matched_phase,
                    chk.current_point_idx,
                    chk.current_report_group,
                    (
                        _json_dumps(chk.matched_ref_meta)
                        if chk.matched_ref_meta is not None
                        else None
                    ),
                    pos.switch_count,
                    _json_dumps(pos.switch_history),
                    chk.b_value,
                    chk.b_raw,
                    chk.w_eff,
                    chk.w_raw,
                    chk.c_line,
                    chk.c_whole,
                    chk.b_breach_kind,
                    chk.d_whole,
                    chk.t75_h,
                    eval_dt,
                    kc_json,
                    sf_json,
                    _json_dumps(chk.path) if chk.path is not None else None,
                    chk.exit_reason,
                    chk.lag_value,
                    chk.lag_tau,
                    len(chk.lag_behind_kinds),
                    _json_dumps(chk.lag_behind_kinds),
                    _json_dumps(chk.lag_e_k),
                    decided_at,
                    chk.cycle_over_reached,
                    chk.cycle_ended,
                    chk.v7_state,
                    chk.v7_story,
                    v7_miss_json,
                )
                await conn.execute(
                    UPSERT_CHECK_SQL,
                    ex["pick_id"],
                    bar_dt,
                    chk.action,
                    ex["price"],
                    ex["hold_minutes"],
                    chk.current_cycle_id,
                    chk.current_symbol,
                    chk.current_report_group,
                    chk.matched_phase,
                    chk.d_whole,
                    chk.t75_h,
                    chk.w_eff,
                    chk.c_whole,
                    chk.worst_whole_kind,
                    chk.b_value,
                    chk.b_raw,
                    chk.c_line,
                    chk.b_breach_kind,
                    _json_dumps(chk.post_kind_dists),
                    kc_json,
                    _json_dumps(chk.post_breach_kinds),
                    chk.lag_value,
                    chk.lag_tau,
                    _json_dumps(chk.lag_e_k),
                    _json_dumps(chk.lag_behind_kinds),
                    sf_json,
                    chk.v7_state,
                    chk.v7_story,
                    chk.v7_active,
                    v7_miss_json,
                )
            for rank_i, buy_item in enumerate(qualified_v7_buys, 1):
                ev = buy_item["ev"]
                await conn.execute(
                    INSERT_PICK_SQL,
                    ev.symbol,
                    bar_dt,
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    rule_v,
                    rank_i,
                    ev.entry_dist,
                    ev.entry_t50,
                    ev.closeness,
                    ev.entry_worst_kind,
                    _json_dumps(ev.entry_kind_dists),
                    _json_dumps([k.to_dict() for k in ev.kind_comparisons]),
                    _json_dumps([m.to_dict() for m in ev.top3_matches]),
                    _json_dumps(ev.story_facts),
                    ev.matched_cycle_id,
                    ev.matched_symbol,
                    _parse_iso_dt(ev.matched_point_at),
                    ev.matched_stage,
                    ev.matched_point_idx,
                    ev.matched_report_group,
                    (
                        _json_dumps(ev.matched_ref_meta)
                        if ev.matched_ref_meta is not None
                        else None
                    ),
                    ev.has_spot,
                    _json_dumps(ev.missing),
                    _json_dumps(ev.path) if ev.path is not None else None,
                    buy_item["watch_route"],
                    buy_item["watch_tag"],
                    buy_item["mark_bar"],
                    buy_item["mark_price"],
                    buy_item["mark_low"],
                    buy_item["entry_low"],
                    buy_item["mark_story"],
                    buy_item["buy_story"],
                    buy_item["dip_seen"],
                )
            for sym in sorted(watch_deletes):
                await conn.execute(DELETE_WATCH_SQL, sym)
            for sym in sorted(watch_upserts.keys()):
                if sym in watch_deletes:
                    continue
                w = watch_upserts[sym]
                await conn.execute(
                    UPSERT_WATCH_SQL,
                    w.symbol,
                    w.rule_version,
                    datetime.fromtimestamp(w.mark_bar_epoch, tz=UTC),
                    w.mark_price,
                    w.watch_low,
                    w.mark_oi,
                    w.mark_spot_delta,
                    w.mark_story,
                    w.dip_seen,
                    (
                        datetime.fromtimestamp(w.dip_bar_epoch, tz=UTC)
                        if w.dip_bar_epoch is not None
                        else None
                    ),
                    datetime.fromtimestamp(
                        w.last_checked_bar_epoch
                        if w.last_checked_bar_epoch is not None
                        else bar_epoch,
                        tz=UTC,
                    ),
                    w.last_state,
                    w.last_story,
                    w.last_block_reason,
                    _json_dumps(w.last_missing),
                    decided_at,
                )
            for sym in sorted(dirty_buyback_syms):
                s_st = buyback_state[sym]
                await conn.execute(
                    UPSERT_SYMBOL_STATE_SQL,
                    sym,
                    (
                        datetime.fromtimestamp(s_st.last_exit_bar_epoch, tz=UTC)
                        if s_st.last_exit_bar_epoch is not None
                        else None
                    ),
                    s_st.seen_not_buy_since_exit,
                    decided_at,
                )
            await conn.execute(
                UPSERT_SCAN_SQL,
                bar_dt,
                decided_at,
                lib_ver,
                self.code_commit,
                rule_v,
                len(eval_coin_ids),
                scan_res.rise_gate_passed,
                _json_dumps(skipped),
                _json_dumps(missing_kinds_list),
                len(qualified_v7_buys),
                _json_dumps(near_misses_json),
                dur_ms,
                "ok",
                None,
            )

        final_watch_syms = (set(watches.keys()) | set(watch_upserts.keys())) - (
            watch_deletes
        )
        rss = current_rss_mb()
        write_heartbeat(
            self.heartbeat_path,
            bar_epoch=bar_epoch,
            decided_at=decided_at,
            status="ok",
            library_version=lib_ver,
        )
        log.info(
            "library_match_scan",
            bar_time=bar_dt.isoformat(),
            status="ok",
            rule_version=rule_v,
            coins=len(eval_coin_ids),
            watches=len(final_watch_syms),
            watch_marks=len(watch_marks),
            watch_ended=len(watch_ended),
            rise_gate=scan_res.rise_gate_passed,
            qualified=len(qualified_v7_buys),
            rule_changed_closed=len(rule_changed_closes),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
        )
        return ScanSummary(
            bar_epoch=bar_epoch,
            status="ok",
            coins_scanned=len(eval_coin_ids),
            qualified=len(qualified_v7_buys),
            skipped_count=len(skipped),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
            rise_gate_passed=scan_res.rise_gate_passed,
            missed_bars_recorded=len(missed_bars),
            rule_changed_closed=len(rule_changed_closes),
            missing_kinds=missing_kinds_list,
            buy_symbols=[b["ev"].symbol for b in qualified_v7_buys],
            exit_symbols=[ex["symbol"] for ex in exit_signals],
            dropped_pending=[sym for _, _, _, sym in dropped_pending],
            watch_marks=watch_marks,
            watch_ended=watch_ended,
            watch_count=len(final_watch_syms),
        )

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
    PENDING_ENTRY_MAX_MISSED_BARS,
    PENDING_EXIT_MAX_MISSED_BARS,
    RATIOS_MAX_EXTRA_WAIT_SEC,
    UTC,
    V6_POST_EXIT_OFFSETS_BARS,
    V6_ROUND_TRIP_FEE_PCT,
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
    BuyPickResult,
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
       latest_eval_bar, funding_rate_sum
FROM bn.live_picks
WHERE state IN ('pending', 'holding')
   OR (state = 'left' AND exit_signal_bar IS NOT NULL AND exit_bar IS NULL)
ORDER BY id ASC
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
    has_spot, missing, neighbours, path, state, counts, updated_at
) VALUES (
    $1, $2, $3, NULL, NULL,
    $4, $5, $6, $7,
    $8, $9, $10,
    $8, $9, $11,
    $12::jsonb, $13::jsonb, $15::jsonb, $21,
    $13::jsonb, $14::jsonb, $15::jsonb,
    $16, $17, $18, $19,
    $20, $21, $22::jsonb,
    $23, $24::jsonb, $14::jsonb, $25::jsonb, 'pending', '{}'::jsonb, $3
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
    lag_value, lag_tau, lag_e_k, lag_behind_kinds, story_facts
) VALUES (
    $1, $2, '{}'::jsonb, $3, $4, '[]'::jsonb,
    $5, $6, $7, $8,
    $9, $10, $11, $12, $13, $14,
    $15, $16, $17, $18,
    $19::jsonb, $20::jsonb, $21::jsonb,
    $22, $23, $24::jsonb, $25::jsonb, $26::jsonb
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
    story_facts = EXCLUDED.story_facts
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
class SymbolBuybackState:
    last_exit_bar_epoch: int | None = None
    seen_not_buy_since_exit: bool = False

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

        # 6. Load open picks, pending post-exit follow-up rows & buy-back state
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            open_rows = list(await conn.fetch(FETCH_OPEN_PICKS_SQL))
            sym_state_rows = list(await conn.fetch(FETCH_SYMBOL_STATE_SQL))
            post_exit_rows = list(await conn.fetch(FETCH_POST_EXIT_PENDING_SQL))

        buyback_state: dict[str, SymbolBuybackState] = {}
        for r in sym_state_rows:
            buyback_state[str(r["symbol"])] = SymbolBuybackState(
                last_exit_bar_epoch=_to_epoch(r["last_exit_bar"]),
                seen_not_buy_since_exit=bool(r["seen_not_buy_since_exit"]),
            )
        dirty_buyback_syms: set[str] = set()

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
        pending_missed_updates: list[tuple[int, int]] = []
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

            # Close any old-rule open pick cleanly as `rule_changed` (Step 3 req!)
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
                    "v6_closed_old_rule_pick",
                    pick_id=pid,
                    symbol=sym,
                    old_rule_version=row_rule,
                    new_rule_version=rule_v,
                )
                continue

            # A) Pending exit fill (R10 #5 + Rev 7 #8: keep active until exit_bar fills)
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
                            PENDING_EXIT_MAX_MISSED_BARS,
                        )
                        if cidx is not None
                        else (None, None)
                    )
                    if fill_b is not None and fill_px is not None:
                        fill_ep = self.store.idx_to_time(fill_b)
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
                            }
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(fill_ep)
                        dirty_buyback_syms.add(sym)
                    elif bar_idx >= sig_bar + PENDING_EXIT_MAX_MISSED_BARS:
                        drop_ep = sig_ep + PENDING_EXIT_MAX_MISSED_BARS * BAR_SEC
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
                            }
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(drop_ep)
                        dirty_buyback_syms.add(sym)
                continue

            # B) Pending entry fill -> freeze 24h base and persist frozen_base_json!
            if st == "pending":
                dec_ep = _to_epoch(r.get("decision_bar"))
                if dec_ep is not None and bar_epoch > dec_ep:
                    dec_bar = self.store.time_to_idx(dec_ep)
                    fill_b, fill_px = (
                        _find_first_bar_in_window(
                            self.store,
                            cidx,
                            dec_bar,
                            bar_idx,
                            PENDING_ENTRY_MAX_MISSED_BARS,
                        )
                        if cidx is not None
                        else (None, None)
                    )
                    if fill_b is not None and fill_px is not None and cidx is not None:
                        fill_ep = self.store.idx_to_time(fill_b)
                        fill_dt = datetime.fromtimestamp(fill_ep, tz=UTC)
                        # Review 7 #6: freeze at decision_bar (0-bar shift vs library),
                        # while pick entry_bar / entry_price stay at entry fill_b.
                        fb = self.matcher.freeze_entry_base(
                            self.store,
                            cidx,
                            dec_bar,
                            dec_ep + DECISION_DELAY_SEC,
                            enforce_completeness=True,
                        )
                        if fb is None:
                            missed_n = min(
                                PENDING_ENTRY_MAX_MISSED_BARS,
                                max(1, fill_b - dec_bar),
                            )
                            dropped_pending.append((pid, missed_n, fill_dt, sym))
                        else:
                            entry_fills.append((pid, fill_dt, fill_px, fb))
                            active_syms_now.add(sym)
                            if bar_idx > fill_b:
                                holding_to_check.append(
                                    {
                                        **dict(r),
                                        "entry_bar": fill_dt,
                                        "entry_price": fill_px,
                                        "frozen_base_json": fb,
                                    }
                                )
                    elif bar_idx >= dec_bar + PENDING_ENTRY_MAX_MISSED_BARS:
                        drop_ep = dec_ep + PENDING_ENTRY_MAX_MISSED_BARS * BAR_SEC
                        dropped_pending.append(
                            (
                                pid,
                                PENDING_ENTRY_MAX_MISSED_BARS,
                                datetime.fromtimestamp(drop_ep, tz=UTC),
                                sym,
                            )
                        )
                    else:
                        missed_n = min(
                            PENDING_ENTRY_MAX_MISSED_BARS, max(1, bar_idx - dec_bar)
                        )
                        pending_missed_updates.append((pid, missed_n))
                        active_syms_now.add(sym)
                else:
                    active_syms_now.add(sym)
                continue

            # C) Holding position
            if st == "holding":
                entry_ep = _to_epoch(r.get("entry_bar"))
                active_syms_now.add(sym)
                if entry_ep is not None and bar_epoch > entry_ep:
                    holding_to_check.append(dict(r))

        # 7 & 8. Guard snapshot & matcher against concurrent daily swap (Rev 7 #10)
        # Capture `snap` and `lib_ver` ONCE after all waits & DB fetches.
        async with self._snapshot_lock:
            snap = self.snapshot
            if snap is None:
                raise RuntimeError("no_library_snapshot_available")
            lib_ver = snap.version_bj

            for r in holding_to_check:
                pid = int(r["id"])
                sym = str(r["symbol"])
                pos = self._build_open_pick_state_from_row(r)
                if pos is None:
                    log.error(
                        "v6_open_pick_reconstruct_failed", pick_id=pid, symbol=sym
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
                    # Review 7 #8: keep sym in active_syms_now on exit_signal bar;
                    # record_exit runs only when exit_bar fills/drops.
                    exit_signals.append(payload)
                else:
                    hold_checks.append(payload)

            # 8. Scan non-active eligible coins through MatcherProtocol
            scan_coin_ids: list[int] = []
            for sym in eligible_symbols:
                if sym in active_syms_now:
                    continue
                cidx = self.store.sym_to_idx.get(sym)
                if cidx is None:
                    skipped.append({"symbol": sym, "reason": "no_history"})
                    continue
                scan_coin_ids.append(cidx)

            scan_res = self.matcher.scan_bar(
                self.store,
                snap,
                scan_coin_ids,
                bar_idx,
                decision_time,
                n_procs=self.n_procs,
            )

        for cidx, st in scan_res.statuses.items():
            sym = self.store.symbols[cidx]
            if st in (
                "missing_bar",
                "no_history",
                "heavy_gaps",
                "unclear_no_thresh",
            ) or st.startswith(("incomplete:", "unclear_no_thresh:")):
                skipped.append({"symbol": sym, "reason": st})
            s_st = buyback_state.get(sym)
            if s_st is not None and s_st.observe_status(st):
                dirty_buyback_syms.add(sym)

        # Apply buy-back cooldown, preserving dense scan_rank 1..K (R4)
        qualified_buys: list[BuyPickResult] = []
        for ev in scan_res.picks:
            s_st = buyback_state.get(ev.symbol)
            if s_st is not None and not s_st.can_buy(bar_epoch):
                skipped.append({"symbol": ev.symbol, "reason": "buyback_cooldown"})
                continue
            qualified_buys.append(ev)

        near_misses_json = [nm.to_dict() for nm in scan_res.near_misses]
        dur_ms = int((time.perf_counter() - t0) * 1000)

        # 9. Commit scan, picks, checks, post-exit prices & buy-back in ONE transaction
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
            for pid, missed_n in pending_missed_updates:
                await conn.execute(
                    UPDATE_PICK_PENDING_MISSED_SQL, pid, missed_n, decided_at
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
                )
            for hc in hold_checks:
                chk = hc["chk"]
                pos = hc["pos"]
                kc_json = _json_dumps([k.to_dict() for k in chk.kind_comparisons])
                sf_json = _json_dumps(chk.story_facts)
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
                )
            for ex in exit_signals:
                chk = ex["chk"]
                pos = ex["pos"]
                kc_json = _json_dumps([k.to_dict() for k in chk.kind_comparisons])
                sf_json = _json_dumps(chk.story_facts)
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
                )
            for rank_i, ev in enumerate(qualified_buys, 1):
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
                len(scan_coin_ids),
                scan_res.rise_gate_passed,
                _json_dumps(skipped),
                _json_dumps(scan_res.missing_kinds),
                len(qualified_buys),
                _json_dumps(near_misses_json),
                dur_ms,
                "ok",
                None,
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
            coins=len(scan_coin_ids),
            rise_gate=scan_res.rise_gate_passed,
            qualified=len(qualified_buys),
            rule_changed_closed=len(rule_changed_closes),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
        )
        return ScanSummary(
            bar_epoch=bar_epoch,
            status="ok",
            coins_scanned=len(scan_coin_ids),
            qualified=len(qualified_buys),
            skipped_count=len(skipped),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
            rise_gate_passed=scan_res.rise_gate_passed,
            missed_bars_recorded=len(missed_bars),
            rule_changed_closed=len(rule_changed_closes),
            missing_kinds=list(scan_res.missing_kinds),
            buy_symbols=[ev.symbol for ev in qualified_buys],
            exit_symbols=[ex["symbol"] for ex in exit_signals],
            dropped_pending=[sym for _, _, _, sym in dropped_pending],
        )

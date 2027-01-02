"""V8 "failed rebound, short" live service (RECORD ONLY, no orders).

Runs every closed 5m bar using the shared ``MarketStore``, ``DECISION_DELAY_SEC``,
heartbeat, and atomic DB persistence in ``bn.v8_trades`` and ``bn.v8_scans``.

Guarantees:
  - Zero exchange keys, zero exchange clients, zero imports from trading.
  - V7 tables (``bn.live_picks*``) are untouched; no new V7 watches or picks.
  - No daily library build is ever started.
  - Restart replays missed closed bars in strict chronological order for OPEN
    and PENDING_EXIT trades (and active shadow lines), flagging late exits,
    and NEVER opens new entries on missed bars.
  - One active trade per symbol (``pending_entry | open | pending_exit``),
    committed atomically per bar.
  - Settled funding fetched from ``public.bn_funding`` for
    ``fill_time < settlement_time <= exit_time`` (positive rate = short receives).
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    EXCLUDED_SYMBOLS,
    MIN_BAR_COVERAGE_RATIO,
    RATIOS_MAX_EXTRA_WAIT_SEC,
    UTC,
    V8_FEE_ROUND_TRIP_PCT,
    V8_FIRST_DECISION_BAR,
    V8_LOW_WIN,
    V8_MIN_PUMP_RATIO,
    V8_RULE_VERSION,
    V8_SHORT_WIN,
)
from backend.library_match.db import db_transaction
from backend.library_match.service import (
    FETCH_ACTIVE_SYMBOLS_SQL,
    FETCH_BAR_PRICE_COVERAGE_SQL,
    FETCH_COLLECTION_MODES_SQL,
    current_rss_mb,
    write_heartbeat,
)
from backend.library_match.store import (
    DEFAULT_STATEMENT_TIMEOUT_SQL,
    MarketStore,
    _to_epoch,
)
from backend.library_match.v8_short import (
    compute_high_low_at_bar,
    compute_short_returns,
    eval_exit,
    extract_store_v8_window,
    has_pump_reset_since,
    scan_v8_bar_arrays,
)
from backend.library_match.v8_text import build_v8_entry_reason_text
from backend.storage.collection_modes import mode_at

log = structlog.get_logger(__name__)

FETCH_BN_OKX_INFO_SQL = """
SELECT symbol, status, okx_symbol, okx_price_mult, okx_checked_at
FROM public.bn_symbols
WHERE symbol = ANY($1::text[])
"""

V8_OKX_MAPPING_MAX_AGE = timedelta(hours=3)


def _parse_positive_int_opt(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    try:
        iv = int(value)
    except (TypeError, ValueError):
        return None
    return iv if iv > 0 and float(value) == float(iv) else None


def classify_bn_symbol_okx(
    row: Mapping[str, Any] | None,
    now: datetime,
) -> dict[str, Any]:
    """Classify a ``public.bn_symbols`` row for V8 entry/near-miss recording.

    Returns ``okx_symbol``, ``okx_price_mult``, ``okx_checked_at`` (ISO UTC or
    None), and ``okx_status`` in ``{'ok', 'not_on_okx', 'unknown'}``.
    """
    if row is None or not isinstance(row, Mapping) or row.get("status") != "active":
        return {
            "okx_symbol": None,
            "okx_price_mult": None,
            "okx_checked_at": None,
            "okx_status": "unknown",
        }
    now_utc = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
    checked_at = row.get("okx_checked_at")
    checked_iso: str | None = None
    is_fresh = False
    if isinstance(checked_at, datetime):
        checked_utc = (
            checked_at.replace(tzinfo=UTC)
            if checked_at.tzinfo is None
            else checked_at.astimezone(UTC)
        )
        checked_iso = checked_utc.isoformat()
        is_fresh = (now_utc - checked_utc) <= V8_OKX_MAPPING_MAX_AGE

    raw_okx = row.get("okx_symbol")
    okx_sym = raw_okx.strip() if isinstance(raw_okx, str) and raw_okx.strip() else None
    okx_mult = _parse_positive_int_opt(row.get("okx_price_mult"))

    if not is_fresh:
        status = "unknown"
    elif okx_sym is None:
        status = "not_on_okx"
    elif okx_mult is None:
        status = "unknown"
    else:
        status = "ok"
    return {
        "okx_symbol": okx_sym,
        "okx_price_mult": okx_mult,
        "okx_checked_at": checked_iso,
        "okx_status": status,
    }


# --- SQL statements ---

FETCH_LATEST_V8_SCAN_BAR_SQL = """
SELECT bar_time FROM bn.v8_scans
ORDER BY bar_time DESC
LIMIT 1
"""

FETCH_LATEST_OK_V8_SCAN_BAR_SQL = """
SELECT bar_time FROM bn.v8_scans
WHERE status IN ('ok', 'late')
ORDER BY bar_time DESC
LIMIT 1
"""

FETCH_ACTIVE_V8_TRADES_SQL = """
SELECT id, symbol, rule_version, state, decision_bar, decision_close,
       entry_bar, entry_price, high_48h, high_48h_bar, low_72h, low_72h_bar,
       pump_ratio, weak_k_bar, rebound_high, rebound_gap_pct,
       shadow_rebound_high, entry_features, last_checked_bar, last_price,
       max_close_held, min_close_held, last_unknown_reasons,
       exit_signal_bar, exit_reason, exit_late, exit_bar, exit_price,
       exit_delay_bars, hold_minutes, funding_pct, funding_resolved,
       funding_settlements, pump_reset_seen, pump_reset_bar,
       shadow_state, shadow_last_checked_bar, shadow_exit_signal_bar,
       shadow_exit_reason, shadow_exit_bar, shadow_exit_price,
       entry_cycle_id, entry_cycle_status, entry_cycle_phase,
       cycle_id, cycle_status, cycle_phase
FROM bn.v8_trades
WHERE state IN ('pending_entry', 'open', 'pending_exit')
   OR shadow_state IN ('open', 'pending_exit')
   OR (state = 'closed' AND funding_resolved = FALSE)
ORDER BY id ASC
"""

FETCH_LAST_CLOSED_BY_SYMBOL_SQL = """
SELECT DISTINCT ON (symbol)
       id, symbol, high_48h, exit_bar, pump_reset_seen, pump_reset_bar
FROM bn.v8_trades
WHERE state = 'closed'
  AND entry_bar IS NOT NULL
  AND exit_bar IS NOT NULL
ORDER BY symbol, exit_bar DESC, id DESC
"""

FETCH_OPEN_CYCLE_TRADES_SQL = """
SELECT id, symbol, decision_bar, entry_cycle_id, cycle_id, cycle_status
FROM bn.v8_trades
WHERE state IN ('pending_entry', 'open', 'pending_exit', 'closed')
  AND (cycle_status IS NULL OR cycle_status = 'open')
ORDER BY decision_bar DESC
LIMIT 200
"""

UPSERT_V8_SCAN_SQL = """
INSERT INTO bn.v8_scans (
    bar_time, decided_at, rule_version, code_commit, status,
    coins, prefiltered, entries, reason_counts, near_misses,
    duration_ms, error
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9::jsonb, $10::jsonb,
    $11, $12
)
ON CONFLICT (bar_time) DO UPDATE SET
    decided_at = EXCLUDED.decided_at,
    rule_version = EXCLUDED.rule_version,
    code_commit = EXCLUDED.code_commit,
    status = EXCLUDED.status,
    coins = EXCLUDED.coins,
    prefiltered = EXCLUDED.prefiltered,
    entries = EXCLUDED.entries,
    reason_counts = EXCLUDED.reason_counts,
    near_misses = EXCLUDED.near_misses,
    duration_ms = EXCLUDED.duration_ms,
    error = EXCLUDED.error
"""

INSERT_MISSED_V8_SCAN_SQL = """
INSERT INTO bn.v8_scans (
    bar_time, decided_at, rule_version, code_commit, status,
    coins, prefiltered, entries, reason_counts, near_misses,
    duration_ms, error
) VALUES (
    $1, $2, $3, $4, 'not_scanned',
    0, 0, 0, '{}'::jsonb, '[]'::jsonb,
    0, $5
)
ON CONFLICT (bar_time) DO NOTHING
"""

INSERT_V8_TRADE_SQL = """
INSERT INTO bn.v8_trades (
    symbol, rule_version, code_commit, state,
    decision_bar, decided_at, decision_close,
    high_48h, high_48h_bar, low_72h, low_72h_bar,
    pump_ratio, weak_k_bar, rebound_high, shadow_rebound_high,
    entry_features, last_checked_bar, last_price,
    shadow_state,
    entry_cycle_id, entry_cycle_status, entry_cycle_phase,
    cycle_id, cycle_status, cycle_phase,
    updated_at
) VALUES (
    $1, $2, $3, 'pending_entry',
    $4, $5, $6,
    $7, $8, $9, $10,
    $11, $12, $13, $14,
    $15::jsonb, $4, $6,
    'pending',
    $16, $17, $18,
    $16, $17, $18,
    $5
)
ON CONFLICT (symbol, decision_bar) DO NOTHING
RETURNING id
"""

UPDATE_V8_TRADE_ENTRY_FILL_SQL = """
UPDATE bn.v8_trades
SET state = 'open',
    entry_bar = $2,
    entry_price = $3,
    rebound_gap_pct = $4,
    last_checked_bar = $2,
    last_price = $3,
    max_close_held = $3,
    min_close_held = $3,
    shadow_state = 'open',
    shadow_last_checked_bar = $2,
    updated_at = $5
WHERE id = $1
"""

UPDATE_V8_TRADE_CANCELLED_SQL = """
UPDATE bn.v8_trades
SET state = 'cancelled',
    cancel_reason = $2,
    shadow_state = 'cancelled',
    last_checked_bar = $3,
    updated_at = $4
WHERE id = $1
"""

UPDATE_V8_TRADE_OPEN_CHECK_SQL = """
UPDATE bn.v8_trades
SET last_checked_bar = $2,
    last_price = coalesce($3, last_price),
    max_close_held = coalesce($4, max_close_held),
    min_close_held = coalesce($5, min_close_held),
    last_unknown_reasons = $6::jsonb,
    updated_at = $7
WHERE id = $1
"""

UPDATE_V8_TRADE_EXIT_SIGNAL_SQL = """
UPDATE bn.v8_trades
SET state = 'pending_exit',
    last_checked_bar = $2,
    last_price = coalesce($3, last_price),
    max_close_held = coalesce($4, max_close_held),
    min_close_held = coalesce($5, min_close_held),
    last_unknown_reasons = $6::jsonb,
    exit_signal_bar = $7,
    exit_reason = $8,
    exit_late = $9,
    exit_delay_bars = $10,
    updated_at = $11
WHERE id = $1
"""

UPDATE_V8_TRADE_PENDING_EXIT_WAIT_SQL = """
UPDATE bn.v8_trades
SET last_checked_bar = $2,
    exit_delay_bars = $3,
    updated_at = $4
WHERE id = $1
"""

UPDATE_V8_TRADE_EXIT_FILL_SQL = """
UPDATE bn.v8_trades
SET state = 'closed',
    last_checked_bar = $2,
    last_price = $3,
    max_close_held = coalesce($4, max_close_held),
    min_close_held = coalesce($5, min_close_held),
    exit_bar = $2,
    exit_price = $3,
    exit_delay_bars = $6,
    hold_minutes = $7,
    gross_return_pct = $8,
    fee_pct = $9,
    funding_pct = $10,
    funding_resolved = $11,
    funding_settlements = $12::jsonb,
    net_return_pct = $13,
    market_median_ratio = $14,
    market_coin_count = $15,
    market_short_return_pct = $16,
    excess_return_pct = $17,
    updated_at = $18
WHERE id = $1
"""

UPDATE_V8_TRADE_FUNDING_SQL = """
UPDATE bn.v8_trades
SET funding_pct = $2,
    funding_resolved = $3,
    funding_settlements = $4::jsonb,
    net_return_pct = $5,
    updated_at = $6
WHERE id = $1
"""

UPDATE_V8_TRADE_SHADOW_SQL = """
UPDATE bn.v8_trades
SET shadow_state = $2,
    shadow_last_checked_bar = $3,
    shadow_exit_signal_bar = $4,
    shadow_exit_reason = $5,
    shadow_exit_bar = $6,
    shadow_exit_price = $7,
    shadow_gross_return_pct = $8,
    shadow_net_return_pct = $9,
    updated_at = $10
WHERE id = $1
"""

UPDATE_V8_TRADE_PUMP_RESET_SQL = """
UPDATE bn.v8_trades
SET pump_reset_seen = TRUE,
    pump_reset_bar = $2,
    updated_at = $3
WHERE id = $1
"""

UPDATE_V8_TRADE_CYCLE_SQL = """
UPDATE bn.v8_trades
SET cycle_id = $2,
    cycle_status = $3,
    cycle_phase = $4,
    updated_at = $5
WHERE id = $1
"""

CHECK_BN_FUNDING_EXISTS_SQL = "SELECT to_regclass('public.bn_funding') IS NOT NULL"

FETCH_SETTLED_FUNDING_SQL = """
SELECT DISTINCT ON (time) time, funding_rate, rate_type
FROM public.bn_funding
WHERE symbol = $1
  AND rate_type = 'Regular'
  AND time > $2::timestamptz
  AND time <= $3::timestamptz
ORDER BY time ASC, receipt_timestamp DESC
"""

FETCH_SYMBOL_FUNDING_INTERVALS_SQL = """
SELECT symbol, funding_interval_hours
FROM public.bn_symbols
WHERE symbol = ANY($1::text[])
"""

CHECK_LIBRARY_CYCLES_EXISTS_SQL = "SELECT to_regclass('bn.library_cycles') IS NOT NULL"

FETCH_CYCLE_FOR_SYMBOL_SQL = """
SELECT id, status, start_at, trigger_at, extreme_at, end_at
FROM bn.library_cycles
WHERE symbol = $1
  AND direction = 'up'
  AND start_at <= $2::timestamptz + INTERVAL '24 hours'
  AND (end_at IS NULL OR end_at >= $2::timestamptz - INTERVAL '24 hours')
ORDER BY
    CASE
        WHEN start_at <= $2::timestamptz
         AND (end_at IS NULL OR $2::timestamptz <= end_at)
        THEN 0 ELSE 1
    END,
    abs(extract(epoch FROM (coalesce(extreme_at, start_at) - $2::timestamptz))) ASC,
    id DESC
LIMIT 1
"""


@dataclass
class V8ScanSummary:
    bar_epoch: int
    status: str
    coins_scanned: int
    prefiltered: int
    entries: int
    duration_ms: int
    rss_mb: float
    missed_bars_recorded: int = 0
    entry_symbols: list[str] = field(default_factory=list)
    filled_symbols: list[str] = field(default_factory=list)
    cancelled_symbols: list[str] = field(default_factory=list)
    exit_signal_symbols: list[str] = field(default_factory=list)
    closed_symbols: list[str] = field(default_factory=list)
    reason_counts: dict[str, int] = field(default_factory=dict)
    error: str | None = None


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


def _dt(epoch: int) -> datetime:
    return datetime.fromtimestamp(int(epoch), tz=UTC)


def _fin_or_none(val: float | None, ndigits: int | None = None) -> float | None:
    if val is None:
        return None
    f = float(val)
    if not math.isfinite(f):
        return None
    return round(f, ndigits) if ndigits is not None else f


def build_v8_story_words(
    *,
    rise_pct: float | None,
    off_high_pct: float | None,
    oi_24h_pct: float | None,
    funding_rate: float | None,
    basis_last: float | None,
) -> list[str]:
    words: list[str] = ["大涨后回落", "反弹未过前高", "持仓回落", "净卖出"]
    if rise_pct is not None and rise_pct >= 150.0:
        words.append("三天翻倍半以上")
    if off_high_pct is not None and off_high_pct <= -15.0:
        words.append("离高点较远")
    if oi_24h_pct is not None and oi_24h_pct <= -10.0:
        words.append("持仓大减")
    if funding_rate is not None and math.isfinite(funding_rate):
        if funding_rate > 0.0:
            words.append("资金费率偏正")
        elif funding_rate < 0.0:
            words.append("资金费率偏负")
    if basis_last is not None and math.isfinite(basis_last):
        if basis_last < -20.0:
            words.append("明显贴水")
        elif basis_last > 20.0:
            words.append("明显升水")
    return words


def extract_entry_features(
    store: MarketStore,
    coin_idx: int,
    bar_idx: int,
    *,
    pump_ratio: float,
    off_high_pct: float,
    oi_1h_pct: float | None,
    oi_24h_pct: float | None,
) -> dict[str, Any]:
    """Clarification 6: extract all recorded features strictly at decision bar ``b``."""
    oi_val = _fin_or_none(store.get_float("oi", coin_idx, bar_idx), 4)
    funding_rate = _fin_or_none(store.get_float("funding_rate", coin_idx, bar_idx), 8)
    funding_iv = _fin_or_none(
        store.get_float("funding_interval_hours", coin_idx, bar_idx), 2
    )
    basis_avg = _fin_or_none(store.get_float("basis_avg", coin_idx, bar_idx), 4)
    basis_last = _fin_or_none(store.get_float("basis_last", coin_idx, bar_idx), 4)
    acc_ls = _fin_or_none(store.get_float("account_ls_ratio", coin_idx, bar_idx), 4)
    top_acc_ls = _fin_or_none(
        store.get_float("top_account_ls_ratio", coin_idx, bar_idx), 4
    )
    top_pos_ls = _fin_or_none(
        store.get_float("top_position_ls_ratio", coin_idx, bar_idx), 4
    )
    delta_now = _fin_or_none(store.get_float("delta_usd", coin_idx, bar_idx), 2)
    vol_now = _fin_or_none(store.get_float("volume_usd", coin_idx, bar_idx), 2)

    dl_1h = store.get_coin_series(
        "delta_usd", coin_idx, max(0, bar_idx - V8_SHORT_WIN + 1), bar_idx + 1
    )
    delta_1h: float | None = None
    if dl_1h.size == V8_SHORT_WIN and bool(np.all(np.isfinite(dl_1h))):
        delta_1h = round(float(np.sum(dl_1h.astype(np.float64))), 2)

    rise_pct = round((pump_ratio - 1.0) * 100.0, 2)
    story_words = build_v8_story_words(
        rise_pct=rise_pct,
        off_high_pct=off_high_pct,
        oi_24h_pct=oi_24h_pct,
        funding_rate=funding_rate,
        basis_last=basis_last,
    )
    reason_text = build_v8_entry_reason_text(
        rise_pct=rise_pct,
        oi_24h_pct=oi_24h_pct,
    )
    return {
        "rise_pct": rise_pct,
        "off_high_pct": round(off_high_pct, 2),
        "oi": oi_val,
        "oi_1h_pct": _fin_or_none(oi_1h_pct, 3),
        "oi_24h_pct": _fin_or_none(oi_24h_pct, 3),
        "funding_rate": funding_rate,
        "funding_interval_hours": funding_iv,
        "basis_avg": basis_avg,
        "basis_last": basis_last,
        "account_ls_ratio": acc_ls,
        "top_account_ls_ratio": top_acc_ls,
        "top_position_ls_ratio": top_pos_ls,
        "delta_usd": delta_now,
        "delta_1h_usd": delta_1h,
        "volume_usd": vol_now,
        "story_words": story_words,
        "reason_text": reason_text,
    }


def _bar_is_present_v8(store: MarketStore, coin_idx: int, bar_idx: int) -> bool:
    """Clarification 1: finite positive close AND finite non-negative volume."""
    if coin_idx < 0 or bar_idx < 0 or bar_idx >= store.n_bars:
        return False
    if store.get_bar_present(coin_idx, bar_idx) == 0:
        return False
    cl = store.get_close(coin_idx, bar_idx)
    if not (math.isfinite(cl) and cl > 0.0):
        return False
    vol = store.get_float("volume_usd", coin_idx, bar_idx)
    return math.isfinite(vol) and vol >= 0.0


def compute_expected_settlement_epochs(
    store: MarketStore,
    coin_idx: int,
    entry_bar_idx: int,
    exit_bar_idx: int,
    *,
    default_interval_hours: float | None = None,
) -> tuple[list[int], bool]:
    """Compute expected UTC settlement epochs ``S`` with ``fill_time < S <= exit_time``.

    Here ``fill_time = entry_bar_epoch + 300`` and ``exit_time = exit_bar_epoch + 300``
    because 5m bars are keyed by bucket START and close at ``time + 300s``.

    Returns ``(settlement_epochs, interval_known)``.
    If no UTC hour boundary lies in ``(fill_time, exit_time]``, returns ``([], True)``.
    """
    if exit_bar_idx <= entry_bar_idx:
        return [], True
    fill_close_ep = int(store.idx_to_time(entry_bar_idx)) + BAR_SEC
    exit_close_ep = int(store.idx_to_time(exit_bar_idx)) + BAR_SEC

    # Fast check: if no hour boundary crossed, no 1h/2h/4h/8h settlement occurs
    first_hour_ep = ((fill_close_ep // 3600) + 1) * 3600
    if first_hour_ep > exit_close_ep:
        return [], True

    settlements: list[int] = []
    any_unknown_iv = False
    for hr_ep in range(first_hour_ep, exit_close_ep + 1, 3600):
        # Bar closing at hr_ep has bucket start hr_ep - 300
        b_idx = store.time_to_idx(hr_ep - BAR_SEC)
        iv_h: float | None = None
        if 0 <= b_idx < store.n_bars and coin_idx >= 0:
            raw_iv = store.get_float("funding_interval_hours", coin_idx, b_idx)
            if math.isfinite(raw_iv) and raw_iv > 0.0:
                iv_h = float(raw_iv)
        if (
            iv_h is None
            and default_interval_hours is not None
            and default_interval_hours > 0.0
        ):
            iv_h = float(default_interval_hours)
        if iv_h is None:
            any_unknown_iv = True
            continue
        period_sec = int(round(iv_h)) * 3600
        if period_sec > 0 and (hr_ep % period_sec == 0):
            settlements.append(hr_ep)
    return settlements, (not any_unknown_iv)


async def resolve_short_funding(
    conn: Any,
    store: MarketStore,
    *,
    symbol: str,
    coin_idx: int,
    entry_bar_idx: int,
    exit_bar_idx: int,
    has_bn_funding_table: bool,
    default_interval_hours: float | None = None,
    allow_store_fallback: bool = False,
) -> tuple[float | None, list[dict[str, Any]], bool]:
    """Resolve really settled funding for a short trade over ``(fill_time, exit_time]``.

    Sign convention (SHORT):
      - Positive ``funding_rate`` -> short RECEIVES ``+rate * 100`` %.
      - Negative ``funding_rate`` -> short PAYS ``-abs(rate) * 100`` %.

    Returns ``(funding_pct_or_none, settlements_list, resolved_bool)``.
    """
    if exit_bar_idx <= entry_bar_idx:
        return 0.0, [], True

    fill_close_ep = int(store.idx_to_time(entry_bar_idx)) + BAR_SEC
    exit_close_ep = int(store.idx_to_time(exit_bar_idx)) + BAR_SEC
    expected_eps, iv_known = compute_expected_settlement_epochs(
        store,
        coin_idx,
        entry_bar_idx,
        exit_bar_idx,
        default_interval_hours=default_interval_hours,
    )

    db_rows_by_ep: dict[int, tuple[float, str]] = {}
    if has_bn_funding_table:
        rows = await conn.fetch(
            FETCH_SETTLED_FUNDING_SQL,
            symbol,
            _dt(fill_close_ep),
            _dt(exit_close_ep),
        )
        for r in rows:
            if str(r.get("rate_type") or "") != "Regular":
                continue
            t_ep = _to_epoch(r["time"])
            fr_raw = r["funding_rate"]
            if t_ep is None or fr_raw is None:
                continue
            fr = float(fr_raw)
            if math.isfinite(fr):
                db_rows_by_ep[int(t_ep)] = (fr, "Regular")

    # If no expected settlement timestamps AND interval is known AND no DB settlements
    if not expected_eps and iv_known and not db_rows_by_ep:
        return 0.0, [], True

    # Union of DB settlement times and expected settlement times
    all_eps = sorted(set(expected_eps) | set(db_rows_by_ep.keys()))
    if not iv_known and not db_rows_by_ep and not allow_store_fallback:
        # Crossed an hour boundary, interval unknown, and no DB rows -> unresolved
        return None, [], False

    settlements: list[dict[str, Any]] = []
    total_pct = 0.0
    missing_any = False

    for s_ep in all_eps:
        if s_ep in db_rows_by_ep:
            fr, rtype = db_rows_by_ep[s_ep]
            pct = fr * 100.0  # short receives positive funding rate
            total_pct += pct
            settlements.append(
                {
                    "time": _dt(s_ep).isoformat(),
                    "rate": round(fr, 8),
                    "pct": round(pct, 5),
                    "source": f"bn_funding:{rtype}",
                }
            )
            continue

        # Not yet in bn_funding
        if allow_store_fallback or not has_bn_funding_table:
            b_idx = store.time_to_idx(s_ep - BAR_SEC)
            raw_fr = (
                store.get_float("funding_rate", coin_idx, b_idx)
                if 0 <= b_idx < store.n_bars and coin_idx >= 0
                else float("nan")
            )
            if math.isfinite(raw_fr):
                pct = float(raw_fr) * 100.0
                total_pct += pct
                settlements.append(
                    {
                        "time": _dt(s_ep).isoformat(),
                        "rate": round(float(raw_fr), 8),
                        "pct": round(pct, 5),
                        "source": "market_store",
                    }
                )
                continue
        missing_any = True

    if missing_any:
        return None, settlements, False
    return round(total_pct, 5), settlements, True


def compute_market_median_ratio(
    store: MarketStore,
    eligible_symbols: Sequence[str],
    *,
    excluded_symbol: str,
    entry_bar_idx: int,
    exit_bar_idx: int,
) -> tuple[float | None, int]:
    """Clarification 7: median ``close(exit)/close(fill)`` over all eligible coins
    excluding ``excluded_symbol`` that have a finite positive close at both bars.
    """
    ratios: list[float] = []
    for sym in eligible_symbols:
        if sym == excluded_symbol:
            continue
        ci = store.sym_to_idx.get(sym)
        if ci is None:
            continue
        c0 = store.get_close(ci, entry_bar_idx)
        c1 = store.get_close(ci, exit_bar_idx)
        if math.isfinite(c0) and c0 > 0.0 and math.isfinite(c1) and c1 > 0.0:
            ratios.append(float(c1) / float(c0))
    if not ratios:
        return None, 0
    return float(np.median(np.asarray(ratios, dtype=np.float64))), len(ratios)


def _map_cycle_status_and_phase(
    row: Mapping[str, Any] | None,
    decision_dt: datetime,
) -> tuple[int | None, str | None, str | None]:
    if row is None:
        return None, None, None
    cid = int(row["id"])
    raw_status = str(row.get("status") or "").lower()
    if raw_status == "complete":
        c_status = "complete"
    elif raw_status == "open":
        c_status = "open"
    else:
        c_status = "rejected"

    start_at = row.get("start_at")
    extreme_at = row.get("extreme_at")
    end_at = row.get("end_at")
    if start_at is not None and decision_dt < start_at:
        phase = "before"
    elif extreme_at is not None and decision_dt < extreme_at - timedelta(hours=2):
        phase = "rising"
    elif (
        extreme_at is not None
        and abs((decision_dt - extreme_at).total_seconds()) <= 7200
    ):
        phase = "top"
    elif end_at is None or decision_dt <= end_at:
        phase = "falling"
    else:
        phase = "after"
    return cid, c_status, phase


class V8ShortService:
    """Orchestrates live 5m V8 short scanning, open-trade replay, and DB writes."""

    def __init__(
        self,
        *,
        store: MarketStore,
        heartbeat_path: Path,
        code_commit: str | None = None,
        allow_store_funding_fallback: bool = False,
    ):
        self.store = store
        self.heartbeat_path = Path(heartbeat_path)
        env_commit = (os.getenv("GIT_COMMIT") or "").strip() or None
        self.code_commit = code_commit if code_commit is not None else env_commit
        self.allow_store_funding_fallback = bool(allow_store_funding_fallback)
        self._last_hourly_housekeeping_hour: int | None = None

    def close(self) -> None:
        pass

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
        bar_dt = _dt(bar_epoch)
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

    async def _fetch_eligible_symbols(
        self, db: Any, bar_dt: datetime
    ) -> tuple[list[str], dict[str, float]]:
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            sym_rows = await conn.fetch(FETCH_ACTIVE_SYMBOLS_SQL)
            mode_rows = await conn.fetch(
                FETCH_COLLECTION_MODES_SQL, bar_dt - timedelta(days=3)
            )
            active = [
                str(r["symbol"])
                for r in sym_rows
                if str(r["symbol"]) not in EXCLUDED_SYMBOLS
            ]
            iv_map: dict[str, float] = {}
            if active:
                try:
                    iv_rows = await conn.fetch(
                        FETCH_SYMBOL_FUNDING_INTERVALS_SQL, active
                    )
                    for r in iv_rows:
                        v = r.get("funding_interval_hours")
                        if v is not None and math.isfinite(float(v)) and float(v) > 0:
                            iv_map[str(r["symbol"])] = float(v)
                except Exception:
                    pass

        by_sym_modes: dict[str, list[dict[str, Any]]] = {}
        for r in mode_rows:
            s = str(r["symbol"])
            by_sym_modes.setdefault(s, []).append(dict(r))

        eligible = [
            s
            for s in active
            if mode_at(by_sym_modes, s, bar_dt) not in ("candles_only", "reference")
        ]
        return eligible, iv_map

    async def _record_failed_scan(
        self,
        db: Any,
        *,
        bar_dt: datetime,
        decided_at: datetime,
        dur_ms: int,
        err_msg: str,
    ) -> None:
        async with db_transaction(db) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            await conn.execute(
                UPSERT_V8_SCAN_SQL,
                bar_dt,
                decided_at,
                V8_RULE_VERSION,
                self.code_commit,
                "failed",
                0,
                0,
                0,
                "{}",
                "[]",
                dur_ms,
                err_msg,
            )

    def _coin_arrays_through(
        self, coin_idx: int, end_bar_incl: int, start_bar: int = 0
    ) -> tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Extract single-coin arrays over ``[s, end_bar_incl + 1)``."""
        s = max(0, int(start_bar))
        e = min(self.store.n_bars, int(end_bar_incl) + 1)
        cl, dl, oi, bp = extract_store_v8_window(
            self.store, [coin_idx], s, e, require_volume_for_present=True
        )
        return s, cl[0], dl[0], oi[0], bp[0]

    async def run_scan(
        self,
        db: Any,
        bar_epoch: int,
        *,
        now: datetime | None = None,
        skip_wait: bool = False,
        skip_store_sync: bool = False,
    ) -> V8ScanSummary:
        """Execute one complete atomic V8 scan for closed 5m bar ``bar_epoch``."""
        t_start = time.monotonic()
        bar_ep = int(bar_epoch)
        bar_dt = _dt(bar_ep)
        decided_at = now.astimezone(UTC) if now is not None else datetime.now(tz=UTC)

        try:
            eligible_symbols, funding_iv_map = await self._fetch_eligible_symbols(
                db, bar_dt
            )
            if not skip_wait and eligible_symbols:
                cov, _ = await self.wait_for_bar_ready(db, bar_ep, eligible_symbols)
                scan_status = "ok" if cov >= MIN_BAR_COVERAGE_RATIO else "late"
            else:
                scan_status = "ok"

            if not skip_store_sync:
                last_synced = self.store.meta.get("last_synced_epoch")
                if last_synced is not None and int(last_synced) < bar_ep - BAR_SEC:
                    gap_hours = math.ceil((bar_ep - int(last_synced)) / 3600.0)
                    lookback_h = max(2, gap_hours + 2)
                else:
                    lookback_h = 2
                await self.store.refresh_before_scan(
                    db, bar_ep, lookback_hours=lookback_h
                )

            bar_idx = self.store.time_to_idx(bar_ep)
            if bar_idx < 0 or bar_idx >= self.store.n_bars:
                dur_ms = int((time.monotonic() - t_start) * 1000)
                err = f"bar_out_of_store_range:{bar_ep}"
                await self._record_failed_scan(
                    db,
                    bar_dt=bar_dt,
                    decided_at=decided_at,
                    dur_ms=dur_ms,
                    err_msg=err,
                )
                write_heartbeat(
                    self.heartbeat_path,
                    bar_epoch=bar_ep,
                    decided_at=decided_at,
                    status="failed",
                    library_version=f"v{V8_RULE_VERSION}",
                )
                return V8ScanSummary(
                    bar_epoch=bar_ep,
                    status="failed",
                    coins_scanned=0,
                    prefiltered=0,
                    entries=0,
                    duration_ms=dur_ms,
                    rss_mb=current_rss_mb(),
                    error=err,
                )

            summary = await self._run_scan_tx(
                db,
                bar_ep=bar_ep,
                bar_dt=bar_dt,
                bar_idx=bar_idx,
                decided_at=decided_at,
                scan_status=scan_status,
                eligible_symbols=eligible_symbols,
                funding_iv_map=funding_iv_map,
                t_start=t_start,
            )
            write_heartbeat(
                self.heartbeat_path,
                bar_epoch=bar_ep,
                decided_at=decided_at,
                status=summary.status,
                library_version=f"v{V8_RULE_VERSION}",
            )
            await self._maybe_run_hourly_housekeeping(
                db,
                bar_ep=bar_ep,
                decided_at=decided_at,
                skip_store_sync=skip_store_sync,
            )
            return summary
        except Exception as exc:
            dur_ms = int((time.monotonic() - t_start) * 1000)
            err_msg = f"{type(exc).__name__}: {exc}"
            log.error("v8_scan_failed", bar_epoch=bar_ep, error=err_msg, exc_info=True)
            try:
                await self._record_failed_scan(
                    db,
                    bar_dt=bar_dt,
                    decided_at=decided_at,
                    dur_ms=dur_ms,
                    err_msg=err_msg,
                )
            except Exception:
                pass
            write_heartbeat(
                self.heartbeat_path,
                bar_epoch=bar_ep,
                decided_at=decided_at,
                status="failed",
                library_version=f"v{V8_RULE_VERSION}",
            )
            raise

    async def _run_scan_tx(
        self,
        db: Any,
        *,
        bar_ep: int,
        bar_dt: datetime,
        bar_idx: int,
        decided_at: datetime,
        scan_status: str,
        eligible_symbols: list[str],
        funding_iv_map: Mapping[str, float],
        t_start: float,
    ) -> V8ScanSummary:
        filled_symbols: list[str] = []
        cancelled_symbols: list[str] = []
        exit_signal_symbols: list[str] = []
        closed_symbols: list[str] = []
        entry_symbols: list[str] = []
        missed_bars_recorded = 0

        async with db_transaction(db) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)

            # 1. Record missed scans if any bars were skipped since last scan
            prev_scan_row = await conn.fetchrow(FETCH_LATEST_V8_SCAN_BAR_SQL)
            prev_scan_ep = (
                _to_epoch(prev_scan_row["bar_time"])
                if prev_scan_row is not None
                else None
            )
            prev_ok_row = await conn.fetchrow(FETCH_LATEST_OK_V8_SCAN_BAR_SQL)
            prev_ok_scan_ep = (
                _to_epoch(prev_ok_row["bar_time"]) if prev_ok_row is not None else None
            )
            if prev_scan_ep is not None and bar_ep - prev_scan_ep > BAR_SEC:
                for m_ep in range(prev_scan_ep + BAR_SEC, bar_ep, BAR_SEC):
                    await conn.execute(
                        INSERT_MISSED_V8_SCAN_SQL,
                        _dt(m_ep),
                        decided_at,
                        V8_RULE_VERSION,
                        self.code_commit,
                        "skipped_before_restart",
                    )
                    missed_bars_recorded += 1

            has_bn_funding = bool(await conn.fetchval(CHECK_BN_FUNDING_EXISTS_SQL))
            has_cycles_tbl = bool(await conn.fetchval(CHECK_LIBRARY_CYCLES_EXISTS_SQL))

            # 2. Load active trades, shadow lines, unresolved funding, and last closed
            active_rows = [
                dict(r) for r in await conn.fetch(FETCH_ACTIVE_V8_TRADES_SQL)
            ]
            last_closed_rows = [
                dict(r) for r in await conn.fetch(FETCH_LAST_CLOSED_BY_SYMBOL_SQL)
            ]
            last_closed_by_sym: dict[str, dict[str, Any]] = {
                str(r["symbol"]): r for r in last_closed_rows
            }

            # 3. Phase A (pending_entry), Phase B (open replay), Phase C (pending_exit)
            active_symbols: set[str] = set()
            for tr in active_rows:
                tid = int(tr["id"])
                sym = str(tr["symbol"])
                cidx = self.store.sym_to_idx.get(sym)
                state = str(tr["state"])
                dec_ep = _to_epoch(tr["decision_bar"])
                if dec_ep is None:
                    continue
                dec_idx = self.store.time_to_idx(dec_ep)

                # --- Phase A: pending_entry -> fill at b+1 ONLY, else cancelled ---
                if state == "pending_entry":
                    fill_target = dec_idx + 1
                    if bar_idx < fill_target:
                        active_symbols.add(sym)
                        continue
                    if cidx is not None and _bar_is_present_v8(
                        self.store, cidx, fill_target
                    ):
                        fill_px = float(self.store.get_close(cidx, fill_target))
                        fill_ep = int(self.store.idx_to_time(fill_target))
                        fill_dt = _dt(fill_ep)
                        r_high = float(tr["rebound_high"])
                        gap_pct = round((r_high / fill_px - 1.0) * 100.0, 4)
                        await conn.execute(
                            UPDATE_V8_TRADE_ENTRY_FILL_SQL,
                            tid,
                            fill_dt,
                            fill_px,
                            gap_pct,
                            decided_at,
                        )
                        tr["state"] = "open"
                        tr["entry_bar"] = fill_dt
                        tr["entry_price"] = fill_px
                        tr["rebound_gap_pct"] = gap_pct
                        tr["last_checked_bar"] = fill_dt
                        tr["last_price"] = fill_px
                        tr["max_close_held"] = fill_px
                        tr["min_close_held"] = fill_px
                        tr["shadow_state"] = "open"
                        tr["shadow_last_checked_bar"] = fill_dt
                        state = "open"
                        filled_symbols.append(sym)
                    else:
                        await conn.execute(
                            UPDATE_V8_TRADE_CANCELLED_SQL,
                            tid,
                            "entry_missing",
                            _dt(int(self.store.idx_to_time(fill_target))),
                            decided_at,
                        )
                        tr["state"] = "cancelled"
                        tr["shadow_state"] = "cancelled"
                        state = "cancelled"
                        cancelled_symbols.append(sym)
                        continue

                # --- Phase B: open -> replay every missed bar in strict order ---
                if state == "open" and cidx is not None:
                    entry_ep = _to_epoch(tr["entry_bar"])
                    entry_px = (
                        float(tr["entry_price"])
                        if tr.get("entry_price") is not None
                        else None
                    )
                    if entry_ep is not None and entry_px is not None:
                        entry_idx = self.store.time_to_idx(entry_ep)
                        last_chk_ep = _to_epoch(tr.get("last_checked_bar"))
                        last_chk_idx = (
                            self.store.time_to_idx(last_chk_ep)
                            if last_chk_ep is not None
                            else entry_idx
                        )
                        start_t = max(entry_idx + 1, last_chk_idx + 1)
                        max_held = (
                            float(tr["max_close_held"])
                            if tr.get("max_close_held") is not None
                            else entry_px
                        )
                        min_held = (
                            float(tr["min_close_held"])
                            if tr.get("min_close_held") is not None
                            else entry_px
                        )
                        last_px = (
                            float(tr["last_price"])
                            if tr.get("last_price") is not None
                            else entry_px
                        )
                        r_high = float(tr["rebound_high"])

                        if start_t <= bar_idx:
                            win_s = max(0, start_t - 40)
                            s0, cl_1d, dl_1d, _, bp_1d = self._coin_arrays_through(
                                cidx, bar_idx, start_bar=win_s
                            )
                            triggered = False
                            last_unk: list[str] = []
                            for t in range(start_t, bar_idx + 1):
                                rel_t = t - s0
                                if int(bp_1d[rel_t]) != 0:
                                    px_t = float(cl_1d[rel_t])
                                    last_px = px_t
                                    if px_t > max_held:
                                        max_held = px_t
                                    if px_t < min_held:
                                        min_held = px_t
                                ex_dec = eval_exit(
                                    cl_1d,
                                    dl_1d,
                                    bp_1d,
                                    rel_t,
                                    decision_bar=dec_idx - s0,
                                    fill_price=entry_px,
                                    rebound_high=r_high,
                                )
                                last_unk = list(ex_dec.unknown_reasons)
                                if ex_dec.should_exit:
                                    sig_dt = _dt(int(self.store.idx_to_time(t)))
                                    is_late = t < bar_idx
                                    delay_b = max(0, bar_idx - t)
                                    await conn.execute(
                                        UPDATE_V8_TRADE_EXIT_SIGNAL_SQL,
                                        tid,
                                        sig_dt,
                                        last_px,
                                        max_held,
                                        min_held,
                                        _json_dumps(last_unk),
                                        sig_dt,
                                        ex_dec.exit_reason,
                                        is_late,
                                        delay_b,
                                        decided_at,
                                    )
                                    tr["state"] = "pending_exit"
                                    tr["exit_signal_bar"] = sig_dt
                                    tr["exit_reason"] = ex_dec.exit_reason
                                    tr["exit_late"] = is_late
                                    tr["max_close_held"] = max_held
                                    tr["min_close_held"] = min_held
                                    tr["last_price"] = last_px
                                    state = "pending_exit"
                                    exit_signal_symbols.append(sym)
                                    triggered = True
                                    break
                            if not triggered:
                                await conn.execute(
                                    UPDATE_V8_TRADE_OPEN_CHECK_SQL,
                                    tid,
                                    bar_dt,
                                    last_px,
                                    max_held,
                                    min_held,
                                    _json_dumps(last_unk),
                                    decided_at,
                                )
                                tr["last_checked_bar"] = bar_dt
                                tr["last_price"] = last_px
                                tr["max_close_held"] = max_held
                                tr["min_close_held"] = min_held

                # --- Phase C: pending_exit -> fill on next present bar, no deadline ---
                if state == "pending_exit" and cidx is not None:
                    sig_ep = _to_epoch(tr.get("exit_signal_bar"))
                    entry_ep = _to_epoch(tr.get("entry_bar"))
                    entry_px = (
                        float(tr["entry_price"])
                        if tr.get("entry_price") is not None
                        else None
                    )
                    if sig_ep is not None and entry_ep is not None and entry_px:
                        sig_idx = self.store.time_to_idx(sig_ep)
                        entry_idx = self.store.time_to_idx(entry_ep)
                        fill_u: int | None = None
                        for u in range(sig_idx + 1, bar_idx + 1):
                            if _bar_is_present_v8(self.store, cidx, u):
                                fill_u = u
                                break
                        if fill_u is not None:
                            exit_px = float(self.store.get_close(cidx, fill_u))
                            exit_ep = int(self.store.idx_to_time(fill_u))
                            exit_dt = _dt(exit_ep)
                            max_held = max(
                                float(tr.get("max_close_held") or entry_px), exit_px
                            )
                            min_held = min(
                                float(tr.get("min_close_held") or entry_px), exit_px
                            )
                            delay_bars = max(0, fill_u - (sig_idx + 1))
                            hold_min = max(0, (fill_u - entry_idx) * 5)

                            fund_pct, settlements, f_res = await resolve_short_funding(
                                conn,
                                self.store,
                                symbol=sym,
                                coin_idx=cidx,
                                entry_bar_idx=entry_idx,
                                exit_bar_idx=fill_u,
                                has_bn_funding_table=has_bn_funding,
                                default_interval_hours=funding_iv_map.get(sym),
                                allow_store_fallback=self.allow_store_funding_fallback,
                            )
                            med_ratio, mkt_cnt = compute_market_median_ratio(
                                self.store,
                                eligible_symbols,
                                excluded_symbol=sym,
                                entry_bar_idx=entry_idx,
                                exit_bar_idx=fill_u,
                            )
                            rets = compute_short_returns(
                                fill_price=entry_px,
                                exit_price=exit_px,
                                funding_pct=fund_pct if f_res else None,
                                median_coin_ratio=med_ratio,
                            )
                            await conn.execute(
                                UPDATE_V8_TRADE_EXIT_FILL_SQL,
                                tid,
                                exit_dt,
                                exit_px,
                                max_held,
                                min_held,
                                delay_bars,
                                hold_min,
                                rets["gross_return_pct"],
                                V8_FEE_ROUND_TRIP_PCT,
                                fund_pct,
                                f_res,
                                _json_dumps(settlements),
                                rets["net_return_pct"],
                                _fin_or_none(med_ratio, 6),
                                mkt_cnt,
                                rets["market_short_return_pct"],
                                rets["excess_return_pct"],
                                decided_at,
                            )
                            tr["state"] = "closed"
                            tr["exit_bar"] = exit_dt
                            tr["exit_price"] = exit_px
                            tr["funding_resolved"] = f_res
                            state = "closed"
                            closed_symbols.append(sym)
                            # Update last_closed_by_sym immediately so Clarification 3
                            # (new signal allowed from exit fill bar on) works same-bar!
                            last_closed_by_sym[sym] = {
                                "id": tid,
                                "symbol": sym,
                                "high_48h": float(tr["high_48h"]),
                                "exit_bar": exit_dt,
                                "pump_reset_seen": False,
                                "pump_reset_bar": None,
                            }
                        else:
                            delay_bars = max(0, bar_idx - sig_idx)
                            await conn.execute(
                                UPDATE_V8_TRADE_PENDING_EXIT_WAIT_SQL,
                                tid,
                                bar_dt,
                                delay_bars,
                                decided_at,
                            )

                if state in ("pending_entry", "open", "pending_exit"):
                    active_symbols.add(sym)

                # --- Phase D: shadow line keeps running even after real exit ---
                await self._advance_shadow_line(
                    conn,
                    tr,
                    cidx=cidx,
                    dec_idx=dec_idx,
                    bar_idx=bar_idx,
                    bar_dt=bar_dt,
                    decided_at=decided_at,
                    has_bn_funding=has_bn_funding,
                    default_interval_hours=funding_iv_map.get(sym),
                )

                # --- Phase E1: retry unresolved funding on already-closed trades ---
                if (
                    state == "closed"
                    and not bool(tr.get("funding_resolved"))
                    and cidx is not None
                ):
                    entry_ep = _to_epoch(tr.get("entry_bar"))
                    exit_ep = _to_epoch(tr.get("exit_bar"))
                    entry_px = (
                        float(tr["entry_price"])
                        if tr.get("entry_price") is not None
                        else None
                    )
                    exit_px = (
                        float(tr["exit_price"])
                        if tr.get("exit_price") is not None
                        else None
                    )
                    if (
                        entry_ep is not None
                        and exit_ep is not None
                        and entry_px
                        and exit_px
                    ):
                        fund_pct, settlements, f_res = await resolve_short_funding(
                            conn,
                            self.store,
                            symbol=sym,
                            coin_idx=cidx,
                            entry_bar_idx=self.store.time_to_idx(entry_ep),
                            exit_bar_idx=self.store.time_to_idx(exit_ep),
                            has_bn_funding_table=has_bn_funding,
                            default_interval_hours=funding_iv_map.get(sym),
                            allow_store_fallback=self.allow_store_funding_fallback,
                        )
                        if f_res:
                            rets = compute_short_returns(
                                fill_price=entry_px,
                                exit_price=exit_px,
                                funding_pct=fund_pct,
                            )
                            await conn.execute(
                                UPDATE_V8_TRADE_FUNDING_SQL,
                                tid,
                                fund_pct,
                                True,
                                _json_dumps(settlements),
                                rets["net_return_pct"],
                                decided_at,
                            )

            # 4. Phase E2: update pump_reset_seen strictly after exit_bar
            prev_trade_by_symbol: dict[str, tuple[float, int, bool | None]] = {}
            for sym, lc in last_closed_by_sym.items():
                exit_ep = _to_epoch(lc.get("exit_bar"))
                if exit_ep is None:
                    continue
                exit_idx = self.store.time_to_idx(exit_ep)
                reset_seen = bool(lc.get("pump_reset_seen"))
                if not reset_seen and bar_idx > exit_idx:
                    cidx = self.store.sym_to_idx.get(sym)
                    if cidx is not None:
                        # Check bars strictly after exit_idx up to bar_idx.
                        # Use the last ok/late scan bar so a rolled-back failed
                        # scan never hides a pump reset that happened on its bar.
                        check_start = max(V8_FIRST_DECISION_BAR, exit_idx + 1)
                        if prev_ok_scan_ep is not None:
                            prev_ok_idx = self.store.time_to_idx(prev_ok_scan_ep)
                            check_start = max(check_start, prev_ok_idx + 1)
                        if check_start <= bar_idx:
                            win_s = check_start - V8_FIRST_DECISION_BAR
                            s0, cl_1d, _, _, bp_1d = self._coin_arrays_through(
                                cidx, bar_idx, start_bar=win_s
                            )
                            # Check bars u in [check_start .. bar_idx]
                            found_u: int | None = None
                            if check_start == bar_idx:
                                hl = compute_high_low_at_bar(cl_1d, bp_1d, bar_idx - s0)
                                if (
                                    hl is not None
                                    and (hl[0] / hl[2]) < V8_MIN_PUMP_RATIO
                                ):
                                    found_u = bar_idx
                            elif has_pump_reset_since(
                                cl_1d, bp_1d, check_start - 1 - s0, bar_idx - s0
                            ):
                                # Find first exact reset bar u
                                for u in range(check_start, bar_idx + 1):
                                    hl = compute_high_low_at_bar(cl_1d, bp_1d, u - s0)
                                    if (
                                        hl is not None
                                        and (hl[0] / hl[2]) < V8_MIN_PUMP_RATIO
                                    ):
                                        found_u = u
                                        break
                            if found_u is not None:
                                reset_seen = True
                                reset_dt = _dt(int(self.store.idx_to_time(found_u)))
                                await conn.execute(
                                    UPDATE_V8_TRADE_PUMP_RESET_SQL,
                                    int(lc["id"]),
                                    reset_dt,
                                    decided_at,
                                )
                prev_trade_by_symbol[sym] = (
                    float(lc["high_48h"]),
                    exit_idx,
                    reset_seen,
                )

            # 5. Phase F: scan CURRENT bar ONLY for new entries
            scan_symbols = [s for s in eligible_symbols if s in self.store.sym_to_idx]
            coin_indices = [self.store.sym_to_idx[s] for s in scan_symbols]
            if bar_idx >= V8_FIRST_DECISION_BAR and coin_indices:
                win_start = bar_idx - V8_LOW_WIN + 1
                cl_m, dl_m, oi_m, bp_m = extract_store_v8_window(
                    self.store,
                    coin_indices,
                    win_start,
                    bar_idx + 1,
                    require_volume_for_present=True,
                )
                # Map prev_trade_exit_bar into local window coords if needed
                local_prev = {
                    s: (h_val, ex_idx - win_start, r_seen)
                    for s, (h_val, ex_idx, r_seen) in prev_trade_by_symbol.items()
                }
                entries, reason_counts, near_misses, prefiltered_cnt = (
                    scan_v8_bar_arrays(
                        scan_symbols,
                        cl_m,
                        dl_m,
                        oi_m,
                        bp_m,
                        V8_FIRST_DECISION_BAR,
                        active_symbols=active_symbols,
                        prev_trade_by_symbol=local_prev,
                    )
                )
            else:
                entries = []
                reason_counts = (
                    {"history_gap": len(scan_symbols)} if scan_symbols else {}
                )
                near_misses = []
                prefiltered_cnt = 0

            # Read bn_symbols OKX mapping in a savepoint inside the scan tx
            needed_okx_syms = sorted(
                {sym for sym, _ in entries}
                | {
                    str(nm["symbol"])
                    for nm in near_misses
                    if isinstance(nm, Mapping) and nm.get("symbol")
                }
            )
            okx_rows_by_sym: dict[str, Mapping[str, Any]] = {}
            if needed_okx_syms:
                try:
                    async with conn.transaction():
                        await conn.execute("SET LOCAL statement_timeout = '2s'")
                        okx_rows = await conn.fetch(
                            FETCH_BN_OKX_INFO_SQL, needed_okx_syms
                        )
                        for row in okx_rows or ():
                            r_map = row if isinstance(row, Mapping) else dict(row)
                            r_sym = r_map.get("symbol")
                            if isinstance(r_sym, str):
                                okx_rows_by_sym[r_sym] = r_map
                except Exception:
                    log.warning("v8_bn_okx_lookup_failed", exc_info=True)
                finally:
                    await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)

            # Insert new pending_entry trades (recording goes on for ALL coins)
            for sym, dec in entries:
                cidx = self.store.sym_to_idx[sym]
                win_start = bar_idx - V8_LOW_WIN + 1
                h_bar_dt = _dt(
                    int(self.store.idx_to_time(win_start + int(dec.high_48h_bar or 0)))
                )
                lw_bar_dt = _dt(
                    int(self.store.idx_to_time(win_start + int(dec.low_72h_bar or 0)))
                )
                k_bar_dt = _dt(
                    int(self.store.idx_to_time(win_start + int(dec.weak_k_bar or 0)))
                )
                feats = extract_entry_features(
                    self.store,
                    cidx,
                    bar_idx,
                    pump_ratio=float(dec.pump_ratio or 0.0),
                    off_high_pct=float(dec.off_high_pct or 0.0),
                    oi_1h_pct=dec.oi_1h_pct,
                    oi_24h_pct=dec.oi_24h_pct,
                )
                feats.update(
                    classify_bn_symbol_okx(okx_rows_by_sym.get(sym), decided_at)
                )
                cyc_id, cyc_st, cyc_ph = None, None, None
                if has_cycles_tbl:
                    cyc_row = await conn.fetchrow(
                        FETCH_CYCLE_FOR_SYMBOL_SQL, sym, bar_dt
                    )
                    cyc_id, cyc_st, cyc_ph = _map_cycle_status_and_phase(
                        cyc_row, bar_dt
                    )
                inserted_id = await conn.fetchval(
                    INSERT_V8_TRADE_SQL,
                    sym,
                    V8_RULE_VERSION,
                    self.code_commit,
                    bar_dt,
                    decided_at,
                    dec.close_b,
                    dec.high_48h,
                    h_bar_dt,
                    dec.low_72h,
                    lw_bar_dt,
                    dec.pump_ratio,
                    k_bar_dt,
                    dec.rebound_high,
                    dec.shadow_rebound_high,
                    _json_dumps(feats),
                    cyc_id,
                    cyc_st,
                    cyc_ph,
                )
                if inserted_id is not None:
                    entry_symbols.append(sym)

            enriched_near_misses: list[dict[str, Any]] = []
            for nm in near_misses:
                nm_item = dict(nm)
                nm_sym = str(nm_item.get("symbol") or "")
                nm_item.update(
                    classify_bn_symbol_okx(okx_rows_by_sym.get(nm_sym), decided_at)
                )
                enriched_near_misses.append(nm_item)

            dur_ms = int((time.monotonic() - t_start) * 1000)
            await conn.execute(
                UPSERT_V8_SCAN_SQL,
                bar_dt,
                decided_at,
                V8_RULE_VERSION,
                self.code_commit,
                scan_status,
                len(scan_symbols),
                prefiltered_cnt,
                len(entry_symbols),
                _json_dumps(reason_counts),
                _json_dumps(enriched_near_misses),
                dur_ms,
                None,
            )

        return V8ScanSummary(
            bar_epoch=bar_ep,
            status=scan_status,
            coins_scanned=len(scan_symbols),
            prefiltered=prefiltered_cnt,
            entries=len(entry_symbols),
            duration_ms=dur_ms,
            rss_mb=current_rss_mb(),
            missed_bars_recorded=missed_bars_recorded,
            entry_symbols=entry_symbols,
            filled_symbols=filled_symbols,
            cancelled_symbols=cancelled_symbols,
            exit_signal_symbols=exit_signal_symbols,
            closed_symbols=closed_symbols,
            reason_counts=reason_counts,
        )

    async def _advance_shadow_line(
        self,
        conn: Any,
        tr: dict[str, Any],
        *,
        cidx: int | None,
        dec_idx: int,
        bar_idx: int,
        bar_dt: datetime,
        decided_at: datetime,
        has_bn_funding: bool,
        default_interval_hours: float | None,
    ) -> None:
        """Clarification 6: shadow line (R_shadow = max(close[b-143..b])) keeps
        running after the real exit until its own exit fills.
        """
        sh_state = str(tr.get("shadow_state") or "pending")
        if sh_state not in ("open", "pending_exit") or cidx is None:
            return
        entry_ep = _to_epoch(tr.get("entry_bar"))
        entry_px = (
            float(tr["entry_price"]) if tr.get("entry_price") is not None else None
        )
        if entry_ep is None or entry_px is None:
            return
        tid = int(tr["id"])
        sym = str(tr["symbol"])
        entry_idx = self.store.time_to_idx(entry_ep)
        sh_r = float(tr["shadow_rebound_high"])

        sh_sig_dt = tr.get("shadow_exit_signal_bar")
        sh_reason = tr.get("shadow_exit_reason")

        if sh_state == "open":
            sh_last_ep = _to_epoch(tr.get("shadow_last_checked_bar"))
            sh_last_idx = (
                self.store.time_to_idx(sh_last_ep)
                if sh_last_ep is not None
                else entry_idx
            )
            start_t = max(entry_idx + 1, sh_last_idx + 1)
            if start_t <= bar_idx:
                win_s = max(0, start_t - 40)
                s0, cl_1d, dl_1d, _, bp_1d = self._coin_arrays_through(
                    cidx, bar_idx, start_bar=win_s
                )
                for t in range(start_t, bar_idx + 1):
                    ex_dec = eval_exit(
                        cl_1d,
                        dl_1d,
                        bp_1d,
                        t - s0,
                        decision_bar=dec_idx - s0,
                        fill_price=entry_px,
                        rebound_high=sh_r,
                    )
                    if ex_dec.should_exit:
                        sh_state = "pending_exit"
                        sh_sig_dt = _dt(int(self.store.idx_to_time(t)))
                        sh_reason = ex_dec.exit_reason
                        break
                if sh_state == "open":
                    await conn.execute(
                        UPDATE_V8_TRADE_SHADOW_SQL,
                        tid,
                        "open",
                        bar_dt,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        decided_at,
                    )
                    return

        if sh_state == "pending_exit" and sh_sig_dt is not None:
            sig_ep = _to_epoch(sh_sig_dt)
            assert sig_ep is not None
            sig_idx = self.store.time_to_idx(sig_ep)
            fill_u: int | None = None
            for u in range(sig_idx + 1, bar_idx + 1):
                if _bar_is_present_v8(self.store, cidx, u):
                    fill_u = u
                    break
            if fill_u is not None:
                sh_exit_px = float(self.store.get_close(cidx, fill_u))
                sh_exit_dt = _dt(int(self.store.idx_to_time(fill_u)))
                sh_fund, _, sh_f_res = await resolve_short_funding(
                    conn,
                    self.store,
                    symbol=sym,
                    coin_idx=cidx,
                    entry_bar_idx=entry_idx,
                    exit_bar_idx=fill_u,
                    has_bn_funding_table=has_bn_funding,
                    default_interval_hours=default_interval_hours,
                    allow_store_fallback=self.allow_store_funding_fallback,
                )
                sh_rets = compute_short_returns(
                    fill_price=entry_px,
                    exit_price=sh_exit_px,
                    funding_pct=sh_fund if sh_f_res else None,
                )
                await conn.execute(
                    UPDATE_V8_TRADE_SHADOW_SQL,
                    tid,
                    "closed",
                    sh_exit_dt,
                    sh_sig_dt,
                    sh_reason,
                    sh_exit_dt,
                    sh_exit_px,
                    sh_rets["gross_return_pct"],
                    sh_rets["net_return_pct"],
                    decided_at,
                )
            else:
                await conn.execute(
                    UPDATE_V8_TRADE_SHADOW_SQL,
                    tid,
                    "pending_exit",
                    bar_dt,
                    sh_sig_dt,
                    sh_reason,
                    None,
                    None,
                    None,
                    None,
                    decided_at,
                )

    async def _maybe_run_hourly_housekeeping(
        self,
        db: Any,
        *,
        bar_ep: int,
        decided_at: datetime,
        skip_store_sync: bool = False,
    ) -> None:
        """Once per UTC hour after a finished scan:
        1. Re-read last 4 days of late 5m revisions via ``refresh_recent_revisions``.
        2. Refresh library cycle status/phase for trades still missing/open.
        Errors are logged and never stop scans.
        """
        cur_utc_hour = int(bar_ep) // 3600
        if self._last_hourly_housekeeping_hour == cur_utc_hour:
            return
        self._last_hourly_housekeeping_hour = cur_utc_hour

        if not skip_store_sync:
            try:
                upd = await self.store.refresh_recent_revisions(
                    db,
                    bar_ep,
                    days=4,
                    overlap_minutes=10,
                    now_epoch=int(decided_at.timestamp()),
                )
                if upd.cells_changed:
                    log.info(
                        "v8_hourly_revision_sweep_done",
                        bar_epoch=bar_ep,
                        rows=upd.rows_applied,
                        cells_changed=upd.cells_changed,
                        days_written=len(upd.days_written),
                    )
            except Exception as exc:
                log.warning(
                    "v8_hourly_revision_sweep_failed",
                    bar_epoch=bar_ep,
                    error=f"{type(exc).__name__}: {exc}",
                )

        try:
            async with db_transaction(db) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                has_cycles_tbl = bool(
                    await conn.fetchval(CHECK_LIBRARY_CYCLES_EXISTS_SQL)
                )
                if not has_cycles_tbl:
                    return
                cyc_trades = await conn.fetch(FETCH_OPEN_CYCLE_TRADES_SQL)
                for ct in cyc_trades:
                    ct_dec = ct["decision_bar"]
                    cyc_row = await conn.fetchrow(
                        FETCH_CYCLE_FOR_SYMBOL_SQL, str(ct["symbol"]), ct_dec
                    )
                    cyc_id, cyc_st, cyc_ph = _map_cycle_status_and_phase(
                        cyc_row, ct_dec
                    )
                    if cyc_id is not None and (
                        cyc_id != ct["cycle_id"] or cyc_st != ct["cycle_status"]
                    ):
                        await conn.execute(
                            UPDATE_V8_TRADE_CYCLE_SQL,
                            int(ct["id"]),
                            cyc_id,
                            cyc_st,
                            cyc_ph,
                            decided_at,
                        )
        except Exception as exc:
            log.warning(
                "v8_hourly_cycle_refresh_failed",
                bar_epoch=bar_ep,
                error=f"{type(exc).__name__}: {exc}",
            )

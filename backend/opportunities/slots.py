"""8 live long-entry pick slots: case-library rise types only, hard bans, confirmation.

Per-minute job running after cycle_watch. Slots hold LONG entries ONLY from
case-library rise types (Tier 1: s1_slow; Tier 2: early & uncrowded s4_build).
r1_long / up-model picks no longer feed slots; s2_rocket and s3_retail_long
never enter. Top signals (T1/T2/T3 broke/T4, 红灯, top_watch, 别碰, past_top)
are EXIT signals for held positions and act as hard ENTRY bans here so we
never enter on minute t and exit on minute t+1. Never invents fake EV: each
slot carries ``观察中 · 样本不足`` until n >= 30 matured outcomes exist. Empty
slots remain empty; hard bans and lost conditions evict immediately.
"""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel, field_validator

from backend.opportunities.cycle_watch import sum_short_funding
from backend.opportunities.exit_signals import (
    ENTRY_BAN_WINDOW,
    FORCE_CUSTOM_PLAN_SQL,
    SLOT_MINUTE_FRESHNESS,
    ExitTrigger,
    find_earliest_causal_exit,
    load_historical_exit_events,
)
from backend.opportunities.picks import (
    ENTRY_MISSING_GRACE,
    ENTRY_PRICES_SQL,
    EXCLUDED_SYMBOLS,
    FILL_SLACK,
    FINAL_PATHS_SQL,
    H24,
    H48,
    MINUTE,
    R1_LONG_ELIGIBLE_REDIS_KEY,
    Direction,
    _compute_alt_baselines_db,
    compute_outcomes,
    finite,
    floor_minute,
    is_hint_avoid,
    positive,
)

log = logging.getLogger(__name__)

LOCK = 420227
PICK_SLOTS_REDIS_KEY = "opportunities:pick_slots:v2"
PICK_SLOTS_REDIS_TTL = 180

MAX_SLOTS = 8
ENTER_CONSECUTIVE_MINUTES = 2
MIN_VOL_24H_USD = 1_000_000.0
R1_MAX_AGE = timedelta(minutes=20)
S4_MAX_RISE = 0.50
S4_MAX_RETAIL_LS = 1.2
SAMPLE_BADGE_MIN_N = 30
SAMPLE_BADGE_TEXT = "观察中 · 样本不足"
MAX_FILL_PER_TICK = 5

HOUR = timedelta(hours=1)
X2_SL_PCT = 0.10
X2_HOLD = H48
X2_ROUND_TRIP_FEE = 0.003
X2_MIN_COVERAGE_RATIO = 0.95
X2_MAX_FILL_PER_TICK = 2
X2_FUNDING_PROBE_WINDOW = timedelta(minutes=5)
X2_REVIEW_DATE = "2027-01-25"
X2_SAMPLE_MIN_N = 30
X2_SAMPLE_BADGE = "样本不足"
X2_BASELINE_LABEL = "同小时山寨基准（−10%止损/48h，无见顶离场）"

S1_RULE_TAG = "S1 慢逼空"
S4_RULE_TAG = "S4 加仓拉升·未拥挤"

SCAN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
FILL_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

# Keep "rank_drop" in the enum for historical DB rows; live exits only use
# "banned" (hard ban / exit signal) or "ineligible" (cleared / lost condition).
ExitReason = Literal["rank_drop", "banned", "ineligible"]

# Transparent LONG-entry tiers (lower = higher priority; documented in docs/RULES.md):
# Tier 1: S1 slow squeeze (active rise event or squeeze pump)
# Tier 2: S4 build-up (early: rise_so_far < 50%, uncrowded: live retail LS < 1.2)
RULE_TIER = {
    "s1_slow": 1,
    "s4_build": 2,
}

ACTIVE_RISE_TYPES_SQL = """
SELECT cte.symbol, cte.cycle_id, cte.kind, cte.type, cte.first_at,
       cte.price_at, cte.ref_high, cte.metrics, lc.start_price
FROM cycle_type_events cte
LEFT JOIN library_cycles lc ON lc.id = cte.cycle_id
WHERE cte.cleared_at IS NULL
  AND cte.kind = 'rise'
  AND cte.type IN ('s1_slow', 's4_build')
"""

ACTIVE_S1_SQUEEZE_SQL = """
SELECT s.symbol, s.cycle_id, s.kind, s.squeeze_type,
       s.on_at AS first_at, s.funding_bps_last, s.metrics, lc.start_price
FROM cycle_watch_squeeze s
LEFT JOIN library_cycles lc ON lc.id = s.cycle_id
WHERE s.off_at IS NULL AND s.kind = 'pump' AND s.squeeze_type = 's1_slow'
"""

ACTIVE_EXIT_TOP_TYPES_SQL = """
SELECT symbol, type
FROM cycle_type_events
WHERE kind = 'top'
  AND (
      (cleared_at IS NULL AND type IN ('t1_blowoff', 't2_post_short', 't4_long_crowd'))
      OR (type = 't3_platform' AND clear_reason = 'broke' AND cleared_at >= $1)
  )
"""

RECENT_TOP_WATCH_SQL = """
SELECT DISTINCT symbol
FROM top_watch_signals
WHERE signal_at >= $1 AND signal_at <= $2
"""

MINUTE_LIVE_SQL = """
SELECT DISTINCT ON (symbol) symbol, time, price_close AS price,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
    CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp,
    CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding,
    CASE WHEN oi_status = 'VALID' THEN oi_usd END AS oi
FROM market_features_1m
WHERE time >= $1 AND time <= $2
  AND price_close > 0 AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""

VOL_24H_SQL = """
SELECT symbol, coalesce(sum(volume_usd), 0)::float8 AS vol_24h
FROM feature_hourly
WHERE hour >= $1 AND hour <= $2
  AND volume_usd IS NOT NULL AND volume_usd > 0
GROUP BY symbol
"""

FRESH_WARNINGS_SQL = """
SELECT symbol, state, updated_at, minute_at
FROM top_warning_live
WHERE updated_at >= $1 AND minute_at >= $1
"""

ACTIVE_SLOT_EVENTS_SQL = """
SELECT id, symbol, direction, slot_index, entered_at, enter_reason,
       rule_tier, rule_sources, rule_tags, strength, snapshot, price_at_enter
FROM pick_slot_events
WHERE exited_at IS NULL
ORDER BY slot_index ASC, id ASC
"""

MATURED_SLOT_COUNT_SQL = """
SELECT count(*)::bigint
FROM pick_slot_events
WHERE filled_at IS NOT NULL AND NOT censored
"""

INSERT_SLOT_EVENT_SQL = """
INSERT INTO pick_slot_events (
    symbol, direction, slot_index, entered_at, enter_reason,
    rule_tier, rule_sources, rule_tags, strength, snapshot,
    price_at_enter, entry_bar_time
)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10::jsonb, $11, $12)
RETURNING id
"""

CLOSE_SLOT_EVENT_SQL = """
UPDATE pick_slot_events
SET exited_at = $2,
    exit_reason = $3,
    snapshot = coalesce(snapshot, '{}'::jsonb) || $4::jsonb
WHERE id = $1 AND exited_at IS NULL
"""

UPDATE_SLOT_LIVE_SQL = """
UPDATE pick_slot_events
SET rule_tier = $2,
    rule_sources = $3::jsonb,
    rule_tags = $4::jsonb,
    strength = $5,
    snapshot = $6::jsonb
WHERE id = $1 AND exited_at IS NULL
"""

UNFILLED_SLOT_EVENTS_SQL = """
SELECT id, symbol, direction, entered_at, entry_bar_time, entry_price,
       ret_1h, ret_4h, ret_24h, alt_ret_24h, alt_n, alt_missing,
       mfe_24h, mae_24h, first_touch, censored
FROM pick_slot_events
WHERE filled_at IS NULL
  AND (
      (entry_price IS NULL AND entry_bar_time + interval '10 minutes' <= $1)
      OR (ret_1h IS NULL AND entry_bar_time + interval '1 hour 10 minutes' <= $1)
      OR (ret_4h IS NULL AND entry_bar_time + interval '4 hours 10 minutes' <= $1)
      OR (ret_24h IS NULL AND entry_bar_time + interval '24 hours 10 minutes' <= $1)
      OR (alt_ret_24h IS NULL AND entry_bar_time + interval '24 hours 10 minutes' <= $1)
      OR (entry_bar_time + interval '48 hours 10 minutes' <= $1)
  )
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
"""

UPDATE_SLOT_OUTCOME_SQL = """
UPDATE pick_slot_events
SET entry_price = $2,
    ret_1h = $3,
    ret_4h = $4,
    ret_24h = $5,
    alt_ret_24h = $6,
    alt_n = $7,
    alt_missing = $8,
    mfe_24h = $9,
    mae_24h = $10,
    first_touch = $11,
    censored = $12,
    filled_at = $13
WHERE id = $1
"""

RECENT_UNFILLED_X2_SLOT_SYMS_SQL = """
SELECT DISTINCT symbol
FROM pick_slot_events
WHERE x2_filled_at IS NULL
  AND entered_at >= $1
"""

UNFILLED_SLOT_X2_SQL = """
SELECT id, symbol, direction, entry_bar_time, entry_price
FROM pick_slot_events
WHERE x2_filled_at IS NULL
  AND date_trunc('hour', entry_bar_time, 'UTC')
      + interval '49 hours 15 minutes' <= $1
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
"""

X2_MINUTE_PATH_SQL = """
SELECT time, price_high, price_low, price_close,
       CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding_rate
FROM market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz - interval '5 minutes'
  AND time <= $3
  AND is_final
ORDER BY time
"""

X2_ALT_HOURLY_SQL = """
SELECT symbol, hour, open, high, low, close, funding_avg
FROM feature_hourly
WHERE hour >= $1 AND hour <= $2
  AND symbol <> ALL($3::text[])
ORDER BY symbol, hour
"""

UPDATE_SLOT_X2_SQL = """
UPDATE pick_slot_events
SET entry_price = coalesce(entry_price, $2),
    x2_exit_at = $3,
    x2_exit_reason = $4,
    x2_exit_signal = $5,
    x2_gross = $6,
    x2_carry = $7,
    x2_net = $8,
    x2_alt_net = $9,
    x2_filled_at = $10
WHERE id = $1 AND x2_filled_at IS NULL
"""

SLOT_JOURNAL_ROWS_SQL = """
SELECT ret_24h, alt_ret_24h, first_touch, censored, filled_at,
       x2_exit_reason, x2_exit_signal, x2_net, x2_alt_net, x2_filled_at
FROM pick_slot_events
"""


@dataclass
class SlotCandidate:
    symbol: str
    direction: Direction
    rule_tier: int
    rule_sources: list[str]
    rule_tags: list[str]
    strength: float
    price: float
    vol_24h: float
    rise_so_far: float | None = None
    first_at: datetime | None = None
    snapshot: dict = field(default_factory=dict)

    @property
    def key(self) -> tuple[str, Direction]:
        return (self.symbol, self.direction)


@dataclass
class ActiveSlot:
    event_id: int | None
    slot_index: int
    symbol: str
    direction: Direction
    entered_at: datetime
    enter_reason: str
    rule_tier: int
    rule_sources: list[str]
    rule_tags: list[str]
    strength: float
    price_at_enter: float | None
    current_price: float | None
    snapshot: dict = field(default_factory=dict)

    @property
    def key(self) -> tuple[str, Direction]:
        return (self.symbol, self.direction)


_EXCLUDED_SLOT_TAGS = frozenset({"负资金费"})
_NUMERIC_SLOT_TAG_PREFIXES = ("持仓 ", "资金费 ", "拉升期资金费 ")


def clean_slot_tags(tags: list[str] | tuple[str, ...]) -> list[str]:
    """Keep only joint-rule names on slot chips; strip descriptive/numeric tags."""
    out: list[str] = []
    for raw in tags:
        tag = str(raw).strip()
        if not tag or tag in _EXCLUDED_SLOT_TAGS:
            continue
        if any(tag.startswith(prefix) for prefix in _NUMERIC_SLOT_TAG_PREFIXES):
            continue
        if tag not in out:
            out.append(tag)
    return out


class SlotItem(BaseModel):
    slot_index: int
    symbol: str
    direction: Direction
    rule_tier: int
    rule_sources: list[str]
    rule_tags: list[str]
    strength: float
    badge: str | None
    sample_n: int
    entered_at: datetime
    price_at_enter: float | None
    current_price: float | None
    ret_since_entry: float | None
    rise_pct: float | None = None
    funding_bps: float | None = None
    oi_chg_pct: float | None = None
    ls: float | None = None
    tp: float | None = None
    vol_24h_usd: float | None = None
    jev_chosen: bool = False
    jev_prob: float | None = None
    jev_tp_prob: float | None = None

    @field_validator("rule_tags", mode="after")
    @classmethod
    def _sanitize_rule_tags(cls, value: list[str]) -> list[str]:
        return clean_slot_tags(value)


class SlotX2Summary(BaseModel):
    n: int = 0
    win_rate: float | None = None
    mean_net: float | None = None
    mean_alt_net: float | None = None
    mean_excess: float | None = None
    sl_count: int = 0
    top_exit_count: int = 0
    time_count: int = 0
    censored: int = 0
    pending: int = 0
    sample_insufficient: bool = True
    badge: str | None = X2_SAMPLE_BADGE
    baseline_label: str = X2_BASELINE_LABEL


class SlotLegacy24hSummary(BaseModel):
    n: int = 0
    n_24h: int = 0
    hit_rate_24h: float | None = None
    avg_ret_24h: float | None = None
    avg_excess_24h: float | None = None
    tp10: int = 0
    sl5: int = 0
    both: int = 0
    none: int = 0
    censored: int = 0


class SlotJournalSummary(BaseModel):
    review_date: str = X2_REVIEW_DATE
    min_n: int = X2_SAMPLE_MIN_N
    x2: SlotX2Summary = SlotX2Summary()
    legacy_24h: SlotLegacy24hSummary = SlotLegacy24hSummary()


def _parse_json(raw, default):
    if raw is None:
        return default
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return default
    return raw


def check_hard_bans(
    symbol: str,
    direction: Direction,
    *,
    minute: dict | None,
    vol_24h: float | None,
    warning_state: str | None,
    active_exit_signal: str | None = None,
    now: datetime,
) -> str | None:
    """Return the ban reason if (symbol, direction) violates any hard entry ban."""
    if direction != "long":
        return "long_only"
    if symbol in EXCLUDED_SYMBOLS:
        return "excluded_major"
    if minute is None:
        return "stale_data"
    stamp = minute.get("time")
    price = finite(minute.get("price"))
    if (
        stamp is None
        or stamp > now
        or (now - stamp) > SLOT_MINUTE_FRESHNESS
        or not positive(price)
    ):
        return "stale_data"
    vol = finite(vol_24h)
    if vol is None or vol < MIN_VOL_24H_USD:
        return "low_volume"
    funding = finite(minute.get("funding"))
    ls = finite(minute.get("ls"))
    if is_hint_avoid(
        symbol, is_past_top=warning_state == "past_top", funding=funding, ls=ls
    ):
        return "hint_avoid"
    if warning_state in ("lit", "past_top"):
        return f"warning_{warning_state}"
    if active_exit_signal:
        return f"exit_{active_exit_signal}"
    return None


_MAX_DT = datetime.max.replace(tzinfo=timezone.utc)


def _parse_dt(raw) -> datetime | None:
    if isinstance(raw, datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
    if isinstance(raw, str):
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return None


def _compute_rise_so_far(live_price: float, start_price: float | None) -> float | None:
    if not positive(live_price) or not positive(start_price):
        return None
    return float(live_price) / float(start_price) - 1.0


def _add_source(
    bucket: dict[tuple[str, Direction], SlotCandidate],
    *,
    symbol: str,
    source: str,
    tags: list[str],
    strength: float,
    minute: dict,
    vol_24h: float,
    rise_so_far: float | None,
    first_at: datetime | None,
    extra_snapshot: dict,
) -> None:
    tier = RULE_TIER[source]
    direction: Direction = "long"
    key = (symbol, direction)
    price = float(minute["price"])
    existing = bucket.get(key)
    if existing is None:
        snap = {
            "price": price,
            "vol_24h_usd": vol_24h,
            "funding": finite(minute.get("funding")),
            "ls": finite(minute.get("ls")),
            "tp": finite(minute.get("tp")),
            "oi": finite(minute.get("oi")),
            **extra_snapshot,
        }
        bucket[key] = SlotCandidate(
            symbol=symbol,
            direction=direction,
            rule_tier=tier,
            rule_sources=[source],
            rule_tags=list(dict.fromkeys(tags)),
            strength=float(strength),
            price=price,
            vol_24h=vol_24h,
            rise_so_far=rise_so_far,
            first_at=first_at,
            snapshot=snap,
        )
        return
    if source not in existing.rule_sources:
        existing.rule_sources.append(source)
    for tag in tags:
        if tag not in existing.rule_tags:
            existing.rule_tags.append(tag)
    if tier < existing.rule_tier or (
        tier == existing.rule_tier and strength > existing.strength
    ):
        existing.rule_tier = tier
        existing.strength = float(strength)
    if rise_so_far is not None and (
        existing.rise_so_far is None or rise_so_far < existing.rise_so_far
    ):
        existing.rise_so_far = rise_so_far
    if first_at is not None and (
        existing.first_at is None or first_at < existing.first_at
    ):
        existing.first_at = first_at
    for k, v in extra_snapshot.items():
        if v is not None or k not in existing.snapshot:
            existing.snapshot[k] = v


def _candidate_sort_key(
    cand: SlotCandidate,
) -> tuple[int, float, datetime, str, Direction]:
    rise_key = cand.rise_so_far if cand.rise_so_far is not None else float("inf")
    first_key = cand.first_at if cand.first_at is not None else _MAX_DT
    return (cand.rule_tier, rise_key, first_key, cand.symbol, cand.direction)


def build_candidates(
    *,
    r1_picks: list[dict] | tuple[dict, ...] = (),
    cycle_types: list[dict],
    active_squeezes: list[dict],
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    active_exits: dict[str, str] | None = None,
    now: datetime,
    ineligible_details: dict[str, str] | None = None,
) -> tuple[list[SlotCandidate], dict[tuple[str, Direction], str]]:
    """Evaluate LONG-entry case-library rise-type candidates with hard entry bans.

    Tier 1: active ``s1_slow`` (rise event or pump squeeze).
    Tier 2: active ``s4_build`` while early (``rise_so_far < 50%``) and
            uncrowded (live retail account LS ``< 1.2``).
    ``r1_picks``, ``s2_rocket``, and ``s3_retail_long`` are never eligible.
    """
    _ = r1_picks
    exit_map = active_exits or {}
    banned: dict[tuple[str, Direction], str] = {}
    bucket: dict[tuple[str, Direction], SlotCandidate] = {}

    def eligible(sym: str, direction: Direction) -> bool:
        key = (sym, direction)
        reason = check_hard_bans(
            sym,
            direction,
            minute=minutes.get(sym),
            vol_24h=vol_24h_map.get(sym),
            warning_state=warnings.get(sym),
            active_exit_signal=exit_map.get(sym),
            now=now,
        )
        if reason is not None:
            banned[key] = reason
            return False
        return True

    # Tier 1a. Active S1 slow squeeze (pump) from cycle_watch_squeeze.
    for row in active_squeezes:
        if row.get("kind") != "pump" or row.get("squeeze_type") != "s1_slow":
            continue
        sym = row["symbol"]
        if not eligible(sym, "long"):
            continue
        metrics = _parse_json(row.get("metrics"), {}) or {}
        oi_chg = finite(metrics.get("oi_chg_pct"))
        fbps = finite(row.get("funding_bps_last"))
        strength = max(0.0, (oi_chg or 0.0) / 100.0) + max(0.0, -(fbps or 0.0) / 20.0)
        start_price = finite(row.get("start_price"))
        rise_so_far = _compute_rise_so_far(float(minutes[sym]["price"]), start_price)
        rise_pct = round(rise_so_far * 100.0, 2) if rise_so_far is not None else None
        first_at = _parse_dt(row.get("first_at") or row.get("on_at"))
        _add_source(
            bucket,
            symbol=sym,
            source="s1_slow",
            tags=[S1_RULE_TAG],
            strength=strength,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            rise_so_far=rise_so_far,
            first_at=first_at,
            extra_snapshot={
                "s1_metrics": metrics,
                "cycle_id": row.get("cycle_id"),
                "oi_chg_pct": oi_chg,
                "funding_bps": fbps,
                "start_price": start_price,
                "rise_so_far": rise_so_far,
                "rise_pct": rise_pct,
                "first_at": first_at.isoformat() if first_at is not None else None,
            },
        )

    # Tier 1b. Active cycle_type_events: S1 slow rise.
    for row in cycle_types:
        if row.get("kind") != "rise" or row.get("type") != "s1_slow":
            continue
        sym = row["symbol"]
        if not eligible(sym, "long"):
            continue
        metrics = _parse_json(row.get("metrics"), {}) or {}
        oi_chg = finite(metrics.get("oi_chg_pct"))
        fbps = finite(metrics.get("pump_funding_bps"))
        strength = max(0.0, (oi_chg or 0.0) / 100.0) + max(0.0, -(fbps or 0.0) / 20.0)
        start_price = finite(row.get("start_price"))
        rise_so_far = _compute_rise_so_far(float(minutes[sym]["price"]), start_price)
        rise_pct = round(rise_so_far * 100.0, 2) if rise_so_far is not None else None
        first_at = _parse_dt(row.get("first_at"))
        _add_source(
            bucket,
            symbol=sym,
            source="s1_slow",
            tags=[S1_RULE_TAG],
            strength=strength,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            rise_so_far=rise_so_far,
            first_at=first_at,
            extra_snapshot={
                "s1_metrics": metrics,
                "cycle_id": row.get("cycle_id"),
                "oi_chg_pct": oi_chg,
                "funding_bps": fbps,
                "start_price": start_price,
                "rise_so_far": rise_so_far,
                "rise_pct": rise_pct,
                "first_at": first_at.isoformat() if first_at is not None else None,
            },
        )

    # Tier 2. Active cycle_type_events: S4 build-up (early AND uncrowded only).
    # s2_rocket and s3_retail_long are explicitly excluded.
    for row in cycle_types:
        if row.get("kind") != "rise" or row.get("type") != "s4_build":
            continue
        sym = row["symbol"]
        if (sym, "long") in bucket:
            continue
        if not eligible(sym, "long"):
            continue
        start_price = finite(row.get("start_price"))
        rise_so_far = _compute_rise_so_far(float(minutes[sym]["price"]), start_price)
        if rise_so_far is None:
            if ineligible_details is not None:
                ineligible_details[sym] = "s4_missing_start_price"
            continue
        if rise_so_far >= S4_MAX_RISE:
            if ineligible_details is not None:
                ineligible_details[sym] = "s4_rise_ge_50"
            continue
        ls_val = finite(minutes[sym].get("ls"))
        if ls_val is None:
            if ineligible_details is not None:
                ineligible_details[sym] = "s4_missing_ls"
            continue
        if ls_val >= S4_MAX_RETAIL_LS:
            if ineligible_details is not None:
                ineligible_details[sym] = "s4_ls_ge_1.2"
            continue

        metrics = _parse_json(row.get("metrics"), {}) or {}
        oi_chg = finite(metrics.get("oi_chg_pct"))
        fbps = finite(metrics.get("pump_funding_bps"))
        strength = max(0.0, (oi_chg or 0.0) / 100.0)
        rise_pct = round(rise_so_far * 100.0, 2)
        first_at = _parse_dt(row.get("first_at"))
        _add_source(
            bucket,
            symbol=sym,
            source="s4_build",
            tags=[S4_RULE_TAG],
            strength=strength,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            rise_so_far=rise_so_far,
            first_at=first_at,
            extra_snapshot={
                "s4_metrics": metrics,
                "cycle_id": row.get("cycle_id"),
                "oi_chg_pct": oi_chg,
                "funding_bps": fbps,
                "start_price": start_price,
                "rise_so_far": rise_so_far,
                "rise_pct": rise_pct,
                "first_at": first_at.isoformat() if first_at is not None else None,
            },
        )

    ranked = sorted(bucket.values(), key=_candidate_sort_key)
    return ranked, banned


def apply_hysteresis(
    active_slots: list[ActiveSlot],
    pending_streaks: dict[tuple[str, Direction], int],
    ranked_candidates: list[SlotCandidate],
    *,
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    active_exits: dict[str, str] | None = None,
    ineligible_details: dict[str, str] | None = None,
    now: datetime,
) -> tuple[
    list[ActiveSlot],
    dict[tuple[str, Direction], int],
    list[ActiveSlot],
    list[tuple[ActiveSlot, ExitReason]],
    bool,
]:
    """Apply hard-ban / lost-condition eviction and 2-minute entry confirmation."""
    exit_map = active_exits or {}
    ineligible_map = ineligible_details or {}
    cand_by_key: dict[tuple[str, Direction], SlotCandidate] = {
        c.key: c for c in ranked_candidates
    }

    kept: list[ActiveSlot] = []
    exited: list[tuple[ActiveSlot, ExitReason]] = []
    for slot in sorted(active_slots, key=lambda s: s.slot_index):
        ban = check_hard_bans(
            slot.symbol,
            slot.direction,
            minute=minutes.get(slot.symbol),
            vol_24h=vol_24h_map.get(slot.symbol),
            warning_state=warnings.get(slot.symbol),
            active_exit_signal=exit_map.get(slot.symbol),
            now=now,
        )
        if ban is not None:
            slot.snapshot = {**slot.snapshot, "exit_detail": ban}
            exited.append((slot, "banned"))
            continue

        cand = cand_by_key.get(slot.key)
        if cand is None:
            detail = ineligible_map.get(slot.symbol) or "type_cleared"
            slot.snapshot = {**slot.snapshot, "exit_detail": detail}
            exited.append((slot, "ineligible"))
            continue

        slot.rule_tier = cand.rule_tier
        slot.rule_sources = list(cand.rule_sources)
        slot.rule_tags = list(cand.rule_tags)
        slot.strength = cand.strength
        slot.snapshot = dict(cand.snapshot)
        slot.current_price = cand.price
        kept.append(slot)

    active_keys = {s.key for s in kept}
    used_indices = {s.slot_index for s in kept}
    free_indices = [i for i in range(1, MAX_SLOTS + 1) if i not in used_indices]

    top8_keys = {c.key for c in ranked_candidates[:MAX_SLOTS]}
    next_streaks: dict[tuple[str, Direction], int] = {}
    for key in top8_keys:
        if key in active_keys:
            continue
        next_streaks[key] = pending_streaks.get(key, 0) + 1

    entered: list[ActiveSlot] = []
    for cand in ranked_candidates[:MAX_SLOTS]:
        if not free_indices:
            break
        if cand.key in active_keys:
            continue
        if next_streaks.get(cand.key, 0) < ENTER_CONSECUTIVE_MINUTES:
            continue
        idx = free_indices.pop(0)
        new_slot = ActiveSlot(
            event_id=None,
            slot_index=idx,
            symbol=cand.symbol,
            direction=cand.direction,
            entered_at=now,
            enter_reason=",".join(cand.rule_sources),
            rule_tier=cand.rule_tier,
            rule_sources=list(cand.rule_sources),
            rule_tags=list(cand.rule_tags),
            strength=cand.strength,
            price_at_enter=cand.price,
            current_price=cand.price,
            snapshot=dict(cand.snapshot),
        )
        kept.append(new_slot)
        entered.append(new_slot)
        active_keys.add(cand.key)
        next_streaks.pop(cand.key, None)

    kept.sort(key=lambda s: s.slot_index)
    membership_changed = bool(entered or exited)
    return kept, next_streaks, entered, exited, membership_changed


def compute_ret_since_entry(
    direction: Direction,
    price_at_enter: float | None,
    current_price: float | None,
) -> float | None:
    if not positive(price_at_enter) or not positive(current_price):
        return None
    sign = 1.0 if direction == "long" else -1.0
    return sign * (float(current_price) / float(price_at_enter) - 1.0)


def _extract_slot_metrics(snapshot: dict) -> dict[str, float | None]:
    s1 = snapshot.get("s1_metrics")
    s4 = snapshot.get("s4_metrics")
    type_dict = s1 if isinstance(s1, dict) else (s4 if isinstance(s4, dict) else {})
    rise_pct = finite(snapshot.get("rise_pct"))
    if rise_pct is None:
        rise_so_far = finite(snapshot.get("rise_so_far"))
        if rise_so_far is not None:
            rise_pct = rise_so_far * 100.0
    oi_chg_pct = finite(snapshot.get("oi_chg_pct"))
    if oi_chg_pct is None:
        oi_chg_pct = finite(type_dict.get("oi_chg_pct"))
    funding_bps = finite(snapshot.get("funding_bps"))
    if funding_bps is None:
        funding_bps = finite(type_dict.get("pump_funding_bps"))
    if funding_bps is None:
        raw_funding = finite(snapshot.get("funding"))
        if raw_funding is not None:
            funding_bps = raw_funding * 10000.0
    ls_val = finite(snapshot.get("ls"))
    tp_val = finite(snapshot.get("tp"))
    vol_val = finite(snapshot.get("vol_24h_usd"))
    return {
        "rise_pct": round(rise_pct, 2) if rise_pct is not None else None,
        "funding_bps": round(funding_bps, 2) if funding_bps is not None else None,
        "oi_chg_pct": round(oi_chg_pct, 2) if oi_chg_pct is not None else None,
        "ls": round(ls_val, 3) if ls_val is not None else None,
        "tp": round(tp_val, 3) if tp_val is not None else None,
        "vol_24h_usd": round(vol_val, 2) if vol_val is not None else None,
    }


def slot_to_item(
    slot: ActiveSlot,
    *,
    sample_n: int,
    jev_pick_map: dict[tuple[str, Direction], dict] | None = None,
) -> SlotItem:
    pick_info = (jev_pick_map or {}).get(slot.key)
    metrics = _extract_slot_metrics(slot.snapshot)
    return SlotItem(
        slot_index=slot.slot_index,
        symbol=slot.symbol,
        direction=slot.direction,
        rule_tier=slot.rule_tier,
        rule_sources=list(slot.rule_sources),
        rule_tags=clean_slot_tags(slot.rule_tags),
        strength=round(float(slot.strength), 4),
        badge=SAMPLE_BADGE_TEXT if sample_n < SAMPLE_BADGE_MIN_N else None,
        sample_n=sample_n,
        entered_at=slot.entered_at,
        price_at_enter=slot.price_at_enter,
        current_price=slot.current_price,
        ret_since_entry=compute_ret_since_entry(
            slot.direction, slot.price_at_enter, slot.current_price
        ),
        rise_pct=metrics["rise_pct"],
        funding_bps=metrics["funding_bps"],
        oi_chg_pct=metrics["oi_chg_pct"],
        ls=metrics["ls"],
        tp=metrics["tp"],
        vol_24h_usd=metrics["vol_24h_usd"],
        jev_chosen=pick_info is not None,
        jev_prob=finite(pick_info.get("prob")) if pick_info else None,
        jev_tp_prob=finite(pick_info.get("tp_prob")) if pick_info else None,
    )


async def fill_slot_outcomes(db, now: datetime, limit: int = MAX_FILL_PER_TICK) -> int:
    """Fill pick_slot_events outcomes from FINAL 1m bars (LIMIT 5 per tick)."""
    await db.execute(FILL_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    rows = await db.fetch(UNFILLED_SLOT_EVENTS_SQL, now, limit)
    if not rows:
        return 0

    entry_needed = [r for r in rows if r["entry_price"] is None]
    entry_map: dict[tuple[str, datetime], float] = {}
    if entry_needed:
        syms = sorted({r["symbol"] for r in entry_needed})
        times = sorted({r["entry_bar_time"] for r in entry_needed})
        for er in await db.fetch(ENTRY_PRICES_SQL, syms, times):
            entry_map[(er["symbol"], er["time"])] = float(er["price_close"])

    resolved_entries: dict[int, float | None] = {}
    for row in rows:
        ep = finite(row["entry_price"])
        if ep is None:
            ep = entry_map.get((row["symbol"], row["entry_bar_time"]))
        resolved_entries[row["id"]] = ep

    with_entry = [r for r in rows if positive(resolved_entries[r["id"]])]
    paths_by_symbol: dict[str, list[dict]] = defaultdict(list)
    if with_entry:
        syms = sorted({r["symbol"] for r in with_entry})
        min_start = min(r["entry_bar_time"] for r in with_entry)
        max_end = min(now, max(r["entry_bar_time"] + H48 for r in with_entry))
        if max_end > min_start:
            for pr in await db.fetch(FINAL_PATHS_SQL, syms, min_start, max_end):
                paths_by_symbol[pr["symbol"]].append(dict(pr))

    need_alt = [
        r["entry_bar_time"]
        for r in with_entry
        if r["alt_ret_24h"] is None and now >= r["entry_bar_time"] + H24 + FILL_SLACK
    ]
    alt_baselines = await _compute_alt_baselines_db(db, need_alt) if need_alt else {}

    updated = 0
    for row in rows:
        event_id = row["id"]
        direction: Direction = row["direction"]
        ebt: datetime = row["entry_bar_time"]
        ep = resolved_entries[event_id]

        if not positive(ep):
            if now >= ebt + ENTRY_MISSING_GRACE:
                await db.execute(
                    UPDATE_SLOT_OUTCOME_SQL,
                    event_id,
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
                    True,
                    now,
                )
                updated += 1
            continue

        assert ep is not None
        out = compute_outcomes(
            direction, ep, ebt, paths_by_symbol.get(row["symbol"], []), now
        )
        alt_ret = finite(row["alt_ret_24h"])
        alt_n = row["alt_n"]
        alt_missing = row["alt_missing"]
        if alt_ret is None and ebt in alt_baselines:
            base_long, base_n, base_missing = alt_baselines[ebt]
            alt_n = base_n
            alt_missing = base_missing
            if base_long is not None:
                alt_ret = base_long if direction == "long" else -base_long

        filled_at = now if out["done_48h"] else None
        await db.execute(
            UPDATE_SLOT_OUTCOME_SQL,
            event_id,
            ep,
            out["ret_1h"] if row["ret_1h"] is None else row["ret_1h"],
            out["ret_4h"] if row["ret_4h"] is None else row["ret_4h"],
            out["ret_24h"] if row["ret_24h"] is None else row["ret_24h"],
            alt_ret,
            alt_n,
            alt_missing,
            out["mfe_24h"] if row["mfe_24h"] is None else row["mfe_24h"],
            out["mae_24h"] if row["mae_24h"] is None else row["mae_24h"],
            out["first_touch"] if row["first_touch"] is None else row["first_touch"],
            bool(row["censored"] or out["censored"]),
            filled_at,
        )
        updated += 1
    return updated


async def read_r1_long_eligible_redis(redis) -> dict | None:
    """Read pre-dedupe r1 long eligibility payload cached by coin_picks."""
    if redis is None:
        return None
    raw = await redis.get(R1_LONG_ELIGIBLE_REDIS_KEY)
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except ValueError:
        return None


def extract_fresh_r1_longs(payload: dict | None, now: datetime) -> list[dict] | None:
    """Validate r1 eligibility payload freshness (<= 20 min) and return candidates.

    Returns ``None`` when no payload was provided (allowing DB fallback),
    ``[]`` when the payload is stale (> R1_MAX_AGE) or invalid, or the list of
    qualified long candidate dicts when fresh.
    """
    if payload is None:
        return None
    raw_run_at = payload.get("run_at")
    if isinstance(raw_run_at, datetime):
        run_at = raw_run_at
    elif isinstance(raw_run_at, str):
        try:
            run_at = datetime.fromisoformat(raw_run_at)
        except ValueError:
            return []
    else:
        return []
    if run_at > now or (now - run_at) > R1_MAX_AGE:
        return []
    raw_candidates = payload.get("candidates")
    if not isinstance(raw_candidates, list):
        return []
    out: list[dict] = []
    for item in raw_candidates:
        if not isinstance(item, dict) or not item.get("symbol"):
            continue
        out.append(
            {
                "symbol": item["symbol"],
                "direction": "long",
                "rank": item.get("rank"),
                "score": item.get("score"),
                "rule_reasons": item.get("rule_reasons") or [],
            }
        )
    return out


async def run_slots_db_tick(
    db,
    now: datetime,
    *,
    state: dict | None = None,
    r1_eligible_payload: dict | None = None,
) -> dict:
    """Run one DB tick under the pick_slots lock: update 8 long slots & outcomes."""
    await db.execute(SCAN_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    mem = state if state is not None else {}
    pending_streaks: dict[tuple[str, Direction], int] = mem.setdefault(
        "pending_streaks", {}
    )

    _ = r1_eligible_payload
    cycle_types = [dict(r) for r in await db.fetch(ACTIVE_RISE_TYPES_SQL)]
    active_squeezes = [dict(r) for r in await db.fetch(ACTIVE_S1_SQUEEZE_SQL)]

    # Active exit signals ban new entries & immediately evict existing slots.
    active_exits: dict[str, str] = {}
    for row in await db.fetch(ACTIVE_EXIT_TOP_TYPES_SQL, now - ENTRY_BAN_WINDOW):
        sig = "t3_broke" if row["type"] == "t3_platform" else row["type"]
        active_exits.setdefault(row["symbol"], sig)
    for row in await db.fetch(RECENT_TOP_WATCH_SQL, now - ENTRY_BAN_WINDOW, now):
        active_exits[row["symbol"]] = "top_watch"

    minute_rows = await db.fetch(MINUTE_LIVE_SQL, now - SLOT_MINUTE_FRESHNESS, now)
    minutes = {r["symbol"]: dict(r) for r in minute_rows}

    vol_rows = await db.fetch(VOL_24H_SQL, now - timedelta(hours=25), now)
    vol_24h_map = {r["symbol"]: float(r["vol_24h"]) for r in vol_rows}

    warn_rows = await db.fetch(FRESH_WARNINGS_SQL, now - SLOT_MINUTE_FRESHNESS)
    warnings = {r["symbol"]: r["state"] for r in warn_rows}

    active_rows = await db.fetch(ACTIVE_SLOT_EVENTS_SQL)
    current_slots = [
        ActiveSlot(
            event_id=int(r["id"]),
            slot_index=int(r["slot_index"]),
            symbol=r["symbol"],
            direction=r["direction"],
            entered_at=r["entered_at"],
            enter_reason=r["enter_reason"],
            rule_tier=int(r["rule_tier"]),
            rule_sources=list(_parse_json(r["rule_sources"], [])),
            rule_tags=clean_slot_tags(list(_parse_json(r["rule_tags"], []))),
            strength=float(r["strength"]),
            price_at_enter=finite(r["price_at_enter"]),
            current_price=finite(
                (minutes.get(r["symbol"]) or {}).get("price") or r["price_at_enter"]
            ),
            snapshot=dict(_parse_json(r["snapshot"], {})),
        )
        for r in active_rows
    ]

    ineligible_details: dict[str, str] = {}
    ranked, _banned = build_candidates(
        cycle_types=cycle_types,
        active_squeezes=active_squeezes,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        now=now,
        ineligible_details=ineligible_details,
    )

    next_slots, next_streaks, entered, exited, membership_changed = apply_hysteresis(
        current_slots,
        pending_streaks,
        ranked,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        ineligible_details=ineligible_details,
        now=now,
    )
    mem["pending_streaks"] = next_streaks

    for slot, reason in exited:
        detail = slot.snapshot.get("exit_detail") or reason
        log.info(
            "pick_slot_exit symbol=%s slot=%d reason=%s detail=%s",
            slot.symbol,
            slot.slot_index,
            reason,
            detail,
        )
        if slot.event_id is not None:
            await db.execute(
                CLOSE_SLOT_EVENT_SQL,
                slot.event_id,
                now,
                reason,
                json.dumps({"exit_detail": detail}),
            )

    entry_bar_time = floor_minute(now) + MINUTE
    for slot in entered:
        event_id = await db.fetchval(
            INSERT_SLOT_EVENT_SQL,
            slot.symbol,
            slot.direction,
            slot.slot_index,
            slot.entered_at,
            slot.enter_reason,
            slot.rule_tier,
            json.dumps(slot.rule_sources),
            json.dumps(slot.rule_tags),
            slot.strength,
            json.dumps(slot.snapshot),
            slot.price_at_enter,
            entry_bar_time,
        )
        slot.event_id = int(event_id)

    entered_ids = {s.event_id for s in entered}
    for slot in next_slots:
        if slot.event_id is not None and slot.event_id not in entered_ids:
            await db.execute(
                UPDATE_SLOT_LIVE_SQL,
                slot.event_id,
                slot.rule_tier,
                json.dumps(slot.rule_sources),
                json.dumps(slot.rule_tags),
                slot.strength,
                json.dumps(slot.snapshot),
            )

    filled_slots = await fill_slot_outcomes(db, now)
    filled_x2 = await fill_slot_x2_outcomes(db, now)
    sample_n = int(await db.fetchval(MATURED_SLOT_COUNT_SQL) or 0)

    return {
        "updated_at": now,
        "slots": next_slots,
        "entered": len(entered),
        "exited": len(exited),
        "membership_changed": membership_changed,
        "filled_slots": filled_slots,
        "filled_x2": filled_x2,
        "sample_n": sample_n,
    }


def floor_hour(ts: datetime) -> datetime:
    return ts.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def _latest_valid_x2_close(path: list[dict], end_bar: datetime) -> dict | None:
    lo = end_bar - X2_FUNDING_PROBE_WINDOW
    best = None
    for row in path:
        stamp = row["time"]
        if lo <= stamp <= end_bar and positive(row.get("price_close")):
            best = row
    return best


def _x2_censored() -> dict:
    return {
        "exit_at": None,
        "reason": "censored",
        "exit_signal": None,
        "gross": None,
        "carry": None,
        "net": None,
    }


def simulate_long_x2(
    entry_price: float | None,
    entry_bar_time: datetime,
    minute_rows: list[dict],
    exit_events: list[ExitTrigger],
) -> dict:
    """Simulate causal long X2: SL -10% (low) before top_exit (next 1m close), 48h cap.

    No TP. Coverage >= 95% over (entry_bar_time, exit_bar_time] required else censored.
    Long funding carry = -sum_short_funding at 00/08/16 UTC settlements; 0.30% fee.
    """
    if not positive(entry_price):
        return _x2_censored()
    entry = float(entry_price)
    fill_at = entry_bar_time + MINUTE
    end_bar = entry_bar_time + X2_HOLD
    stop_price = entry * (1.0 - X2_SL_PCT)

    path = sorted(
        (row for row in minute_rows if entry_bar_time < row["time"] <= end_bar),
        key=lambda row: row["time"],
    )
    earliest_sig = find_earliest_causal_exit(
        list(exit_events), after=entry_bar_time, until=end_bar
    )
    sig_bar_time = (
        earliest_sig.exit_bar_time
        if earliest_sig is not None and earliest_sig.exit_bar_time <= end_bar
        else None
    )

    reason: str | None = None
    exit_signal: str | None = None
    exit_bar_time: datetime | None = None
    gross: float | None = None

    for bar in path:
        bt = bar["time"]
        if sig_bar_time is not None and bt > sig_bar_time:
            return _x2_censored()

        # Conservative tie-break: check SL -10% on minute low BEFORE top_exit.
        if positive(bar.get("price_low")) and float(bar["price_low"]) <= stop_price:
            exit_bar_time = bt
            reason = "sl"
            gross = -X2_SL_PCT
            break

        if sig_bar_time is not None and bt == sig_bar_time:
            if not positive(bar.get("price_close")):
                return _x2_censored()
            exit_bar_time = bt
            reason = "top_exit"
            exit_signal = earliest_sig.signal if earliest_sig is not None else None
            gross = float(bar["price_close"]) / entry - 1.0
            break

    if reason is None:
        if sig_bar_time is not None:
            return _x2_censored()
        close_bar = _latest_valid_x2_close(path, end_bar)
        expected = int(X2_HOLD // MINUTE)
        valid = sum(
            1
            for row in path
            if positive(row.get("price_low")) and positive(row.get("price_close"))
        )
        if close_bar is None or valid / expected < X2_MIN_COVERAGE_RATIO:
            return _x2_censored()
        exit_at = fill_at + X2_HOLD
        reason = "time"
        gross = float(close_bar["price_close"]) / entry - 1.0
    else:
        assert exit_bar_time is not None
        expected = max(1, int((exit_bar_time - entry_bar_time) // MINUTE))
        valid = sum(
            1
            for row in path
            if row["time"] <= exit_bar_time
            and positive(row.get("price_low"))
            and positive(row.get("price_close"))
        )
        if valid / expected < X2_MIN_COVERAGE_RATIO:
            return _x2_censored()
        exit_at = exit_bar_time + MINUTE

    assert gross is not None
    short_carry, _missing = sum_short_funding(minute_rows, fill_at, exit_at)
    carry = -short_carry
    return {
        "exit_at": exit_at,
        "reason": reason,
        "exit_signal": exit_signal,
        "gross": gross,
        "carry": carry,
        "net": gross - X2_ROUND_TRIP_FEE + carry,
    }


def _pos_or(primary, fallback) -> float | None:
    if positive(primary):
        return float(primary)
    return float(fallback) if positive(fallback) else None


def compute_long_x2_alt_baseline(
    hourly_rows_by_symbol: dict[str, list[dict]], start_hour: datetime
) -> float | None:
    """Matched hourly alt long baseline: SL -10% / 48h, 0.30% fee, long carry."""
    end_hour = start_hour + 47 * HOUR
    nets: list[float] = []
    for rows in hourly_rows_by_symbol.values():
        by_hour = {b["hour"]: b for b in rows if start_hour <= b["hour"] <= end_hour}
        if start_hour not in by_hour or end_hour not in by_hour:
            continue
        if len(by_hour) / 48.0 < X2_MIN_COVERAGE_RATIO:
            continue
        window = [by_hour[h] for h in sorted(by_hour)]
        entry_raw = window[0].get("open")
        entry = float(entry_raw) if positive(entry_raw) else None
        if entry is None:
            continue
        stop_price = entry * (1.0 - X2_SL_PCT)
        gross: float | None = None
        exit_idx = len(window) - 1
        for idx, bar in enumerate(window):
            lo = _pos_or(bar.get("low"), bar.get("close"))
            if lo is not None and lo <= stop_price:
                gross = -X2_SL_PCT
                exit_idx = idx
                break
        if gross is None:
            last_close = window[-1].get("close")
            if not positive(last_close):
                continue
            gross = float(last_close) / entry - 1.0
        # Long pays positive funding and receives negative funding.
        carry = (
            -sum(
                float(bar["funding_avg"])
                for bar in window[: exit_idx + 1]
                if finite(bar.get("funding_avg"))
            )
            / 8.0
        )
        nets.append(gross - X2_ROUND_TRIP_FEE + carry)
    return sum(nets) / len(nets) if nets else None


async def fill_slot_x2_outcomes(
    db, now: datetime, limit: int = X2_MAX_FILL_PER_TICK
) -> int:
    """Fill X2 trade-style outcomes on due pick_slot_events (LIMIT 2 per tick)."""
    await db.execute(FILL_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    pending = await db.fetch(UNFILLED_SLOT_X2_SQL, now, limit)
    if not pending:
        return 0

    need_entry = [r for r in pending if not positive(r["entry_price"])]
    entry_map: dict[tuple[str, datetime], float] = {}
    if need_entry:
        syms = sorted({r["symbol"] for r in need_entry})
        times = sorted({r["entry_bar_time"] for r in need_entry})
        for er in await db.fetch(ENTRY_PRICES_SQL, syms, times):
            entry_map[(er["symbol"], er["time"])] = float(er["price_close"])

    excluded = list(EXCLUDED_SYMBOLS)
    alt_cache: dict[datetime, float | None] = {}
    filled = 0

    for row in pending:
        entry_bar = row["entry_bar_time"]
        entry_price = (
            float(row["entry_price"])
            if positive(row["entry_price"])
            else entry_map.get((row["symbol"], entry_bar))
        )
        if not positive(entry_price):
            await db.execute(
                UPDATE_SLOT_X2_SQL,
                row["id"],
                None,
                None,
                "censored",
                None,
                None,
                None,
                None,
                None,
                now,
            )
            filled += 1
            continue

        assert entry_price is not None
        minute_rows = [
            dict(r)
            for r in await db.fetch(
                X2_MINUTE_PATH_SQL, row["symbol"], entry_bar, entry_bar + X2_HOLD
            )
        ]
        exit_events_map = await load_historical_exit_events(
            db, [row["symbol"]], entry_bar, entry_bar + X2_HOLD
        )
        sim = simulate_long_x2(
            entry_price,
            entry_bar,
            minute_rows,
            exit_events_map.get(row["symbol"], []),
        )

        start_hour = floor_hour(entry_bar) + HOUR
        if start_hour not in alt_cache:
            alt_rows = await db.fetch(
                X2_ALT_HOURLY_SQL, start_hour, start_hour + 47 * HOUR, excluded
            )
            by_sym: dict[str, list[dict]] = defaultdict(list)
            for item in alt_rows:
                by_sym[item["symbol"]].append(dict(item))
            alt_cache[start_hour] = compute_long_x2_alt_baseline(by_sym, start_hour)
        alt_net = alt_cache[start_hour]

        await db.execute(
            UPDATE_SLOT_X2_SQL,
            row["id"],
            entry_price,
            sim["exit_at"],
            sim["reason"],
            sim["exit_signal"],
            sim["gross"],
            sim["carry"],
            sim["net"],
            alt_net,
            now,
        )
        filled += 1
    return filled


def summarize_slot_journal_rows(rows) -> SlotJournalSummary:
    """Summarize post-deploy X2 trade-style outcomes plus legacy 24h / TP10·SL5."""
    x2_nets: list[float] = []
    x2_alts: list[float] = []
    x2_excesses: list[float] = []
    sl_count = 0
    top_exit_count = 0
    time_count = 0
    x2_censored = 0
    x2_pending = 0

    leg_total = 0
    leg_rets: list[float] = []
    leg_excesses: list[float] = []
    tp10 = 0
    sl5 = 0
    both = 0
    none_touch = 0
    leg_censored = 0

    for row in rows:
        leg_total += 1
        if row.get("censored"):
            leg_censored += 1
        else:
            r24 = finite(row.get("ret_24h"))
            a24 = finite(row.get("alt_ret_24h"))
            if r24 is not None:
                leg_rets.append(r24)
                if a24 is not None:
                    leg_excesses.append(r24 - a24)
            ft = row.get("first_touch")
            if ft == "tp10":
                tp10 += 1
            elif ft == "sl5":
                sl5 += 1
            elif ft == "both":
                both += 1
            elif ft == "none":
                none_touch += 1

        reason = row.get("x2_exit_reason")
        if reason == "pre_deploy":
            continue
        if row.get("x2_filled_at") is None:
            x2_pending += 1
            continue
        net_val = finite(row.get("x2_net"))
        if reason == "censored" or net_val is None:
            x2_censored += 1
            continue
        x2_nets.append(net_val)
        if reason == "sl":
            sl_count += 1
        elif reason == "top_exit":
            top_exit_count += 1
        elif reason == "time":
            time_count += 1
        alt_val = finite(row.get("x2_alt_net"))
        if alt_val is not None:
            x2_alts.append(alt_val)
            x2_excesses.append(net_val - alt_val)

    x2_n = len(x2_nets)
    x2_insufficient = x2_n < X2_SAMPLE_MIN_N
    return SlotJournalSummary(
        review_date=X2_REVIEW_DATE,
        min_n=X2_SAMPLE_MIN_N,
        x2=SlotX2Summary(
            n=x2_n,
            win_rate=sum(v > 0 for v in x2_nets) / x2_n if x2_n else None,
            mean_net=sum(x2_nets) / x2_n if x2_n else None,
            mean_alt_net=sum(x2_alts) / len(x2_alts) if x2_alts else None,
            mean_excess=sum(x2_excesses) / len(x2_excesses) if x2_excesses else None,
            sl_count=sl_count,
            top_exit_count=top_exit_count,
            time_count=time_count,
            censored=x2_censored,
            pending=x2_pending,
            sample_insufficient=x2_insufficient,
            badge=X2_SAMPLE_BADGE if x2_insufficient else None,
            baseline_label=X2_BASELINE_LABEL,
        ),
        legacy_24h=SlotLegacy24hSummary(
            n=leg_total,
            n_24h=len(leg_rets),
            hit_rate_24h=(
                sum(v > 0 for v in leg_rets) / len(leg_rets) if leg_rets else None
            ),
            avg_ret_24h=sum(leg_rets) / len(leg_rets) if leg_rets else None,
            avg_excess_24h=(
                sum(leg_excesses) / len(leg_excesses) if leg_excesses else None
            ),
            tp10=tp10,
            sl5=sl5,
            both=both,
            none=none_touch,
            censored=leg_censored,
        ),
    )


async def read_slot_journal_summary(db) -> SlotJournalSummary:
    rows = await db.fetch(SLOT_JOURNAL_ROWS_SQL)
    return summarize_slot_journal_rows([dict(r) for r in rows])


async def publish_slots_redis(
    redis,
    slots: list[ActiveSlot],
    *,
    updated_at: datetime,
    sample_n: int,
) -> None:
    if redis is None:
        return
    payload = {
        "updated_at": updated_at.isoformat(),
        "sample_n": sample_n,
        "slots": [
            slot_to_item(s, sample_n=sample_n).model_dump(mode="json") for s in slots
        ],
    }
    await redis.set(
        PICK_SLOTS_REDIS_KEY,
        json.dumps(payload),
        ex=PICK_SLOTS_REDIS_TTL,
    )

"""Unified 8-slot live entry pool: long (S1/S4) + short (T4, cap 4), source tags.

Per-minute job running after cycle_watch. One shared 8-slot pool (slot_index 1..8)
holds both LONG entries (Tier 1: s1_slow; Tier 2: early & uncrowded s4_build) and
SHORT entries (Tier 1: fresh T4 long-crowd pullback, capped at MAX_SHORT_IN_POOL=4).
r1_long / up-model picks no longer feed slots; s2_rocket and s3_retail_long never
enter. Held slots are never evicted to make room for the opposite direction. Top
signals (T1/T2/T3 broke/T4, 红灯, top_watch, 别碰, past_top) are EXIT signals for
held longs and act as hard LONG ENTRY bans. Every slot carries a source tag
('feature' | 'case' | 'both', default 'feature') in snapshot and ``观察中 · 样本不足``
until n >= 30 matured outcomes exist per direction. Empty slots remain empty.
"""

import asyncio
import json
import logging
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from backend.library.case_anchors import score_slot_candidates
from backend.opportunities.cycle_watch import (
    compute_paper_short_alt_baseline,
    score_paper_short_e1a,
    sum_short_funding,
)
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
    SHORT_MIN_FUNDING_RATE,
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
PICK_SLOTS_REDIS_KEY = "opportunities:pick_slots:v4"
PICK_SLOTS_REDIS_TTL = 180

MAX_SLOTS = 8
MAX_SHORT_IN_POOL = 4
MAX_SHORT_SLOTS = MAX_SHORT_IN_POOL
ENTER_CONSECUTIVE_MINUTES = 2
MIN_VOL_24H_USD = 1_000_000.0
R1_MAX_AGE = timedelta(minutes=20)
S4_MAX_RISE = 0.50
S4_MAX_RETAIL_LS = 1.2
SHORT_T4_FRESHNESS = timedelta(hours=4)
SHORT_MAX_STOP_PCT = 0.20
SHORT_HOLD = H48
SHORT_USED_LOOKBACK = timedelta(days=30)
SAMPLE_BADGE_MIN_N = 30
SAMPLE_BADGE_TEXT = "观察中 · 样本不足"
MAX_FILL_PER_TICK = 5
CASE_SCORE_TIMEOUT_SECONDS = 3.0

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
SHORT_E1A_BASELINE_LABEL = "同小时山寨做空基准（+20%止损/48h）"

S1_RULE_TAG = "S1 慢逼空"
S4_RULE_TAG = "S4 加仓拉升·未拥挤"
T4_SHORT_RULE_TAG = "T4 多头拥挤回落"

SCAN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
FILL_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

# Keep "rank_drop" in the enum for historical DB rows and >8 deploy-transition
# overflow; normal live exits use "banned" or "ineligible".
ExitReason = Literal["rank_drop", "banned", "ineligible"]
SlotSource = Literal["feature", "case", "both"]
SLOT_SOURCE_DEFAULT: SlotSource = "feature"
SLOT_SOURCES: tuple[SlotSource, ...] = ("feature", "case", "both")
_VALID_SLOT_SOURCES: frozenset[str] = frozenset(SLOT_SOURCES)


def normalize_slot_source(raw: object) -> SlotSource:
    if isinstance(raw, str) and raw in _VALID_SLOT_SOURCES:
        return raw  # type: ignore[return-value]
    return SLOT_SOURCE_DEFAULT


# Transparent entry tiers in the unified 8-slot pool (lower = higher priority):
# Tier 1 = S1 slow squeeze (long) & fresh T4 long-crowd pullback (short, cap 4);
# Tier 2 = early & uncrowded S4 build-up (long).
RULE_TIER = {
    "s1_slow": 1,
    "s4_build": 2,
    "t4_long_crowd": 1,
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

ACTIVE_PUMP_SQUEEZE_SYMS_SQL = """
SELECT DISTINCT symbol
FROM cycle_watch_squeeze
WHERE off_at IS NULL AND kind = 'pump'
"""

ACTIVE_SHORT_T4_SQL = """
SELECT cte.id AS event_id, cte.symbol, cte.cycle_id, cte.kind, cte.type,
       cte.first_at, cte.price_at, cte.ref_high, cte.ref_high_at,
       cte.short_exit_reason, cte.metrics, lc.start_price
FROM cycle_type_events cte
LEFT JOIN library_cycles lc ON lc.id = cte.cycle_id
WHERE cte.cleared_at IS NULL
  AND cte.kind = 'top'
  AND cte.type = 't4_long_crowd'
  AND coalesce(cte.short_exit_reason, '') <> 'pre_deploy'
"""

USED_SHORT_T4_EVENTS_SQL = """
SELECT snapshot->>'t4_event_id' AS t4_event_id,
       snapshot->>'cycle_id' AS cycle_id,
       snapshot->>'ref_high_at' AS ref_high_at
FROM pick_slot_events
WHERE direction = 'short'
  AND entered_at >= $1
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
WHERE direction = 'long' AND filled_at IS NOT NULL AND NOT censored
"""

MATURED_SHORT_SLOT_COUNT_SQL = """
SELECT count(*)::bigint
FROM pick_slot_events
WHERE direction = 'short' AND filled_at IS NOT NULL AND NOT censored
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

UPDATE_SLOT_INDEX_SQL = """
UPDATE pick_slot_events
SET slot_index = $2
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
  AND direction = 'long'
  AND entered_at >= $1
"""

UNFILLED_SLOT_X2_SQL = """
SELECT id, symbol, direction, entry_bar_time, entry_price, snapshot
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
SELECT direction, snapshot, ret_24h, alt_ret_24h, first_touch, censored, filled_at,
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
    source: SlotSource = SLOT_SOURCE_DEFAULT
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
    source: SlotSource = SLOT_SOURCE_DEFAULT

    def __post_init__(self) -> None:
        if self.source == SLOT_SOURCE_DEFAULT and isinstance(self.snapshot, dict):
            self.source = normalize_slot_source(self.snapshot.get("source"))
        else:
            self.source = normalize_slot_source(self.source)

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


CaseHint = Literal["support", "unsupport"]


class SlotItem(BaseModel):
    slot_index: int
    symbol: str
    direction: Direction
    source: SlotSource = SLOT_SOURCE_DEFAULT
    case_disagree: bool = False
    case_hint: CaseHint | None = None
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
    ref_high: float | None = None
    stop_price: float | None = None
    jev_chosen: bool = False
    jev_prob: float | None = None
    jev_tp_prob: float | None = None

    @field_validator("source", mode="before")
    @classmethod
    def _normalize_source(cls, value: object) -> SlotSource:
        return normalize_slot_source(value)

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


class SlotShortE1aSummary(BaseModel):
    n: int = 0
    win_rate: float | None = None
    mean_net: float | None = None
    mean_alt_net: float | None = None
    mean_excess: float | None = None
    sl_count: int = 0
    time_count: int = 0
    censored: int = 0
    pending: int = 0
    sample_insufficient: bool = True
    badge: str | None = X2_SAMPLE_BADGE
    baseline_label: str = SHORT_E1A_BASELINE_LABEL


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


def _default_long_by_source() -> dict[SlotSource, SlotX2Summary]:
    return {src: SlotX2Summary() for src in SLOT_SOURCES}


def _default_short_by_source() -> dict[SlotSource, SlotShortE1aSummary]:
    return {src: SlotShortE1aSummary() for src in SLOT_SOURCES}


class SlotJournalBySource(BaseModel):
    long_x2: dict[SlotSource, SlotX2Summary] = Field(
        default_factory=_default_long_by_source
    )
    short_e1a: dict[SlotSource, SlotShortE1aSummary] = Field(
        default_factory=_default_short_by_source
    )


class SlotJournalSummary(BaseModel):
    review_date: str = X2_REVIEW_DATE
    min_n: int = X2_SAMPLE_MIN_N
    x2: SlotX2Summary = Field(default_factory=SlotX2Summary)
    short_e1a: SlotShortE1aSummary = Field(default_factory=SlotShortE1aSummary)
    by_source: SlotJournalBySource = Field(default_factory=SlotJournalBySource)
    legacy_24h: SlotLegacy24hSummary = Field(default_factory=SlotLegacy24hSummary)


def _parse_json(raw, default):
    if raw is None:
        return default
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return default
    return raw


def check_long_hard_bans(
    symbol: str,
    *,
    minute: dict | None,
    vol_24h: float | None,
    warning_state: str | None,
    active_exit_signal: str | None = None,
    now: datetime,
) -> str | None:
    """Return the ban reason if a LONG entry violates any hard ban."""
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


def check_short_hard_bans(
    symbol: str,
    *,
    minute: dict | None,
    vol_24h: float | None,
    warning_state: str | None,
    has_pump_squeeze: bool = False,
    now: datetime,
) -> str | None:
    """Return the ban reason if a SHORT entry violates any hard ban.

    Does NOT re-check live retail LS (already gated at T4 trigger time).
    """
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
    if has_pump_squeeze:
        return "squeeze_pump"
    funding = finite(minute.get("funding"))
    if funding is None or funding <= SHORT_MIN_FUNDING_RATE:
        return "negative_funding"
    ls = finite(minute.get("ls"))
    if is_hint_avoid(
        symbol, is_past_top=warning_state == "past_top", funding=funding, ls=ls
    ):
        return "hint_avoid"
    return None


def check_hard_bans(
    symbol: str,
    direction: Direction,
    *,
    minute: dict | None,
    vol_24h: float | None,
    warning_state: str | None,
    active_exit_signal: str | None = None,
    has_pump_squeeze: bool = False,
    now: datetime,
) -> str | None:
    """Return the ban reason if (symbol, direction) violates any hard entry ban."""
    if direction == "long":
        return check_long_hard_bans(
            symbol,
            minute=minute,
            vol_24h=vol_24h,
            warning_state=warning_state,
            active_exit_signal=active_exit_signal,
            now=now,
        )
    return check_short_hard_bans(
        symbol,
        minute=minute,
        vol_24h=vol_24h,
        warning_state=warning_state,
        has_pump_squeeze=has_pump_squeeze,
        now=now,
    )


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
    entry_source: SlotSource = SLOT_SOURCE_DEFAULT,
) -> None:
    tier = RULE_TIER[source]
    direction: Direction = "long"
    key = (symbol, direction)
    price = float(minute["price"])
    norm_source = normalize_slot_source(entry_source)
    existing = bucket.get(key)
    if existing is None:
        snap = {
            "price": price,
            "vol_24h_usd": vol_24h,
            "funding": finite(minute.get("funding")),
            "ls": finite(minute.get("ls")),
            "tp": finite(minute.get("tp")),
            "oi": finite(minute.get("oi")),
            "source": norm_source,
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
            source=norm_source,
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
    long_case_scores: dict[str, dict] | None = None,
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

    if long_case_scores:
        for cand in bucket.values():
            cid = cand.snapshot.get("cycle_id")
            primary_rule = cand.rule_sources[0] if cand.rule_sources else None
            if cid is None or not primary_rule:
                continue
            cscore = long_case_scores.get(f"{cid}:{primary_rule}")
            if cscore is None:
                continue
            hint: CaseHint = "support" if cscore.get("fire") else "unsupport"
            cand.snapshot["case_hint"] = hint
            cand.snapshot["case_score"] = {
                "fire": bool(cscore.get("fire")),
                "win_share": finite(cscore.get("win_share")),
                "mean_net": finite(cscore.get("mean_net")),
                "mean_excess": finite(cscore.get("mean_excess")),
                "pool_cycles": cscore.get("pool_cycles"),
                "k": cscore.get("k"),
            }

    ranked = sorted(bucket.values(), key=_candidate_sort_key)
    return ranked, banned


def _short_event_keys(row: dict) -> tuple[str | None, tuple[str, str] | None]:
    raw_id = row.get("event_id") if row.get("event_id") is not None else row.get("id")
    eid = str(raw_id) if raw_id is not None else None
    cid = row.get("cycle_id")
    rha = _parse_dt(row.get("ref_high_at"))
    pair = (str(cid), rha.isoformat()) if cid is not None and rha is not None else None
    return eid, pair


def _used_event_sets(
    used_rows: list[dict] | tuple[dict, ...] = (),
) -> tuple[set[str], set[tuple[str, str]]]:
    used_ids: set[str] = set()
    used_pairs: set[tuple[str, str]] = set()
    for row in used_rows:
        eid = row.get("t4_event_id")
        if eid is not None and str(eid):
            used_ids.add(str(eid))
        cid = row.get("cycle_id")
        rha = _parse_dt(row.get("ref_high_at"))
        if cid is not None and rha is not None:
            used_pairs.add((str(cid), rha.isoformat()))
    return used_ids, used_pairs


def build_short_candidates(
    *,
    t4_events: list[dict] | tuple[dict, ...],
    used_t4_events: list[dict] | tuple[dict, ...] = (),
    pump_squeeze_syms: set[str] | frozenset[str] = frozenset(),
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    t4_case_scores: dict[str, dict] | None = None,
    now: datetime,
    ineligible_details: dict[str, str] | None = None,
) -> tuple[list[SlotCandidate], dict[tuple[str, Direction], str]]:
    """Evaluate SHORT-entry T4 long-crowd candidates for the separate 4-slot pool.

    Gates: uncleared post-deploy t4_long_crowd, now - first_at <= 4h, each event
    enters at most once, live price < ref_high, fresh minute, 24h vol >= $1M,
    not BTC/ETH, no active squeeze pump, funding_rate > -0.0005, not hint_avoid.
    Does NOT re-check live retail LS.
    """
    used_ids, used_pairs = _used_event_sets(used_t4_events)
    banned: dict[tuple[str, Direction], str] = {}
    bucket: dict[tuple[str, Direction], SlotCandidate] = {}

    for row in t4_events:
        if row.get("kind") != "top" or row.get("type") != "t4_long_crowd":
            continue
        if row.get("short_exit_reason") == "pre_deploy":
            continue
        sym = row["symbol"]
        first_at = _parse_dt(row.get("first_at"))
        if first_at is None or now < first_at or (now - first_at) > SHORT_T4_FRESHNESS:
            if ineligible_details is not None:
                ineligible_details[sym] = "t4_stale_4h"
            continue

        eid, pair = _short_event_keys(row)
        if (eid is not None and eid in used_ids) or (
            pair is not None and pair in used_pairs
        ):
            if ineligible_details is not None:
                ineligible_details[sym] = "t4_already_entered"
            continue

        ban = check_short_hard_bans(
            sym,
            minute=minutes.get(sym),
            vol_24h=vol_24h_map.get(sym),
            warning_state=warnings.get(sym),
            has_pump_squeeze=sym in pump_squeeze_syms,
            now=now,
        )
        if ban is not None:
            banned[(sym, "short")] = ban
            continue

        minute = minutes[sym]
        price = float(minute["price"])
        ref_high = finite(row.get("ref_high"))
        if not positive(ref_high) or price >= float(ref_high):
            if ineligible_details is not None:
                ineligible_details[sym] = "price_ge_ref_high"
            continue

        assert ref_high is not None
        stop_price = min(float(ref_high), price * (1.0 + SHORT_MAX_STOP_PCT))
        drawdown_from_high = 1.0 - price / float(ref_high)
        metrics = _parse_json(row.get("metrics"), {}) or {}
        start_price = finite(row.get("start_price"))
        rise_so_far = _compute_rise_so_far(price, start_price)
        rise_pct = round(rise_so_far * 100.0, 2) if rise_so_far is not None else None
        ref_high_at = _parse_dt(row.get("ref_high_at"))
        funding = finite(minute.get("funding"))
        cscore = (t4_case_scores or {}).get(eid) if eid is not None else None
        if cscore is not None and cscore.get("fire"):
            slot_source: SlotSource = "both"
            case_disagree = False
        elif cscore is not None:
            slot_source = SLOT_SOURCE_DEFAULT
            case_disagree = True
        else:
            slot_source = SLOT_SOURCE_DEFAULT
            case_disagree = False

        snap = {
            "price": price,
            "vol_24h_usd": float(vol_24h_map[sym]),
            "funding": funding,
            "funding_bps": round(funding * 10000.0, 2) if funding is not None else None,
            "ls": finite(minute.get("ls")),
            "tp": finite(minute.get("tp")),
            "oi": finite(minute.get("oi")),
            "source": slot_source,
            "case_disagree": case_disagree,
            "ref_high": float(ref_high),
            "stop": stop_price,
            "t4_event_id": eid,
            "cycle_id": row.get("cycle_id"),
            "ref_high_at": ref_high_at.isoformat() if ref_high_at is not None else None,
            "first_at": first_at.isoformat(),
            "start_price": start_price,
            "rise_so_far": rise_so_far,
            "rise_pct": rise_pct,
            "t4_metrics": metrics,
        }
        if cscore is not None:
            snap["case_score"] = {
                "fire": bool(cscore.get("fire")),
                "win_share": finite(cscore.get("win_share")),
                "mean_net": finite(cscore.get("mean_net")),
                "mean_excess": finite(cscore.get("mean_excess")),
                "pool_cycles": cscore.get("pool_cycles"),
                "k": cscore.get("k"),
            }
        cand = SlotCandidate(
            symbol=sym,
            direction="short",
            rule_tier=RULE_TIER["t4_long_crowd"],
            rule_sources=["t4_long_crowd"],
            rule_tags=[T4_SHORT_RULE_TAG],
            strength=round(max(0.0, drawdown_from_high), 4),
            price=price,
            vol_24h=float(vol_24h_map[sym]),
            rise_so_far=rise_so_far,
            first_at=first_at,
            source=slot_source,
            snapshot=snap,
        )
        key = (sym, "short")
        prev = bucket.get(key)
        if prev is None or (
            cand.first_at is not None
            and (prev.first_at is None or cand.first_at > prev.first_at)
        ):
            bucket[key] = cand

    ranked = sorted(
        bucket.values(),
        key=lambda c: (
            0 if c.source == "both" else 1,
            c.rule_tier,
            -(c.first_at.timestamp() if c.first_at is not None else 0.0),
            c.symbol,
        ),
    )
    return ranked, banned


def reconcile_transition_slots(
    active_slots: list[ActiveSlot],
) -> tuple[list[ActiveSlot], list[ActiveSlot], list[tuple[ActiveSlot, ExitReason]]]:
    """Normalize pre-merge colliding slot indices into one shared 1..8 pool.

    On the first tick after unifying the old separate long (1..8) and short (1..4)
    pools, active rows may share a slot_index (or defensively exceed MAX_SLOTS=8).
    - If > MAX_SLOTS rows are open, keep the earliest MAX_SLOTS by entered_at and
      exit the overflow with exit_reason='rank_drop' ('pool_merge_overflow').
    - Re-index any colliding (prefer keeping long slots in place) or out-of-range
      active rows into free 1..8 indices in place without writing exit/enter events.
    """
    ordered_by_age = sorted(
        active_slots,
        key=lambda s: (
            s.entered_at,
            s.event_id if s.event_id is not None else 0,
            0 if s.direction == "long" else 1,
            s.symbol,
        ),
    )
    retained = ordered_by_age[:MAX_SLOTS]
    overflow_exits: list[tuple[ActiveSlot, ExitReason]] = []
    for extra in ordered_by_age[MAX_SLOTS:]:
        extra.snapshot = {**extra.snapshot, "exit_detail": "pool_merge_overflow"}
        overflow_exits.append((extra, "rank_drop"))

    # Prefer keeping long rows on their existing index, then earlier entered_at.
    retained_priority = sorted(
        retained,
        key=lambda s: (
            0 if s.direction == "long" else 1,
            s.slot_index,
            s.entered_at,
            s.event_id if s.event_id is not None else 0,
            s.symbol,
        ),
    )
    used_indices: set[int] = set()
    needs_reindex: list[ActiveSlot] = []
    for slot in retained_priority:
        if 1 <= slot.slot_index <= MAX_SLOTS and slot.slot_index not in used_indices:
            used_indices.add(slot.slot_index)
        else:
            needs_reindex.append(slot)

    free_indices = [i for i in range(1, MAX_SLOTS + 1) if i not in used_indices]
    reindexed: list[ActiveSlot] = []
    for slot in needs_reindex:
        new_idx = free_indices.pop(0)
        slot.slot_index = new_idx
        reindexed.append(slot)

    retained.sort(
        key=lambda s: (s.slot_index, s.event_id if s.event_id is not None else 0)
    )
    return retained, reindexed, overflow_exits


def _order_unified_candidates(
    ranked_long: list[SlotCandidate],
    ranked_short: list[SlotCandidate],
    held_keys: set[tuple[str, Direction]],
) -> list[SlotCandidate]:
    """Order free-slot candidates across directions deterministically.

    Tier 1 = S1 (long) and T4 (short), interleaved by within-direction rank so
    both directions keep their exact ordering without starving the other.
    Tier 2 = early/uncrowded S4 (long).
    """
    long_t1 = [c for c in ranked_long if c.rule_tier == 1 and c.key not in held_keys]
    short_t1 = [c for c in ranked_short if c.rule_tier == 1 and c.key not in held_keys]
    short_t1_both = [c for c in short_t1 if c.source == "both"]
    short_t1_rest = [c for c in short_t1 if c.source != "both"]
    long_t2 = [c for c in ranked_long if c.rule_tier > 1 and c.key not in held_keys]
    short_t2 = [c for c in ranked_short if c.rule_tier > 1 and c.key not in held_keys]

    ordered: list[SlotCandidate] = list(short_t1_both)
    for idx in range(max(len(long_t1), len(short_t1_rest))):
        if idx < len(long_t1):
            ordered.append(long_t1[idx])
        if idx < len(short_t1_rest):
            ordered.append(short_t1_rest[idx])
    for idx in range(max(len(long_t2), len(short_t2))):
        if idx < len(long_t2):
            ordered.append(long_t2[idx])
        if idx < len(short_t2):
            ordered.append(short_t2[idx])
    return ordered


def _evaluate_short_slot(
    slot: ActiveSlot,
    *,
    minute: dict | None,
    vol_24h: float | None,
    pump_squeeze_syms: set[str] | frozenset[str],
    now: datetime,
) -> tuple[ExitReason, str] | None:
    if slot.symbol in pump_squeeze_syms:
        return "banned", "squeeze_pump"

    live_price = finite(minute.get("price")) if minute is not None else None
    ref_high = finite(slot.snapshot.get("ref_high"))
    entry = finite(slot.price_at_enter)
    stop = finite(slot.snapshot.get("stop"))
    if stop is None and positive(ref_high) and positive(entry):
        stop = min(float(ref_high), float(entry) * (1.0 + SHORT_MAX_STOP_PCT))

    if positive(live_price) and positive(stop) and float(live_price) >= float(stop):
        detail = (
            "new_high"
            if positive(ref_high) and float(live_price) >= float(ref_high)
            else "stop_20pct"
        )
        return "ineligible", detail

    if (now - slot.entered_at) >= SHORT_HOLD:
        return "ineligible", "time_48h"

    snap = dict(slot.snapshot)
    eff_source = (
        slot.source
        if slot.source != SLOT_SOURCE_DEFAULT
        else normalize_slot_source(snap.get("source"))
    )
    slot.source = eff_source
    snap["source"] = eff_source
    if positive(live_price):
        slot.current_price = float(live_price)
        snap["price"] = float(live_price)
    if minute is not None:
        funding = finite(minute.get("funding"))
        if funding is not None:
            snap["funding"] = funding
            snap["funding_bps"] = round(funding * 10000.0, 2)
        ls_val = finite(minute.get("ls"))
        if ls_val is not None:
            snap["ls"] = ls_val
        tp_val = finite(minute.get("tp"))
        if tp_val is not None:
            snap["tp"] = tp_val
    vol = finite(vol_24h)
    if vol is not None:
        snap["vol_24h_usd"] = vol
    slot.snapshot = snap
    return None


def apply_unified_hysteresis(
    active_slots: list[ActiveSlot],
    pending_streaks: dict[tuple[str, Direction], int],
    ranked_long: list[SlotCandidate],
    ranked_short: list[SlotCandidate],
    *,
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    active_exits: dict[str, str] | None = None,
    ineligible_details: dict[str, str] | None = None,
    pump_squeeze_syms: set[str] | frozenset[str] = frozenset(),
    now: datetime,
) -> tuple[
    list[ActiveSlot],
    dict[tuple[str, Direction], int],
    list[ActiveSlot],
    list[tuple[ActiveSlot, ExitReason]],
    bool,
    bool,
]:
    """Manage ONE unified 8-slot pool (slot_index 1..8) for long & short entries.

    - Exits are evaluated independently per direction (unchanged long & short
      rules). A held slot is NEVER evicted to make room for the opposite side.
    - Free indices in 1..8 are filled in priority order: Tier 1 (S1 long & T4
      short) before Tier 2 (early/uncrowded S4 long), subject to 2-minute
      confirmation and MAX_SHORT_IN_POOL = 4 shorts in the pool.
    - Returns (kept, next_streaks, entered, exited, membership_changed,
      long_membership_changed).
    """
    exit_map = active_exits or {}
    ineligible_map = ineligible_details or {}
    long_cand_by_key: dict[tuple[str, Direction], SlotCandidate] = {
        c.key: c for c in ranked_long
    }

    kept: list[ActiveSlot] = []
    exited: list[tuple[ActiveSlot, ExitReason]] = []
    for slot in sorted(active_slots, key=lambda s: (s.slot_index, s.symbol)):
        if slot.direction == "short":
            short_exit = _evaluate_short_slot(
                slot,
                minute=minutes.get(slot.symbol),
                vol_24h=vol_24h_map.get(slot.symbol),
                pump_squeeze_syms=pump_squeeze_syms,
                now=now,
            )
            if short_exit is not None:
                reason, detail = short_exit
                slot.snapshot = {**slot.snapshot, "exit_detail": detail}
                exited.append((slot, reason))
                continue
            kept.append(slot)
            continue

        ban = check_long_hard_bans(
            slot.symbol,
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

        cand = long_cand_by_key.get(slot.key)
        if cand is None:
            detail = ineligible_map.get(slot.symbol) or "type_cleared"
            slot.snapshot = {**slot.snapshot, "exit_detail": detail}
            exited.append((slot, "ineligible"))
            continue

        slot.rule_tier = cand.rule_tier
        slot.rule_sources = list(cand.rule_sources)
        slot.rule_tags = list(cand.rule_tags)
        slot.strength = cand.strength
        slot.source = normalize_slot_source(cand.source)
        slot.snapshot = {**cand.snapshot, "source": slot.source}
        slot.current_price = cand.price
        kept.append(slot)

    active_keys = {s.key for s in kept}
    used_indices = {s.slot_index for s in kept}
    free_indices = [i for i in range(1, MAX_SLOTS + 1) if i not in used_indices]
    short_count = sum(1 for s in kept if s.direction == "short")

    ordered_cands = _order_unified_candidates(ranked_long, ranked_short, active_keys)
    # Accumulate 2-minute confirmation streaks across the top MAX_SLOTS unified
    # candidates (respecting MAX_SHORT_IN_POOL) regardless of current free slots,
    # so waiting candidates can fill immediately when a slot frees up.
    top_candidates: list[SlotCandidate] = []
    short_in_top = 0
    for cand in ordered_cands:
        if len(top_candidates) >= MAX_SLOTS:
            break
        if cand.direction == "short":
            if short_in_top >= MAX_SHORT_IN_POOL:
                continue
            short_in_top += 1
        top_candidates.append(cand)

    next_streaks: dict[tuple[str, Direction], int] = {}
    for cand in top_candidates:
        next_streaks[cand.key] = pending_streaks.get(cand.key, 0) + 1

    entered: list[ActiveSlot] = []
    for cand in top_candidates:
        if not free_indices:
            break
        if cand.direction == "short" and short_count >= MAX_SHORT_IN_POOL:
            continue
        if next_streaks.get(cand.key, 0) < ENTER_CONSECUTIVE_MINUTES:
            continue
        idx = free_indices.pop(0)
        src = normalize_slot_source(cand.source)
        snap = {**cand.snapshot, "source": src}
        if cand.direction == "short":
            ref_high = finite(snap.get("ref_high"))
            if positive(ref_high):
                snap["ref_high"] = float(ref_high)
                snap["stop"] = min(
                    float(ref_high), cand.price * (1.0 + SHORT_MAX_STOP_PCT)
                )
            short_count += 1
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
            snapshot=snap,
            source=src,
        )
        kept.append(new_slot)
        entered.append(new_slot)
        active_keys.add(cand.key)
        next_streaks.pop(cand.key, None)

    kept.sort(key=lambda s: s.slot_index)
    membership_changed = bool(entered or exited)
    long_membership_changed = any(s.direction == "long" for s in entered) or any(
        s.direction == "long" for s, _ in exited
    )
    return (
        kept,
        next_streaks,
        entered,
        exited,
        membership_changed,
        long_membership_changed,
    )


def apply_short_hysteresis(
    active_short_slots: list[ActiveSlot],
    pending_streaks: dict[tuple[str, Direction], int],
    ranked_short_candidates: list[SlotCandidate],
    *,
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    pump_squeeze_syms: set[str] | frozenset[str] = frozenset(),
    now: datetime,
) -> tuple[
    list[ActiveSlot],
    dict[tuple[str, Direction], int],
    list[ActiveSlot],
    list[tuple[ActiveSlot, ExitReason]],
    bool,
]:
    """Compatibility wrapper running unified hysteresis for short-only callers."""
    short_only = [s for s in active_short_slots if s.direction == "short"]
    kept, streaks, entered, exited, changed, _ = apply_unified_hysteresis(
        short_only,
        pending_streaks,
        [],
        ranked_short_candidates,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings={},
        pump_squeeze_syms=pump_squeeze_syms,
        now=now,
    )
    return kept, streaks, entered, exited, changed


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
    """Compatibility wrapper running unified hysteresis for long-only callers."""
    long_only = [s for s in active_slots if s.direction == "long"]
    kept, streaks, entered, exited, changed, _ = apply_unified_hysteresis(
        long_only,
        pending_streaks,
        ranked_candidates,
        [],
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        ineligible_details=ineligible_details,
        now=now,
    )
    return kept, streaks, entered, exited, changed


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
    t4 = snapshot.get("t4_metrics")
    type_dict = (
        s1
        if isinstance(s1, dict)
        else (s4 if isinstance(s4, dict) else (t4 if isinstance(t4, dict) else {}))
    )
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
    ref_high = finite(snapshot.get("ref_high"))
    stop_val = finite(snapshot.get("stop"))
    return {
        "rise_pct": round(rise_pct, 2) if rise_pct is not None else None,
        "funding_bps": round(funding_bps, 2) if funding_bps is not None else None,
        "oi_chg_pct": round(oi_chg_pct, 2) if oi_chg_pct is not None else None,
        "ls": round(ls_val, 3) if ls_val is not None else None,
        "tp": round(tp_val, 3) if tp_val is not None else None,
        "vol_24h_usd": round(vol_val, 2) if vol_val is not None else None,
        "ref_high": ref_high,
        "stop_price": stop_val,
    }


def slot_to_item(
    slot: ActiveSlot,
    *,
    sample_n: int,
    jev_pick_map: dict[tuple[str, Direction], dict] | None = None,
) -> SlotItem:
    pick_info = (jev_pick_map or {}).get(slot.key) if slot.direction == "long" else None
    metrics = _extract_slot_metrics(slot.snapshot)
    src = (
        slot.source
        if slot.source != SLOT_SOURCE_DEFAULT
        else normalize_slot_source(slot.snapshot.get("source"))
    )
    case_disagree = False
    if slot.direction == "short":
        case_disagree = bool(slot.snapshot.get("case_disagree"))
    raw_hint = slot.snapshot.get("case_hint") if slot.direction == "long" else None
    case_hint: CaseHint | None = None
    if raw_hint in ("support", "unsupport"):
        case_hint = raw_hint
    return SlotItem(
        slot_index=slot.slot_index,
        symbol=slot.symbol,
        direction=slot.direction,
        source=src,
        case_disagree=case_disagree,
        case_hint=case_hint,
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
        ref_high=metrics["ref_high"],
        stop_price=metrics["stop_price"],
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


@asynccontextmanager
async def _savepoint(db):
    """Open a nested DB transaction (SAVEPOINT) when the connection supports it."""
    tx_fn = getattr(db, "transaction", None)
    if callable(tx_fn):
        async with tx_fn():
            yield
    else:
        yield


async def run_slots_db_tick(
    db,
    now: datetime,
    *,
    state: dict | None = None,
) -> dict:
    """Run one DB tick under the pick_slots lock: update 8 long + 4 short slots."""
    await db.execute(SCAN_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    mem = state if state is not None else {}
    pending_streaks: dict[tuple[str, Direction], int] = mem.setdefault(
        "pending_streaks", {}
    )

    cycle_types = [dict(r) for r in await db.fetch(ACTIVE_RISE_TYPES_SQL)]
    active_squeezes = [dict(r) for r in await db.fetch(ACTIVE_S1_SQUEEZE_SQL)]
    pump_squeeze_syms = {
        r["symbol"] for r in await db.fetch(ACTIVE_PUMP_SQUEEZE_SYMS_SQL)
    }
    t4_events = [dict(r) for r in await db.fetch(ACTIVE_SHORT_T4_SQL)]
    used_t4_events = [
        dict(r)
        for r in await db.fetch(USED_SHORT_T4_EVENTS_SQL, now - SHORT_USED_LOOKBACK)
    ]

    # Active exit signals ban new LONG entries & immediately evict existing LONG slots.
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
    raw_current_slots = []
    for r in active_rows:
        snap = dict(_parse_json(r["snapshot"], {}))
        raw_current_slots.append(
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
                snapshot=snap,
                source=normalize_slot_source(snap.get("source")),
            )
        )
    current_slots, reindexed_slots, transition_exits = reconcile_transition_slots(
        raw_current_slots
    )
    for slot in reindexed_slots:
        if slot.event_id is not None:
            log.info(
                "pick_slot_reindex symbol=%s dir=%s id=%d new_slot=%d",
                slot.symbol,
                slot.direction,
                slot.event_id,
                slot.slot_index,
            )
            await db.execute(UPDATE_SLOT_INDEX_SQL, slot.event_id, slot.slot_index)

    long_score_inputs: list[dict] = []
    for row in active_squeezes:
        if (
            row.get("kind") == "pump"
            and row.get("squeeze_type") == "s1_slow"
            and row.get("cycle_id") is not None
        ):
            long_score_inputs.append({"cycle_id": row["cycle_id"], "rule": "s1_slow"})
    for row in cycle_types:
        if (
            row.get("kind") == "rise"
            and row.get("type") in ("s1_slow", "s4_build")
            and row.get("cycle_id") is not None
        ):
            long_score_inputs.append({"cycle_id": row["cycle_id"], "rule": row["type"]})
    t4_score_inputs = [
        row
        for row in t4_events
        if row.get("kind") == "top"
        and row.get("type") == "t4_long_crowd"
        and row.get("short_exit_reason") != "pre_deploy"
        and row.get("event_id") is not None
        and row.get("cycle_id") is not None
    ]
    case_neg_cache: dict[tuple[str, str], datetime] = mem.setdefault(
        "case_negative_cache", {}
    )
    t4_case_scores: dict[str, dict] = {}
    long_case_scores: dict[str, dict] = {}
    if t4_score_inputs or long_score_inputs:
        working_neg = dict(case_neg_cache)
        try:
            async with _savepoint(db):
                async with asyncio.timeout(CASE_SCORE_TIMEOUT_SECONDS):
                    t4_case_scores, long_case_scores = await score_slot_candidates(
                        db,
                        short_t4_events=t4_score_inputs,
                        long_candidates=long_score_inputs,
                        now=now,
                        negative_cache=working_neg,
                    )
        except Exception:
            log.exception("case scoring failed")
            t4_case_scores, long_case_scores = {}, {}
        else:
            case_neg_cache.clear()
            case_neg_cache.update(working_neg)

    ineligible_details: dict[str, str] = {}
    ranked_long, _banned_long = build_candidates(
        cycle_types=cycle_types,
        active_squeezes=active_squeezes,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        long_case_scores=long_case_scores,
        now=now,
        ineligible_details=ineligible_details,
    )
    ranked_short, _banned_short = build_short_candidates(
        t4_events=t4_events,
        used_t4_events=used_t4_events,
        pump_squeeze_syms=pump_squeeze_syms,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        t4_case_scores=t4_case_scores,
        now=now,
    )
    (
        next_slots,
        next_streaks,
        entered_all,
        exited_live,
        membership_changed,
        long_changed,
    ) = apply_unified_hysteresis(
        current_slots,
        pending_streaks,
        ranked_long,
        ranked_short,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        ineligible_details=ineligible_details,
        pump_squeeze_syms=pump_squeeze_syms,
        now=now,
    )

    mem["pending_streaks"] = next_streaks

    exited_all = [*transition_exits, *exited_live]
    if transition_exits:
        membership_changed = True
        if any(s.direction == "long" for s, _ in transition_exits):
            long_changed = True
    short_changed = any(s.direction == "short" for s in entered_all) or any(
        s.direction == "short" for s, _ in exited_all
    )

    for slot, reason in exited_all:
        detail = slot.snapshot.get("exit_detail") or reason
        log.info(
            "pick_slot_exit symbol=%s dir=%s slot=%d reason=%s detail=%s",
            slot.symbol,
            slot.direction,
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
    for slot in entered_all:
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

    entered_ids = {s.event_id for s in entered_all}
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
    short_sample_n = int(await db.fetchval(MATURED_SHORT_SLOT_COUNT_SQL) or 0)

    return {
        "updated_at": now,
        "slots": next_slots,
        "entered": len(entered_all),
        "exited": len(exited_all),
        "reindexed": len(reindexed_slots),
        "membership_changed": membership_changed,
        "long_membership_changed": long_changed,
        "short_membership_changed": short_changed,
        "filled_slots": filled_slots,
        "filled_x2": filled_x2,
        "sample_n": sample_n,
        "short_sample_n": short_sample_n,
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


def _map_e1a_exit_reason(reason: str | None) -> tuple[str, str | None]:
    """Map cycle_watch E1a reason onto pick_slot_events.x2_exit_reason CHECK values."""
    if reason == "stop":
        return "sl", "e1a_stop"
    if reason == "time":
        return "time", None
    if reason == "skipped_entry_ge_high":
        return "censored", "skipped_entry_ge_high"
    return "censored", None


async def fill_slot_x2_outcomes(
    db, now: datetime, limit: int = X2_MAX_FILL_PER_TICK
) -> int:
    """Fill trade-style outcomes on due pick_slot_events (LIMIT 2 per tick).

    Long slots use X2 (SL -10% + live exit signal + 48h + long alt baseline);
    short slots reuse cycle_watch E1a (stop=min(ref_high, entry*1.20) + 48h +
    short funding + +20% SL / 48h alt short baseline).
    """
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
    hourly_cache: dict[datetime, dict[str, list[dict]]] = {}
    long_alt_cache: dict[datetime, float | None] = {}
    short_alt_cache: dict[datetime, float | None] = {}
    filled = 0

    async def _load_alt_hourly(start_hour: datetime) -> dict[str, list[dict]]:
        if start_hour not in hourly_cache:
            alt_rows = await db.fetch(
                X2_ALT_HOURLY_SQL, start_hour, start_hour + 47 * HOUR, excluded
            )
            by_sym: dict[str, list[dict]] = defaultdict(list)
            for item in alt_rows:
                by_sym[item["symbol"]].append(dict(item))
            hourly_cache[start_hour] = by_sym
        return hourly_cache[start_hour]

    for row in pending:
        direction: Direction = row["direction"]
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
        start_hour = floor_hour(entry_bar) + HOUR
        by_sym = await _load_alt_hourly(start_hour)

        if direction == "short":
            snap = _parse_json(row.get("snapshot"), {}) or {}
            ref_high = finite(snap.get("ref_high"))
            e1a = score_paper_short_e1a(entry_price, ref_high, entry_bar, minute_rows)
            exit_reason, exit_signal = _map_e1a_exit_reason(e1a["reason"])
            if start_hour not in short_alt_cache:
                short_alt_cache[start_hour] = compute_paper_short_alt_baseline(
                    by_sym, start_hour
                )
            alt_net = short_alt_cache[start_hour]
            await db.execute(
                UPDATE_SLOT_X2_SQL,
                row["id"],
                entry_price,
                e1a["exit_at"],
                exit_reason,
                exit_signal,
                e1a["gross"],
                e1a["carry"],
                e1a["net"],
                alt_net,
                now,
            )
        else:
            exit_events_map = await load_historical_exit_events(
                db, [row["symbol"]], entry_bar, entry_bar + X2_HOLD
            )
            sim = simulate_long_x2(
                entry_price,
                entry_bar,
                minute_rows,
                exit_events_map.get(row["symbol"], []),
            )
            if start_hour not in long_alt_cache:
                long_alt_cache[start_hour] = compute_long_x2_alt_baseline(
                    by_sym, start_hour
                )
            alt_net = long_alt_cache[start_hour]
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


def _row_source(row: dict) -> SlotSource:
    snap = _parse_json(row.get("snapshot"), {})
    if isinstance(snap, dict):
        return normalize_slot_source(snap.get("source"))
    return SLOT_SOURCE_DEFAULT


def _summarize_long_x2_rows(rows: list[dict]) -> SlotX2Summary:
    x2_nets: list[float] = []
    x2_alts: list[float] = []
    x2_excesses: list[float] = []
    sl_count = 0
    top_exit_count = 0
    time_count = 0
    x2_censored = 0
    x2_pending = 0
    for row in rows:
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
    return SlotX2Summary(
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
    )


def _summarize_short_e1a_rows(rows: list[dict]) -> SlotShortE1aSummary:
    sh_nets: list[float] = []
    sh_alts: list[float] = []
    sh_excesses: list[float] = []
    sh_sl_count = 0
    sh_time_count = 0
    sh_censored = 0
    sh_pending = 0
    for row in rows:
        reason = row.get("x2_exit_reason")
        if reason == "pre_deploy":
            continue
        if row.get("x2_filled_at") is None:
            sh_pending += 1
            continue
        net_val = finite(row.get("x2_net"))
        if reason == "censored" or net_val is None:
            sh_censored += 1
            continue
        sh_nets.append(net_val)
        if reason == "sl":
            sh_sl_count += 1
        elif reason == "time":
            sh_time_count += 1
        alt_val = finite(row.get("x2_alt_net"))
        if alt_val is not None:
            sh_alts.append(alt_val)
            sh_excesses.append(net_val - alt_val)
    sh_n = len(sh_nets)
    sh_insufficient = sh_n < X2_SAMPLE_MIN_N
    return SlotShortE1aSummary(
        n=sh_n,
        win_rate=sum(v > 0 for v in sh_nets) / sh_n if sh_n else None,
        mean_net=sum(sh_nets) / sh_n if sh_n else None,
        mean_alt_net=sum(sh_alts) / len(sh_alts) if sh_alts else None,
        mean_excess=sum(sh_excesses) / len(sh_excesses) if sh_excesses else None,
        sl_count=sh_sl_count,
        time_count=sh_time_count,
        censored=sh_censored,
        pending=sh_pending,
        sample_insufficient=sh_insufficient,
        badge=X2_SAMPLE_BADGE if sh_insufficient else None,
        baseline_label=SHORT_E1A_BASELINE_LABEL,
    )


def summarize_slot_journal_rows(rows) -> SlotJournalSummary:
    """Summarize post-deploy outcomes split strictly by direction and source."""
    long_rows: list[dict] = []
    short_rows: list[dict] = []
    long_by_src: dict[SlotSource, list[dict]] = {src: [] for src in SLOT_SOURCES}
    short_by_src: dict[SlotSource, list[dict]] = {src: [] for src in SLOT_SOURCES}

    leg_total = 0
    leg_rets: list[float] = []
    leg_excesses: list[float] = []
    tp10 = 0
    sl5 = 0
    both = 0
    none_touch = 0
    leg_censored = 0

    for row in rows:
        direction = row.get("direction") or "long"
        src = _row_source(row)
        if direction == "short":
            short_rows.append(row)
            short_by_src[src].append(row)
            continue

        long_rows.append(row)
        long_by_src[src].append(row)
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

    return SlotJournalSummary(
        review_date=X2_REVIEW_DATE,
        min_n=X2_SAMPLE_MIN_N,
        x2=_summarize_long_x2_rows(long_rows),
        short_e1a=_summarize_short_e1a_rows(short_rows),
        by_source=SlotJournalBySource(
            long_x2={
                src: _summarize_long_x2_rows(long_by_src[src]) for src in SLOT_SOURCES
            },
            short_e1a={
                src: _summarize_short_e1a_rows(short_by_src[src])
                for src in SLOT_SOURCES
            },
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
    short_sample_n: int = 0,
) -> None:
    if redis is None:
        return
    ordered = sorted(slots, key=lambda item: item.slot_index)
    payload = {
        "updated_at": updated_at.isoformat(),
        "max_slots": MAX_SLOTS,
        "max_short": MAX_SHORT_IN_POOL,
        "sample_n": {"long": sample_n, "short": short_sample_n},
        "slots": [
            slot_to_item(
                s, sample_n=short_sample_n if s.direction == "short" else sample_n
            ).model_dump(mode="json")
            for s in ordered
        ],
    }
    await redis.set(
        PICK_SLOTS_REDIS_KEY,
        json.dumps(payload),
        ex=PICK_SLOTS_REDIS_TTL,
    )

"""Unlimited live rule candidate pool: long (S1/S4) + short (T4), case hints.

Per-minute job running after cycle_watch (decision 42). Evaluates ALL confirmed
rule candidates with no count cap and no held-slot state machine:
- LONG: Tier 1 = active s1_slow; Tier 2 = early (< +50%) & uncrowded (LS < 1.2)
  s4_build. Top signals (T1/T2/T3 broke/T4, 红灯, top_watch, 别碰, past_top)
  act as hard LONG entry bans.
- SHORT: Tier 1 = uncleared post-deploy t4_long_crowd within 12h freshness,
  price < ref_high, no active pump squeeze, funding > -0.0005, not 别碰.
- 2-minute confirmation via in-memory streaks; entered_at uses persisted rule
  start timestamps (cycle_type_events.first_at / cycle_watch_squeeze.on_at).
- Priority order (T4 'both' > Tier 1 interleaved > Tier 2) defines 1-based rank
  (slot_index) and which first JEV_POOL_CAP=12 candidates are sent to Jev.
- Publishes ALL confirmed candidates to Redis; never writes pick_slot_events.
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel, field_validator

from backend.binance.features import is_pre_live_cycle
from backend.config.settings import venue_cache_key
from backend.library.case_anchors import score_slot_candidates
from backend.opportunities.common import (
    EXCLUDED_SYMBOLS,
    H48,
    HOUR,
    MINUTE,
    SHORT_MIN_FUNDING_RATE,
    Direction,
    finite,
    is_hint_avoid,
    positive,
)
from backend.opportunities.cycle_watch import sum_short_funding
from backend.opportunities.exit_signals import (
    ENTRY_BAN_WINDOW,
    FORCE_CUSTOM_PLAN_SQL,
    SLOT_MINUTE_FRESHNESS,
    ExitTrigger,
    find_earliest_causal_exit,
)

log = logging.getLogger(__name__)

LOCK = 420227
PICK_SLOTS_REDIS_KEY = "opportunities:pick_slots:v5"
PICK_SLOTS_REDIS_TTL = 180

JEV_POOL_CAP = 12
ENTER_CONSECUTIVE_MINUTES = 2
MIN_VOL_24H_USD = 1_000_000.0
S4_MAX_RISE = 0.50
S4_MAX_RETAIL_LS = 1.2
SHORT_T4_FRESHNESS = timedelta(hours=12)
SHORT_MAX_STOP_PCT = 0.20
SHORT_HOLD = H48
SAMPLE_BADGE_MIN_N = 30
SAMPLE_BADGE_TEXT = "观察中 · 样本不足"
CASE_SCORE_TIMEOUT_SECONDS = 3.0

X2_SL_PCT = 0.10
X2_HOLD = H48
X2_ROUND_TRIP_FEE = 0.003
X2_MIN_COVERAGE_RATIO = 0.95
X2_FUNDING_PROBE_WINDOW = timedelta(minutes=5)
X2_REVIEW_DATE = "2027-01-25"
X2_SAMPLE_MIN_N = 30
X2_SAMPLE_BADGE = "样本不足"

S1_RULE_TAG = "S1 慢逼空"
S4_RULE_TAG = "S4 加仓拉升·未拥挤"
T4_SHORT_RULE_TAG = "T4 多头拥挤回落"

SCAN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"

SlotSource = Literal["feature", "case", "both"]
SLOT_SOURCE_DEFAULT: SlotSource = "feature"
SLOT_SOURCES: tuple[SlotSource, ...] = ("feature", "case", "both")
_VALID_SLOT_SOURCES: frozenset[str] = frozenset(SLOT_SOURCES)


def normalize_slot_source(raw: object) -> SlotSource:
    if isinstance(raw, str) and raw in _VALID_SLOT_SOURCES:
        return raw  # type: ignore[return-value]
    return SLOT_SOURCE_DEFAULT


# Transparent entry tiers (lower = higher priority):
# Tier 1 = S1 slow squeeze (long) & fresh T4 long-crowd pullback (short);
# Tier 2 = early & uncrowded S4 build-up (long).
RULE_TIER = {
    "s1_slow": 1,
    "s4_build": 2,
    "t4_long_crowd": 1,
}

ACTIVE_RISE_TYPES_SQL = """
SELECT cte.symbol, cte.cycle_id, cte.kind, cte.type, cte.first_at,
       cte.price_at, cte.ref_high, cte.metrics, lc.start_price, lc.start_at
FROM cycle_type_events cte
LEFT JOIN library_cycles lc ON lc.id = cte.cycle_id
WHERE cte.cleared_at IS NULL
  AND cte.kind = 'rise'
  AND cte.type IN ('s1_slow', 's4_build')
"""

ACTIVE_S1_SQUEEZE_SQL = """
SELECT s.symbol, s.cycle_id, s.kind, s.squeeze_type,
       s.on_at AS first_at, s.funding_bps_last, s.metrics, lc.start_price, lc.start_at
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
       cte.short_exit_reason, cte.metrics, lc.start_price, lc.start_at
FROM cycle_type_events cte
LEFT JOIN library_cycles lc ON lc.id = cte.cycle_id
WHERE cte.cleared_at IS NULL
  AND cte.kind = 'top'
  AND cte.type = 't4_long_crowd'
  AND coalesce(cte.short_exit_reason, '') <> 'pre_deploy'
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
    """Keep only joint-rule names on candidate chips; strip numeric/metric tags."""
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
NotListedEnv = Literal["live"]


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
    jev_visible: bool = False
    not_listed: NotListedEnv | None = None
    held: bool = False
    thin_book: bool = False
    jev_chosen: bool = False
    jev_prob: float | None = None
    jev_tp_prob: float | None = None

    @field_validator("source", mode="before")
    @classmethod
    def _normalize_source(cls, value: object) -> SlotSource:
        return normalize_slot_source(value)

    @field_validator("not_listed", mode="before")
    @classmethod
    def _normalize_not_listed(cls, value: object) -> NotListedEnv | None:
        return "live" if value == "live" else None

    @field_validator("rule_tags", mode="after")
    @classmethod
    def _sanitize_rule_tags(cls, value: list[str]) -> list[str]:
        return clean_slot_tags(value)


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
    """Return the ban reason if a LONG candidate violates any hard ban."""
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
    """Return the ban reason if a SHORT candidate violates any hard ban.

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


def _short_candidate_sort_key(cand: SlotCandidate) -> tuple[int, int, float, str]:
    first_ts = -cand.first_at.timestamp() if cand.first_at is not None else float("inf")
    return (0 if cand.source == "both" else 1, cand.rule_tier, first_ts, cand.symbol)


def _candidate_sort_key(
    cand: SlotCandidate,
) -> tuple[int, float, float, str, Direction]:
    if cand.direction == "short":
        src_key = 0.0 if cand.source == "both" else 1.0
        first_key = (
            -cand.first_at.timestamp() if cand.first_at is not None else float("inf")
        )
        return (cand.rule_tier, src_key, first_key, cand.symbol, cand.direction)
    rise_key = cand.rise_so_far if cand.rise_so_far is not None else float("inf")
    first_key = cand.first_at.timestamp() if cand.first_at is not None else float("inf")
    return (cand.rule_tier, rise_key, first_key, cand.symbol, cand.direction)


def build_candidates(
    *,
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
    """Evaluate LONG-entry rule candidates with hard entry bans.

    Tier 1: active ``s1_slow`` (rise event or pump squeeze).
    Tier 2: active ``s4_build`` while early (``rise_so_far < 50%``) and
            uncrowded (live retail account LS ``< 1.2``).
    ``s2_rocket`` and ``s3_retail_long`` are never eligible.
    """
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
                "price_at": finite(row.get("price_at")),
                "rise_so_far": rise_so_far,
                "rise_pct": rise_pct,
                "first_at": first_at.isoformat() if first_at is not None else None,
            },
        )

    # Tier 2. Active cycle_type_events: S4 build-up (early AND uncrowded only).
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
                "price_at": finite(row.get("price_at")),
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


def _short_event_id(row: dict) -> str | None:
    raw_id = row.get("event_id") if row.get("event_id") is not None else row.get("id")
    return str(raw_id) if raw_id is not None else None


def build_short_candidates(
    *,
    t4_events: list[dict] | tuple[dict, ...],
    pump_squeeze_syms: set[str] | frozenset[str] = frozenset(),
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    t4_case_scores: dict[str, dict] | None = None,
    now: datetime,
    ineligible_details: dict[str, str] | None = None,
) -> tuple[list[SlotCandidate], dict[tuple[str, Direction], str]]:
    """Evaluate SHORT-entry T4 long-crowd candidates for the candidate pool.

    Gates: uncleared post-deploy t4_long_crowd, now - first_at <= 12h, live
    price < ref_high, fresh minute, 24h vol >= $1M, not BTC/ETH, no active
    pump squeeze, funding_rate > -0.0005, not hint_avoid. No pick_slot_events
    reuse ban (executor 24h cooldown and chooser dedup prevent double orders).
    """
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
                ineligible_details[sym] = "t4_stale_12h"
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
        eid = _short_event_id(row)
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

        signal_age_h = round(max(0.0, (now - first_at).total_seconds() / 3600.0), 1)
        snap = {
            "price": price,
            "price_at": finite(row.get("price_at")),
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
            "signal_age_h": signal_age_h,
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

    ranked = sorted(bucket.values(), key=_short_candidate_sort_key)
    return ranked, banned


def order_pool_candidates(
    ranked_long: list[SlotCandidate],
    ranked_short: list[SlotCandidate],
) -> list[SlotCandidate]:
    """Order ALL candidates across directions deterministically (no count cap).

    Priority:
      1) T4 short with source == 'both' (rule + case confirm), newest first_at first
      2) Tier 1 (S1 long & remaining T4 short), interleaved by rank
      3) Tier 2 (early/uncrowded S4 long), interleaved with any Tier 2 short
    """
    long_t1 = [c for c in ranked_long if c.rule_tier == 1]
    short_t1 = [c for c in ranked_short if c.rule_tier == 1]
    short_t1_both = sorted(
        (c for c in short_t1 if c.source == "both"), key=_short_candidate_sort_key
    )
    short_t1_rest = sorted(
        (c for c in short_t1 if c.source != "both"), key=_short_candidate_sort_key
    )
    long_t2 = [c for c in ranked_long if c.rule_tier > 1]
    short_t2 = sorted(
        (c for c in ranked_short if c.rule_tier > 1), key=_short_candidate_sort_key
    )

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


def confirm_candidate_pool(
    pending_streaks: dict[tuple[str, Direction], int],
    ranked_long: list[SlotCandidate],
    ranked_short: list[SlotCandidate],
    *,
    now: datetime,
) -> tuple[list[ActiveSlot], dict[tuple[str, Direction], int]]:
    """Apply 2-minute in-memory confirmation over ALL eligible candidates (no cap).

    Confirmed candidates receive 1-based rank ``slot_index`` in priority order
    and use their persisted rule start timestamp (``first_at`` / ``on_at``) as
    ``entered_at`` so restarts never reset age to 0m.
    """
    ordered = order_pool_candidates(ranked_long, ranked_short)
    next_streaks: dict[tuple[str, Direction], int] = {}
    confirmed: list[ActiveSlot] = []

    for cand in ordered:
        streak = pending_streaks.get(cand.key, 0) + 1
        next_streaks[cand.key] = streak
        if streak < ENTER_CONSECUTIVE_MINUTES:
            continue
        src = normalize_slot_source(cand.source)
        snap = {**cand.snapshot, "source": src}
        if cand.direction == "short":
            ref_high = finite(snap.get("ref_high"))
            if positive(ref_high):
                snap["ref_high"] = float(ref_high)
                snap["stop"] = min(
                    float(ref_high), cand.price * (1.0 + SHORT_MAX_STOP_PCT)
                )
        price_at = finite(snap.get("price_at"))
        entry_px = price_at if positive(price_at) else cand.price
        confirmed.append(
            ActiveSlot(
                event_id=None,
                slot_index=len(confirmed) + 1,
                symbol=cand.symbol,
                direction=cand.direction,
                entered_at=cand.first_at or now,
                enter_reason=",".join(cand.rule_sources),
                rule_tier=cand.rule_tier,
                rule_sources=list(cand.rule_sources),
                rule_tags=list(cand.rule_tags),
                strength=cand.strength,
                price_at_enter=entry_px,
                current_price=cand.price,
                snapshot=snap,
                source=src,
            )
        )
    return confirmed, next_streaks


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


def filter_jev_candidates(
    slots: list[ActiveSlot],
    tradable: set[str] | frozenset[str] | None,
    *,
    exclude_symbols: set[str] | frozenset[str] | None = None,
    exclude_keys: (
        set[tuple[str, Direction]] | frozenset[tuple[str, Direction]] | None
    ) = None,
    okx_mapping: dict[str, str] | None = None,
    cap: int = JEV_POOL_CAP,
) -> tuple[list[ActiveSlot], set[tuple[str, Direction]], set[str]]:
    """Filter candidates by tradable and excluded symbols/keys BEFORE slicing top-cap.

    Returns ``(jev_candidates, visible_keys, not_listed_symbols)``.
    When ``tradable is None`` (shadow-only), all non-excluded candidates remain
    eligible and ``not_listed_symbols`` is empty. When ``okx_mapping`` is
    supplied (``binance_symbol -> okx_symbol``), membership is checked strictly
    through that verified mapping — never by raw symbol name — and an empty
    ``tradable`` set blocks all new openings without touching existing trades.
    """
    ordered = sorted(slots, key=lambda s: (s.slot_index, s.symbol, s.direction))
    limit = max(0, int(cap))
    excluded = set(exclude_symbols) if exclude_symbols else set()
    excluded_keys = set(exclude_keys) if exclude_keys else set()
    if tradable is None:
        eligible = [
            s
            for s in ordered
            if s.symbol not in excluded and s.key not in excluded_keys
        ]
        jev_cands = eligible[:limit]
        return jev_cands, {s.key for s in jev_cands}, set()

    def _is_tradable(binance_sym: str) -> bool:
        if okx_mapping is not None:
            mapped = okx_mapping.get(binance_sym)
            return bool(mapped) and mapped in tradable
        return binance_sym in tradable

    not_listed = {s.symbol for s in ordered if not _is_tradable(s.symbol)}
    eligible = [
        s
        for s in ordered
        if _is_tradable(s.symbol)
        and s.symbol not in excluded
        and s.key not in excluded_keys
    ]
    jev_cands = eligible[:limit]
    return jev_cands, {s.key for s in jev_cands}, not_listed


def slot_to_item(
    slot: ActiveSlot,
    *,
    sample_n: int = 0,
    jev_pick_map: dict[tuple[str, Direction], dict] | None = None,
    jev_visible: bool | None = None,
    not_listed: NotListedEnv | None = None,
    held: bool = False,
    thin_book: bool = False,
) -> SlotItem:
    pick_info = (jev_pick_map or {}).get(slot.key)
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
    is_visible = (
        False
        if not_listed is not None or held or thin_book
        else (
            jev_visible if jev_visible is not None else slot.slot_index <= JEV_POOL_CAP
        )
    )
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
        jev_visible=is_visible,
        not_listed=not_listed,
        held=held,
        thin_book=thin_book,
        jev_chosen=pick_info is not None,
        jev_prob=finite(pick_info.get("prob")) if pick_info else None,
        jev_tp_prob=(
            finite(pick_info.get("pnet") or pick_info.get("tp_prob"))
            if pick_info
            else None
        ),
    )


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
    venue: str = "okx",
) -> dict:
    """Evaluate all confirmed rule candidates (no cap, no pick_slot_events writes)."""
    await db.execute(SCAN_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    mem = state if state is not None else {}
    pending_streaks: dict[tuple[str, Direction], int] = mem.setdefault(
        "pending_streaks", {}
    )
    prev_top_keys: set[tuple[str, Direction]] = set(mem.get("prev_top_keys") or ())

    cycle_types = [
        dict(r)
        for r in await db.fetch(ACTIVE_RISE_TYPES_SQL)
        if not is_pre_live_cycle(r.get("start_at"), venue=venue)
    ]
    active_squeezes = [
        dict(r)
        for r in await db.fetch(ACTIVE_S1_SQUEEZE_SQL)
        if not is_pre_live_cycle(r.get("start_at"), venue=venue)
    ]
    pump_squeeze_syms = {
        r["symbol"] for r in await db.fetch(ACTIVE_PUMP_SQUEEZE_SYMS_SQL)
    }
    t4_events = [
        dict(r)
        for r in await db.fetch(ACTIVE_SHORT_T4_SQL)
        if not is_pre_live_cycle(r.get("start_at"), venue=venue)
    ]

    # Active exit signals act as hard LONG entry bans.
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
                        venue=venue,
                    )
        except Exception:
            log.exception("case scoring failed")
            t4_case_scores, long_case_scores = {}, {}
        else:
            case_neg_cache.clear()
            case_neg_cache.update(working_neg)

    ranked_long, _banned_long = build_candidates(
        cycle_types=cycle_types,
        active_squeezes=active_squeezes,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        active_exits=active_exits,
        long_case_scores=long_case_scores,
        now=now,
    )
    ranked_short, _banned_short = build_short_candidates(
        t4_events=t4_events,
        pump_squeeze_syms=pump_squeeze_syms,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        t4_case_scores=t4_case_scores,
        now=now,
    )
    confirmed, next_streaks = confirm_candidate_pool(
        pending_streaks, ranked_long, ranked_short, now=now
    )
    mem["pending_streaks"] = next_streaks

    curr_top_keys = {s.key for s in confirmed[:JEV_POOL_CAP]}
    new_top_entries = curr_top_keys - prev_top_keys
    mem["prev_top_keys"] = curr_top_keys

    return {
        "updated_at": now,
        "slots": confirmed,
        "total_candidates": len(confirmed),
        "jev_pool_cap": JEV_POOL_CAP,
        "membership_changed": bool(new_top_entries),
        "top_membership_changed": curr_top_keys != prev_top_keys,
        "new_top_entries": len(new_top_entries),
        "sample_n": 0,
        "short_sample_n": 0,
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


async def publish_slots_redis(
    redis,
    slots: list[ActiveSlot],
    *,
    updated_at: datetime,
    sample_n: int = 0,
    short_sample_n: int = 0,
    visible_keys: (
        set[tuple[str, Direction]] | frozenset[tuple[str, Direction]] | None
    ) = None,
    not_listed_env: NotListedEnv | None = None,
    not_listed_symbols: set[str] | frozenset[str] = frozenset(),
    held_symbols: set[str] | frozenset[str] = frozenset(),
    thin_book_symbols: set[str] | frozenset[str] = frozenset(),
    thin_book_keys: (
        set[tuple[str, Direction]] | frozenset[tuple[str, Direction]]
    ) = frozenset(),
    venue: str = "okx",
) -> None:
    if redis is None:
        return
    ordered = sorted(slots, key=lambda item: item.slot_index)
    serialized: list[dict] = []
    for idx, s in enumerate(ordered, start=1):
        unlisted_env = (
            not_listed_env
            if not_listed_env is not None and s.symbol in not_listed_symbols
            else None
        )
        is_held = s.symbol in held_symbols
        is_thin_book = (not is_held) and (
            s.key in thin_book_keys or s.symbol in thin_book_symbols
        )
        if unlisted_env is not None or is_held or is_thin_book:
            is_vis = False
        elif visible_keys is not None:
            is_vis = s.key in visible_keys
        else:
            is_vis = idx <= JEV_POOL_CAP
        serialized.append(
            slot_to_item(
                s,
                sample_n=short_sample_n if s.direction == "short" else sample_n,
                jev_visible=is_vis,
                not_listed=unlisted_env,
                held=is_held,
                thin_book=is_thin_book,
            ).model_dump(mode="json")
        )
    payload = {
        "updated_at": updated_at.isoformat(),
        "max_slots": None,
        "jev_pool_cap": JEV_POOL_CAP,
        "total_candidates": len(ordered),
        "sample_n": {"long": sample_n, "short": short_sample_n},
        "slots": serialized,
    }
    await redis.set(
        venue_cache_key(PICK_SLOTS_REDIS_KEY, venue),
        json.dumps(payload),
        ex=PICK_SLOTS_REDIS_TTL,
    )

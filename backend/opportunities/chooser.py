"""Jev (TypeSafe AI System One) v3 long+short shadow chooser, baselines & X2/E1a.

Ranks at most 2 entries across the live candidate pool (capped at JEV_POOL_CAP
candidates per decision; each candidate's direction is fixed by the rule and Jev
never flips it) using raw httpx (no extra vendor package). Always fails closed to
cash ("none") on missing key, HTTP errors (401/422/429/529), timeouts, schema
drift, or open circuit breaker. NEVER holds a DB transaction or advisory lock
during HTTP I/O.

Shadow outcomes for jev-v3 decisions evaluate Jev alongside deterministic rule-top-2
and seeded random-2 from the same ``entry_bar_time = floor_minute(decided_at) + 1m``
on FINAL ``market_features_1m`` bars:
  - long picks: X2 (SL -10%, earliest causal top exit signal, 48h cap, no TP, 0.30% fee,
    long funding carry, reusing ``slots.simulate_long_x2``).
  - short picks: E1a (SL = min(ref_high, entry*1.20), 48h cap, no TP, 0.30% fee,
    short funding carry, reusing ``cycle_watch.score_paper_short_e1a``).
Scoreboards are strictly split by direction (long / short) and arm (jev / rule_top2 /
random2, plus short rule_top2 T4 双确认), and never mix legacy jev-v2 rows into v3.
"""

import asyncio
import hashlib
import json
import logging
import math
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from time import monotonic
from typing import Any, Literal, Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError, field_validator

from backend.config.jev_key_store import JevConfig
from backend.opportunities.common import (
    ENTRY_MISSING_GRACE,
    ENTRY_PRICES_SQL,
    EXCLUDED_SYMBOLS,
    FINAL_PATHS_SQL,
    H48,
    MIN_COVERAGE_RATIO,
    MINUTE,
    SL_RETURN,
    TP_RETURN,
    Direction,
    compute_outcomes,
    finite,
    floor_minute,
    positive,
)
from backend.opportunities.cycle_watch import (
    compute_paper_short_alt_baseline,
    score_paper_short_e1a,
)
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    ExitTrigger,
    find_earliest_causal_exit,
    load_historical_exit_events,
)
from backend.opportunities.slots import (
    HOUR,
    JEV_POOL_CAP,
    SLOT_SOURCE_DEFAULT,
    X2_ALT_HOURLY_SQL,
    X2_SAMPLE_BADGE,
    ActiveSlot,
    SlotSource,
    compute_long_x2_alt_baseline,
    floor_hour,
    normalize_slot_source,
    simulate_long_x2,
)

log = logging.getLogger(__name__)

SCHEMA_VERSION = "jev-v3"
JEV_ENDPOINT_PATH = "/v1/systemone"
JEV_TIMEOUT_SECONDS = 10.0
JEV_MIN_PROB_GATE = 0.20
JEV_PNET_GATE = 0.50
JEV_TP_GATE = JEV_PNET_GATE
JEV_MAX_PICKS = 2
DEFAULT_MAX_POSITIONS = 5  # matches executor.JEV_MAX_POSITIONS
SHADOW_FEE_RATE = 0.003  # 0.30% round-trip fee deduction
CIRCUIT_FAILURE_THRESHOLD = 3
CIRCUIT_COOLDOWN_SECONDS = 300.0
SLOT_CHANGE_MIN_INTERVAL = timedelta(minutes=3)
CADENCE_INTERVAL = timedelta(minutes=15)
PROMOTION_MIN_N = 30
PROMOTION_MIN_DAYS = 10
PROMOTION_HIT_RATE = 0.38
V3_DEDUP_COOLDOWN = timedelta(hours=24)  # matches executor.JEV_COOLDOWN_HOURS
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
MAX_DECISION_FILL_PER_TICK = 2
FILL_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

TriggerReason = Literal["slot_change", "periodic"]
ChooserKind = Literal["jev", "null"]
DecisionStatus = Literal["ok", "none", "error", "circuit_open", "no_key"]

INSERT_DECISION_SQL = """
INSERT INTO jev_decisions (
    decided_at, trigger_reason, schema_version, model_id, chooser_kind,
    status, error, input_hash, request_json, raw_response_json,
    latency_ms, entry_bar_time, slots_json, picks, rule_top2_picks
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10::jsonb,
    $11, $12, $13::jsonb, $14::jsonb, $15::jsonb
)
RETURNING id
"""

UPDATE_DECISION_RANDOM_SQL = """
UPDATE jev_decisions SET random_picks = $2::jsonb WHERE id = $1
"""

LATEST_DECISION_SQL = """
SELECT id, decided_at, trigger_reason, schema_version, model_id, chooser_kind,
       status, error, latency_ms, entry_bar_time, picks, random_picks, rule_top2_picks
FROM jev_decisions
ORDER BY decided_at DESC, id DESC
LIMIT 1
"""

OPEN_SHADOW_DECISIONS_SQL = """
SELECT picks, random_picks, rule_top2_picks
FROM jev_decisions
WHERE filled_at IS NULL AND entry_bar_time >= $1
"""

UNFILLED_DECISIONS_SQL = """
SELECT id, decided_at, schema_version, entry_bar_time, slots_json,
       picks, random_picks, rule_top2_picks
FROM jev_decisions
WHERE filled_at IS NULL
  AND (
      (
          schema_version = 'jev-v3'
          AND date_trunc('hour', entry_bar_time, 'UTC')
              + interval '49 hours 15 minutes' <= $1
      )
      OR (
          schema_version <> 'jev-v3'
          AND entry_bar_time + interval '48 hours 10 minutes' <= $1
      )
  )
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
"""

V3_FINAL_PATHS_SQL = """
SELECT symbol, time, price_high, price_low, price_close,
       CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding_rate
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2::timestamptz - interval '5 minutes'
  AND time <= $3
  AND is_final
ORDER BY symbol, time
"""

UPDATE_DECISION_V3_OUTCOMES_SQL = """
UPDATE jev_decisions
SET v3_outcomes = $2::jsonb,
    filled_at = $3
WHERE id = $1
"""

V3_SCOREBOARD_ROWS_SQL = """
SELECT id, decided_at, entry_bar_time, schema_version, v3_outcomes
FROM jev_decisions
WHERE filled_at IS NOT NULL
  AND schema_version = 'jev-v3'
  AND v3_outcomes IS NOT NULL
ORDER BY decided_at ASC, id ASC
"""

UPDATE_DECISION_OUTCOMES_SQL = """
UPDATE jev_decisions
SET jev_outcomes = $2::jsonb,
    random_outcomes = $3::jsonb,
    rule_top2_outcomes = $4::jsonb,
    jev_tp10 = $5,
    jev_n = $6,
    jev_avg_ret_24h = $7,
    jev_censored = $8,
    jev_bracket_avg_ret = $9,
    jev_signal_outcomes = $10::jsonb,
    jev_signal_avg_ret = $11,
    jev_signal_wins = $12,
    jev_signal_exits = $13,
    jev_uncapped_avg_ret = $14,
    random_tp10 = $15,
    random_n = $16,
    random_avg_ret_24h = $17,
    random_censored = $18,
    random_bracket_avg_ret = $19,
    random_signal_avg_ret = $20,
    rule_top2_tp10 = $21,
    rule_top2_n = $22,
    rule_top2_avg_ret_24h = $23,
    rule_top2_censored = $24,
    rule_top2_bracket_avg_ret = $25,
    rule_top2_signal_avg_ret = $26,
    filled_at = $27
WHERE id = $1
"""

SCOREBOARD_SQL = """
SELECT
    coalesce(sum(jev_n) FILTER (WHERE NOT jev_censored), 0)::bigint AS jev_n,
    coalesce(sum(jev_tp10) FILTER (WHERE NOT jev_censored), 0)::bigint AS jev_tp10,
    avg(jev_avg_ret_24h)
        FILTER (WHERE NOT jev_censored AND jev_avg_ret_24h IS NOT NULL)
        AS jev_avg_ret_24h,
    avg(jev_bracket_avg_ret)
        FILTER (WHERE NOT jev_censored AND jev_bracket_avg_ret IS NOT NULL)
        AS jev_bracket_avg_ret,
    avg(jev_signal_avg_ret)
        FILTER (WHERE NOT jev_censored AND jev_signal_avg_ret IS NOT NULL)
        AS jev_signal_avg_ret,
    coalesce(sum(jev_signal_wins) FILTER (WHERE NOT jev_censored), 0)::bigint
        AS jev_signal_wins,
    coalesce(sum(jev_signal_exits) FILTER (WHERE NOT jev_censored), 0)::bigint
        AS jev_signal_exits,
    avg(jev_uncapped_avg_ret)
        FILTER (WHERE NOT jev_censored AND jev_uncapped_avg_ret IS NOT NULL)
        AS jev_uncapped_avg_ret,
    coalesce(sum(random_n) FILTER (WHERE NOT random_censored), 0)::bigint AS rand_n,
    coalesce(sum(random_tp10) FILTER (WHERE NOT random_censored), 0)::bigint
        AS rand_tp10,
    avg(random_avg_ret_24h)
        FILTER (WHERE NOT random_censored AND random_avg_ret_24h IS NOT NULL)
        AS rand_avg_ret_24h,
    avg(random_bracket_avg_ret)
        FILTER (WHERE NOT random_censored AND random_bracket_avg_ret IS NOT NULL)
        AS rand_bracket_avg_ret,
    avg(random_signal_avg_ret)
        FILTER (WHERE NOT random_censored AND random_signal_avg_ret IS NOT NULL)
        AS rand_signal_avg_ret,
    coalesce(sum(rule_top2_n) FILTER (WHERE NOT rule_top2_censored), 0)::bigint
        AS rule_n,
    coalesce(sum(rule_top2_tp10) FILTER (WHERE NOT rule_top2_censored), 0)::bigint
        AS rule_tp10,
    avg(rule_top2_avg_ret_24h)
        FILTER (WHERE NOT rule_top2_censored AND rule_top2_avg_ret_24h IS NOT NULL)
        AS rule_avg_ret_24h,
    avg(rule_top2_bracket_avg_ret)
        FILTER (WHERE NOT rule_top2_censored AND rule_top2_bracket_avg_ret IS NOT NULL)
        AS rule_bracket_avg_ret,
    avg(rule_top2_signal_avg_ret)
        FILTER (WHERE NOT rule_top2_censored AND rule_top2_signal_avg_ret IS NOT NULL)
        AS rule_signal_avg_ret
FROM jev_decisions
WHERE filled_at IS NOT NULL
  AND schema_version <> 'jev-v3'
"""


class JevBestAnswer(BaseModel):
    choice: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    probabilities: dict[str, float]

    @field_validator("confidence")
    @classmethod
    def check_conf_finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("confidence must be finite")
        return float(value)

    @field_validator("probabilities")
    @classmethod
    def check_probs(cls, value: dict[str, float]) -> dict[str, float]:
        out: dict[str, float] = {}
        for k, v in value.items():
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                raise ValueError(f"probability for {k} must be numeric")
            fv = float(v)
            if not math.isfinite(fv) or not (0.0 <= fv <= 1.0):
                raise ValueError(f"probability for {k} out of [0, 1]")
            out[str(k)] = fv
        return out


class JevNoulAnswer(BaseModel):
    noul: float = Field(ge=0.0, le=1.0)

    @field_validator("noul")
    @classmethod
    def check_noul_finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("noul must be finite")
        return float(value)


class JevVendorResponse(BaseModel):
    model: str = Field(min_length=1)
    answers: dict[str, Any]
    usage: dict[str, Any] | None = None


class ChosenPick(BaseModel):
    symbol: str
    direction: Direction = "long"
    key: str
    source: SlotSource = SLOT_SOURCE_DEFAULT
    rule_tier: int | None = None
    ref_high: float | None = None
    stop_price: float | None = None
    prob: float | None = None
    pnet: float | None = None
    tp_prob: float | None = None
    confidence: float | None = None


class V3ArmStats(BaseModel):
    n: int = 0
    raw_n: int = 0
    days: int = 0
    wins: int = 0
    win_rate: float | None = None
    mean_net: float | None = None
    mean_alt_net: float | None = None
    mean_excess: float | None = None
    censored: int = 0
    skipped: int = 0
    sample_insufficient: bool = True
    badge: str | None = X2_SAMPLE_BADGE


class V3DirectionScoreboard(BaseModel):
    jev: V3ArmStats = Field(default_factory=V3ArmStats)
    rule_top2: V3ArmStats = Field(default_factory=V3ArmStats)
    random2: V3ArmStats = Field(default_factory=V3ArmStats)
    t4_both: V3ArmStats | None = None


class V3Scoreboard(BaseModel):
    schema_version: str = SCHEMA_VERSION
    min_n: int = PROMOTION_MIN_N
    min_days: int = PROMOTION_MIN_DAYS
    long: V3DirectionScoreboard = Field(default_factory=V3DirectionScoreboard)
    short: V3DirectionScoreboard = Field(
        default_factory=lambda: V3DirectionScoreboard(t4_both=V3ArmStats())
    )


class ShadowScoreboard(BaseModel):
    n: int = 0
    tp10: int = 0
    hit_rate: float | None = None
    avg_ret_24h: float | None = None
    bracket_avg_ret: float | None = None
    signal_exit_avg_ret: float | None = None
    signal_exit_win_rate: float | None = None
    signal_exit_count: int = 0
    uncapped_avg_ret: float | None = None
    gate_hit_rate: float = PROMOTION_HIT_RATE
    gate_min_n: int = PROMOTION_MIN_N
    gate_passed: bool = False
    random_n: int = 0
    random_hit_rate: float | None = None
    random_avg_ret_24h: float | None = None
    random_bracket_avg_ret: float | None = None
    random_signal_avg_ret: float | None = None
    rule_top2_n: int = 0
    rule_top2_hit_rate: float | None = None
    rule_top2_avg_ret_24h: float | None = None
    rule_top2_bracket_avg_ret: float | None = None
    rule_top2_signal_avg_ret: float | None = None
    v3: V3Scoreboard = Field(default_factory=V3Scoreboard)


@dataclass
class ChooserResult:
    chooser_kind: ChooserKind
    status: DecisionStatus
    model_id: str | None
    picks: list[ChosenPick]
    request_json: dict[str, Any]
    input_hash: str
    raw_response_json: dict[str, Any] | None = None
    latency_ms: int | None = None
    error: str | None = None


class CircuitBreaker:
    """Trips open after 3 consecutive errors and stays open for 5 minutes."""

    def __init__(
        self,
        *,
        threshold: int = CIRCUIT_FAILURE_THRESHOLD,
        cooldown_seconds: float = CIRCUIT_COOLDOWN_SECONDS,
        clock=monotonic,
    ) -> None:
        self.threshold = threshold
        self.cooldown_seconds = cooldown_seconds
        self._clock = clock
        self.consecutive_failures = 0
        self.open_until: float = 0.0

    def is_open(self) -> bool:
        return self._clock() < self.open_until

    def record_success(self) -> None:
        self.consecutive_failures = 0
        self.open_until = 0.0

    def record_failure(self) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.threshold:
            self.open_until = self._clock() + self.cooldown_seconds


def slot_choice_key(symbol: str, direction: Direction = "long") -> str:
    return f"{symbol}:{direction}"


def canonical_input_hash(request_json: dict[str, Any]) -> str:
    encoded = json.dumps(request_json, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _slot_rise_pct(snap: dict[str, Any]) -> float | None:
    rise_pct = finite(snap.get("rise_pct"))
    if rise_pct is not None:
        return round(rise_pct, 2)
    rise_so_far = finite(snap.get("rise_so_far"))
    if rise_so_far is not None:
        return round(rise_so_far * 100.0, 2)
    return None


def _slot_to_chosen_pick(slot: ActiveSlot) -> ChosenPick:
    snap = slot.snapshot or {}
    return ChosenPick(
        symbol=slot.symbol,
        direction=slot.direction,
        key=slot_choice_key(slot.symbol, slot.direction),
        source=normalize_slot_source(slot.source),
        rule_tier=slot.rule_tier,
        ref_high=finite(snap.get("ref_high")),
        stop_price=finite(snap.get("stop")),
    )


def cap_candidates_for_jev(
    slots: list[ActiveSlot], *, cap: int = JEV_POOL_CAP
) -> list[ActiveSlot]:
    """Return at most ``cap`` priority-ordered candidates for Jev and baselines."""
    ordered = sorted(slots, key=lambda s: (s.slot_index, s.symbol, s.direction))
    return ordered[: max(0, int(cap))]


def build_jev_request(
    slots: list[ActiveSlot],
    *,
    model: str = "jev-latest",
    open_positions_count: int = 0,
    max_positions: int = DEFAULT_MAX_POSITIONS,
    now: datetime | None = None,
) -> tuple[dict[str, Any], str, dict[str, tuple[int, ActiveSlot]]]:
    """Build typed v3 long+short candidate pool Jev payload (zero account PII)."""
    ordered = cap_candidates_for_jev(slots)
    criteria: dict[str, str] = {}
    slot_lookup: dict[str, tuple[int, ActiveSlot]] = {}
    state_slots: list[dict[str, Any]] = []
    questions: dict[str, Any] = {}

    for pos_idx, slot in enumerate(ordered, start=1):
        key = slot_choice_key(slot.symbol, slot.direction)
        slot_lookup[key] = (pos_idx, slot)
        src = normalize_slot_source(slot.source)
        tags_str = ", ".join(slot.rule_tags) if slot.rule_tags else slot.enter_reason
        criteria[key] = (
            f"{slot.symbol} {slot.direction.upper()} tier={slot.rule_tier} "
            f"source={src} ({tags_str})"
        )
        dwell_min = (
            round(max(0.0, (now - slot.entered_at).total_seconds() / 60.0), 1)
            if now is not None
            else 0.0
        )
        snap = slot.snapshot or {}
        slot_state: dict[str, Any] = {
            "candidate_rank": pos_idx,
            "symbol": slot.symbol,
            "direction": slot.direction,
            "source": src,
            "rule_tier": slot.rule_tier,
            "rule_sources": list(slot.rule_sources),
            "rule_tags": list(slot.rule_tags),
            "strength": round(float(slot.strength), 4),
            "price": slot.current_price,
            "price_at_enter": slot.price_at_enter,
            "vol_24h_usd": snap.get("vol_24h_usd"),
            "funding": snap.get("funding"),
            "ls": snap.get("ls"),
            "tp": snap.get("tp"),
            "age_min": dwell_min,
        }
        if slot.direction == "long":
            slot_state["rise_pct"] = _slot_rise_pct(snap)
            pnet_instructions = (
                f"probability LONG entry on {slot.symbol} is net positive after "
                "0.30% fees within 48h under X2 exit (stop -10%, exit at first "
                "top signal, 48h cap, no take-profit)"
            )
        else:
            slot_state["ref_high"] = finite(snap.get("ref_high"))
            slot_state["stop"] = finite(snap.get("stop"))
            slot_state["signal_age_h"] = finite(snap.get("signal_age_h"))
            pnet_instructions = (
                f"probability SHORT entry on {slot.symbol} is net positive after "
                "0.30% fees within 48h under E1a exit (stop = min(ref_high, "
                "entry*1.20), 48h cap, no take-profit). "
                "signal_age_h = hours since the T4 signal; backtest edge decays "
                "with age (~+4.6% excess at 0h, ~+3.2% at 8h, ~+1.8% at 12h), "
                "discount older signals."
            )
        state_slots.append(slot_state)
        questions[f"pnet_{pos_idx}"] = {
            "type": "noul",
            "instructions": pnet_instructions,
        }

    criteria["none"] = "no trade"
    questions = {
        "best": {
            "type": "choice",
            "instructions": (
                "Choose the single best entry among the candidates in their fixed "
                "given direction (never flip direction), net of 0.30% fees within "
                "48h under our exit rules (LONG = X2: stop -10%, exit at first top "
                "signal, 48h cap, no take-profit; SHORT = E1a: stop = min(ref_high, "
                "entry*1.20), 48h cap, no take-profit), or 'none' if no candidate "
                "has positive net edge."
            ),
            "criteria": criteria,
        },
        **questions,
    }
    request_json: dict[str, Any] = {
        "model": model,
        "state": {
            "schema_version": SCHEMA_VERSION,
            "directions": ["long", "short"],
            "open_positions_available": max(
                0, int(max_positions) - int(open_positions_count)
            ),
            "slots": state_slots,
        },
        "questions": questions,
    }
    return request_json, canonical_input_hash(request_json), slot_lookup


def parse_and_select_jev_picks(
    raw_body: Any,
    slot_lookup: dict[str, tuple[int, ActiveSlot]],
    *,
    min_prob: float = JEV_MIN_PROB_GATE,
    pnet_gate: float = JEV_PNET_GATE,
    max_picks: int = JEV_MAX_PICKS,
) -> tuple[str, list[ChosenPick]]:
    """Strictly validate Jev v3 response (prob > none, prob >= 0.20, pnet >= 0.50)."""
    parsed = JevVendorResponse.model_validate(raw_body)
    valid_keys = set(slot_lookup.keys()) | {"none"}
    if "best" not in parsed.answers:
        raise ValueError("missing 'best' answer")
    best = JevBestAnswer.model_validate(parsed.answers["best"])
    if best.choice not in valid_keys:
        raise ValueError(f"invalid best.choice: {best.choice}")
    for key in best.probabilities:
        if key not in valid_keys:
            raise ValueError(f"unknown probability key: {key}")

    pnet_probs: dict[str, float] = {}
    for key, (pos_idx, _slot) in slot_lookup.items():
        q_name = f"pnet_{pos_idx}"
        if q_name not in parsed.answers:
            raise ValueError(f"missing {q_name} answer")
        pnet_probs[key] = JevNoulAnswer.model_validate(parsed.answers[q_name]).noul

    if best.choice == "none":
        return parsed.model, []

    none_prob = best.probabilities.get("none", 0.0)
    ranked_keys = sorted(
        (
            (prob, key)
            for key, prob in best.probabilities.items()
            if key != "none" and key in slot_lookup
        ),
        key=lambda item: (-item[0], item[1]),
    )
    chosen: list[ChosenPick] = []
    seen_symbols: set[str] = set()
    for prob, key in ranked_keys:
        if len(chosen) >= max_picks:
            break
        if prob <= none_prob or prob < min_prob:
            continue
        pnet = pnet_probs.get(key, 0.0)
        if pnet < pnet_gate:
            continue
        _idx, slot = slot_lookup[key]
        if slot.symbol in seen_symbols:
            continue
        seen_symbols.add(slot.symbol)
        snap = slot.snapshot or {}
        # Direction ALWAYS comes from the fixed slot, never from Jev.
        chosen.append(
            ChosenPick(
                symbol=slot.symbol,
                direction=slot.direction,
                key=slot_choice_key(slot.symbol, slot.direction),
                source=normalize_slot_source(slot.source),
                rule_tier=slot.rule_tier,
                ref_high=finite(snap.get("ref_high")),
                stop_price=finite(snap.get("stop")),
                prob=prob,
                pnet=pnet,
                tp_prob=pnet,
                confidence=best.confidence,
            )
        )
    return parsed.model, chosen


def should_run_chooser(
    *,
    slots: list[ActiveSlot],
    membership_changed: bool,
    last_decided_at: datetime | None,
    open_positions_count: int,
    now: datetime,
    max_positions: int = DEFAULT_MAX_POSITIONS,
) -> TriggerReason | None:
    """Event-driven cadence over top-12 pool: new entry (>=3m) or 15m if pos < max."""
    if not slots:
        return None
    if membership_changed and (
        last_decided_at is None or (now - last_decided_at) >= SLOT_CHANGE_MIN_INTERVAL
    ):
        return "slot_change"
    if open_positions_count < max_positions and (
        last_decided_at is None or (now - last_decided_at) >= CADENCE_INTERVAL
    ):
        return "periodic"
    return None


def deterministic_random_top2(
    slots: list[ActiveSlot], decision_id: int
) -> list[ChosenPick]:
    """Deterministic seeded random-2 baseline over all unified slots (both sides)."""
    if not slots:
        return []
    ordered = sorted(slots, key=lambda s: (s.symbol, s.direction))
    rng = random.Random(f"jev-rand2:{decision_id}")
    rng.shuffle(ordered)
    picks: list[ChosenPick] = []
    seen_symbols: set[str] = set()
    for slot in ordered:
        if len(picks) >= JEV_MAX_PICKS:
            break
        if slot.symbol in seen_symbols:
            continue
        seen_symbols.add(slot.symbol)
        picks.append(_slot_to_chosen_pick(slot))
    return picks


def _rule_top2_priority(slot: ActiveSlot) -> tuple[int, float, str, Direction]:
    src = normalize_slot_source(slot.source)
    if slot.direction == "short" and src == "both":
        group = 0
    elif slot.rule_tier == 1:
        group = 1
    else:
        group = 2
    return (group, -float(slot.strength), slot.symbol, slot.direction)


def rule_top2_baseline(slots: list[ActiveSlot]) -> list[ChosenPick]:
    """Deterministic rule-top-2 baseline across both directions (max 2, 1 per symbol).

    Priority:
      (a) short with source == 'both' (T4 + case agree)
      (b) tier 1 (S1 long, T4 short)
      (c) tier 2 (early S4 long)
    Within a group: strength desc, then symbol asc.
    """
    ordered = sorted(slots, key=_rule_top2_priority)
    picks: list[ChosenPick] = []
    seen_symbols: set[str] = set()
    for slot in ordered:
        if len(picks) >= JEV_MAX_PICKS:
            break
        if slot.symbol in seen_symbols:
            continue
        seen_symbols.add(slot.symbol)
        picks.append(_slot_to_chosen_pick(slot))
    return picks


class Chooser(Protocol):
    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
        max_positions: int = DEFAULT_MAX_POSITIONS,
    ) -> ChooserResult: ...


class NullChooser:
    """Fallback chooser when no Jev key is configured; always returns cash."""

    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
        max_positions: int = DEFAULT_MAX_POSITIONS,
    ) -> ChooserResult:
        req, input_hash, _ = build_jev_request(
            slots,
            open_positions_count=open_positions_count,
            max_positions=max_positions,
            now=now,
        )
        return ChooserResult(
            chooser_kind="null",
            status="no_key",
            model_id=None,
            picks=[],
            request_json=req,
            input_hash=input_hash,
            raw_response_json=None,
            latency_ms=0,
            error=None,
        )


@dataclass
class JevChooser:
    """Raw httpx adapter for POST https://api.typesafe.ai/v1/systemone."""

    config: JevConfig
    breaker: CircuitBreaker = field(default_factory=CircuitBreaker)
    timeout_seconds: float = JEV_TIMEOUT_SECONDS
    min_prob: float = JEV_MIN_PROB_GATE
    pnet_gate: float = JEV_PNET_GATE
    transport: httpx.AsyncBaseTransport | None = None

    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
        max_positions: int = DEFAULT_MAX_POSITIONS,
    ) -> ChooserResult:
        req, input_hash, lookup = build_jev_request(
            slots,
            model=self.config.model,
            open_positions_count=open_positions_count,
            max_positions=max_positions,
            now=now,
        )
        if not lookup:
            return ChooserResult(
                chooser_kind="jev",
                status="none",
                model_id=self.config.model,
                picks=[],
                request_json=req,
                input_hash=input_hash,
                latency_ms=0,
            )
        if self.breaker.is_open():
            return ChooserResult(
                chooser_kind="jev",
                status="circuit_open",
                model_id=None,
                picks=[],
                request_json=req,
                input_hash=input_hash,
                latency_ms=0,
                error="circuit_open",
            )

        url = self.config.base_url.rstrip("/") + JEV_ENDPOINT_PATH
        headers = {
            "Authorization": f"Bearer {self.config.api_key.get_secret_value()}",
            "Content-Type": "application/json",
        }
        started = monotonic()
        raw_body: dict[str, Any] | None = None
        try:
            async with (
                asyncio.timeout(self.timeout_seconds),
                httpx.AsyncClient(
                    timeout=self.timeout_seconds,
                    follow_redirects=False,
                    transport=self.transport,
                ) as client,
            ):
                resp = await client.post(url, headers=headers, json=req)
            latency_ms = int((monotonic() - started) * 1000)
            if resp.status_code in (401, 422, 429, 529) or resp.status_code >= 400:
                self.breaker.record_failure()
                return ChooserResult(
                    chooser_kind="jev",
                    status="error",
                    model_id=None,
                    picks=[],
                    request_json=req,
                    input_hash=input_hash,
                    raw_response_json=None,
                    latency_ms=latency_ms,
                    error=f"http_{resp.status_code}",
                )
            raw_body = resp.json()
            model_id, picks = parse_and_select_jev_picks(
                raw_body, lookup, min_prob=self.min_prob, pnet_gate=self.pnet_gate
            )
            self.breaker.record_success()
            return ChooserResult(
                chooser_kind="jev",
                status="ok" if picks else "none",
                model_id=model_id,
                picks=picks,
                request_json=req,
                input_hash=input_hash,
                raw_response_json=raw_body,
                latency_ms=latency_ms,
            )
        except (TimeoutError, httpx.TimeoutException):
            self.breaker.record_failure()
            return ChooserResult(
                chooser_kind="jev",
                status="error",
                model_id=None,
                picks=[],
                request_json=req,
                input_hash=input_hash,
                raw_response_json=None,
                latency_ms=int((monotonic() - started) * 1000),
                error="timeout",
            )
        except (httpx.HTTPError, ValueError, ValidationError, TypeError) as exc:
            self.breaker.record_failure()
            return ChooserResult(
                chooser_kind="jev",
                status="error",
                model_id=None,
                picks=[],
                request_json=req,
                input_hash=input_hash,
                raw_response_json=raw_body if isinstance(raw_body, dict) else None,
                latency_ms=int((monotonic() - started) * 1000),
                error=f"{type(exc).__name__}",
            )


def make_chooser(
    config: JevConfig | None, *, breaker: CircuitBreaker | None = None
) -> Chooser:
    if config is None:
        return NullChooser()
    return JevChooser(config=config, breaker=breaker or CircuitBreaker())


async def record_jev_decision(
    db,
    *,
    decided_at: datetime,
    trigger_reason: TriggerReason,
    slots: list[ActiveSlot],
    result: ChooserResult,
) -> tuple[int, list[ChosenPick], list[ChosenPick]]:
    """Persist jev_decisions row along with seeded random-2 and rule-top-2.

    Caps the candidate list identically to ``build_jev_request`` (``JEV_POOL_CAP``)
    so Jev, rule_top2, random2, and ``slots_json`` compare apples-to-apples.
    """
    entry_bar_time = floor_minute(decided_at) + MINUTE
    capped = cap_candidates_for_jev(slots)
    rule_top2 = rule_top2_baseline(capped)
    slots_payload = [
        {
            "slot_index": s.slot_index,
            "symbol": s.symbol,
            "direction": s.direction,
            "source": normalize_slot_source(s.source),
            "rule_tier": s.rule_tier,
            "rule_sources": s.rule_sources,
            "strength": s.strength,
            "ref_high": finite((s.snapshot or {}).get("ref_high")),
            "stop": finite((s.snapshot or {}).get("stop")),
        }
        for s in capped
    ]
    decision_id = int(
        await db.fetchval(
            INSERT_DECISION_SQL,
            decided_at,
            trigger_reason,
            SCHEMA_VERSION,
            result.model_id,
            result.chooser_kind,
            result.status,
            result.error,
            result.input_hash,
            json.dumps(result.request_json),
            json.dumps(result.raw_response_json)
            if result.raw_response_json is not None
            else None,
            result.latency_ms,
            entry_bar_time,
            json.dumps(slots_payload),
            json.dumps([p.model_dump() for p in result.picks]),
            json.dumps([p.model_dump() for p in rule_top2]),
        )
    )
    rand2 = deterministic_random_top2(capped, decision_id)
    await db.execute(
        UPDATE_DECISION_RANDOM_SQL,
        decision_id,
        json.dumps([p.model_dump() for p in rand2]),
    )
    return decision_id, rand2, rule_top2


def _parse_pick_list(raw) -> list[dict]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else []
        except ValueError:
            return []
    return list(raw) if isinstance(raw, list) else []


def simulate_long_counterfactuals(
    entry_price: float,
    entry_bar_time: datetime,
    path_bars: list[dict],
    exit_events: list[ExitTrigger],
    *,
    fee_rate: float = SHADOW_FEE_RATE,
) -> dict[str, Any]:
    """Compute causal bracket_only, signal_exit, and signal_exit_uncapped returns.

    Strict causal rules (zero look-ahead):
    - Only FINAL bars in ``(entry_bar_time, entry_bar_time + 48h]`` are scanned.
    - Coverage < 95% of 2880 bars => ``censored = True``.
    - Exit signals require ``event_at > entry_bar_time`` and fill at
      ``exit_bar_time = floor_minute(event_at) + 1m`` FINAL ``price_close``.
    - If a bracket level (TP10/SL5) is hit strictly before ``exit_bar_time``,
      the bracket closes first.
    - All counterfactual returns deduct ``fee_rate`` (default 0.30%).
    """
    end_48h = entry_bar_time + H48
    bars = sorted(
        (b for b in path_bars if entry_bar_time < b["time"] <= end_48h),
        key=lambda b: b["time"],
    )
    min_bars = int(MIN_COVERAGE_RATIO * 2880)
    if len(bars) < min_bars:
        return {
            "censored": True,
            "bracket_ret": None,
            "bracket_kind": None,
            "signal_ret": None,
            "signal_kind": None,
            "exit_signal": None,
            "exit_bar_time": None,
            "uncapped_ret": None,
            "uncapped_kind": None,
        }

    tp_px = entry_price * (1.0 + TP_RETURN)
    sl_px = entry_price * (1.0 + SL_RETURN)

    def _bar_close(bar: dict) -> float | None:
        val = finite(bar.get("price_close"))
        return val if positive(val) else None

    def _bar_hits(bar: dict) -> tuple[bool, bool]:
        c = _bar_close(bar)
        hi = finite(bar.get("price_high")) or c
        lo = finite(bar.get("price_low")) or c
        hit_tp = bool(hi is not None and hi >= tp_px)
        hit_sl = bool(lo is not None and lo <= sl_px)
        return hit_tp, hit_sl

    last_close = _bar_close(bars[-1])
    if last_close is None:
        return {
            "censored": True,
            "bracket_ret": None,
            "bracket_kind": None,
            "signal_ret": None,
            "signal_kind": None,
            "exit_signal": None,
            "exit_bar_time": None,
            "uncapped_ret": None,
            "uncapped_kind": None,
        }
    time_48h_net = (last_close / entry_price - 1.0) - fee_rate

    # 1. bracket_only (TP10 / SL5 / 48h)
    bracket_ret = time_48h_net
    bracket_kind = "time"
    for bar in bars:
        hit_tp, hit_sl = _bar_hits(bar)
        if hit_tp and hit_sl:
            bracket_ret = SL_RETURN - fee_rate
            bracket_kind = "sl"
            break
        if hit_sl:
            bracket_ret = SL_RETURN - fee_rate
            bracket_kind = "sl"
            break
        if hit_tp:
            bracket_ret = TP_RETURN - fee_rate
            bracket_kind = "tp"
            break

    # Causal first exit signal strictly after entry_bar_time
    earliest_sig = find_earliest_causal_exit(
        exit_events, after=entry_bar_time, until=end_48h
    )
    sig_bar_time = earliest_sig.exit_bar_time if earliest_sig is not None else None
    bars_by_time = {b["time"]: b for b in bars}

    # 2. signal_exit (earliest of TP10 / SL5 / causal exit_bar_time / 48h)
    signal_ret: float | None = time_48h_net
    signal_kind = "time"
    used_signal: str | None = None
    used_exit_bar: datetime | None = None
    signal_censored = False

    for bar in bars:
        bt = bar["time"]
        if sig_bar_time is not None and bt >= sig_bar_time:
            fill_bar = bars_by_time.get(sig_bar_time)
            fill_px = _bar_close(fill_bar) if fill_bar is not None else None
            if fill_px is None:
                signal_censored = True
                signal_ret = None
                signal_kind = "censored"
            else:
                signal_ret = (fill_px / entry_price - 1.0) - fee_rate
                signal_kind = "signal"
                used_signal = earliest_sig.signal if earliest_sig else None
                used_exit_bar = sig_bar_time
            break
        hit_tp, hit_sl = _bar_hits(bar)
        if hit_tp and hit_sl:
            signal_ret = SL_RETURN - fee_rate
            signal_kind = "sl"
            break
        if hit_sl:
            signal_ret = SL_RETURN - fee_rate
            signal_kind = "sl"
            break
        if hit_tp:
            signal_ret = TP_RETURN - fee_rate
            signal_kind = "tp"
            break

    # 3. signal_exit_uncapped (SL5 + causal exit_bar_time + 48h, NO TP10 cap)
    uncapped_ret: float | None = time_48h_net
    uncapped_kind = "time"
    for bar in bars:
        bt = bar["time"]
        if sig_bar_time is not None and bt >= sig_bar_time:
            fill_bar = bars_by_time.get(sig_bar_time)
            fill_px = _bar_close(fill_bar) if fill_bar is not None else None
            if fill_px is None:
                signal_censored = True
                uncapped_ret = None
                uncapped_kind = "censored"
            else:
                uncapped_ret = (fill_px / entry_price - 1.0) - fee_rate
                uncapped_kind = "signal"
            break
        _hit_tp, hit_sl = _bar_hits(bar)
        if hit_sl:
            uncapped_ret = SL_RETURN - fee_rate
            uncapped_kind = "sl"
            break

    return {
        "censored": signal_censored,
        "bracket_ret": bracket_ret,
        "bracket_kind": bracket_kind,
        "signal_ret": signal_ret,
        "signal_kind": signal_kind,
        "exit_signal": used_signal,
        "exit_bar_time": used_exit_bar.isoformat() if used_exit_bar else None,
        "uncapped_ret": uncapped_ret,
        "uncapped_kind": uncapped_kind,
    }


def score_pick_group(
    picks: list[dict],
    entry_bar_time: datetime,
    entry_map: dict[tuple[str, datetime], float],
    paths_by_symbol: dict[str, list[dict]],
    now: datetime,
    *,
    exit_events_by_symbol: dict[str, list[ExitTrigger]] | None = None,
) -> dict[str, Any]:
    """Score <=2 picks from the exact same entry_bar_time across 3 counterfactuals."""
    if not picks:
        return {
            "outcomes": [],
            "signal_outcomes": [],
            "tp10": 0,
            "valid_n": 0,
            "avg_ret_24h": None,
            "bracket_avg_ret": None,
            "signal_avg_ret": None,
            "signal_wins": 0,
            "signal_exits": 0,
            "uncapped_avg_ret": None,
            "censored": False,
        }
    exit_map = exit_events_by_symbol or {}
    outcomes: list[dict] = []
    signal_outcomes: list[dict] = []
    tp10 = 0
    valid_n = 0
    signal_wins = 0
    signal_exits = 0
    rets_24h: list[float] = []
    bracket_rets: list[float] = []
    signal_rets: list[float] = []
    uncapped_rets: list[float] = []
    any_censored = False

    for p in picks:
        sym = p["symbol"]
        direction: Direction = p.get("direction", "long")
        ep = entry_map.get((sym, entry_bar_time))
        if not positive(ep):
            censored = now >= entry_bar_time + ENTRY_MISSING_GRACE
            any_censored = any_censored or censored
            outcomes.append(
                {
                    "symbol": sym,
                    "direction": direction,
                    "entry_price": None,
                    "ret_24h": None,
                    "first_touch": None,
                    "censored": censored,
                }
            )
            signal_outcomes.append(
                {
                    "symbol": sym,
                    "direction": direction,
                    "bracket_ret": None,
                    "signal_ret": None,
                    "uncapped_ret": None,
                    "exit_signal": None,
                    "exit_bar_time": None,
                    "censored": censored,
                }
            )
            continue
        assert ep is not None
        bars = paths_by_symbol.get(sym, [])
        out = compute_outcomes(direction, ep, entry_bar_time, bars, now)
        cf = simulate_long_counterfactuals(
            ep, entry_bar_time, bars, exit_map.get(sym, [])
        )
        censored = bool(out["censored"] or cf["censored"])
        if censored:
            any_censored = True
        else:
            valid_n += 1
            if out["first_touch"] == "tp10":
                tp10 += 1
            if out["ret_24h"] is not None:
                rets_24h.append(float(out["ret_24h"]))
            if cf["bracket_ret"] is not None:
                bracket_rets.append(float(cf["bracket_ret"]))
            if cf["signal_ret"] is not None:
                sret = float(cf["signal_ret"])
                signal_rets.append(sret)
                if sret > 0:
                    signal_wins += 1
            if cf["signal_kind"] == "signal":
                signal_exits += 1
            if cf["uncapped_ret"] is not None:
                uncapped_rets.append(float(cf["uncapped_ret"]))
        outcomes.append(
            {
                "symbol": sym,
                "direction": direction,
                "entry_price": ep,
                "ret_24h": out["ret_24h"],
                "first_touch": out["first_touch"],
                "censored": censored,
            }
        )
        signal_outcomes.append(
            {
                "symbol": sym,
                "direction": direction,
                "bracket_ret": cf["bracket_ret"],
                "bracket_kind": cf["bracket_kind"],
                "signal_ret": cf["signal_ret"],
                "signal_kind": cf["signal_kind"],
                "exit_signal": cf["exit_signal"],
                "exit_bar_time": cf["exit_bar_time"],
                "uncapped_ret": cf["uncapped_ret"],
                "uncapped_kind": cf["uncapped_kind"],
                "censored": censored,
            }
        )

    def _mean(vals: list[float]) -> float | None:
        return sum(vals) / len(vals) if vals else None

    return {
        "outcomes": outcomes,
        "signal_outcomes": signal_outcomes,
        "tp10": tp10,
        "valid_n": valid_n,
        "avg_ret_24h": _mean(rets_24h),
        "bracket_avg_ret": _mean(bracket_rets),
        "signal_avg_ret": _mean(signal_rets),
        "signal_wins": signal_wins,
        "signal_exits": signal_exits,
        "uncapped_avg_ret": _mean(uncapped_rets),
        "censored": any_censored,
    }


def _parse_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value
        return value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return None


def _iso_or_none(value: Any) -> str | None:
    dt = _parse_dt(value)
    return dt.isoformat() if dt is not None else None


def score_v3_pick_group(
    picks: list[dict],
    entry_bar_time: datetime,
    entry_map: dict[tuple[str, datetime], float],
    paths_by_symbol: dict[str, list[dict]],
    *,
    slots_meta: dict[tuple[str, str], dict] | None = None,
    exit_events_by_symbol: dict[str, list[ExitTrigger]] | None = None,
    long_alt_net: float | None = None,
    short_alt_net: float | None = None,
) -> list[dict[str, Any]]:
    """Score jev-v3 picks: long -> X2, short -> E1a (reusing slots & cycle_watch)."""
    exit_map = exit_events_by_symbol or {}
    meta_map = slots_meta or {}
    entry_bar_iso = entry_bar_time.isoformat()
    items: list[dict[str, Any]] = []
    for p in picks:
        sym = p["symbol"]
        direction: Direction = p.get("direction", "long")
        meta = meta_map.get((sym, direction)) or {}
        src = normalize_slot_source(p.get("source") or meta.get("source"))
        rule_tier = (
            p.get("rule_tier")
            if p.get("rule_tier") is not None
            else meta.get("rule_tier")
        )
        ref_high = finite(p.get("ref_high"))
        if ref_high is None:
            ref_high = finite(meta.get("ref_high"))
        ep = entry_map.get((sym, entry_bar_time))
        if not positive(ep):
            items.append(
                {
                    "symbol": sym,
                    "direction": direction,
                    "source": src,
                    "rule_tier": rule_tier,
                    "ref_high": ref_high,
                    "entry_bar_time": entry_bar_iso,
                    "entry_price": None,
                    "exit_at": None,
                    "exit_reason": "censored",
                    "exit_signal": None,
                    "gross": None,
                    "carry": None,
                    "net": None,
                    "alt_net": None,
                    "excess": None,
                    "censored": True,
                }
            )
            continue

        assert ep is not None
        bars = paths_by_symbol.get(sym, [])
        if direction == "short":
            e1a = score_paper_short_e1a(ep, ref_high, entry_bar_time, bars)
            net_val = finite(e1a.get("net"))
            alt_val = short_alt_net if net_val is not None else None
            excess_val = (
                net_val - alt_val
                if net_val is not None and alt_val is not None
                else None
            )
            is_censored = bool(e1a.get("censored") or e1a.get("reason") == "censored")
            items.append(
                {
                    "symbol": sym,
                    "direction": "short",
                    "source": src,
                    "rule_tier": rule_tier,
                    "ref_high": ref_high,
                    "entry_bar_time": entry_bar_iso,
                    "entry_price": ep,
                    "exit_at": _iso_or_none(e1a.get("exit_at")),
                    "exit_reason": e1a.get("reason"),
                    "exit_signal": None,
                    "gross": finite(e1a.get("gross")),
                    "carry": finite(e1a.get("carry")),
                    "net": net_val,
                    "alt_net": alt_val,
                    "excess": excess_val,
                    "censored": is_censored,
                }
            )
        else:
            x2 = simulate_long_x2(ep, entry_bar_time, bars, exit_map.get(sym, []))
            net_val = finite(x2.get("net"))
            alt_val = long_alt_net if net_val is not None else None
            excess_val = (
                net_val - alt_val
                if net_val is not None and alt_val is not None
                else None
            )
            is_censored = bool(x2.get("censored") or x2.get("reason") == "censored")
            items.append(
                {
                    "symbol": sym,
                    "direction": "long",
                    "source": src,
                    "rule_tier": rule_tier,
                    "ref_high": None,
                    "entry_bar_time": entry_bar_iso,
                    "entry_price": ep,
                    "exit_at": _iso_or_none(x2.get("exit_at")),
                    "exit_reason": x2.get("reason"),
                    "exit_signal": x2.get("exit_signal"),
                    "gross": finite(x2.get("gross")),
                    "carry": finite(x2.get("carry")),
                    "net": net_val,
                    "alt_net": alt_val,
                    "excess": excess_val,
                    "censored": is_censored,
                }
            )
    return items


async def fill_jev_decision_outcomes(
    db, now: datetime, limit: int = MAX_DECISION_FILL_PER_TICK
) -> int:
    """Fill shadow outcomes for Jev, random-2, rule-top-2 from FINAL 1m bars.

    jev-v3 rows use X2 (long) and E1a (short) into ``v3_outcomes`` JSONB.
    Legacy jev-v2 rows keep their original 3-counterfactual scoring untouched.
    """
    await db.execute(FILL_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    rows = await db.fetch(UNFILLED_DECISIONS_SQL, now, limit)
    if not rows:
        return 0

    all_syms: set[str] = set()
    all_times: set[datetime] = set()
    v3_syms: set[str] = set()
    v3_times: set[datetime] = set()
    v2_syms: set[str] = set()
    v2_times: set[datetime] = set()
    parsed_rows = []
    for row in rows:
        row_map = dict(row)
        schema_ver = row_map.get("schema_version") or "jev-v2-long"
        ebt: datetime = row_map["entry_bar_time"]
        jev_p = _parse_pick_list(row_map.get("picks"))
        rand_p = _parse_pick_list(row_map.get("random_picks"))
        rule_p = _parse_pick_list(row_map.get("rule_top2_picks"))
        slots_list = _parse_pick_list(row_map.get("slots_json"))
        slots_meta = {
            (item["symbol"], item.get("direction", "long")): item
            for item in slots_list
            if isinstance(item, dict) and item.get("symbol")
        }
        parsed_rows.append(
            (row_map["id"], schema_ver, ebt, jev_p, rand_p, rule_p, slots_meta)
        )
        all_times.add(ebt)
        if schema_ver == SCHEMA_VERSION:
            v3_times.add(ebt)
        else:
            v2_times.add(ebt)
        for item in (*jev_p, *rand_p, *rule_p):
            sym = item["symbol"]
            all_syms.add(sym)
            if schema_ver == SCHEMA_VERSION:
                v3_syms.add(sym)
            else:
                v2_syms.add(sym)

    entry_map: dict[tuple[str, datetime], float] = {}
    v3_paths: dict[str, list[dict]] = defaultdict(list)
    v2_paths: dict[str, list[dict]] = defaultdict(list)
    exit_events: dict[str, list[ExitTrigger]] = {}
    if all_syms and all_times:
        syms_sorted = sorted(all_syms)
        times_sorted = sorted(all_times)
        for er in await db.fetch(
            ENTRY_PRICES_SQL,
            syms_sorted,
            times_sorted,
            times_sorted[0],
            times_sorted[-1],
        ):
            entry_map[(er["symbol"], er["time"])] = float(er["price_close"])
        min_start = min(times_sorted)
        max_end = min(now, max(t + H48 for t in times_sorted))
        if max_end > min_start:
            if v3_syms and v3_times:
                v3_min = min(v3_times)
                v3_max = min(now, max(t + H48 for t in v3_times))
                for pr in await db.fetch(
                    V3_FINAL_PATHS_SQL, sorted(v3_syms), v3_min, v3_max
                ):
                    v3_paths[pr["symbol"]].append(dict(pr))
            if v2_syms and v2_times:
                v2_min = min(v2_times)
                v2_max = min(now, max(t + H48 for t in v2_times))
                for pr in await db.fetch(
                    FINAL_PATHS_SQL, sorted(v2_syms), v2_min, v2_max
                ):
                    v2_paths[pr["symbol"]].append(dict(pr))
            exit_events = await load_historical_exit_events(
                db, syms_sorted, min_start, max_end
            )

    alt_hourly_cache: dict[datetime, dict[str, list[dict]]] = {}
    long_alt_cache: dict[datetime, float | None] = {}
    short_alt_cache: dict[datetime, float | None] = {}
    excluded_list = sorted(EXCLUDED_SYMBOLS)

    async def _load_alt_hourly(start_hour: datetime) -> dict[str, list[dict]]:
        cached = alt_hourly_cache.get(start_hour)
        if cached is not None:
            return cached
        end_hour = start_hour + timedelta(hours=47)
        h_rows = await db.fetch(X2_ALT_HOURLY_SQL, start_hour, end_hour, excluded_list)
        by_sym: dict[str, list[dict]] = defaultdict(list)
        for hr in h_rows:
            by_sym[hr["symbol"]].append(dict(hr))
        alt_hourly_cache[start_hour] = by_sym
        return by_sym

    updated = 0
    for dec_id, schema_ver, ebt, jev_p, rand_p, rule_p, slots_meta in parsed_rows:
        if schema_ver == SCHEMA_VERSION:
            start_hour = floor_hour(ebt) + HOUR
            by_sym = await _load_alt_hourly(start_hour)
            if start_hour not in long_alt_cache:
                long_alt_cache[start_hour] = compute_long_x2_alt_baseline(
                    by_sym, start_hour
                )
            if start_hour not in short_alt_cache:
                short_alt_cache[start_hour] = compute_paper_short_alt_baseline(
                    by_sym, start_hour
                )
            long_alt = long_alt_cache[start_hour]
            short_alt = short_alt_cache[start_hour]
            v3_payload = {
                "jev": score_v3_pick_group(
                    jev_p,
                    ebt,
                    entry_map,
                    v3_paths,
                    slots_meta=slots_meta,
                    exit_events_by_symbol=exit_events,
                    long_alt_net=long_alt,
                    short_alt_net=short_alt,
                ),
                "rule_top2": score_v3_pick_group(
                    rule_p,
                    ebt,
                    entry_map,
                    v3_paths,
                    slots_meta=slots_meta,
                    exit_events_by_symbol=exit_events,
                    long_alt_net=long_alt,
                    short_alt_net=short_alt,
                ),
                "random2": score_v3_pick_group(
                    rand_p,
                    ebt,
                    entry_map,
                    v3_paths,
                    slots_meta=slots_meta,
                    exit_events_by_symbol=exit_events,
                    long_alt_net=long_alt,
                    short_alt_net=short_alt,
                ),
            }
            await db.execute(
                UPDATE_DECISION_V3_OUTCOMES_SQL,
                dec_id,
                json.dumps(v3_payload),
                now,
            )
            updated += 1
            continue

        js = score_pick_group(
            jev_p,
            ebt,
            entry_map,
            v2_paths,
            now,
            exit_events_by_symbol=exit_events,
        )
        rs = score_pick_group(
            rand_p,
            ebt,
            entry_map,
            v2_paths,
            now,
            exit_events_by_symbol=exit_events,
        )
        ts = score_pick_group(
            rule_p,
            ebt,
            entry_map,
            v2_paths,
            now,
            exit_events_by_symbol=exit_events,
        )
        await db.execute(
            UPDATE_DECISION_OUTCOMES_SQL,
            dec_id,
            json.dumps(js["outcomes"]),
            json.dumps(rs["outcomes"]),
            json.dumps(ts["outcomes"]),
            js["tp10"],
            js["valid_n"],
            js["avg_ret_24h"],
            js["censored"],
            js["bracket_avg_ret"],
            json.dumps(js["signal_outcomes"]),
            js["signal_avg_ret"],
            js["signal_wins"],
            js["signal_exits"],
            js["uncapped_avg_ret"],
            rs["tp10"],
            rs["valid_n"],
            rs["avg_ret_24h"],
            rs["censored"],
            rs["bracket_avg_ret"],
            rs["signal_avg_ret"],
            ts["tp10"],
            ts["valid_n"],
            ts["avg_ret_24h"],
            ts["censored"],
            ts["bracket_avg_ret"],
            ts["signal_avg_ret"],
            now,
        )
        updated += 1
    return updated


def _item_is_censored(item: dict[str, Any]) -> bool:
    return bool(item.get("censored") or item.get("exit_reason") == "censored")


def _item_is_skipped(item: dict[str, Any]) -> bool:
    if _item_is_censored(item):
        return False
    return (
        item.get("exit_reason") == "skipped_entry_ge_high"
        or finite(item.get("net")) is None
    )


def _summarize_v3_arm(
    items: list[tuple[dict[str, Any], datetime | None]],
    *,
    raw_n: int = 0,
) -> V3ArmStats:
    nets: list[float] = []
    alts: list[float] = []
    excesses: list[float] = []
    entry_days: set[date] = set()
    wins = 0
    censored = 0
    skipped = 0
    for item, entry_t in items:
        if _item_is_censored(item):
            censored += 1
            continue
        net_val = finite(item.get("net"))
        if item.get("exit_reason") == "skipped_entry_ge_high" or net_val is None:
            skipped += 1
            continue
        nets.append(net_val)
        if entry_t is not None:
            entry_days.add(entry_t.astimezone(timezone.utc).date())
        if net_val > 0:
            wins += 1
        alt_val = finite(item.get("alt_net"))
        if alt_val is not None:
            alts.append(alt_val)
        exc_val = finite(item.get("excess"))
        if exc_val is not None:
            excesses.append(exc_val)
    n = len(nets)
    days = len(entry_days)
    insufficient = n < PROMOTION_MIN_N or days < PROMOTION_MIN_DAYS
    return V3ArmStats(
        n=n,
        raw_n=raw_n,
        days=days,
        wins=wins,
        win_rate=wins / n if n > 0 else None,
        mean_net=sum(nets) / n if n > 0 else None,
        mean_alt_net=sum(alts) / len(alts) if alts else None,
        mean_excess=sum(excesses) / len(excesses) if excesses else None,
        censored=censored,
        skipped=skipped,
        sample_insufficient=insufficient,
        badge=X2_SAMPLE_BADGE if insufficient else None,
    )


def summarize_v3_scoreboard_rows(rows) -> V3Scoreboard:
    """Summarize jev-v3 outcomes as deduped virtual trades by direction and arm.

    Walks filled jev-v3 rows in (decided_at, id) order per arm independently.
    A (symbol, direction) pick counts as a new virtual trade only after any prior
    virtual trade on that same (symbol, direction) has closed (exit_at, fallback
    entry_bar_time + 48h) AND at least 24h have elapsed since the prior entry.
    Censored first picks still block repeats for 48h. t4_both is derived strictly
    from deduped rule_top2 short items with source == 'both'.
    """
    indexed: list[tuple[int, dict[str, Any]]] = []
    for idx, row in enumerate(rows):
        row_map = dict(row)
        schema_ver = row_map.get("schema_version")
        if schema_ver is not None and schema_ver != SCHEMA_VERSION:
            continue
        indexed.append((idx, row_map))

    def _sort_key(
        pair: tuple[int, dict[str, Any]],
    ) -> tuple[int, datetime, int, int]:
        idx, row_map = pair
        ts = _parse_dt(row_map.get("decided_at")) or _parse_dt(
            row_map.get("entry_bar_time")
        )
        raw_id = row_map.get("id")
        is_int_id = isinstance(raw_id, int) and not isinstance(raw_id, bool)
        row_id = int(raw_id) if is_int_id else idx
        if ts is None:
            return (1, _EPOCH_UTC, row_id, idx)
        return (0, ts, row_id, idx)

    indexed.sort(key=_sort_key)

    buckets: dict[tuple[str, str], list[tuple[dict[str, Any], datetime | None]]] = {
        ("long", "jev"): [],
        ("long", "rule_top2"): [],
        ("long", "random2"): [],
        ("short", "jev"): [],
        ("short", "rule_top2"): [],
        ("short", "random2"): [],
        ("short", "t4_both"): [],
    }
    raw_counts: dict[tuple[str, str], int] = {k: 0 for k in buckets}
    blocked_until: dict[str, dict[tuple[str, str], datetime]] = {
        "jev": {},
        "rule_top2": {},
        "random2": {},
    }

    for _idx, row_map in indexed:
        raw = row_map.get("v3_outcomes")
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except ValueError:
                continue
        if not isinstance(raw, dict):
            continue
        row_entry_t = _parse_dt(row_map.get("entry_bar_time")) or _parse_dt(
            row_map.get("decided_at")
        )
        for arm in ("jev", "rule_top2", "random2"):
            arm_items = raw.get(arm)
            if not isinstance(arm_items, list):
                continue
            arm_blocks = blocked_until[arm]
            for item in arm_items:
                if not isinstance(item, dict):
                    continue
                direction = "short" if item.get("direction") == "short" else "long"
                sym = str(item.get("symbol") or "")
                is_t4_both = (
                    arm == "rule_top2"
                    and direction == "short"
                    and normalize_slot_source(item.get("source")) == "both"
                )
                is_skipped = _item_is_skipped(item)
                if not is_skipped:
                    raw_counts[(direction, arm)] += 1
                    if is_t4_both:
                        raw_counts[("short", "t4_both")] += 1

                entry_t = _parse_dt(item.get("entry_bar_time")) or row_entry_t
                key = (sym, direction)
                if sym and entry_t is not None:
                    unlock_at = arm_blocks.get(key)
                    if unlock_at is not None and entry_t < unlock_at:
                        continue

                buckets[(direction, arm)].append((item, entry_t))
                if is_t4_both:
                    buckets[("short", "t4_both")].append((item, entry_t))

                if sym and entry_t is not None and not is_skipped:
                    if _item_is_censored(item):
                        close_t = entry_t + H48
                    else:
                        exit_t = _parse_dt(item.get("exit_at"))
                        close_t = exit_t if exit_t is not None else entry_t + H48
                    arm_blocks[key] = max(close_t, entry_t + V3_DEDUP_COOLDOWN)

    def _arm(direction: str, arm: str) -> V3ArmStats:
        key = (direction, arm)
        return _summarize_v3_arm(buckets[key], raw_n=raw_counts[key])

    return V3Scoreboard(
        schema_version=SCHEMA_VERSION,
        min_n=PROMOTION_MIN_N,
        min_days=PROMOTION_MIN_DAYS,
        long=V3DirectionScoreboard(
            jev=_arm("long", "jev"),
            rule_top2=_arm("long", "rule_top2"),
            random2=_arm("long", "random2"),
            t4_both=None,
        ),
        short=V3DirectionScoreboard(
            jev=_arm("short", "jev"),
            rule_top2=_arm("short", "rule_top2"),
            random2=_arm("short", "random2"),
            t4_both=_arm("short", "t4_both"),
        ),
    )


async def read_jev_scoreboard(db) -> ShadowScoreboard:
    v3_rows = await db.fetch(V3_SCOREBOARD_ROWS_SQL)
    v3_board = summarize_v3_scoreboard_rows(v3_rows)
    row = await db.fetchrow(SCOREBOARD_SQL)
    if row is None:
        return ShadowScoreboard(v3=v3_board)
    data = dict(row)
    jev_n = int(data.get("jev_n") or 0)
    jev_tp10 = int(data.get("jev_tp10") or 0)
    jev_sig_wins = int(data.get("jev_signal_wins") or 0)
    jev_sig_exits = int(data.get("jev_signal_exits") or 0)
    rand_n = int(data.get("rand_n") or 0)
    rand_tp10 = int(data.get("rand_tp10") or 0)
    rule_n = int(data.get("rule_n") or 0)
    rule_tp10 = int(data.get("rule_tp10") or 0)

    jev_hit = jev_tp10 / jev_n if jev_n > 0 else None
    jev_sig_wr = jev_sig_wins / jev_n if jev_n > 0 else None
    rand_hit = rand_tp10 / rand_n if rand_n > 0 else None
    rule_hit = rule_tp10 / rule_n if rule_n > 0 else None
    gate_passed = bool(
        jev_n >= PROMOTION_MIN_N
        and jev_hit is not None
        and jev_hit > PROMOTION_HIT_RATE
        and (rand_hit is None or jev_hit > rand_hit)
    )
    return ShadowScoreboard(
        n=jev_n,
        tp10=jev_tp10,
        hit_rate=jev_hit,
        avg_ret_24h=finite(data.get("jev_avg_ret_24h")),
        bracket_avg_ret=finite(data.get("jev_bracket_avg_ret")),
        signal_exit_avg_ret=finite(data.get("jev_signal_avg_ret")),
        signal_exit_win_rate=jev_sig_wr,
        signal_exit_count=jev_sig_exits,
        uncapped_avg_ret=finite(data.get("jev_uncapped_avg_ret")),
        gate_hit_rate=PROMOTION_HIT_RATE,
        gate_min_n=PROMOTION_MIN_N,
        gate_passed=gate_passed,
        random_n=rand_n,
        random_hit_rate=rand_hit,
        random_avg_ret_24h=finite(data.get("rand_avg_ret_24h")),
        random_bracket_avg_ret=finite(data.get("rand_bracket_avg_ret")),
        random_signal_avg_ret=finite(data.get("rand_signal_avg_ret")),
        rule_top2_n=rule_n,
        rule_top2_hit_rate=rule_hit,
        rule_top2_avg_ret_24h=finite(data.get("rule_avg_ret_24h")),
        rule_top2_bracket_avg_ret=finite(data.get("rule_bracket_avg_ret")),
        rule_top2_signal_avg_ret=finite(data.get("rule_signal_avg_ret")),
        v3=v3_board,
    )

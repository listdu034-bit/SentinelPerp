"""Jev (TypeSafe AI System One) long-only chooser, audit log & 3-way shadow scoring.

Ranks at most 2 LONG entries from the <= 8 joint-rule long slots using raw httpx
(no extra vendor package). Always fails closed to cash ("none") on missing key,
HTTP errors (401/422/429/529), timeouts, schema drift, or open circuit breaker.
NEVER holds a DB transaction or advisory lock during HTTP I/O.

Shadow outcomes evaluate every Jev decision alongside deterministic random-2 and
rule-top-2 from the same ``entry_bar_time = floor_minute(decided_at) + 1m`` on
FINAL ``market_features_1m`` bars (net of -0.30% fee) across 3 counterfactuals:
  1. bracket_only: TP10 / SL5 / 48h
  2. signal_exit: earliest of TP10 / SL5 / 48h or causal exit signal filled at
     ``exit_bar_time = floor_minute(event_at) + 1m`` final close
  3. signal_exit_uncapped: SL5 + causal exit signal + 48h (no TP10 cap)
"""

import asyncio
import hashlib
import json
import logging
import math
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from time import monotonic
from typing import Any, Literal, Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError, field_validator

from backend.config.jev_key_store import JevConfig
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    ExitTrigger,
    find_earliest_causal_exit,
    load_historical_exit_events,
)
from backend.opportunities.picks import (
    ENTRY_MISSING_GRACE,
    ENTRY_PRICES_SQL,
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
from backend.opportunities.slots import ActiveSlot

log = logging.getLogger(__name__)

SCHEMA_VERSION = "jev-v2-long"
JEV_ENDPOINT_PATH = "/v1/systemone"
JEV_TIMEOUT_SECONDS = 5.0
JEV_TP_GATE = 0.42
JEV_MAX_PICKS = 2
SHADOW_FEE_RATE = 0.003  # 0.30% round-trip fee deduction
CIRCUIT_FAILURE_THRESHOLD = 3
CIRCUIT_COOLDOWN_SECONDS = 300.0
CADENCE_INTERVAL = timedelta(minutes=15)
PROMOTION_MIN_N = 30
PROMOTION_HIT_RATE = 0.38
MAX_DECISION_FILL_PER_TICK = 5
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
SELECT id, decided_at, entry_bar_time, picks, random_picks, rule_top2_picks
FROM jev_decisions
WHERE filled_at IS NULL
  AND entry_bar_time + interval '48 hours 10 minutes' <= $1
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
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
    prob: float | None = None
    tp_prob: float | None = None
    confidence: float | None = None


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
    return symbol


def canonical_input_hash(request_json: dict[str, Any]) -> str:
    encoded = json.dumps(request_json, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def build_jev_request(
    slots: list[ActiveSlot],
    *,
    model: str = "jev-latest",
    open_positions_count: int = 0,
    now: datetime | None = None,
) -> tuple[dict[str, Any], str, dict[str, tuple[int, ActiveSlot]]]:
    """Build typed LONG-only market/slot Jev System One payload (zero account PII)."""
    ordered = sorted(
        (s for s in slots if s.direction == "long"),
        key=lambda s: s.slot_index,
    )
    criteria: dict[str, str] = {}
    slot_lookup: dict[str, tuple[int, ActiveSlot]] = {}
    state_slots: list[dict[str, Any]] = []
    questions: dict[str, Any] = {}

    for pos_idx, slot in enumerate(ordered, start=1):
        key = slot_choice_key(slot.symbol)
        slot_lookup[key] = (pos_idx, slot)
        tags_str = ", ".join(slot.rule_tags) if slot.rule_tags else slot.enter_reason
        criteria[key] = f"{slot.symbol} LONG tier={slot.rule_tier} ({tags_str})"
        dwell_min = (
            round(max(0.0, (now - slot.entered_at).total_seconds() / 60.0), 1)
            if now is not None
            else 0.0
        )
        snap = slot.snapshot or {}
        state_slots.append(
            {
                "slot_num": pos_idx,
                "symbol": slot.symbol,
                "direction": "long",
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
                "time_in_slot_min": dwell_min,
            }
        )
        questions[f"tp_{pos_idx}"] = {
            "type": "noul",
            "instructions": (
                f"probability LONG entry on {slot.symbol} hits +10% TP before "
                "-5% SL within 48h"
            ),
        }

    criteria["none"] = "no trade"
    questions = {
        "best": {
            "type": "choice",
            "instructions": (
                "Choose the single best risk-adjusted OKX perpetual LONG entry among "
                "the eligible joint-rule long slots for +10% TP before -5% SL within "
                "48h, or 'none' if no long slot has positive edge."
            ),
            "criteria": criteria,
        },
        **questions,
    }
    request_json: dict[str, Any] = {
        "model": model,
        "state": {
            "schema_version": SCHEMA_VERSION,
            "direction": "long",
            "open_slots_available": max(0, JEV_MAX_PICKS - int(open_positions_count)),
            "slots": state_slots,
        },
        "questions": questions,
    }
    return request_json, canonical_input_hash(request_json), slot_lookup


def parse_and_select_jev_picks(
    raw_body: Any,
    slot_lookup: dict[str, tuple[int, ActiveSlot]],
    *,
    tp_gate: float = JEV_TP_GATE,
    max_picks: int = JEV_MAX_PICKS,
) -> tuple[str, list[ChosenPick]]:
    """Strictly validate Jev response and apply the P >= 0.42 + long-only gate."""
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

    tp_probs: dict[str, float] = {}
    for key, (pos_idx, _slot) in slot_lookup.items():
        q_name = f"tp_{pos_idx}"
        if q_name not in parsed.answers:
            raise ValueError(f"missing {q_name} answer")
        tp_probs[key] = JevNoulAnswer.model_validate(parsed.answers[q_name]).noul

    if best.choice == "none":
        return parsed.model, []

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
        tp_prob = tp_probs.get(key, 0.0)
        if tp_prob < tp_gate:
            continue
        _idx, slot = slot_lookup[key]
        if slot.symbol in seen_symbols or slot.direction != "long":
            continue
        seen_symbols.add(slot.symbol)
        chosen.append(
            ChosenPick(
                symbol=slot.symbol,
                direction="long",
                key=key,
                prob=prob,
                tp_prob=tp_prob,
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
) -> TriggerReason | None:
    """Event-driven cadence: on slot-membership change, or every 15m if pos < 2."""
    long_slots = [s for s in slots if s.direction == "long"]
    if not long_slots:
        return None
    if membership_changed:
        return "slot_change"
    if open_positions_count < JEV_MAX_PICKS and (
        last_decided_at is None or (now - last_decided_at) >= CADENCE_INTERVAL
    ):
        return "periodic"
    return None


def deterministic_random_top2(
    slots: list[ActiveSlot], decision_id: int
) -> list[ChosenPick]:
    """Deterministic seeded random-2 long baseline from the presented slots."""
    long_slots = [s for s in slots if s.direction == "long"]
    if not long_slots:
        return []
    ordered = sorted(long_slots, key=lambda s: s.symbol)
    rng = random.Random(f"jev-rand2:{decision_id}")
    chosen = rng.sample(ordered, min(JEV_MAX_PICKS, len(ordered)))
    return [
        ChosenPick(symbol=s.symbol, direction="long", key=slot_choice_key(s.symbol))
        for s in chosen
    ]


def rule_top2_baseline(slots: list[ActiveSlot]) -> list[ChosenPick]:
    """Deterministic rule-tier + strength top-2 long baseline."""
    ordered = sorted(
        (s for s in slots if s.direction == "long"),
        key=lambda s: (s.rule_tier, -s.strength, s.symbol),
    )
    return [
        ChosenPick(symbol=s.symbol, direction="long", key=slot_choice_key(s.symbol))
        for s in ordered[:JEV_MAX_PICKS]
    ]


class Chooser(Protocol):
    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
    ) -> ChooserResult: ...


class NullChooser:
    """Fallback chooser when no Jev key is configured; always returns cash."""

    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
    ) -> ChooserResult:
        req, input_hash, _ = build_jev_request(
            slots, open_positions_count=open_positions_count, now=now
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
    tp_gate: float = JEV_TP_GATE
    transport: httpx.AsyncBaseTransport | None = None

    async def choose(
        self,
        slots: list[ActiveSlot],
        *,
        open_positions_count: int,
        now: datetime,
    ) -> ChooserResult:
        req, input_hash, lookup = build_jev_request(
            slots,
            model=self.config.model,
            open_positions_count=open_positions_count,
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
                raw_body, lookup, tp_gate=self.tp_gate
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
    """Persist jev_decisions row along with seeded random-2 and rule-top-2."""
    entry_bar_time = floor_minute(decided_at) + MINUTE
    rule_top2 = rule_top2_baseline(slots)
    slots_payload = [
        {
            "slot_index": s.slot_index,
            "symbol": s.symbol,
            "direction": s.direction,
            "rule_tier": s.rule_tier,
            "rule_sources": s.rule_sources,
            "strength": s.strength,
        }
        for s in sorted(slots, key=lambda x: x.slot_index)
        if s.direction == "long"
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
    rand2 = deterministic_random_top2(slots, decision_id)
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


async def fill_jev_decision_outcomes(
    db, now: datetime, limit: int = MAX_DECISION_FILL_PER_TICK
) -> int:
    """Fill 3-counterfactual outcomes for Jev, random-2, rule-top-2 from FINAL 1m."""
    await db.execute(FILL_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    rows = await db.fetch(UNFILLED_DECISIONS_SQL, now, limit)
    if not rows:
        return 0

    all_syms: set[str] = set()
    all_times: set[datetime] = set()
    parsed_rows = []
    for row in rows:
        ebt: datetime = row["entry_bar_time"]
        jev_p = _parse_pick_list(row["picks"])
        rand_p = _parse_pick_list(row["random_picks"])
        rule_p = _parse_pick_list(row["rule_top2_picks"])
        parsed_rows.append((row["id"], ebt, jev_p, rand_p, rule_p))
        all_times.add(ebt)
        for item in (*jev_p, *rand_p, *rule_p):
            all_syms.add(item["symbol"])

    entry_map: dict[tuple[str, datetime], float] = {}
    paths_by_symbol: dict[str, list[dict]] = defaultdict(list)
    exit_events: dict[str, list[ExitTrigger]] = {}
    if all_syms and all_times:
        syms_sorted = sorted(all_syms)
        times_sorted = sorted(all_times)
        for er in await db.fetch(ENTRY_PRICES_SQL, syms_sorted, times_sorted):
            entry_map[(er["symbol"], er["time"])] = float(er["price_close"])
        min_start = min(times_sorted)
        max_end = min(now, max(t + H48 for t in times_sorted))
        if max_end > min_start:
            for pr in await db.fetch(FINAL_PATHS_SQL, syms_sorted, min_start, max_end):
                paths_by_symbol[pr["symbol"]].append(dict(pr))
            exit_events = await load_historical_exit_events(
                db, syms_sorted, min_start, max_end
            )

    updated = 0
    for dec_id, ebt, jev_p, rand_p, rule_p in parsed_rows:
        js = score_pick_group(
            jev_p,
            ebt,
            entry_map,
            paths_by_symbol,
            now,
            exit_events_by_symbol=exit_events,
        )
        rs = score_pick_group(
            rand_p,
            ebt,
            entry_map,
            paths_by_symbol,
            now,
            exit_events_by_symbol=exit_events,
        )
        ts = score_pick_group(
            rule_p,
            ebt,
            entry_map,
            paths_by_symbol,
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


async def read_jev_scoreboard(db) -> ShadowScoreboard:
    row = await db.fetchrow(SCOREBOARD_SQL)
    if row is None:
        return ShadowScoreboard()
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
    )

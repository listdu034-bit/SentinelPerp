"""Jev (TypeSafe AI System One) chooser protocol, HTTP client, audit log & scoring.

Ranks at most 2 picks from the <= 8 joint-rule slots using raw httpx (no extra
vendor package). Always fails closed to cash ("none") on missing key, HTTP
errors (401/422/429/529), timeouts, schema drift, or open circuit breaker.
NEVER holds a DB transaction or advisory lock during HTTP I/O.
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
from backend.opportunities.picks import (
    ENTRY_MISSING_GRACE,
    ENTRY_PRICES_SQL,
    FINAL_PATHS_SQL,
    H48,
    MINUTE,
    Direction,
    compute_outcomes,
    finite,
    floor_minute,
    positive,
)
from backend.opportunities.slots import ActiveSlot

log = logging.getLogger(__name__)

SCHEMA_VERSION = "jev-v1"
JEV_ENDPOINT_PATH = "/v1/systemone"
JEV_TIMEOUT_SECONDS = 5.0
JEV_TP_GATE = 0.42
JEV_MAX_PICKS = 2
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
    random_tp10 = $9,
    random_n = $10,
    random_avg_ret_24h = $11,
    random_censored = $12,
    rule_top2_tp10 = $13,
    rule_top2_n = $14,
    rule_top2_avg_ret_24h = $15,
    rule_top2_censored = $16,
    filled_at = $17
WHERE id = $1
"""

SCOREBOARD_SQL = """
SELECT
    coalesce(sum(jev_n) FILTER (WHERE NOT jev_censored), 0)::bigint AS jev_n,
    coalesce(sum(jev_tp10) FILTER (WHERE NOT jev_censored), 0)::bigint AS jev_tp10,
    avg(jev_avg_ret_24h)
        FILTER (WHERE NOT jev_censored AND jev_avg_ret_24h IS NOT NULL)
        AS jev_avg_ret_24h,
    coalesce(sum(random_n) FILTER (WHERE NOT random_censored), 0)::bigint AS rand_n,
    coalesce(sum(random_tp10) FILTER (WHERE NOT random_censored), 0)::bigint
        AS rand_tp10,
    avg(random_avg_ret_24h)
        FILTER (WHERE NOT random_censored AND random_avg_ret_24h IS NOT NULL)
        AS rand_avg_ret_24h,
    coalesce(sum(rule_top2_n) FILTER (WHERE NOT rule_top2_censored), 0)::bigint
        AS rule_n,
    coalesce(sum(rule_top2_tp10) FILTER (WHERE NOT rule_top2_censored), 0)::bigint
        AS rule_tp10,
    avg(rule_top2_avg_ret_24h)
        FILTER (WHERE NOT rule_top2_censored AND rule_top2_avg_ret_24h IS NOT NULL)
        AS rule_avg_ret_24h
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
    direction: Direction
    key: str
    prob: float | None = None
    tp_prob: float | None = None
    confidence: float | None = None


class ShadowScoreboard(BaseModel):
    n: int = 0
    tp10: int = 0
    hit_rate: float | None = None
    avg_ret_24h: float | None = None
    gate_hit_rate: float = PROMOTION_HIT_RATE
    gate_min_n: int = PROMOTION_MIN_N
    gate_passed: bool = False
    random_n: int = 0
    random_hit_rate: float | None = None
    random_avg_ret_24h: float | None = None
    rule_top2_n: int = 0
    rule_top2_hit_rate: float | None = None
    rule_top2_avg_ret_24h: float | None = None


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


def slot_choice_key(symbol: str, direction: Direction) -> str:
    return f"{symbol}:{direction}"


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
    """Build typed market/slot-only Jev System One payload (zero account PII)."""
    ordered = sorted(slots, key=lambda s: s.slot_index)
    criteria: dict[str, str] = {}
    slot_lookup: dict[str, tuple[int, ActiveSlot]] = {}
    state_slots: list[dict[str, Any]] = []
    questions: dict[str, Any] = {}

    for pos_idx, slot in enumerate(ordered, start=1):
        key = slot_choice_key(slot.symbol, slot.direction)
        slot_lookup[key] = (pos_idx, slot)
        tags_str = ", ".join(slot.rule_tags) if slot.rule_tags else slot.enter_reason
        summary = f"{slot.symbol} {slot.direction} tier={slot.rule_tier} ({tags_str})"
        criteria[key] = summary
        dwell_min = (
            round(max(0.0, (now - slot.entered_at).total_seconds() / 60.0), 1)
            if now is not None
            else 0.0
        )
        snap = slot.snapshot or {}
        state_slots.append(
            {
                "slot_num": pos_idx,
                "key": key,
                "symbol": slot.symbol,
                "direction": slot.direction,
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
                "drawdown_from_high": snap.get("drawdown_from_high"),
                "time_in_slot_min": dwell_min,
            }
        )
        questions[f"tp_{pos_idx}"] = {
            "type": "noul",
            "instructions": (
                "probability price hits +10% before -5% within 48h for this direction "
                f"({key})"
            ),
        }

    criteria["none"] = "no trade"
    questions = {
        "best": {
            "type": "choice",
            "instructions": (
                "Choose the single best risk-adjusted OKX perpetual trade among the "
                "eligible joint-rule slots for +10% TP before -5% SL within 48h, or "
                "'none' if no slot has positive edge."
            ),
            "criteria": criteria,
        },
        **questions,
    }
    request_json: dict[str, Any] = {
        "model": model,
        "state": {
            "schema_version": SCHEMA_VERSION,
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
    """Strictly validate Jev response and apply the P >= 0.42 + eligibility gate."""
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
        if slot.symbol in seen_symbols:
            continue
        seen_symbols.add(slot.symbol)
        chosen.append(
            ChosenPick(
                symbol=slot.symbol,
                direction=slot.direction,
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
    if not slots:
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
    """Deterministic seeded random-2 baseline from the presented slots."""
    if not slots:
        return []
    ordered = sorted(slots, key=lambda s: (s.symbol, s.direction))
    rng = random.Random(f"jev-rand2:{decision_id}")
    chosen = rng.sample(ordered, min(JEV_MAX_PICKS, len(ordered)))
    return [
        ChosenPick(
            symbol=s.symbol,
            direction=s.direction,
            key=slot_choice_key(s.symbol, s.direction),
        )
        for s in chosen
    ]


def rule_top2_baseline(slots: list[ActiveSlot]) -> list[ChosenPick]:
    """Deterministic rule-tier + strength top-2 baseline from the presented slots."""
    ordered = sorted(
        slots,
        key=lambda s: (s.rule_tier, -s.strength, s.symbol, s.direction),
    )
    return [
        ChosenPick(
            symbol=s.symbol,
            direction=s.direction,
            key=slot_choice_key(s.symbol, s.direction),
        )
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
        if not slots:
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


def score_pick_group(
    picks: list[dict],
    entry_bar_time: datetime,
    entry_map: dict[tuple[str, datetime], float],
    paths_by_symbol: dict[str, list[dict]],
    now: datetime,
) -> tuple[list[dict], int, int, float | None, bool]:
    """Score a group of <=2 picks from the exact same entry_bar_time."""
    if not picks:
        return [], 0, 0, None, False
    outcomes: list[dict] = []
    tp10 = 0
    valid_n = 0
    rets: list[float] = []
    any_censored = False
    for p in picks:
        sym = p["symbol"]
        direction: Direction = p["direction"]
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
            continue
        assert ep is not None
        out = compute_outcomes(
            direction, ep, entry_bar_time, paths_by_symbol.get(sym, []), now
        )
        censored = bool(out["censored"])
        if censored:
            any_censored = True
        else:
            valid_n += 1
            if out["first_touch"] == "tp10":
                tp10 += 1
            if out["ret_24h"] is not None:
                rets.append(float(out["ret_24h"]))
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
    avg_ret = sum(rets) / len(rets) if rets else None
    return outcomes, tp10, valid_n, avg_ret, any_censored


async def fill_jev_decision_outcomes(
    db, now: datetime, limit: int = MAX_DECISION_FILL_PER_TICK
) -> int:
    """Fill outcomes for Jev, random-2, and rule-top-2 from FINAL 1m bars."""
    await db.execute(FILL_TIMEOUT_SQL)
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

    updated = 0
    for dec_id, ebt, jev_p, rand_p, rule_p in parsed_rows:
        j_out, j_tp, j_n, j_ret, j_cens = score_pick_group(
            jev_p, ebt, entry_map, paths_by_symbol, now
        )
        r_out, r_tp, r_n, r_ret, r_cens = score_pick_group(
            rand_p, ebt, entry_map, paths_by_symbol, now
        )
        t_out, t_tp, t_n, t_ret, t_cens = score_pick_group(
            rule_p, ebt, entry_map, paths_by_symbol, now
        )
        await db.execute(
            UPDATE_DECISION_OUTCOMES_SQL,
            dec_id,
            json.dumps(j_out),
            json.dumps(r_out),
            json.dumps(t_out),
            j_tp,
            j_n,
            j_ret,
            j_cens,
            r_tp,
            r_n,
            r_ret,
            r_cens,
            t_tp,
            t_n,
            t_ret,
            t_cens,
            now,
        )
        updated += 1
    return updated


async def read_jev_scoreboard(db) -> ShadowScoreboard:
    row = await db.fetchrow(SCOREBOARD_SQL)
    if row is None:
        return ShadowScoreboard()
    jev_n = int(row["jev_n"] or 0)
    jev_tp10 = int(row["jev_tp10"] or 0)
    rand_n = int(row["rand_n"] or 0)
    rand_tp10 = int(row["rand_tp10"] or 0)
    rule_n = int(row["rule_n"] or 0)
    rule_tp10 = int(row["rule_tp10"] or 0)

    jev_hit = jev_tp10 / jev_n if jev_n > 0 else None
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
        avg_ret_24h=finite(row["jev_avg_ret_24h"]),
        gate_hit_rate=PROMOTION_HIT_RATE,
        gate_min_n=PROMOTION_MIN_N,
        gate_passed=gate_passed,
        random_n=rand_n,
        random_hit_rate=rand_hit,
        random_avg_ret_24h=finite(row["rand_avg_ret_24h"]),
        rule_top2_n=rule_n,
        rule_top2_hit_rate=rule_hit,
        rule_top2_avg_ret_24h=finite(row["rule_avg_ret_24h"]),
    )

"""8 live pick slots: joint-rule eligibility, hard bans, hysteresis, and outcomes.

Per-minute job running after cycle_watch. Never invents fake EV: each slot
carries ``观察中 · 样本不足`` until n >= 30 matured outcomes exist. Empty slots
remain empty; hard bans evict immediately.
"""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

from backend.opportunities.picks import (
    ENTRY_MISSING_GRACE,
    ENTRY_PRICES_SQL,
    EXCLUDED_SYMBOLS,
    FILL_SLACK,
    FINAL_PATHS_SQL,
    H24,
    H48,
    MINUTE,
    MINUTE_FRESHNESS,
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
PICK_SLOTS_REDIS_KEY = "opportunities:pick_slots:v1"
PICK_SLOTS_REDIS_TTL = 180

MAX_SLOTS = 8
ENTER_CONSECUTIVE_MINUTES = 2
EVICT_RANK_THRESHOLD = 12
MIN_DWELL = timedelta(minutes=5)
MIN_VOL_24H_USD = 1_000_000.0
R1_MAX_AGE = timedelta(minutes=20)
ROCKET_ACTIVE_WINDOW = timedelta(hours=48)
SAMPLE_BADGE_MIN_N = 30
SAMPLE_BADGE_TEXT = "观察中 · 样本不足"
MAX_FILL_PER_TICK = 5

SCAN_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
FILL_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

ExitReason = Literal["rank_drop", "banned", "ineligible"]

# Transparent rule tiers (lower = higher priority; documented in docs/RULES.md):
# Tier 1: S1 slow squeeze (long), T1 blowoff top (short)
# Tier 2: rocket_fade (short), T4 long-crowd top (short)
# Tier 3: r1 up-model long, r1 past-top short
RULE_TIER = {
    "s1_slow": 1,
    "t1_blowoff": 1,
    "rocket_fade": 2,
    "t4_long_crowd": 2,
    "r1_long": 3,
    "r1_short": 3,
}

LATEST_R1_RUN_SQL = """
SELECT id, run_at
FROM coin_pick_runs
WHERE rules_version = 'r1' AND status = 'ok' AND run_at >= $1 AND run_at <= $2
ORDER BY run_at DESC, id DESC
LIMIT 1
"""

LATEST_R1_PICKS_SQL = """
SELECT symbol, direction, rank, score, rule_reasons
FROM coin_picks
WHERE run_id = $1 AND rules_version = 'r1'
"""

ACTIVE_CYCLE_TYPES_SQL = """
SELECT symbol, cycle_id, kind, type, first_at, price_at, ref_high, metrics
FROM cycle_type_events
WHERE cleared_at IS NULL
  AND (
      (kind = 'rise' AND type = 's1_slow')
      OR (kind = 'top' AND type IN ('t1_blowoff', 't4_long_crowd'))
  )
"""

ACTIVE_SQUEEZE_ALL_SQL = """
SELECT symbol, cycle_id, kind, squeeze_type, funding_bps_last, metrics
FROM cycle_watch_squeeze
WHERE off_at IS NULL
"""

ACTIVE_ROCKETS_SQL = """
SELECT id, cycle_id, symbol, anchor_at, rise_pct, hours_up,
       funding_bps, retail_ls, oi_change_pct
FROM cycle_watch_rocket
WHERE NOT blocked
  AND status IN ('pending', 'filled')
  AND anchor_at >= $1 AND anchor_at <= $2
"""

MINUTE_LIVE_SQL = """
SELECT DISTINCT ON (symbol) symbol, time, price_close AS price,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
    CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp,
    CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding,
    CASE WHEN oi_status = 'VALID' THEN oi_usd END AS oi
FROM market_features_1m
WHERE time >= $1 AND time <= $2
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
SET exited_at = $2, exit_reason = $3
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
    jev_chosen: bool = False
    jev_prob: float | None = None
    jev_tp_prob: float | None = None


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
    has_active_squeeze: bool,
    now: datetime,
) -> str | None:
    """Return the ban reason if (symbol, direction) violates any hard ban."""
    if symbol in EXCLUDED_SYMBOLS:
        return "excluded_major"
    if minute is None:
        return "stale_data"
    stamp = minute.get("time")
    price = finite(minute.get("price"))
    if (
        stamp is None
        or stamp > now
        or (now - stamp) > MINUTE_FRESHNESS
        or not positive(price)
    ):
        return "stale_data"
    vol = finite(vol_24h)
    if vol is None or vol < MIN_VOL_24H_USD:
        return "low_volume"
    funding = finite(minute.get("funding"))
    ls = finite(minute.get("ls"))
    if is_hint_avoid(symbol, warning_state == "past_top", funding, ls):
        return "hint_avoid"
    if direction == "short" and has_active_squeeze:
        return "active_squeeze"
    if direction == "long" and warning_state in ("lit", "past_top"):
        return f"warning_{warning_state}"
    return None


def _add_source(
    bucket: dict[tuple[str, Direction], SlotCandidate],
    *,
    symbol: str,
    direction: Direction,
    source: str,
    tags: list[str],
    strength: float,
    minute: dict,
    vol_24h: float,
    extra_snapshot: dict,
) -> None:
    tier = RULE_TIER[source]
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
    existing.snapshot.update(extra_snapshot)


def build_candidates(
    *,
    r1_picks: list[dict],
    cycle_types: list[dict],
    active_squeezes: list[dict],
    active_rockets: list[dict],
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    now: datetime,
) -> tuple[list[SlotCandidate], dict[tuple[str, Direction], str]]:
    """Evaluate all joint-rule candidates, apply hard bans, and rank them."""
    squeeze_syms = {row["symbol"] for row in active_squeezes}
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
            has_active_squeeze=sym in squeeze_syms,
            now=now,
        )
        if reason is not None:
            banned[key] = reason
            return False
        return True

    # 1. r1 long & short from latest r1 run within 20 min
    for row in r1_picks:
        sym = row["symbol"]
        direction = row["direction"]
        if direction not in ("long", "short"):
            continue
        if not eligible(sym, direction):
            continue
        source = "r1_long" if direction == "long" else "r1_short"
        raw_tags = _parse_json(row.get("rule_reasons"), [])
        tags = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []
        if not tags:
            tags = ["r1 做多" if direction == "long" else "r1 做空"]
        score = finite(row.get("score")) or 0.0
        _add_source(
            bucket,
            symbol=sym,
            direction=direction,
            source=source,
            tags=tags[:3],
            strength=score,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            extra_snapshot={"r1_rank": row.get("rank"), "r1_score": score},
        )

    # 2. Active S1 slow squeeze (long) from cycle_watch_squeeze or cycle_type_events
    s1_rows = [
        r
        for r in active_squeezes
        if r.get("kind") == "pump" and r.get("squeeze_type") == "s1_slow"
    ]
    seen_s1 = set()
    for row in s1_rows:
        sym = row["symbol"]
        seen_s1.add(sym)
        if not eligible(sym, "long"):
            continue
        metrics = _parse_json(row.get("metrics"), {}) or {}
        oi_chg = finite(metrics.get("oi_chg_pct")) or 0.0
        fbps = finite(row.get("funding_bps_last")) or 0.0
        strength = max(0.0, oi_chg / 100.0) + max(0.0, -fbps / 20.0)
        tags = ["逼空·慢(BICO型)"]
        if oi_chg > 0:
            tags.append(f"持仓 +{oi_chg:.0f}%")
        if fbps < 0:
            tags.append(f"资金费 {fbps:.1f}bp")
        _add_source(
            bucket,
            symbol=sym,
            direction="long",
            source="s1_slow",
            tags=tags,
            strength=strength,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            extra_snapshot={"s1_metrics": metrics, "cycle_id": row.get("cycle_id")},
        )

    # 3. Active cycle_type_events: S1 (if not already added), T1 blowoff, T4 long crowd
    for row in cycle_types:
        sym = row["symbol"]
        kind = row["kind"]
        ctype = row["type"]
        metrics = _parse_json(row.get("metrics"), {}) or {}
        if kind == "rise" and ctype == "s1_slow":
            if sym in seen_s1 or not eligible(sym, "long"):
                continue
            oi_chg = finite(metrics.get("oi_chg_pct")) or 0.0
            fbps = finite(metrics.get("pump_funding_bps")) or 0.0
            strength = max(0.0, oi_chg / 100.0) + max(0.0, -fbps / 20.0)
            tags = ["逼空·慢(BICO型)"]
            if oi_chg > 0:
                tags.append(f"持仓 +{oi_chg:.0f}%")
            _add_source(
                bucket,
                symbol=sym,
                direction="long",
                source="s1_slow",
                tags=tags,
                strength=strength,
                minute=minutes[sym],
                vol_24h=float(vol_24h_map[sym]),
                extra_snapshot={"s1_metrics": metrics, "cycle_id": row.get("cycle_id")},
            )
        elif kind == "top" and ctype == "t1_blowoff":
            if not eligible(sym, "short"):
                continue
            ref_high = finite(row.get("ref_high"))
            px = float(minutes[sym]["price"])
            dd = max(0.0, 1.0 - px / ref_high) if positive(ref_high) else 0.1
            vol_x = finite(metrics.get("vol_x")) or 3.0
            strength = dd * 10.0 + vol_x / 5.0
            tags = ["爆空尖顶 T1", f"回落 −{dd * 100:.0f}%"]
            _add_source(
                bucket,
                symbol=sym,
                direction="short",
                source="t1_blowoff",
                tags=tags,
                strength=strength,
                minute=minutes[sym],
                vol_24h=float(vol_24h_map[sym]),
                extra_snapshot={
                    "t1_metrics": metrics,
                    "drawdown_from_high": -dd,
                    "cycle_id": row.get("cycle_id"),
                },
            )
        elif kind == "top" and ctype == "t4_long_crowd":
            if not eligible(sym, "short"):
                continue
            ref_high = finite(row.get("ref_high"))
            px = float(minutes[sym]["price"])
            dd = max(0.0, 1.0 - px / ref_high) if positive(ref_high) else 0.05
            ls_val = finite(minutes[sym].get("ls")) or 1.2
            strength = ls_val + dd * 5.0
            tags = ["多头拥挤见顶 T4", f"回落 −{dd * 100:.0f}%"]
            _add_source(
                bucket,
                symbol=sym,
                direction="short",
                source="t4_long_crowd",
                tags=tags,
                strength=strength,
                minute=minutes[sym],
                vol_24h=float(vol_24h_map[sym]),
                extra_snapshot={
                    "t4_metrics": metrics,
                    "drawdown_from_high": -dd,
                    "cycle_id": row.get("cycle_id"),
                },
            )

    # 4. Active rocket_fade signals (short)
    for row in active_rockets:
        sym = row["symbol"]
        if not eligible(sym, "short"):
            continue
        rise_pct = finite(row.get("rise_pct")) or 50.0
        strength = max(0.0, rise_pct / 50.0)
        tags = ["火箭回落", f"涨 +{rise_pct:.0f}%"]
        _add_source(
            bucket,
            symbol=sym,
            direction="short",
            source="rocket_fade",
            tags=tags,
            strength=strength,
            minute=minutes[sym],
            vol_24h=float(vol_24h_map[sym]),
            extra_snapshot={
                "rocket_id": row.get("id"),
                "rise_pct": rise_pct,
                "hours_up": finite(row.get("hours_up")),
            },
        )

    ranked = sorted(
        bucket.values(),
        key=lambda c: (c.rule_tier, -c.strength, c.symbol, c.direction),
    )
    return ranked, banned


def apply_hysteresis(
    active_slots: list[ActiveSlot],
    pending_streaks: dict[tuple[str, Direction], int],
    ranked_candidates: list[SlotCandidate],
    *,
    minutes: dict[str, dict],
    vol_24h_map: dict[str, float],
    warnings: dict[str, str],
    squeeze_syms: set[str],
    now: datetime,
) -> tuple[
    list[ActiveSlot],
    dict[tuple[str, Direction], int],
    list[ActiveSlot],
    list[tuple[ActiveSlot, ExitReason]],
    bool,
]:
    """Apply hard-ban eviction, rank>12 + 5m dwell eviction, and 2-min entry streak."""
    rank_by_key: dict[tuple[str, Direction], int] = {
        c.key: idx for idx, c in enumerate(ranked_candidates, start=1)
    }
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
            has_active_squeeze=slot.symbol in squeeze_syms,
            now=now,
        )
        if ban is not None:
            exited.append((slot, "banned"))
            continue

        rank = rank_by_key.get(slot.key)
        dwell = now - slot.entered_at
        if rank is None:
            if dwell >= MIN_DWELL:
                exited.append((slot, "ineligible"))
                continue
        elif rank > EVICT_RANK_THRESHOLD and dwell >= MIN_DWELL:
            exited.append((slot, "rank_drop"))
            continue

        # Refresh live fields while keeping slot_index and entered_at stable.
        cand = cand_by_key.get(slot.key)
        live_min = minutes.get(slot.symbol)
        cur_px = finite(live_min.get("price")) if live_min else slot.current_price
        if cand is not None:
            slot.rule_tier = cand.rule_tier
            slot.rule_sources = list(cand.rule_sources)
            slot.rule_tags = list(cand.rule_tags)
            slot.strength = cand.strength
            slot.snapshot = dict(cand.snapshot)
            slot.current_price = cand.price
        else:
            slot.current_price = cur_px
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


def slot_to_item(
    slot: ActiveSlot,
    *,
    sample_n: int,
    jev_pick_map: dict[tuple[str, Direction], dict] | None = None,
) -> SlotItem:
    pick_info = (jev_pick_map or {}).get(slot.key)
    return SlotItem(
        slot_index=slot.slot_index,
        symbol=slot.symbol,
        direction=slot.direction,
        rule_tier=slot.rule_tier,
        rule_sources=list(slot.rule_sources),
        rule_tags=list(slot.rule_tags),
        strength=round(float(slot.strength), 4),
        badge=SAMPLE_BADGE_TEXT if sample_n < SAMPLE_BADGE_MIN_N else None,
        sample_n=sample_n,
        entered_at=slot.entered_at,
        price_at_enter=slot.price_at_enter,
        current_price=slot.current_price,
        ret_since_entry=compute_ret_since_entry(
            slot.direction, slot.price_at_enter, slot.current_price
        ),
        jev_chosen=pick_info is not None,
        jev_prob=finite(pick_info.get("prob")) if pick_info else None,
        jev_tp_prob=finite(pick_info.get("tp_prob")) if pick_info else None,
    )


async def fill_slot_outcomes(db, now: datetime, limit: int = MAX_FILL_PER_TICK) -> int:
    """Fill pick_slot_events outcomes from FINAL 1m bars (LIMIT 5 per tick)."""
    await db.execute(FILL_TIMEOUT_SQL)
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


async def run_slots_db_tick(
    db,
    now: datetime,
    *,
    state: dict | None = None,
) -> dict:
    """Run one DB tick under the pick_slots lock: update 8 slots & fill outcomes."""
    await db.execute(SCAN_TIMEOUT_SQL)
    mem = state if state is not None else {}
    pending_streaks: dict[tuple[str, Direction], int] = mem.setdefault(
        "pending_streaks", {}
    )

    latest_r1 = await db.fetchrow(LATEST_R1_RUN_SQL, now - R1_MAX_AGE, now)
    r1_picks = (
        [dict(r) for r in await db.fetch(LATEST_R1_PICKS_SQL, latest_r1["id"])]
        if latest_r1 is not None
        else []
    )
    cycle_types = [dict(r) for r in await db.fetch(ACTIVE_CYCLE_TYPES_SQL)]
    active_squeezes = [dict(r) for r in await db.fetch(ACTIVE_SQUEEZE_ALL_SQL)]
    active_rockets = [
        dict(r)
        for r in await db.fetch(ACTIVE_ROCKETS_SQL, now - ROCKET_ACTIVE_WINDOW, now)
    ]
    minute_rows = await db.fetch(MINUTE_LIVE_SQL, now - MINUTE_FRESHNESS, now)
    minutes = {r["symbol"]: dict(r) for r in minute_rows}

    vol_rows = await db.fetch(VOL_24H_SQL, now - timedelta(hours=25), now)
    vol_24h_map = {r["symbol"]: float(r["vol_24h"]) for r in vol_rows}

    warn_rows = await db.fetch(FRESH_WARNINGS_SQL, now - MINUTE_FRESHNESS)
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
            rule_tags=list(_parse_json(r["rule_tags"], [])),
            strength=float(r["strength"]),
            price_at_enter=finite(r["price_at_enter"]),
            current_price=finite(
                (minutes.get(r["symbol"]) or {}).get("price") or r["price_at_enter"]
            ),
            snapshot=dict(_parse_json(r["snapshot"], {})),
        )
        for r in active_rows
    ]

    ranked, _banned = build_candidates(
        r1_picks=r1_picks,
        cycle_types=cycle_types,
        active_squeezes=active_squeezes,
        active_rockets=active_rockets,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        now=now,
    )
    squeeze_syms = {r["symbol"] for r in active_squeezes}

    next_slots, next_streaks, entered, exited, membership_changed = apply_hysteresis(
        current_slots,
        pending_streaks,
        ranked,
        minutes=minutes,
        vol_24h_map=vol_24h_map,
        warnings=warnings,
        squeeze_syms=squeeze_syms,
        now=now,
    )
    mem["pending_streaks"] = next_streaks

    for slot, reason in exited:
        if slot.event_id is not None:
            await db.execute(CLOSE_SLOT_EVENT_SQL, slot.event_id, now, reason)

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
    sample_n = int(await db.fetchval(MATURED_SLOT_COUNT_SQL) or 0)

    return {
        "updated_at": now,
        "slots": next_slots,
        "entered": len(entered),
        "exited": len(exited),
        "membership_changed": membership_changed,
        "filled_slots": filled_slots,
        "sample_n": sample_n,
    }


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

"""Read-only study of candidate rules for suppressing post-dump bounce cycles.

Does NOT modify backend/library/cycle_detector.py and NEVER writes to the DB.
All database queries run inside a read-only transaction with an explicit
statement_timeout and explicit time bounds.

Usage examples:
    # Offline verification on the canonical INIT price trajectory (no DB):
    python3 scripts/study_bounce_cycles.py --init-only

    # Read-only study on OKX public history:
    DATABASE_URL=... python3 scripts/study_bounce_cycles.py --venue okx

    # Read-only study on Binance bn history (after hourly publish & rebuild):
    DATABASE_URL=... python3 scripts/study_bounce_cycles.py --venue binance
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.features.hourly import HOUR  # noqa: E402
from backend.library.cycle_detector import DAY, detect, price  # noqa: E402

DEFAULT_STATEMENT_TIMEOUT = "30s"
DEFAULT_START_OKX = datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)
DEFAULT_START_BINANCE = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)
EVAL_WINDOW = 72 * HOUR
MAX_EXAMPLES = 10

CYCLES_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, low_at, low_price, end_at, end_reason
FROM library_cycles
WHERE direction = 'up'
  AND trigger_at >= $1
  AND trigger_at < $2
ORDER BY symbol, trigger_at, id
"""

HOURS_SQL = """
SELECT symbol, hour, high, low, close
FROM feature_hourly
WHERE symbol = ANY($1::text[])
  AND hour >= $2
  AND hour < $3
ORDER BY symbol, hour
"""


@dataclass(frozen=True)
class StudyCycle:
    id: int | None
    symbol: str
    status: str
    start_at: datetime
    start_price: float
    trigger_at: datetime
    extreme_at: datetime
    extreme_price: float
    low_at: datetime | None
    low_price: float | None
    end_at: datetime | None
    end_reason: str | None


@dataclass(frozen=True)
class RuleSpec:
    name: str
    family: str
    description: str
    suppress: Callable[[StudyCycle, StudyCycle, list[dict]], bool]


def _bar_low(row: dict) -> float | None:
    if price(row.get("low")):
        return float(row["low"])
    if price(row.get("close")):
        return float(row["close"])
    return None


def _bar_high(row: dict) -> float | None:
    if price(row.get("high")):
        return float(row["high"])
    if price(row.get("close")):
        return float(row["close"])
    return None


def last_new_low_before(
    bars: list[dict], since: datetime, before: datetime
) -> datetime | None:
    """Return the hour of the latest new running low in [since, before)."""
    running_low: float | None = None
    last_low_at: datetime | None = None
    for row in bars:
        stamp = row["hour"]
        if stamp < since:
            continue
        if stamp >= before:
            break
        low = _bar_low(row)
        if low is None:
            continue
        if running_low is None or low < running_low:
            running_low = low
            last_low_at = stamp
    return last_low_at


def _make_cooldown_rule(hours: int) -> RuleSpec:
    window = timedelta(hours=hours)

    def _suppress(prev: StudyCycle, cand: StudyCycle, bars: list[dict]) -> bool:
        if prev.end_at is None:
            return False
        return cand.trigger_at - prev.end_at <= window

    return RuleSpec(
        name=f"R1_cooldown_{hours}h",
        family="R1_cooldown",
        description=f"No new up cycle within {hours}h after prev.end_at",
        suppress=_suppress,
    )


def _make_base_first_rule(hours: int) -> RuleSpec:
    window = timedelta(hours=hours)

    def _suppress(prev: StudyCycle, cand: StudyCycle, bars: list[dict]) -> bool:
        if prev.end_reason != "round_trip" or prev.end_at is None:
            return False
        low_at = last_new_low_before(bars, prev.end_at, cand.trigger_at)
        if low_at is None:
            low_at = prev.end_at
        return cand.trigger_at - low_at < window

    return RuleSpec(
        name=f"R2_base_{hours}h",
        family="R2_base_first",
        description=(
            f"After round_trip, suppress unless no new post-end low for {hours}h"
        ),
        suppress=_suppress,
    )


def _make_below_start_rule(days: int) -> RuleSpec:
    window = timedelta(days=days)

    def _suppress(prev: StudyCycle, cand: StudyCycle, bars: list[dict]) -> bool:
        if prev.end_at is None:
            return False
        return (
            cand.start_price < prev.start_price
            and cand.trigger_at - prev.end_at <= window
        )

    return RuleSpec(
        name=f"R3_below_start_{days}d",
        family="R3_below_start",
        description=(
            f"Suppress if cand.start_price < prev.start_price within {days}d of "
            "prev.end_at"
        ),
        suppress=_suppress,
    )


def _make_composite_rule(base_hours: int, below_days: int) -> RuleSpec:
    base_window = timedelta(hours=base_hours)
    below_window = timedelta(days=below_days)

    def _suppress(prev: StudyCycle, cand: StudyCycle, bars: list[dict]) -> bool:
        if prev.end_reason != "round_trip" or prev.end_at is None:
            return False
        if (
            cand.start_price <= prev.start_price
            and cand.trigger_at - prev.end_at <= below_window
        ):
            return True
        low_at = last_new_low_before(bars, prev.end_at, cand.trigger_at)
        if low_at is None:
            low_at = prev.end_at
        return cand.trigger_at - low_at < base_window

    return RuleSpec(
        name=f"R4_rt_base{base_hours}h_or_below{below_days}d",
        family="R4_composite",
        description=(
            f"After round_trip, suppress if cand.start_price <= prev.start_price "
            f"within {below_days}d OR no {base_hours}h base without a new low"
        ),
        suppress=_suppress,
    )


CANDIDATE_RULES: tuple[RuleSpec, ...] = (
    _make_cooldown_rule(24),
    _make_cooldown_rule(48),
    _make_cooldown_rule(72),
    _make_base_first_rule(24),
    _make_base_first_rule(48),
    _make_base_first_rule(72),
    _make_below_start_rule(3),
    _make_below_start_rule(7),
    _make_below_start_rule(14),
    _make_composite_rule(24, 7),
    _make_composite_rule(48, 7),
)


def evaluate_removed_outcome(
    prev: StudyCycle,
    cand: StudyCycle,
    bars: list[dict],
    *,
    data_end: datetime | None = None,
) -> dict:
    """Evaluate 72h post-trigger price behavior of a suppressed cycle."""
    window_end = cand.trigger_at + EVAL_WINDOW
    after_bars = [row for row in bars if cand.trigger_at < row["hour"] <= window_end]
    inclusive_bars = [
        row for row in bars if cand.trigger_at <= row["hour"] <= window_end
    ]
    lows = [val for row in after_bars if (val := _bar_low(row)) is not None]
    highs = [val for row in inclusive_bars if (val := _bar_high(row)) is not None]

    min_low_72h = min(lows) if lows else None
    max_high_72h = max(highs) if highs else None
    last_bar_at = bars[-1]["hour"] if bars else None
    has_full_72h = (data_end is not None and window_end <= data_end) or (
        last_bar_at is not None and last_bar_at >= window_end
    )

    kept_falling_72h = min_low_72h is not None and min_low_72h < cand.start_price
    broke_prev_top_72h = max_high_72h is not None and max_high_72h > prev.extreme_price
    cand_beat_prev_top = cand.extreme_price > prev.extreme_price

    return {
        "has_full_72h": has_full_72h,
        "min_low_72h": min_low_72h,
        "max_high_72h": max_high_72h,
        "kept_falling_72h": kept_falling_72h,
        "broke_prev_top_72h": broke_prev_top_72h,
        "cand_beat_prev_top": cand_beat_prev_top,
    }


def evaluate_rule(
    rule: RuleSpec,
    cycles_by_symbol: dict[str, list[StudyCycle]],
    bars_by_symbol: dict[str, list[dict]],
    *,
    data_end: datetime | None = None,
    max_examples: int = MAX_EXAMPLES,
) -> dict:
    total_cycles = sum(len(items) for items in cycles_by_symbol.values())
    removed_records: list[dict] = []
    kept_count = 0

    for symbol in sorted(cycles_by_symbol):
        bars = bars_by_symbol.get(symbol, [])
        last_kept: StudyCycle | None = None
        for cand in cycles_by_symbol[symbol]:
            if last_kept is not None and rule.suppress(last_kept, cand, bars):
                outcome = evaluate_removed_outcome(
                    last_kept, cand, bars, data_end=data_end
                )
                removed_records.append(
                    {
                        "symbol": symbol,
                        "prev_id": last_kept.id,
                        "prev_start_at": last_kept.start_at.isoformat(),
                        "prev_start_price": round(last_kept.start_price, 6),
                        "prev_top_at": last_kept.extreme_at.isoformat(),
                        "prev_top_price": round(last_kept.extreme_price, 6),
                        "prev_end_at": (
                            last_kept.end_at.isoformat()
                            if last_kept.end_at is not None
                            else None
                        ),
                        "prev_end_reason": last_kept.end_reason,
                        "removed_id": cand.id,
                        "removed_start_at": cand.start_at.isoformat(),
                        "removed_start_price": round(cand.start_price, 6),
                        "removed_trigger_at": cand.trigger_at.isoformat(),
                        "removed_top_at": cand.extreme_at.isoformat(),
                        "removed_top_price": round(cand.extreme_price, 6),
                        "removed_end_at": (
                            cand.end_at.isoformat() if cand.end_at is not None else None
                        ),
                        "removed_end_reason": cand.end_reason,
                        "gap_hours": round(
                            (cand.trigger_at - last_kept.end_at) / HOUR, 1
                        )
                        if last_kept.end_at is not None
                        else None,
                        **outcome,
                    }
                )
            else:
                kept_count += 1
                last_kept = cand

    removed = len(removed_records)
    full_72h = [rec for rec in removed_records if rec["has_full_72h"]]
    kept_falling = sum(1 for rec in full_72h if rec["kept_falling_72h"])
    broke_top_72h = sum(1 for rec in full_72h if rec["broke_prev_top_72h"])
    broke_top_any = sum(1 for rec in removed_records if rec["cand_beat_prev_top"])
    both_flags = sum(
        1 for rec in full_72h if rec["kept_falling_72h"] and rec["broke_prev_top_72h"]
    )
    neither_flags = sum(
        1
        for rec in full_72h
        if not rec["kept_falling_72h"] and not rec["broke_prev_top_72h"]
    )

    # Pick up to max_examples distinct coins first (deterministic chronological order),
    # then fill remaining slots if fewer than max_examples unique coins were removed.
    examples: list[dict] = []
    seen_coins: set[str] = set()
    ordered = sorted(
        removed_records, key=lambda rec: (rec["removed_trigger_at"], rec["symbol"])
    )
    for rec in ordered:
        if rec["symbol"] not in seen_coins:
            examples.append(rec)
            seen_coins.add(rec["symbol"])
            if len(examples) >= max_examples:
                break
    if len(examples) < max_examples:
        for rec in ordered:
            if rec not in examples:
                examples.append(rec)
                if len(examples) >= max_examples:
                    break

    denom = len(full_72h)
    return {
        "rule": rule.name,
        "family": rule.family,
        "description": rule.description,
        "total_cycles": total_cycles,
        "kept_cycles": kept_count,
        "removed": removed,
        "removed_pct": round(100.0 * removed / total_cycles, 2)
        if total_cycles
        else 0.0,
        "evaluated_72h": denom,
        "incomplete_72h": removed - denom,
        "kept_falling_72h": kept_falling,
        "kept_falling_72h_pct": round(100.0 * kept_falling / denom, 1)
        if denom
        else None,
        "broke_prev_top_72h": broke_top_72h,
        "broke_prev_top_72h_pct": round(100.0 * broke_top_72h / denom, 1)
        if denom
        else None,
        "broke_prev_top_any": broke_top_any,
        "broke_prev_top_any_pct": round(100.0 * broke_top_any / removed, 1)
        if removed
        else None,
        "both_falling_and_new_high_72h": both_flags,
        "neither_72h": neither_flags,
        "examples": examples,
    }


def build_init_hourly_series() -> list[dict]:
    """Canonical INIT-USDT-SWAP hourly series from the 12-22 task brief.

    Beijing time (UTC+8) landmarks translated to UTC:
      - 12-17 00:00..12-18 07:00 UTC: quiet ~0.180 baseline
      - 12-18 08:00 UTC (12-18 16:00 BJT): low 0.177 (cycle 1 start)
      - 12-19 16:00 UTC (12-20 00:00 BJT): top 0.364 (cycle 1 extreme)
      - 12-19 17:00..12-21 09:00 UTC: range 0.31-0.35
      - 12-21 10:00..12-21 17:00 UTC (12-21 evening..12-22 01:00 BJT): dump to 0.16011
      - 12-21 21:00 UTC (12-22 05:00 BJT): bounce top 0.24958
      - 12-22 04:00 UTC (12-22 12:00 BJT): round_trip 0.150
      - 12-22 06:00 UTC (12-22 14:00 BJT): dump low 0.108
      - 12-22 07:00..12-25 06:00 UTC: post-dump tail ~0.110-0.125 (full 72h window)
    """
    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc)
    bars: list[dict] = []

    def add(
        dt: datetime,
        close: float,
        *,
        high: float | None = None,
        low: float | None = None,
    ):
        bars.append(
            {
                "symbol": "INIT-USDT-SWAP",
                "hour": dt,
                "close": close,
                "high": close if high is None else high,
                "low": close if low is None else low,
            }
        )

    # 32h quiet baseline before 12-18 08:00 UTC
    for i in range(32):
        add(t0 + i * HOUR, 0.182, high=0.185, low=0.179)

    # 12-18 08:00 UTC start low 0.177 -> steady rise to 12-19 16:00 UTC top 0.364
    rise_start = datetime(2026, 12, 18, 8, 0, tzinfo=timezone.utc)
    rise_path = [
        (0, 0.180, 0.184, 0.177),  # 12-18 08:00 UTC (start_at, low=0.177)
        (1, 0.186, 0.189, 0.180),
        (2, 0.194, 0.198, 0.185),
        (3, 0.205, 0.209, 0.193),
        (4, 0.218, 0.224, 0.204),  # >= 1.2 * 0.177 = 0.2124 -> Cycle 1 triggers
        (5, 0.232, 0.238, 0.216),
        (6, 0.245, 0.251, 0.230),
        (7, 0.258, 0.265, 0.242),
        (8, 0.270, 0.276, 0.255),
        (9, 0.268, 0.274, 0.262),
        (10, 0.278, 0.284, 0.266),
        (11, 0.289, 0.295, 0.276),
        (12, 0.295, 0.301, 0.287),
        (13, 0.302, 0.308, 0.293),
        (14, 0.298, 0.305, 0.294),
        (15, 0.306, 0.312, 0.296),
        (16, 0.315, 0.321, 0.304),
        (17, 0.318, 0.324, 0.311),
        (18, 0.322, 0.329, 0.315),
        (19, 0.326, 0.333, 0.319),
        (20, 0.330, 0.336, 0.323),
        (21, 0.325, 0.332, 0.320),
        (22, 0.334, 0.340, 0.324),
        (23, 0.339, 0.345, 0.331),
        (24, 0.344, 0.350, 0.336),
        (25, 0.340, 0.347, 0.335),
        (26, 0.346, 0.352, 0.338),
        (27, 0.349, 0.355, 0.342),
        (28, 0.352, 0.358, 0.345),
        (29, 0.348, 0.354, 0.343),
        (30, 0.355, 0.360, 0.347),
        (31, 0.358, 0.362, 0.352),
        (32, 0.356, 0.364, 0.351),  # 12-19 16:00 UTC (12-20 00:00 BJT): top 0.364
    ]
    for offset, close, high, low in rise_path:
        add(rise_start + offset * HOUR, close, high=high, low=low)

    # Range 0.31-0.35 from 12-19 17:00 UTC through 12-21 09:00 UTC (41 hours)
    range_start = datetime(2026, 12, 19, 17, 0, tzinfo=timezone.utc)
    for i in range(41):
        c = 0.330 + 0.015 * ((i % 4) - 1.5) / 1.5
        add(
            range_start + i * HOUR,
            round(c, 4),
            high=round(c + 0.008, 4),
            low=round(c - 0.008, 4),
        )

    # Dump on 12-21 evening BJT (12-21 10:00..17:00 UTC), bounce to 0.24958 (21:00 UTC),
    # round_trip at 12-22 04:00 UTC, low 0.108 at 12-22 06:00 UTC.
    dump_start = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)
    dump_path = [
        (0, 0.305, 0.322, 0.298),  # 12-21 10:00 UTC
        (1, 0.288, 0.306, 0.282),  # 12-21 11:00 UTC
        (2, 0.268, 0.290, 0.262),  # 12-21 12:00 UTC
        (3, 0.248, 0.270, 0.242),  # 12-21 13:00 UTC
        (4, 0.228, 0.250, 0.220),  # 12-21 14:00 UTC
        (5, 0.205, 0.230, 0.198),  # 12-21 15:00 UTC
        (6, 0.184, 0.207, 0.179),  # 12-21 16:00 UTC
        (
            7,
            0.168,
            0.186,
            0.16011,
        ),  # 12-21 17:00 UTC (12-22 01:00 BJT): RT end + low 0.16011
        (8, 0.178, 0.185, 0.166),  # 12-21 18:00 UTC
        (
            9,
            0.196,
            0.202,
            0.176,
        ),  # 12-21 19:00 UTC: >= 1.2 * 0.16011 -> bounce triggers
        (10, 0.222, 0.231, 0.195),  # 12-21 20:00 UTC
        (
            11,
            0.240,
            0.24958,
            0.220,
        ),  # 12-21 21:00 UTC (12-22 05:00 BJT): bounce top 0.24958
        (12, 0.224, 0.242, 0.218),  # 12-21 22:00 UTC
        (13, 0.210, 0.226, 0.204),  # 12-21 23:00 UTC
        (14, 0.195, 0.212, 0.190),  # 12-22 00:00 UTC
        (15, 0.182, 0.197, 0.178),  # 12-22 01:00 UTC
        (16, 0.173, 0.184, 0.169),  # 12-22 02:00 UTC
        (17, 0.164, 0.175, 0.161),  # 12-22 03:00 UTC
        (18, 0.150, 0.165, 0.146),  # 12-22 04:00 UTC (12-22 12:00 BJT): bounce RT end
        (19, 0.130, 0.151, 0.125),  # 12-22 05:00 UTC
        (20, 0.114, 0.132, 0.108),  # 12-22 06:00 UTC (12-22 14:00 BJT): dump low 0.108
    ]
    for offset, close, high, low in dump_path:
        add(dump_start + offset * HOUR, close, high=high, low=low)

    # 72h post-dump tail (12-22 07:00..12-25 06:00 UTC)
    tail_start = datetime(2026, 12, 22, 7, 0, tzinfo=timezone.utc)
    for i in range(72):
        c = 0.116 + 0.004 * ((i % 3) - 1)
        add(
            tail_start + i * HOUR,
            round(c, 4),
            high=round(c + 0.003, 4),
            low=round(c - 0.003, 4),
        )

    return bars


def run_init_case(rules: tuple[RuleSpec, ...] = CANDIDATE_RULES) -> dict:
    """Run the unmodified detector and every candidate rule on the INIT series."""
    bars = build_init_hourly_series()
    detected = list(detect("INIT-USDT-SWAP", bars))
    study_cycles = [
        StudyCycle(
            id=idx,
            symbol=c.symbol,
            status=c.status,
            start_at=c.start_at,
            start_price=c.start_price,
            trigger_at=c.trigger_at,
            extreme_at=c.extreme_at,
            extreme_price=c.extreme_price,
            low_at=c.low_at,
            low_price=c.low_price,
            end_at=c.end_at,
            end_reason=c.end_reason,
        )
        for idx, c in enumerate(detected, start=1)
    ]
    cycles_by_symbol = {"INIT-USDT-SWAP": study_cycles}
    bars_by_symbol = {"INIT-USDT-SWAP": bars}
    verdicts = []
    for rule in rules:
        res = evaluate_rule(
            rule, cycles_by_symbol, bars_by_symbol, data_end=bars[-1]["hour"]
        )
        verdicts.append(
            {
                "rule": rule.name,
                "kept_cycles": res["kept_cycles"],
                "removed": res["removed"],
                "bounce_removed": res["removed"] == 1 and res["kept_cycles"] == 1,
                "kept_falling_72h": res["kept_falling_72h"],
                "broke_prev_top_72h": res["broke_prev_top_72h"],
            }
        )
    return {
        "detected_cycles": [
            {
                "id": c.id,
                "status": c.status,
                "start_at": c.start_at.isoformat(),
                "start_price": round(c.start_price, 6),
                "trigger_at": c.trigger_at.isoformat(),
                "extreme_at": c.extreme_at.isoformat(),
                "extreme_price": round(c.extreme_price, 6),
                "low_at": c.low_at.isoformat() if c.low_at else None,
                "low_price": round(c.low_price, 6) if c.low_price is not None else None,
                "end_at": c.end_at.isoformat() if c.end_at else None,
                "end_reason": c.end_reason,
            }
            for c in study_cycles
        ],
        "rule_verdicts": verdicts,
    }


async def load_from_db(
    db,
    *,
    start: datetime,
    end: datetime,
    statement_timeout: str = DEFAULT_STATEMENT_TIMEOUT,
) -> tuple[dict[str, list[StudyCycle]], dict[str, list[dict]], datetime]:
    """Read cycles and bounded hourly bars in a single read-only transaction."""
    async with db.transaction(readonly=True):
        await db.execute(f"SET LOCAL statement_timeout = '{statement_timeout}'")
        cycle_rows = await db.fetch(CYCLES_SQL, start, end)
        cycles_by_symbol: dict[str, list[StudyCycle]] = defaultdict(list)
        symbols: set[str] = set()
        min_hour: datetime | None = None
        max_hour: datetime | None = None
        for row in cycle_rows:
            item = StudyCycle(
                id=row["id"],
                symbol=row["symbol"],
                status=row["status"],
                start_at=row["start_at"],
                start_price=float(row["start_price"]),
                trigger_at=row["trigger_at"],
                extreme_at=row["extreme_at"],
                extreme_price=float(row["extreme_price"]),
                low_at=row["low_at"],
                low_price=float(row["low_price"])
                if row["low_price"] is not None
                else None,
                end_at=row["end_at"],
                end_reason=row["end_reason"],
            )
            cycles_by_symbol[item.symbol].append(item)
            symbols.add(item.symbol)
            lo = item.start_at - DAY
            hi = (item.end_at or item.trigger_at) + EVAL_WINDOW + HOUR
            min_hour = lo if min_hour is None else min(min_hour, lo)
            max_hour = hi if max_hour is None else max(max_hour, hi)

        bars_by_symbol: dict[str, list[dict]] = defaultdict(list)
        if symbols and min_hour is not None and max_hour is not None:
            bar_end = min(end + EVAL_WINDOW + HOUR, max_hour)
            hour_rows = await db.fetch(HOURS_SQL, sorted(symbols), min_hour, bar_end)
            for row in hour_rows:
                bars_by_symbol[row["symbol"]].append(dict(row))
        latest_hour = (
            await db.fetchval(
                "SELECT max(hour) FROM feature_hourly WHERE hour >= $1 AND hour <= $2",
                start,
                end + EVAL_WINDOW + HOUR,
            )
            or end
        )
    return dict(cycles_by_symbol), dict(bars_by_symbol), latest_hour


def format_markdown_report(
    *,
    venue: str,
    start: datetime | None,
    end: datetime | None,
    results: list[dict],
    init_summary: dict,
) -> str:
    lines: list[str] = []
    if results:
        total = results[0]["total_cycles"]
        start_label = start.isoformat() if start else "n/a"
        end_label = end.isoformat() if end else "n/a"
        lines.append(
            f"# Bounce Cycle Study ({venue}, {total} up-cycles, "
            f"{start_label} .. {end_label})"
        )
        lines.append("")
        lines.append(
            "| Rule | Removed | % of total | Eval 72h | Kept falling < start (72h) | "
            "Broke prev top (72h) | Cand top > prev top (any) |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        for r in results:
            fall_str = (
                f"{r['kept_falling_72h']}/{r['evaluated_72h']} "
                f"({r['kept_falling_72h_pct']}%)"
                if r["evaluated_72h"]
                else "0/0"
            )
            top72_str = (
                f"{r['broke_prev_top_72h']}/{r['evaluated_72h']} "
                f"({r['broke_prev_top_72h_pct']}%)"
                if r["evaluated_72h"]
                else "0/0"
            )
            top_any_str = (
                f"{r['broke_prev_top_any']}/{r['removed']} "
                f"({r['broke_prev_top_any_pct']}%)"
                if r["removed"]
                else "0/0"
            )
            lines.append(
                f"| `{r['rule']}` | {r['removed']} | {r['removed_pct']}% | "
                f"{r['evaluated_72h']} | {fall_str} | {top72_str} | {top_any_str} |"
            )

        for r in results:
            lines.append("")
            lines.append(
                f"## Examples removed by `{r['rule']}` ({len(r['examples'])} shown)"
            )
            if not r["examples"]:
                lines.append("_None._")
                continue
            lines.append(
                "| Symbol | Prev start -> top -> end (reason) | "
                "Removed start -> top (gap) | 72h min low | 72h max high | Outcome |"
            )
            lines.append("|---|---|---|---|---|---|")
            for ex in r["examples"]:
                prev_s = (
                    f"{ex['prev_start_at'][:16]} {ex['prev_start_price']} -> "
                    f"{ex['prev_top_price']} -> "
                    f"{(ex['prev_end_at'] or '')[:16]} ({ex['prev_end_reason']})"
                )
                rem_s = (
                    f"{ex['removed_start_at'][:16]} {ex['removed_start_price']} -> "
                    f"{ex['removed_top_price']} (+{ex['gap_hours']}h)"
                )
                flags = []
                if ex["kept_falling_72h"]:
                    flags.append("fell<start")
                if ex["broke_prev_top_72h"]:
                    flags.append("broke_prev_top_72h")
                if ex["cand_beat_prev_top"] and not ex["broke_prev_top_72h"]:
                    flags.append("beat_prev_top_later")
                if not ex["has_full_72h"]:
                    flags.append("incomplete_72h")
                lines.append(
                    f"| {ex['symbol']} | {prev_s} | {rem_s} | "
                    f"{ex['min_low_72h']} | {ex['max_high_72h']} | "
                    f"{', '.join(flags) or 'flat'} |"
                )

    lines.append("")
    lines.append("## INIT Canonical Case (unmodified detector -> candidate rules)")
    lines.append("")
    lines.append("Detected cycles (current detector):")
    for c in init_summary["detected_cycles"]:
        lines.append(
            f"- #{c['id']} ({c['status']}, {c['end_reason']}): "
            f"start {c['start_at'][:16]} @ {c['start_price']} -> "
            f"trigger {c['trigger_at'][:16]} -> "
            f"top {c['extreme_at'][:16]} @ {c['extreme_price']} -> "
            f"end {(c['end_at'] or '')[:16]} (low {c['low_price']})"
        )
    lines.append("")
    lines.append("| Rule | Kept | Removed | Bounce removed? |")
    lines.append("|---|---:|---:|---|")
    for v in init_summary["rule_verdicts"]:
        lines.append(
            f"| `{v['rule']}` | {v['kept_cycles']} | {v['removed']} | "
            f"{'YES' if v['bounce_removed'] else 'NO'} |"
        )
    return "\n".join(lines)


def _parse_iso_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--venue",
        choices=("okx", "binance"),
        default="okx",
        help="target venue schema (okx=public, binance=bn)",
    )
    parser.add_argument(
        "--start",
        default=None,
        help="UTC ISO start bound for library_cycles.trigger_at",
    )
    parser.add_argument(
        "--end",
        default=None,
        help="UTC ISO end bound (exclusive) for library_cycles.trigger_at",
    )
    parser.add_argument(
        "--statement-timeout",
        default=DEFAULT_STATEMENT_TIMEOUT,
        help="PostgreSQL statement_timeout inside the read-only tx",
    )
    parser.add_argument(
        "--init-only",
        action="store_true",
        help="run only the offline canonical INIT trace without DB connection",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="emit JSON instead of Markdown tables",
    )
    return parser.parse_args(argv)


async def run_study(args) -> dict:
    init_summary = run_init_case()
    if args.init_only:
        return {
            "venue": args.venue,
            "mode": "init-only",
            "results": [],
            "init": init_summary,
        }

    import asyncpg

    now = datetime.now(timezone.utc)
    start = (
        _parse_iso_utc(args.start)
        if args.start
        else (DEFAULT_START_BINANCE if args.venue == "binance" else DEFAULT_START_OKX)
    )
    end = _parse_iso_utc(args.end) if args.end else now
    server_settings = {"application_name": f"study_bounce_cycles_{args.venue}"}
    if args.venue == "binance":
        server_settings["search_path"] = "bn,public"

    db = await asyncpg.connect(
        os.environ["DATABASE_URL"], server_settings=server_settings
    )
    try:
        cycles_by_symbol, bars_by_symbol, data_end = await load_from_db(
            db,
            start=start,
            end=end,
            statement_timeout=args.statement_timeout,
        )
    finally:
        await db.close()

    results = [
        evaluate_rule(rule, cycles_by_symbol, bars_by_symbol, data_end=data_end)
        for rule in CANDIDATE_RULES
    ]
    return {
        "venue": args.venue,
        "mode": "db-readonly",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "data_end": data_end.isoformat(),
        "results": results,
        "init": init_summary,
    }


def main(argv=None) -> int:
    args = parse_args(argv)
    payload = asyncio.run(run_study(args))
    if args.as_json:
        print(json.dumps(payload, indent=2, ensure_ascii=False))
    else:
        start = _parse_iso_utc(payload["start"]) if payload.get("start") else None
        end = _parse_iso_utc(payload["end"]) if payload.get("end") else None
        print(
            format_markdown_report(
                venue=payload["venue"],
                start=start,
                end=end,
                results=payload["results"],
                init_summary=payload["init"],
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

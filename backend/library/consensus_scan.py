"""Hourly check of the current consensus conditions against one scored hour.

``hits_at`` is pure. The database part loads the current run, seeds the 24
hours before the first live scan, and stores each (hour, symbol, condition)
hit with its streak and episode flag. Episodes follow
``consensus.episode_starts``: a hit exactly 24h after the last start is new.
"""

import json
import logging
from dataclasses import dataclass
from datetime import timedelta
from time import monotonic

import numpy as np
import pandas as pd

from backend.library.consensus import clause_columns, condition_mask

log = logging.getLogger(__name__)

SEED_HOURS = 24
EPISODE_WINDOW = timedelta(hours=23)
HOUR = timedelta(hours=1)

# Not imported from consensus_service: that module imports the live job.
CURRENT_SQL = (
    "SELECT id FROM consensus_runs WHERE is_current ORDER BY created_at DESC LIMIT 1"
)
CONDITIONS_SQL = (
    "SELECT id, side, clauses, enabled FROM consensus_conditions "
    "WHERE run_id = $1 ORDER BY ordinal"
)
SCANNED_SQL = "SELECT 1 FROM consensus_scans WHERE run_id = $1 LIMIT 1"
PRIOR_SQL = """
SELECT condition_id, symbol,
       max(streak_hours) FILTER (WHERE hour = $2::timestamptz - interval '1 hour')
           AS previous,
       coalesce(bool_or(episode_start), false) AS started
FROM consensus_signals
WHERE run_id = $1 AND hour >= $2::timestamptz - interval '23 hours'
  AND hour < $2::timestamptz
GROUP BY condition_id, symbol
"""
UPSERT_SIGNALS_SQL = """
INSERT INTO consensus_signals (
    hour, symbol, condition_id, run_id, side, enabled, actual,
    episode_start, streak_hours, backfill)
SELECT u.hour, u.symbol, u.condition_id, $1::uuid, u.side, u.enabled,
       u.actual::jsonb, u.episode_start, u.streak_hours, $2::bool
FROM unnest(
    $3::timestamptz[], $4::text[], $5::uuid[], $6::text[], $7::bool[],
    $8::text[], $9::bool[], $10::int[]
) AS u(hour, symbol, condition_id, side, enabled, actual, episode_start,
       streak_hours)
ON CONFLICT (condition_id, symbol, hour) DO UPDATE SET
    run_id = EXCLUDED.run_id, side = EXCLUDED.side,
    enabled = EXCLUDED.enabled, actual = EXCLUDED.actual,
    episode_start = EXCLUDED.episode_start,
    streak_hours = EXCLUDED.streak_hours, backfill = EXCLUDED.backfill
"""
UPSERT_SCAN_SQL = """
INSERT INTO consensus_scans (hour, run_id, conditions, hits, backfill)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (run_id, hour) DO UPDATE SET
    scanned_at = now(), conditions = EXCLUDED.conditions,
    hits = EXCLUDED.hits, backfill = EXCLUDED.backfill
"""


@dataclass
class ScanPlan:
    run_id: object
    conditions: list
    seed: bool


def _decode(value):
    return json.loads(value) if isinstance(value, str) else value


def _float(value):
    number = float(value)
    return number if np.isfinite(number) else None


def hits_at(hour_frame, conditions):
    """Hits among eligible rows of one hour. ``already_moving`` rows stay.

    ``conditions`` carry ``id``, ``side``, and ``clauses``. ``actual`` maps
    each clause feature to the hour's value as a Python float.
    """
    if hour_frame is None or len(hour_frame) == 0:
        return []
    eligible = hour_frame["eligible"].to_numpy(dtype=bool)
    symbols = hour_frame.index.get_level_values("symbol")
    ranks = clause_columns(
        hour_frame, (clause for row in conditions for clause in row["clauses"])
    )
    found = []
    for condition in conditions:
        clauses = condition["clauses"]
        mask = condition_mask(hour_frame, clauses, ranks) & eligible
        for position in np.flatnonzero(mask):
            actual = {}
            for clause in clauses:
                name = clause["feature"]
                column = ranks[name] if name in ranks else hour_frame[name]
                actual[name] = _float(column.iloc[position])
            found.append(
                {
                    "symbol": str(symbols[position]),
                    "condition_id": condition["id"],
                    "side": condition["side"],
                    "actual": actual,
                }
            )
    return found


def annotate(hits, previous, started):
    """Add ``streak_hours`` and ``episode_start`` to each hit.

    ``previous`` maps (condition_id, symbol) to the streak stored one hour
    earlier. ``started`` holds the keys with an episode start in
    ``[hour-23h, hour-1h]``.
    """
    items = []
    for hit in hits:
        key = (hit["condition_id"], hit["symbol"])
        before = previous.get(key)
        items.append(
            {
                **hit,
                "streak_hours": 1 if before is None else before + 1,
                "episode_start": key not in started,
            }
        )
    return items


def seed_hours(hour):
    """T-24h through T-1h, oldest first."""
    return [hour - timedelta(hours=back) for back in range(SEED_HOURS, 0, -1)]


def _rate(count, total):
    return None if total == 0 else count / total


def live_rates(rows):
    """Live rates for new episodes with resolved outcomes."""
    episodes = [row for row in rows if row["episode_start"] and not row["backfill"]]
    used = [row for row in episodes if row["outcome_at"] is not None]
    trades = [
        row
        for row in episodes
        if row.get("trade_at") is not None and row.get("trade_kind") is not None
    ]
    total = len(used)
    up = sum(1 for row in used if row["up20"])
    down = sum(1 for row in used if row["down20"])
    count = len(trades)
    return {
        "n": count,
        "outcome_n": total,
        "up20": _rate(up, total),
        "down20": _rate(down, total),
        "tp_rate": _rate(sum(row["trade_kind"] == "tp" for row in trades), count),
        "sl_rate": _rate(sum(row["trade_kind"] == "sl" for row in trades), count),
        "ev": sum(row["trade_ret"] for row in trades) / count if count else None,
    }


async def prepare(db):
    """The current run's conditions, or None when there is nothing to scan."""
    run = await db.fetchrow(CURRENT_SQL)
    if run is None:
        return None
    rows = await db.fetch(CONDITIONS_SQL, run["id"])
    if not rows:
        return None
    conditions = []
    for row in rows:
        conditions.append(
            {
                "id": row["id"],
                "side": row["side"],
                "enabled": bool(row["enabled"]),
                "clauses": _decode(row["clauses"]) or [],
            }
        )
    seen = await db.fetchval(SCANNED_SQL, run["id"])
    return ScanPlan(run["id"], conditions, seen is None)


def _hour_slice(frame, hour):
    if frame.empty:
        return frame
    stamps = frame.index.get_level_values("hour")
    return frame.loc[stamps == pd.Timestamp(hour)]


async def _prior(db, run_id, hour):
    rows = await db.fetch(PRIOR_SQL, run_id, hour)
    previous, started = {}, set()
    for row in rows:
        key = (row["condition_id"], row["symbol"])
        if row["previous"] is not None:
            previous[key] = int(row["previous"])
        if row["started"]:
            started.add(key)
    return previous, started


async def _store(db, plan, hour, items, backfill):
    enabled = {item["id"]: item["enabled"] for item in plan.conditions}
    if items:
        await db.execute(
            UPSERT_SIGNALS_SQL,
            plan.run_id,
            backfill,
            [hour] * len(items),
            [item["symbol"] for item in items],
            [item["condition_id"] for item in items],
            [item["side"] for item in items],
            [enabled[item["condition_id"]] for item in items],
            [json.dumps(item["actual"], allow_nan=False) for item in items],
            [item["episode_start"] for item in items],
            [item["streak_hours"] for item in items],
        )
    await db.execute(
        UPSERT_SCAN_SQL, hour, plan.run_id, len(plan.conditions), len(items), backfill
    )


async def scan_hour(db, plan, frame, hour, *, backfill=False):
    """Store the hits of one hour. Re-scanning replaces rows, keeps outcomes."""
    hits = hits_at(_hour_slice(frame, hour), plan.conditions)
    previous, started = await _prior(db, plan.run_id, hour)
    items = annotate(hits, previous, started)
    await _store(db, plan, hour, items, backfill)
    return items


async def scan(db, plan, frame, hour):
    """Seed when needed, then scan ``hour``. Returns a summary dict."""
    began = monotonic()
    seeded = plan.seed
    if seeded:
        for earlier in seed_hours(hour):
            await scan_hour(db, plan, frame, earlier, backfill=True)
    items = await scan_hour(db, plan, frame, hour)
    new = sum(1 for item in items if item["episode_start"])
    seconds = monotonic() - began
    log.info(
        "consensus_scan hour=%s run=%s conditions=%d hits=%d new=%d seeded=%s "
        "duration_seconds=%.2f",
        hour.isoformat(),
        plan.run_id,
        len(plan.conditions),
        len(items),
        new,
        str(seeded).lower(),
        seconds,
    )
    return {"hits": len(items), "new": new, "seeded": seeded}

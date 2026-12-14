"""Score the last complete hour and fill outcomes whose window has closed.

T is the hour before the one that contains now. At 13:30, T is 12:00. With
no active model the job logs ``opportunity_score skipped=no_model``; it
still scans consensus conditions when the current run has some, and returns
early only when it has none. Re-scoring the same hour replaces scores and leaves a
filled outcome in place.
"""

import json
import logging
from asyncio import to_thread
from datetime import datetime, timedelta, timezone
from time import monotonic

import numpy as np
import pandas as pd

from backend.features.hourly import floor_hour
from backend.library import bracket, consensus_scan
from backend.opportunities.backtest import predictions_at
from backend.opportunities.features import HISTORY, HOURLY_COLUMNS, build
from backend.opportunities.labels import OUTCOME_LAG, compute_labels
from backend.storage.collection_modes import QUERY as MODES_QUERY

log = logging.getLogger(__name__)

OPPORTUNITY_SCORE_LOCK = 420216
LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '2s'"
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '30s'"

_COLUMN_LIST = ", ".join(HOURLY_COLUMNS)
HOURLY_SQL = (
    f"SELECT {_COLUMN_LIST} FROM feature_hourly "
    "WHERE hour >= $1 AND hour < $2 ORDER BY hour, symbol"
)
MODELS_SQL = (
    "SELECT version, kind, label, features, weights, intercept, mean, sd "
    "FROM opportunity_models WHERE active ORDER BY kind, version"
)
PENDING_SQL = (
    "SELECT DISTINCT hour, symbol FROM opportunity_predictions "
    "WHERE outcome_at IS NULL AND hour + interval '25 hours' <= $1"
)
PENDING_SIGNALS_SQL = (
    "SELECT DISTINCT hour, symbol FROM consensus_signals "
    "WHERE outcome_at IS NULL AND hour + interval '25 hours' <= $1"
)
PENDING_TRADES_SQL = """
SELECT DISTINCT hour, symbol, side FROM consensus_signals
WHERE trade_at IS NULL AND episode_start AND hour <= $1
"""
TRADE_PRICES_SQL = """
SELECT DISTINCT f.hour, f.symbol, f.close, f.high, f.low
FROM unnest($1::timestamptz[], $2::text[]) AS v(hour, symbol)
JOIN feature_hourly f ON f.symbol = v.symbol
    AND f.hour BETWEEN v.hour AND v.hour + $3::interval
"""
TRADE_UPDATE_SQL = """
UPDATE consensus_signals AS s
SET trade_kind = v.kind, trade_ret = v.ret, trade_at = now()
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::float8[])
    AS v(hour, symbol, side, kind, ret)
WHERE s.hour = v.hour AND s.symbol = v.symbol AND s.side = v.side
    AND s.episode_start AND s.trade_at IS NULL
"""
SIGNAL_OUTCOME_SQL = (
    "UPDATE consensus_signals AS s SET "
    "max_up = v.max_up, max_down = v.max_down, up20 = v.up20, "
    "down20 = v.down20, outcome_at = now() "
    "FROM unnest("
    "$1::timestamptz[], $2::text[], $3::float8[], $4::float8[], "
    "$5::bool[], $6::bool[]"
    ") AS v(hour, symbol, max_up, max_down, up20, down20) "
    "WHERE s.hour = v.hour AND s.symbol = v.symbol AND s.outcome_at IS NULL"
)
INSERT_SQL = (
    "INSERT INTO opportunity_predictions ("
    "hour, symbol, model_version, kind, score, rank, eligible, "
    "already_moving, contributions) "
    "SELECT u.hour, u.symbol, u.model_version, u.kind, u.score, u.rank, "
    "u.eligible, u.already_moving, u.contributions::jsonb "
    "FROM unnest("
    "$1::timestamptz[], $2::text[], $3::text[], $4::text[], "
    "$5::float8[], $6::int[], $7::bool[], $8::bool[], $9::text[]"
    ") AS u(hour, symbol, model_version, kind, score, rank, eligible, "
    "already_moving, contributions) "
    "ON CONFLICT (hour, symbol, model_version) DO UPDATE SET "
    "kind = EXCLUDED.kind, score = EXCLUDED.score, rank = EXCLUDED.rank, "
    "eligible = EXCLUDED.eligible, already_moving = EXCLUDED.already_moving, "
    "contributions = EXCLUDED.contributions"
)
OUTCOME_SQL = (
    "UPDATE opportunity_predictions AS p SET "
    "max_up = v.max_up, max_down = v.max_down, up20 = v.up20, "
    "down20 = v.down20, up_first = v.up_first, outcome_at = now() "
    "FROM unnest("
    "$1::timestamptz[], $2::text[], $3::float8[], $4::float8[], "
    "$5::bool[], $6::bool[], $7::bool[]"
    ") AS v(hour, symbol, max_up, max_down, up20, down20, up_first) "
    "WHERE p.hour = v.hour AND p.symbol = v.symbol AND p.outcome_at IS NULL"
)


def _json_field(value):
    """jsonb is text when the pool has no codec, and a list when a test does."""
    if isinstance(value, str):
        return json.loads(value)
    return value


def model_from_row(row):
    """Stored jsonb lists become the arrays ``predict`` multiplies.

    ``features``, ``weights``, ``mean``, and ``sd`` are the jsonb columns this
    job reads. Text from asyncpg is decoded; lists are left as they are.
    """
    return {
        "version": row["version"],
        "kind": row["kind"],
        "label": row["label"],
        "features": list(_json_field(row["features"])),
        "weights": np.asarray(_json_field(row["weights"]), dtype=np.float64),
        "intercept": float(row["intercept"]),
        "mean": np.asarray(_json_field(row["mean"]), dtype=np.float64),
        "sd": np.asarray(_json_field(row["sd"]), dtype=np.float64),
    }


def _py_float(value):
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(number):
        return None
    return number


def _py_bool(value):
    number = _py_float(value)
    if number is None:
        return None
    return bool(number)


def _py_hour(value):
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        raise ValueError("hour must be timezone-aware")
    return stamp.tz_convert("UTC").to_pydatetime()


def _records(scored):
    if scored.empty:
        return []
    items = []
    for row in scored.reset_index().itertuples(index=False):
        rank = _py_float(row.rank)
        note = row.contributions
        items.append(
            {
                "hour": _py_hour(row.hour),
                "symbol": str(row.symbol),
                "model_version": row.model_version,
                "kind": row.kind,
                "score": _py_float(row.score),
                "rank": None if rank is None else int(rank),
                "eligible": bool(row.eligible),
                "already_moving": bool(row.already_moving),
                "contributions": None
                if note is None
                else json.dumps(note, allow_nan=False),
            }
        )
    return items


def _columns(records):
    keys = (
        "hour",
        "symbol",
        "model_version",
        "kind",
        "score",
        "rank",
        "eligible",
        "already_moving",
        "contributions",
    )
    return tuple([item[key] for item in records] for key in keys)


def _outcome_rows(pending, labels):
    hours, symbols = [], []
    max_up, max_down = [], []
    up20, down20, up_first = [], [], []
    for row in pending:
        key = (_py_hour(row["hour"]), str(row["symbol"]))
        stamp = pd.Timestamp(key[0])
        if (stamp, key[1]) not in labels.index:
            continue
        item = labels.loc[(stamp, key[1])]
        values = (
            _py_float(item["max_up"]),
            _py_float(item["max_down"]),
            _py_bool(item["up20"]),
            _py_bool(item["down20"]),
            _py_bool(item["up_first"]),
        )
        if any(value is None for value in values):
            continue
        hours.append(key[0])
        symbols.append(key[1])
        max_up.append(values[0])
        max_down.append(values[1])
        up20.append(values[2])
        down20.append(values[3])
        up_first.append(values[4])
    if not hours:
        return None
    return hours, symbols, max_up, max_down, up20, down20, up_first


def _score_loaded(rows, modes, models, hour):
    """Features, prediction records, and the frame. No database access.

    The frame is built once and also feeds the consensus scan. With no
    models the records are empty.
    """
    frame = build(rows, modes)
    hour_frame = _hour_slice(frame, hour)
    records = []
    for model in models:
        records.extend(_records(predictions_at(hour_frame, model)))
    return records, frame


def _pack_outcomes(rows, pending, pending_signals=()):
    """Labels for the loaded rows, packed for both outcome updates."""
    labels = compute_labels(rows)
    signals = _outcome_rows(pending_signals, labels)
    return _outcome_rows(pending, labels), None if signals is None else signals[:6]


async def fill_outcomes(db, complete_through):
    """Write labels for pending rows whose 24h window has closed.

    Predictions and consensus signals share one label pass. A complete
    window with fewer than 20 buckets stays NULL and is retried. Returns the
    prediction pairs written, the signal pairs written, and the CPU seconds
    spent labelling them.
    """
    pending = await db.fetch(PENDING_SQL, complete_through)
    pending_signals = await db.fetch(PENDING_SIGNALS_SQL, complete_through)
    both = [*pending, *pending_signals]
    if not both:
        return 0, 0, 0.0
    start = min(row["hour"] for row in both)
    end = max(row["hour"] for row in both) + OUTCOME_LAG
    loaded = await db.fetch(HOURLY_SQL, start, end)
    started = monotonic()
    packed, signals = await to_thread(
        _pack_outcomes,
        [dict(row) for row in loaded],
        [dict(row) for row in pending],
        [dict(row) for row in pending_signals],
    )
    cpu_seconds = monotonic() - started
    filled = filled_signals = 0
    if packed is not None:
        await db.execute(OUTCOME_SQL, *packed)
        filled = len(packed[0])
    if signals is not None:
        await db.execute(SIGNAL_OUTCOME_SQL, *signals)
        filled_signals = len(signals[0])
    return filled, filled_signals, cpu_seconds


def _pack_trades(prices, pending, cutoff):
    frame = pd.DataFrame.from_records(
        prices, columns=["hour", "symbol", "close", "high", "low"]
    ).set_index(["hour", "symbol"])
    updates = []
    for side, direction in bracket.DIRECTION.items():
        keys = [(hour, symbol) for hour, symbol, found in pending if found == side]
        if not keys:
            continue
        positions = frame.index.get_indexer(keys)
        entries = np.zeros(len(frame), dtype=bool)
        entries[positions[positions >= 0]] = True
        kinds, returns = bracket.outcomes(frame, direction, entries)
        for (hour, symbol), position in zip(keys, positions, strict=True):
            if position >= 0 and kinds[position]:
                updates.append(
                    (hour, symbol, side, str(kinds[position]), float(returns[position]))
                )
            elif hour < cutoff:
                updates.append((hour, symbol, side, None, None))
    return updates


async def fill_trades(db, now):
    """Resolve due bracket trades and retire unresolved episodes after seven days."""
    hold = timedelta(hours=bracket.HOLD)
    pending = await db.fetch(PENDING_TRADES_SQL, now - hold - timedelta(hours=1))
    if not pending:
        return
    hours, symbols = zip(
        *{(row["hour"], row["symbol"]) for row in pending}, strict=True
    )
    prices = await db.fetch(TRADE_PRICES_SQL, hours, symbols, hold)
    updates = await to_thread(
        _pack_trades,
        [tuple(row) for row in prices],
        [tuple(row) for row in pending],
        now - timedelta(days=7),
    )
    if updates:
        await db.execute(TRADE_UPDATE_SQL, *zip(*updates, strict=True))


def _hour_slice(frame, hour):
    if frame.empty:
        return frame
    stamps = frame.index.get_level_values("hour")
    return frame.loc[stamps == pd.Timestamp(hour)]


async def _plan_scan(db):
    """The consensus scan plan, or None. Never raises."""
    try:
        async with db.transaction():
            return await consensus_scan.prepare(db)
    except Exception:
        log.exception("consensus_scan failed")
        return None


async def _scan(db, plan, frame, hour):
    """Scan inside a savepoint so a failure cannot undo the scores."""
    try:
        async with db.transaction():
            return await consensus_scan.scan(db, plan, frame, hour)
    except Exception:
        log.exception("consensus_scan failed")
        return None


async def run(db, now=None, *, scan_consensus=True):
    """Score T, scan consensus conditions, and fill due outcomes.

    ``now`` defaults to the current time. The feature frame is built once
    and feeds both the scores and the scan.
    """
    now = now or datetime.now(timezone.utc)
    await db.execute(LOCK_TIMEOUT_SQL)
    await db.execute(STATEMENT_TIMEOUT_SQL)
    stored = await db.fetch(MODELS_SQL)
    plan = await _plan_scan(db) if scan_consensus else None
    if not stored:
        log.info("opportunity_score skipped=no_model")
    if plan is None and scan_consensus:
        log.info("consensus_scan skipped=no_conditions")
    if plan is None and not stored:
        await fill_trades(db, now)
        return {"skipped": True}
    models = [model_from_row(row) for row in stored]
    hour = floor_hour(now) - timedelta(hours=1)
    start = hour - HISTORY
    if plan is not None and plan.seed:
        start -= timedelta(hours=consensus_scan.SEED_HOURS)
    loaded = await db.fetch(HOURLY_SQL, start, hour + timedelta(hours=1))
    modes = await db.fetch(MODES_QUERY)
    started = monotonic()
    records, frame = await to_thread(
        _score_loaded,
        [dict(row) for row in loaded],
        [dict(row) for row in modes],
        models,
        hour,
    )
    cpu_seconds = monotonic() - started
    if records:
        await db.execute(INSERT_SQL, *_columns(records))
    scan = None
    if plan is not None:
        scan = await _scan(db, plan, frame, hour)
    del frame
    filled, filled_signals, label_cpu = await fill_outcomes(db, floor_hour(now))
    await fill_trades(db, now)
    return {
        "skipped": False,
        "hour": hour,
        "models": [model["version"] for model in models],
        "symbols": len({item["symbol"] for item in records}),
        "eligible": len({item["symbol"] for item in records if item["eligible"]}),
        "filled": filled,
        "signals_filled": filled_signals,
        "scan": scan,
        "scan_run_id": plan.run_id if scan is not None else None,
        "cpu_seconds": cpu_seconds + label_cpu,
    }

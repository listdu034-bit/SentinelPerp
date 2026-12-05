"""Live mover_tick. One batch of clock minutes, then the watermark."""

import json
import logging
from datetime import timedelta, timezone

from backend.features.rolling import MINUTE, minute_time
from backend.movers.engine import (
    LOOKBACK,
    WINDOW,
    Bar,
    Book,
    Event,
    State,
    catch_up_start,
    latest_closed_minute,
    opening_symbols,
    step,
)
from backend.storage.collection_modes import QUERY as MODES_QUERY

log = logging.getLogger(__name__)

BATCH = 30
# One line an hour per process. A restart may log again immediately.
_last_wait_log = None
# A non-final row younger than this still belongs to the feature tick.
# Older than this, the minute is processed anyway so one stuck symbol
# cannot hold the watermark forever. step() then treats that row as it
# does today: no trigger and no track, while a due 7-day end still fires.
SETTLE_AFTER = timedelta(minutes=30)
UNSETTLED_SQL = (
    "SELECT DISTINCT time FROM market_features_1m "
    "WHERE time = ANY($1::timestamptz[]) AND is_final IS NOT TRUE"
)
UNSETTLED_RANGE_SQL = (
    "SELECT DISTINCT time FROM market_features_1m "
    "WHERE time > $1 AND time <= $2 AND is_final IS NOT TRUE"
)
STATE_SQL = "SELECT processed_through FROM mover_engine_state WHERE id"
OPEN_SQL = (
    "SELECT symbol, opened_at, last_trigger_at, max_change_24h, "
    "low_at, low_price, peak_at, peak_price, trough_at, trough_price, back_at, "
    "last_at, last_price, status, ended_at, spark, rule_version, case_id "
    "FROM mover_events WHERE ended_at IS NULL"
)
PAIR_SQL = (
    "SELECT time, symbol, price_high, price_low, price_close, is_final "
    "FROM market_features_1m WHERE time = ANY($1::timestamptz[])"
)
HISTORY_SQL = (
    "SELECT time, symbol, price_high, price_low, price_close, is_final "
    "FROM market_features_1m WHERE symbol = ANY($1::text[]) "
    "AND time > $2 AND time <= $3 AND is_final"
)
UPDATE_SQL = (
    "UPDATE mover_events SET last_trigger_at=$3, max_change_24h=$4, "
    "low_at=$5, low_price=$6, peak_at=$7, peak_price=$8, back_at=$9, "
    "last_at=$10, last_price=$11, status=$12, ended_at=$13, "
    "spark=$14::jsonb, trough_at=$15, trough_price=$16, updated_at=now() "
    "WHERE symbol=$1 AND opened_at=$2"
)
INSERT_SQL = (
    "INSERT INTO mover_events ("
    "symbol, opened_at, last_trigger_at, max_change_24h, "
    "low_at, low_price, peak_at, peak_price, back_at, "
    "last_at, last_price, status, ended_at, spark, trough_at, trough_price, "
    "rule_version"
    ") VALUES ("
    "$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15,$16,$17"
    ") ON CONFLICT (symbol, opened_at) DO UPDATE SET "
    "last_trigger_at=EXCLUDED.last_trigger_at, "
    "max_change_24h=EXCLUDED.max_change_24h, "
    "low_at=EXCLUDED.low_at, low_price=EXCLUDED.low_price, "
    "peak_at=EXCLUDED.peak_at, peak_price=EXCLUDED.peak_price, "
    "back_at=EXCLUDED.back_at, last_at=EXCLUDED.last_at, "
    "last_price=EXCLUDED.last_price, status=EXCLUDED.status, "
    "ended_at=EXCLUDED.ended_at, spark=EXCLUDED.spark, "
    "trough_at=EXCLUDED.trough_at, trough_price=EXCLUDED.trough_price, "
    "updated_at=now()"
)
WATERMARK_SQL = (
    "UPDATE mover_engine_state SET processed_through=$1 "
    "WHERE id AND (processed_through IS NULL OR processed_through < $1)"
)


def _spark(value):
    if not value:
        return []
    if isinstance(value, str):
        value = json.loads(value)
    return [[point[0], point[1]] for point in value]


def _bars(rows):
    return [
        Bar(
            row["time"],
            row["symbol"],
            row["price_high"],
            row["price_low"],
            row["price_close"],
            row["is_final"] is True,
        )
        for row in rows
    ]


def _event(row):
    return Event(
        symbol=row["symbol"],
        opened_at=row["opened_at"],
        last_trigger_at=row["last_trigger_at"],
        max_change_24h=row["max_change_24h"],
        low_at=row["low_at"],
        low_price=row["low_price"],
        peak_at=row["peak_at"],
        peak_price=row["peak_price"],
        trough_at=row["trough_at"],
        trough_price=row["trough_price"],
        back_at=row["back_at"],
        last_at=row["last_at"],
        last_price=row["last_price"],
        status=row["status"],
        ended_at=row["ended_at"],
        spark=_spark(row["spark"]),
        rule_version=row["rule_version"],
        case_id=row["case_id"],
        persisted=True,
    )


def _args(event):
    return (
        event.symbol,
        event.opened_at,
        event.last_trigger_at,
        event.max_change_24h,
        event.low_at,
        event.low_price,
        event.peak_at,
        event.peak_price,
        event.back_at,
        event.last_at,
        event.last_price,
        event.status,
        event.ended_at,
        json.dumps(event.spark),
        event.trough_at,
        event.trough_price,
    )


async def _write(db, state):
    # Superseded rows are persisted updates. They must land before inserts,
    # or the one-open-event index rejects the new cycle.
    stored = [event for event in state.events if event.persisted]
    fresh = [event for event in state.events if not event.persisted]
    for event in stored:
        await db.execute(UPDATE_SQL, *_args(event))
    for event in fresh:
        await db.execute(INSERT_SQL, *_args(event), event.rule_version)
        event.persisted = True


def _young(minute, now):
    return now.astimezone(timezone.utc) - minute <= SETTLE_AFTER


def _log_waiting(now):
    global _last_wait_log
    now = now.astimezone(timezone.utc)
    if _last_wait_log is not None and now - _last_wait_log < timedelta(hours=1):
        return
    _last_wait_log = now
    log.info("mover watermark is empty; waiting for backfill")


async def latest_settled_end(db, now):
    """Exclusive end the live tick could reach: latest settled minute + 1.

    Only the last 30 minutes can still be unsettled. The end is the oldest
    of those non-final minutes, or one minute past the 6-minute ceiling when
    nothing in that window blocks.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    now = now.astimezone(timezone.utc)
    ceiling = latest_closed_minute(now)
    rows = await db.fetch(UNSETTLED_RANGE_SQL, now - SETTLE_AFTER, ceiling)
    blocking = sorted(row["time"] for row in rows if _young(row["time"], now))
    if not blocking:
        return ceiling + MINUTE
    return blocking[0]


async def _blocking_minutes(db, minutes, now):
    """Young minutes that still have a non-final row. Older ones do not block."""
    if not minutes:
        return set()
    rows = await db.fetch(UNSETTLED_SQL, minutes)
    return {row["time"] for row in rows if _young(row["time"], now)}


def _runnable(minutes, blocking):
    chosen = []
    for minute in minutes:
        if minute in blocking:
            break
        chosen.append(minute)
    return chosen


async def run_tick(db, now, *, batch=BATCH):
    """Process up to `batch` settled minutes and move the watermark forward.

    Settled means no symbol present for that minute still has a non-final
    row, or the minute is older than 30 minutes. The batch stops before
    the first unsettled minute and leaves the watermark before it.
    """
    if batch < 1:
        raise ValueError("batch must be positive")
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    row = await db.fetchrow(STATE_SQL)
    if row is None:
        log.error("mover_engine_state has no row")
        raise RuntimeError("mover_engine_state has no row")
    processed = row["processed_through"]
    if processed is None:
        # Backfill owns history. Starting here would open events the replay
        # also opens, or leave a hole the live tick never revisits.
        _log_waiting(now)
        return {"processed": 0, "jumped": False, "through": None}
    start, jumped = catch_up_start(processed, now)
    if start is None:
        return {"processed": 0, "jumped": False, "through": processed}
    if jumped:
        resume = minute_time(processed) + MINUTE
        log.warning(
            "mover gap exceeds 72h; resume from %s instead of %s",
            start.isoformat(),
            resume.isoformat(),
        )
    latest = latest_closed_minute(now)
    end = min(latest, start + (batch - 1) * MINUTE)
    minutes = []
    cursor = start
    while cursor <= end:
        minutes.append(cursor)
        cursor += MINUTE
    runnable = _runnable(minutes, await _blocking_minutes(db, minutes, now))
    if not runnable:
        log.info(
            "mover minute %s is not settled; watermark stays at %s",
            minutes[0].isoformat(),
            processed.isoformat(),
        )
        return {"processed": 0, "jumped": jumped, "through": processed}
    modes = await db.fetch(MODES_QUERY)
    state = State(
        [_event(item) for item in await db.fetch(OPEN_SQL)],
        processed,
    )
    for minute in runnable:
        pair = await db.fetch(PAIR_SQL, [minute, minute - WINDOW])
        book = Book(_bars(pair))
        needing = opening_symbols(state, minute, book, modes)
        if needing:
            history = await db.fetch(HISTORY_SQL, needing, minute - LOOKBACK, minute)
            book.add(_bars(history))
        step(state, minute, book, modes)
    count = len(runnable)
    await _write(db, state)
    await db.execute(WATERMARK_SQL, state.processed_through)
    log.info(
        "mover_tick processed=%d jumped=%s through=%s",
        count,
        jumped,
        state.processed_through.isoformat(),
    )
    return {
        "processed": count,
        "jumped": jumped,
        "through": state.processed_through,
    }

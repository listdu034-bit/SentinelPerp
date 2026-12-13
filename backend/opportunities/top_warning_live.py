"""Evaluate the watch signal each minute using collected features."""

from datetime import timedelta
from math import isfinite

from backend.features.hourly import HOUR, floor_hour
from backend.opportunities.top_warning import (
    LOW_DAYS,
    MIN_VALUES,
    PUMP_MULTIPLE,
    RATIO_DAYS,
    RETAIL_FLOOR,
    RETAIL_MULTIPLE,
    TOP_FRACTION,
)

LOCK = 420220
FRESHNESS = timedelta(minutes=5)
HISTORY_SQL = """
SELECT symbol,
    min(low) FILTER (WHERE low > 0 AND low < 'Infinity') AS low30,
    CASE WHEN count(*) FILTER (
             WHERE hour >= $3 AND account_ls_last > 0 AND account_ls_last < 'Infinity'
         ) >= $4 THEN min(account_ls_last) FILTER (
             WHERE hour >= $3 AND account_ls_last > 0 AND account_ls_last < 'Infinity'
         ) END AS ls_min,
    CASE WHEN count(*) FILTER (
             WHERE hour >= $3 AND top_position_ls_last > 0
                 AND top_position_ls_last < 'Infinity'
         ) >= $4 THEN max(top_position_ls_last) FILTER (
             WHERE hour >= $3 AND top_position_ls_last > 0
                 AND top_position_ls_last < 'Infinity'
         ) END AS tp_max
FROM feature_hourly
WHERE hour >= $1 AND hour < $2
GROUP BY symbol
"""
MINUTES_SQL = """
WITH lows AS (
    SELECT symbol, min(price_low) AS low
    FROM market_features_1m
    WHERE time >= $1 AND time <= $3 AND price_low > 0 AND price_low < 'Infinity'
    GROUP BY symbol
), latest AS (
    SELECT DISTINCT ON (symbol) symbol, time, price_close,
        CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
        CASE WHEN top_position_ls_status = 'VALID' THEN top_position_ls_ratio END AS tp
    FROM market_features_1m
    WHERE time >= $2 AND time <= $3
    ORDER BY symbol, time DESC
)
SELECT symbol, low, time, price_close, ls, tp
FROM lows FULL JOIN latest USING (symbol)
"""
UPSERT_SQL = """
INSERT INTO top_warning_live AS live
    (symbol, state, price, ls, tp, low30, ls_min, tp_max,
     minute_at, updated_at, unlit_since)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
        CASE WHEN $2 IN ('none', 'pump', 'half')
             THEN date_trunc('minute', $10::timestamptz) END)
ON CONFLICT (symbol) DO UPDATE
SET state=EXCLUDED.state, price=EXCLUDED.price, ls=EXCLUDED.ls, tp=EXCLUDED.tp,
    low30=EXCLUDED.low30, ls_min=EXCLUDED.ls_min, tp_max=EXCLUDED.tp_max,
    minute_at=EXCLUDED.minute_at, updated_at=EXCLUDED.updated_at,
    unlit_since=CASE
        WHEN EXCLUDED.unlit_since IS NOT NULL
             AND date_trunc('minute', live.updated_at)
                 >= EXCLUDED.unlit_since - interval '1 minute'
        THEN coalesce(live.unlit_since, EXCLUDED.unlit_since)
        ELSE EXCLUDED.unlit_since END
WHERE live.updated_at <= EXCLUDED.updated_at
"""
OPEN_SQL = """
INSERT INTO top_warning_events (symbol, lit_at, price, ls, tp, low30, ls_min, tp_max)
SELECT symbol, date_trunc('minute', updated_at), price, ls, tp, low30, ls_min, tp_max
FROM top_warning_live
WHERE updated_at = $1 AND state = 'lit'
ON CONFLICT DO NOTHING
"""
CLOSE_SQL = """
UPDATE top_warning_events e SET cleared_at = date_trunc('minute', l.updated_at)
FROM top_warning_live l
WHERE e.symbol = l.symbol AND e.cleared_at IS NULL AND l.updated_at = $1
  AND date_trunc('minute', l.updated_at) >= l.unlit_since + interval '60 minutes'
"""


def usable(value):
    return value if value is not None and isfinite(value) and value > 0 else None


def evaluate(price, ls, tp, low30, ls_min, tp_max):
    if price is None or low30 is None:
        return "unknown"
    if price < PUMP_MULTIPLE * low30:
        return "none"
    if None in (ls, tp, ls_min, tp_max):
        return "pump"
    retail = ls >= max(RETAIL_FLOOR, RETAIL_MULTIPLE * ls_min)
    top = tp <= TOP_FRACTION * tp_max
    if retail and top:
        return "lit"
    return "half" if retail or top else "pump"


def history_bounds(now):
    end = floor_hour(now)
    return (
        end - LOW_DAYS * 24 * HOUR,
        end,
        end - RATIO_DAYS * 24 * HOUR,
        MIN_VALUES * 24,
    )


def minute_bounds(now):
    # Include the previous hour while its rollup is pending. Overlap is safe
    # because both sources contribute only their minimum price.
    return floor_hour(now) - 2 * HOUR, now - FRESHNESS, now


async def run(db, now):
    """Publish the snapshot and update events in the scheduler's locked transaction."""
    await db.execute("SET LOCAL statement_timeout = '8s'")
    hourly = {
        row["symbol"]: row for row in await db.fetch(HISTORY_SQL, *history_bounds(now))
    }
    minutes = {
        row["symbol"]: row for row in await db.fetch(MINUTES_SQL, *minute_bounds(now))
    }
    rows = []
    for symbol in sorted(hourly.keys() | minutes.keys()):
        history = hourly.get(symbol, {})
        minute = minutes.get(symbol, {})
        price, ls, tp = (usable(minute.get(key)) for key in ("price_close", "ls", "tp"))
        lows = (history.get("low30"), minute.get("low"))
        low30 = min((low for low in lows if low is not None), default=None)
        ls_min, tp_max = history.get("ls_min"), history.get("tp_max")
        state = evaluate(price, ls, tp, low30, ls_min, tp_max)
        rows.append(
            (
                symbol,
                state,
                price,
                ls,
                tp,
                low30,
                ls_min,
                tp_max,
                minute.get("time"),
                now,
            )
        )
    await db.executemany(UPSERT_SQL, rows)
    await db.execute(OPEN_SQL, now)
    await db.execute(CLOSE_SQL, now)

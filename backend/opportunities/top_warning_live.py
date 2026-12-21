"""Evaluate the watch signal each minute using collected features."""

from datetime import timedelta
from math import isfinite

from backend.features.hourly import HOUR, floor_hour
from backend.opportunities.reference_high import (
    has_sufficient_low30_history,
    read_open_cycle_highs,
    resolve_low30_high,
    resolve_reference_high,
)
from backend.opportunities.top_warning import (
    LOW_DAYS,
    MIN_VALUES,
    NEAR_HIGH_FRACTION,
    PUMP_MULTIPLE,
    RATIO_DAYS,
    RETAIL_FLOOR,
    RETAIL_MULTIPLE,
    TOP_FRACTION,
)

LOCK = 420220
FRESHNESS = timedelta(minutes=5)
ACCUMULATING_STATE = "unknown"
ACCUMULATING_LABEL = "积累中"
# Rule v2.1 from 2026-12-16: past_top uses the shared reference high
# (open up library cycle first, else 30d low30_at -> high); pump gate stays 2x low30.
HISTORY_SQL = """
WITH base AS MATERIALIZED (
    SELECT symbol, hour, low,
           coalesce(high, close) AS high_val,
           account_ls_last, top_position_ls_last
    FROM feature_hourly
    WHERE hour >= $1 AND hour < $2
), lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, low AS low30, hour AS low30_at
    FROM base
    WHERE low > 0 AND low < 'Infinity'
    ORDER BY symbol, low ASC, hour DESC
), stats AS (
    SELECT b.symbol,
        max(b.high_val) FILTER (
            WHERE b.hour >= l.low30_at
              AND b.high_val > 0 AND b.high_val < 'Infinity'
        ) AS high_since_low,
        CASE WHEN count(*) FILTER (
                 WHERE b.hour >= $3 AND b.account_ls_last > 0
                   AND b.account_ls_last < 'Infinity'
             ) >= $4 THEN min(b.account_ls_last) FILTER (
                 WHERE b.hour >= $3 AND b.account_ls_last > 0
                   AND b.account_ls_last < 'Infinity'
             ) END AS ls_min,
        CASE WHEN count(*) FILTER (
                 WHERE b.hour >= $3 AND b.top_position_ls_last > 0
                   AND b.top_position_ls_last < 'Infinity'
             ) >= $4 THEN max(b.top_position_ls_last) FILTER (
                 WHERE b.hour >= $3 AND b.top_position_ls_last > 0
                   AND b.top_position_ls_last < 'Infinity'
             ) END AS tp_max
    FROM base b
    LEFT JOIN lows l ON l.symbol = b.symbol
    GROUP BY b.symbol
)
SELECT s.symbol, l.low30, l.low30_at, s.high_since_low, s.ls_min, s.tp_max
FROM stats s
LEFT JOIN lows l ON l.symbol = s.symbol
"""
HISTORY_BINANCE_SQL = """
WITH base AS MATERIALIZED (
    SELECT symbol, hour, low,
           coalesce(high, close) AS high_val,
           account_ls_last, top_position_ls_last
    FROM feature_hourly
    WHERE hour >= $1 AND hour < $2
), lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, low AS low30, hour AS low30_at
    FROM base
    WHERE low > 0 AND low < 'Infinity'
    ORDER BY symbol, low ASC, hour DESC
), stats AS (
    SELECT b.symbol,
        count(*) FILTER (WHERE b.low > 0 AND b.low < 'Infinity') AS low_hours,
        max(b.high_val) FILTER (
            WHERE b.hour >= l.low30_at
              AND b.high_val > 0 AND b.high_val < 'Infinity'
        ) AS high_since_low,
        CASE WHEN count(*) FILTER (
                 WHERE b.hour >= $3 AND b.account_ls_last > 0
                   AND b.account_ls_last < 'Infinity'
             ) >= $4 THEN min(b.account_ls_last) FILTER (
                 WHERE b.hour >= $3 AND b.account_ls_last > 0
                   AND b.account_ls_last < 'Infinity'
             ) END AS ls_min,
        CASE WHEN count(*) FILTER (
                 WHERE b.hour >= $3 AND b.top_position_ls_last > 0
                   AND b.top_position_ls_last < 'Infinity'
             ) >= $4 THEN max(b.top_position_ls_last) FILTER (
                 WHERE b.hour >= $3 AND b.top_position_ls_last > 0
                   AND b.top_position_ls_last < 'Infinity'
             ) END AS tp_max
    FROM base b
    LEFT JOIN lows l ON l.symbol = b.symbol
    GROUP BY b.symbol
)
SELECT s.symbol, s.low_hours, l.low30, l.low30_at, s.high_since_low,
       s.ls_min, s.tp_max, bs.onboard_at
FROM stats s
LEFT JOIN lows l ON l.symbol = s.symbol
LEFT JOIN public.bn_symbols bs ON bs.symbol = s.symbol
"""
MINUTES_SQL = """
WITH win AS MATERIALIZED (
    SELECT symbol, time, price_low,
           coalesce(price_high, price_close) AS high_val,
           price_close,
           CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls,
           CASE WHEN top_position_ls_status = 'VALID'
                THEN top_position_ls_ratio END AS tp
    FROM market_features_1m
    WHERE time >= $1 AND time <= $3
), min_lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, price_low AS low, time AS low_at
    FROM win
    WHERE price_low > 0 AND price_low < 'Infinity'
    ORDER BY symbol, price_low ASC, time DESC
), min_highs AS (
    SELECT w.symbol,
           max(w.high_val) FILTER (
               WHERE w.high_val > 0 AND w.high_val < 'Infinity'
           ) AS high_all,
           max(w.high_val) FILTER (
               WHERE ml.low_at IS NOT NULL AND w.time >= ml.low_at
                 AND w.high_val > 0 AND w.high_val < 'Infinity'
           ) AS high_since_min_low
    FROM win w
    LEFT JOIN min_lows ml ON ml.symbol = w.symbol
    GROUP BY w.symbol
), latest AS (
    SELECT DISTINCT ON (symbol) symbol, time, price_close, ls, tp
    FROM win
    WHERE time >= $2
    ORDER BY symbol, time DESC
)
SELECT symbol, ml.low, ml.low_at, mh.high_all, mh.high_since_min_low,
       lt.time, lt.price_close, lt.ls, lt.tp
FROM min_lows ml
FULL JOIN min_highs mh USING (symbol)
FULL JOIN latest lt USING (symbol)
"""
UPSERT_SQL = """
INSERT INTO top_warning_live AS live
    (symbol, state, price, ls, tp, low30, ls_min, tp_max,
     minute_at, updated_at, unlit_since)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
        CASE WHEN $2 IN ('none', 'pump', 'half', 'past_top')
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
KNOWN_NON_LIT_STATES = ("none", "pump", "half", "past_top")
OPEN_SQL = """
INSERT INTO top_warning_events (symbol, lit_at, price, ls, tp, low30, ls_min, tp_max)
SELECT symbol, date_trunc('minute', updated_at), price, ls, tp, low30, ls_min, tp_max
FROM top_warning_live
WHERE updated_at = $1 AND state = 'lit'
ON CONFLICT DO NOTHING
"""
OPEN_BINANCE_SQL = """
INSERT INTO top_warning_events (symbol, lit_at, price, ls, tp, low30, ls_min, tp_max)
SELECT v.symbol, date_trunc('minute', $1::timestamptz), v.price, v.ls, v.tp,
       v.low30, v.ls_min, v.tp_max
FROM unnest(
    $2::text[], $3::double precision[], $4::double precision[], $5::double precision[],
    $6::double precision[], $7::double precision[], $8::double precision[]
) AS v(symbol, price, ls, tp, low30, ls_min, tp_max)
JOIN top_warning_live live ON live.symbol = v.symbol
WHERE live.state IN ('none', 'pump', 'half', 'past_top')
  AND live.updated_at <= $1::timestamptz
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


def resolve_low_and_high(history, minute, price):
    """Combine 30d hourly and 2h minute overlap into (low30, high_since_low)."""
    low30, _low30_at, high_since_low, _high_at = resolve_low30_high(
        history, minute, price
    )
    return low30, high_since_low


def display_state(state: str) -> str:
    """User-facing label for top_warning_live.state ('unknown' -> '积累中')."""
    return ACCUMULATING_LABEL if state == ACCUMULATING_STATE else state


def evaluate(price, ls, tp, low30, ls_min, tp_max, high_since_low=None):
    if price is None or low30 is None:
        return "unknown"
    # Rule v2.1 from 2026-12-16: ref_high >= 2x low30 and price < 0.70 * ref_high
    # -> 'past_top' (even if crashed back below 2x). 2x low30 pump gate unchanged.
    if (
        high_since_low is not None
        and high_since_low >= PUMP_MULTIPLE * low30
        and price < NEAR_HIGH_FRACTION * high_since_low
    ):
        return "past_top"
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
    # because resolve_low_and_high compares low30 across both sources.
    return floor_hour(now) - 2 * HOUR, now - FRESHNESS, now


_HISTORY_CACHE = None


def reset_history_cache():
    global _HISTORY_CACHE
    _HISTORY_CACHE = None


async def _fetch_hourly(db, now, *, venue: str = "okx"):
    global _HISTORY_CACHE
    bounds = history_bounds(now)
    cache_key = (venue, bounds)
    if _HISTORY_CACHE is not None and _HISTORY_CACHE[0] == cache_key:
        return _HISTORY_CACHE[1]
    sql = HISTORY_BINANCE_SQL if venue == "binance" else HISTORY_SQL
    hourly = {row["symbol"]: dict(row) for row in await db.fetch(sql, *bounds)}
    _HISTORY_CACHE = (cache_key, hourly)
    return hourly


async def run(db, now, *, venue: str = "okx"):
    """Publish the snapshot and update events in the scheduler's locked transaction."""
    await db.execute("SET LOCAL statement_timeout = '8s'")
    hourly = await _fetch_hourly(db, now, venue=venue)
    minutes = {
        row["symbol"]: row for row in await db.fetch(MINUTES_SQL, *minute_bounds(now))
    }
    # Fetch open cycles every minute (never inside _HISTORY_CACHE) so :16 transitions
    # propagate within 1 minute (rule v2.1 from 2026-12-16).
    cycle_highs = await read_open_cycle_highs(db, now, timeout=None)
    rows = []
    for symbol in sorted(hourly.keys() | minutes.keys()):
        history = hourly.get(symbol, {})
        minute = minutes.get(symbol, {})
        price, ls, tp = (usable(minute.get(key)) for key in ("price_close", "ls", "tp"))
        if venue == "binance" and not has_sufficient_low30_history(
            low_hours=int(history.get("low_hours") or 0),
            onboard_at=history.get("onboard_at"),
            as_of=now,
        ):
            low30 = low30_at = high_30d = high_30d_at = None
            ref_high = None
        else:
            low30, low30_at, high_30d, high_30d_at = resolve_low30_high(
                history, minute, price
            )
            ref = resolve_reference_high(
                symbol,
                cycle_highs.get(symbol),
                low30=low30,
                low30_at=low30_at,
                high_30d=high_30d,
                high_30d_at=high_30d_at,
                price=price,
                price_at=minute.get("time"),
            )
            ref_high = ref.high if ref is not None else None
        ls_min, tp_max = history.get("ls_min"), history.get("tp_max")
        state = evaluate(price, ls, tp, low30, ls_min, tp_max, high_since_low=ref_high)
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
    if venue == "binance":
        lit_rows = [r for r in rows if r[1] == "lit"]
        if lit_rows:
            await db.execute(
                OPEN_BINANCE_SQL,
                now,
                [r[0] for r in lit_rows],
                [r[2] for r in lit_rows],
                [r[3] for r in lit_rows],
                [r[4] for r in lit_rows],
                [r[5] for r in lit_rows],
                [r[6] for r in lit_rows],
                [r[7] for r in lit_rows],
            )
        await db.executemany(UPSERT_SQL, rows)
    else:
        await db.executemany(UPSERT_SQL, rows)
        await db.execute(OPEN_SQL, now)
    await db.execute(CLOSE_SQL, now)

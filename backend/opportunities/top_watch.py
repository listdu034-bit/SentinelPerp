"""Record paper top signals and score them using minute features."""

from collections import defaultdict
from dataclasses import astuple, dataclass, replace
from datetime import datetime, timedelta
from math import isfinite

from backend.features.hourly import floor_hour

LOCK = 420222
MINUTE = timedelta(minutes=1)
DAY = timedelta(days=1)

MINUTES_SQL = """
SELECT symbol, time, price_close, price_low, price_high, volume_usd,
       short_liq_usd, long_liq_usd, buy_volume_usd, sell_volume_usd, obi_10bps
FROM market_features_1m
WHERE time BETWEEN $1 AND $2
ORDER BY time
"""
HOURLY_SQL = """
WITH hourly AS (
    SELECT symbol,
        CASE WHEN count(*) FILTER (
                       WHERE volume_usd >= 0 AND volume_usd < 'Infinity'
                   ) >= 120
             THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY volume_usd)
                  FILTER (WHERE volume_usd >= 0 AND volume_usd < 'Infinity')
        END AS hourly_volume,
        min(low) FILTER (WHERE hour >= $3 AND low > 0 AND low < 'Infinity') AS low24
    FROM feature_hourly
    WHERE hour >= $1 AND hour < $2
    GROUP BY symbol
), minute_lows AS (
    SELECT symbol, min(price_low) AS low
    FROM market_features_1m
    WHERE time BETWEEN $2::timestamptz - interval '2 hours' AND $4
        AND price_low > 0 AND price_low < 'Infinity'
    GROUP BY symbol
)
SELECT hourly.symbol, hourly_volume, least(low24, minute_lows.low) AS low24
FROM hourly LEFT JOIN minute_lows USING (symbol)
"""
STATE_SQL = """
INSERT INTO top_watch_state
    (symbol, episode_start, climax_at, climax_sl60, high_since_start)
VALUES ($1,$2,$3,$4,$5)
ON CONFLICT (symbol) DO UPDATE SET
    episode_start=EXCLUDED.episode_start, climax_at=EXCLUDED.climax_at,
    climax_sl60=EXCLUDED.climax_sl60, high_since_start=EXCLUDED.high_since_start
"""
SIGNAL_SQL = """
INSERT INTO top_watch_signals (
    symbol, signal_at, price, climax_at, rise, vol_x, sl60, ll60,
    buy5, sell5, obi5, long5, short5, high_since_start
)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
ON CONFLICT (symbol, signal_at) DO NOTHING
"""
SCORE_BOUNDS_SQL = """
SELECT min(signal_at) AS min_sig, max(signal_at) AS max_sig
FROM top_watch_signals
WHERE resolved_at IS NULL AND signal_at <= $1::timestamptz - interval '24 hours'
"""
SCORE_SQL = """
WITH outcomes AS (
    SELECT s.id, finish.price_close / s.price - 1 AS ret,
        path.max_high / s.price - 1 AS max_up, path.min_low / s.price - 1 AS max_down,
        CASE WHEN path.up_at IS NOT NULL
                  AND (path.down_at IS NULL OR path.up_at <= path.down_at) THEN 'lose'
             WHEN path.down_at IS NOT NULL THEN 'win'
             ELSE 'neither' END AS result
    FROM top_watch_signals s
    CROSS JOIN LATERAL (
        SELECT price_close
        FROM market_features_1m
        WHERE symbol = s.symbol
            AND time >= $2::timestamptz + interval '23 hours 55 minutes'
            AND time <= $3::timestamptz + interval '24 hours'
            AND time BETWEEN s.signal_at + interval '23 hours 55 minutes'
                         AND s.signal_at + interval '24 hours'
            AND price_close > 0 AND price_close < 'Infinity'
        ORDER BY time DESC
        LIMIT 1
    ) finish
    CROSS JOIN LATERAL (
        SELECT min(time) FILTER (WHERE high * 10 >= s.price * 11) AS up_at,
               min(time) FILTER (WHERE low * 10 <= s.price * 9) AS down_at,
               max(high) AS max_high, min(low) AS min_low
        FROM (
            SELECT time,
                CASE WHEN price_high > 0 AND price_high < 'Infinity'
                     THEN price_high END AS high,
                CASE WHEN price_low > 0 AND price_low < 'Infinity'
                     THEN price_low END AS low
            FROM market_features_1m
            WHERE symbol = s.symbol
                AND time > $2::timestamptz
                AND time <= $3::timestamptz + interval '24 hours'
                AND time > s.signal_at
                AND time <= s.signal_at + interval '24 hours'
        ) minutes
        HAVING count(*) >= 1380 AND count(high) > 0 AND count(low) > 0
    ) path
    WHERE s.resolved_at IS NULL AND s.signal_at <= $1::timestamptz - interval '24 hours'
)
UPDATE top_watch_signals s SET resolved_at=$1, result=o.result,
    ret_24h=o.ret, max_up=o.max_up, max_down=o.max_down
FROM outcomes o WHERE s.id=o.id
"""


@dataclass(frozen=True)
class Episode:
    episode_start: datetime
    climax_at: datetime
    climax_sl60: float
    high_since_start: float


def query_bounds(now):
    minute = now.replace(second=0, microsecond=0)
    hour = floor_hour(now)
    return (minute - 64 * MINUTE, minute), (hour - 7 * DAY, hour, hour - DAY, minute)


def finite(value):
    return value is not None and isfinite(value)


def positive(value):
    return finite(value) and value > 0


def trailing_window(rows, at, length):
    start = at - (length - 1) * MINUTE
    return [row for row in rows[-length:] if row["time"] >= start]


def window_sums(window, fields):
    columns = [
        [0 if row[field] is None else row[field] for row in window] for field in fields
    ]
    if any(not finite(value) for column in columns for value in column):
        return None
    return tuple(sum(column) for column in columns)


def evaluate(rows, history, episode, last_signal):
    latest = rows[-1]
    at = latest["time"]
    if episode is not None:
        if at < episode.climax_at:
            return episode, None
        if at - episode.climax_at >= DAY:
            episode = None
        else:
            high = max(
                (
                    row["price_high"]
                    for row in rows
                    if row["time"] >= episode.episode_start
                    and positive(row["price_high"])
                ),
                default=episode.high_since_start,
            )
            if high > episode.high_since_start:
                episode = replace(episode, high_since_start=high)

    price, high = latest["price_close"], latest["price_high"]
    low, baseline = history.get("low24"), history.get("hourly_volume")
    trailing_hour = trailing_window(rows, at, 60)
    if len(trailing_hour) < 55 or not all(map(positive, (price, high, low, baseline))):
        return episode, None
    totals = window_sums(trailing_hour, ("volume_usd", "short_liq_usd", "long_liq_usd"))
    if totals is None:
        return episode, None
    volume, sl60, ll60 = totals
    rise, vol_x = price / low, volume / baseline
    if (
        rise >= 1.2
        and vol_x >= 30
        and sl60 > ll60
        and (episode is None or sl60 > episode.climax_sl60)
    ):
        if episode is None:
            episode = Episode(at, at, sl60, high)
        else:
            episode = replace(episode, climax_at=at, climax_sl60=sl60)
    if (
        episode is None
        or not MINUTE <= at - episode.climax_at <= 60 * MINUTE
        or (last_signal is not None and at - last_signal < DAY)
        or price > 0.97 * episode.high_since_start
    ):
        return episode, None

    trailing_five = trailing_window(rows, at, 5)
    imbalance = [row["obi_10bps"] for row in trailing_five if finite(row["obi_10bps"])]
    if len(trailing_five) < 4 or len(imbalance) < 3:
        return episode, None
    flow = window_sums(
        trailing_five,
        ("buy_volume_usd", "sell_volume_usd", "long_liq_usd", "short_liq_usd"),
    )
    if flow is None:
        return episode, None
    buy, sell, long, short = flow
    obi = sum(imbalance) / len(imbalance)
    if sell > buy and obi < 0 and long > short:
        return episode, (
            latest["symbol"],
            at,
            price,
            episode.climax_at,
            rise,
            vol_x,
            sl60,
            ll60,
            buy,
            sell,
            obi,
            long,
            short,
            episode.high_since_start,
        )
    return episode, None


async def run(db, now):
    """Run inside the scheduler's advisory-locked transaction."""
    await db.execute("SET LOCAL statement_timeout = '8s'")
    await db.execute("SET LOCAL plan_cache_mode = force_custom_plan")
    minute_args, hourly_args = query_bounds(now)
    rows_by_symbol = defaultdict(list)
    for row in await db.fetch(MINUTES_SQL, *minute_args):
        rows_by_symbol[row["symbol"]].append(row)
    hourly = {row["symbol"]: row for row in await db.fetch(HOURLY_SQL, *hourly_args)}
    states = {
        row["symbol"]: Episode(
            row["episode_start"],
            row["climax_at"],
            row["climax_sl60"],
            row["high_since_start"],
        )
        for row in await db.fetch("SELECT * FROM top_watch_state")
    }
    last_signals = dict(
        await db.fetch(
            "SELECT symbol, max(signal_at) FROM top_watch_signals "
            "WHERE signal_at >= $1 GROUP BY symbol",
            now - DAY - 5 * MINUTE,
        )
    )
    updates, signals = [], []
    for symbol, rows in rows_by_symbol.items():
        if now - rows[-1]["time"] > 5 * MINUTE:
            continue
        previous = states.get(symbol)
        episode, signal = evaluate(
            rows,
            hourly.get(symbol, {}),
            previous,
            last_signals.get(symbol),
        )
        if episode is not None and episode != previous:
            updates.append((symbol, *astuple(episode)))
        if signal is not None:
            signals.append(signal)
    if updates:
        await db.executemany(STATE_SQL, updates)
    if signals:
        await db.executemany(SIGNAL_SQL, signals)
    await db.execute("DELETE FROM top_watch_state WHERE climax_at <= $1", now - DAY)
    bounds = await db.fetchrow(SCORE_BOUNDS_SQL, now)
    if bounds is not None and bounds["min_sig"] is not None:
        await db.execute(SCORE_SQL, now, bounds["min_sig"], bounds["max_sig"])

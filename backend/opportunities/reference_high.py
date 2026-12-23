"""Shared reference high (rule v2.1 from 2026-12-16): open cycle first, else 30d low.

Used by top_warning_live (red light / past_top), cycle_watch (squeeze pump/fall
split), and desk (drawdown_from_high) so every surface agrees on one reference high.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from math import floor, isfinite
from typing import Literal

from backend.features.hourly import HOUR, floor_hour
from backend.opportunities.top_warning import LOW_DAYS

RULE_VERSION = "v2.1"
HOURLY_PUBLISH_DELAY = HOUR + timedelta(minutes=13)
CYCLE_HOURLY_MAX_LOOKBACK = timedelta(days=90)
LOW30_FULL_HOURS = LOW_DAYS * 24
HighSource = Literal["cycle", "low30"]


# Exact open-cycle filter shared across all consumers (rule v2.1, 2026-12-16):
# ignores abandoned/complete/unverified cycles and any cycle with trigger_at > now.
def _open_cycle_highs_sql(*, binance: bool = False) -> str:
    gate = (
        "\n      AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)"
        if binance
        else ""
    )
    return f"""
WITH open_cycles AS (
    SELECT id, symbol, start_at
    FROM library_cycles
    WHERE direction = 'up'
      AND status = 'open'
      AND end_at IS NULL
      AND coalesce(end_reason, '') <> 'unverified'
      AND trigger_at <= $1
      AND ($2::text[] IS NULL OR symbol = ANY($2::text[])){gate}
), hourly AS (
    SELECT c.symbol, h.hour AS high_at, h.high_val AS high
    FROM open_cycles c
    JOIN LATERAL (
        SELECT hour, coalesce(high, close) AS high_val
        FROM feature_hourly
        WHERE symbol = c.symbol
          AND hour >= greatest(c.start_at, $1::timestamptz - interval '90 days')
          AND hour <= $3::timestamptz
          AND coalesce(high, close) > 0
          AND coalesce(high, close) < 'Infinity'
        ORDER BY coalesce(high, close) DESC, hour ASC
        LIMIT 1
    ) h ON true
), minutes AS (
    SELECT DISTINCT ON (c.symbol)
           c.symbol,
           m.time AS high_at,
           coalesce(m.price_high, m.price_close) AS high
    FROM open_cycles c
    JOIN market_features_1m m
      ON m.symbol = c.symbol
     AND m.time >= $4::timestamptz
     AND m.time >= c.start_at
     AND m.time <= $1::timestamptz
     AND coalesce(m.price_high, m.price_close) > 0
     AND coalesce(m.price_high, m.price_close) < 'Infinity'
    ORDER BY c.symbol, coalesce(m.price_high, m.price_close) DESC, m.time ASC
)
SELECT c.id AS cycle_id, c.symbol, c.start_at,
       h.high AS hourly_high, h.high_at AS hourly_high_at,
       m.high AS minute_high, m.high_at AS minute_high_at
FROM open_cycles c
LEFT JOIN hourly h ON h.symbol = c.symbol
LEFT JOIN minutes m ON m.symbol = c.symbol
ORDER BY c.symbol, c.id
"""


OPEN_CYCLE_HIGHS_SQL = _open_cycle_highs_sql(binance=False)
BINANCE_OPEN_CYCLE_HIGHS_SQL = _open_cycle_highs_sql(binance=True)

LOW30_HOURLY_HIGHS_SQL = """
WITH base AS MATERIALIZED (
    SELECT symbol, hour, low, coalesce(high, close) AS high_val
    FROM feature_hourly
    WHERE hour >= $1 AND hour < $2
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
), lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, low AS low30, hour AS low30_at
    FROM base
    WHERE low > 0 AND low < 'Infinity'
    ORDER BY symbol, low ASC, hour DESC
), highs AS (
    SELECT DISTINCT ON (b.symbol)
           b.symbol, b.high_val AS high_since_low, b.hour AS high_at
    FROM base b
    JOIN lows l ON l.symbol = b.symbol AND b.hour >= l.low30_at
    WHERE b.high_val > 0 AND b.high_val < 'Infinity'
    ORDER BY b.symbol, b.high_val DESC, b.hour ASC
)
SELECT l.symbol, l.low30, l.low30_at, h.high_since_low, h.high_at
FROM lows l
LEFT JOIN highs h ON h.symbol = l.symbol
"""

LOW30_BINANCE_HOURLY_HIGHS_SQL = """
WITH base AS MATERIALIZED (
    SELECT symbol, hour, low, coalesce(high, close) AS high_val
    FROM feature_hourly
    WHERE hour >= $1 AND hour < $2
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
), counts AS (
    SELECT symbol,
           count(*) FILTER (WHERE low > 0 AND low < 'Infinity') AS low_hours
    FROM base
    GROUP BY symbol
), lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, low AS low30, hour AS low30_at
    FROM base
    WHERE low > 0 AND low < 'Infinity'
    ORDER BY symbol, low ASC, hour DESC
), highs AS (
    SELECT DISTINCT ON (b.symbol)
           b.symbol, b.high_val AS high_since_low, b.hour AS high_at
    FROM base b
    JOIN lows l ON l.symbol = b.symbol AND b.hour >= l.low30_at
    WHERE b.high_val > 0 AND b.high_val < 'Infinity'
    ORDER BY b.symbol, b.high_val DESC, b.hour ASC
)
SELECT l.symbol, l.low30, l.low30_at, h.high_since_low, h.high_at,
       c.low_hours, bs.onboard_at
FROM lows l
JOIN counts c ON c.symbol = l.symbol
LEFT JOIN highs h ON h.symbol = l.symbol
LEFT JOIN public.bn_symbols bs ON bs.symbol = l.symbol
"""

LOW30_MINUTE_HIGHS_SQL = """
WITH win AS MATERIALIZED (
    SELECT symbol, time, price_low,
           coalesce(price_high, price_close) AS high_val
    FROM market_features_1m
    WHERE time >= $1 AND time <= $2
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
), min_lows AS (
    SELECT DISTINCT ON (symbol)
           symbol, price_low AS low, time AS low_at
    FROM win
    WHERE price_low > 0 AND price_low < 'Infinity'
    ORDER BY symbol, price_low ASC, time DESC
), high_all AS (
    SELECT DISTINCT ON (symbol)
           symbol, high_val AS high_all, time AS high_all_at
    FROM win
    WHERE high_val > 0 AND high_val < 'Infinity'
    ORDER BY symbol, high_val DESC, time ASC
), high_since AS (
    SELECT DISTINCT ON (w.symbol)
           w.symbol, w.high_val AS high_since_min_low, w.time AS high_since_min_low_at
    FROM win w
    JOIN min_lows ml ON ml.symbol = w.symbol AND w.time >= ml.low_at
    WHERE w.high_val > 0 AND w.high_val < 'Infinity'
    ORDER BY w.symbol, w.high_val DESC, w.time ASC
)
SELECT symbol, ml.low, ml.low_at,
       ha.high_all, ha.high_all_at,
       hs.high_since_min_low, hs.high_since_min_low_at
FROM min_lows ml
FULL JOIN high_all ha USING (symbol)
FULL JOIN high_since hs USING (symbol)
"""


@dataclass(frozen=True)
class ReferenceHigh:
    symbol: str
    source: HighSource
    start_at: datetime | None
    high: float | None
    high_at: datetime | None
    low30: float | None = None
    low30_at: datetime | None = None
    cycle_id: int | None = None


def usable(value) -> float | None:
    if value is None:
        return None
    num = float(value)
    return num if isfinite(num) and num > 0 else None


def latest_published_hour(now: datetime) -> datetime:
    """Latest feature_hourly bar h where h + 1h + 13m <= now."""
    return floor_hour(now - HOURLY_PUBLISH_DELAY)


def _ceil_hour(stamp: datetime) -> datetime:
    floored = floor_hour(stamp)
    return floored if floored == stamp else floored + HOUR


def has_sufficient_low30_history(
    *,
    low_hours: int,
    onboard_at: datetime | None,
    as_of: datetime,
) -> bool:
    """Binance fresh-start guard allowing publish lag & small outage gaps."""
    end = floor_hour(as_of)
    window_start = end - LOW30_FULL_HOURS * HOUR
    start = (
        window_start
        if onboard_at is None
        else max(window_start, _ceil_hour(onboard_at))
    )
    last = min(latest_published_hour(as_of), end - HOUR)
    if last < start:
        return False
    expected = int((last - start) // HOUR) + 1
    if expected <= 0:
        return False
    allowed_gap = max(1, floor(expected * 0.02))
    return low_hours >= 1 and low_hours >= expected - allowed_gap


def pick_higher(
    first_val, first_at: datetime | None, second_val, second_at: datetime | None
) -> tuple[float | None, datetime | None]:
    """Return the higher positive value; ties keep the first (earlier) timestamp."""
    a = usable(first_val)
    b = usable(second_val)
    if a is None:
        return b, (second_at if b is not None else None)
    if b is None or a >= b:
        return a, first_at
    return b, second_at


def running_high_from_bars(bars) -> tuple[float | None, datetime | None]:
    """Max positive high across chronologically ordered bars (earliest wins ties)."""
    running_high: float | None = None
    high_hour: datetime | None = None
    for bar in sorted(bars, key=lambda row: row["hour"]):
        high = usable(bar.get("high"))
        if high is not None and (running_high is None or high > running_high):
            running_high = high
            high_hour = bar["hour"]
    return running_high, high_hour


def resolve_low30_high(
    history: dict, minute: dict, price: float | None = None
) -> tuple[float | None, datetime | None, float | None, datetime | None]:
    """Combine 30d hourly and 2h minutes into (low30, low30_at, high, high_at)."""
    h_low = usable(history.get("low30"))
    m_low = usable(minute.get("low"))
    if h_low is None and m_low is None:
        return None, None, None, None
    price_val = usable(price)
    if m_low is not None and (h_low is None or m_low <= h_low):
        low30 = m_low
        low30_at = minute.get("low_at")
        high, high_at = pick_higher(
            minute.get("high_since_min_low"),
            minute.get("high_since_min_low_at"),
            price_val,
            minute.get("time"),
        )
    else:
        low30 = h_low
        low30_at = history.get("low30_at")
        high, high_at = pick_higher(
            history.get("high_since_low"),
            history.get("high_at"),
            minute.get("high_all"),
            minute.get("high_all_at"),
        )
        high, high_at = pick_higher(high, high_at, price_val, minute.get("time"))
    return low30, low30_at, high, high_at


def resolve_reference_high(
    symbol: str,
    cycle_ref: ReferenceHigh | None,
    *,
    low30: float | None = None,
    low30_at: datetime | None = None,
    high_30d: float | None = None,
    high_30d_at: datetime | None = None,
    price: float | None = None,
    price_at: datetime | None = None,
) -> ReferenceHigh | None:
    """Resolve rule v2.1 reference high: open cycle first, else 30d low30_at -> high."""
    if cycle_ref is not None and usable(cycle_ref.high) is not None:
        high, high_at = pick_higher(cycle_ref.high, cycle_ref.high_at, price, price_at)
        return ReferenceHigh(
            symbol=symbol,
            source="cycle",
            start_at=cycle_ref.start_at,
            high=high,
            high_at=high_at,
            low30=usable(low30),
            low30_at=low30_at,
            cycle_id=cycle_ref.cycle_id,
        )
    h30 = usable(high_30d)
    if h30 is None and usable(price) is None:
        return None
    high, high_at = pick_higher(h30, high_30d_at, price, price_at)
    if high is None:
        return None
    return ReferenceHigh(
        symbol=symbol,
        source="low30",
        start_at=low30_at,
        high=high,
        high_at=high_at,
        low30=usable(low30),
        low30_at=low30_at,
    )


async def read_open_cycle_highs(
    db,
    now: datetime,
    symbols=None,
    *,
    timeout: float | None = 4,
    venue: str = "okx",
) -> dict[str, ReferenceHigh]:
    """Read live running high for open up-cycles (hourly <= latest_pub + minutes)."""
    sym_arg = None
    if symbols is not None:
        sym_arg = sorted(set(symbols))
        if not sym_arg:
            return {}
    latest_pub = latest_published_hour(now)
    overlay_start = latest_pub + HOUR
    kwargs = {"timeout": timeout} if timeout is not None else {}
    sql = BINANCE_OPEN_CYCLE_HIGHS_SQL if venue == "binance" else OPEN_CYCLE_HIGHS_SQL
    rows = await db.fetch(sql, now, sym_arg, latest_pub, overlay_start, **kwargs)
    result: dict[str, ReferenceHigh] = {}
    for row in rows:
        sym = row["symbol"]
        high, high_at = pick_higher(
            row["hourly_high"],
            row["hourly_high_at"],
            row["minute_high"],
            row["minute_high_at"],
        )
        if high is None:
            continue
        result[sym] = ReferenceHigh(
            symbol=sym,
            source="cycle",
            start_at=row["start_at"],
            high=high,
            high_at=high_at,
            cycle_id=row["cycle_id"],
        )
    return result


async def read_low30_highs(
    db,
    now: datetime,
    symbols=None,
    *,
    timeout: float | None = 4,
    venue: str = "okx",
) -> dict[str, ReferenceHigh]:
    """Read 30d low30_at -> high fallback for symbols (bounded hourly + 2h minutes)."""
    sym_arg = None
    if symbols is not None:
        sym_arg = sorted(set(symbols))
        if not sym_arg:
            return {}
    end = floor_hour(now)
    start_30d = end - LOW_DAYS * 24 * HOUR
    min_start = end - 2 * HOUR
    kwargs = {"timeout": timeout} if timeout is not None else {}
    hourly_sql = (
        LOW30_BINANCE_HOURLY_HIGHS_SQL if venue == "binance" else LOW30_HOURLY_HIGHS_SQL
    )
    hourly_rows = await db.fetch(hourly_sql, start_30d, end, sym_arg, **kwargs)
    minute_rows = await db.fetch(
        LOW30_MINUTE_HIGHS_SQL, min_start, now, sym_arg, **kwargs
    )
    hourly_by_sym = {row["symbol"]: dict(row) for row in hourly_rows}
    minute_by_sym = {row["symbol"]: dict(row) for row in minute_rows}
    result: dict[str, ReferenceHigh] = {}
    if venue == "binance":
        candidate_syms = sorted(hourly_by_sym.keys())
    else:
        candidate_syms = sorted(hourly_by_sym.keys() | minute_by_sym.keys())
    for sym in candidate_syms:
        history = hourly_by_sym.get(sym, {})
        if venue == "binance" and not has_sufficient_low30_history(
            low_hours=int(history.get("low_hours") or 0),
            onboard_at=history.get("onboard_at"),
            as_of=now,
        ):
            continue
        low30, low30_at, high, high_at = resolve_low30_high(
            history, minute_by_sym.get(sym, {})
        )
        if high is None:
            continue
        result[sym] = ReferenceHigh(
            symbol=sym,
            source="low30",
            start_at=low30_at,
            high=high,
            high_at=high_at,
            low30=low30,
            low30_at=low30_at,
        )
    return result


async def read_reference_highs(
    db,
    now: datetime,
    symbols=None,
    *,
    timeout: float | None = 4,
    venue: str = "okx",
) -> dict[str, ReferenceHigh]:
    """Return rule v2.1 ReferenceHigh per symbol: open cycle first, else 30d low30."""
    if symbols is not None:
        sym_list = sorted(set(symbols))
        if not sym_list:
            return {}
    else:
        sym_list = None
    cycle_highs = await read_open_cycle_highs(
        db, now, sym_list, timeout=timeout, venue=venue
    )
    if sym_list is not None:
        missing = [sym for sym in sym_list if sym not in cycle_highs]
        if not missing:
            return cycle_highs
        fallback = await read_low30_highs(
            db, now, missing, timeout=timeout, venue=venue
        )
    else:
        fallback = await read_low30_highs(db, now, None, timeout=timeout, venue=venue)
    merged = dict(fallback)
    merged.update(cycle_highs)
    return merged

"""Durable, coalesced dependency ranges for source arrivals after calculation."""

from datetime import datetime, timedelta, timezone

from backend.storage.models import EVENT_TABLES, MarketEvent


def affected_range(event, now):
    """Include rolling lookbacks and the UTC-day CVD dependency."""
    minute = event.time.replace(second=0, microsecond=0)
    latest = now.replace(second=0, microsecond=0) - timedelta(minutes=1)
    if minute > latest - timedelta(minutes=1):
        return None
    table = EVENT_TABLES[type(event)]
    if table == "mark_index_prices":
        return None
    horizons = {
        "candles": 59,
        "open_interest": 5,
        "funding_rates": 540,
        "orderbook_snapshots": 2,
        "liquidations": 0,
    }
    end = (
        minute.replace(hour=0, minute=0) + timedelta(days=1, minutes=-1)
        if table == "trades"
        else minute + timedelta(minutes=horizons[table])
    )
    return minute, min(end, latest)


async def invalidate(connection, events):
    """Run in the source insert transaction; merge at most one range per symbol."""
    ranges = {}
    now = datetime.now(timezone.utc)
    for event in events:
        if not isinstance(event, MarketEvent):
            continue
        bounds = affected_range(event, now)
        if bounds:
            old = ranges.get(event.symbol, bounds)
            ranges[event.symbol] = min(old[0], bounds[0]), max(old[1], bounds[1])
    if ranges:
        # Intersect with calculated minutes inside the same source transaction.
        # A pre-collection REST history row must not manufacture feature rows.
        await connection.executemany(
            "INSERT INTO feature_invalidations (symbol, first_minute, last_minute) "
            "SELECT $1, min(time), max(time) FROM market_features_1m "
            "WHERE symbol=$1 AND time >= $2 AND time <= $3 "
            "HAVING count(*) > 0 ON CONFLICT (symbol) DO UPDATE SET "
            "first_minute=least(feature_invalidations.first_minute,"
            "EXCLUDED.first_minute), "
            "last_minute=greatest(feature_invalidations.last_minute,"
            "EXCLUDED.last_minute), "
            "generation=feature_invalidations.generation+1",
            [(symbol, *bounds) for symbol, bounds in ranges.items()],
        )

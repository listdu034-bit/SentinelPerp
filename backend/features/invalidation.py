"""Durable, coalesced dependency ranges for source arrivals after calculation."""

from datetime import datetime, timedelta, timezone

from backend.storage.models import EVENT_TABLES, LongShortRatio, MarketEvent

# Calculator finality is close+6m. Invalidate delayed account observations after
# 5m (one minute earlier), so final rows never rely on a bounded round duration.
FEATURE_FINAL_DELAY = timedelta(minutes=6)
LONG_SHORT_LATE_COMMIT_DELAY = FEATURE_FINAL_DELAY - timedelta(minutes=1)


def affected_range(event, now):
    """Include rolling lookbacks and the UTC-day CVD dependency."""
    latest = now.replace(second=0, microsecond=0) - timedelta(minutes=1)
    if isinstance(event, LongShortRatio):
        if now - event.receipt_timestamp <= LONG_SHORT_LATE_COMMIT_DELAY:
            return None
        start = event.receipt_timestamp.replace(second=0, microsecond=0)
        end = min(event.time + timedelta(minutes=30), latest)
        return (start, end) if start <= end else None
    minute = event.time.replace(second=0, microsecond=0)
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
    # Fresh wall time after the source INSERT, not transaction-start now().
    now = datetime.now(timezone.utc)
    for event in events:
        if not isinstance(event, (MarketEvent, LongShortRatio)):
            continue
        bounds = affected_range(event, now)
        if bounds:
            old = ranges.get(event.symbol, bounds)
            ranges[event.symbol] = min(old[0], bounds[0]), max(old[1], bounds[1])
    if ranges:
        # Intersect with calculated minutes inside the same source transaction.
        # A pre-collection REST history row must not manufacture feature rows.
        await connection.execute(
            "INSERT INTO feature_invalidations (symbol, first_minute, last_minute) "
            "SELECT r.symbol, min(f.time), max(f.time) "
            "FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) "
            "r(symbol, first_minute, last_minute) "
            "JOIN market_features_1m f ON f.symbol=r.symbol "
            "AND f.time >= r.first_minute AND f.time <= r.last_minute "
            "GROUP BY r.symbol ORDER BY r.symbol "
            "ON CONFLICT (symbol) DO UPDATE SET "
            "first_minute=least(feature_invalidations.first_minute,"
            "EXCLUDED.first_minute), "
            "last_minute=greatest(feature_invalidations.last_minute,"
            "EXCLUDED.last_minute), "
            "generation=feature_invalidations.generation+1",
            list(ranges),
            [bounds[0] for bounds in ranges.values()],
            [bounds[1] for bounds in ranges.values()],
        )

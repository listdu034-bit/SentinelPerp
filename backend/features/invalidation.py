"""Durable, coalesced dependency ranges for source arrivals after calculation."""

from datetime import datetime, timedelta, timezone

from backend.config.settings import get_settings
from backend.storage.models import (
    EVENT_TABLES,
    Liquidation,
    LongShortRatio,
    MarketEvent,
    MarkIndexCandle,
    Trade,
)

# Calculator finality is close+6m. Invalidate delayed account observations after
# 5m (one minute earlier), so final rows never rely on a bounded round duration.
FEATURE_FINAL_DELAY = timedelta(minutes=6)
FEATURE_HOLE_REPAIR_WINDOW = timedelta(minutes=60)
LATE_COMMIT_DELAY = FEATURE_FINAL_DELAY - timedelta(minutes=1)
LONG_SHORT_LATE_COMMIT_DELAY = LATE_COMMIT_DELAY
FEATURE_INVALIDATION_CHUNK_MINUTES = 60


def affected_range(event, now):
    """Full-row dependencies only; trades have a separate daily CVD queue."""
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
        "trades": 0,
        "candles": 59,
        "open_interest": 5,
        "funding_rates": 540,
        "orderbook_snapshots": 2,
        "liquidations": 0,
    }
    end = minute + timedelta(minutes=horizons[table])
    return minute, min(end, latest)


def trade_cvd_markers(events, now):
    """Accepted late trades coalesce independently per symbol and UTC day."""
    markers = {}
    for event in events:
        if not isinstance(event, Trade) or affected_range(event, now) is None:
            continue
        minute = event.time.astimezone(timezone.utc).replace(second=0, microsecond=0)
        day = minute.replace(hour=0, minute=0)
        start = minute + timedelta(minutes=1)
        if start < day + timedelta(days=1):
            key = event.symbol, day
            markers[key] = min(markers.get(key, start), start)
    return markers


INVALIDATION_TABLES = frozenset(
    {"feature_invalidations", "feature_invalidations_recent"}
)


def queue_table(table):
    if table not in INVALIDATION_TABLES:
        raise ValueError("Unknown feature invalidation table")
    return table


def split_ranges(ranges, boundary):
    """Inclusive minute ranges: history ends one minute before the boundary."""
    history, recent = {}, {}
    for symbol, (first, last) in ranges.items():
        if first < boundary:
            history[symbol] = first, min(last, boundary - timedelta(minutes=1))
        if last >= boundary:
            recent[symbol] = max(first, boundary), last
    return history, recent


async def acknowledge_range(connection, row, stop, table="feature_invalidations"):
    """CAS a completed prefix in one whitelisted lane, preserving concurrent work."""
    table = queue_table(table)
    await connection.execute(
        f"WITH removed AS (DELETE FROM {table} "
        "WHERE symbol=$1 AND first_minute=$2 AND last_minute <= $3 "
        "AND generation=$4 RETURNING 1) "
        f"UPDATE {table} SET first_minute=$3::timestamptz "
        "+ interval '1 minute' WHERE symbol=$1 AND first_minute=$2 "
        "AND generation=$4 AND NOT EXISTS (SELECT 1 FROM removed)",
        row["symbol"],
        row["first_minute"],
        stop,
        row["generation"],
    )


async def upsert_ranges(connection, table, ranges):
    table = queue_table(table)
    if not ranges:
        return
    # Keep intersection and the head-generation fence identical in both lanes.
    await connection.execute(
        f"INSERT INTO {table} (symbol, first_minute, last_minute) "
        "SELECT r.symbol, min(f.time), max(f.time) "
        "FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) "
        "r(symbol, first_minute, last_minute) "
        "JOIN market_features_1m f ON f.symbol=r.symbol "
        "AND f.time >= r.first_minute AND f.time <= r.last_minute "
        "GROUP BY r.symbol ORDER BY r.symbol "
        "ON CONFLICT (symbol) DO UPDATE SET "
        f"first_minute=least({table}.first_minute,EXCLUDED.first_minute), "
        f"last_minute=greatest({table}.last_minute,EXCLUDED.last_minute), "
        "generation=CASE WHEN EXCLUDED.first_minute <= least("
        f"{table}.last_minute,{table}.first_minute "
        f"+ interval '{FEATURE_INVALIDATION_CHUNK_MINUTES - 1} minutes') "
        f"THEN {table}.generation+1 ELSE {table}.generation END",
        list(ranges),
        [bounds[0] for bounds in ranges.values()],
        [bounds[1] for bounds in ranges.values()],
    )


async def invalidate_liquidations(connection, keys):
    """One existing feature minute per late liquidation. Do not merge them."""
    keys = sorted(keys)
    if not keys:
        return
    await connection.execute(
        "INSERT INTO liquidation_feature_invalidations(time,symbol) "
        "SELECT f.time,f.symbol FROM "
        "unnest($1::timestamptz[],$2::text[]) r(time,symbol) "
        "JOIN market_features_1m f ON f.time=r.time AND f.symbol=r.symbol "
        "ORDER BY f.time,f.symbol "
        "ON CONFLICT(time,symbol) DO UPDATE SET "
        "generation=liquidation_feature_invalidations.generation+1",
        [key[0] for key in keys],
        [key[1] for key in keys],
    )


async def invalidate(connection, events):
    """Run in the source insert transaction; merge at most one range per symbol."""
    events = list(events)
    ranges = {}
    liquidations = set()
    # Fresh wall time after the source INSERT, not transaction-start now().
    now = datetime.now(timezone.utc)
    for event in events:
        if not isinstance(event, (MarketEvent, LongShortRatio)):
            continue
        bounds = affected_range(event, now)
        if not bounds:
            continue
        if isinstance(event, Liquidation):
            liquidations.add((bounds[0], event.symbol))
            continue
        old = ranges.get(event.symbol, bounds)
        ranges[event.symbol] = min(old[0], bounds[0]), max(old[1], bounds[1])
    if ranges:
        boundary = now.replace(second=0, microsecond=0) - timedelta(
            hours=get_settings().feature_invalidation_recent_hours
        )
        history, recent = split_ranges(ranges, boundary)
        # Fixed lock order for cross-boundary writers and the manual split.
        await upsert_ranges(connection, "feature_invalidations", history)
        await upsert_ranges(connection, "feature_invalidations_recent", recent)
    if liquidations:
        await invalidate_liquidations(connection, liquidations)

    markers = trade_cvd_markers(events, now)
    if markers:
        keys = sorted(markers)
        await connection.execute(
            "INSERT INTO feature_cvd_invalidations(symbol,day,from_minute) "
            "SELECT r.symbol,r.day,r.from_minute FROM "
            "unnest($1::text[],$2::timestamptz[],$3::timestamptz[]) "
            "r(symbol,day,from_minute) WHERE EXISTS ("
            "SELECT 1 FROM market_features_1m f WHERE f.symbol=r.symbol "
            "AND f.time >= r.from_minute AND f.time < r.day+interval '24 hours') "
            "AND NOT EXISTS (SELECT 1 FROM collection_modes cm "
            "WHERE cm.symbol=r.symbol "
            "AND cm.valid_from<=r.from_minute-interval '1 minute' "
            "AND (cm.valid_to IS NULL OR "
            "r.from_minute-interval '1 minute'<cm.valid_to)) "
            "ORDER BY r.symbol,r.day ON CONFLICT(symbol,day) DO UPDATE SET "
            "from_minute=least(feature_cvd_invalidations.from_minute,"
            "EXCLUDED.from_minute),generation=feature_cvd_invalidations.generation+1",
            [key[0] for key in keys],
            [key[1] for key in keys],
            [markers[key] for key in keys],
        )


async def invalidate_basis(connection, events):
    """Accepted inserts only; exact opted-in MISSING minutes, never merged ranges.

    Use fresh post-INSERT wall time, not receipt time or transaction-start now().
    The separate minute queue prevents a gap between two eligible minutes from
    dragging pre-step NULL or already VALID/INVALID features into recomputation.
    """
    now = datetime.now(timezone.utc)
    late = sorted(
        {
            (e.time, e.symbol)
            for e in events
            if isinstance(e, MarkIndexCandle)
            and now > e.time + timedelta(minutes=1) + LATE_COMMIT_DELAY
        }
    )
    if not late:
        return
    await connection.execute(
        "INSERT INTO basis_feature_invalidations(time,symbol) "
        "SELECT f.time,f.symbol FROM "
        "unnest($1::timestamptz[],$2::text[]) r(time,symbol) "
        "JOIN market_features_1m f ON f.time=r.time AND f.symbol=r.symbol "
        "WHERE f.basis_status='MISSING' ORDER BY f.time,f.symbol "
        "ON CONFLICT(time,symbol) DO UPDATE SET "
        "generation=basis_feature_invalidations.generation+1",
        [key[0] for key in late],
        [key[1] for key in late],
    )


async def invalidate_basis_revisions(connection, keys):
    """Only first revision claims can dispute a previously VALID minute."""
    keys = sorted(set(keys))
    if not keys:
        return
    await connection.execute(
        "INSERT INTO basis_feature_invalidations(time,symbol) "
        "SELECT f.time,f.symbol FROM "
        "unnest($1::timestamptz[],$2::text[]) r(time,symbol) "
        "JOIN market_features_1m f ON f.time=r.time AND f.symbol=r.symbol "
        "WHERE f.basis_status='VALID' ORDER BY f.time,f.symbol "
        "ON CONFLICT(time,symbol) DO UPDATE SET "
        "generation=basis_feature_invalidations.generation+1",
        [key[0] for key in keys],
        [key[1] for key in keys],
    )

"""The shared two-query rolling read used by public rolls and rule snapshots."""

from datetime import timedelta

from backend.features.rolling import (
    FUNDING_PERCENTILE_MINUTES,
    FUNDING_QUERY,
    ROLLING_QUERY,
    rolling,
)


async def read_rolling(db, symbol, start, end, windows, now, settings):
    rows = await db.fetch(
        ROLLING_QUERY, symbol, start - timedelta(minutes=max(windows)), end
    )
    funding = await db.fetch(
        FUNDING_QUERY,
        symbol,
        start - timedelta(minutes=FUNDING_PERCENTILE_MINUTES - 1),
        end,
    )
    result = rolling(
        rows,
        windows,
        start,
        end,
        now,
        funding_rows=funding,
        depth_change_min_base_usd=settings.depth_change_min_base_usd,
    )
    for row in result:
        row.symbol = symbol
    return result

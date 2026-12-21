"""Route minute candles to raw storage and longer bars to retained views."""

from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Request

from backend.api.dependencies import Symbol, TimeRange, filters, get_db
from backend.api.pagination import Page, Params, query_page
from backend.api.pipeline import request_venue
from backend.api.schemas import CandleResponse

router = APIRouter()

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ROLLUP_STEPS: dict[str, tuple[timedelta, str]] = {
    "5m": (timedelta(minutes=5), "5 minutes"),
    "1h": (timedelta(hours=1), "1 hour"),
    "1d": (timedelta(days=1), "1 day"),
}


def _ceil_bucket(ts: datetime, step: timedelta) -> datetime:
    """Smallest bucket boundary >= ts (exact IFF pushdown for time_bucket)."""
    utc = ts.astimezone(timezone.utc)
    offset = utc - _EPOCH
    rem = offset % step
    return utc if rem == timedelta(0) else utc + (step - rem)


def build_candles_query(
    symbol: str,
    interval: Literal["1m", "5m", "1h", "1d"],
    bounds: TimeRange,
    *,
    venue: str = "okx",
) -> tuple[str, list]:
    """Build candle SQL; push time bounds into bn_kline_1m chunks on Binance rollups."""
    if venue == "binance" and interval != "1m":
        step, pg_interval = _ROLLUP_STEPS[interval]
        args: list = [symbol]
        clauses = ["symbol = $1", "interval = '1m'"]
        if bounds.start is not None:
            args.append(_ceil_bucket(bounds.start, step))
            clauses.append(f"time >= ${len(args)}")
        if bounds.end is not None:
            args.append(_ceil_bucket(bounds.end, step))
            clauses.append(f"time < ${len(args)}")
        where = " AND ".join(clauses)
        return (
            f"SELECT public.time_bucket(INTERVAL '{pg_interval}', time) AS time, "
            f"exchange, symbol, public.first(open, time) AS open, "
            f"max(high) AS high, min(low) AS low, "
            f"public.last(close, time) AS close, sum(volume) AS volume, "
            f"'{interval}' AS interval "
            f"FROM candles WHERE {where} "
            f"GROUP BY 1, exchange, symbol "
            f"ORDER BY time DESC, exchange",
            args,
        )

    table = {
        "1m": "candles",
        "5m": "candles_5m",
        "1h": "candles_1h",
        "1d": "candles_1d",
    }[interval]
    where, args = filters(
        symbol, bounds, **({"interval": "1m"} if interval == "1m" else {})
    )
    projection = "*" if interval == "1m" else f"*, '{interval}' AS interval"
    return (
        f"SELECT {projection} FROM {table} WHERE {where} ORDER BY time DESC, exchange",
        args,
    )


@router.get("/candles/{symbol}", response_model=Page[CandleResponse])
async def history(
    request: Request,
    symbol: Symbol,
    interval: Literal["1m", "5m", "1h", "1d"] = "1m",
    bounds: TimeRange = Depends(),
    params: Params = Depends(),
    db=Depends(get_db),
):
    """Read retained OHLCV, newest first; aggregates follow DB refresh policy."""
    venue = request_venue(request)
    query, args = build_candles_query(symbol, interval, bounds, venue=venue)
    return await query_page(db, query, args, params)

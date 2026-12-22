"""M2 feature endpoints."""

from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime

from backend.api.dependencies import Symbol, TimeRange, get_db
from backend.config.settings import Settings, get_settings
from backend.features.models import MarketFeature1Min
from backend.features.rolling import RollingFeature, parse_windows
from backend.features.rolling import bounds as rolling_bounds
from backend.features.rolling_read import read_rolling

router = APIRouter()
DB = Annotated[object, Depends(get_db)]


@router.get("/features/{symbol}", response_model=list[MarketFeature1Min])
async def features(
    symbol: Symbol,
    db: DB,
    bounds: Annotated[TimeRange, Depends()],
    limit: int = Query(1000, ge=1, le=10000),
    min_quality: float = Query(0, ge=0, le=1),
    only_final: bool = False,
):
    """Latest minute features; inclusive start / exclusive end, UTC aware."""
    clauses = ["symbol=$1"]
    params: list[object] = [symbol]
    if bounds.start is not None:
        params.append(bounds.start)
        clauses.append(f"time >= ${len(params)}")
    if bounds.end is not None:
        params.append(bounds.end)
        clauses.append(f"time < ${len(params)}")
    params.append(min_quality)
    clauses.append(f"quality >= ${len(params)}")
    if only_final:
        clauses.append("is_final")
    params.append(limit)
    rows = await db.fetch(
        f"SELECT * FROM market_features_1m WHERE {' AND '.join(clauses)} "
        f"ORDER BY time DESC LIMIT ${len(params)}",
        *params,
    )
    return [
        {k: v for k, v in dict(row).items() if k in MarketFeature1Min.model_fields}
        for row in rows
    ]


@router.get(
    "/features/{symbol}/rolling",
    response_model=list[RollingFeature],
    response_model_exclude_unset=True,
)
async def rolling_features(
    symbol: Symbol,
    db: DB,
    start: AwareDatetime,
    end: AwareDatetime,
    windows: str = Query("15m,1h,6h,24h,72h", max_length=100),
    settings: Settings = Depends(get_settings),
):
    """Inclusive output range, one symbol, at most 24h; no storage or raw reads."""
    try:
        start, end = rolling_bounds(start, end)
        selected = parse_windows(windows)
    except ValueError as error:
        raise HTTPException(422, str(error)) from error
    return await read_rolling(
        db, symbol, start, end, selected, datetime.now(timezone.utc), settings
    )

"""Quality incidents and grouped counts."""

from typing import Literal

from fastapi import APIRouter, Depends, Request

from backend.api.dependencies import TimeRange, filters, get_db, get_redis
from backend.api.pagination import Page, Params, query_page
from backend.api.pipeline import request_venue
from backend.api.quality_overview import quality_overview
from backend.api.schemas import QualityLogResponse, QualityOverview

router = APIRouter()


@router.get("/quality/logs", response_model=Page[QualityLogResponse])
async def logs(
    symbol: str | None = None,
    issue_type: str | None = None,
    severity: Literal["warning", "error"] | None = None,
    data_type: str | None = None,
    hide_trade_silence: bool = False,
    bounds: TimeRange = Depends(),
    params: Params = Depends(),
    db=Depends(get_db),
):
    """Combine optional filters; preserve structured incident details."""
    options = dict(issue_type=issue_type, severity=severity)
    if data_type is not None:
        options["data_type"] = data_type
    where, args = filters(symbol, bounds, **options)
    if hide_trade_silence:
        where += (
            " AND NOT (data_type='trade' AND issue_type='staleness' "
            "AND coalesce(details ? 'silence_seconds',false))"
        )
    return await query_page(
        db,
        f"SELECT * FROM quality_logs WHERE {where} ORDER BY time DESC, event_id DESC",
        args,
        params,
    )


@router.get("/quality/overview", response_model=QualityOverview)
async def overview(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    venue = request_venue(request)
    if venue == "binance":
        return await quality_overview(db, redis, venue="binance")
    return await quality_overview(db, redis)


@router.get("/quality/summary")
async def summary(bounds: TimeRange = Depends(), db=Depends(get_db)):
    """Count incidents by symbol and issue type over the selected time window."""
    where, args = filters(None, bounds)
    rows = await db.fetch(
        f"SELECT data_type, symbol, issue_type, count(*) AS count "
        f"FROM quality_logs WHERE {where} "
        "GROUP BY data_type, symbol, issue_type ORDER BY symbol, issue_type",
        *args,
    )
    by_symbol, by_issue, integrity = {}, {}, {}
    for row in rows:
        if row.get("data_type") == "integrity":
            integrity[row["issue_type"]] = (
                integrity.get(row["issue_type"], 0) + row["count"]
            )
            continue
        by_symbol[row["symbol"]] = by_symbol.get(row["symbol"], 0) + row["count"]
        by_issue[row["issue_type"]] = by_issue.get(row["issue_type"], 0) + row["count"]
    return {"by_symbol": by_symbol, "by_issue_type": by_issue, "integrity": integrity}

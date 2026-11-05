"""Paginated mark/index price history."""

from fastapi import APIRouter, Depends

from backend.api.dependencies import Symbol, TimeRange, filters, get_db
from backend.api.pagination import Page, Params, query_page
from backend.api.schemas import MarkIndexPriceResponse

router = APIRouter()


@router.get("/mark-index/{symbol}", response_model=Page[MarkIndexPriceResponse])
async def history(
    symbol: Symbol,
    bounds: TimeRange = Depends(),
    params: Params = Depends(),
    db=Depends(get_db),
):
    """Return newest observations first; time bounds use [start, end)."""
    where, args = filters(symbol, bounds)
    return await query_page(
        db,
        f"SELECT * FROM mark_index_prices WHERE {where} ORDER BY time DESC, exchange",
        args,
        params,
    )

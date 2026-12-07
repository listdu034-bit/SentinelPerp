"""Authenticated collection intent; activation is deliberately delayed."""

from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from backend.api.dependencies import Symbol, get_db
from backend.storage.collection_modes import QUERY, candles_only, reference, switch

router = APIRouter(prefix="/collection/modes")
DB = Annotated[object, Depends(get_db)]


class ModeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["full", "reference", "candles_only"]
    note: str | None = Field(None, max_length=1000)


@router.get("")
async def modes(db: DB):
    now = datetime.now(timezone.utc)
    rows = await db.fetch(QUERY + " ORDER BY valid_from DESC")
    symbols = sorted({r["symbol"] for r in rows if reference(rows, r["symbol"], now)})
    candles = sorted(
        {r["symbol"] for r in rows if candles_only(rows, r["symbol"], now)}
    )
    return {
        "time": now,
        "reference_symbols": symbols,
        "candles_only_symbols": candles,
        "current": [
            dict(r)
            for r in rows
            if r["symbol"] in symbols
            and r["valid_from"] <= now
            and (r["valid_to"] is None or now < r["valid_to"])
        ],
        "history": rows[:50],
    }


@router.put("/{symbol}")
async def put_mode(symbol: Symbol, body: ModeRequest, db: DB):
    try:
        return await switch(db, symbol, body.mode, body.note)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error

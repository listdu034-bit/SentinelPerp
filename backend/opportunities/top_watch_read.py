"""Read the last 30 days of paper signals and their outcomes."""

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

Result = Literal["win", "lose", "neither"]


class Signal(BaseModel):
    id: int
    symbol: str
    signal_at: datetime
    price: float
    climax_at: datetime
    rise: float
    vol_x: float
    sl60: float
    ll60: float
    buy5: float
    sell5: float
    obi5: float
    long5: float
    short5: float
    high_since_start: float
    resolved_at: datetime | None
    result: Result | None
    ret_24h: float | None
    max_up: float | None
    max_down: float | None


class Tally(BaseModel):
    n: int
    resolved: int
    win: int
    lose: int
    neither: int
    mean_short_return_24h: float | None


class TopWatch(BaseModel):
    signals: list[Signal]
    tally: Tally


async def read_top_watch(db, now):
    rows = await db.fetch(
        "SELECT * FROM top_watch_signals WHERE signal_at BETWEEN $1 AND $2 "
        "ORDER BY signal_at DESC, id DESC",
        now - timedelta(days=30),
        now,
    )
    signals = [Signal.model_validate(dict(row)) for row in rows]
    resolved = [signal for signal in signals if signal.resolved_at is not None]
    returns = [signal.ret_24h for signal in resolved if signal.ret_24h is not None]
    return TopWatch(
        signals=signals,
        tally=Tally(
            n=len(signals),
            resolved=len(resolved),
            win=sum(signal.result == "win" for signal in resolved),
            lose=sum(signal.result == "lose" for signal in resolved),
            neither=sum(signal.result == "neither" for signal in resolved),
            mean_short_return_24h=-sum(returns) / len(returns) if returns else None,
        ),
    )

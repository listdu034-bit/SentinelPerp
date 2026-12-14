"""Project the confirmed phase using the latest available minute close."""

from datetime import datetime, timedelta
from math import isfinite
from typing import Literal

from pydantic import BaseModel

from backend.opportunities.phase import Phase

LivePhase = Phase | Literal["ended", "unknown"]
MAX_MINUTE_AGE = timedelta(minutes=5)


class Live(BaseModel):
    phase: LivePhase = "unknown"
    price: float | None = None
    drawdown: float | None = None
    x: float | None = None
    changed: bool = False
    at: datetime | None = None


def evaluate_live(row, price, at, now):
    if (
        at is None
        or not now - MAX_MINUTE_AGE <= at <= now
        or price is None
        or not isfinite(price)
        or price <= 0
    ):
        return Live()

    if row is None or (row.phase is None and row.base_next is None):
        return Live(price=price, at=at)

    if row.launch_bar is not None:
        if not row.base or not row.peak_close:
            return Live(price=price, at=at)
        base = row.base
        peak = max(row.peak_close, price)
        drawdown = price / peak - 1
        if price <= 1.1 * base:
            phase = "ended"
        elif price > 0.85 * peak:
            phase = "rally"
        elif price > 0.7 * peak:
            phase = "pullback"
        else:
            phase = "decline"
    else:
        base = row.base_next
        drawdown = None
        phase = (
            "launch"
            if base and price >= 1.3 * base and row.above is not True
            else "range"
        )
    return Live(
        phase=phase,
        price=price,
        drawdown=drawdown,
        x=price / base if base else None,
        changed=phase != row.phase,
        at=at,
    )

"""Models and queries for the daily phase views."""

from collections import Counter
from datetime import datetime
from typing import Literal, get_args

from pydantic import BaseModel

from backend.opportunities.phase import Phase

LATEST_SQL = """
SELECT * FROM phase_days WHERE bar_open=(SELECT max(bar_open) FROM phase_days)
ORDER BY symbol
"""


class PhaseRow(BaseModel):
    symbol: str
    bar_open: datetime
    status: Literal["ready", "insufficient"]
    phase: Phase | None
    close: float | None
    base: float | None
    price_x: float | None
    launch_bar: datetime | None
    day_in_cycle: int | None
    peak_bar: datetime | None
    peak_close: float | None
    days_since_peak: int | None
    drawdown: float | None
    doubled: bool | None
    vol_x: float | None
    range30: float | None
    vshrink: float | None
    oi30: float | None
    oi_usd: float | None
    oi_vs_launch: float | None
    oi_vs_peak: float | None
    ls: float | None
    ls_pre: float | None
    tp: float | None
    tp_pre: float | None
    fund_1d: float | None
    fund_14d: float | None


class PhaseRun(BaseModel):
    bar_open: datetime
    started_at: datetime
    finished_at: datetime | None
    status: Literal["running", "ok", "partial", "failed"]


class Phases(BaseModel):
    bar_open: datetime | None
    run: PhaseRun | None
    counts: dict[str, int]
    rows: list[PhaseRow]


class PhaseHistory(BaseModel):
    symbol: str
    rows: list[PhaseRow]


async def latest_phases(db):
    return [PhaseRow(**dict(row)) for row in await db.fetch(LATEST_SQL, timeout=4)]


async def read_phases(db):
    async with db.transaction(isolation="repeatable_read", readonly=True):
        rows = await latest_phases(db)
        run = await db.fetchrow(
            """SELECT bar_open, status, started_at, finished_at FROM phase_runs
               ORDER BY bar_open DESC, id DESC LIMIT 1""",
            timeout=4,
        )
    counts = Counter(row.phase or "insufficient" for row in rows)
    return Phases(
        bar_open=rows[0].bar_open if rows else None,
        run=PhaseRun(**dict(run)) if run else None,
        counts={phase: counts[phase] for phase in (*get_args(Phase), "insufficient")},
        rows=rows,
    )


async def read_history(db, symbol):
    rows = await db.fetch(
        "SELECT * FROM phase_days WHERE symbol=$1 ORDER BY bar_open DESC LIMIT 90",
        symbol,
        timeout=4,
    )
    return PhaseHistory(symbol=symbol, rows=[PhaseRow(**dict(row)) for row in rows])

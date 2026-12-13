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


async def read_history(db, symbol, days=90):
    rows = await db.fetch(
        "SELECT * FROM phase_days WHERE symbol=$1 ORDER BY bar_open DESC LIMIT $2",
        symbol,
        days,
        timeout=4,
    )
    return PhaseHistory(symbol=symbol, rows=[PhaseRow(**dict(row)) for row in rows])


class CycleRow(BaseModel):
    symbol: str
    launch_bar: datetime
    base: float
    peak_bar: datetime
    peak_close: float
    peak_x: float
    days_to_peak: int
    first_pullback_bar: datetime | None
    first_decline_bar: datetime | None
    max_drawdown: float
    end_bar: datetime | None
    end_reason: Literal["base", "time"] | None
    status: Literal["open", "closed"]
    doubled: bool
    days: int
    dz_range30: float | None
    dz_vshrink: float | None
    dz_oi30: float | None
    dz_ls: float | None
    dz_tp: float | None
    dz_fund14: float | None
    l_vol_x: float | None
    l_oi_vs_launch: float | None
    l_ls: float | None
    l_ls_pre: float | None
    l_tp: float | None
    l_tp_pre: float | None
    l_fund_1d: float | None
    p_price_x: float | None
    p_oi_vs_launch: float | None
    p_vol_x: float | None
    p_ls: float | None
    p_tp: float | None
    p_fund_1d: float | None
    d_drawdown: float | None
    d_oi_vs_peak: float | None
    d_ls: float | None
    d_tp: float | None


class CycleSummary(BaseModel):
    count: int
    doubled: int
    open: int
    median_days_to_peak: float | None
    median_peak_x: float | None
    history_from: datetime | None


class Cycles(BaseModel):
    rows: list[CycleRow]
    summary: CycleSummary


CYCLE_FILTER = """
WHERE ($1::text IS NULL OR status=$1) AND ($2::boolean IS NULL OR doubled=$2)
"""


async def read_cycles(db, status, doubled, limit):
    async with db.transaction(isolation="repeatable_read", readonly=True):
        rows = await db.fetch(
            "SELECT * FROM phase_cycles "
            + CYCLE_FILTER
            + "ORDER BY launch_bar DESC, symbol LIMIT $3",
            status,
            doubled,
            limit,
            timeout=4,
        )
        summary = await db.fetchrow(
            """SELECT count(*) AS count,
                      count(*) FILTER (WHERE doubled) AS doubled,
                      count(*) FILTER (WHERE status='open') AS open,
                      percentile_cont(0.5) WITHIN GROUP (ORDER BY days_to_peak)
                          AS median_days_to_peak,
                      percentile_cont(0.5) WITHIN GROUP (ORDER BY peak_x)
                          AS median_peak_x,
                      (SELECT min(bar_open) FROM phase_days) AS history_from
               FROM phase_cycles """
            + CYCLE_FILTER,
            status,
            doubled,
            timeout=4,
        )
    return Cycles(
        rows=[CycleRow(**dict(row)) for row in rows],
        summary=CycleSummary(**dict(summary)),
    )

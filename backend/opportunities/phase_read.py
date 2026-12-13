"""Models and queries for the daily phase views."""

from collections import Counter
from datetime import datetime, timezone
from typing import Literal, get_args

from pydantic import BaseModel

from backend.opportunities.phase import Phase
from backend.opportunities.phase_live import Live, evaluate_live

LATEST_SQL = """
SELECT DISTINCT ON (symbol) * FROM phase_days ORDER BY symbol, bar_open DESC
"""
LIVE_MINUTE_SQL = """
SELECT DISTINCT ON (symbol) symbol, price_close, time
FROM market_features_1m
WHERE time >= $1::timestamptz - interval '5 minutes' AND time <= $1
    AND price_close IS NOT NULL
ORDER BY symbol, time DESC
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
    base_next: float | None = None
    above: bool | None = None
    live: Live | None = None


class PhaseRun(BaseModel):
    bar_open: datetime
    started_at: datetime
    finished_at: datetime | None
    status: Literal["running", "ok", "partial", "failed"]


class Phases(BaseModel):
    bar_open: datetime | None
    run: PhaseRun | None
    counts: dict[str, int]
    confirmed_counts: dict[str, int]
    rows: list[PhaseRow]


class PhaseHistory(BaseModel):
    symbol: str
    rows: list[PhaseRow]


async def attach_live(db, rows, now):
    if not rows:
        return
    minutes = {
        row["symbol"]: (row["price_close"], row["time"])
        for row in await db.fetch(LIVE_MINUTE_SQL, now, timeout=4)
    }
    for row in rows:
        row.live = evaluate_live(row, *minutes.get(row.symbol, (None, None)), now)


async def latest_phases(db, now):
    rows = [PhaseRow(**dict(row)) for row in await db.fetch(LATEST_SQL, timeout=4)]
    await attach_live(db, rows, now)
    return rows


async def read_phases(db):
    now = datetime.now(timezone.utc)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        rows = await latest_phases(db, now)
        run = await db.fetchrow(
            """SELECT bar_open, status, started_at, finished_at FROM phase_runs
               ORDER BY bar_open DESC, id DESC LIMIT 1""",
            timeout=4,
        )
    confirmed = Counter(row.phase or "insufficient" for row in rows)
    live = Counter(row.live.phase for row in rows)
    return Phases(
        bar_open=max((row.bar_open for row in rows), default=None),
        run=PhaseRun(**dict(run)) if run else None,
        counts={phase: live[phase] for phase in (*get_args(Phase), "ended", "unknown")},
        confirmed_counts={
            phase: confirmed[phase] for phase in (*get_args(Phase), "insufficient")
        },
        rows=rows,
    )


async def read_history(db, symbol, days=60):
    rows = await db.fetch(
        "SELECT * FROM phase_days WHERE symbol=$1 ORDER BY bar_open DESC LIMIT $2",
        symbol,
        days,
        timeout=4,
    )
    days = [PhaseRow(**dict(row)) for row in rows]
    await attach_live(db, days[:1], datetime.now(timezone.utc))
    return PhaseHistory(symbol=symbol, rows=days)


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
    live: Live | None = None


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
        cycles = [CycleRow(**dict(row)) for row in rows]
        if any(cycle.status == "open" for cycle in cycles):
            phases = {
                row.symbol: row
                for row in await latest_phases(db, datetime.now(timezone.utc))
            }
            for cycle in cycles:
                if cycle.status == "open":
                    row = phases.get(cycle.symbol)
                    cycle.live = (
                        row.live
                        if row and row.launch_bar == cycle.launch_bar
                        else Live()
                    )
    return Cycles(
        rows=cycles,
        summary=CycleSummary(**dict(summary)),
    )

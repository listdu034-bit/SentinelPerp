"""Read the published minute snapshot and signal events."""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pydantic import BaseModel

from backend.opportunities.top_warning import (
    HISTORY_DAYS,
    RETAIL_FLOOR,
    RETAIL_MULTIPLE,
    TOP_FRACTION,
)
from backend.opportunities.top_warning_live import FRESHNESS

BEIJING = ZoneInfo("Asia/Shanghai")
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"
LIVE_SQL = """
SELECT l.*, e.lit_at, e.price AS event_price
FROM top_warning_live l
LEFT JOIN top_warning_events e ON e.symbol = l.symbol AND e.cleared_at IS NULL
WHERE l.updated_at >= $1 AND l.minute_at >= $1
  AND l.state IN ('pump', 'half', 'lit')
ORDER BY l.symbol
"""
HISTORY_SQL = """
SELECT e.symbol, e.lit_at, e.cleared_at, e.price AS price,
       day1.price_close AS price_1d, day3.price_close AS price_3d,
       day7.price_close AS price_7d
FROM top_warning_events e
LEFT JOIN market_features_1m day1
    ON day1.symbol = e.symbol AND day1.time = e.lit_at + INTERVAL '24 hours'
    AND day1.time >= $1::timestamptz + INTERVAL '24 hours'
    AND day1.time < $2
LEFT JOIN market_features_1m day3
    ON day3.symbol = e.symbol AND day3.time = e.lit_at + INTERVAL '72 hours'
    AND day3.time >= $1::timestamptz + INTERVAL '72 hours'
    AND day3.time < $2
LEFT JOIN market_features_1m day7
    ON day7.symbol = e.symbol AND day7.time = e.lit_at + INTERVAL '168 hours'
    AND day7.time >= $1::timestamptz + INTERVAL '168 hours'
    AND day7.time < $2
WHERE e.lit_at BETWEEN $1 AND $2
ORDER BY e.lit_at DESC, e.symbol
"""


class Run(BaseModel):
    status: str
    finished_at: datetime | None
    next_at: datetime


class DayRow(BaseModel):
    symbol: str
    date: str
    close: float


class Lit(DayRow):
    lit_at: datetime | None = None
    first: bool
    rise: float
    ls_min: float
    ls: float
    ls_multiple: float
    tp_max: float
    tp: float
    tp_drop: float
    since: float | None


class Condition(BaseModel):
    current: float | None
    needed: float | None
    met: bool


class Watch(DayRow):
    state: str = "pump"
    ls: float | None = None
    tp: float | None = None
    ls_min: float | None = None
    tp_max: float | None = None
    rise: float
    retail: Condition
    top: Condition


class History(DayRow):
    lit_at: datetime | None = None
    cleared_at: datetime | None = None
    change_1d: float | None
    change_3d: float | None
    change_7d: float | None


class TopWarnings(BaseModel):
    bar_open: datetime | None
    bar_close: datetime | None
    run: Run
    lit: list[Lit]
    watch: list[Watch]
    history: list[History]


def change(price, close):
    return price / close - 1 if price is not None else None


def day_row(row, at):
    return dict(
        symbol=row["symbol"],
        close=row["price"],
        date=at.astimezone(BEIJING).date().isoformat(),
    )


def watch_row(row, rise):
    ls, ls_min, tp, tp_max = (row[key] for key in ("ls", "ls_min", "tp", "tp_max"))
    retail = max(RETAIL_FLOOR, RETAIL_MULTIPLE * ls_min) if ls_min is not None else None
    top = TOP_FRACTION * tp_max if tp_max is not None else None
    return Watch(
        **day_row(row, row["minute_at"]),
        state=row["state"],
        ls=ls,
        tp=tp,
        ls_min=ls_min,
        tp_max=tp_max,
        rise=rise,
        retail=Condition(
            current=ls,
            needed=retail,
            met=ls is not None and retail is not None and ls >= retail,
        ),
        top=Condition(
            current=tp, needed=top, met=tp is not None and top is not None and tp <= top
        ),
    )


def proximity(watch):
    retail, top = watch.retail, watch.top
    if any(
        value is None
        for value in (retail.current, retail.needed, top.current, top.needed)
    ):
        return -1.0
    return min(1, retail.current / retail.needed) + min(1, top.needed / top.current)


async def read_top_warnings(db, now, *, include_history=True):
    minute = now.replace(second=0, microsecond=0)
    next_at = minute.replace(second=45)
    if next_at <= now:
        next_at += timedelta(minutes=1)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        finished = await db.fetchval("SELECT max(updated_at) FROM top_warning_live")
        rows = await db.fetch(LIVE_SQL, now - FRESHNESS)
        history = (
            await db.fetch(HISTORY_SQL, now - timedelta(days=HISTORY_DAYS), minute)
            if include_history
            else []
        )

    lit, watch = [], []
    for row in rows:
        rise = change(row["price"], row["low30"])
        if row["state"] == "lit":
            lit_at = row["lit_at"]
            lit.append(
                Lit(
                    **day_row(row, lit_at),
                    lit_at=lit_at,
                    first=lit_at == row["updated_at"].replace(second=0, microsecond=0),
                    rise=rise,
                    ls_min=row["ls_min"],
                    ls=row["ls"],
                    ls_multiple=row["ls"] / row["ls_min"],
                    tp_max=row["tp_max"],
                    tp=row["tp"],
                    tp_drop=1 - row["tp"] / row["tp_max"],
                    since=change(row["price"], row["event_price"]),
                )
            )
        else:
            watch.append(watch_row(row, rise))
    lit.sort(key=lambda row: row.lit_at, reverse=True)
    watch.sort(key=proximity, reverse=True)
    status = (
        "waiting"
        if finished is None
        else ("stale" if finished < now - FRESHNESS else "ok")
    )
    return TopWarnings(
        bar_open=None,
        bar_close=finished,
        run=Run(status=status, finished_at=finished, next_at=next_at),
        lit=lit,
        watch=watch,
        history=[
            History(
                **day_row(row, row["lit_at"]),
                lit_at=row["lit_at"],
                cleared_at=row["cleared_at"],
                **{
                    f"change_{days}d": change(row[f"price_{days}d"], row["price"])
                    for days in (1, 3, 7)
                },
            )
            for row in history
        ],
    )

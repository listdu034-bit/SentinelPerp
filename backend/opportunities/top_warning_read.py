"""Read-only view for the opportunity page's daily watch tab."""

from datetime import datetime
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field

from backend.opportunities.top_warning import (
    DAY,
    HISTORY_DAYS,
    LIT_DAYS,
    RETAIL_FLOOR,
    RETAIL_MULTIPLE,
    SCHEDULE,
    TOP_FRACTION,
    latest_bar,
    slot,
)

STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"
BEIJING = ZoneInfo("Asia/Shanghai")
RUN_SQL = """
SELECT bar_open, status, finished_at FROM top_warning_runs
WHERE bar_open <= $1
ORDER BY bar_open DESC, id DESC LIMIT 1
"""
DAYS_SQL = """
SELECT d.*, latest.price_close AS latest_price
FROM top_warning_days d
LEFT JOIN LATERAL (
    SELECT price_close FROM market_features_1m
    WHERE d.red AND symbol=d.symbol AND time < $3
      AND time >= $3 - INTERVAL '2 days'
      AND price_close > 0
    ORDER BY time DESC LIMIT 1
) latest ON d.red
WHERE d.bar_open BETWEEN $1 AND $2 AND (d.red OR d.bar_open=$2)
ORDER BY d.bar_open DESC, d.symbol
"""
# Feature rows are timestamped at the minute OPEN. The minute that ends at
# 16:00 UTC (15:59 UTC) supplies the daily close.
HISTORY_SQL = """
SELECT d.symbol, d.bar_open, d.close,
       day1.price_close AS price_1d, day3.price_close AS price_3d,
       day7.price_close AS price_7d
FROM top_warning_days d
LEFT JOIN market_features_1m day1
    ON day1.symbol=d.symbol
    AND day1.time=d.bar_open + INTERVAL '48 hours' - INTERVAL '1 minute'
    AND day1.time < $3
LEFT JOIN market_features_1m day3
    ON day3.symbol=d.symbol
    AND day3.time=d.bar_open + INTERVAL '96 hours' - INTERVAL '1 minute'
    AND day3.time < $3
LEFT JOIN market_features_1m day7
    ON day7.symbol=d.symbol
    AND day7.time=d.bar_open + INTERVAL '192 hours' - INTERVAL '1 minute'
    AND day7.time < $3
WHERE d.bar_open BETWEEN $1 AND $2 AND d.red AND d.first
ORDER BY d.bar_open DESC, d.symbol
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
    ls_min: float | None = Field(default=None, exclude=True)
    tp_max: float | None = Field(default=None, exclude=True)
    rise: float
    retail: Condition
    top: Condition


class History(DayRow):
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


def day_row(row):
    return dict(
        symbol=row["symbol"],
        close=row["close"],
        date=(row["bar_open"] + DAY).astimezone(BEIJING).date().isoformat(),
    )


def watch_row(row, rise):
    ls, ls_min, tp, tp_max = (row[key] for key in ("ls", "ls_min", "tp", "tp_max"))
    retail = max(RETAIL_FLOOR, RETAIL_MULTIPLE * ls_min) if ls_min is not None else None
    top = TOP_FRACTION * tp_max if tp_max is not None else None
    return Watch(
        **day_row(row),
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
    expected = latest_bar(now)
    if now < slot(expected, *SCHEDULE[0]):
        expected -= DAY
    minute = now.replace(second=0, microsecond=0)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        latest = await db.fetchrow(RUN_SQL, expected)
        bar = latest["bar_open"] if latest else None
        status = latest["status"] if latest else "waiting"
        finished = latest["finished_at"] if latest else None
        if bar is not None and (
            bar < expected or (status == "running" and now >= slot(bar, 18, 0))
        ):
            status = "stale"
        next_at = slot(expected + DAY, *SCHEDULE[0])
        if status != "ok":
            next_at = next(
                (
                    time
                    for hour, mins in SCHEDULE[1:]
                    if (time := slot(expected, hour, mins)) > now
                ),
                next_at,
            )
        rows, history = [], []
        if bar is not None:
            rows = await db.fetch(DAYS_SQL, bar - (LIT_DAYS - 1) * DAY, bar, minute)
            if include_history:
                history = await db.fetch(
                    HISTORY_SQL, bar - (HISTORY_DAYS - 1) * DAY, bar, minute
                )

    lit, watch = [], []
    for row in rows:
        rise = change(row["close"], row["low30"])
        if row["red"]:
            lit.append(
                Lit(
                    **day_row(row),
                    first=row["first"],
                    rise=rise,
                    ls_min=row["ls_min"],
                    ls=row["ls"],
                    ls_multiple=row["ls"] / row["ls_min"],
                    tp_max=row["tp_max"],
                    tp=row["tp"],
                    tp_drop=1 - row["tp"] / row["tp_max"],
                    since=change(row["latest_price"], row["close"]),
                )
            )
        else:
            watch.append(watch_row(row, rise))
    watch.sort(key=proximity, reverse=True)
    return TopWarnings(
        bar_open=bar,
        bar_close=bar + DAY if bar else None,
        run=Run(status=status, finished_at=finished, next_at=next_at),
        lit=lit,
        watch=watch,
        history=[
            History(
                **day_row(row),
                **{
                    f"change_{days}d": change(row[f"price_{days}d"], row["close"])
                    for days in (1, 3, 7)
                },
            )
            for row in history
        ],
    )

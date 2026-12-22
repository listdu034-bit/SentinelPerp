"""Daily watch-only signal, evaluated against confirmed OKX bars."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite

DAY = timedelta(days=1)
CLOSE_HOUR = 16
SCHEDULE = ((16, 15), (16, 45), (17, 30))
LISTING_DAYS = 60
LOW_DAYS = 30
PUMP_MULTIPLE = 2
# Rule v2.1 from 2026-12-16: red light only near the shared reference high
# (open up library cycle first, else 30-day low30_at -> high).
RULE_VERSION = "v2.1"
NEAR_HIGH_FRACTION = 0.70
RATIO_DAYS = 11
MIN_VALUES = 8
RETAIL_FLOOR = 1.0
RETAIL_MULTIPLE = 2
TOP_FRACTION = 0.7
REPEAT_DAYS = 9
HISTORY_DAYS = 60
LIT_DAYS = 3


def latest_bar(now):
    close = now.astimezone(timezone.utc).replace(
        hour=CLOSE_HOUR, minute=0, second=0, microsecond=0
    )
    return close - (DAY if now >= close else 2 * DAY)


def slot(bar_open, hour, minute):
    return (bar_open + DAY).replace(hour=hour, minute=minute)


def from_ms(value):
    return datetime.fromtimestamp(int(value) / 1000, timezone.utc)


def positive(value):
    value = float(value)
    if not isfinite(value) or value <= 0:
        raise ValueError("expected a finite positive value")
    return value


@dataclass(frozen=True)
class Candle:
    close: float
    low: float


def pump(bar_open, listed, candles):
    if listed > bar_open - LISTING_DAYS * DAY:
        return None
    close = candles[bar_open].close
    low30 = min(candles[bar_open - i * DAY].low for i in range(1, LOW_DAYS + 1))
    return (close, low30) if close >= PUMP_MULTIPLE * low30 else None


@dataclass(frozen=True)
class Signal:
    ls: float | None
    ls_min: float | None
    tp: float | None
    tp_max: float | None
    status: str
    red: bool
    first: bool


def evaluate(bar_open, now, retail, top, previous_red):
    # The rubik 1D row labelled with the bar's OPEN (T at 16:00 UTC)
    # is a snapshot at its CLOSE, T + 24h. It is unusable before then.
    def window(series):
        return [
            series.get(bar_open - i * DAY) if now >= bar_open + (1 - i) * DAY else None
            for i in range(RATIO_DAYS)
        ]

    ls_values, tp_values = window(retail), window(top)
    ls, tp = ls_values[0], tp_values[0]
    ls_observed = [value for value in ls_values if value is not None]
    tp_observed = [value for value in tp_values if value is not None]
    ls_min = min(ls_observed) if len(ls_observed) >= MIN_VALUES else None
    tp_max = max(tp_observed) if len(tp_observed) >= MIN_VALUES else None
    if any(value is None for value in (ls, ls_min, tp, tp_max)):
        return Signal(ls, ls_min, tp, tp_max, "insufficient", False, False)

    red = (
        ls >= max(RETAIL_FLOOR, RETAIL_MULTIPLE * ls_min)
        and tp <= TOP_FRACTION * tp_max
    )
    first = red and not any(
        bar_open - i * DAY in previous_red for i in range(1, REPEAT_DAYS + 1)
    )
    return Signal(ls, ls_min, tp, tp_max, "ready", red, first)

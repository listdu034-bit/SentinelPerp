"""Describe completed daily bars using a single active price cycle."""

from dataclasses import dataclass
from datetime import datetime
from statistics import mean, median
from typing import Literal

from backend.opportunities.top_warning import DAY, LISTING_DAYS

SCHEDULE = ((16, 25), (16, 55), (17, 40))
Phase = Literal["quiet", "range", "launch", "rally", "pullback", "decline"]


@dataclass(frozen=True)
class Candle:
    close: float
    high: float
    low: float
    volume: float


@dataclass
class PhaseDay:
    bar_open: datetime
    status: str = "insufficient"
    phase: Phase | None = None
    close: float | None = None
    base: float | None = None
    price_x: float | None = None
    launch_bar: datetime | None = None
    day_in_cycle: int | None = None
    peak_bar: datetime | None = None
    peak_close: float | None = None
    days_since_peak: int | None = None
    drawdown: float | None = None
    doubled: bool | None = None
    vol_x: float | None = None
    range30: float | None = None
    vshrink: float | None = None
    oi30: float | None = None
    oi_usd: float | None = None
    oi_vs_launch: float | None = None
    oi_vs_peak: float | None = None
    ls: float | None = None
    ls_pre: float | None = None
    tp: float | None = None
    tp_pre: float | None = None
    fund_1d: float | None = None
    fund_14d: float | None = None


def ratio(value, denominator):
    return value / denominator if value is not None and denominator else None


def change(value, denominator):
    multiple = ratio(value, denominator)
    return None if multiple is None else multiple - 1


def evaluate(bars, *, now, listed, oi, retail, top, funding):
    """Walk oldest first, restarting at gaps in the candle series."""
    result = []
    candles = []
    stamps = []
    launch = peak = None
    prior_above = False
    base = None
    for stamp, candle in bars:
        if stamp + DAY > now:
            break
        if candle is None or (stamps and stamp != stamps[-1] + DAY):
            candles.clear()
            stamps.clear()
            launch = peak = None
            prior_above = False

        rates = [funding.get(stamp - offset * DAY) for offset in range(14)]
        row = PhaseDay(
            stamp,
            close=candle.close if candle else None,
            oi_usd=oi.get(stamp),
            ls=retail.get(stamp),
            tp=top.get(stamp),
            fund_1d=rates[0],
            fund_14d=sum(rate for rate in rates if rate is not None)
            if None not in rates
            else None,
        )
        if stamp >= listed + LISTING_DAYS * DAY:
            result.append(row)
        if candle is None:
            continue

        i = len(candles)
        candles.append(candle)
        stamps.append(stamp)
        above = i >= 30 and candle.close >= 1.3 * mean(
            item.close for item in candles[i - 30 : i]
        )
        if launch is None and above and not prior_above:
            launch = peak = i
            base = mean(item.close for item in candles[i - 30 : i])
        prior_above = above
        if launch is not None:
            if candle.close > candles[peak].close:
                peak = i
            if candle.close <= 1.1 * base or i - peak >= 30:
                launch = peak = None

        if i < 60:
            continue
        if launch is None:
            recent = candles[i - 29 : i + 1]
            row.range30 = (
                max(item.high for item in recent) - min(item.low for item in recent)
            ) / mean(item.close for item in recent)
            row.vshrink = ratio(
                median(item.volume for item in candles[i - 9 : i + 1]),
                median(item.volume for item in candles[i - 59 : i - 29]),
            )
            row.oi30 = change(row.oi_usd, oi.get(stamps[i - 29]))
            if row.vshrink is None or row.oi30 is None:
                continue
            phase = "quiet" if row.range30 < 0.5 and row.vshrink < 0.7 else "range"
        else:
            row.base = base
            row.price_x = candle.close / base
            row.launch_bar = stamps[launch]
            row.day_in_cycle = i - launch + 1
            row.peak_bar = stamps[peak]
            row.peak_close = candles[peak].close
            row.days_since_peak = i - peak
            row.drawdown = change(candle.close, row.peak_close)
            row.doubled = row.peak_close >= 2 * base
            row.vol_x = ratio(
                candle.volume,
                median(item.volume for item in candles[launch - 10 : launch]),
            )
            before = stamps[launch - 1]
            row.oi_vs_launch = change(row.oi_usd, oi.get(before))
            row.oi_vs_peak = change(row.oi_usd, oi.get(row.peak_bar))
            row.ls_pre = retail.get(before)
            row.tp_pre = top.get(before)
            if None in (
                row.vol_x,
                row.oi_vs_launch,
                row.oi_vs_peak,
                row.ls_pre,
                row.tp_pre,
            ):
                continue
            if i == launch:
                phase = "launch"
            elif candle.close > 0.85 * row.peak_close:
                phase = "rally"
            elif candle.close > 0.7 * row.peak_close:
                phase = "pullback"
            else:
                phase = "decline"
        if row.ls is not None and row.tp is not None:
            row.phase = phase
            row.status = "ready"
    return result

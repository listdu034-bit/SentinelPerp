"""Read-time fields for a mover row. Nothing here is stored."""

import json
import math
import statistics
from datetime import timedelta

MINUTE = timedelta(minutes=1)
LEAD = timedelta(hours=12)
TAIL = timedelta(hours=12)
CAP = timedelta(days=14)
RETENTION = timedelta(days=60)
MIN_WINDOW = timedelta(minutes=60)


def _finite(value):
    return isinstance(value, (int, float)) and math.isfinite(value)


def _ratio(numerator, denominator):
    if not _finite(numerator) or not _finite(denominator) or denominator == 0:
        return None
    return numerator / denominator - 1


def giveback(peak, low, trough):
    """(peak − trough) / (peak − low). Null when the trough was never seen."""
    if not _finite(peak) or not _finite(low) or not _finite(trough) or peak == low:
        return None
    return (peak - trough) / (peak - low)


def suggested_window(low_at, back_at, latest_final):
    """Exclusive library window: low−12h through back+12h, capped.

    Library end is exclusive, so the latest legal end is latest_final + 1 minute.
    The design also refuses to run past the latest final minute or 14 days.
    """
    start = low_at - LEAD
    if back_at is not None:
        ideal = back_at + TAIL
    elif latest_final is not None:
        ideal = latest_final + MINUTE
    else:
        ideal = start + CAP
    latest_end = latest_final + MINUTE if latest_final is not None else ideal
    end = min(ideal, latest_end, start + CAP)
    return start, end, start + RETENTION


def present(row, now):
    peak = row["peak_price"]
    low = row["low_price"]
    last = row["last_price"]
    drawdown = None
    if _finite(peak) and peak != 0 and _finite(last):
        drawdown = 1 - last / peak
    start, end, expires = suggested_window(
        row["low_at"], row["back_at"], row["latest_final"]
    )
    spark = row["spark"] or []
    if isinstance(spark, str):
        spark = json.loads(spark)
    span = end - start
    latest = row["latest_final"]
    return {
        "id": row["id"],
        "symbol": row["symbol"],
        "status": row["status"],
        "opened_at": row["opened_at"],
        "last_trigger_at": row["last_trigger_at"],
        "max_change_24h": row["max_change_24h"],
        "low_at": row["low_at"],
        "low_price": low,
        "peak_at": row["peak_at"],
        "peak_price": peak,
        "rise": _ratio(peak, low),
        "hours_to_peak": (row["peak_at"] - row["low_at"]).total_seconds() / 3600,
        "drawdown_now": drawdown,
        "giveback": giveback(peak, low, row["trough_price"]),
        "back_at": row["back_at"],
        "last_at": row["last_at"],
        "last_price": last,
        "ended_at": row["ended_at"],
        "case_id": row["case_id"],
        "cycle_id": row.get("cycle_id"),
        "cycle_state": row.get("cycle_state"),
        "squeeze_danger": bool(row.get("squeeze_danger")),
        "spark": spark,
        "window_start": start,
        "window_end": end,
        "data_expires_at": expires,
        "latest_final": latest,
        "saveable": latest is not None and MIN_WINDOW <= span <= CAP and now < expires,
    }


def _median(values):
    return statistics.median(values) if values else None


def summarize(events, days, now):
    """Tiles for one trailing window. `days` buckets of 24h, including zeros."""
    origin = now - timedelta(days=days)
    buckets = [0] * days
    rises = []
    hours = []
    ended = giveback_half = giveback_known = 0
    back_to_start = ended_back = within_60h = 0
    for event in events:
        opened = event["opened_at"]
        if opened < origin:
            continue
        index = int((opened - origin).total_seconds() // 86400)
        if index < 0:
            continue
        buckets[min(index, days - 1)] += 1
        if event["rise"] is not None:
            rises.append(event["rise"])
        if event["hours_to_peak"] is not None:
            hours.append(event["hours_to_peak"])
            if event["hours_to_peak"] <= 60:
                within_60h += 1
        if event["back_at"] is not None:
            back_to_start += 1
        if event["status"] == "ended":
            ended += 1
            if event["back_at"] is not None:
                ended_back += 1
            if event["giveback"] is not None:
                giveback_known += 1
                if event["giveback"] >= 0.5:
                    giveback_half += 1
    return {
        "days": days,
        "count": sum(buckets),
        "per_day_mean": sum(buckets) / days,
        "per_day_median": statistics.median(buckets),
        "per_day_max": max(buckets),
        "median_rise": _median(rises),
        "median_hours_to_peak": _median(hours),
        "peak_within_60h": within_60h,
        "ended": ended,
        "giveback_half": giveback_half,
        "giveback_known": giveback_known,
        "back_to_start": back_to_start,
        "ended_back": ended_back,
    }

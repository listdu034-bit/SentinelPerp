"""Read-only, reproducible rule snapshots from a single MVCC snapshot."""

import hashlib
import json
import math
from datetime import datetime, timedelta, timezone

from pydantic import AwareDatetime

from backend.analysis.rules import RULES_VERSION, RuleResult, StrictModel, evaluate
from backend.features.rolling import minute_time
from backend.features.rolling_read import read_rolling

SOURCE_QUERY = """
SELECT time,is_final,price_close,oi_usd,delta_usd,
CASE WHEN EXISTS(SELECT 1 FROM collection_modes cm WHERE cm.symbol=f.symbol
 AND cm.valid_from<=f.time AND (cm.valid_to IS NULL OR f.time<cm.valid_to))
 THEN 'NOT_COLLECTED' ELSE trade_status END AS trade_status,liq_status,
       book_status,oi_status,funding_status,basis_status,
       account_ls_status,top_account_ls_status,top_position_ls_status
FROM market_features_1m f
WHERE symbol=$1 AND time>$2 AND time<=$3 ORDER BY time
"""
LATEST_QUERY = """
SELECT max(time) FROM market_features_1m
WHERE symbol=$1 AND is_final IS TRUE AND time<=$2
AND time > $2 - interval '3 hours'
"""
SOURCES = {
    "trade": {"VALID", "ZERO"},
    "liq": {"OBSERVED", "NONE_OBSERVED"},
    **{
        s: {"VALID"}
        for s in (
            "book",
            "oi",
            "funding",
            "basis",
            "account_ls",
            "top_account_ls",
            "top_position_ls",
        )
    },
}


class NotFinal(Exception):
    pass


class NoData(Exception):
    pass


class SeriesPoint(StrictModel):
    hour: AwareDatetime
    price_close: float | None
    oi_usd: float | None
    delta_usd: float | None


class InvalidMinute(StrictModel):
    time: AwareDatetime
    source: str
    status: str | None


class SourceQuality(StrictModel):
    valid: int
    non_valid: int
    not_collected: int = 0
    statuses: dict[str, int]


class Quality(StrictModel):
    expected_rows: int = 1440
    rows: int
    final_rows: int
    missing_rows: int
    sources: dict[str, SourceQuality]
    non_valid_minutes: list[InvalidMinute]


class AnalysisSnapshot(StrictModel):
    symbol: str
    time: AwareDatetime
    rules_version: str
    rules: list[RuleResult]
    series: list[SeriesPoint]
    quality: Quality
    fingerprint: str


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def fingerprint(snapshot):
    payload = snapshot.model_dump(mode="json", exclude={"fingerprint"})
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def finite(value):
    return value is not None and math.isfinite(value)


def chart_quality(rows, time):
    start = time - timedelta(hours=24)
    # UTC clock hours, including partial first/last hours; absent hours stay NULL.
    hour = (start + timedelta(minutes=1)).replace(minute=0)
    buckets = {}
    while hour <= time:
        buckets[hour] = SeriesPoint(
            hour=hour, price_close=None, oi_usd=None, delta_usd=None
        )
        hour += timedelta(hours=1)
    indexed = {r["time"]: dict(r) for r in rows}
    counts = {s: SourceQuality(valid=0, non_valid=0, statuses={}) for s in SOURCES}
    invalid = []
    final = 0
    reference_hours = set()
    for offset in range(1, 1441):
        minute = start + timedelta(minutes=offset)
        row = indexed.get(minute, {})
        final += row.get("is_final") is True
        for source, valid in SOURCES.items():
            status = row.get(source + "_status") if row else "MISSING"
            q = counts[source]
            key = status if status is not None else "NULL"
            q.statuses[key] = q.statuses.get(key, 0) + 1
            if status in valid:
                q.valid += 1
            elif status == "NOT_COLLECTED":
                q.not_collected += 1
            else:
                q.non_valid += 1
                if len(invalid) < 10:
                    invalid.append(
                        InvalidMinute(time=minute, source=source, status=status)
                    )
        point = buckets[minute.replace(minute=0)]
        # Price has no source status in the minute schema.
        if finite(row.get("price_close")):
            point.price_close = row["price_close"]
        if row.get("oi_status") == "VALID" and finite(row.get("oi_usd")):
            point.oi_usd = row["oi_usd"]
        trade = row.get("trade_status")
        hour = minute.replace(minute=0)
        if trade == "NOT_COLLECTED":
            reference_hours.add(hour)
            point.delta_usd = None
        elif hour in reference_hours:
            pass
        elif trade == "ZERO":
            point.delta_usd = (point.delta_usd or 0) + 0
        elif trade == "VALID" and finite(row.get("delta_usd")):
            point.delta_usd = (point.delta_usd or 0) + row["delta_usd"]
    return list(buckets.values()), Quality(
        rows=len(indexed),
        final_rows=final,
        missing_rows=1440 - len(indexed),
        sources=counts,
        non_valid_minutes=invalid,
    )


async def build_snapshot(db, symbol, time, settings):
    now = datetime.now(timezone.utc)
    if time is not None:
        time = minute_time(time)
        if time >= now.replace(second=0, microsecond=0):
            raise ValueError("分析时点必须是过去的完整分钟")
    async with db.transaction(isolation="repeatable_read", readonly=True):
        if time is None:
            latest = await db.fetchval(
                LATEST_QUERY,
                symbol,
                now.replace(second=0, microsecond=0) - timedelta(minutes=1),
            )
            if latest is None:
                raise NoData
            start = latest - timedelta(minutes=120)
            candidates = await read_rolling(
                db, symbol, start, latest, [60, 1440], now, settings
            )
            rows = await db.fetch(
                SOURCE_QUERY, symbol, start - timedelta(hours=24), latest
            )
            final_times = {r["time"] for r in rows if r["is_final"] is True}
            selected = next(
                (
                    r
                    for r in reversed(candidates)
                    if r.is_final and r.time in final_times
                ),
                None,
            )
            if selected is None:
                raise NotFinal
            time = selected.time
        else:
            candidates = await read_rolling(
                db, symbol, time, time, [60, 1440], now, settings
            )
            selected = candidates[0]
            rows = await db.fetch(
                SOURCE_QUERY, symbol, time - timedelta(hours=24), time
            )
        rows = [r for r in rows if time - timedelta(hours=24) < r["time"] <= time]
        current = next((r for r in rows if r["time"] == time), None)
        if current is None:
            raise NoData
        if current["is_final"] is not True or selected.is_final is not True:
            raise NotFinal
        series, quality = chart_quality(rows, time)
        snapshot = AnalysisSnapshot(
            symbol=symbol,
            time=time,
            rules_version=RULES_VERSION,
            rules=evaluate(selected),
            series=series,
            quality=quality,
            fingerprint="",
        )
        snapshot.fingerprint = fingerprint(snapshot)
        return snapshot

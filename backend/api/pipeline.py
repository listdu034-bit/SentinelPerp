"""Bounded, progressively cached health of final minute feature production."""

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from backend.api.schemas import (
    PipelineCollector,
    PipelineHour,
    PipelineMinute,
    PipelineStatusResponse,
    PipelineWindow,
)

MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
CACHE_KEY = "api:status:pipeline:v1"
BUILD_SECONDS = 4
SOURCES = {
    "trade": ("trade_status", {"VALID", "ZERO"}),
    "book": ("book_status", {"VALID"}),
    "obi": ("obi_10bps_status", {"VALID", "ZERO"}),
    "oi": ("oi_status", {"VALID"}),
    "funding": ("funding_status", {"VALID"}),
    "basis": ("basis_status", {"VALID"}),
    "liq": ("liq_status", {"OBSERVED", "NONE_OBSERVED"}),
    "als": ("account_ls_status", {"VALID"}),
    "tls": ("top_account_ls_status", {"VALID"}),
}
RECENT_SQL = """
SELECT max(time) AS latest_minute,
       max(time) FILTER (WHERE is_final IS TRUE) AS latest_final_minute,
       count(*) FILTER (WHERE is_final IS NOT TRUE) AS provisional_rows
FROM market_features_1m WHERE time >= $1 AND time <= $2
"""


def distribution_sql(per_minute):
    """One bounded raw scan, reused for symbols and the nine-status unpivot."""
    columns = ",".join(column for column, _ in SOURCES.values())
    values = ",".join(f"('{key}',{column})" for key, (column, _) in SOURCES.items())
    time = "time," if per_minute else ""
    return (
        "WITH data AS MATERIALIZED (SELECT time,symbol,is_final,quality,"
        + columns
        + " FROM market_features_1m WHERE time >= $1 AND time < $2) "
        + "SELECT "
        + time
        + "source,coalesce(status,'NULL') AS status,count(*) AS count,"
        "count(*) FILTER (WHERE is_final IS TRUE) AS final_count,"
        "sum(quality)::float8 AS quality_sum,count(quality) AS quality_count,"
        "(SELECT count(DISTINCT symbol) FROM data) AS symbols "
        "FROM data CROSS JOIN LATERAL (VALUES "
        + values
        + ") AS statuses(source,status) GROUP BY "
        + time
        + "source,coalesce(status,'NULL')"
    )


WINDOW_SQL = distribution_sql(True)
HOUR_SQL = distribution_sql(False)


def selected_fields(state, key, fields):
    value = state.get(key)
    if not isinstance(value, dict):
        return None
    return {field: value.get(field) for field in fields}


def collector_snapshot(state, ttl):
    """Missing groups/fields stay unknown, including legacy collector payloads."""
    loop = state.get("loop_health") or {}
    lag = loop.get("loop_lag") or {}
    return PipelineCollector(
        collection_modes=state.get("collection_modes"),
        heartbeat_age_seconds=max(0, 120 - ttl / 1000) if ttl >= 0 else None,
        instruments=state.get("instruments"),
        streams=state.get("last_message"),
        write=selected_fields(
            state,
            "write_backpressure",
            ("paused", "pause_count", "queue_size", "queue_capacity", "pending_writes"),
        ),
        loop={
            "process_cpu_percent": loop.get("process_cpu_percent"),
            "lag_p95_seconds": lag.get("p95_seconds"),
            "lag_max_seconds": lag.get("max_seconds"),
        },
        book_rest=selected_fields(
            state,
            "book_rest",
            (
                "last_sweep_seconds",
                "minutes_missed",
                "not_reached",
                "rate_limits",
                "failures",
            ),
        ),
        mark_index=selected_fields(
            state,
            "mark_index_candles",
            ("last_pass_seconds", "skipped_slots", "late_passes", "failures"),
        ),
        long_short=selected_fields(
            state,
            "long_short",
            (
                "last_round_seconds",
                "failures",
                "rate_limits",
                "catchup_requests",
                "catchup_recovered",
                "catchup_still_missing",
            ),
        ),
        completeness=selected_fields(
            state,
            "completeness",
            ("missing_candle_minutes_recent", "trade_repair_failures"),
        ),
    )


def window_snapshot(rows, start):
    sources = {source: {} for source in SOURCES}
    minutes = {
        start + i * MINUTE: PipelineMinute(
            time=start + i * MINUTE, rows=0, non_valid=dict.fromkeys(SOURCES, 0)
        )
        for i in range(60)
    }
    count = final = symbols = quality_count = 0
    quality_sum = 0.0
    for row in rows:
        source, status, size = row["source"], row["status"], row["count"]
        sources[source][status] = sources[source].get(status, 0) + size
        minute = minutes[row["time"]]
        if status not in SOURCES[source][1] and status != "NOT_COLLECTED":
            minute.non_valid[source] += size
        if source == "trade":
            minute.rows += size
            count += size
            final += row["final_count"]
            symbols = row["symbols"]
            quality_sum += row["quality_sum"] or 0
            quality_count += row["quality_count"]
    return (
        {
            "window_rows": count,
            "window_final_rows": final,
            "quality_avg": quality_sum / quality_count if quality_count else None,
            "sources": sources,
            "minutes": list(minutes.values()),
        },
        symbols,
    )


def hour_snapshot(rows, hour, expected):
    size = provisional = 0
    non_valid = dict.fromkeys(SOURCES, 0)
    for row in rows:
        source = row["source"]
        if source == "trade":
            size += row["count"]
            provisional += row["count"] - row["final_count"]
        if row["status"] not in SOURCES[source][1] and row["status"] != "NOT_COLLECTED":
            non_valid[source] += row["count"]
    return PipelineHour(
        hour=hour,
        rows=size,
        expected_rows=expected,
        provisional=provisional,
        non_valid=non_valid,
    )


@dataclass(frozen=True)
class HourRange:
    hour: datetime
    end: datetime
    expected: int | None
    cacheable: bool

    @property
    def key(self):
        return "api:status:pipeline:hour:" + self.hour.isoformat()


def hour_ranges(result):
    """Shared window and finality rule; current/provisional hours are never cached."""
    latest = result.latest_minute
    if latest is None:
        return []
    current = latest.replace(minute=0, second=0, microsecond=0)
    ranges = []
    for i in range(24):
        hour = current - (23 - i) * HOUR
        end = min(hour + HOUR, latest + MINUTE)
        expected = (
            result.expected_symbols * int((end - hour) / MINUTE)
            if result.expected_symbols is not None
            else None
        )
        cacheable = (
            result.latest_final_minute is not None
            and hour + HOUR <= result.latest_final_minute
            and hour != current
        )
        ranges.append(HourRange(hour, end, expected, cacheable))
    return ranges


async def load_hour(db, redis, span, *, timeout=1, warm=False):
    """One SQL/cache path; warm refreshes missing or <15m TTL final hours only."""
    cached = await redis.get(span.key) if span.cacheable else None
    item = PipelineHour.model_validate_json(cached) if cached else None
    refresh = item is None or item.provisional != 0
    if warm and not refresh:
        refresh = await redis.pttl(span.key) < 900000
    written = False
    if refresh:
        rows = await db.fetch(HOUR_SQL, span.hour, span.end, timeout=timeout)
        item = hour_snapshot(rows, span.hour, span.expected)
        if span.cacheable and item.provisional == 0:
            await redis.set(span.key, item.model_dump_json(), ex=3600)
            written = True
    # Catalog changes must never change the cached raw counts.
    item.expected_rows = span.expected
    return item, written


async def fill_hours(db, redis, result):
    spans = hour_ranges(result)
    result.hours = [
        PipelineHour(hour=span.hour, expected_rows=span.expected) for span in spans
    ]
    for i, span in enumerate(spans):
        item, _ = await load_hour(db, redis, span)
        result.hours[i] = item


async def warm_hours(db, redis, result, stats):
    for span in hour_ranges(result):
        if not span.cacheable:
            continue
        try:
            # _job holds the advisory lock in an outer transaction. Roll back
            # a failed statement to this savepoint so later hours can still run.
            async with db.transaction():
                _, written = await load_hour(db, redis, span, timeout=2, warm=True)
            stats["refreshed" if written else "skipped"] += 1
        except Exception as error:
            stats["failed"] += 1
            stats["error"] = stats["error"] or type(error).__name__


async def pipeline_status(db, redis, now=None):
    now = now or datetime.now(timezone.utc)
    result = PipelineStatusResponse(time=now)
    try:
        async with asyncio.timeout(BUILD_SECONDS):
            cached = await redis.get(CACHE_KEY)
            if cached:
                return PipelineStatusResponse.model_validate_json(cached)
            try:
                state = await redis.get("collector:status")
                if state:
                    ttl = await redis.pttl("collector:status")
                    if ttl != -2:
                        result.collector = collector_snapshot(json.loads(state), ttl)
                        instruments = result.collector.instruments
                        if instruments is not None and instruments > 0:
                            result.expected_symbols = instruments
            except TimeoutError:
                result.degraded = True
            try:
                recent = await db.fetchrow(
                    RECENT_SQL,
                    now - 30 * MINUTE,
                    now,
                    timeout=1,
                )
                result.latest_minute = recent["latest_minute"]
                result.latest_final_minute = recent["latest_final_minute"]
                result.provisional_rows = recent["provisional_rows"]
            except TimeoutError:
                result.degraded = True
            if result.latest_final_minute is not None:
                start = result.latest_final_minute - 59 * MINUTE
                try:
                    rows = await db.fetch(
                        WINDOW_SQL,
                        start,
                        result.latest_final_minute + MINUTE,
                        timeout=2,
                    )
                    values, symbols = window_snapshot(rows, start)
                    for key, value in values.items():
                        setattr(result, key, value)
                    result.window = PipelineWindow(
                        start=start,
                        end=result.latest_final_minute,
                    )
                    if result.expected_symbols is None and symbols:
                        result.expected_symbols = symbols
                except TimeoutError:
                    result.degraded = True
            if result.latest_minute is not None:
                try:
                    await fill_hours(db, redis, result)
                except TimeoutError:
                    result.degraded = True
            if not result.degraded:
                await redis.set(CACHE_KEY, result.model_dump_json(), ex=30)
    except TimeoutError:
        result.degraded = True
    return result

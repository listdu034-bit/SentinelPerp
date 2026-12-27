"""Bounded, progressively cached health of final minute feature production."""

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

from backend.api.observe import METRICS
from backend.api.schemas import (
    ApiStatus,
    BookProcess,
    PipelineCollector,
    PipelineHour,
    PipelineMinute,
    PipelineStatusResponse,
    PipelineWindow,
    TradeShardStatus,
)
from backend.collector.trade_status import (
    TRADE_HEARTBEAT_STALE_SECONDS,
    read_trade_shards,
    trade_heartbeat_age,
)
from backend.config.settings import venue_cache_key

MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
CACHE_KEY = "api:status:pipeline:v2"
BINANCE_STATUS_KEY = "collector:binance:status"
BINANCE_STATUS_TTL = 60
BINANCE_FEATURES_STATUS_KEY = "collector:binance:features:status"
BINANCE_FEATURES_STATUS_TTL = 180
BUILD_SECONDS = 4


def request_venue(obj) -> Literal["okx", "binance"]:
    app = getattr(obj, "app", obj)
    state = getattr(app, "state", None)
    settings = getattr(state, "settings", None)
    venue = getattr(settings, "venue", "okx")
    return "binance" if venue == "binance" else "okx"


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
    "tps": ("top_position_ls_status", {"VALID"}),
}
RECENT_SQL = """
SELECT max(time) AS latest_minute,
       max(time) FILTER (WHERE is_final IS TRUE) AS latest_final_minute,
       count(*) FILTER (WHERE is_final IS NOT TRUE) AS provisional_rows
FROM market_features_1m WHERE time >= $1 AND time <= $2
"""


def distribution_sql(per_minute):
    """One bounded raw scan, reused for symbols and the source-status unpivot."""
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
BINANCE_RATIO_SOURCE_GAPS_SQL = """
WITH stale AS MATERIALIZED (
    SELECT m.time, m.symbol, v.source, v.metric, v.ratio_time
    FROM market_features_1m m
    CROSS JOIN LATERAL (
        VALUES
            ('als', 'global_account', m.account_ls_status, m.account_ls_time),
            ('tls', 'top_account', m.top_account_ls_status, m.top_account_ls_time),
            ('tps', 'top_position', m.top_position_ls_status, m.top_position_ls_time)
    ) AS v(source, metric, status, ratio_time)
    WHERE m.time >= $1
      AND m.time < $2
      AND (
          m.account_ls_status = 'STALE'
          OR m.top_account_ls_status = 'STALE'
          OR m.top_position_ls_status = 'STALE'
      )
      AND v.status = 'STALE'
      AND v.ratio_time IS NOT NULL
      AND v.ratio_time >= $3
      AND v.ratio_time <= $2
),
candidates AS MATERIALIZED (
    SELECT DISTINCT symbol, metric, ratio_time
    FROM stale
),
source_gaps AS (
    SELECT c.symbol, c.metric, c.ratio_time
    FROM candidates c
    WHERE NOT EXISTS (
        SELECT 1
        FROM public.bn_ratios_5m r
        WHERE r.time >= $3
          AND r.time <= $4
          AND r.symbol = c.symbol
          AND r.metric = c.metric
          AND r.time = c.ratio_time + INTERVAL '5 minutes'
    )
      AND EXISTS (
        SELECT 1
        FROM public.bn_ratios_5m r
        WHERE r.time >= $3
          AND r.time <= $4
          AND r.symbol = c.symbol
          AND r.metric = c.metric
          AND r.time > c.ratio_time + INTERVAL '5 minutes'
          AND r.time <= c.ratio_time + INTERVAL '65 minutes'
    )
)
SELECT s.time, s.source, count(*)::int AS count
FROM stale s
JOIN source_gaps g
  ON g.symbol = s.symbol
 AND g.metric = s.metric
 AND g.ratio_time = s.ratio_time
GROUP BY s.time, s.source
"""


def selected_fields(state, key, fields):
    value = state.get(key)
    if not isinstance(value, dict):
        return None
    return {field: value.get(field) for field in fields}


def heartbeat_age(ttl, ttl_seconds=120):
    return max(0, ttl_seconds - ttl / 1000) if ttl >= 0 else None


def _parse_iso(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return (
        dt.replace(tzinfo=timezone.utc)
        if dt.tzinfo is None
        else dt.astimezone(timezone.utc)
    )


async def read_binance_status(redis):
    raw = await redis.get(BINANCE_STATUS_KEY)
    ttl = await redis.pttl(BINANCE_STATUS_KEY) if raw else -2
    state = json.loads(raw) if raw and ttl != -2 else None
    feat_raw = await redis.get(BINANCE_FEATURES_STATUS_KEY)
    feat_ttl = await redis.pttl(BINANCE_FEATURES_STATUS_KEY) if feat_raw else -2
    features = json.loads(feat_raw) if feat_raw and feat_ttl != -2 else None
    return state, ttl, features, feat_ttl


def binance_collector_snapshot(state, ttl, features=None, features_ttl=-2, now=None):
    """Map collector:binance:status + features status onto PipelineCollector."""
    state = state or {}
    datasets = state.get("datasets") if isinstance(state.get("datasets"), dict) else {}
    connections = (
        state.get("connections") if isinstance(state.get("connections"), dict) else {}
    )
    streams: dict[str, float | None] | None = None
    if connections:
        group_map = {
            "klines": "kline",
            "mark": "mark",
            "liquidations": "liquidation",
        }
        grouped: dict[str, float | None] = {}
        for info in connections.values():
            if not isinstance(info, dict):
                continue
            key = group_map.get(info.get("group"), info.get("group"))
            if not isinstance(key, str) or not key:
                continue
            ts = info.get("last_message")
            if isinstance(ts, (int, float)):
                prev = grouped.get(key)
                grouped[key] = float(ts) if prev is None else max(prev, float(ts))
            elif key not in grouped:
                grouped[key] = None
        if grouped:
            streams = grouped

    book_ds = datasets.get("book") if isinstance(datasets.get("book"), dict) else None
    book_rest = (
        {
            "last_sweep_seconds": book_ds.get("round_seconds"),
            "minutes_missed": book_ds.get("skipped_rounds"),
            "not_reached": book_ds.get("missing_last_round"),
            "rate_limits": book_ds.get("skipped_weight"),
            "failures": book_ds.get("dropped_failed"),
        }
        if book_ds is not None
        else None
    )

    ratio_ds = (
        datasets.get("ratios") if isinstance(datasets.get("ratios"), dict) else None
    )
    long_short = (
        {
            "failures": ratio_ds.get("failed_last_round"),
            "catchup_still_missing": ratio_ds.get("left_out"),
        }
        if ratio_ds is not None
        else None
    )

    write = None
    if datasets:
        dropped = sum(
            int(ds.get("dropped") or 0)
            for ds in datasets.values()
            if isinstance(ds, dict)
        )
        dropped_failed = sum(
            int(ds.get("dropped_failed") or 0)
            for ds in datasets.values()
            if isinstance(ds, dict)
        )
        write = {
            "paused": False,
            "pause_count": dropped_failed,
            "dropped": dropped,
            "dropped_failed": dropped_failed,
        }

    kline_ds = (
        datasets.get("kline_1m") if isinstance(datasets.get("kline_1m"), dict) else None
    )
    completeness = (
        {"missing_candle_minutes_recent": kline_ds.get("missing_last_minute")}
        if kline_ds is not None
        else None
    )

    obs_syms = state.get("observation_symbols")
    collection_modes = (
        {"candles_only": obs_syms} if isinstance(obs_syms, list) else None
    )

    feat_summary = None
    if isinstance(features, dict):
        last_min_dt = _parse_iso(features.get("last_minute"))
        final_min_dt = _parse_iso(features.get("final_minute"))
        ref_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        delay_s = (
            max(0.0, (ref_now - last_min_dt).total_seconds())
            if last_min_dt is not None
            else None
        )
        final_delay_s = (
            max(0.0, (ref_now - final_min_dt).total_seconds())
            if final_min_dt is not None
            else None
        )
        feat_summary = {
            "heartbeat_age_seconds": heartbeat_age(
                features_ttl, BINANCE_FEATURES_STATUS_TTL
            ),
            "last_minute": features.get("last_minute"),
            "final_minute": features.get("final_minute"),
            "feature_delay_seconds": round(delay_s, 1) if delay_s is not None else None,
            "final_delay_seconds": (
                round(final_delay_s, 1) if final_delay_s is not None else None
            ),
            "coins": features.get("coins"),
            "seconds_per_tick": features.get("seconds_per_tick"),
            "backlog_minutes": features.get("backlog_minutes"),
            "oi_stale_event_coins": features.get("oi_stale_event_coins"),
            "last_error": features.get("last_error"),
            "last_error_at": features.get("last_error_at"),
        }

    errors: list[tuple[datetime, str, str | None]] = []
    epoch = datetime.fromtimestamp(0, tz=timezone.utc)
    for src in (state, features or {}):
        err = src.get("last_error")
        if err:
            err_at_raw = src.get("last_error_at")
            errors.append((_parse_iso(err_at_raw) or epoch, str(err), err_at_raw))
    last_error = None
    last_error_at = None
    if errors:
        _, last_error, last_error_at = max(errors, key=lambda item: item[0])

    feed_connections = (
        [{"name": name, **info} for name, info in connections.items()]
        if connections
        else None
    )

    instruments = state.get("active_symbols")
    if instruments is None and isinstance(features, dict):
        instruments = features.get("coins")

    return PipelineCollector(
        heartbeat_age_seconds=heartbeat_age(ttl, BINANCE_STATUS_TTL),
        instruments=instruments,
        collection_modes=collection_modes,
        streams=streams,
        write=write,
        book_rest=book_rest,
        long_short=long_short,
        completeness=completeness,
        feed_connections=feed_connections,
        datasets=datasets or None,
        features=feat_summary,
        last_error=last_error,
        last_error_at=last_error_at,
    )


def loop_snapshot(state):
    loop = state.get("loop_health") or {}
    lag = loop.get("loop_lag") or {}
    return {
        "process_cpu_percent": loop.get("process_cpu_percent"),
        "lag_p95_seconds": lag.get("p95_seconds"),
        "lag_max_seconds": lag.get("max_seconds"),
    }


async def read_book_status(redis, state):
    # An explicit inline heartbeat wins during rollback and while books waits
    # for the inline collector to release ownership.
    if state.get("book_sampler_process") != "inline":
        key = "collector:books:status"
        value = await redis.get(key)
        if value:
            ttl = await redis.pttl(key)
            if ttl != -2:
                return json.loads(value), ttl
    return None, -2


def book_status_source(state, books, ttl, collector_ttl=-2):
    mode = state.get("book_sampler_process")
    if mode == "separate" or (mode is None and books is not None):
        return books or {}, BookProcess(
            mode="separate",
            heartbeat_age_seconds=heartbeat_age(ttl),
            owner=books.get("owner") if books is not None else None,
            symbols_state=books.get("symbols_state") if books is not None else None,
            loop=loop_snapshot(books) if books is not None else None,
        )
    return state, BookProcess(
        mode="inline",
        heartbeat_age_seconds=heartbeat_age(collector_ttl),
        owner=state.get("owner"),
        loop=loop_snapshot(state) if state.get("loop_health") else None,
    )


async def read_trade_status(redis, state):
    if state.get("trade_process") != "separate":
        return None
    statuses = await read_trade_shards(redis, state.get("trade_shards"))
    shards = []
    for index, status in enumerate(statuses):
        age = trade_heartbeat_age(status)
        shards.append(
            TradeShardStatus(
                shard_index=index,
                event_loop=status.get("event_loop"),
                heartbeat_age_seconds=age,
                stale=age is None or age > TRADE_HEARTBEAT_STALE_SECONDS,
                owner=status.get("owner"),
                symbols_state=status.get("symbols_state"),
                symbols_count=status.get("symbols_count"),
                loop=loop_snapshot(status) if status else None,
                write=selected_fields(
                    status,
                    "write_backpressure",
                    ("pause_count", "queue_size", "queue_capacity", "pending_writes"),
                ),
                below_max_inserted=(status.get("trade_dedup") or {}).get(
                    "below_max_inserted"
                ),
                last_trade=(status.get("last_message") or {}).get("trade"),
            )
        )
    return shards


def collector_snapshot(state, ttl, books=None, books_ttl=-2, trades=None):
    """Missing groups/fields stay unknown, including legacy collector payloads."""
    book_state, book_process = book_status_source(state, books, books_ttl, ttl)
    streams = state.get("last_message")
    if book_process.mode == "separate":
        streams = {
            **(streams or {}),
            "orderbook": (book_state.get("last_message") or {}).get("orderbook"),
        }
    if trades is not None:
        streams = {
            **(streams or {}),
            "trade": max(
                (
                    s.last_trade
                    for s in trades
                    if not s.stale and s.last_trade is not None
                ),
                default=None,
            ),
        }
    return PipelineCollector(
        trade_process=state.get("trade_process"),
        trade_shards=trades,
        collection_modes=state.get("collection_modes"),
        event_loop=state.get("event_loop"),
        trade_ingest_mode=state.get("trade_ingest_mode")
        or (state.get("trade_dedup") or {}).get("mode"),
        heartbeat_age_seconds=heartbeat_age(ttl),
        instruments=state.get("instruments"),
        streams=streams,
        write=selected_fields(
            state,
            "write_backpressure",
            ("paused", "pause_count", "queue_size", "queue_capacity", "pending_writes"),
        ),
        loop=loop_snapshot(state),
        book_process=book_process,
        book_rest=selected_fields(
            book_state,
            "book_rest",
            (
                "last_sweep_seconds",
                "minutes_missed",
                "not_reached",
                "rate_limits",
                "failures",
                "forgiven_count",
                "forgiven_seconds",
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
        liquidation_ws_replays=state.get("liquidation_ws_replays"),
        feed_connections=state.get("feed_connections"),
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


def apply_binance_ratio_source_gaps(values, gap_rows):
    """Move Binance-side ratio source-gap rows from STALE to SOURCE_GAP."""
    if not gap_rows:
        return values
    sources = values["sources"]
    minutes_by_time = {minute.time: minute for minute in values["minutes"]}
    for row in gap_rows:
        source = row["source"]
        if source not in ("als", "tls", "tps"):
            continue
        size = int(row["count"] or 0)
        if size <= 0:
            continue
        dist = sources.get(source)
        if not dist:
            continue
        stale = dist.get("STALE", 0)
        moved = min(size, stale)
        if moved <= 0:
            continue
        remaining = stale - moved
        if remaining > 0:
            dist["STALE"] = remaining
        else:
            dist.pop("STALE", None)
        dist["SOURCE_GAP"] = dist.get("SOURCE_GAP", 0) + moved
        minute = minutes_by_time.get(row["time"])
        if minute is not None:
            minute.non_valid[source] = max(0, minute.non_valid[source] - moved)
    return values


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
    venue: str = "okx"

    @property
    def key(self):
        return venue_cache_key(
            "api:status:pipeline:hour:" + self.hour.isoformat(), self.venue
        )


def hour_ranges(result):
    """Shared window and finality rule; current/provisional hours are never cached."""
    latest = result.latest_minute
    if latest is None:
        return []
    current = latest.replace(minute=0, second=0, microsecond=0)
    venue = getattr(result, "venue", "okx")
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
        ranges.append(HourRange(hour, end, expected, cacheable, venue))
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


def with_api_status(result):
    """Attach live process counters after the Redis snapshot is read or stored."""
    result.api = ApiStatus.model_validate(METRICS.snapshot())
    return result


async def pipeline_status(
    db, redis, now=None, *, venue: Literal["okx", "binance"] = "okx"
):
    now = now or datetime.now(timezone.utc)
    result = PipelineStatusResponse(time=now, venue=venue)
    cache_key = venue_cache_key(CACHE_KEY, venue)
    try:
        async with asyncio.timeout(BUILD_SECONDS):
            cached = await redis.get(cache_key)
            if cached:
                cached_status = PipelineStatusResponse.model_validate_json(cached)
                return with_api_status(cached_status)
            try:
                if venue == "binance":
                    bn_state, bn_ttl, feat_state, feat_ttl = await read_binance_status(
                        redis
                    )
                    if bn_state is not None or feat_state is not None:
                        result.collector = binance_collector_snapshot(
                            bn_state, bn_ttl, feat_state, feat_ttl, now
                        )
                        instruments = result.collector.instruments
                        if instruments is not None and instruments > 0:
                            result.expected_symbols = instruments
                else:
                    raw = await redis.get("collector:status")
                    ttl = await redis.pttl("collector:status") if raw else -2
                    state = json.loads(raw) if ttl != -2 else {}
                    books, books_ttl = await read_book_status(redis, state)
                    if ttl != -2 or books is not None:
                        trades = await read_trade_status(redis, state)
                        result.collector = collector_snapshot(
                            state, ttl, books, books_ttl, trades
                        )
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
                end = result.latest_final_minute + MINUTE
                try:
                    rows = await db.fetch(
                        WINDOW_SQL,
                        start,
                        end,
                        timeout=2,
                    )
                    values, symbols = window_snapshot(rows, start)
                    if venue == "binance" and (
                        values["sources"]["als"].get("STALE", 0) > 0
                        or values["sources"]["tls"].get("STALE", 0) > 0
                        or values["sources"]["tps"].get("STALE", 0) > 0
                    ):
                        try:
                            gap_rows = await db.fetch(
                                BINANCE_RATIO_SOURCE_GAPS_SQL,
                                start,
                                end,
                                start - timedelta(hours=2),
                                end + timedelta(minutes=65),
                                timeout=1,
                            )
                            apply_binance_ratio_source_gaps(values, gap_rows)
                        except Exception:
                            result.degraded = True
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
                await redis.set(cache_key, result.model_dump_json(), ex=30)
    except TimeoutError:
        result.degraded = True
    return with_api_status(result)

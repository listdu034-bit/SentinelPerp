"""Bounded fake-service pipeline snapshots; no real DB/Redis or collector."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from backend.api import pipeline

NOW = datetime(2026, 11, 17, 2, 3, tzinfo=timezone.utc)
FINAL = NOW.replace(hour=1, minute=56)
LATEST = NOW.replace(minute=0)


class Redis:
    def __init__(self, collector=None, ttl=116000):
        self.values = {}
        if collector is not None:
            self.values["collector:status"] = json.dumps(collector)
        self.get = AsyncMock(side_effect=lambda key: self.values.get(key))
        self.set = AsyncMock(side_effect=self.save)
        self.pttl = AsyncMock(return_value=ttl)

    async def save(self, key, value, *, ex):
        self.values[key] = value


def records(size=1, final=None, stamp=None):
    return [
        dict(
            source=key,
            status="OBSERVED" if key == "liq" else "VALID",
            count=size,
            final_count=size if final is None else final,
            quality_sum=float(size),
            quality_count=size,
            symbols=1,
            **({"time": stamp} if stamp is not None else {}),
        )
        for key in pipeline.SOURCES
    ]


def database():
    async def fetch(sql, start, end, *, timeout):
        if sql == pipeline.WINDOW_SQL:
            assert timeout == 2
            return records(stamp=FINAL)
        assert sql == pipeline.HOUR_SQL and timeout == 1
        assert end > start and end - start <= timedelta(hours=1)
        size = int((end - start).total_seconds() / 60)
        return records(size, 0 if start == LATEST else size)

    return SimpleNamespace(
        fetchrow=AsyncMock(
            return_value=dict(
                latest_minute=LATEST,
                latest_final_minute=FINAL,
                provisional_rows=4,
            )
        ),
        fetch=AsyncMock(side_effect=fetch),
    )


async def test_valid_sets_null_statuses_and_exact_60_minute_grid():
    rows = []
    for source in pipeline.SOURCES:
        valid = (
            ["VALID", "ZERO"]
            if source in {"trade", "obi"}
            else ["OBSERVED", "NONE_OBSERVED"]
            if source == "liq"
            else ["VALID", "VALID"]
        )
        for status in [*valid, "NULL"]:
            row = next(row for row in records(stamp=FINAL) if row["source"] == source)
            rows.append(row | {"status": status})
    values, symbols = pipeline.window_snapshot(rows, FINAL - 59 * pipeline.MINUTE)
    assert symbols == 1
    assert values["window_rows"] == values["window_final_rows"] == 3
    assert values["quality_avg"] == 1
    assert len(values["minutes"]) == 60
    assert values["minutes"][0].rows == 0
    assert all(n == 0 for n in values["minutes"][0].non_valid.values())
    assert values["minutes"][-1].rows == 3
    assert all(n == 1 for n in values["minutes"][-1].non_valid.values())
    assert values["sources"]["trade"] == {"VALID": 1, "ZERO": 1, "NULL": 1}
    assert values["sources"]["liq"] == {"OBSERVED": 1, "NONE_OBSERVED": 1, "NULL": 1}
    assert values["sources"]["tps"] == {"VALID": 2, "NULL": 1}
    assert values["minutes"][-1].non_valid["tps"] == 1
    assert "('tps',top_position_ls_status)" in pipeline.WINDOW_SQL.replace(" ", "")
    assert "coalesce(status,'NULL')" in pipeline.WINDOW_SQL
    assert "CROSS JOIN LATERAL" in pipeline.WINDOW_SQL
    assert pipeline.WINDOW_SQL.count("FROM market_features_1m") == 1
    assert "time >= $1 AND time < $2" in pipeline.HOUR_SQL
    assert "now()" not in pipeline.HOUR_SQL


async def test_heartbeat_from_pttl_normalization_bounds_and_full_cache():
    db = database()
    redis = Redis({"instruments": 289, "write_backpressure": {"paused": False}})
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.collector.heartbeat_age_seconds == 4
    assert result.collector.write["paused"] is False
    assert result.collector.write["pause_count"] is None
    assert result.collector.mark_index is None
    assert result.expected_symbols == 289
    assert result.hours[-1].expected_rows == 289
    assert result.hours[0].expected_rows == 289 * 60
    assert len(result.hours) == 24
    assert not result.degraded
    assert db.fetchrow.call_args.args[1:] == (NOW - timedelta(minutes=30), NOW)
    assert db.fetchrow.call_args.kwargs["timeout"] == 1
    assert db.fetch.call_args_list[0].args[1:] == (
        FINAL - timedelta(minutes=59),
        FINAL + timedelta(minutes=1),
    )
    calls = db.fetch.await_count
    cached = await pipeline.pipeline_status(db, redis, NOW)
    assert cached == result and db.fetch.await_count == calls
    assert redis.set.call_args.kwargs == {"ex": 30}


async def test_collector_missing_falls_back_to_distinct_window_symbols():
    db, redis = database(), Redis()
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.collector is None
    assert result.expected_symbols == 1
    redis.pttl.assert_not_awaited()
    redis = Redis({"instruments": 289}, ttl=-2)
    result = await pipeline.pipeline_status(database(), redis, NOW)
    assert result.collector is None and result.expected_symbols == 1


async def test_books_heartbeat_wins_and_keeps_the_main_collector_loop():
    redis = Redis(
        {
            "book_sampler_process": "separate",
            "book_rest": {"rate_limits": 99},
            "last_message": {"trade": 6, "orderbook": 7},
            "loop_health": {"process_cpu_percent": 93},
        }
    )
    redis.values["collector:books:status"] = json.dumps(
        {
            "book_rest": {
                "rate_limits": 0,
                "forgiven_count": 2,
                "forgiven_seconds": 0.53,
            },
            "last_message": {"orderbook": 8},
            "loop_health": {
                "process_cpu_percent": 14,
                "loop_lag": {"p95_seconds": 0.018},
            },
            "owner": True,
            "symbols_state": "ok",
        }
    )
    redis.pttl.side_effect = lambda key: (
        117000 if key == "collector:books:status" else 116000
    )
    result = await pipeline.pipeline_status(database(), redis, NOW)
    collector = result.collector
    assert collector.streams == {"trade": 6, "orderbook": 8}
    assert collector.book_rest["rate_limits"] == 0
    assert collector.book_rest["forgiven_count"] == 2
    assert collector.book_rest["forgiven_seconds"] == 0.53
    assert collector.loop["process_cpu_percent"] == 93
    assert collector.book_process.mode == "separate"
    assert collector.book_process.heartbeat_age_seconds == 3
    assert collector.book_process.owner
    assert collector.book_process.symbols_state == "ok"
    assert collector.book_process.loop.process_cpu_percent == 14
    assert collector.book_process.loop.lag_p95_seconds == 0.018
    assert redis.set.call_args.args[0] == "api:status:pipeline:v2"


async def test_no_books_heartbeat_only_falls_back_for_inline_and_legacy():
    state = {
        "book_rest": {"rate_limits": 12},
        "last_message": {"orderbook": 7},
    }
    for mode in (None, "inline", "separate"):
        redis = Redis(
            state if mode is None else {**state, "book_sampler_process": mode}
        )
        if mode == "inline":
            # A departing (or staged) books service can still have a heartbeat.
            redis.values["collector:books:status"] = json.dumps(
                {
                    "book_rest": {"rate_limits": 30},
                    "last_message": {"orderbook": 9},
                }
            )
        collector = (await pipeline.pipeline_status(database(), redis, NOW)).collector
        if mode == "separate":
            assert collector.book_process.mode == "separate"
            assert collector.book_process.heartbeat_age_seconds is None
            assert collector.book_rest is collector.streams["orderbook"] is None
        else:
            assert collector.book_process.mode == "inline"
            assert collector.book_rest["rate_limits"] == 12
            assert collector.streams["orderbook"] == 7


async def test_system_status_uses_books_and_versioned_cache():
    from backend.api.routes.status import system_status

    redis = Redis({"book_sampler_process": "separate"})
    redis.values["api:status:v2"] = "old shape"
    redis.values["collector:books:status"] = json.dumps(
        {
            "book_rest": {"sweeps": 4},
            "last_message": {"orderbook": 8},
            "loop_health": {"process_cpu_percent": 14},
            "owner": True,
        }
    )
    redis.info = AsyncMock(return_value={"used_memory": 1})
    redis.dbsize = AsyncMock(return_value=1)
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[]), fetchval=AsyncMock(return_value=2)
    )
    result = await system_status(db, redis)
    assert result.collector["source"] == "rest-separate"
    assert result.collector["last_message"] == 8
    assert result.collector["sweeps"] == 4
    assert result.collector["book_process"]["loop"]["process_cpu_percent"] == 14
    assert redis.set.call_args.args[0] == "api:status:v3"
    assert redis.set.call_args.kwargs["ex"] == 30


async def test_only_finished_final_hours_are_cached():
    db, redis = database(), Redis({"instruments": 1})
    fetch = db.fetch.side_effect
    provisional_hour = LATEST - timedelta(hours=2)

    async def with_provisional(sql, start, end, **kwargs):
        if sql == pipeline.HOUR_SQL and start == provisional_hour:
            return records(60, 59)
        return await fetch(sql, start, end, **kwargs)

    db.fetch.side_effect = with_provisional
    result = await pipeline.pipeline_status(db, redis, NOW)
    keys = {call.args[0]: call for call in redis.set.call_args_list}
    finished = "api:status:pipeline:hour:" + result.hours[0].hour.isoformat()
    assert keys[finished].kwargs["ex"] == 3600
    assert "api:status:pipeline:hour:" + LATEST.isoformat() not in keys
    assert "api:status:pipeline:hour:" + provisional_hour.isoformat() not in keys
    # 01:00 still contains provisional minutes after F=01:56; never cached.
    unfinished = "api:status:pipeline:hour:" + (LATEST - pipeline.HOUR).isoformat()
    assert unfinished not in keys


async def test_window_timeout_keeps_null_part_and_completed_recent_and_collector():
    db, redis = database(), Redis({"instruments": 1})
    fetch = db.fetch.side_effect

    async def timeout_window(sql, *args, **kwargs):
        if sql == pipeline.WINDOW_SQL:
            raise TimeoutError
        return await fetch(sql, *args, **kwargs)

    db.fetch.side_effect = timeout_window
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and result.window is None
    assert result.window_rows is result.window_final_rows is result.quality_avg is None
    assert result.sources is result.minutes is None
    assert result.collector is not None and result.latest_final_minute == FINAL
    assert result.hours is not None


async def test_cold_hours_progress_survives_timeout_and_resumes_from_cache():
    db, redis = database(), Redis({"instruments": 1})
    fetch = db.fetch.side_effect
    first = LATEST - timedelta(hours=23)

    async def timeout_second(sql, start, end, **kwargs):
        if sql == pipeline.HOUR_SQL and start == first + pipeline.HOUR:
            raise TimeoutError
        return await fetch(sql, start, end, **kwargs)

    db.fetch.side_effect = timeout_second
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and len(result.hours) == 24
    assert result.hours[0].rows == 60
    assert all(hour.rows is None for hour in result.hours[1:])
    assert result.window_rows == 1
    assert "api:status:pipeline:hour:" + first.isoformat() in redis.values
    assert pipeline.CACHE_KEY not in redis.values
    db.fetch.reset_mock()
    db.fetch.side_effect = fetch
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert len(result.hours) == 24 and not result.degraded
    assert not any(
        call.args[0] == pipeline.HOUR_SQL and call.args[1] == first
        for call in db.fetch.call_args_list
    )


async def test_whole_budget_preserves_completed_parts(monkeypatch):
    assert pipeline.BUILD_SECONDS == 4
    monkeypatch.setattr(pipeline, "BUILD_SECONDS", 0.01)
    db, redis = database(), Redis({"instruments": 1})
    fetch = db.fetch.side_effect

    async def wait_for_budget(sql, *args, **kwargs):
        if sql == pipeline.HOUR_SQL and args[0] == LATEST - 22 * pipeline.HOUR:
            await asyncio.Event().wait()
        return await fetch(sql, *args, **kwargs)

    db.fetch.side_effect = wait_for_budget
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and len(result.hours) == 24
    assert result.hours[0].rows == 60
    assert all(hour.rows is None for hour in result.hours[1:])
    assert result.window_rows == 1 and result.collector is not None
    assert pipeline.CACHE_KEY not in redis.values


async def test_empty_recent_window_never_invents_expected_symbols_or_quality():
    db, redis = database(), Redis()
    db.fetchrow.return_value = dict(
        latest_minute=None, latest_final_minute=None, provisional_rows=0
    )
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.expected_symbols is result.quality_avg is None
    assert result.window is result.hours is None
    db.fetch.assert_not_awaited()


async def test_collector_timeout_keeps_other_parts_and_symbol_fallback():
    db, redis = database(), Redis({"instruments": 289})
    redis.pttl.side_effect = TimeoutError
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and result.collector is None
    assert result.expected_symbols == 1 and result.window_rows == 1
    assert result.hours is not None


async def test_recent_query_timeout_does_not_invent_zero_counts():
    db, redis = database(), Redis({"instruments": 289})
    db.fetchrow.side_effect = TimeoutError
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and result.collector is not None
    assert result.latest_minute is result.latest_final_minute is None
    assert result.provisional_rows is result.window_rows is None
    assert result.minutes is result.hours is None
    db.fetch.assert_not_awaited()


def test_old_cached_hour_json_and_unknown_placeholders_validate():
    old = pipeline.hour_snapshot(records(60), LATEST - pipeline.HOUR, 60)
    restored = pipeline.PipelineHour.model_validate_json(old.model_dump_json())
    assert restored.rows == 60 and restored.provisional == 0
    assert restored.non_valid == dict.fromkeys(pipeline.SOURCES, 0)
    pending = pipeline.PipelineHour(hour=LATEST, expected_rows=1)
    assert pending.rows is pending.provisional is pending.non_valid is None


async def test_warm_refreshes_missing_near_expiry_skips_fresh_and_survives_error():
    redis = Redis()
    result = pipeline.PipelineStatusResponse(
        time=NOW, latest_minute=LATEST, latest_final_minute=FINAL, expected_symbols=1
    )
    spans = pipeline.hour_ranges(result)
    eligible = [span for span in spans if span.cacheable]
    # Fresh, just at the threshold, and near expiry; the rest are missing.
    for span in eligible[:3]:
        redis.values[span.key] = pipeline.hour_snapshot(
            records(60), span.hour, 60
        ).model_dump_json()
    redis.pttl.side_effect = [900001, 900000, 899999]
    failed_hour = eligible[3].hour
    successful = []
    rolled_back = []

    @asynccontextmanager
    async def transaction():
        try:
            yield
        except TimeoutError:
            rolled_back.append(failed_hour)
            raise

    async def fetch(sql, start, end, *, timeout):
        assert sql == pipeline.HOUR_SQL and timeout == 2
        assert end == start + pipeline.HOUR
        if start == failed_hour:
            raise TimeoutError
        successful.append(start)
        return records(60)

    db = SimpleNamespace(
        fetch=AsyncMock(side_effect=fetch), transaction=Mock(side_effect=transaction)
    )
    stats = dict(refreshed=0, skipped=0, failed=0, error=None)
    await pipeline.warm_hours(db, redis, result, stats)
    assert stats == dict(
        refreshed=len(eligible) - 3, skipped=2, failed=1, error="TimeoutError"
    )
    assert eligible[2].hour in successful
    assert eligible[-1].hour in successful  # Continued after the failed query.
    assert rolled_back == [failed_hour]
    assert db.transaction.call_count == len(eligible)
    assert all(span.hour not in successful for span in spans if not span.cacheable)
    assert all(call.kwargs == {"ex": 3600} for call in redis.set.call_args_list)
    # The API reads the same eligible keys, without querying those refreshed.
    redis.set.reset_mock()
    db.fetch.reset_mock()
    db.fetch.side_effect = lambda *args, **kwargs: records(60)
    await pipeline.fill_hours(db, redis, result)
    queried = [call.args[1] for call in db.fetch.call_args_list]
    assert queried == [failed_hour, *[s.hour for s in spans if not s.cacheable]]


async def test_warm_tick_has_own_lock_connection_and_one_error_summary(caplog):
    import logging

    from backend.features.runtime import M2Runtime

    db = database()
    db.fetchval = AsyncMock(return_value=True)
    db.fetch.side_effect = TimeoutError

    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def acquire():
        yield db

    db.transaction = transaction
    runtime = M2Runtime.__new__(M2Runtime)
    runtime.pool = SimpleNamespace(acquire=acquire)
    runtime.redis = Redis()
    runtime.running = set()
    runtime.stopping = False
    with caplog.at_level(logging.INFO):
        await runtime.pipeline_hours_tick()
    assert db.fetchval.call_args.args[1] == 420213
    assert db.fetchrow.call_args.kwargs == {"timeout": 2}
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    summaries = [r.message for r in caplog.records if "refreshed=" in r.message]
    assert len(summaries) == 1 and "failed=22" in summaries[0]
    assert not runtime.running


async def test_warm_tick_budget_cancels_work_and_reports_once(monkeypatch, caplog):
    import logging

    from backend.features import runtime as runtime_module

    runtime = runtime_module.M2Runtime.__new__(runtime_module.M2Runtime)
    runtime.redis = Redis()
    cancelled = False

    async def blocked(name, callback, *, with_connection):
        nonlocal cancelled
        assert name == "pipeline_hours" and with_connection
        try:
            await asyncio.Event().wait()
        finally:
            cancelled = True

    runtime._job = blocked
    monkeypatch.setattr(runtime_module, "PIPELINE_HOURS_BUDGET_SECONDS", 0.01)
    with caplog.at_level(logging.INFO):
        await runtime.pipeline_hours_tick()
    assert cancelled
    assert sum("pipeline_hours_warm_failed" in r.message for r in caplog.records) == 1
    assert sum("duration_seconds=" in r.message for r in caplog.records) == 1


def test_collector_snapshot_exposes_catchup_counts_without_frontend_changes():
    counts = dict(catchup_requests=7, catchup_recovered=5, catchup_still_missing=2)
    result = pipeline.collector_snapshot({"long_short": counts}, 120000)
    assert all(result.long_short[key] == value for key, value in counts.items())
    legacy = pipeline.collector_snapshot({"long_short": {"failures": 1}}, 120000)
    assert all(legacy.long_short[key] is None for key in counts)

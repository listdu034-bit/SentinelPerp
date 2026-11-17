"""Bounded fake-service pipeline snapshots; no real DB/Redis or collector."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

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
    assert result.degraded and result.hours is None
    assert result.window_rows == 1
    assert "api:status:pipeline:hour:" + first.isoformat() in redis.values
    del redis.values[pipeline.CACHE_KEY]  # Whole-response cache expiry, no DB work.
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
        if sql == pipeline.HOUR_SQL:
            await asyncio.Event().wait()
        return await fetch(sql, *args, **kwargs)

    db.fetch.side_effect = wait_for_budget
    result = await pipeline.pipeline_status(db, redis, NOW)
    assert result.degraded and result.hours is None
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

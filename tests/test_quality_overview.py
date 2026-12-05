"""Integrity run observation and bounded quality overview without real services."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import RedisError
from test_pipeline_status import Redis

from backend.api import quality_overview as module
from backend.features.integrity import CHECKS
from backend.features.quality_state import QUEUE_QUERIES
from backend.features.runtime import M2Runtime

NOW = datetime(2026, 11, 17, 3, 55, tzinfo=timezone.utc)
EMPTY_QUEUE = {
    "feature": dict(
        symbols=0,
        minutes=0,
        oldest_minute=None,
        oldest_pending_since=None,
    ),
    "basis": dict(rows=0, oldest=None),
    "cvd": dict(rows=0, oldest_day=None),
    "liquidation": dict(rows=0, oldest_pending_since=None),
}


class HistoryRedis(Redis):
    def __init__(self):
        super().__init__()
        self.lrange = AsyncMock(return_value=[])
        self.lpush = AsyncMock()
        self.ltrim = AsyncMock()


def database():
    async def fetchrow(sql, *, timeout):
        assert timeout == 1
        key = next(key for key, query in QUEUE_QUERIES.items() if sql == query)
        return EMPTY_QUEUE[key]

    return SimpleNamespace(
        fetchval=AsyncMock(return_value=0),
        fetchrow=AsyncMock(side_effect=fetchrow),
        fetch=AsyncMock(return_value=[]),
    )


def runtime(result, redis):
    db = database()
    context = AsyncMock()
    context.__aenter__.return_value = db
    instance = object.__new__(M2Runtime)
    instance.redis = redis
    instance.pool = SimpleNamespace(acquire=lambda **kwargs: context)
    instance.instruments = AsyncMock(return_value={"BTC-USDT-SWAP": 1})
    instance.discovery = SimpleNamespace()
    instance.integrity = SimpleNamespace(run=AsyncMock(return_value=result))

    async def job(name, callback):
        assert name == "integrity"
        await callback()

    instance._job = job
    return instance, db


def check_result(failures=None, errors=None):
    return dict(
        failures=failures or {},
        errors=errors or {},
        durations_ms=dict.fromkeys(CHECKS, 1.0),
    )


@pytest.mark.parametrize("state", ["pass", "fail", "error"])
async def test_integrity_tick_records_every_run_and_trims_to_96(state):
    failures = {"missing_candles": {"count": 120, "symbols": ["JCT-USDT-SWAP"]}}
    result = check_result(
        failures=failures if state == "fail" else None,
        errors={"outside_crypto_scope": "TimeoutError"} if state == "error" else None,
    )
    redis = HistoryRedis()
    instance, db = runtime(result, redis)
    await instance.integrity_tick()
    redis.lpush.assert_awaited_once()
    redis.ltrim.assert_awaited_once_with("integrity:runs", 0, 95)
    key, raw = redis.lpush.call_args.args
    record = json.loads(raw)
    assert key == "integrity:runs"
    assert record["failures"] == result["failures"]
    assert record["errors"] == result["errors"]
    assert record["checks"] == list(CHECKS)
    assert record["queue"] == EMPTY_QUEUE
    began = datetime.fromisoformat(record["time"])
    assert datetime.fromisoformat(record["finished"]) >= began
    assert db.fetchrow.await_count == 4


@pytest.mark.parametrize("operation", ["lpush", "ltrim"])
async def test_redis_failure_never_breaks_completed_integrity_job(operation):
    redis = HistoryRedis()
    getattr(redis, operation).side_effect = RedisError("unavailable")
    instance, _ = runtime(check_result(), redis)
    await instance.integrity_tick()
    instance.integrity.run.assert_awaited_once()


async def test_queue_timeout_records_unknown_queue_instead_of_zero():
    redis = HistoryRedis()
    instance, db = runtime(check_result(), redis)
    db.fetchrow.side_effect = TimeoutError
    await instance.integrity_tick()
    assert json.loads(redis.lpush.call_args.args[1])["queue"] is None


def group(kind, symbols, *, count=2, suppressed=3):
    return dict(
        data_type="trade",
        issue_type="staleness",
        kind=kind,
        severity="warning",
        count=count,
        suppressed=suppressed,
        symbols=symbols,
        last_time=NOW,
    )


async def test_overview_silence_late_split_union_suppression_and_hour_cache():
    db, redis = database(), HistoryRedis()
    current = NOW.replace(minute=0)
    start = current - timedelta(hours=23)

    async def fetch(sql, left, right, *, timeout):
        assert timeout == 1 and right <= NOW
        assert left >= start and right - left <= timedelta(hours=1)
        if left == start:
            return [group("silence", ["A", "B"]), group("late", ["A"], count=1)]
        if left == start + timedelta(hours=1):
            return [group("silence", ["B", "C"])]
        return []

    db.fetch.side_effect = fetch
    result = await module.quality_overview(db, redis, NOW)
    assert not result.degraded and result.integrity.runs == []
    assert result.integrity.latest is None
    groups = {g.kind: g for g in result.events.groups}
    assert groups["silence"].symbols == 3
    assert groups["silence"].count == 4 and groups["silence"].suppressed == 6
    assert groups["silence"].hours == [2, 2] + [0] * 22
    assert groups["late"].count == 1
    assert "data_type <> 'integrity'" in module.EVENT_SQL
    assert "details ? 'silence_seconds'" in module.EVENT_SQL
    assert "array_agg(DISTINCT symbol)" in module.EVENT_SQL
    keys = {call.args[0]: call.kwargs["ex"] for call in redis.set.call_args_list}
    assert keys["api:quality:hour:" + start.isoformat()] == 90000
    assert "api:quality:hour:" + current.isoformat() not in keys
    assert keys[module.CACHE_KEY] == 30
    count = db.fetch.await_count
    assert await module.quality_overview(db, redis, NOW) == result
    assert db.fetch.await_count == count


async def test_history_failure_is_unknown_while_live_queue_and_events_survive():
    db, redis = database(), HistoryRedis()
    redis.lrange.side_effect = RedisError("unavailable")
    result = await module.quality_overview(db, redis, NOW)
    assert result.degraded and result.integrity.runs is None
    assert result.integrity.latest is None
    assert result.queue.feature.minutes == 0 and result.events.groups == []


async def test_hour_timeout_keeps_finished_cache_and_other_parts():
    db, redis = database(), HistoryRedis()
    first = NOW.replace(minute=0) - timedelta(hours=23)

    async def fetch(sql, left, right, **kwargs):
        if left != first:
            raise TimeoutError
        return [group("late", ["A"])]

    db.fetch.side_effect = fetch
    result = await module.quality_overview(db, redis, NOW)
    assert result.degraded and result.events is None
    assert result.queue is not None and result.integrity.runs == []
    assert "api:quality:hour:" + first.isoformat() in redis.values
    assert module.CACHE_KEY not in redis.values
    db.fetch.reset_mock()
    db.fetch.side_effect = None
    db.fetch.return_value = []
    result = await module.quality_overview(db, redis, NOW)
    assert not result.degraded and result.events.groups[0].count == 2
    assert not any(call.args[1] == first for call in db.fetch.call_args_list)


async def test_queue_and_whole_budget_timeout_return_null_parts(monkeypatch):
    db, redis = database(), HistoryRedis()
    db.fetchrow.side_effect = TimeoutError
    result = await module.quality_overview(db, redis, NOW)
    assert result.degraded and result.queue is None and result.events is not None
    monkeypatch.setattr(module, "BUILD_SECONDS", 0.01)
    db, redis = database(), HistoryRedis()

    async def wait(*args, **kwargs):
        await asyncio.Event().wait()

    db.fetch.side_effect = wait
    result = await module.quality_overview(db, redis, NOW)
    assert result.degraded and result.events is None
    assert result.integrity.runs == [] and result.queue is not None
    assert module.CACHE_KEY not in redis.values


async def test_overview_reads_recorded_history_newest_first():
    redis = HistoryRedis()
    instance, _ = runtime(check_result(), redis)
    await instance.integrity_tick()
    raw = redis.lpush.call_args.args[1]
    older = json.loads(raw)
    older["time"] = (NOW - timedelta(minutes=15)).isoformat()
    redis.lrange.return_value = [raw, json.dumps(older)]
    result = await module.quality_overview(database(), redis, NOW)
    redis.lrange.assert_awaited_once_with("integrity:runs", 0, 95)
    assert len(result.integrity.runs) == 2
    assert result.integrity.latest == result.integrity.runs[0]
    assert result.integrity.runs[1].time == NOW - timedelta(minutes=15)
    assert result.queue.feature.minutes == 0


@pytest.mark.parametrize("failed_part", ["history", "queue", "events"])
async def test_degraded_overview_is_not_cached_and_next_request_recovers(failed_part):
    db, redis = database(), HistoryRedis()
    if failed_part == "history":
        redis.lrange.side_effect = RedisError("unavailable")
    elif failed_part == "queue":
        db.fetchrow.side_effect = TimeoutError
    else:
        db.fetch.side_effect = TimeoutError

    result = await module.quality_overview(db, redis, NOW)
    assert result.degraded
    assert module.CACHE_KEY not in redis.values
    assert all(call.args[0] != module.CACHE_KEY for call in redis.set.call_args_list)

    redis.lrange.side_effect = None
    db.fetchrow.side_effect = database().fetchrow.side_effect
    db.fetch.side_effect = None
    result = await module.quality_overview(db, redis, NOW)
    assert not result.degraded
    assert result.integrity.runs == [] and result.queue is not None
    assert result.events is not None
    assert module.CACHE_KEY in redis.values

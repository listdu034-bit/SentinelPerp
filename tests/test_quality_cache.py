"""Quality cache cadence, serialization and failure handling."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from redis.exceptions import RedisError

from backend.collector import quality_monitor
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.redis_client import RedisClient

BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"


class RecordingRedis:
    def __init__(self):
        self.single_writes = []
        self.batches = []
        self.execute = AsyncMock()

    async def set(self, key, value, *, ex):
        self.single_writes.append((key, value, ex))

    @asynccontextmanager
    async def pipeline(self, *, transaction):
        assert transaction is False
        commands = []

        def queue_set(key, value, *, ex):
            commands.append((key, value, ex))

        async def execute():
            await self.execute()
            self.batches.append(commands)

        yield SimpleNamespace(set=queue_set, execute=execute)


@pytest.fixture
def cache(monkeypatch):
    tick = Mock(return_value=0.0)
    monkeypatch.setattr(quality_monitor, "monotonic", tick)
    settings = Settings(
        _env_file=None,
        quality_cache_seconds=30,
        quality_issue_min_interval_seconds=0,
        redis_quality_ttl=4321,
        redis_publish_timeout_seconds=0.02,
        trade_stale_seconds=15,
    )
    redis = RedisClient(settings)
    redis.client = RecordingRedis()
    return settings, redis, tick


@pytest.mark.parametrize("prefix", ["quality:", "quality:orderbook:", "quality:trade:"])
async def test_quality_cache_writes_one_pipeline_per_interval_with_same_values(
    cache, prefix
):
    settings, redis, tick = cache
    monitor = QualityMonitor(settings, None, redis, key_prefix=prefix)
    monitor.metrics[BTC].update(received=2, latency=1)
    monitor.metrics[ETH].update(received=3, gap=1)

    for symbol, metrics in monitor.metrics.items():
        await redis.set_quality(symbol, dict(metrics), key_prefix=prefix)

    for second in range(0, 30, 5):
        tick.return_value = second
        await monitor.check_silence(second)
    assert redis.client.batches == [redis.client.single_writes]
    redis.client.execute.assert_awaited_once()

    monitor.metrics[ETH]["received"] = 4
    tick.return_value = 30
    await monitor.check_silence(30)
    assert redis.client.execute.await_count == 2
    await redis.set_quality(ETH, dict(monitor.metrics[ETH]), key_prefix=prefix)
    assert redis.client.batches[1] == [
        redis.client.single_writes[0],
        redis.client.single_writes[-1],
    ]


@pytest.mark.parametrize("hang", [False, True])
async def test_quality_cache_tolerates_redis_error_and_timeout(cache, hang):
    settings, redis, tick = cache
    monitor = QualityMonitor(settings, None, redis)
    monitor.log = Mock()
    monitor.metrics[BTC]["received"] = 1

    async def fail():
        if hang:
            await asyncio.Event().wait()
        raise RedisError("offline")

    redis.client.execute.side_effect = fail
    await monitor.check_silence()
    monitor.log.warning.assert_called_once_with(
        "quality_cache_write_failed",
        error_type="TimeoutError" if hang else "RedisError",
    )
    tick.return_value = 5
    await monitor.check_silence()
    redis.client.execute.assert_awaited_once()

    tick.return_value = 30
    redis.client.execute.side_effect = None
    await monitor.check_silence()
    assert len(redis.client.batches) == 1


async def test_staleness_checks_continue_between_cache_writes(cache):
    settings, redis, tick = cache
    database = SimpleNamespace(submit=AsyncMock())
    monitor = QualityMonitor(settings, database, redis)
    monitor.metrics[BTC]["received"] = 1
    now = 1_700_000_000
    monitor.last_received["trade", BTC] = now - 13
    monitor.last_received["trade", ETH] = now - 8

    for second in (0, 5, 10, 15):
        tick.return_value = second
        await monitor.check_silence(now + second)

    issues = [call.args[0] for call in database.submit.await_args_list]
    assert [(issue.symbol, issue.issue_type) for issue in issues] == [
        (BTC, "staleness"),
        (ETH, "staleness"),
    ]
    redis.client.execute.assert_awaited_once()

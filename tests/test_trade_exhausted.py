"""Redis persistence of exhausted repair minutes, without real Redis or OKX."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import RedisError

from backend.collector.completeness import (
    TRADE_EXHAUSTED_KEY,
    Completeness,
    TradePageLimit,
)
from backend.config.settings import Settings

MINUTE = datetime(2026, 11, 17, 10, tzinfo=timezone.utc)
SYMBOL = "BTC-USDT-SWAP"


def worker(redis):
    owner = Completeness(
        SimpleNamespace(
            settings=Settings(_env_file=None), wait_for_background=AsyncMock()
        ),
        None,
        SimpleNamespace(issue=AsyncMock()),
        lambda: {SYMBOL},
        redis=SimpleNamespace(connection=lambda: redis),
    )
    owner.trade_minute = AsyncMock(side_effect=ValueError("still incomplete"))
    return owner


async def test_third_failure_is_persisted_and_skipped_after_restart():
    members = {}
    redis = SimpleNamespace(
        zadd=AsyncMock(side_effect=lambda key, values: members.update(values)),
        zrangebyscore=AsyncMock(side_effect=lambda *args: list(members)),
        zremrangebyscore=AsyncMock(),
    )
    first = worker(redis)
    for _ in range(3):
        assert not await first.repair_trade(SYMBOL, MINUTE, Decimal(1))
    redis.zadd.assert_awaited_once_with(
        TRADE_EXHAUSTED_KEY, {SYMBOL + "|" + MINUTE.isoformat(): MINUTE.timestamp()}
    )
    second = worker(redis)
    await second._load_exhausted(MINUTE - timedelta(hours=1))
    assert second.counts["exhausted_minutes"] == 1
    assert not await second.repair_trade(SYMBOL, MINUTE, Decimal(1))
    second.trade_minute.assert_not_awaited()


async def test_page_limit_is_immediately_exhausted_and_persisted():
    redis = SimpleNamespace(zadd=AsyncMock())
    owner = worker(redis)
    owner.trade_minute.side_effect = TradePageLimit(1000)
    assert not await owner.repair_trade(SYMBOL, MINUTE, Decimal(1))
    assert owner.attempts[(SYMBOL, MINUTE)] == 3
    redis.zadd.assert_awaited_once()


async def test_load_prunes_older_scores_and_preserves_the_inclusive_boundary():
    old = MINUTE - timedelta(minutes=1)
    redis = SimpleNamespace(
        zremrangebyscore=AsyncMock(),
        zrangebyscore=AsyncMock(
            return_value=[
                (SYMBOL + "|" + MINUTE.isoformat()).encode(),
                SYMBOL + "|" + old.isoformat(),
            ]
        ),
    )
    owner = worker(redis)
    await owner._load_exhausted(MINUTE)
    redis.zremrangebyscore.assert_awaited_once_with(
        TRADE_EXHAUSTED_KEY, "-inf", "(" + str(MINUTE.timestamp())
    )
    assert owner.attempts == {(SYMBOL, MINUTE): 3}


@pytest.mark.parametrize("operation", ["zadd", "zrangebyscore", "zremrangebyscore"])
async def test_redis_failure_keeps_in_memory_behaviour(operation):
    redis = SimpleNamespace(
        zadd=AsyncMock(),
        zrangebyscore=AsyncMock(return_value=[]),
        zremrangebyscore=AsyncMock(),
    )
    getattr(redis, operation).side_effect = RedisError("offline")
    owner = worker(redis)
    owner.attempts[(SYMBOL, MINUTE)] = 2
    assert not await owner.repair_trade(SYMBOL, MINUTE, Decimal(1))
    await owner._load_exhausted(MINUTE)
    assert owner.attempts[(SYMBOL, MINUTE)] == 3
    assert owner.counts["exhausted_minutes"] == 1
    assert not await owner.repair_trade(SYMBOL, MINUTE, Decimal(1))
    assert owner.trade_minute.await_count == 1


async def test_sweep_restores_exhaustion_before_querying_repair_candidates(monkeypatch):
    from backend.collector import completeness

    redis = SimpleNamespace(
        zremrangebyscore=AsyncMock(),
        zrangebyscore=AsyncMock(return_value=[SYMBOL + "|" + MINUTE.isoformat()]),
    )
    owner = worker(redis)
    monkeypatch.setattr(
        completeness, "minute_now", lambda: MINUTE + timedelta(minutes=3)
    )
    context = AsyncMock()
    owner.database.transaction = lambda: context
    owner.floors.load = AsyncMock(return_value={SYMBOL: MINUTE})

    async def candidates(*args):
        assert owner.attempts[(SYMBOL, MINUTE)] == 3
        return [dict(symbol=SYMBOL, time=MINUTE, volume=Decimal(1))]

    owner.short_trade_minutes = AsyncMock(side_effect=candidates)
    assert not await owner.trade_sweep()
    owner.trade_minute.assert_not_awaited()
    assert owner.counts["exhausted_minutes"] == 1
    assert owner.counts["trade_minutes_attempted_last_sweep"] == 0

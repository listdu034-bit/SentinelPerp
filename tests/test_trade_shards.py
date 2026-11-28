"""Trade shard partition, lifecycle, pressure and status contracts."""

import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from zlib import crc32

import pytest
from cryptofeed.defines import (
    CANDLES,
    FUNDING,
    L2_BOOK,
    LIQUIDATIONS,
    OPEN_INTEREST,
    TRADES,
)
from pydantic import ValidationError
from test_book_process import FakeRedis

from backend.api.pipeline import collector_snapshot, read_trade_status
from backend.collector import cryptofeed_wrapper, trades
from backend.collector.book_runtime import OWNER_TTL, publish_symbols
from backend.collector.books import PublishedSymbols
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.trade_status import TradeShardPressure, trade_status_key
from backend.config.settings import Settings
from backend.storage.collection_floors import CollectionFloors
from backend.storage.timescale_client import TimescaleClient

SYMBOLS = {"BTC-USDT-SWAP", "ETH-USDT-SWAP", "ZEC-USDT-SWAP", "SOL-USDT-SWAP"}
BTC = "BTC-USDT-SWAP"


def settings(**kwargs):
    return Settings(_env_file=None, trade_ingest_mode="batch", **kwargs)


@pytest.mark.parametrize("count", range(1, 9))
def test_partition_is_disjoint_and_stable(count):
    shards = [trades.shard_symbols(SYMBOLS, index, count) for index in range(count)]
    assert set.union(*shards) == SYMBOLS
    assert sum(map(len, shards)) == len(SYMBOLS)
    assert all(symbol in shards[crc32(symbol.encode()) % count] for symbol in SYMBOLS)
    assert [
        trades.shard_symbols(sorted(SYMBOLS), i, count) for i in range(count)
    ] == shards


@pytest.mark.parametrize(
    "kwargs",
    [
        {"trade_process": "separate"},
        {"trade_shards": 0},
        {"trade_shards": 9},
    ],
)
def test_invalid_trade_settings(kwargs):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **kwargs)


@pytest.mark.parametrize(
    "mode,index",
    [
        ("inline", 0),
        ("separate", None),
        ("separate", -1),
        ("separate", 2),
    ],
)
async def test_refuses_bad_shard_start(monkeypatch, mode, index):
    monkeypatch.setattr(
        trades,
        "get_settings",
        lambda: settings(trade_process=mode, trade_shard_index=index),
    )
    logger = Mock()
    monkeypatch.setattr(trades, "log", logger)
    monkeypatch.setattr(trades, "configure_logging", Mock())
    monkeypatch.setattr(trades, "RedisClient", Mock(side_effect=AssertionError))
    with pytest.raises(SystemExit, match="1"):
        await trades.run()
    assert logger.error.call_args.args[0] == "trade_shard_start_refused"


@pytest.fixture
def mock_feed(monkeypatch):
    def make_feed(**kwargs):
        return SimpleNamespace(
            **kwargs,
            start=Mock(),
            stop=Mock(),
            shutdown=AsyncMock(),
            connection_handlers=[],
        )

    factory = Mock(side_effect=make_feed)
    factory.symbol_mapping.return_value = {symbol: symbol for symbol in SYMBOLS}
    monkeypatch.setattr(cryptofeed_wrapper, "PublicOKX", factory)
    return factory


def wrapper_for(config, redis, *, trade_only=False, guard=None, modes=None):
    db = TimescaleClient(config)

    @asynccontextmanager
    async def transaction():
        yield SimpleNamespace(fetch=AsyncMock(side_effect=lambda *_: list(modes or [])))

    db.transaction = transaction
    quality = QualityMonitor(config, db, redis)
    wrapper = cryptofeed_wrapper.CryptofeedWrapper(
        config,
        db,
        redis,
        DeduplicationEngine(config, redis),
        quality,
        trade_only=trade_only,
        can_start_feed=guard,
    )
    wrapper._start_trade_batch = AsyncMock()
    return wrapper


@pytest.mark.parametrize("mode", ["inline", "separate"])
async def test_main_channels(mock_feed, mode):
    redis = FakeRedis()
    wrapper = wrapper_for(
        settings(trade_process=mode, orderbook_rest_enabled=False), redis
    )
    await wrapper.setup_feeds(SYMBOLS)
    expected = {CANDLES, FUNDING, LIQUIDATIONS, OPEN_INTEREST, L2_BOOK}
    if mode == "inline":
        expected.add(TRADES)
    assert set(wrapper.feed.subscription) == expected
    assert set(wrapper.feed.callbacks) == expected
    assert any(kind == "trade" for kind, _ in wrapper.quality.last_received) == (
        mode == "inline"
    )
    assert json.loads(await redis.get("collector:symbols"))["symbols"] == sorted(
        SYMBOLS
    )
    await wrapper.close()


class EndPoll(Exception):
    pass


async def poll_once(monkeypatch, coro):
    async def stop_after_poll(_):
        raise EndPoll

    with monkeypatch.context() as patch:
        patch.setattr(trades, "asyncio", SimpleNamespace(sleep=stop_after_poll))
        with pytest.raises(EndPoll):
            await coro


@pytest.mark.parametrize("handoff", ["release", "expiry"])
async def test_same_index_waits_to_subscribe(monkeypatch, mock_feed, handoff):
    redis = FakeRedis()
    await publish_symbols(redis, SYMBOLS, 1)
    index = crc32(BTC.encode()) % 2
    holder, waiter = trades.TradeOwner(redis, index), trades.TradeOwner(redis, index)
    config = settings(trade_process="separate")
    first = wrapper_for(config, redis, trade_only=True, guard=holder.holds_lease)
    second = wrapper_for(config, redis, trade_only=True, guard=waiter.holds_lease)

    async def follow(wrapper, owner):
        await poll_once(
            monkeypatch,
            trades.follow_symbols(wrapper, owner, PublishedSymbols(redis), index, 2),
        )

    await poll_once(monkeypatch, holder.run())
    await follow(first, holder)
    assert first.feed is not None
    await poll_once(monkeypatch, waiter.run())
    await follow(second, waiter)
    assert second.feed is None
    assert mock_feed.call_count == 1

    await first.close()
    if handoff == "release":
        await holder.close()
    else:
        redis.now += OWNER_TTL
    await poll_once(monkeypatch, waiter.run())
    await follow(second, waiter)
    assert second.feed is not None
    await second.close()
    await waiter.close()


async def test_symbol_and_reference_mode_switches(monkeypatch, mock_feed):
    redis = FakeRedis()
    owner = SimpleNamespace(holds_lease=lambda: True)
    config = settings(trade_process="separate")
    modes = [
        {
            "symbol": BTC,
            "mode": "reference",
            "valid_from": datetime.now(timezone.utc),
            "valid_to": None,
        }
    ]
    wrappers = [
        wrapper_for(config, redis, trade_only=True, modes=modes) for _ in range(2)
    ]
    feeds = [PublishedSymbols(redis) for _ in wrappers]

    async def subscriptions(symbols):
        await publish_symbols(redis, symbols, 1)
        for index, wrapper in enumerate(wrappers):
            await poll_once(
                monkeypatch,
                trades.follow_symbols(wrapper, owner, feeds[index], index, 2),
            )
            if wrapper.feed:
                assert set(wrapper.feed.subscription) == {TRADES}
            actual = set(wrapper.feed.subscription[TRADES]) if wrapper.feed else set()
            assert actual == trades.shard_symbols(symbols - {BTC}, index, 2)

    await subscriptions(SYMBOLS - {"ETH-USDT-SWAP"})
    await subscriptions(SYMBOLS - {"SOL-USDT-SWAP"})
    modes.clear()
    for index, wrapper in enumerate(wrappers):
        await wrapper.poll_collection_modes()
        actual = set(wrapper.feed.subscription[TRADES]) if wrapper.feed else set()
        assert actual == trades.shard_symbols(SYMBOLS - {"SOL-USDT-SWAP"}, index, 2)
        await wrapper.close()


async def test_shard_pressure_hysteresis_and_api_status(monkeypatch):
    now = time()
    monkeypatch.setattr("backend.collector.trade_status.time", lambda: now)
    redis = FakeRedis()
    redis.mget = AsyncMock(
        side_effect=lambda keys: [redis.data.get(k, (None, 0))[0] for k in keys]
    )
    config = settings(trade_process="separate")
    db = TimescaleClient(config)
    pressure = TradeShardPressure(redis, 2)
    db.remote_write_pressures = pressure.pressures

    async def publish(rows, age, index=0):
        await redis.set(
            trade_status_key(index),
            json.dumps(
                {
                    "shard_index": index,
                    "shard_count": 2,
                    "heartbeat_at": now - age,
                    "write_backpressure": {"pressure": rows, "queue_capacity": 10000},
                    "trade_dedup": {"below_max_inserted": 2},
                    "last_message": {"trade": now - 10},
                }
            ),
            ex=120,
        )
        await pressure.refresh()
        return db.background_status()

    assert not (await publish(8000, 121, index=1))["paused"]
    assert (await publish(5000, 0))["paused"]
    assert (await publish(3000, 0))["paused"]
    assert not (await publish(2000, 0))["paused"]
    assert (await publish(5000, 0))["pause_count"] == 2
    assert not (await publish(5000, 121))["paused"]
    state = {"trade_process": "separate", "trade_shards": 2}
    shards = await read_trade_status(redis, state)
    assert [shard.stale for shard in shards] == [True, True]
    await publish(100, 2)
    shards = await read_trade_status(redis, state)
    snapshot = collector_snapshot(state, 120000, trades=shards)
    assert snapshot.streams["trade"] == now - 10
    assert snapshot.trade_shards[0].below_max_inserted == 2
    assert snapshot.trade_shards[1].stale
    assert await read_trade_status(redis, {"trade_process": "inline"}) is None


async def test_missing_floor_is_read_again_after_shard_commit():
    stamp = datetime.now(timezone.utc)
    conn = SimpleNamespace(
        fetch=AsyncMock(
            side_effect=[
                [{"symbol": BTC, "time": None}],
                [{"symbol": BTC, "time": stamp}],
            ]
        )
    )
    floors = CollectionFloors(missing_ttl_seconds=0, found_ttl_seconds=30)
    assert await floors.load(conn, "trades", {BTC}) == {}
    assert await floors.load(conn, "trades", {BTC}) == {BTC: stamp}

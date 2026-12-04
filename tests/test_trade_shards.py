"""Trade shard partition, lifecycle, pressure and status contracts."""

import asyncio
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


@pytest.mark.parametrize("failures", [1, 2])
async def test_owner_survives_transient_renewal_failures(monkeypatch, failures):
    redis = FakeRedis()
    owner = trades.TradeOwner(redis, 0)
    monkeypatch.setattr(trades, "monotonic", lambda: redis.now)
    await poll_once(monkeypatch, owner.run())
    deadline = owner.valid_until
    renew = redis.eval

    for _ in range(failures):
        redis.now += trades.POLL_SECONDS
        monkeypatch.setattr(redis, "eval", AsyncMock(side_effect=TimeoutError))
        await poll_once(monkeypatch, owner.run())
        assert owner.holds_lease()
        assert owner.valid_until == deadline

    redis.now += trades.POLL_SECONDS
    monkeypatch.setattr(redis, "eval", renew)
    await poll_once(monkeypatch, owner.run())
    assert owner.valid_until == redis.now + OWNER_TTL


async def test_owner_stops_when_renewal_failures_outlast_lease(monkeypatch):
    redis = FakeRedis()
    owner = trades.TradeOwner(redis, 0)
    monkeypatch.setattr(trades, "monotonic", lambda: redis.now)
    await poll_once(monkeypatch, owner.run())
    redis.now = 1
    renew = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(redis, "eval", renew)

    async def advance(delay):
        assert owner.holds_lease()
        redis.now += delay

    monkeypatch.setattr(trades, "asyncio", SimpleNamespace(sleep=advance))
    with pytest.raises(RuntimeError, match="lease expired"):
        await owner.run()
    assert redis.now == OWNER_TTL
    assert not owner.holds_lease()
    assert renew.await_count > 1


async def test_owner_stops_on_rejected_renewal_before_local_deadline(monkeypatch):
    redis = FakeRedis()
    owner = trades.TradeOwner(redis, 0)
    monkeypatch.setattr(trades, "monotonic", lambda: redis.now)
    await poll_once(monkeypatch, owner.run())
    await redis.set(owner.key, "another-holder", ex=OWNER_TTL)

    with pytest.raises(RuntimeError, match="lease lost"):
        await owner.run()
    assert redis.now < owner.valid_until
    assert not owner.holds_lease()
    assert await redis.get(owner.key) == "another-holder"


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
                    "event_loop": "uvloop",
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
    reads = redis.mget.await_count
    now += 15
    assert db.background_status()["paused"]
    now += 1
    assert not db.background_status()["paused"]
    assert redis.mget.await_count == reads
    state = {"trade_process": "separate", "trade_shards": 2}
    shards = await read_trade_status(redis, state)
    assert [shard.stale for shard in shards] == [False, True]
    now += 105
    shards = await read_trade_status(redis, state)
    assert [shard.stale for shard in shards] == [True, True]
    await publish(100, 2)
    shards = await read_trade_status(redis, state)
    snapshot = collector_snapshot(state, 120000, trades=shards)
    assert snapshot.streams["trade"] == now - 10
    assert snapshot.trade_shards[0].below_max_inserted == 2
    assert snapshot.trade_shards[0].event_loop == "uvloop"
    assert snapshot.trade_shards[1].stale
    assert await read_trade_status(redis, {"trade_process": "inline"}) is None


async def test_shard_without_lease_refuses_to_subscribe():
    from cryptofeed.symbols import Symbols

    from backend.collector.cryptofeed_wrapper import PublicOKX

    Symbols.set("OKX", {"BTC-USDT-PERP": BTC}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[TRADES], timeout=30)
    feed.can_start_feed = lambda: False
    connection = SimpleNamespace(subscription={TRADES: [BTC]}, write=AsyncMock())
    try:
        with pytest.raises(RuntimeError, match="lease"):
            await feed.subscribe(connection)
        assert getattr(feed, "_probe_tasks", {}) == {}
        connection.write.assert_not_awaited()
    finally:
        await feed.shutdown()


async def test_stall_process_name_is_the_shard_or_the_collector():
    redis = FakeRedis()
    shard = wrapper_for(
        settings(trade_process="separate", trade_shard_index=1),
        redis,
        trade_only=True,
    )
    assert shard._stall_process_name() == "trades-1"
    collector = wrapper_for(settings(), redis)
    assert collector._stall_process_name() == "collector"


async def test_shard_status_publishes_feed_connections(monkeypatch):
    rows = [
        {
            "label": "wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/2",
            "stalled": False,
            "stalls_total": 0,
        }
    ]
    wrapper = SimpleNamespace(
        diagnostics=SimpleNamespace(snapshot_interval=lambda: None),
        connection_status=lambda: {
            "event_loop": "asyncio",
            "loop_health": {},
            "trade_ingest_mode": "batch",
            "pending_writes": 0,
            "write_backpressure": {},
            "trade_dedup": {},
            "source_rows_inserted": 1,
            "source_rows_duplicate": 0,
            "feed_connections": rows,
            "feed_episodes_written": 0,
            "feed_episode_write_failures": 0,
            "feed_episodes_dropped": 0,
        },
        symbols=set(),
        subscribed_reference_symbols=set(),
        last_message={},
    )
    owner = SimpleNamespace(
        holds_lease=lambda: True,
        key="collector:trades:owner:0",
        value="holder",
        holder="holder",
        identity={"started_at": 1.0},
    )
    symbols = SimpleNamespace(state="fresh", updated_at=1.0)
    captured = {}

    async def eval_script(script, nkeys, *args):
        captured["payload"] = json.loads(args[3])
        return 1

    redis = SimpleNamespace(connection=lambda: SimpleNamespace(eval=eval_script))
    recorded = []

    def info(event, **kwargs):
        recorded.append((event, kwargs))
        raise asyncio.CancelledError

    monkeypatch.setattr(trades.log, "info", info)
    with pytest.raises(asyncio.CancelledError):
        await trades.heartbeat(redis, wrapper, owner, symbols, 0, 2)
    assert recorded[0][0] == "trade_shard_status"
    assert recorded[0][1]["feed_connections"] == rows
    assert captured["payload"]["feed_connections"] == rows


async def test_missing_floor_is_retried_and_found_floor_stays_cached(monkeypatch):
    clock = 0
    monkeypatch.setattr("backend.storage.collection_floors.monotonic", lambda: clock)
    stamp = datetime.now(timezone.utc)
    conn = SimpleNamespace(
        fetch=AsyncMock(
            side_effect=[
                [{"symbol": BTC, "time": None}],
                [{"symbol": BTC, "time": stamp}],
            ]
        )
    )
    floors = CollectionFloors(missing_ttl_seconds=0)
    assert await floors.load(conn, "trades", {BTC}) == {}
    assert await floors.load(conn, "trades", {BTC}) == {BTC: stamp}
    clock += 3600
    assert await floors.load(conn, "trades", {BTC}) == {BTC: stamp}
    assert conn.fetch.await_count == 2

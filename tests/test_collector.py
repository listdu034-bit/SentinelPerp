"""Offline behavioral tests using real Cryptofeed event types."""

import asyncio
import json
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from cryptofeed.defines import CANDLES
from cryptofeed.symbols import Symbols
from cryptofeed.types import Candle as FeedCandle
from cryptofeed.types import OrderBook as FeedBook
from cryptofeed.types import Trade as FeedTrade
from pydantic import ValidationError

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper, PublicOKX
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.models import Candle, Trade, utc_timestamp
from backend.storage.timescale_client import TimescaleClient


@pytest.fixture
def settings():
    return Settings(
        _env_file=None,
        dedup_mode="memory",
        orderbook_rest_enabled=False,
        batch_size=3,
        batch_flush_seconds=0.02,
        write_retry_attempts=2,
    )


def trade(ts=1700000000, trade_id="1"):
    return Trade(
        time=utc_timestamp(ts),
        receipt_timestamp=utc_timestamp(ts),
        symbol="BTC-USDT-SWAP",
        trade_id=trade_id,
        price="100.01",
        quantity="2",
        side="buy",
    )


async def test_dedup_concurrency_rollback_and_event_bucket(settings):
    engine = DeduplicationEngine(settings)
    tokens = await asyncio.gather(
        *[engine.reserve("trade", "BTC:1", 3601) for _ in range(20)]
    )
    assert sum(t is not None for t in tokens) == 1
    token = next(t for t in tokens if t)
    await engine.rollback(token)
    assert await engine.reserve("trade", "BTC:1", 3601) == token
    await engine.commit(token)
    assert await engine.reserve("trade", "BTC:1", 3601) is None
    assert engine.statistics()["duplicates"] == 20
    assert engine.cache_key("trade", "BTC:1", 3601).startswith("dedup:trade:1:")


async def test_dual_mode_survives_restart(settings):
    settings.dedup_mode = "dual"
    keys = set()
    redis = SimpleNamespace(
        seen=AsyncMock(side_effect=lambda key: key in keys),
        mark_seen=AsyncMock(side_effect=lambda key, ttl: keys.add(key)),
    )
    engine = DeduplicationEngine(settings, redis)
    token = await engine.reserve("trade", "BTC:2", 1)
    assert not keys  # uncommitted events are never cached as durable
    await engine.commit(token)
    restarted = DeduplicationEngine(settings, redis)
    assert await restarted.reserve("trade", "BTC:2", 1) is None
    assert restarted.statistics()["redis_hits"] == 1


async def test_memory_ttl(settings):
    settings.dedup_ttl_seconds = 1
    engine = DeduplicationEngine(settings)
    with patch("backend.collector.deduplication.time.monotonic", return_value=10):
        token = await engine.reserve("trade", "BTC:1", 1)
        await engine.commit(token)
    with patch("backend.collector.deduplication.time.monotonic", return_value=12):
        assert await engine.reserve("trade", "BTC:1", 1) is not None


async def start_writer(settings):
    db = TimescaleClient(settings)
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())
    return db


async def test_batch_size_timer_and_shutdown(settings):
    db = await start_writer(settings)
    batches = []
    db.insert_batch = AsyncMock(side_effect=lambda rows: batches.append(rows))
    futures = [await db.submit(trade(trade_id=str(i))) for i in range(3)]
    await asyncio.gather(*futures)
    assert len(batches[0]) == 3
    await db.store(trade(trade_id="4"))  # timer flushes a partial batch
    last = await db.submit(trade(trade_id="5"))
    await db.close()  # shutdown flushes immediately
    assert last.done()
    assert [len(b) for b in batches] == [3, 1, 1]


async def test_writer_failure_reaches_pending_and_future_admission(settings):
    db = await start_writer(settings)
    gate = asyncio.Event()

    async def fail_batch(rows):
        await gate.wait()
        raise ValueError("schema failure")

    db.insert_batch = AsyncMock(side_effect=fail_batch)
    pending = [await db.submit(trade(trade_id=str(i))) for i in range(4)]
    gate.set()
    results = await asyncio.gather(*pending, return_exceptions=True)
    assert all(isinstance(r, ValueError) for r in results)
    with pytest.raises(RuntimeError):
        await db.submit(trade())
    with pytest.raises(ValueError):
        await db.close()


async def test_insert_retry_and_conflict_safety(settings):
    db = TimescaleClient(settings)
    conn = AsyncMock()
    conn.fetch.side_effect = [ConnectionResetError(), [], []]
    conn.transaction = MagicMock(return_value=AsyncMock())
    pool_context = AsyncMock()
    pool_context.__aenter__.return_value = conn
    db.pool = SimpleNamespace(acquire=lambda: pool_context)
    await db.insert_batch([trade()])
    assert conn.fetch.await_count == 3
    conn.executemany.assert_not_awaited()  # PK rejected rows cannot invalidate
    sql = conn.fetch.call_args.args[0]
    assert "ON CONFLICT DO NOTHING" in sql
    assert "INSERT INTO trades" in sql
    with pytest.raises(ValueError):
        await db.query(
            "trades; DROP TABLE trades", "BTC", utc_timestamp(1), utc_timestamp(2)
        )


async def test_quality_all_issues_and_nonregressing_watermarks(settings):
    settings.quality_issue_min_interval_seconds = 0
    db, redis = (
        SimpleNamespace(submit=AsyncMock()),
        SimpleNamespace(set_quality_many=AsyncMock()),
    )
    monitor = QualityMonitor(settings, db, redis)
    first = trade(trade_id="10")
    await monitor.check("trade", first)
    delayed = trade(ts=1700000001, trade_id="13").model_copy(
        update={
            "receipt_timestamp": utc_timestamp(1700000020),
        }
    )
    await monitor.check("trade", delayed)
    await monitor.check("trade", trade(ts=1699999990, trade_id="9"))
    assert monitor.trade_ids[first.symbol] == 13
    assert monitor.last_event[("trade", first.symbol)] == 1700000001
    issues = {call.args[0].issue_type for call in db.submit.call_args_list}
    assert {"gap", "latency", "staleness", "out_of_order"} <= issues
    count = db.submit.await_count
    await monitor.check_silence(1700000040)
    assert db.submit.await_count == count + 1
    await monitor.check_silence(1700000041)
    assert db.submit.await_count == count + 1  # one incident per silent period


async def make_wrapper(settings):
    db = await start_writer(settings)
    db.insert_batch = AsyncMock()
    redis = SimpleNamespace(set_latest=AsyncMock(), set_quality_many=AsyncMock())
    dedup = DeduplicationEngine(settings)
    quality = QualityMonitor(settings, db, redis)
    wrapper = CryptofeedWrapper(settings, db, redis, dedup, quality)
    return wrapper, db, redis


async def test_real_trade_duplicate_pipeline(settings):
    wrapper, db, redis = await make_wrapper(settings)
    obj = FeedTrade(
        "OKX",
        "BTC-USDT-PERP",
        "buy",
        Decimal("2"),
        Decimal("100.01"),
        1700000000.0,
        id="12",
    )
    await asyncio.gather(
        wrapper.on_trade(obj, 1700000000.1), wrapper.on_trade(obj, 1700000000.2)
    )
    await wrapper.close()
    await db.close()
    rows = [r for c in db.insert_batch.call_args_list for r in c.args[0]]
    trades = [r for r in rows if isinstance(r, Trade)]
    assert len(trades) == 1
    assert trades[0].symbol == "BTC-USDT-SWAP"
    assert trades[0].price == Decimal("100.01")
    assert redis.set_latest.await_count == 1
    assert wrapper.dedup.statistics()["duplicates"] == 1


async def test_failed_write_releases_dedup(settings):
    wrapper, db, _ = await make_wrapper(settings)
    db.insert_batch.side_effect = ConnectionError("offline")
    obj = FeedTrade(
        "OKX", "BTC-USDT-PERP", "buy", Decimal(2), Decimal(100), 1700000000.0, id="12"
    )
    await wrapper.on_trade(obj, 1700000000)
    with pytest.raises(ConnectionError):
        await wrapper.close()
    assert not wrapper.dedup.pending
    assert not wrapper.dedup.committed
    with pytest.raises(ConnectionError):
        await db.close()


async def test_real_book_and_closed_candles(settings):
    wrapper, db, _ = await make_wrapper(settings)
    book = FeedBook(
        "OKX",
        "BTC-USDT-PERP",
        bids={Decimal(99): Decimal(2)},
        asks={Decimal(101): Decimal(3)},
    )
    book.timestamp = 1700000000.0
    await wrapper.on_book(book, 1700000000.1)
    await wrapper.on_book(book, 1700000000.2)
    candle = FeedCandle(
        "OKX",
        "BTC-USDT-PERP",
        1699999980.0,
        1700000040.0,
        "1m",
        None,
        Decimal(100),
        Decimal(101),
        Decimal(102),
        Decimal(99),
        Decimal(5),
        True,
        1700000041.0,
        raw={
            "data": [["1699999980000", "100", "102", "99", "101", "5", "5", "500", "1"]]
        },
    )
    await wrapper.on_candle(candle, 1700000041.1)
    await wrapper.close()
    await db.close()
    rows = [r for c in db.insert_batch.call_args_list for r in c.args[0]]
    books = [r for r in rows if type(r).__name__ == "OrderBookSnapshot"]
    assert len(books) == 1
    assert books[0].book_timestamp is None
    assert sum(isinstance(r, Candle) for r in rows) == 1


async def test_discovery_filters_and_notifies(settings):
    callback = AsyncMock()
    discovery = InstrumentDiscovery(settings, callback)
    base = dict(
        swap=True,
        linear=True,
        quote="USDT",
        settle="USDT",
        active=True,
        info={"instCategory": "1"},
    )
    discovery.exchange.load_markets = AsyncMock(
        return_value={
            "a": dict(base, id="BTC-USDT-SWAP"),
            "b": dict(base, id="ETH-USDT-SWAP", active=False),
            "c": dict(base, id="BTC-USD-SWAP", quote="USD"),
            "d": dict(base, id="BTC-USDT", swap=False),
            "stock": dict(base, id="STOCK-USDT-SWAP", info={"instCategory": "3"}),
            "commodity": dict(base, id="GOLD-USDT-SWAP", info={"instCategory": "4"}),
            "missing_category": dict(base, id="UNKNOWN-USDT-SWAP", info={}),
            "missing_info": {
                k: v for k, v in dict(base, id="NONE-USDT-SWAP").items() if k != "info"
            },
            "null_info": dict(base, id="NULL-USDT-SWAP", info=None),
        }
    )
    await discovery.refresh_subscriptions()
    await discovery.refresh_subscriptions()
    callback.assert_awaited_once_with({"BTC-USDT-SWAP"})
    await discovery.close()


async def test_business_subscription_uses_only_connection_channels(settings):
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[CANDLES])
    connection = SimpleNamespace(
        subscription={"candle": ["BTC-USDT-SWAP"]}, write=AsyncMock()
    )
    await feed.subscribe(connection)
    message = json.loads(connection.write.call_args.args[0])
    assert message["args"] == [{"channel": "candle1m", "instId": "BTC-USDT-SWAP"}]
    await feed.shutdown()


def test_validation_rejects_naive_time_bad_ohlc_and_infinite_price():
    with pytest.raises(ValidationError):
        Trade(**{**trade().model_dump(), "time": datetime(2025, 1, 1)})
    with pytest.raises(ValidationError):
        trade().model_validate({**trade().model_dump(), "price": "Infinity"})
    with pytest.raises(ValidationError):
        Candle(
            **trade().model_dump(
                exclude={"trade_id", "trade_count", "price", "quantity", "side"}
            ),
            open=10,
            high=5,
            low=1,
            close=4,
            volume=2,
        )


async def test_funding_interest_liquidation_real_types(settings):
    from cryptofeed.types import Funding as FeedFunding
    from cryptofeed.types import Liquidation as FeedLiquidation
    from cryptofeed.types import OpenInterest as FeedInterest

    from backend.storage.models import FundingRate, Liquidation, OpenInterest

    wrapper, db, _ = await make_wrapper(settings)
    now = 1700000000.0
    funding = FeedFunding(
        "OKX",
        "BTC-USDT-PERP",
        None,
        Decimal("0.0001"),
        None,
        now + 3600,
        raw={
            "ts": str(int(now * 1000)),
            "nextFundingTime": str(int((now + 3600) * 1000)),
        },
    )
    interest = FeedInterest("OKX", "BTC-USDT-PERP", Decimal(123), now)
    liquidation = FeedLiquidation(
        "OKX", "BTC-USDT-SWAP", "sell", Decimal(2), Decimal(100), None, "filled", now
    )
    await wrapper.on_funding(funding, now + 0.1)
    await wrapper.on_open_interest(interest, now + 0.1)
    await wrapper.on_liquidation(liquidation, now + 0.1)
    await wrapper.close()
    await db.close()
    rows = [r for c in db.insert_batch.call_args_list for r in c.args[0]]
    assert {type(r) for r in rows} == {FundingRate, OpenInterest, Liquidation}
    rate = next(r for r in rows if isinstance(r, FundingRate))
    assert rate.time.timestamp() == now
    assert rate.next_funding_time.timestamp() == now + 3600


async def test_feed_replacement_and_liquidation_shutdown(settings):
    wrapper, db, _ = await make_wrapper(settings)
    old = SimpleNamespace(stop=MagicMock(), shutdown=AsyncMock())
    new = SimpleNamespace(start=MagicMock(), stop=MagicMock(), shutdown=AsyncMock())
    wrapper.last_snapshot = {"BTC-USDT-SWAP": 1, "REMOVED": 1}
    wrapper.last_book_processed = {"BTC-USDT-SWAP": 1, "REMOVED": 1}
    wrapper.feed = old
    wrapper._build_feed = MagicMock(return_value=new)
    wrapper.refresh_collection_modes = AsyncMock(return_value=False)
    await wrapper.setup_feeds({"BTC-USDT-SWAP"})
    assert wrapper.last_snapshot == {"BTC-USDT-SWAP": 1}
    assert wrapper.last_book_processed == {"BTC-USDT-SWAP": 1}
    old.stop.assert_called_once()
    old.shutdown.assert_awaited_once()
    new.start.assert_called_once()
    await wrapper.close()
    new.shutdown.assert_awaited_once()
    await db.close()


async def test_invalid_trade_logs_validation_without_storage(settings):
    wrapper, db, _ = await make_wrapper(settings)
    bad = FeedTrade(
        "OKX", "BTC-USDT-PERP", "buy", Decimal(1), Decimal(-1), 1700000000.0, id="1"
    )
    await wrapper.on_trade(bad, 1700000000)
    await wrapper.close()
    await db.close()
    rows = [r for c in db.insert_batch.call_args_list for r in c.args[0]]
    assert len(rows) == 1
    assert rows[0].issue_type == "validation"


async def test_aggregated_trades_do_not_report_false_gaps(settings):
    database = SimpleNamespace(submit=AsyncMock())
    monitor = QualityMonitor(settings, database, SimpleNamespace())
    await monitor.check("trade", trade(trade_id="120"))
    aggregate = trade(ts=1700000001, trade_id="123").model_copy(
        update={"trade_count": 3}
    )
    await monitor.check("trade", aggregate)
    assert not database.submit.called
    await monitor.check("trade", trade(ts=1700000002, trade_id="126"))
    assert database.submit.call_args.args[0].details["missing"] == 2


async def test_book_sampling_skips_construction_and_keeps_history(settings):
    settings.orderbook_live_seconds = 10
    settings.orderbook_snapshot_seconds = 15
    wrapper, db, redis = await make_wrapper(settings)
    book = FeedBook(
        "OKX",
        "BTC-USDT-PERP",
        bids={Decimal(99): Decimal(2)},
        asks={Decimal(101): Decimal(3)},
    )
    book.timestamp = 1700000000.0
    await wrapper.on_book(book, 1700000000)
    await asyncio.gather(*wrapper.writes)
    redis.set_latest.reset_mock()
    wrapper.quality.check = AsyncMock()

    class SkippedBook:
        symbol = "BTC-USDT-PERP"

        @property
        def book(self):
            raise AssertionError("Skipped update must not access the book")

    await wrapper.on_book(SkippedBook(), 1700000001)
    assert wrapper.last_message["orderbook"] == 1700000001
    redis.set_latest.assert_not_awaited()
    wrapper.quality.check.assert_not_awaited()
    book.timestamp = 1700000010.0
    await wrapper.on_book(book, 1700000010)
    redis.set_latest.assert_awaited_once()
    wrapper.quality.check.assert_awaited_once()
    book.timestamp = 1700000015.0
    await wrapper.on_book(book, 1700000015)  # History bypasses the live window.
    await wrapper.close()
    await db.close()
    rows = [row for call in db.insert_batch.call_args_list for row in call.args[0]]
    assert sum(type(row).__name__ == "OrderBookSnapshot" for row in rows) == 2


@pytest.mark.parametrize("issue", ["latency", "staleness"])
async def test_quality_incident_throttle_counts_and_suppression(settings, issue):
    db = SimpleNamespace(submit=AsyncMock())
    monitor = QualityMonitor(settings, db, SimpleNamespace())
    with (
        patch("backend.collector.quality_monitor.time.monotonic") as clock,
        patch("backend.collector.quality_monitor.log.warning") as warning,
    ):
        clock.return_value = 100
        await monitor.issue("trade", "BTC", issue, {"value": 1})
        clock.return_value = 101
        await monitor.issue("trade", "BTC", issue, {"value": 2})
        assert db.submit.await_count == warning.call_count == 1
        assert monitor.metrics["BTC"][issue] == 2
        assert "suppressed" not in db.submit.call_args.args[0].details
        await monitor.issue("trade", "ETH", issue, {})
        await monitor.issue("orderbook", "BTC", issue, {})
        assert db.submit.await_count == warning.call_count == 3
        clock.return_value = 160
        await monitor.issue("trade", "BTC", issue, {"value": 3})
        assert db.submit.call_args.args[0].details == {"value": 3, "suppressed": 1}
        assert monitor.metrics["BTC"][issue] == 4
        assert db.submit.await_count == warning.call_count == 4
        clock.return_value = 220
        await monitor.issue("trade", "BTC", issue, {})
        assert "suppressed" not in db.submit.call_args.args[0].details
    monitor.retain_symbols({"ETH"})
    assert set(monitor.issue_limits) == {("trade", "ETH", issue)}


@pytest.mark.parametrize("issue", ["gap", "out_of_order", "validation"])
async def test_quality_discrete_incidents_are_not_throttled(settings, issue):
    db = SimpleNamespace(submit=AsyncMock())
    monitor = QualityMonitor(settings, db, SimpleNamespace())
    for _ in range(2):
        await monitor.issue("trade", "BTC", issue, {})
    assert db.submit.await_count == monitor.metrics["BTC"][issue] == 2
    assert not monitor.issue_limits


@pytest.mark.parametrize("issue", ["latency", "staleness"])
async def test_quality_zero_interval_disables_throttle(settings, issue):
    settings.quality_issue_min_interval_seconds = 0
    db = SimpleNamespace(submit=AsyncMock())
    monitor = QualityMonitor(settings, db, SimpleNamespace())
    for _ in range(2):
        await monitor.issue("trade", "BTC", issue, {})
    assert db.submit.await_count == monitor.metrics["BTC"][issue] == 2
    assert not monitor.issue_limits


@pytest.mark.parametrize(
    "field, value",
    [
        ("orderbook_live_seconds", 0),
        ("orderbook_live_seconds", -1),
        ("quality_issue_min_interval_seconds", -1),
    ],
)
def test_collector_sampling_setting_bounds(field, value):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **{field: value})


class Clock:
    def __init__(self, now=1_000_000.0):
        self.now = now


def stall_feed():
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    return PublicOKX(symbols=["BTC-USDT-PERP"], channels=[CANDLES], timeout=30)


def stall_connection(clock):
    return SimpleNamespace(
        is_open=True,
        last_message=clock.now,
        address="wss://ws.okx.com/ws/v5/public?token=secret",
        subscription={"trades": ["ETH-USDT-SWAP", "BTC-USDT-SWAP"]},
        write=AsyncMock(),
        close=AsyncMock(),
    )


def logged(mock, event):
    return [call for call in mock.call_args_list if call.args[0] == event]


def clock_patches(clock, feed, stop):
    async def sleep(seconds):
        assert seconds == feed._stall_tick
        clock.now += seconds
        if stop is not None and clock.now >= stop:
            raise asyncio.CancelledError

    return (
        patch(
            "backend.collector.cryptofeed_wrapper.time",
            side_effect=lambda: clock.now,
        ),
        patch("backend.collector.cryptofeed_wrapper.asyncio.sleep", side_effect=sleep),
    )


async def test_quiet_pong_is_one_probe_and_not_a_stall():
    feed = stall_feed()
    clock = Clock()
    connection = stall_connection(clock)
    feed._stall_process = "trades-0"
    feed.connection_handlers = [
        SimpleNamespace(
            conn=SimpleNamespace(address=connection.address, close=AsyncMock())
        ),
        SimpleNamespace(conn=connection),
    ]

    async def write(message):
        assert message == "ping"
        connection.last_message = clock.now
        await feed.message_handler("pong", connection, clock.now)

    connection.write = AsyncMock(side_effect=write)
    try:
        time_patch, sleep_patch = clock_patches(clock, feed, 1_000_009)
        with time_patch, sleep_patch:
            feed._arm_stall(connection)
            with pytest.raises(asyncio.CancelledError):
                await feed._probe(connection)
        state = connection._feed_stall
        assert state.probes_sent == 1
        assert state.pong_timeouts == 0
        assert not state.stalled
        assert state.label == ("wss://ws.okx.com/ws/v5/public#1 BTC-USDT-SWAP/2")
        assert "secret" not in state.label
        connection.close.assert_not_awaited()
        connection.write.assert_awaited_once()
    finally:
        await feed.shutdown()


async def test_silent_connection_logs_one_stall_without_closing():
    feed = stall_feed()
    clock = Clock()
    connection = stall_connection(clock)
    feed._stall_process = "trades-0"
    try:
        time_patch, sleep_patch = clock_patches(clock, feed, 1_000_016)
        with (
            time_patch,
            sleep_patch,
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            feed._arm_stall(connection)
            with pytest.raises(asyncio.CancelledError):
                await feed._probe(connection)
        stalls = logged(warning, "feed_connection_stalled")
        assert len(stalls) == 1
        assert stalls[0].kwargs["process"] == "trades-0"
        assert stalls[0].kwargs["silence_seconds"] == 10
        assert stalls[0].kwargs["probe_age_seconds"] == 5
        assert stalls[0].kwargs["channels"] == ["trades"]
        assert "secret" not in stalls[0].kwargs["label"]
        state = connection._feed_stall
        assert state.stalled
        assert state.stalls_total == 1
        assert state.pong_timeouts == 1
        assert state.probes_sent == 1
        assert state.stall_reconnects == 0
        # The 10s idle ping still goes out after the probe, and does not reconnect.
        assert connection.write.await_count == 2
        connection.close.assert_not_awaited()
        assert logged(warning, "feed_connection_stall_reconnect") == []
    finally:
        await feed.shutdown()


async def test_reconnect_action_closes_a_stalled_connection_once():
    feed = stall_feed()
    clock = Clock()
    connection = stall_connection(clock)
    feed._stall_action = "reconnect"
    feed._stall_process = "collector"
    try:
        time_patch, sleep_patch = clock_patches(clock, feed, 1_000_040)
        with (
            time_patch,
            sleep_patch,
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            feed._arm_stall(connection)
            await feed._probe(connection)
        assert len(logged(warning, "feed_connection_stalled")) == 1
        assert len(logged(warning, "feed_connection_stall_reconnect")) == 1
        connection.close.assert_awaited_once()
        assert connection._feed_stall.stall_reconnects == 1
        assert connection.write.await_count == 1
    finally:
        await feed.shutdown()


async def test_stall_end_reports_duration_and_two_second_burst():
    feed = stall_feed()
    clock = Clock()
    connection = stall_connection(clock)
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            feed._arm_stall(connection)
            for _ in range(10):
                clock.now += 1
                await feed._probe_tick(connection, connection._feed_stall)
            assert len(logged(warning, "feed_connection_stalled")) == 1
            clock.now = 1_000_012
            connection.last_message = clock.now
            await feed.message_handler("pong", connection, clock.now)
            for stamp in (1_000_013, 1_000_014):
                clock.now = stamp
                connection.last_message = stamp
                await feed.message_handler("pong", connection, stamp)
            assert logged(info, "feed_connection_stall_ended") == []
            clock.now = 1_000_014.1
            connection.last_message = clock.now
            await feed.message_handler("pong", connection, clock.now)
        ended = logged(info, "feed_connection_stall_ended")
        assert len(ended) == 1
        assert ended[0].kwargs["stall_seconds"] == 12
        assert ended[0].kwargs["burst_messages"] == 3
        state = connection._feed_stall
        assert not state.stalled
        assert state.stalls_total == 1
        assert state.max_stall_seconds == 12
        assert state.last_stall_seconds == 12
        connection.close.assert_not_awaited()
    finally:
        await feed.shutdown()


async def test_resubscribe_keeps_one_probe_task():
    feed = stall_feed()
    connection = SimpleNamespace(
        is_open=True,
        subscription={"trades": ["BTC-USDT-SWAP"]},
        write=AsyncMock(),
    )
    try:
        await feed.subscribe(connection)
        first = feed._probe_tasks[id(connection)]
        await asyncio.sleep(0)
        await feed.subscribe(connection)
        second = feed._probe_tasks[id(connection)]
        await asyncio.sleep(0)
        assert first.cancelled()
        assert second is not first
        assert len(feed._probe_tasks) == 1
    finally:
        await feed.shutdown()
    assert second.cancelled()
    assert not feed._probe_tasks


async def test_feed_connections_appear_in_collector_status(settings):
    wrapper = CryptofeedWrapper(
        settings,
        SimpleNamespace(),
        SimpleNamespace(),
        MagicMock(),
        MagicMock(),
    )
    assert wrapper.connection_status()["feed_connections"] == []
    feed = stall_feed()
    clock = Clock()
    first = stall_connection(clock)
    second = stall_connection(clock)
    second.subscription = {"trades": ["ETH-USDT-SWAP"]}
    bare = SimpleNamespace(
        is_open=True,
        address="wss://other.example",
        subscription={},
        close=AsyncMock(),
    )
    feed.connection_handlers = [
        SimpleNamespace(conn=first),
        SimpleNamespace(conn=second),
        SimpleNamespace(conn=bare),
    ]
    try:
        with patch(
            "backend.collector.cryptofeed_wrapper.time",
            side_effect=lambda: clock.now,
        ):
            feed._arm_stall(first)
            feed._arm_stall(second)
            first._feed_stall.probes_sent = 2
            first._feed_stall.handler_slow_total = 4
            first._feed_stall.handler_max_seconds = 1.5
            first.last_message = clock.now - 3
            second._feed_stall.stalled = True
            second._feed_stall.stall_started = clock.now - 4
            second._feed_stall.stalls_total = 1
            second._feed_stall.max_stall_seconds = 1
            second._feed_stall.last_stall_seconds = 1
            second._feed_stall.last_stall_at = clock.now - 4
            rows = feed.feed_connection_status()
            wrapper.feed = feed
            assert wrapper.connection_status()["feed_connections"] == rows
        assert len(rows) == 2
        assert rows[0]["label"] == "wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/2"
        assert "secret" not in rows[0]["label"]
        assert rows[0]["last_message_age_seconds"] == 3
        assert rows[0]["stalled"] is False
        assert rows[0]["last_stall_seconds"] is None
        assert rows[0]["probes_sent"] == 2
        assert rows[0]["handler_slow_total"] == 4
        assert rows[0]["handler_max_seconds"] == 1.5
        assert rows[1]["label"] == "wss://ws.okx.com/ws/v5/public#1 ETH-USDT-SWAP/1"
        assert rows[1]["stalled"] is True
        assert rows[1]["stalls_total"] == 1
        assert rows[1]["last_stall_seconds"] == 4
        assert rows[1]["max_stall_seconds"] == 4
        assert second._feed_stall.max_stall_seconds == 1
        assert set(rows[0]) == {
            "label",
            "last_message_age_seconds",
            "stalled",
            "stalls_total",
            "max_stall_seconds",
            "last_stall_seconds",
            "last_stall_at",
            "probes_sent",
            "pong_timeouts",
            "stall_reconnects",
            "handler_slow_total",
            "handler_max_seconds",
            "trade_lag_seconds",
            "trade_lag_max_seconds",
            "lag_episodes_total",
            "lag_episode_active",
            "lag_episode_seconds",
            "max_lag_episode_seconds",
            "last_lag_episode_at",
            "last_lag_episode_max_seconds",
        }
        wrapper.feed = SimpleNamespace(connection_handlers=[])
        assert wrapper.connection_status()["feed_connections"] == []
    finally:
        await feed.shutdown()


async def test_slow_handler_is_logged_once_per_ten_seconds_and_counted():
    feed = stall_feed()
    connection = stall_connection(Clock())
    feed.connection_handlers = [SimpleNamespace(conn=connection)]
    clock = Clock(0.0)
    message = '{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[]}'
    advance = 0.2

    async def parent(self, msg, conn, timestamp):
        clock.now += advance

    try:
        feed._arm_stall(connection)
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.monotonic",
                side_effect=lambda: clock.now,
            ),
            patch.object(PublicOKX.__bases__[0], "message_handler", parent),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            await feed.message_handler(message, connection, 0)
            assert connection._feed_stall.handler_slow_total == 0
            assert logged(warning, "feed_handler_slow") == []
            advance = 1.2
            await feed.message_handler(message, connection, 0)
            await feed.message_handler(message, connection, 0)
            assert len(logged(warning, "feed_handler_slow")) == 1
            clock.now = connection._feed_stall.next_slow_log_at
            await feed.message_handler(message, connection, 0)
        slow = logged(warning, "feed_handler_slow")
        assert len(slow) == 2
        assert slow[0].kwargs["process"] == "collector"
        assert slow[0].kwargs["label"] == connection._feed_stall.label
        assert slow[0].kwargs["seconds"] == pytest.approx(1.2)
        assert slow[0].kwargs["channel"] == "trades"
        assert slow[1].kwargs["channel"] == "trades"
        state = connection._feed_stall
        assert state.handler_slow_total == 3
        assert state.handler_max_seconds == pytest.approx(1.2)
        assert "secret" not in state.label
    finally:
        await feed.shutdown()


def test_feed_stall_settings_reject_a_window_the_watcher_would_hide():
    settings = Settings(_env_file=None)
    assert settings.feed_stall_tick_seconds == 1
    assert settings.feed_stall_probe_seconds == 5
    assert settings.feed_stall_pong_seconds == 5
    assert settings.feed_stall_action == "log"
    assert settings.feed_handler_slow_seconds == 1
    Settings(
        _env_file=None,
        feed_stall_probe_seconds=20,
        feed_stall_pong_seconds=10,
        feed_timeout_seconds=31,
    )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            feed_stall_probe_seconds=20,
            feed_stall_pong_seconds=10,
        )
    with pytest.raises(ValidationError):
        Settings(_env_file=None, feed_stall_tick_seconds=0)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, feed_stall_action="close")

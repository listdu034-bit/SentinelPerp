"""Book process ownership, symbols, publication and collector wiring."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from cryptofeed.defines import L2_BOOK
from pydantic import ValidationError
from test_book_rest import BTC, CLOSE, FakeClock, book, sampler

from backend.collector import books, main
from backend.collector.book_rest import CLAIM_LEAD_SECONDS, COLD_LEAD_SECONDS, HOT_COUNT
from backend.collector.book_runtime import (
    OWNER_KEY,
    SYMBOLS_KEY,
    BookOwner,
    BookPublisher,
)
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.models import OrderBookSnapshot, utc_timestamp
from backend.storage.redis_client import RedisClient


class FakeRedis:
    def __init__(self):
        self.now = 0
        self.data = {}
        self.writes = []

    def connection(self):
        return self

    async def get(self, key):
        value, expires = self.data.get(key, (None, 0))
        return value if self.now < expires else None

    async def set(self, key, value, *, nx=False, ex):
        if nx and await self.get(key) is not None:
            return None
        self.data[key] = value, self.now + ex
        self.writes.append(key)
        return True

    async def set_quality_many(self, items, key_prefix):
        for symbol, metrics in items:
            await self.set(key_prefix + symbol, json.dumps(metrics), ex=86400)

    @asynccontextmanager
    async def pipeline(self, *, transaction):
        commands = []

        def queue_set(key, value, *, ex):
            commands.append((key, value, ex))

        async def execute():
            for key, value, ex in commands:
                await self.set(key, value, ex=ex)

        yield SimpleNamespace(set=queue_set, execute=execute)

    async def eval(self, script, keys, key, *args):
        if keys == 2:
            claim, value, ttl = args
            if await self.get(key) != value:
                return -1
            return int(bool(await self.set(claim, value, nx=True, ex=ttl)))
        value, *ttl = args
        if await self.get(key) != value:
            return 0
        if "EXPIRE" in script:
            return int(await self.set(key, value, ex=ttl[0]))
        assert "DEL" in script
        del self.data[key]
        return 1


async def test_lease_takeover_excludes_inline_and_separate_for_each_close():
    redis = FakeRedis()
    inline, separate = BookOwner(redis, "inline"), BookOwner(redis, "separate")
    await asyncio.gather(inline.refresh(), separate.refresh())
    holder, waiter = (inline, separate) if inline.owner else (separate, inline)
    assert waiter.holder == holder.identity
    assert await holder.claim_sweep(CLOSE)
    assert not await waiter.claim_sweep(CLOSE)
    redis.now = 10
    await holder.refresh()
    redis.now = 35
    await waiter.refresh()
    assert not waiter.owner
    redis.now = 40
    await waiter.refresh()
    assert waiter.owner
    assert not await waiter.claim_sweep(CLOSE)
    assert not await holder.claim_sweep(CLOSE + 60)
    assert await waiter.claim_sweep(CLOSE + 60)
    await holder.close()
    assert json.loads(await redis.get(OWNER_KEY)) == waiter.identity
    await waiter.close()
    assert await redis.get(OWNER_KEY) is None


async def test_two_sweep_loops_start_one_sweep_per_close():
    redis = FakeRedis()
    inline, separate = BookOwner(redis, "inline"), BookOwner(redis, "separate")
    await inline.refresh()
    await separate.refresh()
    clock = FakeClock(CLOSE - 24)
    first, second = sampler(), sampler()
    swept = []
    second_close = asyncio.Event()

    async def sweep_inline(close):
        swept.append(("inline", close))

    async def sweep_separate(close):
        swept.append(("separate", close))
        second_close.set()

    first.sweep, second.sweep = sweep_inline, sweep_separate

    async def scenario():
        tasks = [
            asyncio.create_task(first.run(before_sweep=inline.claim_sweep)),
            asyncio.create_task(second.run(before_sweep=separate.claim_sweep)),
        ]
        try:
            await clock.sleep(35)
            redis.now = 35
            await separate.refresh()
            assert separate.owner
            async with asyncio.timeout(30):
                await second_close.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    await clock.run(scenario())
    assert swept == [("inline", CLOSE), ("separate", CLOSE + 60)]


async def test_symbols_wait_keep_stale_and_replace_at_next_sweep(monkeypatch):
    redis = FakeRedis()
    quality = Mock()
    symbols = books.BookSymbols(redis, quality)
    monkeypatch.setattr(books, "time", lambda: redis.now)
    await symbols.refresh()
    assert symbols.state == "waiting_symbols" and not symbols.symbols
    quality.watch.assert_not_called()

    async def put(names, updated_at):
        await redis.set(
            SYMBOLS_KEY, json.dumps(dict(symbols=names, updated_at=updated_at)), ex=300
        )
        await symbols.refresh()

    await put([BTC], 0)
    assert symbols.state == "ok"
    snapshot = symbols.symbols
    quality.watch.assert_called_once_with("orderbook", BTC)
    redis.now = 301
    warning = Mock()
    monkeypatch.setattr(books, "log", SimpleNamespace(warning=warning))
    await put(["UNSEEN-USDT-SWAP"], 0)
    assert symbols.state == "symbols_stale" and symbols.symbols is snapshot
    redis.now = 601
    await symbols.refresh()
    assert symbols.state == "symbols_stale" and symbols.symbols is snapshot
    warning.assert_called_once()
    await put(["ETH-USDT-SWAP"], 601)
    assert symbols.state == "ok" and symbols.symbols == {"ETH-USDT-SWAP"}
    assert snapshot == {BTC}


class _ModeDB:
    def __init__(self):
        self.rows = []
        self.failed = False

    @asynccontextmanager
    async def transaction(self):
        if self.failed:
            raise RuntimeError("modes unavailable")
        yield self

    async def fetch(self, _query):
        return [row.copy() for row in self.rows]


async def test_books_skip_candles_only_and_resume_after_switch_back(monkeypatch):
    redis = FakeRedis()
    quality = Mock()
    database = _ModeDB()
    modes = books.BookModes(database)
    symbols = books.BookSymbols(redis, quality, modes=modes)
    monkeypatch.setattr(books, "time", lambda: redis.now)
    eth = "ETH-USDT-SWAP"
    await redis.set(
        SYMBOLS_KEY,
        json.dumps(dict(symbols=[BTC, eth], updated_at=0)),
        ex=300,
    )
    database.failed = True
    await symbols.refresh()
    assert symbols.symbols == {BTC, eth}
    assert not modes.ready
    assert symbols.sampled_symbols() == set()
    assert not books.books_can_sweep(modes, symbols)
    quality.watch.assert_not_called()
    quality.retain_symbols.assert_called_with(set())

    database.failed = False
    opened = datetime.now(timezone.utc) - timedelta(minutes=1)
    database.rows = [
        dict(symbol=BTC, mode="candles_only", valid_from=opened, valid_to=None)
    ]
    await symbols.refresh()
    assert symbols.sampled_symbols() == {eth}
    assert books.books_can_sweep(modes, symbols)
    quality.watch.assert_called_with("orderbook", eth)

    database.failed = True
    await symbols.refresh()
    assert modes.ready and symbols.sampled_symbols() == {eth}

    database.failed = False
    database.rows = []
    await symbols.refresh()
    assert symbols.sampled_symbols() == {BTC, eth}
    quality.watch.assert_any_call("orderbook", BTC)


@pytest.mark.parametrize(
    ("mode", "rest_enabled", "prefix"),
    [("inline", True, "quality:"), ("separate", True, "quality:orderbook:")],
)
async def test_quality_cache_prefix(mode, rest_enabled, prefix):
    settings = Settings(
        _env_file=None, book_sampler_process=mode, orderbook_rest_enabled=rest_enabled
    )
    redis = RedisClient(settings)
    redis.client = FakeRedis()
    monitor = QualityMonitor(settings, SimpleNamespace(), redis, key_prefix=prefix)
    monitor.metrics[BTC]["received"] = 1
    await monitor.check_silence()
    assert json.loads(await redis.client.get(prefix + BTC)) == {"received": 1}


async def test_books_refuses_inline_mode_before_connecting(monkeypatch):
    monkeypatch.setattr(books, "configure_logging", Mock())
    monkeypatch.setattr(
        books,
        "get_settings",
        lambda: Settings(
            _env_file=None,
            book_sampler_process="inline",
        ),
    )
    redis = Mock()
    monkeypatch.setattr(books, "RedisClient", redis)
    with pytest.raises(SystemExit) as exit_info:
        await books.run()
    assert exit_info.value.code == 1
    redis.assert_not_called()


@pytest.mark.parametrize("entry_point", [main, books])
async def test_separate_requires_rest_books_before_connecting(monkeypatch, entry_point):
    monkeypatch.setenv("BOOK_SAMPLER_PROCESS", "separate")
    monkeypatch.setenv("ORDERBOOK_REST_ENABLED", "false")
    monkeypatch.setattr(entry_point, "get_settings", lambda: Settings(_env_file=None))
    redis = Mock()
    monkeypatch.setattr(entry_point, "RedisClient", redis)
    with pytest.raises(
        ValidationError,
        match="BOOK_SAMPLER_PROCESS=separate requires ORDERBOOK_REST_ENABLED=true",
    ):
        await entry_point.run()
    redis.assert_not_called()


@pytest.mark.parametrize("claim_seconds", [0.5, CLAIM_LEAD_SECONDS + 0.5])
async def test_claim_latency_preserves_cold_schedule_or_starts_immediately(
    claim_seconds,
):
    cold_at = CLOSE - COLD_LEAD_SECONDS
    claim_at = cold_at - CLAIM_LEAD_SECONDS
    clock = FakeClock(claim_at - 1)
    first_request = asyncio.Event()
    starts = []

    async def get(path):
        starts.append(clock.now)
        first_request.set()
        return [book()]

    async def claim(close):
        assert close == CLOSE
        assert clock.now == pytest.approx(claim_at, abs=0.001, rel=0)
        await clock.sleep(claim_seconds)
        return True

    owner = sampler([f"TEST{i}-USDT-SWAP" for i in range(HOT_COUNT + 1)], get)

    async def scenario():
        task = asyncio.create_task(owner.run(before_sweep=claim))
        try:
            async with asyncio.timeout(5):
                await first_request.wait()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await owner.close()

    await clock.run(scenario())
    assert starts[0] == pytest.approx(
        max(cold_at, claim_at + claim_seconds), abs=0.001, rel=0
    )
    assert owner.counts["minutes_missed"] == 0


async def test_publisher_failure_future_preserves_commit_gate_and_releases_slot():
    loop = asyncio.get_running_loop()
    durable, failure = loop.create_future(), loop.create_future()
    database = SimpleNamespace(submit_book=AsyncMock(return_value=durable))
    redis = SimpleNamespace(set_latest=AsyncMock())
    quality = SimpleNamespace(check=AsyncMock())
    publisher = BookPublisher(database, redis, quality, {}, failure)
    event = OrderBookSnapshot(
        symbol=BTC,
        time=utc_timestamp(CLOSE - 1),
        receipt_timestamp=utc_timestamp(CLOSE),
        bids=[(99, 1)],
        asks=[(101, 1)],
    )
    await publisher.publish_rest_book(event)
    assert not failure.done()
    error = RuntimeError("commit failed")
    durable.set_exception(error)
    await publisher.close()
    assert failure.result() is error
    redis.set_latest.assert_not_awaited()
    quality.check.assert_awaited_once_with("orderbook", event)
    assert not publisher.writes


async def test_pacer_reports_forgiven_debt_without_changing_send_schedule():
    clock = FakeClock(CLOSE - 2)
    owner = sampler((BTC, "ETH-USDT-SWAP"))
    pacer = owner.rest.pacer
    starts = []

    async def get(path):
        await pacer.acquire()
        if not starts:
            # Simulate a synchronous stall between the grant and HTTP entry.
            clock.now += 0.5
        pacer.mark_started()
        starts.append(clock.now)
        return [book()]

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    status = owner.status()
    assert status["forgiven_count"] == status["diagnostics"]["forgiven_count"] == 1
    assert status["forgiven_seconds"] == pytest.approx(0.5)
    assert starts[1] - starts[0] == pytest.approx(pacer.interval, abs=0.001)
    assert status["diagnostics"]["max_in_flight"]["hot"] >= 1
    await owner.close()


def mock_okx_ws(monkeypatch, symbols):
    """Exercise the real feed builder and skip network transport."""
    import backend.collector.cryptofeed_wrapper as wrapper_module

    feed_factory = Mock(
        side_effect=lambda **kwargs: SimpleNamespace(
            **kwargs,
            start=Mock(),
            stop=Mock(),
            shutdown=AsyncMock(),
            connection_handlers=[],
        )
    )
    feed_factory.symbol_mapping.return_value = {symbol: symbol for symbol in symbols}
    monkeypatch.setattr(wrapper_module, "PublicOKX", feed_factory)

    async def prepare(wrapper, symbols):
        wrapper.modes_checked_at = float("inf")
        wrapper.reference_symbols = {BTC} & symbols
        return wrapper._build_feed(symbols)

    monkeypatch.setattr(CryptofeedWrapper, "_prepare_feed", prepare)

    def discovery(settings, callback, pacer):
        return SimpleNamespace(
            listing_times={},
            refresh_subscriptions=lambda: callback(symbols),
            close=AsyncMock(),
            run=asyncio.Event().wait,
            status=lambda _: {},
        )

    monkeypatch.setattr(main, "InstrumentDiscovery", discovery)
    monkeypatch.setattr(
        main,
        "Completeness",
        lambda *args, **kwargs: SimpleNamespace(
            counts={}, enabled_status=lambda: {}, start_tasks=lambda: []
        ),
    )
    return feed_factory


@pytest.mark.parametrize("mode", ["inline", "separate"])
async def test_main_runtime_mode_and_symbol_heartbeat(monkeypatch, mode):
    settings = Settings(
        _env_file=None,
        book_sampler_process=mode,
        orderbook_rest_enabled=True,
        long_short_enabled=False,
        mark_index_candles_enabled=False,
    )
    redis = FakeRedis()
    redis.connect = AsyncMock()
    redis.close = AsyncMock()
    loop = asyncio.get_running_loop()
    database = SimpleNamespace(
        connect=AsyncMock(),
        close=AsyncMock(),
        submit=AsyncMock(),
        worker=loop.create_future(),
        book_worker=loop.create_future(),
    )
    quality = QualityMonitor(settings, database, redis)
    monkeypatch.setattr(main, "get_settings", lambda: settings)
    monkeypatch.setattr(main, "configure_logging", Mock())
    monkeypatch.setattr(main, "RedisClient", lambda _: redis)
    monkeypatch.setattr(main, "TimescaleClient", lambda _: database)
    monkeypatch.setattr(main, "QualityMonitor", lambda *_: quality)
    feed = mock_okx_ws(monkeypatch, {BTC})
    constructed = Mock(
        return_value=(SimpleNamespace(close=AsyncMock(), status=dict), [])
    )
    monkeypatch.setattr(main, "start_book_runtime", constructed)
    signals = {}
    monkeypatch.setattr(loop, "add_signal_handler", signals.__setitem__)
    monkeypatch.setattr(loop, "remove_signal_handler", signals.pop)

    real_set = redis.set

    async def set_and_stop(key, *args, **kwargs):
        result = await real_set(key, *args, **kwargs)
        if key == "collector:status":
            signals[main.signal.SIGTERM]()
        return result

    monkeypatch.setattr(redis, "set", set_and_stop)
    await main.run()
    assert constructed.call_count == (1 if mode == "inline" else 0)
    assert L2_BOOK not in feed.call_args.kwargs["subscription"]
    assert L2_BOOK not in feed.call_args.kwargs["callbacks"]
    assert (("orderbook", BTC) in quality.last_received) == (mode == "inline")
    if mode == "separate":
        await quality.check_silence(quality.last_received["trade", BTC] + 121)
        quality_keys = [key for key in redis.writes if key.startswith("quality:")]
        assert quality_keys == [f"quality:{BTC}"]
        issues = [call.args[0] for call in database.submit.await_args_list]
        assert [(issue.data_type, issue.issue_type) for issue in issues] == [
            ("trade", "staleness")
        ]
    assert redis.writes.count(SYMBOLS_KEY) == 2
    assert json.loads(await redis.get(SYMBOLS_KEY))["symbols"] == [BTC]
    status = json.loads(await redis.get("collector:status"))
    assert status["book_sampler_process"] == mode
    assert status["orderbook_source"] == (
        "rest" if mode == "inline" else "rest-separate"
    )
    assert status["book_rest"] == {}

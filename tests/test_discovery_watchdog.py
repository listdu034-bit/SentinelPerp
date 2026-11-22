"""Offline discovery deadlines, feed handoffs and live symbol consumers."""

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from backend.collector import cryptofeed_wrapper as feeds
from backend.collector import instrument_discovery as instruments
from backend.collector.book_rest import BookRestSampler
from backend.collector.completeness import Completeness
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.collector.long_short import LongShortCollector
from backend.collector.mark_index_candles import ENDPOINTS, MarkIndexCandleCollector
from backend.config.settings import Settings

BTC, JCT = "BTC-USDT-SWAP", "JCT-USDT-SWAP"


@pytest.fixture
def settings():
    return Settings(_env_file=None, instrument_refresh_timeout_seconds=0.02)


@pytest.fixture
def exchanges(monkeypatch):
    made = []

    def create(options):
        exchange = SimpleNamespace(
            urls={"api": {}},
            fetch=AsyncMock(),
            load_markets=AsyncMock(),
            close=AsyncMock(),
        )
        made.append(exchange)
        return exchange

    monkeypatch.setattr(instruments.ccxt, "okx", create)
    return made


def market(symbol):
    return dict(
        id=symbol,
        swap=True,
        linear=True,
        quote="USDT",
        settle="USDT",
        active=True,
        info={"instCategory": "1"},
    )


async def hang(*args, **kwargs):
    await asyncio.Event().wait()


def wrapper(settings):
    owner = CryptofeedWrapper(
        settings,
        SimpleNamespace(),
        SimpleNamespace(),
        MagicMock(),
        MagicMock(),
    )
    owner.symbols = {BTC}
    owner.refresh_collection_modes = AsyncMock(return_value=False)
    owner.feed = SimpleNamespace(
        stop=MagicMock(), shutdown=AsyncMock(), connection_handlers=[]
    )
    return owner


def replacement():
    return SimpleNamespace(
        start=MagicMock(),
        stop=MagicMock(),
        shutdown=AsyncMock(),
        connection_handlers=[],
    )


def outcomes(logger):
    return [
        call.kwargs["outcome"]
        for call in logger.info.call_args_list
        if call.args[0] == "instrument_refresh"
    ]


async def test_discover_timeout_recreates_paced_exchange_and_next_cycle_applies(
    settings, exchanges, monkeypatch
):
    callback, logger = AsyncMock(), MagicMock()
    monkeypatch.setattr(instruments, "log", logger)
    pacer = SimpleNamespace(acquire=AsyncMock(), counts=Counter(), backoff=MagicMock())
    discovery = InstrumentDiscovery(settings, callback, pacer)
    old = discovery.exchange
    old.load_markets.side_effect = hang
    with pytest.raises(TimeoutError):
        await discovery.refresh_subscriptions()
    assert old.close.await_count == 1 and len(exchanges) == 2
    assert discovery.exchange is not old
    assert discovery.pacer is pacer
    assert discovery.status()["failures"] == discovery.status()["timeouts"] == 1
    assert discovery.last_error["stage"] == "discover"
    assert discovery.last_error["type"] == "TimeoutError"
    callback.assert_not_awaited()
    await discovery.exchange.fetch("offline-test")
    pacer.acquire.assert_awaited_once_with(1)
    discovery.exchange.load_markets.return_value = {JCT: market(JCT)}
    settings.instrument_refresh_timeout_seconds = 1
    await discovery.refresh_subscriptions()
    callback.assert_awaited_once_with({JCT})
    assert discovery.status()["last_success"] is not None
    assert discovery.last_error is None and discovery.symbols == {JCT}
    assert outcomes(logger) == ["failed", "applied"]
    await discovery.close()


async def test_discover_exception_resets_exchange_and_logs_all_outcomes(
    settings, exchanges, monkeypatch
):
    logger = MagicMock()
    monkeypatch.setattr(instruments, "log", logger)
    discovery = InstrumentDiscovery(settings, AsyncMock())
    discovery.exchange.load_markets.return_value = {BTC: market(BTC)}
    await discovery.refresh_subscriptions()
    await discovery.refresh_subscriptions()
    old = discovery.exchange
    old.load_markets.side_effect = ValueError("bad catalog")
    with pytest.raises(ValueError):
        await discovery.refresh_subscriptions()
    old.close.assert_awaited_once()
    assert discovery.exchange is not old and discovery.failures == 1
    assert discovery.timeouts == 0
    assert outcomes(logger) == ["applied", "unchanged", "failed"]
    for call in logger.info.call_args_list:
        if call.args[0] == "instrument_refresh":
            assert call.kwargs["catalog"] == 1
            assert call.kwargs["subscribed"] == 1
            assert call.kwargs["duration_seconds"] >= 0
            assert "added" in call.kwargs and "removed" in call.kwargs
    await discovery.close()


@pytest.mark.parametrize("phase", ["metadata", "build"])
async def test_prepare_timeout_keeps_old_feed_and_releases_lock_then_recovers(
    settings, exchanges, monkeypatch, phase
):
    owner = wrapper(settings)
    old, new = owner.feed, replacement()
    owner.rest = SimpleNamespace(
        get=AsyncMock(return_value=[]), pacer=SimpleNamespace(counts=Counter())
    )
    monkeypatch.setattr(feeds.PublicOKX, "_parse_symbol_data", lambda data: ({}, {}))
    build = AsyncMock(return_value=new)
    monkeypatch.setattr(feeds.asyncio, "to_thread", build)
    if phase == "metadata":
        owner.rest.get.side_effect = hang
    else:
        build.side_effect = hang
    discovery = InstrumentDiscovery(settings, owner.setup_feeds)
    owner.discovery = discovery
    discovery.symbols, discovery.initialized = {BTC}, True
    discovery.exchange.load_markets.return_value = {BTC: market(BTC), JCT: market(JCT)}
    with pytest.raises(TimeoutError):
        await discovery.refresh_subscriptions()
    assert not owner.lock.locked()
    old.stop.assert_not_called()
    old.shutdown.assert_not_awaited()
    new.start.assert_not_called()
    assert owner.feed is old and owner.symbols == {BTC}
    status = owner.connection_status()["discovery"]
    assert status["catalog"] == 2 and status["subscribed"] == 1
    assert status["pending_added"] == [JCT] and status["pending_added_count"] == 1
    assert status["pending_removed"] == [] and status["pending_removed_count"] == 0
    assert status["last_error"]["stage"] == "prepare"
    assert status["last_attempt"] and status["last_change"] is None
    assert len(exchanges) == 1  # A feed prepare timeout does not reset CCXT.
    owner.rest.get.side_effect = None
    build.side_effect = None
    settings.instrument_refresh_timeout_seconds = 1
    await discovery.refresh_subscriptions()
    old.stop.assert_called_once()
    new.start.assert_called_once()
    status = owner.connection_status()["discovery"]
    assert status["pending_added"] == [] and status["subscribed"] == 2
    assert status["last_change"]["added"] == [JCT]
    assert status["last_change"]["added_count"] == 1
    assert status["last_change"]["removed"] == []
    assert status["last_change"]["time"] and status["last_success"]
    await owner.close()
    await discovery.close()


async def test_prepare_lock_wait_is_also_bounded_without_releasing_another_owner(
    settings, monkeypatch
):
    owner = wrapper(settings)
    old = owner.feed
    owner._prepare_feed = AsyncMock()
    await owner.lock.acquire()
    try:
        with pytest.raises(TimeoutError):
            await owner.setup_feeds({BTC, JCT})
        assert owner.lock.locked()
        owner._prepare_feed.assert_not_awaited()
        old.stop.assert_not_called()
    finally:
        owner.lock.release()
        await owner.close()


async def test_switch_defers_repeated_outer_cancellation_until_new_feed_starts(
    settings,
):
    owner, entered, finish = wrapper(settings), asyncio.Event(), asyncio.Event()
    old, new = owner.feed, replacement()

    async def shutdown():
        entered.set()
        await finish.wait()

    old.shutdown.side_effect = shutdown
    owner._prepare_feed = AsyncMock(return_value=new)
    task = asyncio.create_task(owner.setup_feeds({BTC, JCT}))
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done() and owner.lock.locked()
    new.start.assert_not_called()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert owner.feed is new and owner.symbols == {BTC, JCT}
    assert not owner.lock.locked()
    new.start.assert_called_once()
    await owner.close()


async def test_slow_switch_warns_without_aborting(settings, monkeypatch):
    owner, entered, finish = wrapper(settings), asyncio.Event(), asyncio.Event()
    new, logger = replacement(), MagicMock()
    monkeypatch.setattr(feeds, "SWITCH_WARNING_SECONDS", 0.01)
    monkeypatch.setattr(feeds, "log", logger)
    logger.warning.side_effect = lambda *args, **kwargs: entered.set()

    async def shutdown():
        await finish.wait()

    owner.feed.shutdown.side_effect = shutdown
    owner._prepare_feed = AsyncMock(return_value=new)
    task = asyncio.create_task(owner.setup_feeds({BTC, JCT}))
    await asyncio.wait_for(entered.wait(), 1)
    assert not task.done()
    logger.warning.assert_called_once_with(
        "instrument_switch_slow", stage="switch", seconds=0.01
    )
    finish.set()
    await task
    new.start.assert_called_once()
    await owner.close()


async def test_monitor_prepare_timeout_does_not_kill_monitor_or_stop_old_feed(settings):
    owner = wrapper(settings)
    old = owner.feed
    done = asyncio.get_running_loop().create_future()
    done.set_result(None)
    owner.feed_tasks = {done}
    owner._prepare_feed = AsyncMock(side_effect=hang)
    owner.redis.connection = lambda: SimpleNamespace(
        set=AsyncMock(side_effect=asyncio.CancelledError)
    )
    with pytest.raises(asyncio.CancelledError):
        await owner.monitor()
    assert not owner.lock.locked()
    old.stop.assert_not_called()
    owner._prepare_feed.assert_awaited_once_with({BTC})
    await owner.close()


def test_discovery_pending_and_change_lists_are_bounded_with_full_counts(
    settings, exchanges
):
    discovery = InstrumentDiscovery(settings, AsyncMock())
    discovery.catalog = {f"NEW{i}-USDT-SWAP" for i in range(30)}
    subscribed = {f"OLD{i}-USDT-SWAP" for i in range(25)}
    status = discovery.status(subscribed)
    assert len(status["pending_added"]) == len(status["pending_removed"]) == 20
    assert status["pending_added_count"] == 30
    assert status["pending_removed_count"] == 25
    delta = discovery._delta(discovery.catalog, subscribed)
    assert delta["added_count"] == 30 and delta["removed_count"] == 25
    assert len(delta["added"]) == len(delta["removed"]) == 20


async def test_all_four_consumers_use_current_symbols_after_a_feed_change(settings):
    owner = wrapper(settings)

    def getter():
        return owner.symbols

    rest = SimpleNamespace(
        get=AsyncMock(return_value=[]), pacer=SimpleNamespace(counts=Counter())
    )
    db = SimpleNamespace(settings=settings, wait_for_background=AsyncMock())
    books = BookRestSampler(rest, getter, AsyncMock())
    ratios = LongShortCollector(db, rest, getter)
    ratios.load_latest = AsyncMock()
    ratios.persist = AsyncMock()
    candles = MarkIndexCandleCollector(db, {}, getter)
    candles.request = AsyncMock(return_value=([], None))
    candles.enqueue_live = AsyncMock()
    completeness = Completeness(db, rest, MagicMock(), getter)
    query = AsyncMock(return_value=[])
    context = AsyncMock()
    context.__aenter__.return_value = SimpleNamespace(fetch=query)
    db.transaction = lambda: context
    for consumer in (books, ratios, candles, completeness):
        assert consumer.symbols() == {BTC}
    owner._prepare_feed = AsyncMock(return_value=replacement())
    await owner.setup_feeds({BTC, JCT})
    assert books.ordered_symbols() == [BTC, JCT]
    await ratios.round()
    ratios.load_latest.assert_awaited_once_with([BTC, JCT])
    await candles.fetch_live()
    assert {call.args[:2] for call in candles.request.call_args_list} == {
        (symbol, source) for symbol in (BTC, JCT) for source in ENDPOINTS
    }
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    await completeness.candle_gaps(end - timedelta(minutes=1), end)
    assert query.call_args.args[1] == [BTC, JCT]
    await owner.close()


def test_refresh_timeout_setting_default_and_positive_constraint():
    assert Settings(_env_file=None).instrument_refresh_timeout_seconds == 60
    with pytest.raises(ValidationError):
        Settings(_env_file=None, instrument_refresh_timeout_seconds=0)


async def test_monitor_rebuild_reads_symbols_after_acquiring_the_lock(settings):
    owner = wrapper(settings)
    new = replacement()
    owner._prepare_feed = AsyncMock(return_value=new)
    await owner.lock.acquire()
    task = asyncio.create_task(owner.setup_feeds(None))
    await asyncio.sleep(0)
    owner.symbols = {BTC, JCT}
    owner.lock.release()
    await task
    owner._prepare_feed.assert_awaited_once_with({BTC, JCT})
    assert owner.symbols == {BTC, JCT}
    await owner.close()

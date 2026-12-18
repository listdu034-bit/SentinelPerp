"""Offline minute-close behavior. No sockets, database or Redis required."""

import asyncio
import heapq
import json
from collections import Counter
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptofeed.defines import L2_BOOK
from cryptofeed.symbols import Symbols

from backend.collector.book_rest import (
    COLD_LEAD_SECONDS,
    HOT_LEAD_SECONDS,
    REQUEST_INTERVAL,
    BookPacer,
    BookRestSampler,
)
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper, PublicOKX
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.rest import RestClient, RestPacer
from backend.config.settings import Settings
from backend.storage.models import utc_timestamp

CLOSE = 1800000000
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"


def book(**updates):
    return {
        "ts": str(CLOSE * 1000 - 1123),
        "bids": [["99", "2", "0", "1"]],
        "asks": [["101", "3", "0", "1"]],
        **updates,
    }


def sampler(symbols=(BTC, ETH), get=None):
    rest = SimpleNamespace(
        get=get or AsyncMock(return_value=[book()]),
        pacer=BookPacer(),
    )
    return BookRestSampler(rest, lambda: set(symbols), AsyncMock())


async def test_retry_missing_and_never_carry_forward():
    calls = Counter()

    async def get(path):
        symbol = BTC if BTC in path else ETH
        calls[symbol] += 1
        if symbol == ETH or calls[symbol] == 1:
            raise ValueError("unavailable")
        return [book()]

    owner = sampler(get=get)
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
        assert calls == {BTC: 2, ETH: 2}
        assert owner.counts["rows"] == owner.counts["failures"] == 1
        event = owner.publish.call_args.args[0]
        assert CLOSE - 60 <= event.time.timestamp() < CLOSE
        assert event.book_timestamp.timestamp() == CLOSE - 1.123
        owner.rest.get = AsyncMock(side_effect=ValueError("down"))
        await owner.sweep(CLOSE)
    assert owner.publish.await_count == 1
    assert owner.counts["failures"] == 3


@pytest.mark.parametrize(
    "bad",
    [
        book(asks=[["98", "1"]]),
        book(bids=[]),
        book(bids=[["NaN", "1"]]),
        book(bids=[["99"]]),
        book(ts="bad"),
    ],
)
async def test_invalid_books_rejected(bad):
    owner = sampler((BTC,), AsyncMock(return_value=[bad]))
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    owner.publish.assert_not_awaited()
    assert owner.rest.get.await_count == 2
    assert owner.counts["failures"] == 1
    assert owner.status()["band_invalid"] == {}
    assert owner.status()["endpoint_failures"] == {
        "books": {"validation": 2},
        "books-full": {},
    }


async def test_priority_and_twenty_levels():
    owner = sampler((BTC, ETH, "ALT-USDT-SWAP"))
    owner.priority = {BTC: 100, ETH: 50, "ALT-USDT-SWAP": 1}
    assert owner.ordered_symbols() == [BTC, ETH, "ALT-USDT-SWAP"]
    owner.rest.get.return_value = [
        book(
            bids=[[str(99 - i), "1"] for i in range(25)],
            asks=[[str(101 + i), "1"] for i in range(25)],
        )
    ]
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    assert BTC in owner.rest.get.call_args_list[0].args[0]
    assert ETH in owner.rest.get.call_args_list[1].args[0]
    assert all(
        len(c.args[0].bids) == len(c.args[0].asks) == 20
        for c in owner.publish.call_args_list
    )


async def test_absolute_schedule_missed_minutes_and_no_overlap():
    owner = sampler()
    now = [CLOSE - 1]
    closes = []
    slipped = [False]
    active = False

    async def sleep(seconds):
        assert seconds >= 0
        now[0] += seconds
        if not slipped[0]:
            now[0] += 121
            slipped[0] = True

    async def sweep(close):
        nonlocal active
        assert not active
        active = True
        closes.append(close)
        now[0] += 5
        active = False
        if len(closes) == 2:
            raise RuntimeError("done")

    owner.sweep = sweep
    with (
        patch("backend.collector.book_rest.time", side_effect=lambda: now[0]),
        patch("backend.collector.book_rest.asyncio.sleep", side_effect=sleep),
    ):
        with pytest.raises(RuntimeError, match="done"):
            await owner.run()
    assert closes == [CLOSE + 180, CLOSE + 240]
    assert owner.counts["minutes_missed"] == 3


async def test_pacing_and_endpoint_backoff():
    pacer = BookPacer()
    client = RestClient("https://invalid.local", pacer)
    client.http.read = AsyncMock(
        side_effect=[json.dumps({"code": "50011"}), json.dumps({"data": []})]
    )
    try:
        starts = []
        loop = asyncio.get_running_loop()
        for _ in range(4):
            await pacer.acquire(0)
            starts.append(loop.time())
        assert all(b - a >= 0.05 for a, b in zip(starts, starts[1:]))
        with pytest.raises(ValueError):
            await client.get("/books")
        assert pacer.counts["rate_limits"] == 1
        assert pacer.next_request - loop.time() > 1.9
        pacer.cooldown_until = loop.time() + 0.02
        pacer.next_request = pacer.cooldown_until
        before = loop.time()
        await client.get("/books")
        assert loop.time() - before >= 0.019
        assert RestPacer().interval == 0.205
    finally:
        await pacer.close()
        await client.close()


@pytest.mark.parametrize("rest_enabled, expected", [(True, 15), (False, 18)])
async def test_real_connection_layout_and_legacy_path(rest_enabled, expected):
    mapping = {f"S{i}-USDT-PERP": f"S{i}-USDT-SWAP" for i in range(289)}
    Symbols.set("OKX", mapping, {})
    settings = Settings(_env_file=None, orderbook_rest_enabled=rest_enabled)
    wrapper = CryptofeedWrapper(
        settings,
        SimpleNamespace(),
        SimpleNamespace(),
        SimpleNamespace(),
        SimpleNamespace(),
    )
    with patch.object(PublicOKX, "symbol_mapping", return_value=mapping):
        feed = wrapper._build_feed(set(mapping.values()))
    connections = feed.connect()
    try:
        assert (
            feed.websocket_channels[L2_BOOK] in feed.subscription
        ) is not rest_enabled
        assert len(connections) == expected  # 12/15 public + 3 business.
        assert PublicOKX._book is PublicOKX.__bases__[0]._book
        if rest_enabled:
            for connection, *_ in connections:
                assert feed.websocket_channels[L2_BOOK] not in connection.subscription
    finally:
        await feed.shutdown()


async def test_quality_uses_exchange_time_and_minute_silence_threshold():
    owner = sampler((BTC,))
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    event = owner.publish.call_args.args[0]
    db = SimpleNamespace(submit=AsyncMock())
    quality = QualityMonitor(
        Settings(_env_file=None), db, SimpleNamespace(set_quality_many=AsyncMock())
    )
    await quality.check("orderbook", event)
    await quality.check_silence(CLOSE + 75)
    db.submit.assert_not_awaited()
    await quality.check_silence(CLOSE + 122)
    assert db.submit.call_args.args[0].issue_type == "staleness"


async def test_writer_durability_before_latest_and_status():
    from backend.collector.book_runtime import BookPublisher

    owner = sampler((BTC,))
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    event = owner.publish.call_args.args[0]
    durable = asyncio.get_running_loop().create_future()
    redis = SimpleNamespace(set_latest=AsyncMock())
    db = SimpleNamespace(
        submit_book=AsyncMock(return_value=durable), book_queue=asyncio.Queue(578)
    )
    publisher = BookPublisher(
        db,
        redis,
        SimpleNamespace(check=AsyncMock()),
        {},
        asyncio.get_running_loop().create_future(),
    )
    task = asyncio.create_task(publisher.publish_rest_book(event))
    await asyncio.sleep(0)
    redis.set_latest.assert_not_awaited()
    durable.set_result(None)
    await task
    await publisher.close()
    redis.set_latest.assert_awaited_once_with("orderbook", event)
    assert publisher.last_message["orderbook"] == CLOSE - 1


async def test_priority_refresh_is_hourly_and_retains_on_failure():
    owner = sampler()
    owner.rank = AsyncMock(side_effect=[{BTC: 10}, ValueError("offline")])
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 2:
            raise asyncio.CancelledError

    with patch("backend.collector.book_rest.asyncio.sleep", side_effect=sleep):
        with pytest.raises(asyncio.CancelledError):
            await owner.refresh_priority()
    assert sleeps == [3600, 3600]
    assert owner.priority == {BTC: 10}


async def test_http_429_backs_off_only_book_budget():
    class RateLimitError(Exception):
        status = 429

    books = BookPacer()
    repair = RestPacer()
    client = RestClient("https://invalid.local", books)
    client.http.read = AsyncMock(side_effect=RateLimitError)
    try:
        with pytest.raises(RateLimitError):
            await client.get("/books")
        assert books.counts["rate_limits"] == books.counts["failures"] == 1
        assert books.next_request - asyncio.get_running_loop().time() > 1.9
        assert repair.next_request == 0
    finally:
        await client.close()
        await books.close()
        await repair.close()


async def test_feature_query_requires_target_minute_and_missing_stays_null():
    from datetime import timedelta

    from backend.features.calculator import MarketFeatureCalculator

    context = AsyncMock()
    minute = utc_timestamp(1700000040)
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[]),
        fetchval=AsyncMock(return_value=None),
        fetchrow=AsyncMock(
            side_effect=[
                {"time": None, "trade_count": 0, "buy_notional": 0, "sell_notional": 0},
                None,
                {"time": None, "liq_count": 0, "long_notional": 0, "short_notional": 0},
            ]
        ),
        execute=AsyncMock(),
        transaction=lambda **kwargs: context,
    )
    context.__aenter__.return_value = db
    calculator = MarketFeatureCalculator(SimpleNamespace(acquire=lambda: context))
    result = await calculator.calculate(BTC, minute, 0.01)
    query = next(
        c for c in db.fetch.call_args_list if "orderbook_snapshots" in c.args[0]
    )
    assert (
        "(time >= $3 - interval '1 minute' OR book_timestamp IS NULL)" in query.args[0]
    )
    assert query.args[2:] == (
        minute - timedelta(minutes=1),
        minute + timedelta(minutes=1),
    )
    assert result.obi is None
    assert result.spread_bps is None


async def test_status_exposes_sampler_state_without_table_scan():
    from backend.api.routes.status import system_status

    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[]), fetchval=AsyncMock(return_value=1)
    )
    redis = SimpleNamespace(
        get=AsyncMock(
            side_effect=[
                None,
                json.dumps(
                    {
                        "orderbook_source": "rest",
                        "book_rest": {"sweeps": 2, "failures": 1},
                        "last_message": {"orderbook": CLOSE + 1},
                    }
                ),
                None,
            ]
        ),
        set=AsyncMock(),
        info=AsyncMock(return_value={"used_memory": 1}),
        dbsize=AsyncMock(return_value=1),
    )
    status = await system_status(db, redis)
    assert status.collector == {
        "source": "rest",
        "sweeps": 2,
        "failures": 1,
        "last_message": CLOSE + 1,
    }
    assert "FROM orderbook_snapshots" not in db.fetch.call_args.args[0]


@pytest.mark.parametrize("offset", [-3600, -0.001, 0])
async def test_preclose_response_keeps_true_old_timestamp(offset):
    owner = sampler(
        (BTC,), AsyncMock(return_value=[book(ts=str(int((CLOSE + offset) * 1000)))])
    )
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    event = owner.publish.call_args.args[0]
    assert event.book_timestamp == utc_timestamp(int((CLOSE + offset) * 1000) / 1000)
    assert owner.rest.get.await_count == 1
    assert owner.counts["rows_before_close"] == int(offset < 0)
    assert owner.counts["failures"] == 0


async def test_postclose_timestamp_rejected_and_reason_is_visible():
    owner = sampler((BTC,), AsyncMock(return_value=[book(ts=str((CLOSE + 10) * 1000))]))
    with (
        patch("backend.collector.book_rest.time", return_value=CLOSE - 1),
        patch("backend.collector.book_rest.log.warning") as warning,
    ):
        await owner.sweep(CLOSE)
    assert warning.call_args.kwargs["failure_reasons"] == {"after_close": 2}
    assert owner.counts["rows_before_close"] == 0
    assert owner.counts["after_close"] == 2
    owner.publish.assert_not_awaited()


async def test_per_sweep_failure_reasons_do_not_accumulate():
    from backend.collector.rest import OkxError

    class HttpError(Exception):
        status = 503

    errors = [HttpError(), OkxError("50011"), TimeoutError(), ValueError("bad book")]
    symbols = [f"S{i}-USDT-SWAP" for i in range(len(errors))]

    async def get(path):
        index = next(i for i, symbol in enumerate(symbols) if symbol in path)
        raise errors[index]

    owner = sampler(symbols, get)
    with (
        patch("backend.collector.book_rest.time", return_value=CLOSE - 1),
        patch("backend.collector.book_rest.log.warning") as warning,
    ):
        await owner.sweep(CLOSE)
        await owner.sweep(CLOSE)
    assert warning.call_count == 2
    for call in warning.call_args_list:
        assert call.kwargs["failure_reasons"] == {
            "http_503": 2,
            "okx_50011": 2,
            "timeout": 2,
            "validation": 2,
        }
        assert call.kwargs["missing"] == 4


@pytest.mark.parametrize("failure", ["redis", "json"])
async def test_status_cache_failure_does_not_stop_monitor(failure):
    redis = SimpleNamespace(
        connection=lambda: SimpleNamespace(
            set=AsyncMock(
                side_effect=ConnectionError("offline") if failure == "redis" else None
            )
        )
    )
    wrapper = CryptofeedWrapper(
        Settings(_env_file=None),
        SimpleNamespace(),
        redis,
        SimpleNamespace(statistics=lambda: {}),
        SimpleNamespace(),
    )
    if failure == "json":
        wrapper.last_message["unserializable"] = object()
    with (
        patch(
            "backend.collector.cryptofeed_wrapper.asyncio.sleep",
            side_effect=[None, asyncio.CancelledError],
        ),
        patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        patch("backend.collector.cryptofeed_wrapper.log.info") as info,
    ):
        with pytest.raises(asyncio.CancelledError):
            await wrapper.monitor()
    assert warning.call_count == 2
    assert info.call_count == 1
    assert all(
        c.args == ("collector_status_cache_failed",) for c in warning.call_args_list
    )
    assert not wrapper.failure.done()


def quiet_feed():
    from cryptofeed.defines import TRADES

    Symbols.set("OKX", {"BTC-USDT-PERP": BTC}, {})
    return PublicOKX(symbols=["BTC-USDT-PERP"], channels=[TRADES], timeout=30)


async def test_text_pongs_keep_quiet_connection_beyond_watchdog_timeout():
    from cryptofeed.connection_handler import ConnectionHandler

    feed = quiet_feed()
    clock = [1_000_000.0]
    started = clock[0]
    connection = SimpleNamespace(
        is_open=True,
        last_message=clock[0],
        address="wss://ws.okx.com/ws/v5/public",
        subscription={"trades": ["BTC-USDT-SWAP"]},
        uuid="quiet",
        close=AsyncMock(),
    )
    watcher = ConnectionHandler(connection, None, None, None, -1, timeout=30)

    async def write(message):
        assert message == "ping"
        # Simulate a received text pong (WSAsyncConn.read timestamps it).
        connection.last_message = clock[0]
        await feed.message_handler("pong", connection, clock[0])
        with patch(
            "cryptofeed.connection_handler.asyncio.sleep",
            side_effect=asyncio.CancelledError,
        ):
            with pytest.raises(asyncio.CancelledError):
                await watcher._watcher()
        connection.close.assert_not_awaited()

    connection.write = AsyncMock(side_effect=write)

    async def tick(seconds):
        assert seconds == feed._stall_tick
        clock[0] += seconds
        if clock[0] > started + 40:
            raise asyncio.CancelledError

    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock[0],
            ),
            patch(
                "backend.collector.cryptofeed_wrapper.asyncio.sleep", side_effect=tick
            ),
            patch(
                "cryptofeed.connection_handler.time.time", side_effect=lambda: clock[0]
            ),
        ):
            feed._arm_stall(connection)
            with pytest.raises(asyncio.CancelledError):
                await feed._probe(connection)
        # A pong every probe (5s) keeps last_message inside the 30s watcher.
        assert connection.write.await_count == 8
        assert connection.last_message == started + 40
        assert connection._feed_stall.pong_timeouts == 0
        assert not connection._feed_stall.stalled
        connection.close.assert_not_awaited()
    finally:
        await feed.shutdown()


async def test_real_ws_read_timestamps_text_pong_without_market_dispatch():
    from cryptofeed.connection import WSAsyncConn
    from websockets.protocol import State

    class Transport:
        state = State.OPEN

        async def __aiter__(self):
            yield "pong"
            self.state = State.CLOSED

    feed = quiet_feed()
    connection = WSAsyncConn("wss://invalid.local", "quiet")
    connection.conn = Transport()
    try:
        with (
            patch("cryptofeed.connection.time.time", return_value=1000),
            patch.object(
                PublicOKX.__bases__[0], "message_handler", new_callable=AsyncMock
            ) as parent,
        ):
            async for message in connection.read():
                await feed.message_handler(message, connection, connection.last_message)
        assert connection.last_message == 1000
        parent.assert_not_awaited()
    finally:
        await feed.shutdown()


async def test_keepalive_reconnect_replaces_owner_and_shutdown_cancels_it():
    feed = quiet_feed()
    connection = SimpleNamespace(subscription={"trades": [BTC]}, write=AsyncMock())

    async def blocked(conn):
        await asyncio.Event().wait()

    feed._probe = AsyncMock(side_effect=blocked)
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


async def test_keepalive_send_failure_closes_socket_for_reconnect():
    feed = quiet_feed()
    clock = [1_000.0]
    connection = SimpleNamespace(
        is_open=True,
        last_message=None,
        address="wss://ws.okx.com/ws/v5/public",
        subscription={"trades": ["BTC-USDT-SWAP"]},
        write=AsyncMock(side_effect=ConnectionError),
        close=AsyncMock(),
    )

    async def tick(seconds):
        assert seconds == feed._stall_tick
        clock[0] += seconds

    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock[0],
            ),
            patch(
                "backend.collector.cryptofeed_wrapper.asyncio.sleep", side_effect=tick
            ),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            feed._arm_stall(connection)
            await feed._probe(connection)
        connection.close.assert_awaited_once()
        warning.assert_called_once()
        assert warning.call_args.args == ("feed_keepalive_failed",)
    finally:
        await feed.shutdown()


async def test_silent_dead_peer_still_triggers_library_watchdog():
    from cryptofeed.connection_handler import ConnectionHandler

    connection = SimpleNamespace(
        is_open=True, last_message=1000, uuid="dead", close=AsyncMock()
    )
    watcher = ConnectionHandler(connection, None, None, None, -1, timeout=30)
    with patch("cryptofeed.connection_handler.time.time", return_value=1040):
        await watcher._watcher()
    connection.close.assert_awaited_once()


class FakeClock:
    """Advance real asyncio timers and fake HTTP sleeps without wall-clock waits."""

    def __init__(self, now):
        self.now = now
        self.waiters = []
        self.sequence = 0
        self.real_sleep = asyncio.sleep

    async def sleep(self, delay):
        if delay <= 0:
            await self.real_sleep(0)
            return
        future = asyncio.get_running_loop().create_future()
        self.sequence += 1
        heapq.heappush(self.waiters, (self.now + delay, self.sequence, future))
        await future

    async def run(self, coroutine):
        loop = asyncio.get_running_loop()
        with ExitStack() as stack:
            stack.enter_context(
                patch("backend.collector.book_rest.time", side_effect=lambda: self.now)
            )
            stack.enter_context(
                patch(
                    "backend.collector.book_rest.asyncio.sleep", side_effect=self.sleep
                )
            )
            stack.enter_context(patch.object(loop, "time", lambda: self.now))
            task = asyncio.create_task(coroutine)
            try:
                for _ in range(10000):
                    for _ in range(12):
                        await self.real_sleep(0)
                    if task.done():
                        return await task
                    while self.waiters and self.waiters[0][2].done():
                        heapq.heappop(self.waiters)
                    timers = [
                        handle.when()
                        for handle in loop._scheduled
                        if not handle.cancelled()
                    ]
                    if self.waiters:
                        timers.append(self.waiters[0][0])
                    assert timers, "Fake-clock task has no wake-up"
                    self.now = max(self.now, min(timers)) + 0.00001
                    # Epoch-sized fake time otherwise rounds away loop clock_resolution.
                    while self.waiters and self.waiters[0][0] <= self.now:
                        _, _, future = heapq.heappop(self.waiters)
                        if not future.done():
                            future.set_result(None)
                raise AssertionError("Fake-clock scheduler did not finish")
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)


def symbol_from(path):
    return parse_qs(urlsplit(path).query)["instId"][0]


async def test_two_phase_order_and_hot_preempts_unfinished_cold():
    symbols = [BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(58))]
    owner = sampler(symbols)
    owner.priority = {s: len(symbols) - i for i, s in enumerate(symbols)}
    clock = FakeClock(CLOSE - COLD_LEAD_SECONDS)
    starts = []

    async def get(path):
        symbol = symbol_from(path)
        started = clock.now
        starts.append((symbol, started))
        is_cold = symbol not in symbols[:20]
        delay = 11 if is_cold and started < CLOSE - 5 else 0.2
        await clock.sleep(delay)
        return [book(ts=str(int((started - 0.01) * 1000)))]

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    cold_starts = [(s, t) for s, t in starts if s not in symbols[:20]]
    hot_starts = [(s, t) for s, t in starts if s in symbols[:20]]
    assert cold_starts[0][0] == symbols[-1]
    assert cold_starts[0][1] == CLOSE - COLD_LEAD_SECONDS
    assert [s for s, _ in hot_starts] == symbols[:20]
    assert hot_starts[0][1] == pytest.approx(
        CLOSE - HOT_LEAD_SECONDS, abs=REQUEST_INTERVAL + 0.001
    )
    assert any(t > hot_starts[-1][1] for _, t in cold_starts)
    assert all(t < CLOSE for _, t in starts)
    assert len(starts) == owner.counts["rows"] == len(symbols)
    assert owner.counts["failures"] == 0


@pytest.mark.parametrize("offset", [-30, -12, -1])
async def test_startup_joins_upcoming_close_inside_cold_window(offset):
    owner = sampler()
    clock = FakeClock(CLOSE + offset)
    seen = []

    async def once(close):
        seen.append((close, clock.now))
        raise RuntimeError("one sweep")

    owner.sweep = once
    with pytest.raises(RuntimeError, match="one sweep"):
        await clock.run(owner.run())
    assert seen[0][0] == CLOSE
    assert seen[0][1] == pytest.approx(
        max(CLOSE + offset, CLOSE - COLD_LEAD_SECONDS), abs=0.0001
    )
    assert owner.counts["minutes_missed"] == 0


async def test_no_start_at_close_and_not_reached_includes_cold():
    symbols = [BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(30))]
    owner = sampler(symbols)
    clock = FakeClock(CLOSE - REQUEST_INTERVAL - 0.01)
    starts = []

    async def get(path):
        starts.append((symbol_from(path), clock.now))
        await clock.sleep(0.1)
        return [book(ts=str((CLOSE - 1) * 1000))]

    owner.rest.get = get
    with patch("backend.collector.book_rest.log.warning") as warning:
        await clock.run(owner.sweep(CLOSE))
    assert [s for s, _ in starts] == [BTC, ETH]
    assert all(t < CLOSE for _, t in starts)
    assert owner.counts["rows"] == 2
    assert owner.counts["not_reached"] == len(symbols) - 2
    assert warning.call_args.kwargs["failure_reasons"] == {
        "not_reached": len(symbols) - 2
    }


async def test_response_after_close_with_preclose_ts_is_accepted():
    owner = sampler((BTC,))
    clock = FakeClock(CLOSE - 0.2)

    async def get(path):
        await clock.sleep(0.4)
        return [book(ts=str((CLOSE - 0.01) * 1000))]

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    event = owner.publish.call_args.args[0]
    assert event.receipt_timestamp.timestamp() > CLOSE
    assert event.book_timestamp.timestamp() <= CLOSE
    assert event.time.timestamp() < CLOSE
    assert owner.counts["rows"] == 1
    assert owner.counts["after_close"] == 0


async def test_response_postclose_ts_is_not_retried_after_close():
    owner = sampler((BTC,))
    clock = FakeClock(CLOSE - 0.01)

    async def get(path):
        await clock.sleep(0.02)
        return [book(ts=str((CLOSE + 0.001) * 1000))]

    owner.rest.get = AsyncMock(side_effect=get)
    await clock.run(owner.sweep(CLOSE))
    assert owner.rest.get.await_count == 1
    assert owner.counts["after_close"] == 1
    assert owner.counts["failures"] == 1
    owner.publish.assert_not_awaited()


async def test_preclose_failure_retries_once_without_carry_forward():
    owner = sampler((BTC,))
    clock = FakeClock(CLOSE - 2)
    starts = []

    async def get(path):
        starts.append(clock.now)
        raise TimeoutError

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    assert len(starts) == 2
    assert all(t < CLOSE for t in starts)
    assert owner.counts["failures"] == 1
    owner.publish.assert_not_awaited()


async def test_drain_cancels_slow_response_at_five_seconds():
    owner = sampler((BTC,))
    clock = FakeClock(CLOSE - 1)
    cancelled = []

    async def get(path):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(clock.now)

    owner.rest.get = get
    with patch("backend.collector.book_rest.log.warning") as warning:
        await clock.run(owner.sweep(CLOSE))
    assert cancelled == pytest.approx([CLOSE + 5], abs=0.0001)
    assert owner.counts["not_reached"] == 0
    assert warning.call_args.kwargs["failure_reasons"] == {"deadline": 1}
    owner.publish.assert_not_awaited()


async def test_dispatcher_reuses_one_budget_grant_per_real_rest_call():
    clock = FakeClock(CLOSE - 2)
    pacer = BookPacer()
    client = RestClient("https://invalid.local", pacer)
    starts = []

    async def read(address):
        starts.append(clock.now)
        return json.dumps({"code": "0", "data": [book(ts=str((CLOSE - 1) * 1000))]})

    client.http.read = read
    owner = BookRestSampler(client, lambda: {BTC, ETH}, AsyncMock())
    try:
        await clock.run(owner.sweep(CLOSE))
        assert len(starts) == pacer.counts["requests"] == 2
        assert starts[1] - starts[0] == pytest.approx(REQUEST_INTERVAL, abs=0.0001)
    finally:
        await client.close()


async def test_stall_after_budget_grant_cannot_start_after_close():
    owner = sampler((BTC,))
    clock = FakeClock(CLOSE - 0.1)
    old_sleep = clock.sleep
    stalled = [False]

    async def sleep(delay):
        if delay == 0 and not stalled[0]:
            stalled[0] = True
            clock.now = CLOSE + 1
        await old_sleep(delay)

    clock.sleep = sleep
    await clock.run(owner.sweep(CLOSE))
    owner.rest.get.assert_not_awaited()
    owner.publish.assert_not_awaited()
    assert owner.counts["not_reached"] == 1
    assert owner.counts["minutes_missed"] == 1


async def test_rank_and_active_membership_are_frozen_until_next_sweep():
    symbols = [BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(22))]
    active = set(symbols)
    owner = sampler(symbols)
    owner.symbols = lambda: active
    owner.priority = {s: len(symbols) - i for i, s in enumerate(symbols)}
    clock = FakeClock(CLOSE - COLD_LEAD_SECONDS)
    starts = []

    async def get(path):
        symbol = symbol_from(path)
        starts.append((symbol, clock.now))
        if len(starts) == 1:
            owner.priority["S21-USDT-SWAP"] = 100
            owner.priority["S00-USDT-SWAP"] = -1
        return [book(ts=str(int((clock.now - 0.01) * 1000)))]

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    first_hot = [s for s, t in starts if t >= CLOSE - HOT_LEAD_SECONDS]
    assert "S00-USDT-SWAP" in first_hot
    assert "S21-USDT-SWAP" not in first_hot
    active.remove("S20-USDT-SWAP")
    active.add("NEW-USDT-SWAP")
    owner.priority["NEW-USDT-SWAP"] = 99
    starts.clear()
    clock.now = CLOSE + 60 - COLD_LEAD_SECONDS
    await clock.run(owner.sweep(CLOSE + 60))
    second_hot = [s for s, t in starts if t >= CLOSE + 60 - HOT_LEAD_SECONDS]
    assert "S21-USDT-SWAP" in second_hot and "NEW-USDT-SWAP" in second_hot
    assert "S00-USDT-SWAP" not in second_hot
    assert len(starts) == len({s for s, _ in starts}) == len(active)
    assert "S20-USDT-SWAP" not in {s for s, _ in starts}


async def test_empty_rank_still_reserves_btc_eth_for_hot_phase():
    owner = sampler([BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(22))])
    clock = FakeClock(CLOSE - COLD_LEAD_SECONDS)
    starts = []

    async def get(path):
        starts.append((symbol_from(path), clock.now))
        return [book(ts=str(int((clock.now - 0.01) * 1000)))]

    owner.rest.get = get
    await clock.run(owner.sweep(CLOSE))
    assert [s for s, t in starts if t >= CLOSE - HOT_LEAD_SECONDS][:2] == [BTC, ETH]
    assert all(t < CLOSE for _, t in starts)


async def test_real_dispatcher_send_spacing_survives_mid_sweep_stalls():
    symbols = [BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(38))]
    clock = FakeClock(CLOSE - COLD_LEAD_SECONDS)
    client = RestClient("https://invalid.local", BookPacer())
    starts = []
    stalled = set()
    old_sleep = clock.sleep

    async def read(address):
        starts.append(clock.now)
        return json.dumps(
            {"code": "0", "data": [book(ts=str(int((clock.now - 0.01) * 1000)))]}
        )

    async def sleep(delay):
        # Suspend a just-reserved request before its HTTP coroutine consumes it,
        # once during cold and once during hot. This reproduced the old bunching.
        if delay == 0 and len(starts) in (5, 25) and len(starts) not in stalled:
            stalled.add(len(starts))
            clock.now += 0.3
        await old_sleep(delay)

    clock.sleep = sleep
    client.http.read = read
    owner = BookRestSampler(client, lambda: set(symbols), AsyncMock())
    try:
        await clock.run(owner.sweep(CLOSE))
        assert stalled == {5, 25}
        assert len(starts) == owner.counts["rows"] == len(symbols)
        assert min(b - a for a, b in zip(starts, starts[1:])) >= REQUEST_INTERVAL * 0.8
        assert all(t < CLOSE for t in starts)
    finally:
        await client.close()


@pytest.mark.parametrize("late", [False, True])
async def test_product_50011_backs_off_all_books_and_never_retries_past_close(late):
    symbols = (
        {BTC, ETH} if late else {BTC, ETH, *(f"S{i:02}-USDT-SWAP" for i in range(22))}
    )
    clock = FakeClock(CLOSE - HOT_LEAD_SECONDS if late else CLOSE - COLD_LEAD_SECONDS)
    client = RestClient("https://invalid.local", BookPacer())
    starts = []
    limited_at = []

    async def read(address):
        symbol = symbol_from(address)
        starts.append((symbol, clock.now))
        if len(starts) == 1:
            await clock.sleep(1 if late else 0.04)
            limited_at.append(clock.now)
            return json.dumps({"code": "50011", "msg": "rate limit"})
        return json.dumps(
            {"code": "0", "data": [book(ts=str(int((clock.now - 0.01) * 1000)))]}
        )

    client.http.read = read
    owner = BookRestSampler(client, lambda: symbols, AsyncMock())
    try:
        await clock.run(owner.sweep(CLOSE))
        assert owner.status()["rate_limits"] == 1
        assert all(t < CLOSE for _, t in starts)
        assert all(t >= limited_at[0] + 2 for _, t in starts if t > limited_at[0])
        assert max(Counter(s for s, _ in starts).values()) <= 2
        if late:
            assert len(starts) == 2
            assert owner.counts["rows"] == 1 and owner.counts["failures"] == 1
        else:
            assert len(starts) == len(symbols) + 1
            assert owner.counts["rows"] == len(symbols)
    finally:
        await client.close()


async def test_prepaid_request_honors_new_cooldown_and_start_deadline():
    clock = FakeClock(CLOSE - 2)
    client = RestClient("https://invalid.local", BookPacer())
    starts = []
    cooled = [False]
    old_sleep = clock.sleep

    async def read(address):
        starts.append((symbol_from(address), clock.now))
        return json.dumps(
            {"code": "0", "data": [book(ts=str(int((clock.now - 0.01) * 1000)))]}
        )

    async def sleep(delay):
        if delay == 0 and len(starts) == 1 and not cooled[0]:
            cooled[0] = True
            client.pacer.backoff()
        await old_sleep(delay)

    clock.sleep = sleep
    client.http.read = read
    owner = BookRestSampler(client, lambda: {BTC, ETH}, AsyncMock())
    try:
        await clock.run(owner.sweep(CLOSE))
        assert cooled[0]
        assert [s for s, _ in starts] == [BTC]
        assert owner.status()["rate_limits"] == 1
        assert owner.counts["not_reached"] == 1
        assert owner.counts["rows"] == 1
        assert clock.now <= CLOSE + 0.0001
    finally:
        await client.close()


async def test_multiple_stale_prepaid_tasks_cannot_bunch_on_resume():
    from backend.collector import book_rest

    clock = FakeClock(CLOSE - HOT_LEAD_SECONDS)
    pacer = BookPacer()
    client = RestClient("https://invalid.local", pacer)
    starts = []

    async def read(address):
        starts.append(clock.now)
        return json.dumps(
            {"code": "0", "data": [book(ts=str(int((clock.now - 0.01) * 1000)))]}
        )

    async def resumed():
        # Emulate several old reservations becoming runnable at the same time.
        clock.now += 0.3
        tasks = []
        for symbol in (BTC, ETH, "ALT-USDT-SWAP"):
            token = book_rest._PREPAID.set((pacer, CLOSE))
            try:
                tasks.append(asyncio.create_task(client.get(f"/books?instId={symbol}")))
            finally:
                book_rest._PREPAID.reset(token)
        await asyncio.gather(*tasks)

    client.http.read = read
    try:
        await clock.run(resumed())
        assert len(starts) == 3
        assert min(b - a for a, b in zip(starts, starts[1:])) >= REQUEST_INTERVAL * 0.8
    finally:
        await client.close()


def rolling_max(starts, window=2):
    ordered = sorted(starts)
    left = maximum = 0
    for right, stamp in enumerate(ordered):
        while stamp - ordered[left] > window:
            left += 1
        maximum = max(maximum, right - left + 1)
    return maximum

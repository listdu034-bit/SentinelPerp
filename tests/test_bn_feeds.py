"""Unit tests for backend.binance.feeds (cryptofeed 3.0.5, single FeedHandler)."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from cryptofeed.connection import AsyncConnection
from cryptofeed.defines import CANDLES, FUNDING, LIQUIDATIONS, PERPETUAL
from cryptofeed.exchanges import BinanceFutures
from cryptofeed.symbols import Symbols

import backend.binance.feeds as feeds_mod
from backend.binance.feeds import (
    BinanceFeedManager,
    BinanceMarket,
    binance_symbol_to_cryptofeed,
    seed_cryptofeed_symbols,
)

T0 = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _isolate_cryptofeed_symbols():
    saved = dict(Symbols.data)
    try:
        yield
    finally:
        Symbols.data = saved


class _FakeConn(AsyncConnection):
    def __init__(
        self,
        *,
        is_open: bool = True,
        received: int = 0,
        last_message: float | None = None,
    ):
        super().__init__(f"BINANCE_FUTURES.ws.{AsyncConnection.conn_count}")
        self._open_flag = is_open
        self.received = received
        self.connects = 1 if is_open else 0
        self.last_message = last_message

    @property
    def is_open(self) -> bool:
        return self._open_flag

    async def _open(self) -> None:
        self._open_flag = True
        self._reset_counters()


@dataclass
class _FakeConnHandler:
    conn: _FakeConn


class _FakeFeedHandler:
    def __init__(
        self,
        *,
        config: Any = None,
        fail_with: Exception | None = None,
        auto_open: bool = True,
    ):
        self.config = config
        self.feeds: list[Any] = []
        self.install_signal_handlers_calls: list[bool] = []
        self.request_stop_calls = 0
        self.stopped = False
        self._stop_event = asyncio.Event()
        self._fail_with = fail_with
        self._auto_open = auto_open

    def add_feed(self, feed: Any) -> None:
        self.feeds.append(feed)

    async def run_async(self, install_signal_handlers: bool = True) -> None:
        self.install_signal_handlers_calls.append(install_signal_handlers)
        if self._fail_with is not None:
            raise self._fail_with
        if self._auto_open:
            for feed in self.feeds:
                if not feed.connection_handlers:
                    feed.connection_handlers = [
                        _FakeConnHandler(_FakeConn(is_open=True))
                    ]
        await self._stop_event.wait()
        self.stopped = True

    def request_stop(self) -> None:
        self.request_stop_calls += 1
        self._stop_event.set()


def test_binance_market_overrides_only_per_connection_limit():
    assert issubclass(BinanceMarket, BinanceFutures)
    assert BinanceMarket.per_connection_limit == 180
    assert BinanceMarket.id == BinanceFutures.id

    non_dunder = {
        name: value
        for name, value in BinanceMarket.__dict__.items()
        if not (name.startswith("__") and name.endswith("__"))
    }
    assert non_dunder == {"per_connection_limit": 180}


async def test_seed_cryptofeed_symbols_offline_and_real_market_endpoints(monkeypatch):
    Symbols.clear()

    async def _forbid_network(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Live network symbol fetch must not be called")

    monkeypatch.setattr(BinanceMarket, "_fetch_symbol_data", _forbid_network)

    symbols = ["BTCUSDT", "1000PEPEUSDT", "币安人生USDT"] + [
        f"SYM{i:03d}USDT" for i in range(397)
    ]
    bn_to_cf = seed_cryptofeed_symbols(symbols)
    assert bn_to_cf["BTCUSDT"] == "BTC-USDT-PERP"
    assert bn_to_cf["1000PEPEUSDT"] == "1000PEPE-USDT-PERP"
    assert bn_to_cf["币安人生USDT"] == "币安人生-USDT-PERP"

    norm_map, info = Symbols.get(BinanceMarket.id)
    assert norm_map["BTC-USDT-PERP"] == "BTCUSDT"
    assert norm_map["1000PEPE-USDT-PERP"] == "1000PEPEUSDT"
    assert norm_map["币安人生-USDT-PERP"] == "币安人生USDT"
    assert info["instrument_type"]["BTC-USDT-PERP"] == PERPETUAL
    assert (await BinanceMarket.load_symbols())["BTC-USDT-PERP"] == "BTCUSDT"

    with pytest.raises(ValueError):
        binance_symbol_to_cryptofeed("BTCUSD")

    cf_symbols = [bn_to_cf[s] for s in symbols]

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    feeds = {
        "@kline_1m": BinanceMarket(
            symbols=cf_symbols,
            channels=[CANDLES],
            candle_interval="1m",
            candle_closed_only=True,
            timeout=15,
            timeout_interval=5,
            retries=-1,
            callbacks={CANDLES: _noop},
        ),
        "@markPrice": BinanceMarket(
            symbols=cf_symbols,
            channels=[FUNDING],
            timeout=15,
            timeout_interval=5,
            retries=-1,
            callbacks={FUNDING: _noop},
        ),
        "@forceOrder": BinanceMarket(
            symbols=cf_symbols,
            channels=[LIQUIDATIONS],
            timeout=900,
            retries=-1,
            callbacks={LIQUIDATIONS: _noop},
        ),
    }
    for suffix, feed in feeds.items():
        conns = [conn for conn, _sub, _handler in feed.connect()]
        assert len(conns) == 3  # 180 + 180 + 40 = 400
        counts: list[int] = []
        all_streams: list[str] = []
        for conn in conns:
            assert conn.address.startswith(
                "wss://fstream.binance.com/market/stream?streams="
            )
            assert "/public/" not in conn.address
            assert len(conn.address) < 4096
            streams = conn.address.split("streams=", 1)[1].split("/")
            counts.append(len(streams))
            all_streams.extend(streams)
            assert all(s.endswith(suffix) for s in streams)
        assert counts == [180, 180, 40]
        assert f"btcusdt{suffix}" in all_streams
        assert f"1000pepeusdt{suffix}" in all_streams
        assert f"币安人生usdt{suffix}" in all_streams


async def test_single_feed_handler_settings_and_status(monkeypatch):
    handlers: list[_FakeFeedHandler] = []

    def _make_handler(config: Any = None) -> _FakeFeedHandler:
        h = _FakeFeedHandler(config=config)
        handlers.append(h)
        return h

    monkeypatch.setattr(feeds_mod, "FeedHandler", _make_handler)

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    mgr = BinanceFeedManager(_noop, _noop, _noop, wall_clock=lambda: T0)
    await mgr.start(["BTCUSDT", "ETHUSDT"])
    try:
        assert len(handlers) == 1
        fh = handlers[0]
        assert fh.config == {"log": {"disabled": True}}
        assert fh.install_signal_handlers_calls == [False]
        assert len(fh.feeds) == 3
        assert set(mgr.feeds) == {"klines", "mark", "liquidations"}

        kf, mf, lf = mgr.feeds["klines"], mgr.feeds["mark"], mgr.feeds["liquidations"]
        assert isinstance(kf, BinanceMarket)
        assert kf.candle_interval == "1m"
        assert kf.candle_closed_only is True
        assert (kf.timeout, kf.timeout_interval, kf.retries) == (15, 5, -1)
        assert (mf.timeout, mf.timeout_interval, mf.retries) == (15, 5, -1)
        assert (lf.timeout, lf.retries) == (900, -1)

        kf.connection_handlers = [
            _FakeConnHandler(_FakeConn(is_open=True, received=7, last_message=1234.5))
        ]
        mf.connection_handlers = [
            _FakeConnHandler(_FakeConn(is_open=True, received=4, last_message=1235.0))
        ]
        lf.connection_handlers = [
            _FakeConnHandler(_FakeConn(is_open=True, received=0, last_message=None))
        ]

        status = mgr.status()
        assert status == {
            "connections": {
                "klines-0": {
                    "group": "klines",
                    "open": True,
                    "received": 7,
                    "last_message": 1234.5,
                },
                "mark-0": {
                    "group": "mark",
                    "open": True,
                    "received": 4,
                    "last_message": 1235.0,
                },
                "liquidations-0": {
                    "group": "liquidations",
                    "open": True,
                    "received": 0,
                    "last_message": None,
                },
            },
            "liquidation_silence_warning": False,
            "last_error": None,
            "last_error_at": None,
        }
    finally:
        await mgr.stop()

    assert handlers[0].request_stop_calls == 1
    assert handlers[0].stopped is True
    assert mgr.status()["connections"] == {}


async def test_bad_callback_payload_does_not_stop_real_market_stream(monkeypatch):
    monkeypatch.setattr(feeds_mod, "FeedHandler", _FakeFeedHandler)
    seen: dict[str, list[Any]] = {"klines": [], "mark": [], "liquidations": []}
    fail_first = {"klines": True, "mark": True, "liquidations": True}

    def _make_cb(group: str):
        async def _cb(obj: Any, receipt: float) -> None:
            if fail_first[group]:
                fail_first[group] = False
                raise ValueError(f"bad {group} payload")
            seen[group].append((obj, receipt))

        return _cb

    mgr = BinanceFeedManager(
        _make_cb("klines"),
        _make_cb("mark"),
        _make_cb("liquidations"),
        wall_clock=lambda: T0,
    )
    await mgr.start(["BTCUSDT"])
    try:
        conn = _FakeConn()
        receipt = T0.timestamp()

        def _kline_frame(*, closed: bool, close_px: str) -> str:
            return json.dumps(
                {
                    "stream": "btcusdt@kline_1m",
                    "data": {
                        "e": "kline",
                        "E": 1700000060000,
                        "s": "BTCUSDT",
                        "k": {
                            "t": 1700000000000,
                            "T": 1700000059999,
                            "s": "BTCUSDT",
                            "i": "1m",
                            "o": "50000.0",
                            "c": close_px,
                            "h": "50100.0",
                            "l": "49900.0",
                            "v": "10.0",
                            "n": 42,
                            "x": closed,
                            "q": "500000.0",
                            "V": "5.0",
                            "Q": "250000.0",
                        },
                    },
                }
            )

        kf = mgr.feeds["klines"]
        await kf.message_handler(
            _kline_frame(closed=False, close_px="50001"), conn, receipt
        )
        assert seen["klines"] == []
        assert mgr.last_error is None

        await kf.message_handler(
            _kline_frame(closed=True, close_px="50002"), conn, receipt
        )
        assert seen["klines"] == []
        assert "klines: ValueError" in (mgr.last_error or "")
        assert mgr.status()["last_error_at"] == T0.isoformat()

        await kf.message_handler(
            _kline_frame(closed=True, close_px="50003"), conn, receipt + 60
        )
        assert len(seen["klines"]) == 1
        assert seen["klines"][0][0].raw["k"]["c"] == "50003"

        mark_frame = json.dumps(
            {
                "stream": "btcusdt@markPrice",
                "data": {
                    "e": "markPriceUpdate",
                    "E": 1700000060000,
                    "s": "BTCUSDT",
                    "p": "50000.5",
                    "i": "50000.0",
                    "P": "50000.0",
                    "r": "0.0001",
                    "T": 1700006400000,
                },
            }
        )
        mf = mgr.feeds["mark"]
        await mf.message_handler(mark_frame, conn, receipt)
        await mf.message_handler(mark_frame, conn, receipt + 1)
        assert len(seen["mark"]) == 1

        liq_frame = json.dumps(
            {
                "stream": "btcusdt@forceOrder",
                "data": {
                    "e": "forceOrder",
                    "E": 1700000060000,
                    "o": {
                        "s": "BTCUSDT",
                        "S": "SELL",
                        "o": "LIMIT",
                        "f": "IOC",
                        "q": "0.5",
                        "p": "49900.0",
                        "ap": "49910.0",
                        "X": "FILLED",
                        "l": "0.5",
                        "z": "0.5",
                        "T": 1700000060000,
                    },
                },
            }
        )
        lf = mgr.feeds["liquidations"]
        await lf.message_handler(liq_frame, conn, receipt)
        await lf.message_handler(liq_frame, conn, receipt + 1)
        assert len(seen["liquidations"]) == 1
    finally:
        await mgr.stop()


async def test_start_cancelled_during_yield_leaves_no_orphan(monkeypatch):
    created: list[_FakeFeedHandler] = []

    def _make_handler(config: Any = None) -> _FakeFeedHandler:
        h = _FakeFeedHandler(config=config)
        created.append(h)
        return h

    monkeypatch.setattr(feeds_mod, "FeedHandler", _make_handler)

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    mgr = BinanceFeedManager(_noop, _noop, _noop)
    start_task = asyncio.create_task(mgr.start(["BTCUSDT"]))
    # Cancel right as start() hits await asyncio.sleep(0)
    await asyncio.sleep(0)
    if not start_task.done():
        start_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start_task
    assert len(created) == 1
    assert mgr.handler is created[0]
    assert mgr.task is not None
    await mgr.stop()
    assert created[0].stopped is True
    assert mgr.task is None


async def test_replace_universe_overlap_open_wait_failure_and_concurrent_stop(
    monkeypatch,
):
    handlers: list[_FakeFeedHandler] = []
    mode = ["open_late"]
    clock = [100.0]

    def _make_handler(config: Any = None) -> _FakeFeedHandler:
        m = mode[0]
        if m == "fail":
            h = _FakeFeedHandler(config=config, fail_with=RuntimeError("cannot start"))
        elif m in ("open_late", "timeout", "concurrent_stop"):
            h = _FakeFeedHandler(config=config, auto_open=(len(handlers) == 0))
        else:
            h = _FakeFeedHandler(config=config, auto_open=True)
        handlers.append(h)
        return h

    monkeypatch.setattr(feeds_mod, "FeedHandler", _make_handler)

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    poll_ticks = [0]

    async def _fake_sleep(sec: float) -> None:
        poll_ticks[0] += 1
        clock[0] += sec
        if mode[0] == "open_late" and poll_ticks[0] == 2:
            # While candidate is still opening, old handler must STILL be running
            assert handlers[0].stopped is False
            assert handlers[0].request_stop_calls == 0
            for feed in handlers[-1].feeds:
                feed.connection_handlers = [_FakeConnHandler(_FakeConn(is_open=True))]
        await asyncio.sleep(0)

    mgr = BinanceFeedManager(
        _noop,
        _noop,
        _noop,
        replace_timeout_seconds=1.0,
        clock=lambda: clock[0],
        sleep=_fake_sleep,
    )
    await mgr.start(["BTCUSDT"])
    try:
        # Unchanged or empty universe is a no-op
        assert await mgr.replace_universe(["BTCUSDT"]) is False
        assert await mgr.replace_universe([]) is False
        assert len(handlers) == 1

        # 1) Overlap swap: starts new, waits until open, swaps, then stops old
        assert await mgr.replace_universe(["BTCUSDT", "ETHUSDT"]) is True
        assert len(handlers) == 2
        assert handlers[0].request_stop_calls == 1
        assert handlers[0].stopped is True
        assert handlers[1].stopped is False
        assert mgr.handler is handlers[1]
        assert sorted(mgr.feeds["klines"].subscription["kline_"]) == [
            "BTCUSDT",
            "ETHUSDT",
        ]

        # 2) Startup failure on replacement keeps old running, stops new, records error
        mode[0] = "fail"
        assert await mgr.replace_universe(["BTCUSDT", "ETHUSDT", "SOLUSDT"]) is False
        assert mgr.handler is handlers[1]
        assert handlers[1].stopped is False
        assert "cannot start" in (mgr.last_error or "")
        assert mgr.last_error_at is not None

        # 3) Timeout waiting for open keeps old running, stops candidate, records error
        mode[0] = "timeout"
        poll_ticks[0] = 0
        assert await mgr.replace_universe(["BTCUSDT", "ETHUSDT", "DOGEUSDT"]) is False
        assert mgr.handler is handlers[1]
        assert handlers[1].stopped is False
        assert handlers[-1].stopped is True
        assert "timeout" in (mgr.last_error or "")

        # 4) stop() during in-flight replacement stops BOTH old and candidate
        mode[0] = "concurrent_stop"
        stop_gate = asyncio.Event()

        async def _blocking_sleep(sec: float) -> None:
            stop_gate.set()
            await asyncio.sleep(10)

        mgr._sleep = _blocking_sleep
        rep_task = asyncio.create_task(
            mgr.replace_universe(["BTCUSDT", "ETHUSDT", "XRPUSDT"])
        )
        await stop_gate.wait()
        cand_handler = handlers[-1]
        assert handlers[1].stopped is False
        assert cand_handler.stopped is False
        await mgr.stop()
        assert handlers[1].stopped is True
        assert cand_handler.stopped is True
        rep_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rep_task

        # 5) Cancel while stopping old handler preserves _pending so stop() stops both
        class _SlowStopHandler(_FakeFeedHandler):
            def __init__(self, *, config: Any = None):
                super().__init__(config=config, auto_open=True)
                self.stop_entered = asyncio.Event()
                self.release_stop = asyncio.Event()

            async def run_async(self, install_signal_handlers: bool = True) -> None:
                for feed in self.feeds:
                    if not feed.connection_handlers:
                        feed.connection_handlers = [
                            _FakeConnHandler(_FakeConn(is_open=True))
                        ]
                await self._stop_event.wait()
                self.stop_entered.set()
                await self.release_stop.wait()
                self.stopped = True

        slow_handlers: list[_SlowStopHandler] = []

        def _make_slow(config: Any = None) -> _SlowStopHandler:
            h = _SlowStopHandler(config=config)
            slow_handlers.append(h)
            return h

        monkeypatch.setattr(feeds_mod, "FeedHandler", _make_slow)
        mgr._sleep = asyncio.sleep
        await mgr.start(["BTCUSDT"])
        rep_slow = asyncio.create_task(mgr.replace_universe(["BTCUSDT", "ETHUSDT"]))
        await slow_handlers[0].stop_entered.wait()
        rep_slow.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rep_slow
        # _pending must still track old handler until _stop_handler actually finishes
        assert mgr._pending is not None
        slow_handlers[0].release_stop.set()
        slow_handlers[1].release_stop.set()
        await mgr.stop()
        assert slow_handlers[0].stopped is True
        assert slow_handlers[1].stopped is True

        # 6) FeedHandler returning normally during start() raises loudly
        class _EarlyExitHandler(_FakeFeedHandler):
            async def run_async(self, install_signal_handlers: bool = True) -> None:
                return None

        monkeypatch.setattr(feeds_mod, "FeedHandler", _EarlyExitHandler)
        with pytest.raises(RuntimeError, match="exited during startup"):
            await mgr.start(["BTCUSDT"])
    finally:
        await mgr.stop()


async def test_liquidation_30min_silence_warning(monkeypatch):
    monkeypatch.setattr(feeds_mod, "FeedHandler", _FakeFeedHandler)
    now_wall = [T0]

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    mgr = BinanceFeedManager(
        _noop,
        _noop,
        _noop,
        liquidation_silence_warn_seconds=1800.0,
        wall_clock=lambda: now_wall[0],
    )
    assert mgr.status()["liquidation_silence_warning"] is False

    await mgr.start(["BTCUSDT"])
    try:
        liq_conn = _FakeConn(is_open=True, received=0, last_message=None)
        mgr.feeds["liquidations"].connection_handlers = [_FakeConnHandler(liq_conn)]

        now_wall[0] = T0 + timedelta(seconds=1799)
        assert mgr.status()["liquidation_silence_warning"] is False

        now_wall[0] = T0 + timedelta(seconds=1800)
        assert mgr.status()["liquidation_silence_warning"] is True

        # Liquidation WS message updates conn.last_message and clears warning
        now_wall[0] = T0 + timedelta(seconds=1810)
        liq_conn.last_message = now_wall[0].timestamp()
        assert mgr.status()["liquidation_silence_warning"] is False

        # 15-min watchdog reconnect resets conn.last_message=None without false warning
        now_wall[0] = T0 + timedelta(seconds=1810 + 900)
        liq_conn._reset_counters()
        assert liq_conn.last_message is None
        assert mgr.status()["liquidation_silence_warning"] is False

        # Universe restart also preserves the silence clock
        assert await mgr.replace_universe(["BTCUSDT", "ETHUSDT"]) is True
        now_wall[0] = T0 + timedelta(seconds=1810 + 1800)
        assert mgr.status()["liquidation_silence_warning"] is True
    finally:
        await mgr.stop()

    assert mgr.status()["liquidation_silence_warning"] is False

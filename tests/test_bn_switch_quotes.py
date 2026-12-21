"""Unit tests for Binance collector live quotes (S8 §3; runs in binance CI job)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from cryptofeed.connection import AsyncConnection
from cryptofeed.symbols import Symbols

import backend.binance.feeds as feeds_mod
from backend.binance.feeds import BinanceFeedManager, BinanceMarket
from backend.binance.ingest import parse_kline_event, parse_kline_quote
from backend.binance.main import (
    QUOTES_FLUSH_SECONDS,
    QUOTES_KEY,
    QUOTES_TTL,
    BinanceCollector,
)
from backend.config.settings import Settings

T0 = datetime(2026, 12, 21, 9, 15, 22, tzinfo=timezone.utc)
OPEN_MS = int(datetime(2026, 12, 21, 9, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)
EVENT_MS = int(T0.timestamp() * 1000)


@pytest.fixture(autouse=True)
def _isolate_cryptofeed_symbols():
    saved = dict(Symbols.data)
    try:
        yield
    finally:
        Symbols.data = saved


class _FakeConn(AsyncConnection):
    def __init__(self):
        super().__init__(f"BINANCE_FUTURES.ws.{AsyncConnection.conn_count}")
        self._open_flag = True
        self.received = 0
        self.connects = 1
        self.last_message = None

    @property
    def is_open(self) -> bool:
        return self._open_flag

    async def _open(self) -> None:
        self._open_flag = True


class _FakeFeedHandler:
    def __init__(self, *, config: Any = None):
        self.config = config
        self.feeds: list[Any] = []
        self._stop_event = asyncio.Event()

    def add_feed(self, feed: Any) -> None:
        self.feeds.append(feed)

    async def run_async(self, install_signal_handlers: bool = True) -> None:
        await self._stop_event.wait()

    def request_stop(self) -> None:
        self._stop_event.set()


class _FakeRedisConn:
    def __init__(self, *, fail_set: Exception | None = None):
        self.store: dict[str, str] = {}
        self.ttls: dict[str, int | None] = {}
        self.set_calls: list[tuple[str, str, int | None]] = []
        self.fail_set = fail_set

    async def set(
        self, key: str, value: str, *, nx: bool = False, ex: int | None = None
    ):
        self.set_calls.append((key, value, ex))
        if self.fail_set is not None:
            raise self.fail_set
        self.store[key] = value
        self.ttls[key] = ex
        return True


class _FakeRedisClient:
    def __init__(self, *, fail_set: Exception | None = None):
        self.conn = _FakeRedisConn(fail_set=fail_set)

    def connection(self):
        return self.conn


class _FakeWriter:
    def __init__(self):
        self.rows: list[Any] = []
        self.last_minute = None
        self.stats = SimpleNamespace(
            written=0,
            dropped_overflow=0,
            dropped_failed=0,
            conflicts=0,
            last_error=None,
        )

    async def write(self, row: Any) -> None:
        self.rows.append(row)


def _kline_payload(
    *,
    bn_symbol: str = "BTCUSDT",
    close_px: str = "88500.5",
    closed: bool = False,
    event_ms: int = EVENT_MS,
    open_ms: int = OPEN_MS,
    interval: str = "1m",
) -> dict[str, Any]:
    return {
        "stream": f"{bn_symbol.lower()}@kline_{interval}",
        "data": {
            "e": "kline",
            "E": event_ms,
            "s": bn_symbol,
            "k": {
                "t": open_ms,
                "T": open_ms + 59_999,
                "s": bn_symbol,
                "i": interval,
                "o": "88400.0",
                "c": close_px,
                "h": "88600.0",
                "l": "88300.0",
                "v": "12.5",
                "n": 80,
                "x": closed,
                "q": "1105000.0",
                "V": "6.0",
                "Q": "530000.0",
            },
        },
    }


def _make_collector(redis: _FakeRedisClient, *, wall_now: datetime = T0):
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=0, latched_until=0.0)
    writers = {
        name: _FakeWriter()
        for name in (
            "kline_1m",
            "mark_1m",
            "liquidations",
            "funding",
            "open_interest",
            "ratios",
            "book",
        )
    }
    collector = BinanceCollector(
        settings,
        pool=SimpleNamespace(),
        redis=redis,
        live_client=client,
        backfill_client=client,
        okx_source=None,
        writers=writers,
        wall_clock=lambda: wall_now,
    )
    collector._symbol_map = {
        "BTCUSDT": "BTC-USDT-SWAP",
        "MEMEUSDT": "MEME-USDT-SWAP",
    }
    return collector, writers


async def test_collector_sets_candle_closed_only_false_and_receives_running_klines(
    monkeypatch,
):
    monkeypatch.setattr(feeds_mod, "FeedHandler", _FakeFeedHandler)
    redis = _FakeRedisClient()
    collector, _ = _make_collector(redis)

    assert collector.feed_manager.candle_closed_only is False

    seen: list[tuple[bool, str]] = []

    async def _capture(obj: Any, receipt: float) -> None:
        raw = obj.raw
        seen.append((bool(raw["k"]["x"]), str(raw["k"]["c"])))

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    mgr = BinanceFeedManager(
        _capture, _noop, _noop, candle_closed_only=False, wall_clock=lambda: T0
    )
    await mgr.start(["BTCUSDT"])
    try:
        kf = mgr.feeds["klines"]
        assert isinstance(kf, BinanceMarket)
        assert kf.candle_closed_only is False
        conn = _FakeConn()
        await kf.message_handler(
            json.dumps(_kline_payload(closed=False, close_px="88501.25")),
            conn,
            T0.timestamp(),
        )
        await kf.message_handler(
            json.dumps(_kline_payload(closed=True, close_px="88509.75")),
            conn,
            T0.timestamp() + 38,
        )
        assert seen == [(False, "88501.25"), (True, "88509.75")]
    finally:
        await mgr.stop()


def test_parse_kline_quote_accepts_running_and_closed_and_rejects_bad_inputs():
    smap = {"BTCUSDT": "BTC-USDT-SWAP"}

    running = _kline_payload(closed=False, close_px="88500.5")
    q_run = parse_kline_quote(running, smap)
    assert q_run == ("BTC-USDT-SWAP", 88500.5, T0)
    assert parse_kline_event(running, smap, T0) is None

    closed = _kline_payload(closed=True, close_px="88510.0")
    wrapped = SimpleNamespace(raw=closed)
    q_closed = parse_kline_quote(wrapped, smap)
    assert q_closed == ("BTC-USDT-SWAP", 88510.0, T0)
    assert parse_kline_event(wrapped, smap, T0) is not None

    # Rejects non-1m interval, unknown symbol, zero/negative/NaN price, bad event time
    assert parse_kline_quote(_kline_payload(interval="5m"), smap) is None
    assert parse_kline_quote(_kline_payload(bn_symbol="UNKNOWNUSDT"), smap) is None
    assert parse_kline_quote(_kline_payload(close_px="0"), smap) is None
    assert parse_kline_quote(_kline_payload(close_px="-1.5"), smap) is None
    assert parse_kline_quote(_kline_payload(close_px="NaN"), smap) is None
    assert parse_kline_quote("not-a-mapping", smap) is None


async def test_on_kline_updates_quotes_for_candles_only_without_writing_open_bar():
    redis = _FakeRedisClient()
    collector, writers = _make_collector(redis)
    # MEME-USDT-SWAP is in candles_only observation queue
    collector._modes = {
        "MEME-USDT-SWAP": [
            {
                "symbol": "MEME-USDT-SWAP",
                "mode": "candles_only",
                "effective_from": T0 - timedelta(hours=1),
                "effective_to": None,
            }
        ]
    }

    # Running kline (x=False): updates _quotes for normal AND candles_only coins;
    # MUST NOT write to kline_1m writer and MUST NOT touch Redis in on_kline.
    await collector.on_kline(
        SimpleNamespace(
            raw=_kline_payload(bn_symbol="BTCUSDT", close_px="88501.5", closed=False)
        ),
        T0.timestamp(),
    )
    await collector.on_kline(
        SimpleNamespace(
            raw=_kline_payload(bn_symbol="MEMEUSDT", close_px="0.0123", closed=False)
        ),
        T0.timestamp(),
    )
    assert collector._quotes["BTC-USDT-SWAP"] == (88501.5, T0.isoformat())
    assert collector._quotes["MEME-USDT-SWAP"] == (0.0123, T0.isoformat())
    assert writers["kline_1m"].rows == []
    assert redis.conn.set_calls == []

    # Closed kline (x=True): updates BOTH _quotes AND writes to kline_1m writer.
    t1 = T0 + timedelta(seconds=38)
    await collector.on_kline(
        SimpleNamespace(
            raw=_kline_payload(
                bn_symbol="BTCUSDT",
                close_px="88520.0",
                closed=True,
                event_ms=int(t1.timestamp() * 1000),
            )
        ),
        t1.timestamp(),
    )
    assert collector._quotes["BTC-USDT-SWAP"] == (88520.0, t1.isoformat())
    assert len(writers["kline_1m"].rows) == 1
    assert writers["kline_1m"].rows[0].symbol == "BTC-USDT-SWAP"
    assert float(writers["kline_1m"].rows[0].close) == 88520.0
    assert redis.conn.set_calls == []


async def test_publish_quotes_once_writes_single_key_and_counts_redis_errors():
    redis = _FakeRedisClient()
    collector, _ = _make_collector(redis)

    # Empty quotes -> no write
    assert await collector.publish_quotes_once() is False
    assert redis.conn.set_calls == []

    await collector.on_kline(
        _kline_payload(bn_symbol="BTCUSDT", close_px="88505.25", closed=False),
        T0.timestamp(),
    )
    await collector.on_kline(
        _kline_payload(bn_symbol="MEMEUSDT", close_px="0.0456", closed=False),
        T0.timestamp(),
    )

    assert await collector.publish_quotes_once() is True
    assert len(redis.conn.set_calls) == 1
    assert QUOTES_KEY in redis.conn.store
    assert redis.conn.ttls[QUOTES_KEY] == QUOTES_TTL == 30
    payload = json.loads(redis.conn.store[QUOTES_KEY])
    assert payload == {
        "updated_at": T0.isoformat(),
        "quotes": {
            "BTC-USDT-SWAP": [88505.25, T0.isoformat()],
            "MEME-USDT-SWAP": [0.0456, T0.isoformat()],
        },
    }
    assert collector.quote_publish_errors == 0
    st = collector.build_status()
    assert st["quote_publish_errors"] == 0
    assert st["last_quote_publish_at"] == T0.isoformat()

    # Redis error increments quote_publish_errors, rate-limits warning to once / 60s
    from unittest.mock import patch

    clock_val = [100.0]
    collector._clock = lambda: clock_val[0]
    with patch("backend.binance.main.log.warning") as warn_mock:
        redis.conn.fail_set = OSError("redis down")
        assert await collector.publish_quotes_once() is False
        assert collector.quote_publish_errors == 1
        assert warn_mock.call_count == 1

        clock_val[0] = 110.0
        redis.conn.fail_set = TimeoutError("redis slow")
        assert await collector.publish_quotes_once() is False
        assert collector.quote_publish_errors == 2
        assert warn_mock.call_count == 1  # suppressed within 60s

        clock_val[0] = 161.0
        assert await collector.publish_quotes_once() is False
        assert collector.quote_publish_errors == 3
        assert warn_mock.call_count == 2  # emitted after >= 60s

    st_err = collector.build_status()
    assert st_err["quote_publish_errors"] == 3
    assert st_err["last_quote_publish_at"] == T0.isoformat()

    # _quotes_loop uses QUOTES_FLUSH_SECONDS (2.0s)
    sleeps: list[float] = []

    async def _fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        if len(sleeps) >= 2:
            raise asyncio.CancelledError

    collector._sleep = _fake_sleep
    with pytest.raises(asyncio.CancelledError):
        await collector._quotes_loop()
    assert sleeps == [QUOTES_FLUSH_SECONDS, QUOTES_FLUSH_SECONDS]
    assert QUOTES_FLUSH_SECONDS == 2.0

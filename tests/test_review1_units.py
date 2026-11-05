"""Retry spacing, compact candle retry state, and cached source boundaries."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from cryptofeed.defines import LIQUIDATIONS
from cryptofeed.symbols import Symbols

from backend.collector.completeness import Completeness
from backend.collector.cryptofeed_wrapper import PublicOKX
from backend.collector.minute_attempts import MinuteAttempts
from backend.storage.collection_floors import CollectionFloors


async def test_collection_floor_caches_missing_and_known_and_observes_first_trade():
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[{"symbol": "BTC", "time": None}])
    )
    floors = CollectionFloors()
    assert await floors.load(db, "trades", {"BTC"}) == {}
    assert await floors.load(db, "trades", {"BTC"}) == {}
    now = datetime.now(timezone.utc)
    floors.observe("trades", "BTC", now)
    assert await floors.load(db, "trades", {"BTC"}) == {"BTC": now}
    assert db.fetch.await_count == 1
    assert "ORDER BY time LIMIT 1" in db.fetch.call_args.args[0]


async def test_missing_candle_exhausts_three_separate_sweeps():
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=5
    )
    symbol = "BTC-USDT-SWAP"
    db = SimpleNamespace(insert_batch=AsyncMock())
    # An earlier returned candle must not make the wanted minute immortal.
    rest = SimpleNamespace(
        get=AsyncMock(
            return_value=[
                [
                    str(int((minute - timedelta(minutes=1)).timestamp() * 1000)),
                    "1",
                    "1",
                    "1",
                    "1",
                    "1",
                    "1",
                    "1",
                    "1",
                ]
            ]
        )
    )
    worker = Completeness(db, rest, None, lambda: {symbol})
    worker.candle_gaps = AsyncMock(return_value=[{"symbol": symbol, "time": minute}])
    for _ in range(10):
        await worker.candle_sweep(minute, minute + timedelta(minutes=1))
    assert rest.get.await_count == 3
    assert worker.candle_attempts.get((symbol, minute)) == 3
    db.insert_batch.assert_not_awaited()
    assert worker.counts["candle_gap_exhausted"] == 1


async def test_transient_empty_history_floor_expires_and_listing_time_wins():
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=5
    )
    symbol = "BTC-USDT-SWAP"
    worker = Completeness(
        SimpleNamespace(insert_batch=AsyncMock()),
        SimpleNamespace(get=AsyncMock(return_value=[])),
        None,
        lambda: {symbol},
    )
    with patch("backend.collector.completeness.monotonic", return_value=100):
        await worker.candle_page(symbol, [minute], 3)
        assert worker.candle_start(symbol, minute) == minute + timedelta(minutes=1)
    with patch("backend.collector.completeness.monotonic", return_value=3701):
        assert worker.candle_start(symbol, minute) == minute
    worker.listing_times = lambda: {symbol: minute - timedelta(days=1)}
    await worker.candle_page(symbol, [minute], 3)
    assert symbol not in worker.listing_floor


def test_candle_retry_memory_bound_is_one_byte_per_symbol_minute():
    attempts = MinuteAttempts()
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=1
    )
    for symbol in (f"S{i}" for i in range(289)):
        for _ in range(10):
            attempts.increment(symbol, minute)
        assert attempts.get((symbol, minute)) == 3
    assert sum(len(v) for v in attempts.symbols.values()) == 289 * (7 * 1440 + 1)


async def test_liquidation_path_does_not_depend_on_okx_host():
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[LIQUIDATIONS])
    feed.rest_endpoints = [
        SimpleNamespace(
            route=lambda *args, **kwargs: (
                "http://sandbox.example/api/v5/public/liquidation-orders?instType={}&state={}&instFamily={}"
            )
        )
    ]  # noqa: E501
    feed.collection_rest = SimpleNamespace(get=AsyncMock(return_value=[]))
    feed._emit_liquidations = AsyncMock()
    with patch(
        "backend.collector.cryptofeed_wrapper.asyncio.sleep",
        side_effect=asyncio.CancelledError,
    ):
        with pytest.raises(asyncio.CancelledError):
            await feed._liquidations(["BTC-USDT-SWAP"])
    assert feed.collection_rest.get.call_args.args == (
        "/api/v5/public/liquidation-orders?instType=SWAP&state=filled&instFamily=BTC-USDT",
        1,
    )

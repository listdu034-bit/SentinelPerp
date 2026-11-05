"""Boundary-safe price scheduling and controls for historical candle load."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest

from backend.collector.completeness import Completeness
from backend.config.settings import Settings


def worker(settings=None):
    db = SimpleNamespace(
        settings=settings or Settings(_env_file=None), insert_batch=AsyncMock()
    )
    return Completeness(
        db,
        SimpleNamespace(get=AsyncMock()),
        SimpleNamespace(issue=AsyncMock()),
        lambda: {"BTC-USDT-SWAP"},
    )


@pytest.mark.parametrize("offset,duration", [(59.8, 0.4), (0, 60)])
async def test_price_boundary_overrun_polls_next_minute_without_sleep(
    monkeypatch, offset, duration
):
    minute = datetime(2026, 11, 5, 11, 17, tzinfo=timezone.utc)
    started = minute + timedelta(seconds=offset)

    class Clock(datetime):
        current = started

        @classmethod
        def now(cls, tz=None):
            return cls.current

    monkeypatch.setattr("backend.collector.completeness.datetime", Clock)
    owner = worker()

    async def get(path, priority):
        assert priority == 0
        Clock.current += timedelta(seconds=duration / 2)
        ts = str(int(Clock.current.timestamp() * 1000))
        if "mark-price" in path:
            return [{"instId": "BTC-USDT-SWAP", "markPx": "100", "ts": ts}]
        return [{"instId": "BTC-USDT", "idxPx": "100", "ts": ts}]

    owner.rest.get.side_effect = get
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 2:
            raise asyncio.CancelledError
        Clock.current += timedelta(seconds=seconds)

    monkeypatch.setattr("backend.collector.completeness.asyncio.sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await owner.prices_loop()
    samples = [call.args[0][0] for call in owner.database.insert_batch.call_args_list]
    assert [row.time for row in samples] == [minute, minute + timedelta(minutes=1)]
    assert sleeps[0] == 0
    assert (samples[0].receipt_timestamp - started).total_seconds() == duration
    if offset:
        # A 60.2s receipt-minus-minute value can represent just a 0.4s poll.
        assert (samples[0].receipt_timestamp - samples[0].time).total_seconds() == 60.2


def test_integrity_default_timeout_is_twenty_seconds(monkeypatch):
    monkeypatch.delenv("INTEGRITY_CHECK_TIMEOUT_SECONDS", raising=False)
    assert Settings(_env_file=None).integrity_check_timeout_seconds == 20
    monkeypatch.setenv("INTEGRITY_CHECK_TIMEOUT_SECONDS", "7")
    assert Settings(_env_file=None).integrity_check_timeout_seconds == 7


async def test_historical_slice_requests_one_hundred_candles(monkeypatch):
    owner = worker()
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    calls = []

    async def sweep(start, stop, priority):
        calls.append((start, stop, priority))
        if priority == 3:
            raise asyncio.CancelledError

    owner.candle_sweep = sweep
    monkeypatch.setattr("backend.collector.completeness.minute_now", lambda: end)
    monkeypatch.setattr("backend.collector.completeness.monotonic", lambda: 100)
    with pytest.raises(asyncio.CancelledError):
        await owner.candles_loop()
    start, stop, priority = calls[-1]
    assert priority == 3 and stop - start == timedelta(minutes=100)
    owner.rest.get.return_value = []
    await owner.candle_page(
        "BTC-USDT-SWAP", [stop - timedelta(minutes=i) for i in range(1, 101)], 3
    )
    args = parse_qs(urlsplit(owner.rest.get.call_args.args[0]).query)
    assert args["limit"] == ["100"]


async def test_backfill_switch_leaves_recent_trade_and_price_loops_running(monkeypatch):
    monkeypatch.setenv("CANDLE_BACKFILL_ENABLED", "false")
    settings = Settings(_env_file=None)
    assert not settings.candle_backfill_enabled
    owner = worker(settings)
    now = [100.0]
    owner.candle_sweep = AsyncMock()

    async def sleep(seconds):
        # Disabled history must not leave an overdue history timer spinning.
        assert seconds == settings.repair_recent_interval_seconds
        now[0] += seconds
        if owner.candle_sweep.await_count == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr("backend.collector.completeness.monotonic", lambda: now[0])
    monkeypatch.setattr("backend.collector.completeness.asyncio.sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await owner.candles_loop()
    assert [call.args[2] for call in owner.candle_sweep.call_args_list] == [2, 2]
    owner.trade_sweep = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await owner.trades_loop()
    owner.trade_sweep.assert_awaited_once()
    owner.poll_prices = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await owner.prices_loop()
    owner.poll_prices.assert_awaited_once()


def test_historical_backfill_defaults_enabled(monkeypatch):
    monkeypatch.delenv("CANDLE_BACKFILL_ENABLED", raising=False)
    assert Settings(_env_file=None).candle_backfill_enabled

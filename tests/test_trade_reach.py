"""Trade repair reach, scheduling, deterministic exhaustion and large pages."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlsplit

import pytest
from pydantic import ValidationError

from backend.collector.completeness import Completeness, TradePageLimit
from backend.config.settings import Settings


@pytest.fixture
def worker():
    db = SimpleNamespace(
        settings=Settings(_env_file=None),
        transaction=MagicMock(return_value=AsyncMock()),
    )
    w = Completeness(
        db,
        SimpleNamespace(get=AsyncMock()),
        SimpleNamespace(issue=AsyncMock()),
        lambda: {"BTC-USDT-SWAP"},
    )
    w.floors.observe(
        "trades", "BTC-USDT-SWAP", datetime(2020, 1, 1, tzinfo=timezone.utc)
    )
    return w


@pytest.mark.parametrize("hours", [0, -1, 168, 169, float("inf"), float("nan")])
def test_retention_bound(hours):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, trade_repair_lookback_hours=hours)


def test_defaults():
    s = Settings(_env_file=None)
    assert s.trade_repair_lookback_hours == 72
    assert s.trade_repair_continue_interval_seconds == 10
    assert (
        Settings(
            _env_file=None, trade_repair_lookback_hours=167
        ).trade_repair_lookback_hours
        == 167
    )


async def test_lookback_pruning_and_walk(worker, monkeypatch):
    now = datetime(2026, 11, 6, 12, tzinfo=timezone.utc)
    monkeypatch.setattr("backend.collector.completeness.minute_now", lambda: now)
    sleep = AsyncMock()
    monkeypatch.setattr("backend.collector.completeness.asyncio.sleep", sleep)
    end = now - timedelta(minutes=2)
    cutoff = end - timedelta(hours=72)
    worker.attempts = {
        ("BTC-USDT-SWAP", cutoff - timedelta(minutes=1)): 3,
        ("BTC-USDT-SWAP", cutoff): 3,
        ("BTC-USDT-SWAP", end - timedelta(hours=48)): 2,
    }
    worker.short_trade_minutes = AsyncMock(return_value=[])
    assert not await worker.trade_sweep()
    assert worker.startup_cursor == cutoff
    assert len(worker.attempts) == 2
    windows = [c.args for c in worker.short_trade_minutes.call_args_list]
    assert min(c[0] for c in windows) == cutoff
    assert len(windows) == 71
    assert sleep.await_count == 70
    worker.settings.trade_repair_lookback_hours = 1
    worker.short_trade_minutes.reset_mock()
    await worker.trade_sweep()
    assert worker.short_trade_minutes.call_args.args[0] == end - timedelta(hours=1)


@pytest.mark.parametrize(
    "mode,again",
    [("budget", True), ("pending", True), ("empty", False), ("excluded", False)],
)
async def test_sweep_continuation(worker, mode, again):
    m = datetime.now(timezone.utc) - timedelta(minutes=10)
    worker.settings.trade_repair_minutes_per_sweep = 1 if mode == "budget" else 2
    worker.startup_cursor = m - timedelta(days=4)
    worker.startup_start = worker.startup_cursor
    rows = (
        []
        if mode == "empty"
        else [dict(symbol="BTC-USDT-SWAP", time=m, volume=Decimal(1))]
    )
    worker.short_trade_minutes = AsyncMock(return_value=rows)
    worker.repair_trade = AsyncMock(return_value=mode == "budget")
    if mode == "excluded":
        worker.attempts[("BTC-USDT-SWAP", m)] = 3
    assert bool(await worker.trade_sweep()) is again
    if mode == "excluded":
        worker.repair_trade.assert_not_awaited()


@pytest.mark.parametrize("again,expected", [(True, 10), (False, 300)])
async def test_loop_sleep(worker, monkeypatch, again, expected):
    worker.trade_sweep = AsyncMock(return_value=again)
    sleep = AsyncMock(side_effect=asyncio.CancelledError)
    monkeypatch.setattr("backend.collector.completeness.asyncio.sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker.trades_loop()
    sleep.assert_awaited_once_with(expected)


async def test_page_limit_excluded_once(worker):
    m = datetime.now(timezone.utc) - timedelta(minutes=10)
    worker.trade_minute = AsyncMock(side_effect=TradePageLimit(1000))
    for _ in range(3):
        assert not await worker.repair_trade("BTC-USDT-SWAP", m, Decimal(1))
    worker.trade_minute.assert_awaited_once()
    assert worker.attempts[("BTC-USDT-SWAP", m)] == 3
    assert worker.counts["trade_repair_page_limit_excluded"] == 1
    assert worker.counts["trade_repair_failures"] == 1
    worker.quality.issue.assert_awaited_once()


async def test_large_minute_millisecond_ties(worker):
    m = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = int(m.timestamp() * 1000)
    calls = 0

    async def get(path, priority):
        nonlocal calls
        args = parse_qs(urlsplit(path).query)
        top = 70001 if calls == 0 else int(args["after"][0])
        assert args["type"] == (["2"] if calls == 0 else ["1"])
        calls += 1
        return [
            dict(
                tradeId=str(i),
                ts=str(ts if i > 0 else ts - 1),
                px="1",
                sz="1",
                side="buy",
                unused="x" * 1000,
            )
            for i in range(top - 1, max(-1, top - 101), -1)
        ]

    worker.rest.get.side_effect = get
    rows = await worker.trade_minute("BTC-USDT-SWAP", m)
    assert len(rows) == 70000
    assert len({r.trade_id for r in rows}) == 70000
    assert calls == 701
    assert len(rows[0]) == 5


async def test_actual_page_cap(worker):
    m = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = int(m.timestamp() * 1000)

    async def get(path, priority):
        args = parse_qs(urlsplit(path).query)
        cursor = 100001 if args["type"] == ["2"] else int(args["after"][0])
        return [dict(tradeId=str(cursor - 1), ts=str(ts), px="1", sz="1", side="buy")]

    worker.rest.get.side_effect = get
    with pytest.raises(TradePageLimit) as error:
        await worker.trade_minute("BTC-USDT-SWAP", m)
    assert error.value.pages == 1000
    assert worker.rest.get.await_count == 1000


@pytest.mark.parametrize(
    "field,value",
    [
        ("px", "0"),
        ("px", "-1"),
        ("sz", "0"),
        ("sz", "-1"),
        ("side", "unknown"),
        ("tradeId", ""),
        ("px", "NaN"),
        ("px", "sNaN"),
        ("px", "Infinity"),
        ("px", "-Infinity"),
        ("sz", "NaN"),
        ("sz", "sNaN"),
        ("sz", "Infinity"),
        ("sz", "-Infinity"),
    ],
)
async def test_bad_execution_fails_before_any_transaction(worker, field, value):
    from backend.collector.completeness import Execution

    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    row = dict(
        ts=str(int(minute.timestamp() * 1000)),
        tradeId="bad",
        px="100",
        sz="1",
        side="buy",
    )
    row[field] = value
    worker.trade_minute = AsyncMock(
        return_value=[
            Execution(int(row["ts"]), "good", "100", "1", "sell"),
            Execution.from_okx(row),
        ]
    )
    # Even the read-only collection-floor transaction must come after validation.
    worker.floors.load = AsyncMock()
    assert not await worker.repair_trade("BTC-USDT-SWAP", minute, Decimal(2))
    worker.database.transaction.assert_not_called()
    worker.floors.load.assert_not_awaited()
    assert worker.counts["trade_repair_failures"] == 1
    assert worker.attempts[("BTC-USDT-SWAP", minute)] == 1

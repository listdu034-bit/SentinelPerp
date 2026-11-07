"""Offline regression for recent gaps overtaken by the two-hour window."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend.collector.completeness import Completeness
from backend.config.settings import Settings


@pytest.fixture
def simulation(monkeypatch):
    clock = SimpleNamespace(now=datetime(2026, 11, 6, 13, 28, tzinfo=timezone.utc))
    monkeypatch.setattr("backend.collector.completeness.minute_now", lambda: clock.now)
    monkeypatch.setattr("backend.collector.completeness.asyncio.sleep", AsyncMock())
    db = SimpleNamespace(
        settings=Settings(_env_file=None, trade_repair_minutes_per_sweep=2),
        transaction=MagicMock(return_value=AsyncMock()),
    )
    worker = Completeness(
        db,
        SimpleNamespace(),
        SimpleNamespace(issue=AsyncMock()),
        lambda: {"BTC-USDT-SWAP"},
    )
    worker.floors.observe("trades", "BTC-USDT-SWAP", clock.now - timedelta(days=5))
    gaps = set()
    repaired = []
    queries = []
    failures = set()

    async def query(start, end, limit):
        queries.append((start, end))
        return [
            dict(symbol="BTC-USDT-SWAP", time=m, volume=Decimal(1))
            for m in sorted(gaps, reverse=True)
            if start <= m < end and worker.attempts.get(("BTC-USDT-SWAP", m), 0) < 3
        ][:limit]

    async def repair(symbol, minute, volume):
        key = symbol, minute
        worker.attempts[key] = worker.attempts.get(key, 0) + 1
        if minute in failures:
            return False
        gaps.remove(minute)
        repaired.append(minute)
        return True

    worker.short_trade_minutes = AsyncMock(side_effect=query)
    worker.repair_trade = AsyncMock(side_effect=repair)
    return SimpleNamespace(
        worker=worker,
        clock=clock,
        gaps=gaps,
        repaired=repaired,
        queries=queries,
        failures=failures,
    )


def recent_start(s):
    return s.clock.now - timedelta(minutes=2, hours=2)


async def boot(s):
    s.clock.now += timedelta(minutes=1)
    assert not await s.worker.trade_sweep()
    s.queries.clear()


def assert_no_escape(s):
    assert s.worker.undrained_since is None
    assert s.worker.escaped_cursor is None
    assert s.worker.escaped_floor is None


async def test_ten_minute_overflow_only_rechecks_those_minutes(simulation):
    s = simulation
    await boot(s)
    cursor = s.worker.startup_cursor
    s.gaps.update(s.clock.now - timedelta(minutes=i) for i in (10, 11, 12))
    s.clock.now += timedelta(minutes=1)
    since = recent_start(s)
    assert await s.worker.trade_sweep()
    assert s.worker.undrained_since == since
    s.clock.now += timedelta(minutes=10)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert s.worker.startup_cursor == cursor
    assert s.queries == [
        (recent_start(s), s.clock.now - timedelta(minutes=2)),
        (since, recent_start(s)),
    ]
    assert s.queries[1][1] - s.queries[1][0] == timedelta(minutes=10)
    assert_no_escape(s)


async def test_single_retry_then_success_only_rechecks_small_range(simulation):
    s = simulation
    await boot(s)
    cursor = s.worker.startup_cursor
    minute = s.clock.now - timedelta(minutes=10)
    s.gaps.add(minute)
    s.failures.add(minute)
    s.clock.now += timedelta(minutes=1)
    since = recent_start(s)
    assert await s.worker.trade_sweep()
    assert s.worker.undrained_since == since
    s.failures.clear()
    s.clock.now += timedelta(minutes=5)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert s.repaired == [minute]
    assert s.worker.startup_cursor == cursor
    assert s.queries[1:] == [(since, recent_start(s))]
    assert_no_escape(s)


async def test_third_recent_failure_excluded_without_repeated_rechecks(simulation):
    s = simulation
    await boot(s)
    minute = s.clock.now - timedelta(minutes=10)
    s.gaps.add(minute)
    s.failures.add(minute)
    s.clock.now += timedelta(minutes=1)
    since = recent_start(s)
    for attempt in (1, 2):
        s.queries.clear()
        assert await s.worker.trade_sweep()
        assert s.worker.undrained_since == since
        assert len(s.queries) == 1
        assert s.worker.attempts[("BTC-USDT-SWAP", minute)] == attempt
        s.clock.now += timedelta(minutes=5)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert s.worker.attempts[("BTC-USDT-SWAP", minute)] == 3
    assert s.queries[1:] == [(since, recent_start(s))]
    assert_no_escape(s)
    cursor = s.worker.startup_cursor
    calls = s.worker.repair_trade.await_count
    for _ in range(3):
        s.clock.now += timedelta(minutes=5)
        s.queries.clear()
        assert not await s.worker.trade_sweep()
        assert len(s.queries) == 1
        assert s.worker.startup_cursor == cursor
        assert_no_escape(s)
    assert s.worker.repair_trade.await_count == calls


async def test_aging_1438_repaired_before_startup_and_escape_stops_at_floor(simulation):
    s = simulation
    await boot(s)
    s.clock.now = s.clock.now.replace(hour=15, minute=29)
    old = s.clock.now.replace(hour=14, minute=38)
    newer = [s.clock.now.replace(minute=m) for m in (3, 4, 5, 6)]
    historic = old - timedelta(days=1)
    s.gaps.update([old, historic, *newer])
    cursor = old - timedelta(hours=3)
    s.worker.startup_cursor = cursor
    since = recent_start(s)
    assert await s.worker.trade_sweep()
    assert s.repaired == newer[-1:-3:-1]
    assert s.worker.startup_cursor == cursor
    s.clock.now = s.clock.now.replace(hour=17, minute=5)
    assert old < recent_start(s)
    assert await s.worker.trade_sweep()
    assert s.worker.undrained_since == since
    assert old not in s.repaired
    s.clock.now += timedelta(minutes=1)
    s.queries.clear()
    await s.worker.trade_sweep()
    assert old in s.repaired and historic in s.repaired
    assert s.repaired == sorted(s.repaired, reverse=True)
    # Only these two slices belong to escaped; subsequent queries are startup.
    assert s.queries[1:3] == [
        (recent_start(s) - timedelta(hours=1), recent_start(s)),
        (since, recent_start(s) - timedelta(hours=1)),
    ]
    assert all(stop <= cursor for _, stop in s.queries[3:])
    assert s.worker.startup_cursor <= cursor
    assert_no_escape(s)


async def test_long_escape_queries_bounded_and_stop_at_lookback(simulation):
    s = simulation
    await boot(s)
    s.worker.undrained_since = recent_start(s)
    s.clock.now += timedelta(days=4)
    old = s.clock.now - timedelta(hours=70)
    s.gaps.add(old)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert old in s.repaired
    end = s.clock.now - timedelta(minutes=2)
    assert s.queries[0] == (end - timedelta(hours=2), end)
    assert len(s.queries) == 71
    assert all(
        timedelta(0) < stop - start <= timedelta(hours=1)
        for start, stop in s.queries[1:]
    )
    assert min(start for start, _ in s.queries) == end - timedelta(hours=72)
    assert_no_escape(s)


async def test_entire_escape_older_than_lower_bound_clears_without_query(simulation):
    s = simulation
    await boot(s)
    s.worker.escaped_cursor = s.clock.now - timedelta(hours=80)
    s.worker.escaped_floor = s.clock.now - timedelta(hours=100)
    s.clock.now += timedelta(minutes=1)
    assert not await s.worker.trade_sweep()
    assert len(s.queries) == 1
    assert_no_escape(s)


async def test_recent_query_error_preserves_marker_until_next_sweep(simulation):
    s = simulation
    await boot(s)
    s.worker.undrained_since = recent_start(s)
    since = s.worker.undrained_since
    s.clock.now += timedelta(hours=3)
    minute = s.clock.now - timedelta(hours=2, minutes=30)
    s.gaps.add(minute)
    cursor = s.worker.startup_cursor
    query = s.worker.short_trade_minutes.side_effect
    s.worker.short_trade_minutes.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        await s.worker.trade_sweep()
    assert s.worker.undrained_since == since
    assert s.worker.startup_cursor == cursor
    s.worker.short_trade_minutes.side_effect = query
    s.clock.now += timedelta(minutes=1)
    assert not await s.worker.trade_sweep()
    assert minute in s.repaired
    assert s.worker.startup_cursor == cursor
    assert_no_escape(s)


async def test_escaped_retry_keeps_range_until_third_failure_excluded(simulation):
    s = simulation
    await boot(s)
    s.worker.undrained_since = recent_start(s)
    floor = s.worker.undrained_since
    s.clock.now += timedelta(hours=3)
    minute = s.clock.now - timedelta(hours=2, minutes=30)
    upper = recent_start(s)
    s.gaps.add(minute)
    s.failures.add(minute)
    for attempt in (1, 2):
        assert await s.worker.trade_sweep()
        assert s.worker.escaped_cursor == upper
        assert s.worker.escaped_floor == floor
        assert s.worker.attempts[("BTC-USDT-SWAP", minute)] == attempt
        s.clock.now += timedelta(minutes=5)
    assert not await s.worker.trade_sweep()
    assert s.worker.attempts[("BTC-USDT-SWAP", minute)] == 3
    assert_no_escape(s)
    calls = s.worker.repair_trade.await_count
    s.clock.now += timedelta(minutes=5)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert len(s.queries) == 1
    assert s.worker.repair_trade.await_count == calls


async def test_new_escape_merges_with_mid_walk_range_recent_stays_first(simulation):
    s = simulation
    await boot(s)
    floor = recent_start(s)
    s.worker.undrained_since = floor
    cursor = s.clock.now - timedelta(hours=6)
    s.worker.startup_cursor = cursor
    historic = s.clock.now - timedelta(days=1)
    s.clock.now += timedelta(hours=3)
    recent = s.clock.now - timedelta(minutes=10)
    escaped = [s.clock.now - timedelta(hours=2 + i, minutes=30) for i in range(3)]
    s.gaps.update([recent, historic, *escaped])
    assert await s.worker.trade_sweep()
    assert s.repaired == [recent, escaped[0]]
    assert s.worker.escaped_floor == floor
    previous_cursor = s.worker.escaped_cursor
    burst = [s.clock.now - timedelta(minutes=i) for i in (5, 6, 7)]
    s.gaps.update(burst)
    s.clock.now += timedelta(minutes=1)
    assert await s.worker.trade_sweep()
    assert s.repaired[-2:] == burst[:2]
    assert s.worker.escaped_cursor == previous_cursor
    assert s.worker.startup_cursor == cursor
    s.clock.now += timedelta(hours=3)
    s.queries.clear()
    await s.worker.trade_sweep()
    assert s.queries[1][1] == recent_start(s)
    assert s.queries[1][1] > previous_cursor
    assert s.worker.escaped_floor == floor
    for _ in range(5):
        s.clock.now += timedelta(minutes=1)
        await s.worker.trade_sweep()
        if not s.gaps:
            break
    assert not s.gaps
    assert s.repaired.index(burst[-1]) < s.repaired.index(escaped[1])
    assert s.repaired.index(escaped[-1]) < s.repaired.index(historic)
    assert len(s.repaired) == len(set(s.repaired))
    assert_no_escape(s)


async def test_exact_budget_only_checks_one_minute_and_does_not_continue(simulation):
    s = simulation
    await boot(s)
    s.gaps.update(s.clock.now - timedelta(minutes=i) for i in (10, 11))
    s.clock.now += timedelta(minutes=1)
    since = recent_start(s)
    assert await s.worker.trade_sweep()
    assert not s.gaps
    s.clock.now += timedelta(minutes=1)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert s.queries[1:] == [(since, recent_start(s))]
    assert_no_escape(s)
    s.clock.now += timedelta(minutes=1)
    s.queries.clear()
    assert not await s.worker.trade_sweep()
    assert len(s.queries) == 1


async def test_empty_exception_message_logs_type(monkeypatch):
    from backend.collector import completeness

    db = SimpleNamespace(transaction=MagicMock())
    worker = Completeness(
        db, SimpleNamespace(), SimpleNamespace(issue=AsyncMock()), lambda: set()
    )
    worker.trade_minute = AsyncMock(side_effect=TimeoutError())
    warning = MagicMock()
    monkeypatch.setattr(completeness.log, "warning", warning)
    assert not await worker.repair_trade(
        "BTC-USDT-SWAP", datetime.now(timezone.utc), Decimal(1)
    )
    warning.assert_called_once()
    assert warning.call_args.args == ("trade_repair_failed",)
    assert warning.call_args.kwargs["error"] == "TimeoutError"
    assert worker.counts["trade_repair_failures"] == 1
    db.transaction.assert_not_called()

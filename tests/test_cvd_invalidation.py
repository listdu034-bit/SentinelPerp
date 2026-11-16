"""Code-only phase: these unit tests must not run until the user schedules them."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.features.cvd import refresh_query
from backend.features.invalidation import (
    FEATURE_INVALIDATION_CHUNK_MINUTES,
    acknowledge_range,
    affected_range,
    invalidate,
    trade_cvd_markers,
)
from backend.features.runtime import M2Runtime
from backend.storage.models import Candle, Trade

DAY = datetime(2026, 11, 13, tzinfo=timezone.utc)


def trade(minute, symbol="BTC-USDT-SWAP"):
    return Trade(
        time=minute,
        receipt_timestamp=minute,
        symbol=symbol,
        trade_id=str(minute),
        price="100.125",
        quantity="0.03",
        side="buy",
    )


def test_trade_only_invalidates_its_minute_but_candles_keep_their_horizon():
    minute = DAY + timedelta(minutes=5)
    now = DAY + timedelta(hours=12)
    assert affected_range(trade(minute), now) == (minute, minute)
    assert affected_range(trade(now), now) is None
    candle = Candle(
        time=minute,
        receipt_timestamp=minute,
        symbol="BTC-USDT-SWAP",
        open=100,
        high=100,
        low=100,
        close=100,
        volume=1,
    )
    assert affected_range(candle, now) == (minute, minute + timedelta(minutes=59))


def test_markers_coalesce_by_utc_day_and_never_spill_into_next_day():
    now = DAY + timedelta(days=2)
    first = DAY + timedelta(minutes=5)
    next_day = DAY + timedelta(days=1)
    markers = trade_cvd_markers(
        [
            trade(first + timedelta(minutes=7)),
            trade(first),
            trade(first),
            trade(first, "ETH-USDT-SWAP"),
            trade(next_day + timedelta(minutes=3)),
            trade(DAY + timedelta(hours=23, minutes=59)),
            trade(first.astimezone(timezone(timedelta(hours=8)))),
        ],
        now,
    )
    assert markers == {
        ("BTC-USDT-SWAP", DAY): first + timedelta(minutes=1),
        ("ETH-USDT-SWAP", DAY): first + timedelta(minutes=1),
        ("BTC-USDT-SWAP", next_day): next_day + timedelta(minutes=4),
    }


async def test_source_transaction_uses_two_bounded_statements_and_a_prefix_fence():
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, [trade(DAY + timedelta(minutes=5))])
    assert db.execute.await_count == 2
    full = db.execute.call_args_list[0].args
    cvd = db.execute.call_args_list[1].args
    assert full[2] == full[3]
    assert "EXCLUDED.first_minute <= least(" in full[0]
    assert "interval '59 minutes'" in full[0]
    assert "ELSE feature_invalidations.generation END" in full[0]
    assert cvd[1:] == (["BTC-USDT-SWAP"], [DAY], [DAY + timedelta(minutes=6)])
    assert "WHERE EXISTS" in cvd[0] and "from_minute=least(" in cvd[0]


async def test_ack_is_head_cas_and_delete_checks_the_extended_tail():
    db = SimpleNamespace(execute=AsyncMock())
    row = dict(
        symbol="BTC-USDT-SWAP",
        first_minute=DAY,
        last_minute=DAY + timedelta(hours=3),
        generation=8,
    )
    stop = DAY + timedelta(minutes=FEATURE_INVALIDATION_CHUNK_MINUTES - 1)
    await acknowledge_range(db, row, stop)
    sql, *args = db.execute.call_args.args
    assert args == [row["symbol"], DAY, stop, 8]
    assert "first_minute=$2" in sql and "last_minute <= $3" in sql
    assert "generation=$4" in sql and "NOT EXISTS (SELECT 1 FROM removed)" in sql


@pytest.mark.parametrize("ready", [None, DAY])
async def test_cvd_queue_selects_the_same_source_and_generation_guards_ack(ready):
    row = dict(
        symbol="BTC-USDT-SWAP",
        day=DAY,
        from_minute=DAY + timedelta(minutes=6),
        generation=4,
    )
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[row]),
        fetchval=AsyncMock(side_effect=[600, 1]),
        execute=AsyncMock(return_value="DELETE 0"),
    )
    context = AsyncMock()
    context.__aenter__.return_value = db
    runtime = object.__new__(M2Runtime)
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.settings = SimpleNamespace(
        feature_cvd_markers_per_tick=300, feature_cvd_tick_budget_seconds=5
    )
    runtime.calculator = SimpleNamespace(
        rollup_ready_from=AsyncMock(return_value=ready)
    )
    stats = dict(markers=0, rows=0, seconds=0.0)
    await runtime._refresh_cvd_queue({row["symbol"]: 0.01}, stats)
    assert db.fetch.call_args.args[2] == 300
    assert db.fetchval.call_args_list[0].args == (
        refresh_query(ready is not None),
        row["symbol"],
        DAY,
        row["from_minute"],
        DAY + timedelta(days=1),
        0.01,
    )
    assert db.execute.call_args.args[1:] == (row["symbol"], DAY, 4)
    assert stats["markers"] == 1 and stats["rows"] == 600
    assert stats["remaining"] == 1
    assert db.fetchval.call_args_list[1].args == (
        "SELECT count(*) FROM feature_cvd_invalidations",
    )


def test_sql_preserves_nulls_float_order_and_changed_only_revisions():
    for rollup in (False, True):
        sql = refresh_query(rollup)
        assert "r.own_count>0 OR c.volume=0" in sql
        assert "r.total::double precision * $5::double precision" in sql
        assert "ROWS UNBOUNDED PRECEDING" in sql
        assert "f.cvd IS DISTINCT FROM d.cvd" in sql
        assert "revision_count=f.revision_count+1" in sql
        assert "is_final=" not in sql
    assert "FROM trade_notional_1m" in refresh_query(True)
    assert "FROM trades " in refresh_query(False)


def test_cvd_default_limits_are_time_and_300_markers():
    from backend.config.settings import Settings

    settings = Settings(_env_file=None)
    assert settings.feature_cvd_tick_budget_seconds == 5
    assert settings.feature_cvd_markers_per_tick == 300


def queue_runtime(rows, fetchval):
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=rows),
        fetchval=AsyncMock(side_effect=fetchval),
        execute=AsyncMock(return_value="DELETE 1"),
    )
    context = AsyncMock()
    context.__aenter__.return_value = db
    runtime = object.__new__(M2Runtime)
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.settings = SimpleNamespace(
        feature_cvd_markers_per_tick=300,
        feature_cvd_tick_budget_seconds=5,
    )
    runtime.calculator = SimpleNamespace(rollup_ready_from=AsyncMock(return_value=DAY))
    return runtime, db


async def test_budget_stops_before_next_marker_and_counts_remaining_once(monkeypatch):
    from backend.features import runtime as module

    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    rows = [
        dict(
            symbol="BTC-USDT-SWAP",
            day=DAY,
            from_minute=DAY + timedelta(minutes=i),
            generation=i,
        )
        for i in (1, 2, 3)
    ]

    async def fetchval(sql, *args):
        if sql.startswith("SELECT count(*)"):
            return 2
        clock[0] = 5.0  # First marker consumed the complete processing budget.
        return 600

    runtime, db = queue_runtime(rows, fetchval)
    stats = dict(markers=0, rows=0, seconds=0.0)
    await runtime._refresh_cvd_queue({"BTC-USDT-SWAP": 1}, stats)
    assert stats == dict(markers=1, rows=600, seconds=5.0, remaining=2)
    assert db.execute.await_count == 1
    assert db.fetchval.await_count == 2  # One UPDATE and one remaining count.
    assert "ORDER BY day,from_minute,symbol LIMIT $2" in db.fetch.call_args.args[0]


async def test_timeout_does_not_ack_inflight_marker_and_counts_remaining():
    calls = []

    async def fetchval(sql, *args):
        calls.append(sql)
        if sql.startswith("SELECT count(*)"):
            return 3
        raise TimeoutError("CVD statement exceeded its phase budget")

    rows = [
        dict(
            symbol="BTC-USDT-SWAP",
            day=DAY,
            from_minute=DAY + timedelta(minutes=1),
            generation=2,
        )
    ]
    runtime, db = queue_runtime(rows, fetchval)
    stats = dict(markers=0, rows=0, seconds=0.0)
    await runtime._refresh_cvd_queue({"BTC-USDT-SWAP": 1}, stats)
    db.execute.assert_not_awaited()
    assert stats["markers"] == 0 and stats["remaining"] == 3
    assert len(calls) == 2


async def test_empty_queue_does_not_count_or_read_sources():
    runtime, db = queue_runtime([], [])
    stats = dict(markers=0, rows=0, seconds=0.0)
    await runtime._refresh_cvd_queue({"BTC-USDT-SWAP": 1}, stats)
    db.fetchval.assert_not_awaited()
    runtime.calculator.rollup_ready_from.assert_not_awaited()
    assert stats["remaining"] is None


async def test_cap_handles_300_candidates_in_one_tick_when_budget_allows(monkeypatch):
    from backend.features import runtime as module

    monkeypatch.setattr(module, "monotonic", lambda: 0.0)
    # SQL supplies at most 300 of a 301-marker queue.
    rows = [
        dict(
            symbol=f"CVD{i}-USDT-SWAP",
            day=DAY,
            from_minute=DAY + timedelta(minutes=i + 1),
            generation=i,
        )
        for i in range(300)
    ]

    async def fetchval(sql, *args):
        return 1 if sql.startswith("SELECT count(*)") else 0

    runtime, db = queue_runtime(rows, fetchval)
    stats = dict(markers=0, rows=0, seconds=0.0)
    await runtime._refresh_cvd_queue({row["symbol"]: 1 for row in rows}, stats)
    assert db.fetch.call_args.args[2] == 300
    assert stats["markers"] == 300 and stats["remaining"] == 1
    assert db.execute.await_count == 300
    assert db.fetchval.await_count == 301

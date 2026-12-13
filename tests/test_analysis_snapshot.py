"""Snapshot reads and their cost are exercised against mocks only."""

from contextlib import nullcontext
from datetime import datetime, timedelta
from time import perf_counter
from unittest.mock import AsyncMock, Mock

import pytest
from test_analysis_rules import feature
from test_rolling_features import SYMBOL, T

from backend.analysis import snapshot
from backend.config.settings import Settings


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return T + timedelta(hours=2)

    monkeypatch.setattr(snapshot, "datetime", FrozenDatetime)


def minute(time=T, **changes):
    return (
        dict(
            time=time,
            is_final=True,
            price_close=100.0,
            oi_usd=200.0,
            delta_usd=None,
            trade_status="ZERO",
            liq_status="NONE_OBSERVED",
            book_status="VALID",
            oi_status="VALID",
            funding_status="VALID",
            basis_status="VALID",
            account_ls_status="VALID",
            top_account_ls_status="VALID",
            top_position_ls_status="VALID",
        )
        | changes
    )


def database(rows=None):
    db = Mock()
    db.transaction.return_value = nullcontext()
    db.fetch = AsyncMock(return_value=rows if rows is not None else [minute()])
    db.fetchval = AsyncMock(return_value=T)
    return db


@pytest.fixture
def read(monkeypatch):
    read = AsyncMock(return_value=[feature()])
    monkeypatch.setattr(snapshot, "read_rolling", read)
    return read


async def test_fingerprint_changes_with_value_or_status(read):
    settings = Settings(_env_file=None)
    db = database()
    first = await snapshot.build_snapshot(db, SYMBOL, T, settings)
    assert (
        first.fingerprint
        == (await snapshot.build_snapshot(db, SYMBOL, T, settings)).fingerprint
    )
    db.fetch.return_value = [minute(price_close=101)]
    changed = await snapshot.build_snapshot(db, SYMBOL, T, settings)
    assert first.fingerprint != changed.fingerprint
    db.fetch.return_value = [minute(book_status="STALE")]
    changed = await snapshot.build_snapshot(db, SYMBOL, T, settings)
    assert first.fingerprint != changed.fingerprint
    read.return_value = [feature(price_change_pct_24h=5)]
    assert (
        changed.fingerprint
        != (await snapshot.build_snapshot(db, SYMBOL, T, settings)).fingerprint
    )


async def test_explicit_finality_time_validation_and_no_data(read):
    settings = Settings(_env_file=None)
    with pytest.raises(ValueError):
        await snapshot.build_snapshot(database(), SYMBOL, T.replace(second=1), settings)
    with pytest.raises(ValueError):
        await snapshot.build_snapshot(
            database(), SYMBOL, T.replace(tzinfo=None), settings
        )
    with pytest.raises(snapshot.NoData):
        await snapshot.build_snapshot(database([]), SYMBOL, T, settings)
    read.return_value = [feature(is_final=False)]
    with pytest.raises(snapshot.NotFinal):
        await snapshot.build_snapshot(database(), SYMBOL, T, settings)
    read.return_value = [feature()]
    with pytest.raises(snapshot.NotFinal):
        await snapshot.build_snapshot(
            database([minute(is_final=False)]), SYMBOL, T, settings
        )


async def test_latest_final_search_skips_nonfinal_and_synthetic_rows(read):
    prior = T - timedelta(minutes=2)
    read.return_value = [
        feature(time=prior),
        feature(time=T - timedelta(minutes=1)),
        feature(is_final=False),
    ]
    db = database([minute(prior), minute()])
    result = await snapshot.build_snapshot(db, SYMBOL, None, Settings(_env_file=None))
    assert result.time == prior
    args = read.call_args.args
    assert args[2:5] == (T - timedelta(minutes=120), T, [60, 1440])
    assert db.fetch.await_count == db.fetchval.await_count == 1
    query, symbol, upper = db.fetchval.call_args.args
    assert query == snapshot.LATEST_QUERY
    assert "time > $2 - interval '3 hours'" in query
    assert "time<=$2" in query
    assert symbol == SYMBOL and upper == T + timedelta(hours=2, minutes=-1)
    read.return_value = [feature(is_final=False)]
    with pytest.raises(snapshot.NotFinal):
        await snapshot.build_snapshot(db, SYMBOL, None, Settings(_env_file=None))
    db.fetchval.return_value = None
    read.reset_mock()
    db.fetch.reset_mock()
    with pytest.raises(snapshot.NoData):
        await snapshot.build_snapshot(db, SYMBOL, None, Settings(_env_file=None))
    read.assert_not_awaited()
    db.fetch.assert_not_awaited()


def test_quality_valid_zero_none_observed_and_null_hours():
    series, quality = snapshot.chart_quality(
        [
            minute(),
            minute(T - timedelta(minutes=1), book_status=None, oi_status="STALE"),
        ],
        T,
    )
    assert quality.final_rows == quality.rows == 2
    assert quality.missing_rows == 1438
    assert quality.sources["trade"].valid == 2
    assert quality.sources["liq"].valid == 2
    assert quality.sources["book"].statuses["NULL"] == 1
    assert quality.sources["oi"].statuses["STALE"] == 1
    assert all(p.price_close is None and p.delta_usd is None for p in series[:-2])
    assert series[-1].delta_usd == 0
    assert series[-2].oi_usd is None
    assert len(quality.non_valid_minutes) <= 10
    for source in snapshot.SOURCES:
        assert sum(m.source == source for m in quality.non_valid_minutes) <= 10


async def test_bounded_mock_cost_and_single_shared_read(read, record_property):
    db = database([minute(T - timedelta(minutes=i)) for i in range(1440)])
    started = perf_counter()
    await snapshot.build_snapshot(db, SYMBOL, T, Settings(_env_file=None))
    record_property("mock_snapshot_seconds", perf_counter() - started)
    read.assert_awaited_once()
    assert db.fetch.await_count == 1
    sql, symbol, lower, upper = db.fetch.call_args.args
    assert (symbol, lower, upper) == (SYMBOL, T - timedelta(hours=24), T)
    assert "time>$2 AND time<=$3" in sql
    db.transaction.assert_called_once_with(isolation="repeatable_read", readonly=True)


async def test_real_shared_helper_keeps_two_queries_and_finality(record_property):
    from test_rolling_features import history

    db = database()
    db.fetch.side_effect = [history(1440), [], [minute()]]
    started = perf_counter()
    result = await snapshot.build_snapshot(db, SYMBOL, T, Settings(_env_file=None))
    record_property("mock_db_with_real_rolling_seconds", perf_counter() - started)
    assert result.time == T
    assert db.fetch.await_count == 3
    rolling_call, funding_call, _ = db.fetch.call_args_list
    assert rolling_call.args[2] == T - timedelta(minutes=1440)
    assert funding_call.args[2] == T - timedelta(minutes=10079)
    assert "funding_rate,funding_status" in funding_call.args[0]


async def test_future_minute_is_rejected():
    with pytest.raises(ValueError):
        await snapshot.build_snapshot(
            database(), SYMBOL, T + timedelta(hours=3), Settings(_env_file=None)
        )

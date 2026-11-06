"""Dedicated database safety checks for backfill and minute replacement."""

import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from backend.collector.completeness import Completeness
from backend.config.settings import Settings
from backend.storage.models import Candle, Trade
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


@pytest.fixture
async def fixture():
    db = TimescaleClient(
        Settings(
            _env_file=None, database_url=os.environ["TEST_DATABASE_URL"], db_pool_size=3
        )
    )
    await db.connect()
    symbol = "TEST" + uuid4().hex + "-USDT-SWAP"
    rest = SimpleNamespace(get=AsyncMock())
    worker = Completeness(
        db, rest, SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
    )
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    try:
        yield db, worker, symbol, minute
    finally:
        async with db.transaction() as conn:
            for table in [
                "trades",
                "candles",
                "mark_index_prices",
                "trade_repaired_minutes",
                "feature_invalidations",
                "market_features_1m",
            ]:
                await conn.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()


async def test_repeat_poll_and_restart_no_refetch(fixture):
    db, w, s, m = fixture
    ts = str(int(m.timestamp() * 1000))
    w.rest.get.side_effect = [[{"instId": s, "markPx": "100", "ts": ts}], []] * 2
    await w.poll_prices()
    await w.poll_prices()
    async with db.transaction() as conn:
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM mark_index_prices WHERE symbol=$1", s
            )
            == 1
        )
    w.rest.get.side_effect = None
    w.rest.get.return_value = [[ts, "100", "101", "99", "100", "12", "999", "999", "1"]]
    assert await w.missing_candles(s, m, m + timedelta(minutes=1)) == [m]
    await w.candle_page(s, [m], 3)
    restarted = Completeness(db, w.rest, w.quality, lambda: {s})
    assert await restarted.missing_candles(s, m, m + timedelta(minutes=1)) == []
    before = w.rest.get.await_count
    await restarted.candle_page(s, [], 3)
    assert w.rest.get.await_count == before
    async with db.transaction() as conn:
        assert (
            await conn.fetchval("SELECT volume FROM candles WHERE symbol=$1", s) == 12
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", s
            )
            == 0
        )


async def test_trade_atomic_exact_idempotent_and_late_ws_guard(fixture):
    db, w, s, m = fixture
    common = dict(time=m, receipt_timestamp=m, symbol=s)
    candle = Candle(**common, open=100, high=100, low=100, close=100, volume=10)
    aggregated = Trade(
        **common, trade_id="2", trade_count=2, price=100, quantity=4, side="buy"
    )
    await db.insert_batch([candle, aggregated])
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,coverage,quality,age_seconds,source_flags) "
            "VALUES ($1,$2,1,1,0,1)",
            m,
            s,
        )
    w.trade_minute = AsyncMock(
        return_value=[
            dict(
                ts=str(int(m.timestamp() * 1000)),
                tradeId=str(i),
                px="100",
                sz="5",
                side="buy",
            )
            for i in [1, 2]
        ]
    )
    gaps = await w.short_minutes(s, m, m + timedelta(minutes=1))
    assert len(gaps) == 1
    assert await w.repair_trade(s, m, Decimal(10))
    assert await w.repair_trade(s, m, Decimal(10))
    # A previously admitted aggregate and a different-ID delayed aggregate both
    # arrive after repair. Neither may mix with REST's split representation.
    await db.insert_batch([aggregated, aggregated.model_copy(update={"trade_id": "3"})])
    async with db.transaction() as conn:
        row = await conn.fetchrow(
            "SELECT sum(quantity) AS volume,count(*) AS n FROM trades WHERE symbol=$1",
            s,
        )
        assert row["volume"] == 10 and row["n"] == 2
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", s
            )
            == 1
        )
    assert await w.short_minutes(s, m, m + timedelta(minutes=1)) == []


async def test_mismatch_leaves_original_and_no_invalidation(fixture):
    db, w, s, m = fixture
    common = dict(time=m, receipt_timestamp=m, symbol=s)
    await db.insert_batch(
        [
            Candle(**common, open=100, high=100, low=100, close=100, volume=10),
            Trade(**common, trade_id="2", price=100, quantity=4, side="sell"),
        ]
    )
    w.trade_minute = AsyncMock(
        return_value=[
            dict(
                ts=str(int(m.timestamp() * 1000)),
                tradeId="1",
                px="100",
                sz="9",
                side="sell",
            )
        ]
    )
    assert not await w.repair_trade(s, m, Decimal(10))
    async with db.transaction() as conn:
        assert (
            await conn.fetchval("SELECT sum(quantity) FROM trades WHERE symbol=$1", s)
            == 4
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM trade_repaired_minutes WHERE symbol=$1", s
            )
            == 0
        )


async def test_aggregate_six_day_window_does_not_cover_oldest_backfill(fixture):
    db, w, s, m = fixture
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    old = now - timedelta(days=6, hours=12)
    await db.insert_batch(
        [
            Candle(
                time=old,
                receipt_timestamp=now,
                symbol=s,
                open=100,
                high=100,
                low=100,
                close=100,
                volume=10,
            )
        ]
    )
    async with db.pool.acquire() as conn:
        for view in ["candles_5m", "candles_1h", "candles_1d"]:
            await conn.execute(
                f"CALL refresh_continuous_aggregate('{view}', "
                "$1::timestamptz,$2::timestamptz)",
                now - timedelta(days=6),
                now - timedelta(minutes=1),
            )
            assert (
                await conn.fetchval(f"SELECT count(*) FROM {view} WHERE symbol=$1", s)
                == 0
            )


async def test_source_and_set_invalidation_roll_back_together(fixture, monkeypatch):
    from backend.storage import timescale_client

    db, _, symbol, minute = fixture
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,coverage,quality,age_seconds,source_flags) "
            "VALUES ($1,$2,1,1,0,1)",
            minute,
            symbol,
        )
    original = timescale_client.invalidate

    async def fail_after_invalidation(conn, events):
        await original(conn, events)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
            )
            == 1
        )
        raise ValueError("abort source transaction")

    monkeypatch.setattr(timescale_client, "invalidate", fail_after_invalidation)
    trade = Trade(
        time=minute,
        receipt_timestamp=minute,
        symbol=symbol,
        trade_id="atomic",
        price=100,
        quantity=1,
        side="buy",
    )
    with pytest.raises(ValueError, match="abort source transaction"):
        await db.insert_batch([trade])
    async with db.transaction() as conn:
        assert (
            await conn.fetchval("SELECT count(*) FROM trades WHERE symbol=$1", symbol)
            == 0
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
            )
            == 0
        )
    monkeypatch.setattr(timescale_client, "invalidate", original)
    await db.insert_batch([trade])
    async with db.transaction() as conn:
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
            )
            == 1
        )


async def test_large_repair_constant_binds_and_short_lock(fixture):
    from contextlib import asynccontextmanager
    from time import monotonic

    db, worker, symbol, minute = fixture
    await db.insert_batch(
        [
            Candle(
                time=minute,
                receipt_timestamp=minute,
                symbol=symbol,
                open=100,
                high=100,
                low=100,
                close=100,
                volume=20000,
            ),
            Trade(
                time=minute,
                receipt_timestamp=minute,
                symbol=symbol,
                trade_id="0",
                price=100,
                quantity=1,
                side="buy",
            ),
        ]
    )
    original_transaction = db.transaction
    timings = []
    replacement_binds = []

    class MeasuredConnection:
        def __init__(self, conn):
            self.conn = conn
            self.locked_at = None

        def __getattr__(self, name):
            return getattr(self.conn, name)

        async def execute(self, sql, *args):
            result = await self.conn.execute(sql, *args)
            if "pg_advisory_xact_lock" in sql:
                self.locked_at = monotonic()
            if "WITH deleted" in sql:
                replacement_binds.append(len(args))
            return result

    @asynccontextmanager
    async def measured_transaction():
        async with original_transaction() as conn:
            measured = MeasuredConnection(conn)
            yield measured
        if measured.locked_at is not None:
            timings.append(monotonic() - measured.locked_at)

    db.transaction = measured_transaction

    async def rest(*args):
        # REST must not be under the symbol lock, including a slow request.
        async with original_transaction() as conn:
            assert await conn.fetchval(
                "SELECT pg_try_advisory_xact_lock(hashtext($1))", symbol
            )
        return [
            dict(
                ts=str(int(minute.timestamp() * 1000)),
                tradeId=str(i),
                px="100",
                sz="1",
                side="buy",
            )
            for i in range(20000)
        ]

    worker.trade_minute = rest
    assert await worker.repair_trade(symbol, minute, Decimal(20000))
    assert replacement_binds == [9]
    assert len(timings) == 1 and timings[0] < 5, timings
    async with original_transaction() as conn:
        row = await conn.fetchrow(
            "SELECT count(*) n,sum(quantity) volume FROM trades WHERE symbol=$1",
            symbol,
        )
        assert row["n"] == row["volume"] == 20000

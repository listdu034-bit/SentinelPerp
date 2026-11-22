"""Transactional rollup regressions against the disposable Timescale database."""

import asyncio
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest

from backend.collector.completeness import Execution
from backend.config.settings import Settings
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient
from scripts.backfill_cvd_rollup import slice_minute

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Dedicated TimescaleDB required"
)


async def test_duplicates_late_boundaries_rollback_backfill_and_lock_order():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=4,
        )
    )
    await db.connect()
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=5
    )
    symbols = [f"CVD{uuid4().hex}-USDT-SWAP" for _ in range(2)]

    def trade(symbol, offset, identity, side="buy"):
        return Trade(
            time=minute + timedelta(seconds=offset),
            symbol=symbol,
            receipt_timestamp=minute,
            trade_id=identity,
            price=Decimal("123.123456789"),
            quantity=Decimal("0.000123456789"),
            side=side,
            trade_count=3,
        )

    async def reconcile():
        async with db.transaction() as conn:
            assert not await conn.fetch(
                "WITH raw AS (SELECT time_bucket('1 minute',time) time,symbol,"
                "sum(CASE WHEN side='buy' THEN price*quantity "
                "ELSE -price*quantity END) n,"
                "sum(trade_count) c FROM trades "
                "WHERE symbol=ANY($1::text[]) GROUP BY 1,2) "
                "SELECT * FROM raw FULL JOIN (SELECT * FROM trade_notional_1m "
                "WHERE symbol=ANY($1::text[])) r USING(time,symbol) "
                "WHERE n IS DISTINCT FROM signed_notional "
                "OR c IS DISTINCT FROM trade_count",
                symbols,
            )

    try:
        async with db.transaction() as conn:
            migration = Path("scripts/migrate_cvd_rollup.sql").read_text()
            await conn.execute(migration)
            await conn.execute(migration)
        rows = [
            trade(s, t, str(t), "sell" if t == 60 else "buy")
            for s in symbols
            for t in [0, 59, 60]
        ]
        await db.insert_batch(rows + rows)

        # Reapplying migration alongside an active upgraded writer is harmless.
        async def migrate_again():
            async with db.transaction() as conn:
                await conn.execute(migration)

        await asyncio.gather(
            migrate_again(),
            db.insert_batch(rows + [trade(symbols[0], 1, "late", "sell")]),
        )
        await reconcile()
        # Two writers receiving opposite symbol orders cannot deadlock.
        await asyncio.wait_for(
            asyncio.gather(
                db.insert_batch([trade(s, 2, "a") for s in symbols]),
                db.insert_batch([trade(s, 3, "b") for s in reversed(symbols)]),
            ),
            timeout=15,
        )
        async with db.transaction() as conn:
            await slice_minute(conn, symbols[0], minute)
            await slice_minute(conn, symbols[0], minute)
        await reconcile()
        # Database failure after a real writer INSERT must roll back both tables.
        from backend.storage import timescale_client

        original = timescale_client.invalidate

        async def fail(conn, events):
            raise ValueError("injected transaction failure")

        timescale_client.invalidate = fail
        try:
            with pytest.raises(ValueError, match="injected"):
                await db.insert_batch([trade(symbols[0], 120, "rollback")])
        finally:
            timescale_client.invalidate = original
        async with db.transaction() as conn:
            assert not await conn.fetchval(
                "SELECT count(*) FROM trades WHERE symbol=$1 AND trade_id='rollback'",
                symbols[0],
            )
        async with db.transaction() as conn:
            assert not await conn.fetchval(
                "SELECT count(*) FROM trade_notional_1m WHERE symbol=$1 AND time=$2",
                symbols[0],
                minute + timedelta(minutes=2),
            )
        await reconcile()
    finally:
        await db.close()


@pytest.fixture
async def isolated_database():
    """Fresh schema also exercises init seeding, without changing other tests."""
    import asyncpg

    url = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(url)
    name = "cvd_" + uuid4().hex
    await admin.execute(f"CREATE DATABASE {name}")
    pool = await asyncpg.create_pool(
        url.rsplit("/", 1)[0] + "/" + name, min_size=1, max_size=5
    )
    async with pool.acquire() as conn:
        await conn.execute(Path("scripts/init_db.sql").read_text())
        await conn.execute(Path("scripts/migrate_m2.sql").read_text())
        await conn.execute(Path("scripts/migrate_collection_modes.sql").read_text())
    db = TimescaleClient(Settings(_env_file=None))
    db.pool = pool
    try:
        yield db
    finally:
        await pool.close()
        await admin.execute(f"DROP DATABASE {name}")
        await admin.close()


async def assert_symbol_exact(db, symbol):
    async with db.transaction() as conn:
        assert not await conn.fetch(
            "WITH raw AS (SELECT time_bucket('1 minute',time) time,"
            "sum(CASE WHEN side='buy' THEN price*quantity ELSE -price*quantity END) n,"
            "sum(trade_count) c FROM trades WHERE symbol=$1 GROUP BY 1) "
            "SELECT * FROM raw FULL JOIN (SELECT * FROM trade_notional_1m "
            "WHERE symbol=$1) r USING(time) WHERE n IS DISTINCT FROM signed_notional "
            "OR c IS DISTINCT FROM trade_count",
            symbol,
        )


async def test_repair_writer_backfill_and_failed_repair_are_atomic(
    isolated_database, monkeypatch
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from backend.collector import completeness
    from backend.storage.models import Candle

    db = isolated_database
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    symbol = "REPAIR-USDT-SWAP"
    common = dict(time=minute, receipt_timestamp=minute, symbol=symbol)
    original = Trade(
        **common, trade_id="same", trade_count=2, price="10.123", quantity=4, side="buy"
    )
    await db.insert_batch(
        [original, Candle(**common, open=10, high=10, low=10, close=10, volume=10)]
    )
    worker = completeness.Completeness(
        db, None, SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
    )
    worker.trade_minute = AsyncMock(
        return_value=[
            Execution.from_okx(
                dict(
                    ts=str(int(minute.timestamp() * 1000)),
                    tradeId="same",
                    px="12.345",
                    sz="6",
                    side="sell",
                )
            ),
            Execution.from_okx(
                dict(
                    ts=str(int((minute + timedelta(seconds=59)).timestamp() * 1000)),
                    tradeId="other",
                    px="20.123",
                    sz="4",
                    side="buy",
                )
            ),
        ]
    )
    invalidate = completeness.invalidate

    async def fail(*args):
        raise ValueError("abort repair after rollup")

    monkeypatch.setattr(completeness, "invalidate", fail)
    assert not await worker.repair_trade(symbol, minute, Decimal(10))
    await assert_symbol_exact(db, symbol)
    assert await db.pool.fetchval(
        "SELECT signed_notional FROM trade_notional_1m"
    ) == Decimal("40.492")
    assert not await db.pool.fetchval("SELECT count(*) FROM trade_repaired_minutes")
    monkeypatch.setattr(completeness, "invalidate", invalidate)

    async def backfill():
        async with db.pool.acquire() as conn:
            await slice_minute(conn, symbol, minute)

    results = await asyncio.wait_for(
        asyncio.gather(
            worker.repair_trade(symbol, minute, Decimal(10)),
            db.insert_batch([original.model_copy(update={"trade_id": "late"})]),
            backfill(),
        ),
        timeout=15,
    )
    assert results[0]
    await db.insert_batch([original])  # Tombstone also protects the rollup.
    assert await worker.repair_trade(symbol, minute, Decimal(10))
    await assert_symbol_exact(db, symbol)
    row = await db.pool.fetchrow("SELECT * FROM trade_notional_1m")
    assert row["signed_notional"] == Decimal("6.422") and row["trade_count"] == 2


async def test_calculator_exact_cached_readiness_and_rollback(
    isolated_database, monkeypatch
):
    from backend.features import calculator as module

    db = isolated_database
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=5
    )
    day = minute.replace(hour=0, minute=0)
    symbol = "PRECISION-USDT-SWAP"
    rows = [
        Trade(
            time=t,
            receipt_timestamp=t,
            symbol=symbol,
            trade_id=str(i),
            price="12345.123456789123",
            quantity="0.123456789123",
            side="sell" if i % 2 else "buy",
        )
        for i, t in enumerate(
            [
                day - timedelta(microseconds=1),
                day,
                minute,
                minute + timedelta(seconds=59, microseconds=999999),
                minute + timedelta(minutes=1),
            ]
        )
    ]
    await db.insert_batch(rows)
    calc = module.MarketFeatureCalculator(db.pool)
    assert await db.pool.fetchval("SELECT ready_from FROM cvd_rollup_ready") is not None
    rolled = await calc.calculate(symbol, minute, Decimal(".01"))
    before = await db.pool.fetchrow(
        "SELECT cvd FROM market_features_1m WHERE symbol=$1", symbol
    )
    old_sum = await db.pool.fetchval(
        "SELECT sum(CASE WHEN side='buy' THEN price*quantity "
        "ELSE -price*quantity END) FROM trades "
        "WHERE symbol=$1 AND time >= $2 AND time < $3",
        symbol,
        day,
        minute + timedelta(minutes=1),
    )
    assert rolled.cvd == float(old_sum) * 0.01
    await db.pool.execute("DELETE FROM cvd_rollup_ready")
    # A cached positive marker avoids another readiness query until TTL expires.
    assert await calc.rollup_ready_from(db.pool) is not None
    clock = module.monotonic()
    monkeypatch.setattr(module, "monotonic", lambda: clock + calc.ready_ttl_seconds + 1)
    assert await calc.rollup_ready_from(db.pool) is None
    await db.pool.execute("UPDATE trade_notional_1m SET signed_notional=999999")
    raw = await calc.calculate(symbol, minute, Decimal(".01"))
    after = await db.pool.fetchrow(
        "SELECT cvd FROM market_features_1m WHERE symbol=$1", symbol
    )
    assert rolled.cvd == raw.cvd and before == after
    # Re-running init on an existing DB must never certify incomplete raw data.
    await db.pool.execute(Path("scripts/init_db.sql").read_text())
    assert await db.pool.fetchval("SELECT ready_from FROM cvd_rollup_ready") is None


async def test_backfill_today_first_resume_and_publish_whole_days(
    isolated_database, monkeypatch
):
    from scripts import backfill_cvd_rollup as module

    db = isolated_database
    today = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    yesterday = today - timedelta(days=1)
    symbol = "RESUME-USDT-SWAP"
    await db.pool.execute("DELETE FROM cvd_rollup_ready")
    for day in [today, yesterday]:
        await db.pool.execute(
            "INSERT INTO trades(time,symbol,receipt_timestamp,trade_id,"
            "price,quantity,side) "
            "VALUES($1,$2,$1,'raw',12.345,2.35,'sell')",
            day,
            symbol,
        )
    # Existing raw data predates the migration; the upgraded collector can append
    # safely while readiness remains absent. API stays on the raw source.
    await db.insert_batch(
        [
            Trade(
                time=yesterday + timedelta(seconds=1),
                receipt_timestamp=today,
                symbol=symbol,
                trade_id="collector",
                price="12.3456789",
                quantity="0.123456789",
                side="buy",
            )
        ]
    )
    from backend.features.calculator import MarketFeatureCalculator

    expected = await MarketFeatureCalculator(db.pool).calculate(symbol, yesterday, 0.01)
    original = module.rebuild_slice
    completed = []

    async def interrupt(conn, symbol, start, end, **kwargs):
        if completed:
            raise ValueError("simulate process exit")
        held = await original(conn, symbol, start, end, **kwargs)
        completed.append(end)
        return held

    monkeypatch.setattr(module, "rebuild_slice", interrupt)
    async with db.pool.acquire() as conn:
        with pytest.raises(ValueError, match="process exit"):
            await module.backfill_day(conn, today, duty_cycle=1)
        assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") is None
        assert (
            await conn.fetchval("SELECT next_time FROM cvd_backfill_progress")
            == completed[0]
        )
        starts = []

        async def resume(conn, symbol, start, end, **kwargs):
            starts.append(start)
            return await original(conn, symbol, start, end, **kwargs)

        monkeypatch.setattr(module, "rebuild_slice", resume)
        await module.backfill_day(conn, today, duty_cycle=1)
        assert min(starts) == completed[0]
        assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == today
        await module.backfill_day(conn, yesterday, duty_cycle=1)
        assert (
            await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == yesterday
        )
        assert (await module.backfill_day(conn, today, duty_cycle=1))[
            "resumed_complete"
        ]
    await assert_symbol_exact(db, symbol)
    actual = await MarketFeatureCalculator(db.pool).calculate(symbol, yesterday, 0.01)
    assert actual.cvd == expected.cvd


async def test_yesterday_alone_cannot_publish_over_incomplete_today(isolated_database):
    from scripts.backfill_cvd_rollup import backfill_day

    db = isolated_database
    today = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    yesterday = today - timedelta(days=1)
    await db.pool.execute("DELETE FROM cvd_rollup_ready")
    await db.pool.execute(Path("scripts/migrate_cvd_rollup.sql").read_text())
    assert await db.pool.fetchval("SELECT ready_from FROM cvd_rollup_ready") is None
    async with db.pool.acquire() as conn:
        await backfill_day(conn, yesterday, duty_cycle=1)
        assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") is None
        await backfill_day(conn, today, duty_cycle=1)
        assert (
            await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == yesterday
        )

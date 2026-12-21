"""Synthetic-only SQL, API, late insertion and repeatable-read race checks."""

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.m2 import router
from backend.collector.mark_index_candles import MarkIndexCandleCollector
from backend.config.settings import Settings
from backend.features.calculator import BASIS_QUERY, MarketFeatureCalculator
from backend.features.runtime import M2Runtime
from backend.storage.models import MarkIndexCandle
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


async def database():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=4,
        )
    )
    await db.connect()
    return db


def event(symbol, minute, source, close):
    return MarkIndexCandle(
        time=minute,
        symbol=symbol,
        source=source,
        open=close,
        high=close,
        low=close,
        close=close,
        receipt_timestamp=datetime.now(timezone.utc),
    )


async def clear(db, symbols):
    for table in [
        "basis_feature_invalidations",
        "liquidation_feature_invalidations",
        "mark_index_candle_revisions",
        "mark_index_candles",
        "quality_logs",
        "feature_invalidations",
        "feature_invalidations_recent",
        "market_features_1m",
    ]:
        await db.pool.execute(
            f"DELETE FROM {table} WHERE symbol=ANY($1::text[])", symbols
        )


async def test_same_bucket_sql_revision_and_api_zero_null():
    db = await database()
    symbol = "BASIS" + uuid4().hex.upper() + "-USDT-SWAP"
    other = "OTHER" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=20
    )
    owner = MarkIndexCandleCollector(db, {}, lambda: {symbol, other})
    calc = MarketFeatureCalculator(db.pool)
    try:
        await owner.persist(
            [
                event(symbol, minute - timedelta(minutes=1), "mark", 500),
                event(symbol, minute - timedelta(minutes=1), "index", 100),
                event(other, minute, "mark", 200),
                event(other, minute, "index", 100),
            ]
        )
        missing = await calc.calculate(symbol, minute, 1)
        assert (
            missing.basis_status == "MISSING"
            and missing.mark_close is missing.index_close is None
        )
        await owner.persist([event(symbol, minute, "mark", 100)])
        missing = await calc.calculate(symbol, minute, 1)
        assert (
            missing.basis_status == "MISSING"
            and missing.mark_close == 100
            and missing.index_close is None
        )
        await owner.persist([event(symbol, minute, "index", 100)])
        valid = await calc.calculate(symbol, minute, 1)
        assert valid.basis_status == "VALID" and valid.basis_mark_index_bps == 0
        assert (
            valid.coverage == missing.coverage
            and valid.source_flags == missing.source_flags
            and valid.quality == missing.quality
        )
        app = FastAPI()
        app.include_router(router, prefix="/api")

        async def connection():
            async with db.pool.acquire() as conn:
                yield conn

        app.dependency_overrides[get_db] = connection
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            r = await client.get("/api/features/" + symbol)
            assert r.status_code == 200
            assert (
                r.json()[0]["basis_mark_index_bps"] == 0
                and r.json()[0]["basis_status"] == "VALID"
            )
            assert r.json()[0]["mark_close"] == r.json()[0]["index_close"] == 100
            # Another minute remains MISSING, never an earlier-close fallback.
            await calc.calculate(symbol, minute + timedelta(minutes=1), 1)
            r = await client.get("/api/features/" + symbol)
            assert (
                r.json()[0]["basis_mark_index_bps"] is None
                and r.json()[0]["basis_status"] == "MISSING"
            )
        for source in ["mark", "index"]:
            await db.pool.execute(
                "DELETE FROM mark_index_candle_revisions WHERE symbol=$1", symbol
            )
            await db.pool.execute(
                "INSERT INTO mark_index_candle_revisions VALUES ($1,$2,$3)",
                minute,
                symbol,
                source,
            )
            result = await calc.calculate(symbol, minute, 1)
            assert (
                result.basis_status == "INVALID" and result.basis_mark_index_bps is None
            )
            assert result.mark_close == result.index_close == 100
    finally:
        await clear(db, [symbol, other])
        await db.close()


async def test_late_invalidation_is_exact_opted_in_and_atomic():
    db = await database()
    symbol = "GUARD" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    late = now - timedelta(minutes=20)
    owner = MarkIndexCandleCollector(db, {}, lambda: {symbol})
    statuses = ["MISSING", None, "VALID", "INVALID", "MISSING"]
    try:
        for i, status in enumerate(statuses):
            await db.pool.execute(
                "INSERT INTO market_features_1m(time,symbol,cover"
                "age,quality,age_seconds,source_flags,basis_statu"
                "s) VALUES($1,$2,1,1,0,0,$3)",
                late + timedelta(minutes=i),
                symbol,
                status,
            )
        events = [
            event(symbol, late + timedelta(minutes=i), "mark", 100) for i in range(6)
        ]
        with patch(
            "backend.collector.mark_index_candles.invalidate_basis",
            AsyncMock(side_effect=RuntimeError("fail")),
        ):
            with pytest.raises(RuntimeError):
                await owner.persist(events)
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM mark_index_candles WHERE symbol=$1", symbol
            )
            == 0
        )
        await owner.persist(events)
        keys = await db.pool.fetch(
            "SELECT time FROM basis_feature_invalidations WHE"
            "RE symbol=$1 ORDER BY time",
            symbol,
        )
        assert [r["time"] for r in keys] == [late, late + timedelta(minutes=4)]
        assert not await db.pool.fetchval(
            "SELECT 1 FROM feature_invalidations WHERE symbol=$1", symbol
        )
        # Duplicate/revision observations are not accepted source inserts.
        generation = await db.pool.fetchval(
            "SELECT sum(generation) FROM basis_feature_invalidations WHERE symbol=$1",
            symbol,
        )
        await owner.persist(events)
        assert generation == await db.pool.fetchval(
            "SELECT sum(generation) FROM basis_feature_invalidations WHERE symbol=$1",
            symbol,
        )
        ontime = now - timedelta(minutes=2)
        await db.pool.execute(
            "INSERT INTO market_features_1m(time,symbol,cover"
            "age,quality,age_seconds,source_flags,basis_statu"
            "s) VALUES($1,$2,1,1,0,0,'MISSING')",
            ontime,
            symbol,
        )
        await owner.persist([event(symbol, ontime, "mark", 100)])
        assert not await db.pool.fetchval(
            "SELECT 1 FROM basis_feature_invalidations WHERE symbol=$1 AND time=$2",
            symbol,
            ontime,
        )
    finally:
        await clear(db, [symbol])
        await db.close()


async def test_commit_after_final_snapshot_reaches_valid_final_row():
    db = await database()
    symbol = "RACE" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    minute = now - timedelta(minutes=10)
    calc = MarketFeatureCalculator(db.pool)
    owner = MarkIndexCandleCollector(db, {}, lambda: {symbol})
    snapshot, released = asyncio.Event(), asyncio.Event()
    task = None

    class Connection:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            return getattr(self.conn, name)

        async def fetch(self, sql, *args):
            rows = await self.conn.fetch(sql, *args)
            if sql == BASIS_QUERY:
                snapshot.set()
                await released.wait()
            return rows

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            async with db.pool.acquire() as conn:
                yield Connection(conn)

    try:
        assert (await calc.calculate(symbol, minute, 1)).basis_status == "MISSING"
        final = MarketFeatureCalculator(Pool())
        task = asyncio.create_task(final.calculate(symbol, minute, 1))
        await asyncio.wait_for(snapshot.wait(), 3)
        # Both rows commit after the repeatable-read final pass's source snapshot.
        await owner.persist(
            [event(symbol, minute, "mark", 101), event(symbol, minute, "index", 100)]
        )
        released.set()
        stale = await task
        assert stale.is_final and stale.basis_status == "MISSING"
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM basis_feature_invalidations WHERE symbol=$1",
                symbol,
            )
            == 1
        )
        settings = db.settings.model_copy(
            update={"feature_max_calculations_per_tick": 20}
        )
        runtime = M2Runtime(db.pool, None, settings)
        runtime.instruments = AsyncMock(return_value={symbol: 1})
        runtime.startup_cursor = runtime.startup_end = now
        await runtime.feature_tick()
        row = await db.pool.fetchrow(
            "SELECT * FROM market_features_1m WHERE symbol=$1 AND time=$2",
            symbol,
            minute,
        )
        assert (
            row["is_final"]
            and row["basis_status"] == "VALID"
            and row["basis_mark_index_bps"] == 100
        )
        assert not await db.pool.fetchval(
            "SELECT 1 FROM basis_feature_invalidations WHERE symbol=$1", symbol
        )
    finally:
        released.set()
        if task:
            await asyncio.gather(task, return_exceptions=True)
        await clear(db, [symbol])
        await db.close()


@pytest.mark.parametrize("age", [2, 10])
async def test_first_revision_queues_valid_then_runtime_marks_invalid(age):
    db = await database()
    symbol = "REVISED" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    minute = now - timedelta(minutes=age)
    owner = MarkIndexCandleCollector(db, {}, lambda: {symbol})
    calc = MarketFeatureCalculator(db.pool)
    try:
        await owner.persist(
            [event(symbol, minute, "mark", 100), event(symbol, minute, "index", 100)]
        )
        assert (await calc.calculate(symbol, minute, 1)).basis_status == "VALID"
        # The first claim, its log and its queue key must all roll back together.
        with patch(
            "backend.collector.mark_index_candles.invalidate_basis_revisions",
            AsyncMock(side_effect=RuntimeError("revision queue failed")),
        ):
            with pytest.raises(RuntimeError):
                await owner.persist([event(symbol, minute, "mark", 101)])
        assert not await db.pool.fetchval(
            "SELECT 1 FROM mark_index_candle_revisions WHERE symbol=$1", symbol
        )
        assert not await db.pool.fetchval(
            "SELECT 1 FROM quality_logs WHERE symbol=$1", symbol
        )
        await owner.persist([event(symbol, minute, "mark", 101)])
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM basis_feature_invalidations WHERE symbol=$1",
                symbol,
            )
            == 1
        )
        runtime = M2Runtime(db.pool, None, db.settings)
        runtime.instruments = AsyncMock(return_value={symbol: 1})
        runtime.startup_cursor = runtime.startup_end = now
        await runtime.feature_tick()
        result = await db.pool.fetchrow(
            "SELECT * FROM market_features_1m WHERE symbol=$1 AND time=$2",
            symbol,
            minute,
        )
        assert result["basis_status"] == "INVALID"
        assert result["mark_close"] == result["index_close"] == 100
        assert result["basis_mark_index_bps"] is None
        assert not await db.pool.fetchval(
            "SELECT 1 FROM basis_feature_invalidations WHERE symbol=$1", symbol
        )
        # Force VALID to isolate the first-claim guard from the status guard.
        await db.pool.execute(
            "UPDATE market_features_1m SET basis_status='VALID',"
            "basis_mark_index_bps=0 WHERE symbol=$1",
            symbol,
        )
        await owner.persist([event(symbol, minute, "mark", 101)])
        assert not await db.pool.fetchval(
            "SELECT 1 FROM basis_feature_invalidations WHERE symbol=$1", symbol
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM quality_logs WHERE symbol=$1", symbol
            )
            == 1
        )
    finally:
        await clear(db, [symbol])
        await db.close()


async def test_queue_cleanup_uses_catalog_actual_feature_existence_and_rotates():
    db = await database()
    active = "ACTIVE" + uuid4().hex.upper() + "-USDT-SWAP"
    removed = "DELISTED" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    pending = now - timedelta(hours=2)
    runtime = M2Runtime(db.pool, None, db.settings)
    try:
        retention = await db.pool.fetchval(
            "SELECT (config->>'drop_after')::interval "
            "FROM timescaledb_information.jobs "
            "WHERE hypertable_schema='public' "
            "AND hypertable_name='market_features_1m' "
            "AND proc_name='policy_retention'"
        )
        assert retention == timedelta(days=180)
        normal = now - timedelta(
            days=30
        )  # Older than raw candle retention; valid feature.
        orphan = now - retention - timedelta(days=1)
        for symbol, minute in [
            (active, normal),
            (removed, now - timedelta(minutes=10)),
            (active, orphan),
        ]:
            await db.pool.execute(
                "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
                "age_seconds,source_flags,basis_status) "
                "VALUES($1,$2,1,1,0,0,'MISSING')",
                minute,
                symbol,
            )
            await db.pool.execute(
                "INSERT INTO basis_feature_invalidations(time,symbol,pending_since) "
                "VALUES($1,$2,$3)",
                minute,
                symbol,
                pending,
            )
        # Simulate the feature retention deletion, preserving the queued key.
        await db.pool.execute(
            "DELETE FROM market_features_1m WHERE time=$1 AND symbol=$2", orphan, active
        )
        # One key/tick proves both deletion and inspected batch are bounded.
        first = await runtime.maintain_basis_queue({active: 1}, limit=1)
        assert first["cleanup_scanned"] == first["cleanup_deleted"] == 1
        assert first["no_feature"] == 1 and first["not_in_catalog"] == 0
        assert first["queue_size"] == 2 and first["oldest_pending_since"] == pending
        second = await runtime.maintain_basis_queue({active: 1}, limit=1)
        assert second["cleanup_scanned"] == 1 and second["cleanup_deleted"] == 0
        third = await runtime.maintain_basis_queue({active: 1}, limit=1)
        assert third["cleanup_deleted"] == 0  # Recent absent symbol is preserved.
        assert third["not_in_catalog"] == 0
        await db.pool.execute(
            "UPDATE basis_feature_invalidations SET pending_since=$1 WHERE symbol=$2",
            now - timedelta(hours=25),
            removed,
        )
        runtime.basis_cleanup_cursor = None
        third = await runtime.maintain_basis_queue({active: 1})
        assert third["not_in_catalog"] == third["cleanup_deleted"] == 1
        assert third["no_feature"] == 0
        rows = await db.pool.fetch(
            "SELECT time,symbol FROM basis_feature_invalidations "
            "WHERE symbol=ANY($1::text[])",
            [active, removed],
        )
        assert [(r["time"], r["symbol"]) for r in rows] == [(normal, active)]
        assert third["queue_size"] == 1 and third["oldest_pending_since"] == pending
        assert runtime.basis_backlog == third
        # Even old pending work survives an empty discovery catalog.
        await db.pool.execute(
            "UPDATE basis_feature_invalidations SET pending_since=$1 WHERE symbol=$2",
            now - timedelta(hours=25),
            active,
        )
        runtime.basis_cleanup_cursor = None
        last = await runtime.maintain_basis_queue({})
        assert last["queue_size"] == 1 and last["cleanup_deleted"] == 0
        assert last["not_in_catalog"] == 0
        # Missing feature cleanup remains safe even with an empty catalog.
        await db.pool.execute(
            "DELETE FROM market_features_1m WHERE symbol=$1",
            active,
        )
        runtime.basis_cleanup_cursor = None
        last = await runtime.maintain_basis_queue({})
        assert last["queue_size"] == 0 and last["no_feature"] == 1
        assert last["not_in_catalog"] == 0
    finally:
        await clear(db, [active, removed])
        await db.close()

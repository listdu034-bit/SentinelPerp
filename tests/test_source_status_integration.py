"""Real migration under concurrent old writes, and durable late-data recalculation."""

import asyncio
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.config.settings import Settings
from backend.features.calculator import MarketFeatureCalculator
from backend.storage.models import Candle, Trade
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
ROOT = Path(__file__).parents[1]


async def retire_legacy_aggregates(db):
    # These tests intentionally construct 96d24da to keep historical upgrade and
    # rollback coverage. Current installations retire those views afterwards.
    await db.execute((ROOT / "scripts/migrate_drop_feature_aggregates.sql").read_text())
    for view in ("market_features_5m", "market_features_1h", "market_features_1d"):
        assert await db.fetchval("SELECT to_regclass($1)::text", view) is None


async def test_source_status_upgrade_main_shape_with_writes_and_lock_timeout():
    dsn = os.environ["TEST_DATABASE_URL"]
    name = "source_upgrade_" + uuid4().hex
    admin = await asyncpg.connect(dsn)
    pool = None
    conns = []
    task = None
    release = asyncio.Event()
    stop = asyncio.Event()
    ready = asyncio.Event()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        setup = await asyncpg.connect(dsn, database=name)
        conns.append(setup)
        for filename in ["init_db.sql", "migrate_m2.sql"]:
            sql = subprocess.check_output(
                ["git", "show", "96d24da:scripts/" + filename], cwd=ROOT, text=True
            )
            await setup.execute(sql)
        assert not await setup.fetchval(
            "SELECT compression_enabled FROM "
            "timescaledb_information.hypertables WHERE "
            "hypertable_name='market_features_1m'"
        )
        aggregates = await setup.fetch(
            "SELECT view_name FROM "
            "timescaledb_information.continuous_aggregates WHERE "
            "hypertable_name='market_features_1m' ORDER BY 1"
        )
        assert [r["view_name"] for r in aggregates] == [
            "market_features_1d",
            "market_features_1h",
            "market_features_5m",
        ]
        minute = datetime.now(timezone.utc).replace(
            second=0, microsecond=0
        ) - timedelta(minutes=5)
        old_sql = (
            "INSERT INTO "
            "market_features_1m(time,symbol,coverage,quality,age_seconds,source_flags) "
            "VALUES($1,'OLD-USDT-SWAP',1,1,0,31)"
        )
        await setup.execute(old_sql, minute)
        writer = await asyncpg.connect(dsn, database=name)
        conns.append(writer)
        migration = await asyncpg.connect(dsn, database=name)
        conns.append(migration)
        written = []

        async def old_writer():
            async with writer.transaction():
                await writer.execute(old_sql, minute + timedelta(seconds=1))
                ready.set()
                await release.wait()
            written.append(1)
            while not stop.is_set():
                await writer.execute(
                    old_sql, minute + timedelta(seconds=len(written) + 1)
                )
                written.append(1)
                await asyncio.sleep(0.02)

        task = asyncio.create_task(old_writer())
        await ready.wait()
        sql = (ROOT / "scripts/migrate_source_status.sql").read_text()
        with pytest.raises(asyncpg.LockNotAvailableError):
            await migration.execute(sql)
        await migration.execute("ROLLBACK")
        release.set()
        await migration.execute(sql)
        await migration.execute(sql)
        await asyncio.sleep(0.1)
        stop.set()
        await task
        assert len(written) > 1
        row = await setup.fetchrow(
            "SELECT * FROM market_features_1m WHERE time=$1", minute
        )
        assert row["quality"] == 1 and row["trade_status"] is row["book_time"] is None
        for view in ["market_features_5m", "market_features_1h", "market_features_1d"]:
            await setup.fetch(f"SELECT * FROM {view} LIMIT 1")
        assert (
            len(
                await setup.fetch(
                    "SELECT * FROM timescaledb_information.continuous_aggregates "
                    "WHERE hypertable_name='market_features_1m'"
                )
            )
            == 3
        )
        await retire_legacy_aggregates(setup)
    finally:
        release.set()
        stop.set()
        if task:
            await asyncio.gather(task, return_exceptions=True)
        if pool:
            await pool.close()
        for conn in conns:
            await conn.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


async def test_late_trade_and_repaired_late_candles_revise_source_status():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    await db.connect()
    symbol = "STATUS" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=3
    )
    calc = MarketFeatureCalculator(db.pool)

    def candle(volume):
        return Candle(
            time=minute,
            symbol=symbol,
            receipt_timestamp=minute,
            open=100,
            high=101,
            low=99,
            close=100,
            volume=volume,
        )

    def trade(identity, quantity):
        return Trade(
            time=minute + timedelta(seconds=1),
            symbol=symbol,
            receipt_timestamp=minute,
            trade_id=identity,
            price=100,
            quantity=quantity,
            side="buy",
        )

    async def dirty():
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1 AND "
                "first_minute<=$2 AND last_minute>=$2",
                symbol,
                minute,
            )
            > 0
        )

    try:
        await db.insert_batch([candle(10), trade("first", 6)])
        partial = await calc.calculate(symbol, minute, 1)
        assert partial.trade_status == "PARTIAL" and partial.volume_usd == 600
        await db.pool.execute(
            "DELETE FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        await db.insert_batch([trade("late", 4)])
        await dirty()
        repaired = await calc.calculate(symbol, minute, 1)
        assert repaired.trade_status == "VALID" and repaired.volume_usd == 1000
        assert repaired.quality > partial.quality
        later = minute + timedelta(minutes=1)
        await db.insert_batch(
            [
                trade("later", 6).model_copy(
                    update={"time": later + timedelta(seconds=1)}
                )
            ]
        )
        unknown = await calc.calculate(symbol, later, 1)
        assert unknown.trade_status == "UNKNOWN"
        await db.pool.execute(
            "DELETE FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        await db.insert_batch([candle(6).model_copy(update={"time": later})])
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1 AND "
                "first_minute<=$2 AND last_minute>=$2",
                symbol,
                later,
            )
            > 0
        )
        valid = await calc.calculate(symbol, later, 1)
        assert valid.trade_status == "VALID"
        assert (
            await db.pool.fetchval(
                "SELECT revision_count FROM market_features_1m WHERE symbol=$1 "
                "AND time=$2",
                symbol,
                minute,
            )
            == 1
        )
        assert (
            await db.pool.fetchval(
                "SELECT revision_count FROM market_features_1m WHERE symbol=$1 "
                "AND time=$2",
                symbol,
                later,
            )
            == 1
        )
    finally:
        for table in [
            "trades",
            "candles",
            "market_features_1m",
            "trade_notional_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ]:
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()


async def test_rollback_preserves_aggregates_and_real_legacy_select_star_model():
    """Stop the writer, drop metadata twice, then read with the actual old model."""
    dsn = os.environ["TEST_DATABASE_URL"]
    name = "source_rollback_" + uuid4().hex
    admin = await asyncpg.connect(dsn)
    conns = []
    task = None
    stop = asyncio.Event()
    ready = asyncio.Event()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        db = await asyncpg.connect(dsn, database=name)
        conns.append(db)
        for filename in ["init_db.sql", "migrate_m2.sql"]:
            await db.execute(
                subprocess.check_output(
                    ["git", "show", "96d24da:scripts/" + filename], cwd=ROOT, text=True
                )
            )
        await db.execute((ROOT / "scripts/migrate_source_status.sql").read_text())
        minute = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        ) - timedelta(days=1)
        await db.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,price_close,delta_usd,coverage,quality,age_seconds,"
            "source_flags,is_final,revision_count) "
            "VALUES($1,'ROLLBACK-USDT-SWAP',100,25,.8,.8,58,15,true,3)",
            minute,
        )
        writer = await asyncpg.connect(dsn, database=name)
        conns.append(writer)
        writes = []

        async def write_status():
            while not stop.is_set():
                await writer.execute(
                    "UPDATE market_features_1m SET trade_status='VALID',"
                    "book_status='STALE',oi_status='VALID',funding_status='VALID',"
                    "liq_status='NONE_OBSERVED',oi_time=time,funding_time=time,"
                    "book_time=time WHERE symbol='ROLLBACK-USDT-SWAP'"
                )
                writes.append(1)
                ready.set()
                await asyncio.sleep(0.01)

        task = asyncio.create_task(write_status())
        await ready.wait()
        stop.set()
        await task  # No writers are running when the rollback begins.
        await writer.close()
        conns.remove(writer)
        assert writes
        before = dict(await db.fetchrow("SELECT * FROM market_features_1m"))
        columns = {
            "trade_status",
            "book_status",
            "oi_status",
            "funding_status",
            "liq_status",
            "oi_time",
            "funding_time",
            "book_time",
        }
        assert all(before[c] is not None for c in columns)
        for view in ["market_features_5m", "market_features_1h", "market_features_1d"]:
            await db.execute(
                f"CALL refresh_continuous_aggregate('{view}', "
                "$1::timestamptz, $2::timestamptz)",
                minute,
                minute + timedelta(days=1),
            )
        rollback = (ROOT / "scripts/rollback_source_status.sql").read_text()
        await db.execute(rollback)
        await db.execute(rollback)
        after = dict(await db.fetchrow("SELECT * FROM market_features_1m"))
        assert not columns.intersection(after)
        assert after == {k: v for k, v in before.items() if k not in columns}
        source = subprocess.check_output(
            ["git", "show", "96d24da:backend/features/models.py"], cwd=ROOT, text=True
        )
        namespace = {"__name__": "source_status_legacy_model"}
        exec(compile(source, "96d24da:backend/features/models.py", "exec"), namespace)
        legacy_model = namespace["MarketFeature1Min"]
        assert legacy_model.model_config["extra"] == "forbid"
        result = legacy_model.model_validate(after)
        assert result.quality == 0.8 and result.delta_usd == 25
        for view in ["market_features_5m", "market_features_1h", "market_features_1d"]:
            row = await db.fetchrow(f"SELECT * FROM {view}")
            assert row is not None and row["quality"] == 0.8
        assert (
            await db.fetchval(
                "SELECT count(*) FROM timescaledb_information.continuous_aggregates "
                "WHERE hypertable_name='market_features_1m'"
            )
            == 3
        )
        await retire_legacy_aggregates(db)
    finally:
        stop.set()
        if task:
            await asyncio.gather(task, return_exceptions=True)
        for conn in conns:
            await conn.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()

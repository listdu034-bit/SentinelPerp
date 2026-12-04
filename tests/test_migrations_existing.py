"""Migrations and first replays must preserve rows already stored by production."""

import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from backend.collector.completeness import Completeness, Execution
from backend.config.settings import Settings
from backend.storage.models import Liquidation
from backend.storage.timescale_client import TimescaleClient
from tests.db_cleanup import drop_test_schema

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)
ROOT = Path(__file__).parents[1]


async def test_all_migrations_preserve_existing_rows_and_first_replays():
    pool = await asyncpg.create_pool(
        os.environ["TEST_DATABASE_URL"], min_size=1, max_size=3
    )
    symbol = "TEST" + uuid4().hex + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    db = TimescaleClient(
        Settings(_env_file=None, database_url=os.environ["TEST_DATABASE_URL"])
    )
    db.pool = pool
    try:
        await pool.execute(
            (
                "INSERT INTO "
                "liquidations(time, symbol, receipt_timestamp, "
                "liquidation_id, side, quantity, price) "
                "VALUES ($1,$2,$1,'production-id','sell',2,100)"
            ),
            minute,
            symbol,
        )
        await pool.execute(
            (
                "INSERT INTO "
                "candles(time, symbol, receipt_timestamp, interval, open, "
                "high, low, close, volume) "
                "VALUES ($1,$2,$1,'1m',100,101,99,100,2)"
            ),
            minute,
            symbol,
        )
        await pool.execute(
            (
                "INSERT INTO "
                "trades(time, symbol, receipt_timestamp, trade_id, "
                "trade_count, side, quantity, price) "
                "VALUES ($1,$2,$1,'production-aggregate',2,'buy',2,100)"
            ),
            minute,
            symbol,
        )
        await pool.execute(
            (
                "INSERT INTO "
                "market_features_1m(time, symbol, coverage, quality, "
                "age_seconds, source_flags, is_final) "
                "VALUES ($1,$2,1,1,0,3,true)"
            ),
            minute,
            symbol,
        )
        await pool.execute(
            (
                "INSERT INTO "
                "feature_invalidations(symbol,first_minute,last_minute) "
                "VALUES ($1,$2,$2)"
            ),
            symbol,
            minute,
        )
        await pool.execute(
            (
                "INSERT INTO "
                "mark_index_prices(time, symbol, receipt_timestamp, "
                "mark_price, mark_timestamp) "
                "VALUES ($1,$2,$1,100,$1)"
            ),
            minute,
            symbol,
        )
        await pool.execute(
            "INSERT INTO trade_repaired_minutes(time,symbol) VALUES ($1,$2)",
            minute - timedelta(minutes=1),
            symbol,
        )
        tables = [
            "liquidations",
            "candles",
            "trades",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
            "mark_index_prices",
            "trade_repaired_minutes",
        ]

        async def snapshot():
            return {
                table: await pool.fetchval(
                    f"SELECT jsonb_agg(to_jsonb(t))::text FROM {table} t "
                    "WHERE symbol=$1",
                    symbol,
                )
                for table in tables
            }

        before = await snapshot()
        for migration in [
            "init_db.sql",
            "migrate_m2.sql",
            "migrate_collection_modes.sql",
            "migrate_feature_invalidations.sql",
            "migrate_invalidation_pending_since.sql",
            "migrate_feature_invalidation_recent.sql",
            "migrate_mark_index_prices.sql",
            "migrate_trade_repair.sql",
            "migrate_liquidations_unique.sql",
            "migrate_feed_episodes.sql",
        ]:
            for _ in range(2):
                await pool.execute((ROOT / "scripts" / migration).read_text())
            assert await snapshot() == before, migration
        # A REST replay with a different hash/ID cannot duplicate a stored execution.
        await pool.execute("DELETE FROM feature_invalidations WHERE symbol=$1", symbol)
        replay = Liquidation(
            time=minute,
            receipt_timestamp=datetime.now(timezone.utc),
            symbol=symbol,
            liquidation_id="different-rest-hash",
            side="sell",
            quantity=2,
            price=100,
        )
        await db.insert_batch([replay])
        assert db.duplicate_rows == 1 and db.inserted_rows == 0
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
            )
            == 0
        )
        assert (
            await pool.fetchval(
                "SELECT liquidation_id FROM liquidations WHERE symbol=$1", symbol
            )
            == "production-id"
        )
        # The first candle sweep asks the DB before HTTP. Already complete candles
        # and aggregated WS minutes retain their production identities.
        rest = SimpleNamespace(get=AsyncMock())
        worker = Completeness(
            db, rest, SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
        )
        assert (
            await worker.missing_candles(symbol, minute, minute + timedelta(minutes=1))
            == []
        )
        assert (
            await worker.short_minutes(symbol, minute, minute + timedelta(minutes=1))
            == []
        )
        rest.get.assert_not_awaited()
        worker.trade_minute = AsyncMock(
            return_value=[
                Execution.from_okx(
                    dict(
                        ts=str(int(minute.timestamp() * 1000)),
                        tradeId="rest-split",
                        px="100",
                        sz="2",
                        side="buy",
                    )
                )
            ]
        )
        assert await worker.repair_trade(symbol, minute, Decimal(2))
        assert (
            await pool.fetchval("SELECT trade_id FROM trades WHERE symbol=$1", symbol)
            == "production-aggregate"
        )
        assert (
            await pool.fetchval("SELECT count(*) FROM trades WHERE symbol=$1", symbol)
            == 1
        )
    finally:
        for table in [
            "liquidations",
            "candles",
            "trades",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
            "mark_index_prices",
            "trade_repaired_minutes",
        ]:
            await pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await pool.close()


async def test_unique_migration_refuses_existing_duplicates_without_deleting():
    connection = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "duplicates_" + uuid4().hex
    try:
        await connection.execute(f"CREATE SCHEMA {schema}")
        await connection.execute(
            f"CREATE TABLE {schema}.liquidations "
            "(LIKE public.liquidations INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
        )
        await connection.execute(f"SET search_path TO {schema},public")
        await connection.execute(
            "INSERT INTO "
            "liquidations(time, symbol, receipt_timestamp, "
            "liquidation_id, side, quantity, price) "
            "SELECT now(),'BTC-USDT-SWAP',now(),i::text,'sell',2,100 "
            "FROM generate_series(1,2) i"
        )
        with pytest.raises(
            asyncpg.RaiseError, match="Duplicate liquidation observations exist"
        ):
            await connection.execute(
                (ROOT / "scripts/migrate_liquidations_unique.sql").read_text()
            )
        await connection.execute("ROLLBACK")
        assert await connection.fetchval("SELECT count(*) FROM liquidations") == 2
        assert (
            await connection.fetchval(
                "SELECT to_regclass($1)",
                schema + ".idx_liquidations_observation_unique",
            )
            is None
        )
    finally:
        await connection.execute("ROLLBACK")
        await connection.execute("SET search_path TO public")
        await drop_test_schema(connection, schema)
        await connection.close()


async def test_first_upgrade_from_legacy_schema_with_rows_and_no_new_objects():
    admin = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "legacy_" + uuid4().hex
    pool = None
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    symbol = "BTC-USDT-SWAP"
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        for table in [
            "trades",
            "candles",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ]:
            await admin.execute(
                f"CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL)"
            )
        await admin.execute(
            f"CREATE TABLE {schema}.liquidations "
            "(LIKE public.liquidations INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
        )
        await admin.execute(
            f"ALTER TABLE {schema}.liquidations ADD PRIMARY KEY "
            "(time,exchange,symbol,liquidation_id)"
        )
        await admin.execute(
            "SELECT create_hypertable($1::regclass,'time',"
            "chunk_time_interval=>interval '1 day')",
            schema + ".liquidations",
        )
        pool = await asyncpg.create_pool(
            os.environ["TEST_DATABASE_URL"],
            min_size=1,
            max_size=3,
            server_settings={"search_path": schema + ",public"},
        )
        await pool.execute(
            "INSERT INTO liquidations "
            "(time,symbol,receipt_timestamp,liquidation_id,side,quantity,price) "
            "VALUES ($1,$2,$1,'legacy-ws','sell',2,100)",
            minute,
            symbol,
        )
        await pool.execute(
            "INSERT INTO candles "
            "(time,symbol,receipt_timestamp,interval,open,high,low,close,volume) "
            "VALUES ($1,$2,$1,'1m',100,101,99,100,2)",
            minute,
            symbol,
        )
        await pool.execute(
            "INSERT INTO trades "
            "(time,symbol,receipt_timestamp,trade_id,side,quantity,price) "
            "VALUES ($1,$2,$1,'legacy-trade','buy',2,100)",
            minute,
            symbol,
        )
        await pool.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,coverage,quality,age_seconds,source_flags) "
            "VALUES ($1,$2,1,1,0,3)",
            minute,
            symbol,
        )
        tables = ["liquidations", "candles", "trades", "market_features_1m"]

        async def snapshot():
            return {
                table: await pool.fetchval(
                    f"SELECT jsonb_agg(to_jsonb(t))::text FROM {table} t"
                )
                for table in tables
            }

        before = await snapshot()
        assert (
            await pool.fetchval("SELECT to_regclass($1)", schema + ".mark_index_prices")
            is None
        )
        assert (
            await pool.fetchval(
                "SELECT to_regclass($1)", schema + ".trade_repaired_minutes"
            )
            is None
        )
        for migration in [
            "migrate_feature_invalidations.sql",
            "migrate_invalidation_pending_since.sql",
            "migrate_mark_index_prices.sql",
            "migrate_trade_repair.sql",
            "migrate_liquidations_unique.sql",
        ]:
            for _ in range(2):
                await pool.execute((ROOT / "scripts" / migration).read_text())
            assert await snapshot() == before
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM pg_indexes WHERE schemaname=$1 "
                "AND indexname='idx_liquidations_observation_unique'",
                schema,
            )
            == 1
        )
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema=$1",
                schema,
            )
            == 3
        )
        # The first REST observation can have a different ID; the newly built
        # natural-key index rejects it without invalidating the existing feature.
        db = TimescaleClient(Settings(_env_file=None))
        db.pool = pool
        await db.insert_batch(
            [
                Liquidation(
                    time=minute,
                    receipt_timestamp=minute,
                    symbol=symbol,
                    liquidation_id="first-rest-after-upgrade",
                    side="sell",
                    quantity=2,
                    price=100,
                )
            ]
        )
        assert db.duplicate_rows == 1
        assert await snapshot() == before
        assert await pool.fetchval("SELECT count(*) FROM feature_invalidations") == 0
    finally:
        if pool:
            await pool.close()
        await drop_test_schema(admin, schema)
        await admin.close()


async def test_pending_since_migration_is_fast_additive_and_old_writes_work():
    connection = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "pending_" + uuid4().hex
    try:
        await connection.execute(f"CREATE SCHEMA {schema}")
        await connection.execute(f"SET search_path TO {schema},public")
        await connection.execute(
            "CREATE TABLE feature_invalidations (symbol text PRIMARY KEY, "
            "first_minute timestamptz NOT NULL,last_minute timestamptz NOT NULL,"
            "generation bigint NOT NULL DEFAULT 0)"
        )
        old = datetime.now(timezone.utc) - timedelta(days=3)
        await connection.execute(
            "INSERT INTO feature_invalidations VALUES ('BTC-USDT-SWAP',$1,$1,7)", old
        )
        before = await connection.fetchval(
            "SELECT pg_relation_filenode('feature_invalidations')"
        )
        migration = (
            ROOT / "scripts/migrate_invalidation_pending_since.sql"
        ).read_text()
        await connection.execute(migration)
        await connection.execute(migration)
        assert (
            await connection.fetchval(
                "SELECT pg_relation_filenode('feature_invalidations')"
            )
            == before
        )
        row = await connection.fetchrow("SELECT * FROM feature_invalidations")
        assert row["first_minute"] == old and row["generation"] == 7
        assert (datetime.now(timezone.utc) - row["pending_since"]).total_seconds() < 10
        # Exactly the old version's omitted-column insert/update shape.
        await connection.execute(
            "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
            "VALUES ('ETH-USDT-SWAP',$1,$1) ON CONFLICT(symbol) DO UPDATE SET "
            "generation=feature_invalidations.generation+1",
            old,
        )
        assert (
            await connection.fetchval("SELECT count(*) FROM feature_invalidations") == 2
        )
    finally:
        await connection.execute("SET search_path TO public")
        await drop_test_schema(connection, schema)
        await connection.close()


async def test_unique_migration_with_old_writer_running():
    import asyncio
    import time

    admin = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "livewriter_" + uuid4().hex
    writer = migration = None
    task = None
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(
            f"CREATE TABLE {schema}.liquidations "
            "(LIKE public.liquidations INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
        )
        await admin.execute(
            f"ALTER TABLE {schema}.liquidations "
            "ADD PRIMARY KEY(time,exchange,symbol,liquidation_id)"
        )
        await admin.execute(
            "SELECT create_hypertable($1::regclass,'time')", schema + ".liquidations"
        )
        writer = await asyncpg.connect(
            os.environ["TEST_DATABASE_URL"],
            server_settings={"search_path": schema + ",public"},
        )
        migration = await asyncpg.connect(
            os.environ["TEST_DATABASE_URL"],
            server_settings={
                "search_path": schema + ",public",
                "application_name": schema,
            },
        )
        minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        sql = (
            "INSERT INTO liquidations(time,symbol,receipt_timestamp,liquidation_id,"
            "side,quantity,price) VALUES ($1,$2,$1,$3,'sell',2,100) "
            "ON CONFLICT DO NOTHING"
        )
        ready, release = asyncio.Event(), asyncio.Event()
        waits = []

        async def writes():
            async with writer.transaction():
                await writer.execute(sql, minute, "BTC-USDT-SWAP", "0")
                ready.set()
                await release.wait()
            for i in range(1, 200):
                began = time.monotonic()
                await writer.execute(
                    sql, minute + timedelta(milliseconds=i), "BTC-USDT-SWAP", str(i)
                )
                waits.append(time.monotonic() - began)
                await asyncio.sleep(0.001)

        task = asyncio.create_task(writes())
        await ready.wait()
        began = time.monotonic()
        upgrade = asyncio.create_task(
            migration.execute(
                (ROOT / "scripts/migrate_liquidations_unique.sql").read_text()
            )
        )
        saw_lock = False
        for _ in range(100):
            saw_lock = await admin.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                "WHERE application_name=$1 AND wait_event_type='Lock')",
                schema,
            )
            if saw_lock:
                break
            await asyncio.sleep(0.01)
        assert saw_lock
        release.set()
        await upgrade
        elapsed = time.monotonic() - began
        await task
        assert await writer.fetchval("SELECT count(*) FROM liquidations") == 200
        await writer.execute(sql, minute, "BTC-USDT-SWAP", "alternate-rest-id")
        assert await writer.fetchval("SELECT count(*) FROM liquidations") == 200
        print(
            "LIVE_WRITER_MIGRATION",
            {
                "writer_rows": 200,
                "writer_errors": 0,
                "lock_wait_observed": saw_lock,
                "migration_ms": elapsed * 1000,
                "max_insert_ms": max(waits) * 1000,
            },
        )
    finally:
        if task and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for connection in (writer, migration):
            if connection:
                await connection.close()
        await drop_test_schema(admin, schema)
        await admin.close()

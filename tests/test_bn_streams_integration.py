"""DB integration tests for Binance S2 stream tables, constraints, and writer."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from cryptofeed.backends.backend import finish_writers

from backend.binance.ingest import (
    BnFundingWriter,
    BnKlineWriter,
    BnLiquidationWriter,
    BnMarkWriter,
    FundingRow,
    Kline1mRow,
    LiquidationRow,
    Mark1mRow,
)
from backend.binance.refill import load_collector_state, save_collector_state
from tests.db_cleanup import drop_test_schema

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
T1 = T0 + timedelta(minutes=1)
RECEIPT = T0 + timedelta(minutes=1, seconds=2)
STREAM_TABLES = (
    "bn_kline_1m",
    "bn_mark_1m",
    "bn_liquidations",
    "bn_funding",
    "bn_collector_state",
)


async def _public_streams_snapshot(
    conn: asyncpg.Connection,
) -> dict[str, tuple[bool, int]]:
    snap: dict[str, tuple[bool, int]] = {}
    for table in STREAM_TABLES:
        exists = await conn.fetchval("SELECT to_regclass($1)", f"public.{table}")
        if exists is None:
            snap[table] = (False, 0)
        else:
            count = await conn.fetchval(f"SELECT count(*) FROM public.{table}")
            snap[table] = (True, int(count))
    return snap


async def _resolved_schema(conn: asyncpg.Connection, table: str) -> str:
    return await conn.fetchval(
        "SELECT n.nspname FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.oid = $1::regclass",
        table,
    )


@asynccontextmanager
async def _isolated_stream_pool():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "bn_str_" + uuid4().hex
    pool = None
    public_before = await _public_streams_snapshot(admin)
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(f"SET search_path TO {schema}")
        await admin.execute((SCRIPTS / "migrate_bn_streams.sql").read_text())
        pool = await asyncpg.create_pool(
            dsn,
            min_size=1,
            max_size=3,
            server_settings={"search_path": schema},
        )
        async with pool.acquire() as conn:
            for table in STREAM_TABLES:
                assert await _resolved_schema(conn, table) == schema
        yield pool, schema
        await admin.execute("SET search_path TO public")
        assert await _public_streams_snapshot(admin) == public_before
    finally:
        if pool is not None:
            await pool.close()
        await admin.execute("SET search_path TO public")
        await drop_test_schema(admin, schema)
        await admin.close()


async def test_bn_streams_migration_roundtrip_hypertables_and_constraints():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    schema = "bn_stmig_" + uuid4().hex
    mig_sql = (SCRIPTS / "migrate_bn_streams.sql").read_text()
    rb_sql = (SCRIPTS / "rollback_bn_streams.sql").read_text()
    public_before = await _public_streams_snapshot(conn)
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)  # idempotent migrate

        for table in STREAM_TABLES:
            assert await _resolved_schema(conn, table) == schema

        # Verify hypertables: kline/mark/liquidations YES; bn_funding NO.
        hypertables = {
            r["hypertable_name"]
            for r in await conn.fetch(
                "SELECT hypertable_name FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema = $1",
                schema,
            )
        }
        assert hypertables == {"bn_kline_1m", "bn_mark_1m", "bn_liquidations"}

        # Verify 1-day chunk interval and 7-day retention policies on the 3 hypertables.
        intervals = {
            r["hypertable_name"]: r["time_interval"]
            for r in await conn.fetch(
                "SELECT hypertable_name, time_interval "
                "FROM timescaledb_information.dimensions "
                "WHERE hypertable_schema = $1",
                schema,
            )
        }
        for name in ("bn_kline_1m", "bn_mark_1m", "bn_liquidations"):
            assert intervals[name] == timedelta(days=1)

        retention_jobs = {
            r["hypertable_name"]
            for r in await conn.fetch(
                "SELECT hypertable_name FROM timescaledb_information.jobs "
                "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
                schema,
            )
        }
        assert retention_jobs == {"bn_kline_1m", "bn_mark_1m", "bn_liquidations"}

        # Verify (symbol, time DESC) indexes exist on all 4 data tables.
        indexes = {
            r["indexname"]
            for r in await conn.fetch(
                "SELECT indexname FROM pg_indexes WHERE schemaname = $1", schema
            )
        }
        for idx in (
            "idx_bn_kline_1m_symbol_time",
            "idx_bn_mark_1m_symbol_time",
            "idx_bn_liquidations_symbol_time",
            "idx_bn_funding_symbol_time",
        ):
            assert idx in indexes

        # CHECK constraints on bn_kline_1m:
        # 1) Unaligned time
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_kline_1m VALUES ($1, 'BTC-USDT-SWAP', "
                "100, 101, 99, 100, 1, 100, 1, 0.5, 50, 'ws', $2)",
                T0 + timedelta(seconds=1),
                RECEIPT,
            )
        # 2) Negative volume
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_kline_1m VALUES ($1, 'BTC-USDT-SWAP', "
                "100, 101, 99, 100, -1, 100, 1, 0, 0, 'ws', $2)",
                T0,
                RECEIPT,
            )
        # 3) Inverted OHLC (low > close)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_kline_1m VALUES ($1, 'BTC-USDT-SWAP', "
                "100, 101, 100.5, 100, 1, 100, 1, 0.5, 50, 'ws', $2)",
                T0,
                RECEIPT,
            )
        # 4) Taker > total volume
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_kline_1m VALUES ($1, 'BTC-USDT-SWAP', "
                "100, 101, 99, 100, 1, 100, 1, 1.5, 50, 'ws', $2)",
                T0,
                RECEIPT,
            )
        # 5) Negative trade_count
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_kline_1m VALUES ($1, 'BTC-USDT-SWAP', "
                "100, 101, 99, 100, 1, 100, -1, 0.5, 50, 'ws', $2)",
                T0,
                RECEIPT,
            )

        # CHECK constraints on bn_mark_1m: unaligned time & non-finite funding_rate_est
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_mark_1m VALUES "
                "($1, 'BTC-USDT-SWAP', 100, 100, 0.0001, $2, $1, $2)",
                T0 + timedelta(seconds=30),
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_mark_1m VALUES "
                "($1, 'BTC-USDT-SWAP', 100, 100, 'NaN'::numeric, $2, $1, $2)",
                T0,
                RECEIPT,
            )

        # CHECK constraints on bn_liquidations: invalid side
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_liquidations VALUES "
                "($1, 'BTC-USDT-SWAP', 'short', 1, 100, $2)",
                T0,
                RECEIPT,
            )

        # CHECK constraints on bn_funding: unaligned time & non-finite funding
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_funding VALUES "
                "($1, 'BTC-USDT-SWAP', -0.0001, NULL, 'Regular', $2)",
                T0 + timedelta(seconds=5),
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_funding VALUES "
                "($1, 'BTC-USDT-SWAP', '-Infinity'::numeric, NULL, 'Regular', $2)",
                T0,
                RECEIPT,
            )

        # Idempotent rollback drops all 5 tables.
        await conn.execute(rb_sql)
        await conn.execute(rb_sql)
        for table in STREAM_TABLES:
            assert (
                await conn.fetchval("SELECT to_regclass($1)", f"{schema}.{table}")
                is None
            )

        # Re-migrate succeeds cleanly.
        await conn.execute(mig_sql)
        for table in STREAM_TABLES:
            assert await _resolved_schema(conn, table) == schema

        await conn.execute("SET search_path TO public")
        assert await _public_streams_snapshot(conn) == public_before
    finally:
        await conn.execute("SET search_path TO public")
        await drop_test_schema(conn, schema)
        await conn.close()


async def test_postgres_writers_and_collector_state_dedup_and_precision():
    async with _isolated_stream_pool() as (pool, _schema):
        k_writer = BnKlineWriter(pool, batch_interval=0.01)
        m_writer = BnMarkWriter(pool, batch_interval=0.01)
        l_writer = BnLiquidationWriter(pool, batch_interval=0.01)
        f_writer = BnFundingWriter(pool, batch_interval=0.01)
        writers = [k_writer, m_writer, l_writer, f_writer]

        k1 = Kline1mRow(
            time=T0,
            symbol="1000PEPE-USDT-SWAP",
            open=Decimal("0.0123456789012345"),
            high=Decimal("0.0124000000000001"),
            low=Decimal("0.0123000000000000"),
            close=Decimal("0.0123801234567890"),
            volume=Decimal("1234567.89012345"),
            quote_volume=Decimal("15284.123456789"),
            trade_count=321,
            taker_buy_volume=Decimal("600000.12345678"),
            taker_buy_quote_volume=Decimal("7428.012345678"),
            source="ws",
            receipt_timestamp=RECEIPT,
        )
        k_zero = Kline1mRow(
            time=T0,
            symbol="BIANRENSHENG-USDT-SWAP",
            open=Decimal("1.5"),
            high=Decimal("1.5"),
            low=Decimal("1.5"),
            close=Decimal("1.5"),
            volume=Decimal("0"),
            quote_volume=Decimal("0"),
            trade_count=0,
            taker_buy_volume=Decimal("0"),
            taker_buy_quote_volume=Decimal("0"),
            source="rest",
            receipt_timestamp=RECEIPT,
        )
        m1 = Mark1mRow(
            time=T0,
            symbol="1000PEPE-USDT-SWAP",
            mark_price=Decimal("0.01234567"),
            index_price=None,
            funding_rate_est=Decimal("-0.00012345"),
            next_funding_time=T0 + timedelta(hours=3),
            event_time=T0 + timedelta(seconds=59, milliseconds=500),
            receipt_timestamp=RECEIPT,
        )
        l1 = LiquidationRow(
            time=T0 + timedelta(seconds=12, milliseconds=345),
            symbol="BTC-USDT-SWAP",
            side="sell",
            quantity=Decimal("1.23456789"),
            price=Decimal("95123.456789"),
            receipt_timestamp=RECEIPT,
        )
        # Same (time, symbol) with BOTH Regular and Special rate_type,
        # negative & zero funding_rate, and NULL mark_price.
        f_reg = FundingRow(
            time=T0,
            symbol="BTC-USDT-SWAP",
            funding_rate=Decimal("-0.00025000"),
            mark_price=None,
            rate_type="Regular",
            receipt_timestamp=RECEIPT,
        )
        f_spec = FundingRow(
            time=T0,
            symbol="BTC-USDT-SWAP",
            funding_rate=Decimal("0.00000000"),
            mark_price=Decimal("95000.123456"),
            rate_type="Special",
            receipt_timestamp=RECEIPT,
        )

        # Round 1: initial inserts via TaskGroup + shared=True + finish_writers.
        async with asyncio.TaskGroup() as tg:
            for w in writers:
                w.start_writer(tg, name=f"int-{w.table}", owner="test", shared=True)
            await k_writer.write(k1)
            await k_writer.write(k_zero)
            await m_writer.write(m1)
            await l_writer.write(l1)
            await f_writer.write(f_reg)
            await f_writer.write(f_spec)
            await finish_writers(writers, deadline=5.0)

        assert k_writer.stats.written == 2
        assert k_writer.stats.conflicts == 0
        assert k_writer.stats.dropped_failed == 0
        assert m_writer.stats.written == 1
        assert l_writer.stats.written == 1
        assert f_writer.stats.written == 2

        # Shared pool still usable after finish_writers (close() did NOT close pool).
        async with pool.acquire() as conn:
            db_k = await conn.fetchrow(
                "SELECT * FROM bn_kline_1m WHERE time = $1 AND symbol = $2",
                T0,
                "1000PEPE-USDT-SWAP",
            )
            assert db_k["open"] == Decimal("0.0123456789012345")
            assert db_k["quote_volume"] == Decimal("15284.123456789")
            assert db_k["taker_buy_quote_volume"] == Decimal("7428.012345678")

            db_m = await conn.fetchrow(
                "SELECT * FROM bn_mark_1m WHERE time = $1 AND symbol = $2",
                T0,
                "1000PEPE-USDT-SWAP",
            )
            assert db_m["mark_price"] == Decimal("0.01234567")
            assert db_m["index_price"] is None
            assert db_m["funding_rate_est"] == Decimal("-0.00012345")

            db_l = await conn.fetchrow(
                "SELECT * FROM bn_liquidations WHERE symbol = $1", "BTC-USDT-SWAP"
            )
            assert db_l["side"] == "sell"
            assert db_l["quantity"] == Decimal("1.23456789")
            assert db_l["price"] == Decimal("95123.456789")

            db_f = await conn.fetch(
                "SELECT funding_rate, mark_price, rate_type FROM bn_funding "
                "WHERE time = $1 AND symbol = $2 ORDER BY rate_type",
                T0,
                "BTC-USDT-SWAP",
            )
            assert len(db_f) == 2
            assert db_f[0]["rate_type"] == "Regular"
            assert db_f[0]["funding_rate"] == Decimal("-0.00025000")
            assert db_f[0]["mark_price"] is None
            assert db_f[1]["rate_type"] == "Special"
            assert db_f[1]["funding_rate"] == Decimal("0.00000000")
            assert db_f[1]["mark_price"] == Decimal("95000.123456")

        # Round 2: mix of ON CONFLICT DO NOTHING duplicates + 1 new row.
        k_writer2 = BnKlineWriter(pool, batch_interval=0.01)
        m_writer2 = BnMarkWriter(pool, batch_interval=0.01)
        l_writer2 = BnLiquidationWriter(pool, batch_interval=0.01)
        f_writer2 = BnFundingWriter(pool, batch_interval=0.01)
        writers2 = [k_writer2, m_writer2, l_writer2, f_writer2]

        k_new = Kline1mRow(**{**k1.__dict__, "time": T1, "source": "rest"})
        k1_conflict = Kline1mRow(**{**k1.__dict__, "close": Decimal("0.01239999")})
        l2 = LiquidationRow(
            time=T1 + timedelta(seconds=5),
            symbol="1000PEPE-USDT-SWAP",
            side="buy",
            quantity=Decimal("500"),
            price=Decimal("0.0124"),
            receipt_timestamp=RECEIPT + timedelta(minutes=1),
        )

        async with asyncio.TaskGroup() as tg:
            for w in writers2:
                w.start_writer(tg, name=f"int2-{w.table}", owner="test", shared=True)
            await k_writer2.write(k1_conflict)
            await k_writer2.write(k_new)
            await m_writer2.write(m1)
            await l_writer2.write(l1)
            await l_writer2.write(l2)
            await f_writer2.write(f_reg)
            await f_writer2.write(f_spec)
            await finish_writers(writers2, deadline=5.0)

        assert k_writer2.stats.written == 1
        assert k_writer2.stats.conflicts == 1
        assert k_writer2.last_minute == T1
        assert m_writer2.stats.written == 0
        assert m_writer2.stats.conflicts == 1
        assert l_writer2.stats.written == 1
        assert l_writer2.stats.conflicts == 1
        assert f_writer2.stats.written == 0
        assert f_writer2.stats.conflicts == 2

        # Original k1 close was NOT overwritten by conflict duplicate.
        async with pool.acquire() as conn:
            orig_close = await conn.fetchval(
                "SELECT close FROM bn_kline_1m WHERE time = $1 AND symbol = $2",
                T0,
                "1000PEPE-USDT-SWAP",
            )
            assert orig_close == Decimal("0.0123801234567890")

        # bn_collector_state insert & upsert round-trip.
        assert await load_collector_state(pool, "funding_last_time") is None
        await save_collector_state(
            pool, "funding_last_time", {"last_funding_ms": 1700000000000}, T0
        )
        assert await load_collector_state(pool, "funding_last_time") == {
            "last_funding_ms": 1700000000000
        }
        await save_collector_state(
            pool, "funding_last_time", {"last_funding_ms": 1700028800000}, T1
        )
        assert await load_collector_state(pool, "funding_last_time") == {
            "last_funding_ms": 1700028800000
        }

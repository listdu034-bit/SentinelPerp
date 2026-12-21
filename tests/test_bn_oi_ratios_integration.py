"""DB integration tests for Step S3 Binance OI and 5m ratio tables."""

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
    BnOpenInterestWriter,
    BnRatio5mWriter,
    OpenInterestRow,
    Ratio5mRow,
)
from backend.binance.oi_ratios import Ratio5mCollector
from backend.binance.rest import BinanceRestClient
from tests.bn_http_fake import FakeHttpSession, json_response

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
RECEIPT = T0 + timedelta(seconds=25)


@asynccontextmanager
async def _isolated_pool():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "bn_oi_" + uuid4().hex
    pool = None
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(f"SET search_path TO {schema}")
        await admin.execute((SCRIPTS / "migrate_bn_oi_ratios.sql").read_text())
        pool = await asyncpg.create_pool(
            dsn, min_size=1, max_size=3, server_settings={"search_path": schema}
        )
        yield pool, schema
    finally:
        if pool is not None:
            await pool.close()
        await admin.execute("SET search_path TO public")
        await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await admin.close()


async def test_bn_oi_ratios_migration_roundtrip_and_checks():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    schema = "bn_oi_mig_" + uuid4().hex
    mig = (SCRIPTS / "migrate_bn_oi_ratios.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_oi_ratios.sql").read_text()
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent

        # CHECK rejects unaligned OI minute and negative OI
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_open_interest VALUES ($1,$2,$3,$4,$5)",
                T0 + timedelta(seconds=1),
                "BTC-USDT-SWAP",
                Decimal("10"),
                T0,
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_open_interest VALUES ($1,$2,$3,$4,$5)",
                T0,
                "BTC-USDT-SWAP",
                Decimal("-1"),
                T0,
                RECEIPT,
            )

        # CHECK rejects non-5m aligned ratio, bad metric, ratio <= 0, share > 1
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_ratios_5m VALUES ($1,$2,$3,$4,$5,$6,$7)",
                T0 + timedelta(minutes=1),
                "BTC-USDT-SWAP",
                "global_account",
                Decimal("1.5"),
                Decimal("0.6"),
                Decimal("0.4"),
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_ratios_5m VALUES ($1,$2,$3,$4,$5,$6,$7)",
                T0,
                "BTC-USDT-SWAP",
                "global_account",
                Decimal("0"),
                Decimal("0.6"),
                Decimal("0.4"),
                RECEIPT,
            )

        await conn.execute(rb)
        await conn.execute(rb)  # idempotent rollback
        assert (
            await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_open_interest")
            is None
        )
        assert (
            await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_ratios_5m")
            is None
        )
        await conn.execute(mig)
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_bn_oi_ratios_writers_conflicts_and_lateral_probe():
    async with _isolated_pool() as (pool, _):
        oi_w = BnOpenInterestWriter(pool, batch_interval=0.01)
        r_w = BnRatio5mWriter(pool, batch_interval=0.01)
        async with asyncio.TaskGroup() as tg:
            oi_w.start_writer(tg, name="test-oi", owner="t", shared=True)
            r_w.start_writer(tg, name="test-ratios", owner="t", shared=True)

            await oi_w.write(
                OpenInterestRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    open_interest=Decimal("100.123456"),
                    event_time=T0 - timedelta(seconds=10),
                    receipt_timestamp=RECEIPT,
                )
            )
            # Duplicate PK -> ignored (first write wins)
            await oi_w.write(
                OpenInterestRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    open_interest=Decimal("999.999"),
                    event_time=T0,
                    receipt_timestamp=RECEIPT,
                )
            )
            await r_w.write(
                Ratio5mRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    metric="global_account",
                    ratio=Decimal("1.8105"),
                    long_share=Decimal("0.6442"),
                    short_share=Decimal("0.3558"),
                    receipt_timestamp=RECEIPT,
                )
            )
            await r_w.write(
                Ratio5mRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    metric="global_account",
                    ratio=Decimal("9.9999"),
                    long_share=Decimal("0.9"),
                    short_share=Decimal("0.1"),
                    receipt_timestamp=RECEIPT,
                )
            )
            await finish_writers([oi_w, r_w], deadline=5.0)

        assert oi_w.stats.written == 1
        assert oi_w.stats.conflicts == 1
        assert r_w.stats.written == 1
        assert r_w.stats.conflicts == 1

        async with pool.acquire() as conn:
            oi_row = await conn.fetchrow("SELECT * FROM bn_open_interest")
            r_row = await conn.fetchrow("SELECT * FROM bn_ratios_5m")
        assert oi_row["open_interest"] == Decimal("100.123456")
        assert r_row["ratio"] == Decimal("1.8105")

        # LATERAL probe via Ratio5mCollector._load_latest works against real DB
        client = BinanceRestClient(
            "https://fapi.binance.com",
            session=FakeHttpSession(lambda m, u, kw: json_response(200, [])),
        )
        try:
            rc = Ratio5mCollector(pool, client, r_w, lambda: [])
            await rc._load_latest(
                ["BTC-USDT-SWAP", "ETH-USDT-SWAP"], since=T0 - timedelta(hours=1)
            )
            assert rc._db_latest == {("BTC-USDT-SWAP", "global_account"): T0}
        finally:
            await client.close()

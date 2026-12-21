"""DB integration tests for Step S4 Binance 1m order book table."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from cryptofeed.backends.backend import finish_writers

from backend.binance.ingest import BnBookWriter, parse_book_snapshot

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
T0_MS = int(T0.timestamp() * 1000)
RECEIPT = T0 + timedelta(seconds=51)


@asynccontextmanager
async def _isolated_pool():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "bn_bk_" + uuid4().hex
    pool = None
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(f"SET search_path TO {schema}")
        await admin.execute((SCRIPTS / "migrate_bn_book.sql").read_text())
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


async def test_bn_book_migration_roundtrip_and_checks():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    schema = "bn_bk_mig_" + uuid4().hex
    mig = (SCRIPTS / "migrate_bn_book.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_book.sql").read_text()
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent

        # CHECK rejects look-ahead event_time >= time + 1 minute
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_book_1m ("
                "time, symbol, event_time, receipt_timestamp, mid, "
                "bid_exhausted, ask_exhausted, depth_source, requested_levels, "
                "bids, asks"
                ") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb)",
                T0,
                "BTC-USDT-SWAP",
                T0 + timedelta(minutes=1),
                RECEIPT,
                Decimal("100"),
                False,
                False,
                "rest_depth",
                50,
                "[]",
                "[]",
            )

        await conn.execute(rb)
        await conn.execute(rb)  # idempotent rollback
        assert (
            await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_book_1m")
            is None
        )
        await conn.execute(mig)
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_bn_book_writer_roundtrip_and_conflict():
    raw1 = {
        "E": T0_MS + 50_000,
        "T": T0_MS + 35_000,
        "bids": [
            [str(Decimal("100") - Decimal("0.05") * (i + 1)), "2"] for i in range(15)
        ],
        "asks": [
            [str(Decimal("100") + Decimal("0.05") * (i + 1)), "3"] for i in range(15)
        ],
    }
    raw2 = {
        "E": T0_MS + 52_000,
        "bids": [["99.0", "1"]],
        "asks": [["101.0", "1"]],
    }
    row1, _ = parse_book_snapshot(raw1, "BTC-USDT-SWAP", T0, 50, RECEIPT)
    row2, _ = parse_book_snapshot(raw2, "BTC-USDT-SWAP", T0, 50, RECEIPT)
    assert row1 is not None and row2 is not None

    async with _isolated_pool() as (pool, _):
        w = BnBookWriter(pool, batch_interval=0.01)
        async with asyncio.TaskGroup() as tg:
            w.start_writer(tg, name="test-book", owner="t", shared=True)
            await w.write(row1)
            await w.write(row2)  # duplicate PK -> ignored (first write wins)
            await finish_writers([w], deadline=5.0)

        assert w.stats.written == 1
        assert w.stats.conflicts == 1
        async with pool.acquire() as conn:
            stored = await conn.fetchrow("SELECT * FROM bn_book_1m")
        assert stored["mid"] == row1.mid
        assert stored["bid_qty_px_10bps"] == row1.bid_qty_px_10bps
        assert stored["ask_qty_px_10bps"] == row1.ask_qty_px_10bps
        assert stored["bid_exhausted"] is True
        assert stored["depth_source"] == "rest_depth"
        assert stored["requested_levels"] == 50
        bids = (
            json.loads(stored["bids"])
            if isinstance(stored["bids"], str)
            else stored["bids"]
        )
        assert len(bids) == 10
        assert bids[0] == ["99.95", "2"]

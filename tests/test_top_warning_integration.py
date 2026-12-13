"""Exercise the migration, retry writes and API queries on disposable CI Postgres."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities import top_warning_job as job
from backend.opportunities.top_warning import DAY, Candle

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
BAR = datetime(2026, 12, 11, 16, tzinfo=timezone.utc)
NOW = BAR + DAY + timedelta(minutes=15)
SOL, WOO = "SOL-USDT-SWAP", "WOO-USDT-SWAP"


async def test_migration_retry_upsert_and_read(monkeypatch):
    schema = "top_warning_" + uuid4().hex
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}"')
        migration = (
            Path(__file__).parents[1] / "scripts/migrate_top_warning.sql"
        ).read_text()
        await db.execute(migration)
        await db.execute(migration)
        await db.execute("""
            CREATE TABLE market_features_1m (
                time TIMESTAMPTZ, symbol TEXT, price_close DOUBLE PRECISION,
                PRIMARY KEY (symbol, time)
            )
        """)
        calls = []
        available = False

        class Session:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        class OKX:
            def __init__(self, session, url):
                pass

            async def candles(self, symbol, backfill, now):
                calls.append(backfill)
                return {
                    BAR - i * DAY: Candle(2 if i in (0, 3) else 1, 1) for i in range(99)
                }

            async def ratios(self, symbol, metric, start, end):
                if not available:
                    return {}
                retail = metric == job.METRICS[0]
                values = {BAR - i * DAY: (0.5 if retail else 1) for i in range(14)}
                for stamp in (BAR, BAR - 3 * DAY):
                    values[stamp] = (1 if symbol == SOL else 0.95) if retail else 0.6
                return values

        async def catalog():
            return {SOL: BAR - 200 * DAY, WOO: BAR - 200 * DAY}

        monkeypatch.setattr(job, "ClientSession", Session)
        monkeypatch.setattr(job, "PublicOKX", OKX)
        await job.run_daily(db, catalog, "https://invalid.test", now=NOW)
        assert await db.fetchval("SELECT count(*) FROM top_warning_days") == 4
        assert await db.fetchval("SELECT status FROM top_warning_runs") == "partial"
        available = True
        retry = NOW + timedelta(minutes=30)
        await job.run_daily(db, catalog, "https://invalid.test", now=retry)
        await job.run_daily(
            db, catalog, "https://invalid.test", now=NOW + timedelta(minutes=75)
        )
        assert calls == [True] * 4
        assert await db.fetchval("SELECT count(*) FROM top_warning_days") == 4
        assert await db.fetchval("SELECT count(*) FROM top_warning_runs") == 2
        rows = await db.fetch(
            "SELECT symbol, red, first FROM top_warning_days WHERE bar_open=$1 "
            "ORDER BY symbol",
            BAR,
        )
        assert [tuple(row) for row in rows] == [(SOL, True, False), (WOO, False, False)]
    finally:
        await db.execute("ROLLBACK")
        await db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await db.close()

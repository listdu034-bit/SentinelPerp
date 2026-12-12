"""Exercise the migration, retry writes and API queries on disposable CI Postgres."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities import top_warning_job as job
from backend.opportunities.top_warning import DAY, Candle
from backend.opportunities.top_warning_read import read_top_warnings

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
        assert (await read_top_warnings(db, NOW)).run.status == "partial"
        available = True
        retry = NOW + timedelta(minutes=30)
        await job.run_daily(db, catalog, "https://invalid.test", now=retry)
        await job.run_daily(
            db, catalog, "https://invalid.test", now=NOW + timedelta(minutes=75)
        )
        assert calls == [True] * 4
        assert await db.fetchval("SELECT count(*) FROM top_warning_days") == 4
        assert await db.fetchval("SELECT count(*) FROM top_warning_runs") == 2
        await db.executemany(
            "INSERT INTO market_features_1m VALUES ($1,$2,$3)",
            [
                (BAR - DAY - timedelta(minutes=1), SOL, 1.5),
                (BAR - DAY, SOL, 99),
                (retry - 2 * DAY, SOL, 1.75),
                (BAR + DAY - timedelta(minutes=1), SOL, 2.5),
                (retry, SOL, 99),
                (BAR + 5 * DAY, SOL, 3),
            ],
        )
        payload = await read_top_warnings(db, retry)
        assert payload.run.status == "ok"
        assert payload.run.next_at == NOW + DAY
        assert payload.bar_close == BAR + DAY
        assert [(row.symbol, row.first, row.since) for row in payload.lit] == [
            (SOL, False, 0.25)
        ]
        assert payload.lit[0].date == "2026-12-13"
        assert [(row.symbol, row.retail.met, row.top.met) for row in payload.watch] == [
            (WOO, False, True)
        ]
        [history] = payload.history
        assert (history.change_1d, history.change_3d, history.change_7d) == (
            -0.25,
            0.25,
            None,
        )
        await db.execute(
            "DELETE FROM market_features_1m WHERE symbol=$1 AND time=$2",
            SOL,
            BAR + DAY - timedelta(minutes=1),
        )
        assert (await read_top_warnings(db, retry)).lit[0].since == -0.125
        await db.execute(
            "DELETE FROM market_features_1m WHERE symbol=$1 AND time=$2",
            SOL,
            retry - 2 * DAY,
        )
        assert (await read_top_warnings(db, retry)).lit[0].since is None
        assert (await read_top_warnings(db, retry + DAY)).run.status == "stale"
    finally:
        await db.execute("ROLLBACK")
        await db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await db.close()

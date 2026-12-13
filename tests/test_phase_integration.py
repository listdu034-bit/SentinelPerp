"""Run the daily phase writer and read APIs against disposable CI Postgres."""

import os
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.routes import opportunity_model
from backend.opportunities import phase_job
from backend.opportunities.phase import Candle
from backend.opportunities.top_warning import DAY
from tests.test_desk import MemoryCache
from tests.test_phase import START, SYMBOL, at

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
BAR, NOW = at(99), at(100)
YOUNG = "YOUNG-USDT-SWAP"


async def test_phase_migration_job_and_http(monkeypatch):
    schema = "phase_" + uuid4().hex
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}"')
        migration = (
            Path(__file__).parents[1] / "scripts/migrate_phase.sql"
        ).read_text()
        await db.execute(migration)
        await db.execute(migration)
        await db.execute("CREATE TABLE candles(symbol TEXT, exchange TEXT)")
        await db.execute("INSERT INTO candles VALUES ($1, 'OKX')", YOUNG)
        await db.execute(
            """INSERT INTO phase_days (symbol, bar_open, status, fetched_at)
               VALUES ($1,$2,'insufficient',$3)""",
            SYMBOL,
            BAR - 401 * DAY,
            NOW,
        )
        calls = []
        available = False

        class OKX:
            def __init__(self, session, url):
                pass

            async def daily_candles(self, symbol, now):
                calls.append(symbol)
                return {
                    at(i): Candle(2 if i == 99 else 1, 2, 1, 10) for i in range(100)
                }

            async def daily_metric(self, symbol, metric, start, end, now):
                if not available and metric == phase_job.RUBIK[0]:
                    raise ValueError("missing metric")
                return {at(i): 100 for i in range(100)}

            async def daily_funding(self, symbol, now):
                return {at(i): 0 for i in range(85 if available else 0, 100)}

        async def catalog():
            return {SYMBOL: START - 200 * DAY, YOUNG: NOW}

        monkeypatch.setattr(phase_job, "PhaseOKX", OKX)
        await phase_job.run_daily(db, catalog, "https://invalid.test", now=NOW)
        assert await db.fetchval("SELECT count(*) FROM phase_days") == 30
        assert await db.fetchval("SELECT status FROM phase_runs") == "partial"
        assert await db.fetchval("SELECT count(phase) FROM phase_days") == 0
        available = True
        await phase_job.run_daily(db, catalog, "https://invalid.test", now=NOW)
        await phase_job.run_daily(db, catalog, "https://invalid.test", now=NOW)
        assert calls == [SYMBOL, SYMBOL]
        assert await db.fetchval("SELECT count(*) FROM phase_days") == 30
        assert await db.fetchval("SELECT count(*) FROM phase_runs") == 2

        app = FastAPI()
        app.include_router(
            opportunity_model.router,
            prefix="/api",
            dependencies=[Depends(current_user)],
        )
        cache = MemoryCache()
        app.dependency_overrides[get_db] = lambda: db
        app.dependency_overrides[get_redis] = lambda: cache
        path = "/api/opportunity-model/phases"
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            assert (await c.get(path)).status_code == 401
            assert (await c.get(f"{path}/{SYMBOL}")).status_code == 401
            app.dependency_overrides[current_user] = lambda: {"username": "operator"}
            response = await c.get(path)
            assert response.status_code == 200
            latest = response.json()
            assert latest["counts"]["launch"] == 1
            assert latest["run"]["status"] == "ok"
            [row] = latest["rows"]
            assert row["phase"] == "launch" and row["doubled"] is True
            history = await c.get(f"{path}/{SYMBOL}")
            assert history.status_code == 200
            assert len(history.json()["rows"]) == 30
            assert history.json()["rows"][0] == row
            assert history.json()["rows"][-1]["fund_14d"] == 0
            assert (await c.get(f"{path}/{YOUNG}")).json() == {
                "symbol": YOUNG,
                "rows": [],
            }
            assert (await c.get(f"{path}/UNKNOWN-USDT-SWAP")).status_code == 404
            assert list(cache.ttls.values()) == [600, 600, 600]
    finally:
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()

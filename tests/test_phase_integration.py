"""Run the daily phase writer and read APIs against disposable CI Postgres."""

import os
from datetime import datetime, timedelta, timezone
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
from backend.opportunities.phase_cycles import rebuild_cycles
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
        cycles_migration = (
            Path(__file__).parents[1] / "scripts/migrate_phase_cycles.sql"
        ).read_text()
        await db.execute(
            """INSERT INTO phase_days
               (symbol, bar_open, fetched_at, status, phase, range30, vshrink, oi30)
               VALUES ('LEGACY-READY', $1, $2, 'ready', 'quiet', .38, .4, -.22),
                      ('LEGACY-GAP', $1, $2, 'insufficient', NULL, .38, .4, NULL)
            """,
            BAR,
            NOW,
        )
        await db.execute(cycles_migration)
        await db.execute(cycles_migration)
        normalized = await db.fetch(
            "SELECT status, phase, range30, vshrink, oi30 "
            "FROM phase_days ORDER BY symbol"
        )
        assert [tuple(row) for row in normalized] == [
            ("insufficient", None, None, None, None),
            ("ready", "range", None, None, None),
        ]
        await db.execute("DELETE FROM phase_days WHERE symbol LIKE 'LEGACY-%'")
        live_migration = (
            Path(__file__).parents[1] / "scripts/migrate_phase_live.sql"
        ).read_text()
        await db.execute(live_migration)
        await db.execute(live_migration)
        await db.execute("CREATE TABLE candles(symbol TEXT, exchange TEXT)")
        await db.execute(
            "CREATE TABLE market_features_1m (time timestamptz, symbol text, "
            "price_close double precision, is_final boolean)"
        )
        now = datetime.now(timezone.utc)
        await db.execute(
            """INSERT INTO market_features_1m VALUES
               ($1::timestamptz - interval '6 minutes', $2, 2, true),
               ($1::timestamptz - interval '3 minutes', $2, 1.3, false),
               ($1::timestamptz - interval '2 minutes', $2, 1.05, false),
               ($1, $2, NULL, false),
               ($1::timestamptz + interval '1 hour', $2, 4, false)""",
            now,
            SYMBOL,
        )
        await db.execute("INSERT INTO candles VALUES ($1, 'OKX')", YOUNG)
        await db.execute(
            """INSERT INTO phase_days (symbol, bar_open, status, fetched_at)
               VALUES ($1,$2,'insufficient',$3)""",
            SYMBOL,
            BAR - 60 * DAY,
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
        assert await db.fetchval("SELECT count(phase) FROM phase_days") == 29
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
        cycles_path = "/api/opportunity-model/cycles"
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            assert (await c.get(path)).status_code == 401
            assert (await c.get(cycles_path)).status_code == 401
            assert (await c.get(f"{path}/{SYMBOL}")).status_code == 401
            app.dependency_overrides[current_user] = lambda: {"username": "operator"}
            response = await c.get(path)
            assert response.status_code == 200
            latest = response.json()
            assert latest["counts"]["ended"] == 1
            assert latest["confirmed_counts"]["launch"] == 1
            assert latest["run"]["status"] == "ok"
            [row] = latest["rows"]
            assert row["phase"] == "launch" and row["doubled"] is True
            assert row["base_next"] == pytest.approx(31 / 30)
            assert row["above"] is True
            assert row["live"] == {
                "phase": "ended",
                "price": 1.05,
                "drawdown": pytest.approx(-0.475),
                "x": 1.05,
                "changed": True,
                "at": (now - timedelta(minutes=2)).isoformat().replace("+00:00", "Z"),
            }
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
            assert list(cache.ttls.values()) == [60, 60, 60]
            for invalid in (29, 61):
                assert (
                    await c.get(f"{path}/{SYMBOL}", params={"days": invalid})
                ).status_code == 422
            for valid in (30, 60):
                response = await c.get(f"{path}/{SYMBOL}", params={"days": valid})
                assert response.status_code == 200
                assert response.json() == history.json()
            for _ in range(2):
                await rebuild_cycles(db, [SYMBOL])
                assert await db.fetchval("SELECT count(*) FROM phase_cycles") == 1
            payload = (await c.get(cycles_path)).json()
            [cycle] = payload["rows"]
            assert (cycle["status"], cycle["doubled"], cycle["peak_x"]) == (
                "open",
                True,
                2,
            )
            assert cycle["l_ls"] == 100
            assert cycle["live"] == row["live"]
            assert all(not field.startswith("dz_") for field in cycle)
            assert payload["summary"] == {
                "count": 1,
                "doubled": 1,
                "open": 1,
                "median_days_to_peak": 0.0,
                "median_peak_x": 2.0,
                "history_from": at(70).isoformat().replace("+00:00", "Z"),
            }
            for params in ({"status": "closed"}, {"doubled": "false"}):
                filtered = (await c.get(cycles_path, params=params)).json()
                assert filtered["rows"] == [] and filtered["summary"]["count"] == 0
            assert (await c.get(cycles_path, params={"limit": 1001})).status_code == 422
            assert (
                await c.get(cycles_path, params={"status": "open", "doubled": "true"})
            ).json() == payload
            assert set(cache.ttls.values()) == {60}

            await db.execute("DELETE FROM market_features_1m WHERE NOT is_final")
            cache.values.clear()
            stale = (await c.get(path)).json()
            assert stale["counts"]["unknown"] == 1
            assert stale["rows"][0]["live"] == {
                "phase": "unknown",
                "price": None,
                "drawdown": None,
                "x": None,
                "changed": False,
                "at": None,
            }
    finally:
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


async def test_daily_preserves_long_cycle_after_launch_expires(monkeypatch):
    schema = "phase_" + uuid4().hex
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    daily_bar = at(160)
    start_requests = []
    closes = [1] * 70 + [1.4 + i / 50 for i in range(91)]

    class OKX:
        def __init__(self, session=None, url=None):
            pass

        async def daily_candles(self, symbol, now, *, start=None):
            assert await db.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                "AND pid=pg_backend_pid() AND objid=$1 AND granted)",
                phase_job.LOCK,
            )
            start_requests.append(start)
            return {
                at(i): Candle(close, close, close, 1)
                for i, close in enumerate(closes)
                if (start is None or at(i) >= start) and at(i) + DAY <= now
            }

        async def daily_metric(self, symbol, metric, start, end, now):
            return {at(i): 1 for i in range(len(closes)) if start <= at(i) <= end}

        async def daily_funding(self, symbol, now):
            return {daily_bar: 0}

    async def catalog():
        return {SYMBOL: at(-200), "BTC-USDT-SWAP": at(-500), YOUNG: daily_bar}

    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}"')
        for migration in (
            "migrate_phase.sql",
            "migrate_phase_cycles.sql",
            "migrate_phase_live.sql",
        ):
            await db.execute(
                (Path(__file__).parents[1] / "scripts" / migration).read_text()
            )
        # Simulate the stored anchor at day -30. The launch has already expired.
        await db.executemany(
            """INSERT INTO phase_days
               (bar_open, symbol, status, phase, launch_bar, day_in_cycle, fetched_at)
               VALUES ($1, $2, 'ready', 'rally', $3, $4, $5)""",
            [(at(i), SYMBOL, at(70), i - 69, at(i + 1)) for i in range(100, 131)],
        )

        monkeypatch.setattr(phase_job, "PhaseOKX", OKX)
        await phase_job.run_daily(db, catalog, "https://invalid.test", now=at(161))
        assert start_requests[-1] == at(10)
        row = await db.fetchrow(
            "SELECT launch_bar, day_in_cycle FROM phase_days WHERE bar_open=$1",
            daily_bar,
        )
        assert tuple(row) == (at(70), 91)
        assert await db.fetchval("SELECT min(bar_open) FROM phase_days") == at(101)
        assert await db.fetchval("SELECT count(*) FROM phase_days") == 60
        assert await db.fetchval("SELECT count(*) FROM phase_cycles") == 0
        assert await db.fetchval("SELECT status FROM phase_runs") == "ok"
    finally:
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


async def test_full_cycle_rebuild_batches_symbols():
    schema = "phase_" + uuid4().hex
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    symbols = [f"TEST{i:02}-USDT-SWAP" for i in range(41)]
    select_cycles = "SELECT * FROM phase_cycles ORDER BY symbol, launch_bar"

    class RecordingConnection:
        selects = []
        deletes = []

        def transaction(self):
            return db.transaction()

        async def fetch(self, sql, *args):
            if "SELECT * FROM phase_days" in sql:
                self.selects.append(tuple(args[0]))
            return await db.fetch(sql, *args)

        async def execute(self, sql, *args):
            if "DELETE FROM phase_cycles" in sql:
                self.deletes.append(tuple(args[0]))
            return await db.execute(sql, *args)

        async def executemany(self, sql, rows):
            await db.executemany(sql, rows)

    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}"')
        scripts = Path(__file__).parents[1] / "scripts"
        for migration in (
            "migrate_phase.sql",
            "migrate_phase_cycles.sql",
            "migrate_phase_live.sql",
        ):
            await db.execute((scripts / migration).read_text())
        await db.execute(
            """INSERT INTO phase_days (symbol, bar_open, fetched_at, status, phase,
                launch_bar, peak_bar, close, base, peak_close, drawdown, doubled,
                day_in_cycle)
               SELECT symbol, $2, $2, 'ready', 'launch', $2, $2, 2, 1, 2, 0, true, 1
               FROM unnest($1::text[]) AS symbol""",
            symbols,
            START,
        )
        for symbol in symbols:
            await rebuild_cycles(db, [symbol])
        expected = await db.fetch(select_cycles)
        assert len(expected) == len(symbols)
        wrapped = RecordingConnection()
        await rebuild_cycles(wrapped)
        expected_batches = [tuple(symbols[:20]), tuple(symbols[20:40]), (symbols[40],)]
        assert wrapped.selects == wrapped.deletes == expected_batches
        assert await db.fetch(select_cycles) == expected
        await db.execute("DELETE FROM phase_days WHERE symbol=$1", symbols[0])
        await rebuild_cycles(db)
        assert await db.fetch(select_cycles) == expected[1:]
    finally:
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()

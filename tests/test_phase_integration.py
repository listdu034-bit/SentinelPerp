"""Run the legacy daily phase writer against disposable CI Postgres."""

import os
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities import phase_job
from backend.opportunities.phase import Candle
from backend.opportunities.phase_cycles import rebuild_cycles
from backend.opportunities.top_warning import DAY
from tests.test_phase import START, SYMBOL, at

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
BAR, NOW = at(99), at(100)
YOUNG = "YOUNG-USDT-SWAP"


async def test_daily_phase_migration_and_retry(monkeypatch):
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

        assert (
            await db.fetchval("SELECT status FROM phase_runs ORDER BY id DESC LIMIT 1")
            == "ok"
        )
        assert await db.fetchval("SELECT count(*) FROM phase_cycles") == 1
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

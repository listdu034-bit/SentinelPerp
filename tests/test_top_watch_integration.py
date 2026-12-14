"""Exercise the minute job, query plans and outcome ordering on CI Postgres."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities import top_watch as watch
from backend.opportunities.top_watch_read import read_top_watch

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
AT = datetime(2026, 12, 9, 12, 15, tzinfo=timezone.utc)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


async def tick(db, now):
    async with db.transaction():
        assert await db.fetchval("SELECT pg_try_advisory_xact_lock($1)", watch.LOCK)
        await watch.run(db, now)


async def test_289_symbol_top_watch_and_outcomes():
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "top_watch_" + uuid4().hex
    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}", public')
        await db.execute((SCRIPTS / "migrate_top_watch.sql").read_text())
        await db.execute("""
            CREATE TABLE market_features_1m
                (LIKE public.market_features_1m INCLUDING ALL);
            SELECT create_hypertable('market_features_1m', 'time');
            CREATE TABLE feature_hourly (LIKE public.feature_hourly INCLUDING ALL);
        """)
        await db.execute(
            """
            INSERT INTO feature_hourly (
                hour, symbol, low, volume_usd, long_liq_usd, short_liq_usd,
                minutes, final_minutes, trade_minutes, oi_minutes,
                funding_minutes, basis_minutes, obi_minutes
            )
            SELECT date_trunc('hour', $1::timestamptz) - h * interval '1 hour',
                'PAPER' || n, 112, CASE WHEN n = 289 AND h > 119 THEN NULL ELSE 60 END,
                0, 0, 60, 60, 60, 60, 60, 60, 60
            FROM generate_series(1,289) n CROSS JOIN generate_series(1,168) h
            """,
            AT,
        )
        await db.execute(
            """
            INSERT INTO market_features_1m (
                time, symbol, price_close, price_low, price_high, volume_usd,
                short_liq_usd, long_liq_usd, buy_volume_usd, sell_volume_usd,
                obi_10bps, coverage, quality, age_seconds, source_flags
            )
            SELECT $1::timestamptz - m * interval '1 minute', 'PAPER' || n,
                125, CASE WHEN m = 95 THEN 100 ELSE 120 END, 132,
                CASE WHEN m <> 1 THEN 32 END, CASE WHEN m = 10 THEN 300 END,
                NULL, 2, 1, 0.1, 1, 1, 0, 0
            FROM generate_series(1,289) n CROSS JOIN generate_series(0,95) m
            WHERE (m <= 64 AND m NOT IN (20,50)) OR m = 95
            """,
            AT,
        )
        await db.execute("ANALYZE market_features_1m; ANALYZE feature_hourly")
        now = AT + timedelta(seconds=50)
        started = perf_counter()
        await tick(db, now)
        seconds = perf_counter() - started

        plans = {}
        for name, query, args in zip(
            ("minutes", "hourly"),
            (watch.MINUTES_SQL, watch.HOURLY_SQL),
            watch.query_bounds(now),
            strict=True,
        ):
            plans[name] = json.loads(
                await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, *args
                )
            )
        report = os.getenv("TOP_WATCH_REPORT")
        if report:
            path = Path(report)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(
                    {"symbols": 289, "job_seconds": seconds, "plans": plans}, indent=2
                )
            )
        assert seconds < 1
        assert await db.fetchval("SELECT count(*) FROM top_watch_state") == 288
        assert await db.fetchval("SELECT count(*) FROM top_watch_signals") == 0

        signal_at = AT + 5 * watch.MINUTE
        await db.execute(
            """
            INSERT INTO market_features_1m (
                time, symbol, price_close, price_low, price_high, volume_usd,
                short_liq_usd, long_liq_usd, buy_volume_usd, sell_volume_usd,
                obi_10bps, coverage, quality, age_seconds, source_flags
            )
            SELECT $1::timestamptz + m * interval '1 minute', 'PAPER' || n,
                120, 119, 126, 32, NULL, CASE WHEN m = 5 THEN 500 END,
                CASE WHEN m <> 1 THEN 1 END, 2,
                CASE WHEN m <> 3 THEN -0.2 END, 1, 1, 0, 0
            FROM generate_series(1,4) n CROSS JOIN generate_series(1,5) m
            WHERE m <> 2
            """,
            AT,
        )
        await tick(db, signal_at + timedelta(seconds=50))
        await tick(db, signal_at + timedelta(seconds=50))
        pending = await read_top_watch(db, signal_at)
        assert pending.tally.n == 4 and pending.tally.resolved == 0
        assert all(signal.climax_at == AT for signal in pending.signals)
        assert all(
            signal.vol_x == pytest.approx(1792 / 60) for signal in pending.signals
        )
        assert all(signal.obi5 == pytest.approx(-0.2) for signal in pending.signals)

        await db.execute(
            """
            INSERT INTO market_features_1m (
                time, symbol, price_close, price_low, price_high,
                coverage, quality, age_seconds, source_flags
            )
            SELECT $1::timestamptz + m * interval '1 minute', 'PAPER' || n,
                CASE WHEN m = 1439 THEN 118 ELSE 119 END,
                CASE WHEN (n = 1 AND m = 1) OR (n = 2 AND m = 2)
                              OR (n = 3 AND m = 1) THEN 108 ELSE 116 END,
                CASE WHEN (n = 1 AND m = 2) OR (n IN (2,3) AND m = 1)
                     THEN 132 ELSE 121 END,
                1, 1, 0, 0
            FROM generate_series(1,4) n CROSS JOIN generate_series(1,1440) m
            WHERE m % 30 <> 0
            """,
            signal_at,
        )
        await tick(db, signal_at + watch.DAY - watch.MINUTE)
        assert (await read_top_watch(db, signal_at)).tally.resolved == 0
        end = signal_at + watch.DAY
        await tick(db, end + timedelta(seconds=50))
        assert await db.fetchval("SELECT count(*) FROM top_watch_state") == 0
        result = await read_top_watch(db, end)
        assert {row.symbol: row.result for row in result.signals} == {
            "PAPER1": "win",
            "PAPER2": "lose",
            "PAPER3": "lose",
            "PAPER4": "neither",
        }
        assert result.tally.resolved == 4
        assert result.tally.mean_short_return_24h == pytest.approx(1 - 118 / 120)
        outcome = next(row for row in result.signals if row.symbol == "PAPER1")
        assert outcome.max_up == pytest.approx(0.1)
        assert outcome.max_down == pytest.approx(-0.1)
    finally:
        await db.execute("ROLLBACK")
        await db.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await db.close()

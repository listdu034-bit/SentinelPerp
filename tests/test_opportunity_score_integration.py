"""Live scoring against Postgres jsonb, with no codec registered.

Skipped unless TEST_DATABASE_URL is set. asyncpg returns jsonb as text, which
is the path that failed on the first production run.
"""

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities.features import BTC_SYMBOL
from backend.opportunities.live import run
from scripts.fit_opportunity_models import fit_models, persist

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
ROOT = Path(__file__).parents[1]
UTC = timezone.utc
START = datetime(2026, 11, 1, tzinfo=UTC)
SCORED = START + timedelta(hours=24)
SYMBOLS = (
    ("SOL-USDT-SWAP", 100.0),
    ("ETH-USDT-SWAP", 80.0),
    (BTC_SYMBOL, 50.0),
)
COLUMNS = (
    "hour",
    "symbol",
    "close",
    "high",
    "low",
    "volume_usd",
    "trade_volume_usd",
    "delta_usd",
    "oi_usd",
    "funding_avg",
    "basis_avg",
    "obi_10bps_avg",
    "long_liq_usd",
    "short_liq_usd",
    "account_ls_last",
    "top_account_ls_last",
    "minutes",
    "final_minutes",
    "trade_minutes",
    "oi_minutes",
    "funding_minutes",
    "basis_minutes",
    "obi_minutes",
)
MODES_DDL = (
    "CREATE TABLE collection_modes ("
    "symbol text NOT NULL, mode text NOT NULL, valid_from timestamptz NOT NULL, "
    "valid_to timestamptz, created_at timestamptz NOT NULL DEFAULT now(), note text)"
)


def hourly_rows():
    """Forty-nine flat hours. Hour 24 has a full 24h label window."""
    rows = []
    for offset in range(49):
        hour = START + timedelta(hours=offset)
        for symbol, close in SYMBOLS:
            rows.append(
                {
                    "hour": hour,
                    "symbol": symbol,
                    "close": close,
                    "high": close * 1.01,
                    "low": close * 0.99,
                    "volume_usd": 10.0,
                    "trade_volume_usd": 8.0,
                    "delta_usd": 1.0,
                    "oi_usd": 1000.0,
                    "funding_avg": 0.001,
                    "basis_avg": 1.0,
                    "obi_10bps_avg": 0.1,
                    "long_liq_usd": 1.0,
                    "short_liq_usd": 1.0,
                    "account_ls_last": 1.0,
                    "top_account_ls_last": 1.0,
                    "minutes": 60,
                    "final_minutes": 60,
                    "trade_minutes": 60,
                    "oi_minutes": 60,
                    "funding_minutes": 60,
                    "basis_minutes": 60,
                    "obi_minutes": 60,
                }
            )
    return rows


async def insert_hours(conn, rows):
    slots = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    await conn.executemany(
        f"INSERT INTO feature_hourly ({', '.join(COLUMNS)}) VALUES ({slots})",
        [tuple(row[name] for name in COLUMNS) for row in rows],
    )


@asynccontextmanager
async def database():
    """Private schema and a plain asyncpg connection. No jsonb codec."""
    schema = "opp_" + uuid4().hex
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}", public')
        await conn.execute((ROOT / "scripts/migrate_feature_hourly.sql").read_text())
        await conn.execute((ROOT / "scripts/migrate_opportunity_score.sql").read_text())
        await conn.execute(MODES_DDL)
        yield conn
    finally:
        if not conn.is_closed():
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()


async def score(conn, when):
    # The scheduler calls run inside the job transaction, where SET LOCAL applies.
    async with conn.transaction():
        return await run(conn, now=when)


async def test_live_run_scores_jsonb_models_and_fills_an_outcome():
    rows = hourly_rows()
    end = SCORED + timedelta(hours=1)
    async with database() as conn:
        await insert_hours(conn, rows)
        models = await fit_models(rows, [], [], start=SCORED, end=end)
        assert await persist(conn, models, apply=True, activate=True) == 2
        stored = await conn.fetchrow(
            "SELECT features, weights, mean, sd, calibration, metrics "
            "FROM opportunity_models WHERE active ORDER BY kind LIMIT 1"
        )
        assert isinstance(stored["weights"], str)
        assert isinstance(stored["features"], str)
        assert isinstance(stored["calibration"], str)
        assert json.loads(stored["weights"])

        first_now = SCORED + timedelta(hours=1, minutes=30)
        first = await score(conn, first_now)
        assert first["skipped"] is False
        assert first["hour"] == SCORED
        assert first["symbols"] == 3
        assert first["eligible"] == 3
        assert first["filled"] == 0
        assert len(first["models"]) == 2
        written = await conn.fetch(
            "SELECT symbol, kind, score, rank, eligible, already_moving, "
            "contributions, outcome_at FROM opportunity_predictions "
            "WHERE hour = $1 ORDER BY kind, symbol",
            SCORED,
        )
        assert len(written) == 6
        for row in written:
            assert row["eligible"] is True and row["already_moving"] is False
            assert row["score"] is not None and row["rank"] in (1, 2, 3)
            assert row["outcome_at"] is None
            assert isinstance(row["contributions"], str)
            note = json.loads(row["contributions"])
            assert note and set(note[0]) == {
                "feature",
                "rank",
                "weight_times_value",
                "value",
            }
        ranks = {(row["kind"], row["rank"]) for row in written}
        assert ranks == {
            ("move", 1),
            ("move", 2),
            ("move", 3),
            ("up", 1),
            ("up", 2),
            ("up", 3),
        }

        later = SCORED + timedelta(hours=25, minutes=30)
        second = await score(conn, later)
        assert second["filled"] == 3
        filled = await conn.fetch(
            "SELECT max_up, max_down, up20, down20, up_first, outcome_at "
            "FROM opportunity_predictions WHERE hour = $1",
            SCORED,
        )
        assert len(filled) == 6
        for row in filled:
            assert row["max_up"] == pytest.approx(0.01)
            assert row["max_down"] == pytest.approx(-0.01)
            assert row["up20"] is False
            assert row["down20"] is False
            assert row["up_first"] is False
            assert row["outcome_at"] is not None

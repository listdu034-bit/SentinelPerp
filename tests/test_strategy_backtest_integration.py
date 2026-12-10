"""Read strategy inputs against the disposable M2 Postgres database."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest

from backend.strategy.backtest import ENTRY_DELAY, Signal, entry_at
from scripts.strategy_backtest import (
    condition_selection,
    load_conditions,
    minute_prices,
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
START = datetime(2026, 11, 5, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)
CLAUSES = [{"feature": "oi6", "op": ">=", "value": 0.2}]


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "strategy_" + uuid4().hex
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            "CREATE TABLE market_features_1m "
            "(LIKE public.market_features_1m INCLUDING DEFAULTS INCLUDING INDEXES)"
        )
        await conn.execute((SCRIPTS / "migrate_consensus.sql").read_text())
        yield conn
    finally:
        if conn.is_in_transaction():
            await conn.execute("ROLLBACK")
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_minute_entry_query_respects_symbol_finality_and_bounds(db):
    target = START + ENTRY_DELAY
    await db.executemany(
        "INSERT INTO market_features_1m "
        "(time, symbol, is_final, price_close, coverage, quality, "
        "age_seconds, source_flags) VALUES ($1, $2, $3, $4, 1, 1, 0, 0)",
        [
            (target - MINUTE, "AAA", True, 90),
            (target, "AAA", False, 97),
            (target, "BBB", True, 98),
            (target + MINUTE, "AAA", True, 101),
            (target + 5 * MINUTE, "AAA", True, 105),
            (target + 6 * MINUTE, "AAA", True, 106),
        ],
    )
    prices = await minute_prices(db, "AAA", target, target + 5 * MINUTE)
    assert prices == ((target + MINUTE, 101), (target + 5 * MINUTE, 105))
    assert entry_at(Signal(START, "AAA", "long", "1"), lambda *_: prices) == prices[0]


async def test_conditions_query_selects_latest_completed_run(db):
    old, latest, running = uuid4(), uuid4(), uuid4()
    await db.executemany(
        "INSERT INTO consensus_runs (id, created_at, status, trigger, is_current) "
        "VALUES ($1, $2, $3, 'manual', $4)",
        [
            (old, START, "completed", False),
            (latest, START + MINUTE, "completed", True),
            (running, START + 2 * MINUTE, "running", False),
        ],
    )
    enabled, disabled = UUID(int=1), UUID(int=2)
    await db.executemany(
        "INSERT INTO consensus_conditions "
        "(id, run_id, ordinal, name, side, clauses, rationale, enabled) "
        "VALUES ($1, $2, $3, '条件', $4, $5::jsonb, '理由', $6)",
        [
            (uuid4(), old, 0, "long", json.dumps(CLAUSES), True),
            (disabled, latest, 0, "short", json.dumps(CLAUSES), False),
            (enabled, latest, 1, "long", json.dumps(CLAUSES), True),
            (uuid4(), running, 0, "long", json.dumps(CLAUSES), True),
        ],
    )
    rows = await load_conditions(db, "all")
    assert [row["id"] for row in rows] == [enabled, disabled]
    assert [row["side"] for row in rows] == ["long", "short"]
    assert all(row["clauses"] == CLAUSES for row in rows)
    assert await load_conditions(db, "enabled") == [rows[0]]
    assert await load_conditions(db, condition_selection(str(disabled))) == [rows[1]]
    with pytest.raises(ValueError, match="找不到条件"):
        await load_conditions(db, {uuid4()})

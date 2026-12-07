"""Disposable CI database only: interval constraints and historical recomputation."""

import os
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from test_m2 import NOW, SYMBOL

from backend.features.audit import differences
from backend.features.calculator import MarketFeatureCalculator
from backend.features.rolling import ROLLING_QUERY
from backend.features.rolling_read import read_rolling
from backend.storage.collection_modes import mode_at, switch

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable CI database required"
)


@pytest.fixture
async def modes_db():
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema = "reference_" + uuid4().hex
    await db.execute(f'CREATE SCHEMA "{schema}"')
    await db.execute(f'SET search_path TO "{schema}",public')
    tables = [
        "market_features_1m",
        "candles",
        "trades",
        "trade_notional_1m",
        "long_short_ratios",
        "mark_index_candles",
        "mark_index_candle_revisions",
        "open_interest",
        "funding_rates",
        "orderbook_snapshots",
        "liquidations",
        "quality_logs",
        "cvd_rollup_ready",
    ]
    for table in tables:
        await db.execute(f"CREATE TABLE {table} (LIKE public.{table} INCLUDING ALL)")
    script = Path("scripts/migrate_collection_modes.sql").read_text()
    await db.execute(script)
    await db.execute(script)
    try:
        yield db
    finally:
        await db.execute("SET search_path TO public")
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


async def test_constraints_and_idempotent_switch_roundtrip(modes_db):
    db = modes_db
    result = await switch(db, SYMBOL, "reference", "CI only", NOW)
    again = await switch(db, SYMBOL, "reference", None, NOW)
    assert (
        not again["changed"] and again["effective_minute"] == result["effective_minute"]
    )
    with pytest.raises(asyncpg.ExclusionViolationError):
        await db.execute(
            "INSERT INTO collection_modes(symbol,mode,valid_from) "
            "VALUES($1,'reference',$2)",
            SYMBOL,
            result["effective_minute"] + timedelta(minutes=1),
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute(
            "INSERT INTO collection_modes(symbol,mode,valid_from) "
            "VALUES('BAD-USDT-SWAP','reference',$1)",
            NOW + timedelta(seconds=1),
        )
    resumed = await switch(db, SYMBOL, "full", None, NOW + timedelta(minutes=5))
    rows = await db.fetch("SELECT * FROM collection_modes")
    assert len(rows) == 1 and rows[0]["valid_to"] == resumed["effective_minute"]
    # Historical deployment intent survives rollback and a subsequent migration.
    await db.execute(Path("scripts/rollback_collection_modes.sql").read_text())
    await db.execute(Path("scripts/migrate_collection_modes.sql").read_text())
    assert await db.fetchval("SELECT count(*) FROM collection_modes") == 1


async def test_candles_only_check_and_switch_roundtrip(modes_db):
    db = modes_db
    eth = "ETH-USDT-SWAP"
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute(
            "INSERT INTO collection_modes(symbol,mode,valid_from) "
            "VALUES($1,'candles_only',$2)",
            eth,
            NOW,
        )
    script = Path("scripts/migrate_candles_only_mode.sql").read_text()
    await db.execute(script)
    await db.execute(script)
    first = await switch(db, eth, "reference", "CI only", NOW)
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, eth, "candles_only", None, NOW)
    later = NOW + timedelta(minutes=5)
    narrowed = await switch(db, eth, "candles_only", None, later)
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, eth, "reference", None, later)
    restored = await switch(db, eth, "reference", None, later + timedelta(minutes=5))
    rows = await db.fetch(
        "SELECT symbol,mode,valid_from,valid_to FROM collection_modes "
        "WHERE symbol=$1 ORDER BY valid_from",
        eth,
    )
    assert [row["mode"] for row in rows] == ["reference", "candles_only", "reference"]
    assert rows[0]["valid_to"] == rows[1]["valid_from"] == narrowed["effective_minute"]
    assert rows[1]["valid_to"] == rows[2]["valid_from"] == restored["effective_minute"]
    assert rows[2]["valid_to"] is None
    assert mode_at(rows, eth, first["effective_minute"]) == "reference"
    assert mode_at(rows, eth, narrowed["effective_minute"]) == "candles_only"
    with pytest.raises(asyncpg.PostgresError, match="candles_only"):
        async with db.transaction():
            await db.execute(Path("scripts/rollback_candles_only_mode.sql").read_text())
    await db.execute("DELETE FROM collection_modes WHERE mode='candles_only'")
    await db.execute(Path("scripts/rollback_candles_only_mode.sql").read_text())
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute(
            "INSERT INTO collection_modes(symbol,mode,valid_from) "
            "VALUES($1,'candles_only',$2)",
            eth,
            NOW + timedelta(days=1),
        )
    assert await db.fetchval("SELECT count(*) FROM collection_modes") == 2


async def test_recompute_after_full_restoration_and_audit_are_historical(modes_db):
    db = modes_db
    await db.execute(
        "INSERT INTO collection_modes(symbol,mode,valid_from,valid_to) "
        "VALUES($1,'reference',$2,$3)",
        SYMBOL,
        NOW,
        NOW + timedelta(minutes=2),
    )
    calculator = MarketFeatureCalculator(None)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        before = await calculator.read_feature(
            db, SYMBOL, NOW - timedelta(minutes=1), 1, None
        )
        inside = await calculator.read_feature(db, SYMBOL, NOW, 1, None)
        after = await calculator.read_feature(
            db, SYMBOL, NOW + timedelta(minutes=2), 1, None
        )
        tomorrow = await calculator.read_feature(
            db, SYMBOL, NOW.replace(hour=0, minute=0) + timedelta(days=1), 1, None
        )
        fresh = await calculator.read_feature(db, SYMBOL, NOW, 1, None)
    assert before.trade_status == tomorrow.trade_status == "UNKNOWN"
    assert inside.trade_status == "NOT_COLLECTED" and inside.cvd is None
    assert after.cvd is None and after.cvd_status == "INCOMPLETE_DAY"
    assert tomorrow.cvd_status is None
    assert differences(inside.model_dump(), fresh.model_dump()) == {}


async def test_set_based_cvd_does_not_restart_a_partial_daily_total(modes_db):
    from backend.features.cvd import refresh_query

    db = modes_db
    await db.execute(
        "INSERT INTO collection_modes(symbol,mode,valid_from,valid_to) "
        "VALUES($1,'reference',$2,$3)",
        SYMBOL,
        NOW,
        NOW + timedelta(minutes=2),
    )
    for minute, status in [
        (NOW - timedelta(minutes=1), "ZERO"),
        (NOW, "NOT_COLLECTED"),
        (NOW + timedelta(minutes=2), "ZERO"),
    ]:
        await db.execute(
            "INSERT INTO candles(time,exchange,symbol,receipt_timestamp,"
            "interval,open,high,low,"
            "close,volume) "
            "VALUES($1,'OKX',$2,"
            "$1::timestamptz+interval '1 minute','1m',1,1,1,1,0)",
            minute,
            SYMBOL,
        )
        await db.execute(
            "INSERT INTO market_features_1m(time,symbol,trade_status,cvd,"
            "coverage,quality,"
            "age_seconds,source_flags,is_final,cvd_status,revision_count) "
            "VALUES($1,$2,$3,$4,1,1,0,0,true,$5,0)",
            minute,
            SYMBOL,
            status,
            None if status == "NOT_COLLECTED" else 100,
            "NOT_COLLECTED" if status == "NOT_COLLECTED" else None,
        )
    await db.fetchval(
        refresh_query(False),
        SYMBOL,
        NOW.replace(hour=0, minute=0),
        NOW - timedelta(minutes=1),
        NOW + timedelta(minutes=3),
        1,
    )
    rows = await db.fetch(
        "SELECT time,cvd,cvd_status,revision_count "
        "FROM market_features_1m ORDER BY time"
    )
    assert rows[0]["cvd"] == 0 and rows[0]["cvd_status"] is None
    assert rows[1]["cvd"] is None and rows[1]["cvd_status"] == "NOT_COLLECTED"
    # Match calculator inserts: model default 0, not the nullable SQL default.
    assert [row["revision_count"] for row in rows] == [1, 0, 1]
    assert rows[1]["revision_count"] == 0
    assert rows[2]["cvd"] is None and rows[2]["cvd_status"] == "INCOMPLETE_DAY"


async def test_missing_modes_table_is_a_hard_calculator_prerequisite(modes_db):
    db = modes_db
    await db.execute("DROP TABLE collection_modes")
    # Hide public's separately bootstrapped table, retaining only this test schema.
    await db.execute("SELECT set_config('search_path',current_schema(),false)")
    calculator = MarketFeatureCalculator(None)
    with pytest.raises(asyncpg.UndefinedTableError):
        await calculator.read_feature(db, SYMBOL, NOW, 1, None)


async def test_rolling_joins_materialized_history_once_with_half_open_bounds(modes_db):
    db = modes_db
    await db.execute(
        "INSERT INTO market_features_1m(time,symbol,is_final,coverage,quality,"
        "age_seconds,source_flags,trade_status,liq_status,volume_usd,delta_usd,"
        "buy_volume_usd,sell_volume_usd,price_close) "
        "SELECT $1::timestamptz+i*interval '1 minute',$2,true,1,1,0,31,"
        "'VALID','NONE_OBSERVED',10,2,6,4,100 FROM generate_series(-15,0) g(i)",
        NOW,
        SYMBOL,
    )
    await db.executemany(
        "INSERT INTO collection_modes(symbol,mode,valid_from,valid_to) "
        "VALUES($1,'reference',$2,$3)",
        [
            (SYMBOL, NOW + timedelta(minutes=a), NOW + timedelta(minutes=b))
            for a, b in [(-20, -15), (-5, -2), (-2, -1)]
        ],
    )
    queries = []

    async def fetch(sql, *args):
        queries.append(sql)
        return await db.fetch(sql, *args)

    reader = SimpleNamespace(fetch=fetch)
    settings = SimpleNamespace(depth_change_min_base_usd=1000)
    result = await read_rolling(
        reader, SYMBOL, NOW, NOW, (15,), NOW + timedelta(days=1), settings
    )
    assert len(queries) == 2  # One minute-range read plus the existing funding read.
    assert queries[0] == ROLLING_QUERY
    assert queries[0].count("FROM market_features_1m") == 1
    assert "WITH modes AS MATERIALIZED" in queries[0]
    row = result[0]
    assert row.trade_status_15m == "NOT_COLLECTED"
    assert row.trade_valid_minutes_15m == 11  # Four reference minutes, no duplicates.
    assert row.volume_usd_15m is row.delta_usd_15m is None
    assert row.liq_status_15m == "VALID"
    assert row.price_change_pct_15m_status == "VALID"

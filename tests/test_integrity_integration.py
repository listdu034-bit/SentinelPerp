"""Real SQL bad-data checks in isolated schemas of the disposable database."""

import json
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from backend.config.settings import Settings
from backend.features.integrity import CHECKS, SCOPE_TABLES, IntegrityChecks
from backend.features.runtime import M2Runtime
from tests.db_cleanup import drop_test_schema

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


@pytest.fixture
async def integrity_db():
    schema = "integrity_" + uuid4().hex
    admin = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    await admin.execute(f"CREATE SCHEMA {schema}")
    for table in (
        *SCOPE_TABLES,
        "quality_logs",
        "feature_invalidations",
        "feature_invalidations_recent",
        "feature_cvd_invalidations",
        "liquidation_feature_invalidations",
    ):
        options = (
            "INCLUDING ALL"
            if table != "liquidations"
            else "INCLUDING DEFAULTS INCLUDING CONSTRAINTS"
        )
        await admin.execute(
            f"CREATE TABLE {schema}.{table} (LIKE public.{table} {options})"
        )
    pool = await asyncpg.create_pool(
        os.environ["TEST_DATABASE_URL"],
        min_size=1,
        max_size=5,
        server_settings={"search_path": schema + ",public"},
    )
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start = now - timedelta(minutes=5)
    symbol = "BTC-USDT-SWAP"
    await pool.execute(
        (
            "INSERT INTO "
            "candles(time, symbol, receipt_timestamp, interval, open, "
            "high, low, close, volume) "
            "SELECT m,$1,$2,'1m',100,101,99,100,1 FROM "
            "generate_series($3::timestamptz,$2::timestamptz-interval "
            "'3 minutes',interval '1 minute') m"
        ),
        symbol,
        now,
        start,
    )
    await pool.execute(
        (
            "INSERT INTO "
            "trades(time,symbol,receipt_timestamp,trade_id,price,quantity,side) "
            "SELECT time,symbol,$1,time::text,100,1,'buy' FROM candles"
        ),
        now,
    )
    await pool.execute(
        "INSERT INTO "
        "market_features_1m(time,symbol,coverage,quality,age_seconds,source_flags) "
        "SELECT time,symbol,1,1,0,3 FROM candles"
    )
    # Collection began yesterday; current gaps are strictly after both baselines.
    await pool.execute(
        "INSERT INTO trades "
        "(time,symbol,receipt_timestamp,trade_id,price,quantity,side) "
        "VALUES ($1,$2,$1,'floor',100,1,'buy')",
        now - timedelta(days=1),
        symbol,
    )
    await pool.execute(
        "INSERT INTO market_features_1m "
        "(time,symbol,coverage,quality,age_seconds,source_flags,is_final) "
        "VALUES ($1,$2,1,1,0,3,true)",
        now - timedelta(days=1),
        symbol,
    )
    settings = Settings(
        _env_file=None,
        integrity_lookback_hours=0.05,
        feature_max_calculations_per_tick=20,
    )
    try:
        yield pool, IntegrityChecks(pool, settings), symbol, now, start, settings
    finally:
        await pool.close()
        await drop_test_schema(admin, schema)
        await admin.close()


@pytest.mark.parametrize("check", list(CHECKS))
async def test_each_integrity_check_good_and_bad(integrity_db, check):
    pool, checks, symbol, now, start, _ = integrity_db
    good = await checks.run({symbol}, now=now)
    assert good["failures"] == {} and good["errors"] == {}
    assert await pool.fetchval("SELECT count(*) FROM quality_logs") == 0
    if check == "duplicate_liquidations":
        await pool.execute(
            (
                "INSERT INTO "
                "liquidations(time, symbol, receipt_timestamp, "
                "liquidation_id, side, quantity, price) "
                "SELECT $1,$2,$1,i::text,'sell',2,100 FROM "
                "generate_series(1,2) i"
            ),
            start,
            symbol,
        )
    elif check == "missing_candles":
        await pool.execute("DELETE FROM candles WHERE time=$1", start)
    elif check == "bad_ohlc":
        async with pool.acquire() as db:
            names = await db.fetch(
                "SELECT conname FROM pg_constraint WHERE "
                "conrelid='candles'::regclass AND contype='c'"
            )
            for row in names:
                await db.execute(
                    'ALTER TABLE candles DROP CONSTRAINT "' + row["conname"] + '"'
                )
            await db.execute("UPDATE candles SET high=90 WHERE time=$1", start)
    elif check == "trade_volume_over":
        await pool.execute("UPDATE trades SET quantity=2 WHERE time=$1", start)
    elif check == "trade_gap_unrepaired":
        old = now - timedelta(hours=2, minutes=3)
        await pool.execute(
            (
                "INSERT INTO "
                "candles(time, symbol, receipt_timestamp, interval, open, "
                "high, low, close, volume) "
                "VALUES ($1,$2,$3,'1m',100,101,99,100,2)"
            ),
            old,
            symbol,
            now,
        )
    elif check == "missing_features":
        await pool.execute("DELETE FROM market_features_1m WHERE time=$1", start)
    elif check == "oldest_invalidation":
        await pool.execute(
            (
                "INSERT INTO "
                "feature_invalidations(symbol,first_minute,last_minute,pending_since) "
                "VALUES ($1,$2,$2,$2)"
            ),
            symbol,
            now - timedelta(minutes=20),
        )
    elif check == "outside_crypto_scope":
        await pool.execute(
            (
                "INSERT INTO "
                "mark_index_prices(time, symbol, receipt_timestamp, "
                "mark_price, mark_timestamp) "
                "VALUES ($1,'AAPL-USDT-SWAP',$1,100,$1)"
            ),
            start,
        )
    result = await checks.run({symbol}, now=now)
    assert result["errors"] == {}
    assert set(result["failures"]) == {check}, result
    row = await pool.fetchrow("SELECT * FROM quality_logs")
    assert row["data_type"] == "integrity" and row["symbol"] == "__system__"
    assert row["issue_type"] == "integrity_" + check
    assert json.loads(row["details"])["count"] >= 1


async def test_stale_liquidation_minute_is_an_old_invalidation(integrity_db):
    pool, checks, symbol, now, _start, _settings = integrity_db
    minute = now - timedelta(minutes=30)
    fresh_since = now - timedelta(minutes=5)
    stale_since = now - timedelta(minutes=20)
    await pool.execute(
        "INSERT INTO liquidation_feature_invalidations"
        "(time,symbol,pending_since) VALUES($1,$2,$3)",
        minute,
        symbol,
        fresh_since,
    )
    fresh = await checks.run({symbol}, now=now)
    assert fresh["errors"] == {}
    assert "oldest_invalidation" not in fresh["failures"]
    await pool.execute(
        "UPDATE liquidation_feature_invalidations SET pending_since=$1 "
        "WHERE symbol=$2",
        stale_since,
        symbol,
    )
    stale = await checks.run({symbol}, now=now)
    assert stale["errors"] == {}
    assert set(stale["failures"]) == {"oldest_invalidation"}
    details = stale["failures"]["oldest_invalidation"]
    assert details["symbols"] == [symbol]
    assert datetime.fromisoformat(details["oldest_pending"]) == stale_since


async def test_skipped_feature_ticks_are_healed_oldest_first(integrity_db):
    pool, _, symbol, now, start, settings = integrity_db
    await pool.execute("DELETE FROM market_features_1m WHERE time >= $1", start)
    # No tick ran for these candle minutes. A later tick must recover all three.
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    calls = []
    original = runtime.calculator.calculate

    async def calculate(*args):
        calls.append(args[1])
        return await original(*args)

    runtime.calculator.calculate = calculate
    try:
        await runtime.feature_tick()
        assert calls == [
            start,
            start + timedelta(minutes=1),
            start + timedelta(minutes=2),
        ]
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE time >= $1", start
            )
            == 3
        )
        # Skipping two more scheduled calls still cannot create permanent holes.
        await pool.execute("DELETE FROM market_features_1m WHERE time>$1", start)
        calls.clear()
        await runtime.feature_tick()
        assert calls == [start + timedelta(minutes=1), start + timedelta(minutes=2)]
    finally:
        await runtime.close()


async def test_startup_heals_old_candle_and_deadline_preserves_work(integrity_db):
    pool, _, symbol, now, _, settings = integrity_db
    old = now - timedelta(hours=23, minutes=55)
    await pool.execute(
        (
            "INSERT INTO "
            "candles(time, symbol, receipt_timestamp, interval, open, "
            "high, low, close, volume) "
            "VALUES ($1,$2,$3,'1m',100,101,99,100,2)"
        ),
        old,
        symbol,
        now,
    )
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    try:
        await runtime.feature_tick()
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE time=$1", old
            )
            == 1
        )
        await pool.execute("DELETE FROM market_features_1m WHERE time>$1", old)
        runtime.settings = settings.model_copy(
            update={"feature_tick_budget_seconds": 0.2, "feature_concurrency": 1}
        )
        original = runtime.calculator.calculate

        async def blocked(*args):
            import asyncio

            await asyncio.Event().wait()

        runtime.calculator.calculate = blocked
        await runtime.feature_tick()
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE time>$1", old
            )
            == 0
        )
        # A later healthy tick rediscovers all durable holes; correctness must not
        # depend on a real DB completing inside a deliberately tiny time slice.
        runtime.settings = settings
        runtime.calculator.calculate = original
        await runtime.feature_tick()
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE time>$1", old
            )
            == 3
        )
    finally:
        await runtime.close()


async def test_delisted_crypto_is_not_a_scope_violation(integrity_db):
    pool, checks, symbol, now, start, _ = integrity_db
    old = "OLD-USDT-SWAP"
    await pool.execute(
        "INSERT INTO mark_index_prices "
        "(time,symbol,receipt_timestamp,mark_price,mark_timestamp) "
        "VALUES ($1,$2,$1,100,$1)",
        start,
        old,
    )
    result = await checks.run({symbol}, now=now, scope_symbols={symbol, old})
    assert not result["failures"] and not result["errors"]
    assert await pool.fetchval("SELECT count(*) FROM quality_logs") == 0


async def test_scope_count_is_per_table_symbol_pair_and_scope_symbols_are_exempt(
    integrity_db,
):
    pool, checks, symbol, now, start, _ = integrity_db
    outside = "AAPL-USDT-SWAP"
    for offset in range(2):
        stamp = start + timedelta(minutes=offset)
        await pool.execute(
            "INSERT INTO mark_index_prices "
            "(time,symbol,receipt_timestamp,mark_price,mark_timestamp) "
            "VALUES($1,$2,$1,100,$1)",
            stamp,
            outside,
        )
        await pool.execute(
            "INSERT INTO trades "
            "(time,symbol,receipt_timestamp,trade_id,price,quantity,side) "
            "VALUES($1,$2,$1,$3,100,1,'buy')",
            stamp,
            outside,
            "scope-" + str(offset),
        )
    result = await checks.run({symbol}, now=now)
    assert not result["errors"]
    assert set(result["failures"]) == {"outside_crypto_scope"}
    failure = result["failures"]["outside_crypto_scope"]
    assert failure["count"] == 2  # Two tables, despite two rows in each table.
    assert failure["symbols"] == [outside]
    allowed = await checks.run({symbol}, now=now, scope_symbols={symbol, outside})
    assert not allowed["errors"] and not allowed["failures"]


@pytest.mark.parametrize("band", [15, 30, 240])
async def test_trade_gap_uses_only_the_configured_half_open_aged_band(
    integrity_db,
    band,
):
    pool, checks, symbol, now, _, settings = integrity_db
    checks.settings = settings.model_copy(
        update={"integrity_trade_gap_band_minutes": band}
    )
    end = now.replace(second=0, microsecond=0) - timedelta(hours=2, minutes=2)
    start = end - timedelta(minutes=band)
    included = [start, end - timedelta(minutes=1)]
    excluded = [start - timedelta(minutes=1), end]
    for stamp in [*included, *excluded]:
        await pool.execute(
            "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
            "open,high,low,close,volume) VALUES($1,$2,$3,'1m',100,101,99,100,1)",
            stamp,
            symbol,
            now,
        )
    result = await checks.run({symbol}, now=now)
    assert not result["errors"]
    assert set(result["failures"]) == {"trade_gap_unrepaired"}
    failure = result["failures"]["trade_gap_unrepaired"]
    assert failure["count"] == 2 and failure["symbols"] == [symbol]
    assert failure["start"] == start.isoformat() and failure["end"] == end.isoformat()
    await pool.execute(
        "DELETE FROM candles WHERE time=ANY($1::timestamptz[])", included
    )
    remaining = await checks.run({symbol}, now=now)
    assert not remaining["errors"] and not remaining["failures"]

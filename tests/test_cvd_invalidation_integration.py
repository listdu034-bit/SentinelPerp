"""Scheduled disposable DB only; written now, not executed on the saturated host."""

import os
import random
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from backend.config.settings import Settings
from backend.features.calculator import MarketFeatureCalculator
from backend.features.invalidation import acknowledge_range
from backend.features.runtime import M2Runtime
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Scheduled disposable DB required"
)


@pytest.fixture
async def cvd_db():
    url = os.environ["TEST_DATABASE_URL"]
    schema = "cvd_dirty_" + uuid4().hex
    owner = await asyncpg.connect(url)
    await owner.execute(f'CREATE SCHEMA "{schema}"')
    tables = (
        "trades",
        "candles",
        "market_features_1m",
        "trade_notional_1m",
        "trade_repaired_minutes",
        "cvd_rollup_ready",
        "feature_invalidations",
        "feature_invalidations_recent",
        "basis_feature_invalidations",
        "liquidation_feature_invalidations",
        "quality_logs",
        "open_interest",
        "funding_rates",
        "orderbook_snapshots",
        "liquidations",
        "long_short_ratios",
        "mark_index_candles",
        "mark_index_candle_revisions",
    )
    for table in tables:
        await owner.execute(
            f'CREATE TABLE "{schema}".{table} (LIKE public.{table} INCLUDING ALL)'
        )
    pool = await asyncpg.create_pool(
        url, min_size=1, max_size=6, server_settings={"search_path": schema + ",public"}
    )
    await pool.execute(Path("scripts/migrate_cvd_invalidation.sql").read_text())
    settings = Settings(
        _env_file=None,
        feature_cvd_markers_per_tick=300,
        feature_cvd_tick_budget_seconds=5,
        feature_concurrency=1,
        feature_max_calculations_per_tick=10000,
    )
    writer = TimescaleClient(settings)
    writer.pool = pool
    day = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    try:
        yield pool, writer, settings, day
    finally:
        await pool.close()
        await owner.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await owner.close()


def event(symbol, minute, identity, side="buy", quantity="0.01"):
    return Trade(
        time=minute + timedelta(seconds=5),
        symbol=symbol,
        trade_id=identity,
        receipt_timestamp=datetime.now(timezone.utc),
        price="123.123456789",
        quantity=quantity,
        side=side,
        trade_count=3,
    )


def runtime_for(pool, settings, catalog):
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value=catalog)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    runtime.startup_cursor = now - timedelta(hours=24)
    runtime.startup_end = runtime.startup_cursor
    # These fixtures intentionally focus on existing historical rows.
    runtime._feature_holes = AsyncMock(return_value=[])
    for symbol in catalog:
        runtime.floors.observe("trades", symbol, now - timedelta(days=5))
        runtime.floors.observe("market_features_1m", symbol, now - timedelta(days=5))
    return runtime


async def queues_empty(pool):
    return await pool.fetchval(
        "SELECT NOT EXISTS(SELECT 1 FROM feature_invalidations) "
        "AND NOT EXISTS(SELECT 1 FROM feature_invalidations_recent) "
        "AND NOT EXISTS(SELECT 1 FROM feature_cvd_invalidations)"
    )


async def drain(runtime, pool):
    for _ in range(40):
        await runtime.feature_tick()
        if await queues_empty(pool):
            return
    raise AssertionError("invalidation queues did not drain")


@pytest.mark.parametrize("race", [False, True])
async def test_day_boundary_raw_rollup_equivalence_revisions_and_race(cvd_db, race):
    pool, writer, settings, day = cvd_db
    rng = random.Random(815)
    symbols = ["CVDA-USDT-SWAP", "CVDB-USDT-SWAP", "CVDC-USDT-SWAP"]
    catalog = dict(zip(symbols, [0.01, 1.0, 0.00001]))
    start = day - timedelta(minutes=8)
    times = [start + timedelta(minutes=i) for i in range(17)]
    # Yesterday uses raw; today uses the transactionally maintained rollup.
    await pool.execute(
        "INSERT INTO cvd_rollup_ready(singleton,ready_from) VALUES(true,$1)", day
    )
    events = []
    for symbol in symbols:
        for i, stamp in enumerate(times):
            volume = 0 if i % 4 == 0 else 1
            if i % 5 != 0:
                await pool.execute(
                    "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
                    "open,high,low,close,volume) "
                    "VALUES($1,$2,$1,'1m',100,100,100,100,$3)",
                    stamp,
                    symbol,
                    volume,
                )
            if i % 4 not in (0, 1):
                events.append(event(symbol, stamp, str(i), rng.choice(["buy", "sell"])))
    await writer.insert_batch(events)
    calculator = MarketFeatureCalculator(pool)
    for symbol in symbols:
        for stamp in times:
            await calculator.calculate(symbol, stamp, catalog[symbol])
    before = {
        (r["symbol"], r["time"]): dict(r)
        for r in await pool.fetch("SELECT * FROM market_features_1m")
    }
    runtime = runtime_for(pool, settings, catalog)
    full_calls = {}
    cvd_changes = {}
    original_calculate = runtime.calculator.calculate
    original_cvd = runtime._refresh_cvd_queue

    async def counted_calculate(symbol, stamp, size):
        await original_calculate(symbol, stamp, size)
        key = symbol, stamp
        full_calls[key] = full_calls.get(key, 0) + 1

    injected = False

    async def counted_cvd(catalog, stats):
        nonlocal injected
        old = {
            (r["symbol"], r["time"]): r["cvd"]
            for r in await pool.fetch("SELECT symbol,time,cvd FROM market_features_1m")
        }
        await original_cvd(catalog, stats)
        for r in await pool.fetch("SELECT symbol,time,cvd FROM market_features_1m"):
            key = r["symbol"], r["time"]
            if r["cvd"] != old[key]:
                cvd_changes[key] = cvd_changes.get(key, 0) + 1
        # Exactly between CVD phase and full recompute of the dirty minute.
        if race and not injected:
            injected = True
            await writer.insert_batch([event(symbols[0], times[3], "race")])
            assert await pool.fetchval("SELECT count(*) FROM feature_cvd_invalidations")

    runtime.calculator.calculate = counted_calculate
    runtime._refresh_cvd_queue = counted_cvd
    late = [
        event(s, times[index], "late-" + str(index), rng.choice(["buy", "sell"]))
        for s in symbols
        for index in (3, 11)
    ]
    await writer.insert_batch(late)
    await drain(runtime, pool)
    async with pool.acquire() as db:
        ready = await calculator.rollup_ready_from(db)
        for actual in await db.fetch("SELECT * FROM market_features_1m"):
            key = actual["symbol"], actual["time"]
            reference = await calculator.read_feature(db, *key, catalog[key[0]], ready)
            for field, value in reference.model_dump().items():
                if field not in ("is_final", "revision_count"):
                    assert actual[field] == value, (key, field, actual[field], value)
            assert actual["is_final"] == before[key]["is_final"]
            # Changed CVD updates and actual full upserts each contribute one;
            # retried unchanged CVD statements contribute none.
            assert actual["revision_count"] == (
                before[key]["revision_count"]
                + cvd_changes.get(key, 0)
                + full_calls.get(key, 0)
            )
    previous = await pool.fetch("SELECT * FROM market_features_1m ORDER BY symbol,time")
    await drain(runtime, pool)
    assert (
        await pool.fetch("SELECT * FROM market_features_1m ORDER BY symbol,time")
        == previous
    )


async def test_one_late_trade_updates_600_followers_with_one_statement(cvd_db):
    pool, writer, settings, day = cvd_db
    day = day - timedelta(days=2)
    minute = day + timedelta(minutes=5)
    symbol = "CVDCOST-USDT-SWAP"
    await pool.execute(
        "INSERT INTO cvd_rollup_ready(singleton,ready_from) VALUES(true,$1)", day
    )
    await pool.execute(
        "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
        "open,high,low,close,volume) SELECT m,$1,m,'1m',100,100,100,100,0 "
        "FROM generate_series($2::timestamptz,$2+interval '600 minutes',"
        "interval '1 minute') m",
        symbol,
        minute,
    )
    await pool.execute(
        "INSERT INTO market_features_1m(time,symbol,coverage,quality,age_seconds,"
        "source_flags,cvd,trade_count,trade_status,is_final,revision_count) "
        "SELECT time,symbol,1,1,0,3,0,0,'ZERO',true,0 FROM candles"
    )
    # Normal feature writes initialize revisions to zero. A direct SQL insert
    # must do the same: this column is nullable and NULL + 1 stays NULL.
    cvd_statements = []

    class Connection:
        def __init__(self, db):
            self.db = db

        def __getattr__(self, name):
            return getattr(self.db, name)

        async def fetchval(self, sql, *args):
            if "changed AS (UPDATE market_features_1m f" in sql:
                cvd_statements.append(sql)
            return await self.db.fetchval(sql, *args)

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            async with pool.acquire() as db:
                yield Connection(db)

    runtime = runtime_for(pool, settings, {symbol: 0.01})
    runtime.pool = Pool()
    runtime.calculator.calculate = AsyncMock(wraps=runtime.calculator.calculate)
    await writer.insert_batch([event(symbol, minute, "one")])
    await runtime.feature_tick()
    assert await queues_empty(pool)
    assert len(cvd_statements) == 1
    assert runtime.calculator.calculate.await_count == 1
    expected = float(Decimal("123.123456789") * Decimal(".01")) * 0.01
    rows = await pool.fetch(
        "SELECT time,cvd,revision_count,is_final FROM market_features_1m ORDER BY time"
    )
    assert len(rows) == 601
    mismatches = [
        {
            "time": row["time"],
            "cvd": row["cvd"],
            "expected": expected,
            "revision_count": row["revision_count"],
            "expected_revision_count": 1,
            "is_final": row["is_final"],
        }
        for row in rows
        if row["cvd"] != expected or row["revision_count"] != 1 or not row["is_final"]
    ]
    assert not mismatches, mismatches[:5]


async def test_generation_change_mid_update_keeps_marker_and_prefix_cas(cvd_db):
    pool, writer, settings, day = cvd_db
    first = day - timedelta(days=1)
    symbol = "CVDCAS-USDT-SWAP"
    await pool.execute(
        "INSERT INTO market_features_1m(time,symbol,coverage,quality,age_seconds,"
        "source_flags) SELECT m,$1,1,1,0,0 FROM "
        "generate_series($2::timestamptz,$2+interval '3 hours',interval '1 minute') m",
        symbol,
        first,
    )
    await writer.insert_batch([event(symbol, first, "head")])
    old_marker = await pool.fetchrow("SELECT * FROM feature_cvd_invalidations")
    await writer.insert_batch([event(symbol, first + timedelta(minutes=2), "new")])
    await pool.execute(
        "DELETE FROM feature_cvd_invalidations WHERE symbol=$1 AND day=$2 "
        "AND generation=$3",
        symbol,
        old_marker["day"],
        old_marker["generation"],
    )
    assert await pool.fetchval("SELECT count(*) FROM feature_cvd_invalidations") == 1
    # A new dirty point past the <=60-minute head must preserve completed work.
    await pool.execute(
        "UPDATE feature_invalidations SET last_minute=$2 WHERE symbol=$1",
        symbol,
        first + timedelta(hours=2),
    )
    row = await pool.fetchrow("SELECT * FROM feature_invalidations")
    await writer.insert_batch([event(symbol, first + timedelta(minutes=150), "tail")])
    stop = first + timedelta(minutes=59)
    async with pool.acquire() as db:
        await acknowledge_range(db, row, stop)
    assert await pool.fetchval(
        "SELECT first_minute FROM feature_invalidations"
    ) == first + timedelta(hours=1)
    # Arrival in a potentially completed prefix changes its fence, even if the
    # head value itself stays equal. A head-only CAS would lose this minute.
    row = await pool.fetchrow("SELECT * FROM feature_invalidations")
    await writer.insert_batch([event(symbol, first + timedelta(minutes=61), "overlap")])
    async with pool.acquire() as db:
        await acknowledge_range(db, row, first + timedelta(minutes=119))
    assert (
        await pool.fetchval("SELECT first_minute FROM feature_invalidations")
        == row["first_minute"]
    )
    # An actual rewind also wins.
    row = await pool.fetchrow("SELECT * FROM feature_invalidations")
    await writer.insert_batch([event(symbol, first + timedelta(minutes=3), "rewind")])
    async with pool.acquire() as db:
        await acknowledge_range(db, row, first + timedelta(minutes=119))
    assert await pool.fetchval(
        "SELECT first_minute FROM feature_invalidations"
    ) == first + timedelta(minutes=3)


async def test_migration_idempotence_utc_constraint_and_lossless_rollback(cvd_db):
    pool, writer, settings, day = cvd_db
    migration = Path("scripts/migrate_cvd_invalidation.sql").read_text()
    rollback = Path("scripts/rollback_cvd_invalidation.sql").read_text()
    await pool.execute(migration)
    await pool.execute(
        "INSERT INTO feature_cvd_invalidations(symbol,day,from_minute) "
        "VALUES('CVD-DDL-USDT-SWAP',$1::timestamptz,"
        "$1::timestamptz+interval '1 minute')",
        day,
    )
    with pytest.raises(asyncpg.RaiseError, match="Drain feature_cvd_invalidations"):
        await pool.execute(rollback)
    assert await pool.fetchval("SELECT count(*) FROM feature_cvd_invalidations") == 1
    await pool.execute("DELETE FROM feature_cvd_invalidations")
    await pool.execute(rollback)
    await pool.execute(migration)
    assert await pool.fetchval("SELECT count(*) FROM feature_cvd_invalidations") == 0


async def test_regenerating_old_day_cannot_starve_new_day(cvd_db):
    pool, writer, settings, new_day = cvd_db
    # Two closed UTC days avoid depending on the test's wall-clock minute.
    # Limit to one marker per tick to model a nearly exhausted processing budget.
    old_day = new_day - timedelta(days=2)
    settings.feature_cvd_markers_per_tick = 1
    current_symbols = ["CVDPRIOA-USDT-SWAP", "CVDPRIOB-USDT-SWAP"]
    old_symbol = "CVDPRIOOLD-USDT-SWAP"
    catalog = dict.fromkeys([*current_symbols, old_symbol], 1)
    points = [(symbol, new_day) for symbol in current_symbols]
    points.append((old_symbol, old_day))
    for symbol, day in points:
        stamp = day + timedelta(minutes=5)
        await pool.execute(
            "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
            "open,high,low,close,volume) VALUES($1,$2,$1,'1m',100,100,100,100,0)",
            stamp,
            symbol,
        )
        await pool.execute(
            "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
            "age_seconds,source_flags,cvd,trade_status,is_final,revision_count) "
            "VALUES($1,$2,1,1,0,31,0,'ZERO',true,0)",
            stamp,
            symbol,
        )
    for symbol in current_symbols:
        await pool.execute(
            "INSERT INTO feature_cvd_invalidations(symbol,day,from_minute) "
            "VALUES($1,$2::timestamptz,$2::timestamptz+interval '5 minutes')",
            symbol,
            new_day,
        )
    runtime = runtime_for(pool, settings, catalog)
    regenerate = (
        "INSERT INTO feature_cvd_invalidations(symbol,day,from_minute) "
        "VALUES($1,$2::timestamptz,$2::timestamptz+interval '5 minutes') "
        "ON CONFLICT(symbol,day) DO UPDATE SET "
        "generation=feature_cvd_invalidations.generation+1"
    )
    for tick in range(len(current_symbols)):
        # Historical repair keeps the old work dirty before every tick.
        await pool.execute(regenerate, old_symbol, old_day)
        await runtime.feature_tick()
        pending_new = await pool.fetchval(
            "SELECT count(*) FROM feature_cvd_invalidations WHERE day=$1",
            new_day,
        )
        pending_old = await pool.fetchval(
            "SELECT count(*) FROM feature_cvd_invalidations WHERE day=$1",
            old_day,
        )
        assert pending_new == len(current_symbols) - tick - 1
        assert pending_old == 1
    # Once newer work is gone, the same consumer spends its next tick on old work.
    await pool.execute(regenerate, old_symbol, old_day)
    await runtime.feature_tick()
    assert await queues_empty(pool)

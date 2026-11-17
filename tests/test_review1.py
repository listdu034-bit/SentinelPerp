"""Real DB guards for collection floors and sparse, bounded repair work."""

import os
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest

from backend.collector.completeness import Completeness
from backend.features.runtime import M2Runtime
from backend.storage.timescale_client import TimescaleClient
from tests.test_integrity_integration import integrity_db as integrity_db

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


@pytest.mark.usefixtures("integrity_db")
async def test_full_backfill_without_collection_never_repairs_or_creates_history(
    integrity_db,
):
    pool, checks, symbol, now, _, settings = integrity_db
    for table in [
        "trades",
        "candles",
        "market_features_1m",
        "feature_invalidations",
        "feature_invalidations_recent",
        "feature_cvd_invalidations",
    ]:
        await pool.execute(f"DELETE FROM {table}")
    database = TimescaleClient(settings)
    database.pool = pool

    async def get(path, priority):
        assert "history-trades" not in path
        args = parse_qs(urlsplit(path).query)
        after = int(args["after"][0])
        limit = int(args["limit"][0])
        return [
            [
                str(after - (i + 1) * 60000),
                "100",
                "101",
                "99",
                "100",
                "1",
                "9",
                "900",
                "1",
            ]
            for i in range(limit)
        ]

    rest = SimpleNamespace(get=AsyncMock(side_effect=get))
    worker = Completeness(
        database, rest, SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
    )
    # Real bounded inserts through the same candle backfill path, all seven days.
    for hour in range(168):
        end = now - timedelta(hours=hour)
        await worker.candle_sweep(end - timedelta(hours=1), end, 3)
    assert await pool.fetchval("SELECT count(*) FROM candles") == 10080
    rest.get.reset_mock()
    await worker.trade_sweep()
    await worker.trade_sweep()
    rest.get.assert_not_awaited()
    assert await pool.fetchval("SELECT count(*) FROM trades") == 0
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    try:
        await runtime.feature_tick()
        assert await pool.fetchval("SELECT count(*) FROM market_features_1m") == 0
        assert await pool.fetchval("SELECT count(*) FROM feature_invalidations") == 0
        result = await checks.run({symbol}, now=now)
        assert not result["failures"] and not result["errors"]
    finally:
        await runtime.close()


async def test_post_floor_trade_gap_repairs_and_recalculates_feature(integrity_db):
    pool, _, symbol, now, start, settings = integrity_db
    minute = start + timedelta(minutes=1)
    await pool.execute("UPDATE trades SET quantity=.25 WHERE time=$1", minute)
    db = TimescaleClient(settings)
    db.pool = pool
    rest = SimpleNamespace(
        get=AsyncMock(
            return_value=[
                dict(
                    ts=str(int(minute.timestamp() * 1000)),
                    tradeId="101",
                    px="100",
                    sz="1",
                    side="buy",
                ),
                dict(
                    ts=str(int(minute.timestamp() * 1000) - 1),
                    tradeId="100",
                    px="100",
                    sz="1",
                    side="buy",
                ),
            ]
        )
    )
    worker = Completeness(
        db, rest, SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
    )
    await worker.trade_sweep()
    assert rest.get.await_count == 1
    assert worker.counts["trade_minutes_repaired"] == 1
    assert (
        await pool.fetchval("SELECT sum(quantity) FROM trades WHERE time=$1", minute)
        == 1
    )
    assert await pool.fetchval("SELECT count(*) FROM feature_invalidations_recent") == 1
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    try:
        await runtime.feature_tick()
        row = await pool.fetchrow(
            "SELECT * FROM market_features_1m WHERE time=$1", minute
        )
        assert row["buy_volume_usd"] == 100 and row["trade_count"] == 1
        assert (
            await pool.fetchval("SELECT count(*) FROM feature_invalidations_recent")
            == 0
        )
    finally:
        await runtime.close()


async def test_feature_holes_and_integrity_start_at_feature_floor(integrity_db):
    pool, checks, symbol, now, start, settings = integrity_db
    await pool.execute("DELETE FROM market_features_1m")
    floor = start + timedelta(minutes=1)
    await pool.execute(
        "INSERT INTO market_features_1m "
        "(time,symbol,coverage,quality,age_seconds,source_flags,is_final) "
        "VALUES ($1,$2,1,1,0,3,true)",
        floor,
        symbol,
    )
    before = await checks.run({symbol}, now=now)
    assert before["failures"]["missing_features"]["count"] == 1
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    try:
        await runtime.feature_tick()
        assert await pool.fetchval("SELECT count(*) FROM market_features_1m") == 2
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE time<$1", floor
            )
            == 0
        )
        after = await checks.run({symbol}, now=now)
        assert not after["failures"] and not after["errors"]
    finally:
        await runtime.close()


async def test_trade_cap_newest_first_and_retries_spread_across_sweeps(integrity_db):
    pool, _, symbol, now, start, settings = integrity_db
    db = TimescaleClient(
        settings.model_copy(update={"trade_repair_minutes_per_sweep": 2})
    )
    db.pool = pool
    await pool.execute("DELETE FROM trades WHERE time >= $1", start)
    rest = SimpleNamespace(get=AsyncMock(side_effect=TimeoutError("history lag")))
    quality = SimpleNamespace(issue=AsyncMock())
    worker = Completeness(db, rest, quality, lambda: {symbol})
    for sweep in range(3):
        before = rest.get.await_count
        await worker.trade_sweep()
        assert rest.get.await_count - before == 2
        # Exactly one attempt per selected minute on each sweep.
        assert sorted(worker.attempts.values()) == [sweep + 1, sweep + 1]
    assert quality.issue.await_count == 2
    latest = start + timedelta(minutes=2)
    assert (symbol, latest) in worker.attempts
    await worker.trade_sweep()
    assert worker.attempts[(symbol, start)] == 1  # older work is no longer starved


async def test_fresh_invalidation_of_old_minute_is_not_stale(integrity_db):
    pool, checks, symbol, now, _, _ = integrity_db
    old = now - timedelta(days=3)
    await pool.execute(
        "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
        "VALUES ($1,$2,$2)",
        symbol,
        old,
    )
    result = await checks.run({symbol}, now=now)
    assert "oldest_invalidation" not in result["failures"]


async def test_no_stored_trades_disables_holes_even_with_old_feature_rows(integrity_db):
    pool, checks, symbol, now, start, settings = integrity_db
    await pool.execute("DELETE FROM trades")
    await pool.execute(
        "DELETE FROM market_features_1m WHERE time=$1", start + timedelta(minutes=1)
    )
    before = await pool.fetchval("SELECT count(*) FROM market_features_1m")
    runtime = M2Runtime(pool, SimpleNamespace(), settings)
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    try:
        await runtime.feature_tick()
        assert await pool.fetchval("SELECT count(*) FROM market_features_1m") == before
        result = await checks.run({symbol}, now=now)
        assert not result["failures"] and not result["errors"]
    finally:
        await runtime.close()

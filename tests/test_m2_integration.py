"""Opt-in M2 SQL integration against a dedicated disposable database only."""

import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.config.settings import Settings
from backend.features.calculator import MarketFeatureCalculator

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires dedicated M2 test database"
)


async def test_migration_and_feature_calculation():
    pool = await asyncpg.create_pool(
        os.environ["TEST_M2_DATABASE_URL"], min_size=2, max_size=5
    )
    root = Path(__file__).resolve().parents[1]
    symbol = f"TEST{uuid4().hex.upper()}-USDT-SWAP"
    try:
        async with pool.acquire() as db:
            await db.execute((root / "scripts/init_db.sql").read_text())
            await db.execute((root / "scripts/migrate_m2.sql").read_text())
            await db.execute((root / "scripts/migrate_m2.sql").read_text())
            await db.execute(
                (root / "scripts/migrate_collection_modes.sql").read_text()
            )
            assert (
                await db.fetchval(
                    "SELECT extversion FROM pg_extension WHERE extname='vector'"
                )
                == "0.8.0"
            )
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            minute = now - timedelta(minutes=2)
            await db.execute(
                "INSERT INTO "
                "candles(time,symbol,receipt_timestamp,interval,ope"
                "n,high,low,close,volume) "
                "VALUES($1,$2,$1,'1m',100,110,90,105,20)",
                minute,
                symbol,
            )
            for index, (side, price, qty) in enumerate(
                [("buy", 100, 3), ("sell", 100, 1)]
            ):
                await db.execute(
                    "INSERT INTO "
                    "trades(time,symbol,receipt_timestamp,trade_id,pric"
                    "e,quantity,side) "
                    "VALUES($1,$2,$1,$3,$4,$5,$6)",
                    minute + timedelta(seconds=index + 1),
                    symbol,
                    str(index),
                    price,
                    qty,
                    side,
                )
                await db.execute(
                    "INSERT INTO "
                    "liquidations(time,symbol,receipt_timestamp,liquida"
                    "tion_id,price,quantity,side) "
                    "VALUES($1,$2,$1,$3,$4,$5,$6)",
                    minute + timedelta(seconds=index + 1),
                    symbol,
                    str(index),
                    price,
                    qty,
                    side,
                )
            for offset, interest in [(-1, 40), (1, 50)]:
                await db.execute(
                    "INSERT INTO "
                    "open_interest(time,symbol,receipt_timestamp,open_interest) "
                    "VALUES($1,$2,$1,$3)",
                    minute + timedelta(seconds=offset),
                    symbol,
                    interest,
                )
            await db.execute(
                "INSERT INTO "
                "funding_rates(time,symbol,receipt_timestamp,fundin"
                "g_rate) VALUES($1,$2,$1,.001)",
                minute,
                symbol,
            )
            await db.execute(
                "INSERT INTO "
                "orderbook_snapshots(time,symbol,receipt_timestamp,bids,asks) "
                "VALUES($1,$2,$1,'[[99,3]]','[[101,1]]')",
                minute,
                symbol,
            )
        calculator = MarketFeatureCalculator(pool)
        feature = await calculator.calculate(symbol, minute, 0.01)
        assert feature.delta_usd == 2 and feature.oi_delta == 10
        assert feature.long_liq_usd == 1 and feature.short_liq_usd == 3
        await calculator.calculate(symbol, minute, 0.01)
        assert (
            await pool.fetchval(
                "SELECT revision_count FROM market_features_1m WHERE symbol=$1", symbol
            )
            == 1
        )
        # Fresh/reapplied M2 must not recreate retired status-blind aggregates.
        async with pool.acquire() as db:
            await db.execute(
                (root / "scripts/migrate_drop_feature_aggregates.sql").read_text()
            )
            await db.execute(
                (root / "scripts/migrate_feature_status_1h.sql").read_text()
            )
            for view in (
                "market_features_5m",
                "market_features_1h",
                "market_features_1d",
            ):
                assert await db.fetchval("SELECT to_regclass($1)::text", view) is None
            for view in ("market_features_status_1h", "candles_1h", "trades_hourly"):
                assert await db.fetchval("SELECT to_regclass($1)::text", view)
    finally:
        for table in [
            "market_features_1m",
            "candles",
            "trades",
            "liquidations",
            "open_interest",
            "funding_rates",
            "orderbook_snapshots",
        ]:
            await pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await pool.close()


async def test_late_liquidation_insert_only_invalidation_and_expired_redis_replay():
    """Real SQL: replay and pre-collection history cannot schedule repairs."""
    from backend.collector.deduplication import DeduplicationEngine
    from backend.storage.models import Liquidation
    from backend.storage.redis_client import RedisClient
    from backend.storage.timescale_client import TimescaleClient

    pool = await asyncpg.create_pool(
        os.environ["TEST_M2_DATABASE_URL"], min_size=2, max_size=5
    )
    root = Path(__file__).resolve().parents[1]
    symbol = f"TEST{uuid4().hex.upper()}-USDT-SWAP"
    settings = Settings(_env_file=None, dedup_mode="memory")
    database = TimescaleClient(settings)
    database.pool = pool
    redis = None
    token = None
    try:
        async with pool.acquire() as db:
            await db.execute((root / "scripts/init_db.sql").read_text())
            await db.execute((root / "scripts/migrate_m2.sql").read_text())
            await db.execute(
                (root / "scripts/migrate_collection_modes.sql").read_text()
            )
        now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        minute = now - timedelta(minutes=10)
        calculator = MarketFeatureCalculator(pool)
        original = await calculator.calculate(symbol, minute, 1)
        assert original.liq_count is None
        late = Liquidation(
            time=minute + timedelta(seconds=3),
            receipt_timestamp=now,
            symbol=symbol,
            liquidation_id="late",
            side="sell",
            quantity=2,
            price=100,
        )
        history = late.model_copy(
            update={"time": minute - timedelta(days=1), "liquidation_id": "startup"}
        )
        await database.insert_batch([history])
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE symbol=$1", symbol
            )
            == 1
        )
        await database.insert_batch([late])
        dirty = await pool.fetchrow(
            "SELECT * FROM liquidation_feature_invalidations WHERE symbol=$1",
            symbol,
        )
        assert dirty["time"] == minute and dirty["generation"] == 0
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        repaired = await calculator.calculate(symbol, minute, 1)
        assert repaired.liq_count == 1
        assert (
            await pool.fetchval(
                "SELECT revision_count FROM market_features_1m WHERE symbol=$1", symbol
            )
            == 1
        )
        await pool.execute(
            "DELETE FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        await pool.execute(
            "DELETE FROM liquidation_feature_invalidations WHERE symbol=$1", symbol
        )

        # Recreate the engine after the real Redis marker has expired, so this
        # replay reaches the database rather than being hidden by memory dedup.
        if os.getenv("TEST_REDIS_URL"):
            settings = Settings(
                _env_file=None,
                redis_url=os.environ["TEST_REDIS_URL"],
                dedup_ttl_seconds=1,
            )
            redis = RedisClient(settings)
            await redis.connect()
            engine = DeduplicationEngine(settings, redis)
            token = await engine.reserve(
                "liquidation", f"{symbol}:late", late.time.timestamp()
            )
            await engine.commit(token)
            await redis.connection().pexpire(token, 1)
            await asyncio.sleep(0.01)
            engine = DeduplicationEngine(settings, redis)
            assert (
                await engine.reserve(
                    "liquidation", f"{symbol}:late", late.time.timestamp()
                )
                == token
            )
        await database.insert_batch([history, late])
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE symbol=$1", symbol
            )
            == 1
        )
        assert (
            await pool.fetchval(
                "SELECT liq_count FROM market_features_1m WHERE symbol=$1", symbol
            )
            == 1
        )
    finally:
        if redis is not None:
            if token:
                await redis.connection().delete(token)
            await redis.close()
        for table in (
            "feature_invalidations",
            "feature_invalidations_recent",
            "liquidation_feature_invalidations",
            "market_features_1m",
            "liquidations",
        ):
            await pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await pool.close()

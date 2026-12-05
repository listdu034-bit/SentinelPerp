"""Disposable DB: a late liquidation queues one existing feature minute."""

import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from test_basis_feature_integration import clear, database

from backend.features.invalidation import invalidate
from backend.features.runtime import M2Runtime
from backend.storage.models import Candle, Liquidation

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


def liquidation(minute, symbol, liquidation_id):
    return Liquidation(
        time=minute + timedelta(seconds=3),
        receipt_timestamp=datetime.now(timezone.utc),
        symbol=symbol,
        liquidation_id=liquidation_id,
        side="sell",
        quantity=2,
        price=100,
    )


async def test_late_liquidation_queues_one_existing_minute_and_bumps_generation():
    db = await database()
    btc = "LIQBTC" + uuid4().hex.upper() + "-USDT-SWAP"
    eth = "LIQETH" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    late = now - timedelta(minutes=30)
    missing = late - timedelta(minutes=1)
    fresh = now - timedelta(minutes=1)
    try:
        for symbol, minute in ((btc, late), (eth, late), (btc, fresh)):
            await db.pool.execute(
                "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
                "age_seconds,source_flags,is_final) VALUES($1,$2,1,1,0,0,true)",
                minute,
                symbol,
            )
        async with db.pool.acquire() as conn:
            await invalidate(
                conn,
                [
                    liquidation(late, btc, "late"),
                    liquidation(missing, btc, "missing"),
                    liquidation(fresh, btc, "fresh"),
                    Candle(
                        time=late,
                        receipt_timestamp=now,
                        symbol=eth,
                        open=1,
                        high=1,
                        low=1,
                        close=1,
                        volume=1,
                    ),
                ],
            )
        queued = await db.pool.fetch(
            "SELECT time,symbol,generation FROM liquidation_feature_invalidations "
            "WHERE symbol=ANY($1::text[]) ORDER BY symbol,time",
            [btc, eth],
        )
        assert [(row["time"], row["symbol"], row["generation"]) for row in queued] == [
            (late, btc, 0)
        ]
        assert not await db.pool.fetchval(
            "SELECT 1 FROM feature_invalidations WHERE symbol=ANY($1::text[])",
            [btc, eth],
        )
        recent = await db.pool.fetch(
            "SELECT symbol,first_minute,last_minute FROM feature_invalidations_recent "
            "WHERE symbol=ANY($1::text[])",
            [btc, eth],
        )
        assert [
            (row["symbol"], row["first_minute"], row["last_minute"]) for row in recent
        ] == [(eth, late, late)]
        async with db.pool.acquire() as conn:
            await invalidate(conn, [liquidation(late, btc, "again")])
        assert (
            await db.pool.fetchval(
                "SELECT generation FROM liquidation_feature_invalidations "
                "WHERE symbol=$1 AND time=$2",
                btc,
                late,
            )
            == 1
        )
    finally:
        await clear(db, [btc, eth])
        await db.close()


def feature(symbol, minute):
    return (
        "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
        "age_seconds,source_flags,is_final) VALUES($1,$2,1,1,0,0,true)",
        minute,
        symbol,
    )


async def test_lane_recomputes_exact_rows_and_generation_cas_keeps_bumps():
    db = await database()
    symbol = "LIQLANE" + uuid4().hex.upper() + "-USDT-SWAP"
    other = "LIQRANGE" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    oldest = now - timedelta(minutes=40)
    middle = now - timedelta(minutes=35)
    newest = now - timedelta(minutes=30)
    try:
        for minute in (oldest, middle, newest):
            sql, *args = feature(symbol, minute)
            await db.pool.execute(sql, *args)
            await db.pool.execute(
                "INSERT INTO liquidation_feature_invalidations"
                "(time,symbol,generation) VALUES($1,$2,0)",
                minute,
                symbol,
            )
        sql, *args = feature(other, oldest)
        await db.pool.execute(sql, *args)
        await db.pool.execute(
            "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
            "VALUES($1,$2,$2)",
            other,
            oldest,
        )
        settings = db.settings.model_copy(
            update={"feature_max_calculations_per_tick": 1, "feature_concurrency": 1}
        )
        runtime = M2Runtime(db.pool, None, settings)
        runtime.instruments = AsyncMock(return_value={symbol: 1, other: 1})
        runtime.startup_cursor = runtime.startup_end = now

        async def bump(name, minute, _size):
            if (name, minute) == (symbol, oldest):
                await db.pool.execute(
                    "UPDATE liquidation_feature_invalidations "
                    "SET generation=generation+1 WHERE symbol=$1 AND time=$2",
                    name,
                    minute,
                )

        runtime.calculator.calculate = AsyncMock(side_effect=bump)
        await runtime.feature_tick()
        assert runtime.calculator.calculate.await_count == 1
        assert runtime.calculator.calculate.call_args.args[:2] == (symbol, oldest)
        kept = await db.pool.fetch(
            "SELECT time,generation FROM liquidation_feature_invalidations "
            "WHERE symbol=$1 ORDER BY time",
            symbol,
        )
        assert [(row["time"], row["generation"]) for row in kept] == [
            (oldest, 1),
            (middle, 0),
            (newest, 0),
        ]
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", other
            )
            == 1
        )
        runtime.settings = runtime.settings.model_copy(
            update={"feature_max_calculations_per_tick": 2}
        )
        runtime.calculator.calculate = AsyncMock()
        await runtime.feature_tick()
        left = await db.pool.fetch(
            "SELECT time FROM liquidation_feature_invalidations "
            "WHERE symbol=$1 ORDER BY time",
            symbol,
        )
        assert [row["time"] for row in left] == [newest]
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", other
            )
            == 1
        )
    finally:
        await clear(db, [symbol, other])
        await db.close()


async def test_liquidation_cleanup_drops_orphans_and_keeps_basis_cursor():
    db = await database()
    active = "LIQACT" + uuid4().hex.upper() + "-USDT-SWAP"
    removed = "LIQGONE" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    pending = now - timedelta(hours=2)
    orphan = now - timedelta(minutes=40)
    kept = now - timedelta(minutes=30)
    absent = now - timedelta(minutes=20)
    runtime = M2Runtime(db.pool, None, db.settings)
    try:
        for symbol, minute in ((active, orphan), (active, kept), (removed, absent)):
            sql, *args = feature(symbol, minute)
            await db.pool.execute(sql, *args)
            await db.pool.execute(
                "INSERT INTO liquidation_feature_invalidations"
                "(time,symbol,pending_since) VALUES($1,$2,$3)",
                minute,
                symbol,
                pending,
            )
        await db.pool.execute(
            "DELETE FROM market_features_1m WHERE time=$1 AND symbol=$2",
            orphan,
            active,
        )
        await db.pool.execute(
            "INSERT INTO basis_feature_invalidations(time,symbol,pending_since) "
            "VALUES($1,$2,$3)",
            kept,
            active,
            pending,
        )
        first = await runtime.maintain_liquidation_queue({active: 1}, limit=1)
        assert first["cleanup_scanned"] == first["cleanup_deleted"] == 1
        assert first["no_feature"] == 1 and first["not_in_catalog"] == 0
        second = await runtime.maintain_liquidation_queue({active: 1}, limit=1)
        assert second["cleanup_scanned"] == 1 and second["cleanup_deleted"] == 0
        third = await runtime.maintain_liquidation_queue({active: 1}, limit=1)
        assert third["cleanup_deleted"] == 0 and third["not_in_catalog"] == 0
        await db.pool.execute(
            "UPDATE liquidation_feature_invalidations SET pending_since=$1 "
            "WHERE symbol=$2",
            now - timedelta(hours=25),
            removed,
        )
        runtime.liquidation_cleanup_cursor = None
        aged = await runtime.maintain_liquidation_queue({active: 1})
        assert aged["not_in_catalog"] == aged["cleanup_deleted"] == 1
        assert aged["no_feature"] == 0
        rows = await db.pool.fetch(
            "SELECT time,symbol FROM liquidation_feature_invalidations "
            "WHERE symbol=ANY($1::text[]) ORDER BY time",
            [active, removed],
        )
        assert [(row["time"], row["symbol"]) for row in rows] == [(kept, active)]
        assert runtime.basis_cleanup_cursor is None
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM basis_feature_invalidations WHERE symbol=$1",
                active,
            )
            == 1
        )
        await db.pool.execute(
            "UPDATE liquidation_feature_invalidations SET pending_since=$1 "
            "WHERE symbol=$2",
            now - timedelta(hours=25),
            active,
        )
        runtime.liquidation_cleanup_cursor = None
        last = await runtime.maintain_liquidation_queue({})
        assert last["queue_size"] == 1 and last["cleanup_deleted"] == 0
        assert last["not_in_catalog"] == 0
        await db.pool.execute("DELETE FROM market_features_1m WHERE symbol=$1", active)
        runtime.liquidation_cleanup_cursor = None
        last = await runtime.maintain_liquidation_queue({})
        assert last["queue_size"] == 0 and last["no_feature"] == 1
        assert last["not_in_catalog"] == 0
        assert runtime.basis_cleanup_cursor is None
    finally:
        await clear(db, [active, removed])
        await db.close()

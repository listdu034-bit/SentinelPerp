"""Disposable DB: a late liquidation queues one existing feature minute."""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from test_basis_feature_integration import clear, database

from backend.features.invalidation import invalidate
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

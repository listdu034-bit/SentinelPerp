"""Actual Timescale migration, recovery and receipt-time observation versions."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from backend.collector.long_short import LongShortCollector
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


async def test_migration_all_metrics_conflict_and_restart_recovery():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    await db.connect()
    symbol = "RATIO" + uuid4().hex.upper() + "-USDT-SWAP"
    stamp = datetime.fromtimestamp(
        int(datetime.now(timezone.utc).timestamp()) // 300 * 300, timezone.utc
    )
    old = stamp - timedelta(minutes=30)
    sql = Path("scripts/migrate_long_short.sql").read_text()
    try:
        async with db.pool.acquire() as conn:
            await conn.execute(sql)
            await conn.execute(sql)
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema='public' "
                "AND hypertable_name='long_short_ratios'"
            )
            == 1
        )
        calls = []

        def response(path):
            calls.append(path)
            return [
                [
                    str(int((stamp - timedelta(minutes=5 * i)).timestamp() * 1000)),
                    "1.1234567890123456789",
                ]
                for i in range(7)
            ]

        rest = SimpleNamespace(
            get=AsyncMock(side_effect=response),
            pacer=SimpleNamespace(counts={"rate_limits": 0}),
        )
        owner = LongShortCollector(db, rest, lambda: {symbol})
        await owner.round()
        assert owner.status()["rows"] == 21
        # Same owner suppresses equal values without another INSERT.
        await owner.round()
        assert owner.status()["rows"] == 21 and owner.status()["duplicates"] == 21
        rest.get.side_effect = lambda path: [[str(int(stamp.timestamp() * 1000)), "9"]]
        await owner.round()
        assert owner.status()["rows"] == 24
        # A return to the prior value is another observation, not a duplicate.
        rest.get.side_effect = lambda path: [
            [str(int(stamp.timestamp() * 1000)), "1.1234567890123456789"]
        ]
        await owner.round()
        assert owner.status()["rows"] == 27
        versions = await db.pool.fetch(
            "SELECT ratio,receipt_timestamp FROM long_short_ratios "
            "WHERE symbol=$1 AND time=$2 AND metric='all_accounts' "
            "ORDER BY receipt_timestamp",
            symbol,
            stamp,
        )
        assert len(versions) == 3
        for version in versions:
            selected = await db.pool.fetchrow(
                "SELECT ratio,receipt_timestamp FROM long_short_ratios "
                "WHERE symbol=$1 AND time=$2 AND metric='all_accounts' "
                "AND receipt_timestamp <= $3 ORDER BY receipt_timestamp DESC LIMIT 1",
                symbol,
                stamp,
                version["receipt_timestamp"],
            )
            assert dict(selected) == dict(version)
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE symbol=$1 "
                "AND receipt_timestamp < $2",
                symbol,
                versions[0]["receipt_timestamp"],
            )
            == 0
        )
        # Restart does not load ratios: equal points with a fresh receipt are kept.
        restarted = LongShortCollector(db, rest, lambda: {symbol})
        await restarted.round()
        assert restarted.status()["rows"] == 3 and not restarted.status()["duplicates"]
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE symbol=$1 AND time=$2",
                symbol,
                stamp,
            )
            == 12
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE symbol=$1 "
                "AND time=$2 AND metric='top_positions'",
                symbol,
                stamp,
            )
            == 4
        )
        assert all("limit=" in c for c in calls)
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
            )
            == 0
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE symbol=$1 AND time=$2",
                symbol,
                old,
            )
            == 3
        )
    finally:
        await db.pool.execute("DELETE FROM long_short_ratios WHERE symbol=$1", symbol)
        await db.close()

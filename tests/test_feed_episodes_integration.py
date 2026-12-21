"""Feed episode rows on a disposable Timescale database."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable TimescaleDB required"
)
ROOT = Path(__file__).parents[1]
MIGRATION = ROOT / "scripts/migrate_feed_episodes.sql"


async def test_insert_feed_episode_round_trips_and_repeats_are_noops():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    process = "episodes-" + uuid4().hex
    started = datetime(2026, 12, 3, 18, 30, tzinfo=timezone.utc)
    sql = MIGRATION.read_text()
    try:
        await db.connect()
        async with db.pool.acquire() as conn:
            await conn.execute(sql)
            await conn.execute(sql)
        lag = {
            "started_at": started,
            "ended_at": started + timedelta(seconds=12.5),
            "kind": "lag",
            "process": process,
            "label": "wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/100",
            "channels": ["trades"],
            "duration_seconds": 12.5,
            "max_lag_seconds": 38.0,
            "frames": 7,
            "catchup_frames": 3,
            "symbols_sample": ["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
            "first_symbol": "BTC-USDT-SWAP",
            "reason": None,
        }
        await db.insert_feed_episode(lag)
        await db.insert_feed_episode(dict(lag, duration_seconds=99, max_lag_seconds=1))
        stored = await db.pool.fetchrow(
            "SELECT * FROM feed_episodes WHERE process=$1 AND kind='lag'",
            process,
        )
        assert stored["started_at"] == started
        assert stored["ended_at"] == started + timedelta(seconds=12.5)
        assert stored["duration_seconds"] == 12.5
        assert stored["max_lag_seconds"] == 38.0
        assert stored["frames"] == 7
        assert stored["catchup_frames"] == 3
        assert list(stored["channels"]) == ["trades"]
        assert list(stored["symbols_sample"]) == ["BTC-USDT-SWAP", "ETH-USDT-SWAP"]
        assert stored["first_symbol"] == "BTC-USDT-SWAP"
        assert stored["reason"] is None
        assert stored["recorded_at"] is not None

        stall_at = started + timedelta(minutes=1)
        await db.insert_feed_episode(
            {
                "started_at": stall_at,
                "ended_at": stall_at + timedelta(seconds=8),
                "kind": "stall",
                "process": process,
                "label": lag["label"],
                "channels": ["trades"],
                "duration_seconds": 8.0,
                "max_lag_seconds": None,
                "frames": None,
                "catchup_frames": None,
                "symbols_sample": None,
                "first_symbol": None,
                "reason": "reconnect",
            }
        )
        quiet = await db.pool.fetchrow(
            "SELECT max_lag_seconds, frames, catchup_frames, symbols_sample, "
            "first_symbol, reason FROM feed_episodes "
            "WHERE process=$1 AND kind='stall'",
            process,
        )
        assert quiet["max_lag_seconds"] is None
        assert quiet["frames"] is None
        assert quiet["catchup_frames"] is None
        assert quiet["symbols_sample"] is None
        assert quiet["first_symbol"] is None
        assert quiet["reason"] == "reconnect"
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feed_episodes WHERE process=$1", process
            )
            == 2
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema='public' AND hypertable_name='feed_episodes'"
            )
            == 1
        )
        assert await db.pool.fetchval(
            "SELECT time_interval FROM timescaledb_information.dimensions "
            "WHERE hypertable_schema='public' AND hypertable_name='feed_episodes'"
        ) == timedelta(days=30)
        assert await db.pool.fetchval(
            "SELECT (config->>'drop_after')::interval "
            "FROM timescaledb_information.jobs "
            "WHERE hypertable_schema='public' AND hypertable_name='feed_episodes' "
            "AND proc_name='policy_retention'"
        ) == timedelta(days=180)
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs "
                "WHERE hypertable_schema='public' AND hypertable_name='feed_episodes' "
                "AND proc_name='policy_retention'"
            )
            == 1
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM pg_indexes "
                "WHERE schemaname='public' AND tablename='feed_episodes' "
                "AND indexname='idx_feed_episodes_process_started'"
            )
            == 1
        )
        key = await db.pool.fetchval(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid='feed_episodes'::regclass AND contype='p'"
        )
        assert key == "PRIMARY KEY (started_at, process, label, kind)"
    finally:
        if db.pool is not None:
            if await db.pool.fetchval("SELECT to_regclass('public.feed_episodes')"):
                await db.pool.execute(
                    "DELETE FROM feed_episodes WHERE process=$1", process
                )
        await db.close()

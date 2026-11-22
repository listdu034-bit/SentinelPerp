"""Upgrade a main-schema database while an old book writer is connected."""

import asyncio
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import pytest

from backend.collector.book_rest import BookPacer, BookRestSampler
from backend.config.settings import Settings
from backend.features.calculator import MarketFeatureCalculator
from backend.storage.models import OrderBookSnapshot
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)
ROOT = Path(__file__).parents[1]


async def test_book_upgrade_old_writer_lock_timeout_and_real_lookbacks():
    dsn = os.environ["TEST_DATABASE_URL"]
    name = "book_upgrade_" + uuid4().hex
    admin = await asyncpg.connect(dsn)
    connections = []
    pool = task = upgrade = None
    release, stop, ready = asyncio.Event(), asyncio.Event(), asyncio.Event()
    report = {}
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        setup = await asyncpg.connect(dsn, database=name)
        connections.append(setup)
        # This is the actual main script, not a hand-written legacy table shape.
        legacy = subprocess.check_output(
            ["git", "show", "96d24da^:scripts/init_db.sql"], cwd=ROOT, text=True
        )
        report["main_revision"] = subprocess.check_output(
            ["git", "rev-parse", "96d24da^"], cwd=ROOT, text=True
        ).strip()
        assert "book_timestamp" not in legacy
        await setup.execute(legacy)
        await setup.execute((ROOT / "scripts/migrate_m2.sql").read_text())
        exists_sql = (
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='orderbook_snapshots' "
            "AND column_name='book_timestamp')"
        )
        assert not await setup.fetchval(exists_sql)
        minute = datetime.now(timezone.utc).replace(
            second=0, microsecond=0
        ) - timedelta(minutes=10)
        previous = minute - timedelta(microseconds=1)
        end = minute + timedelta(minutes=1)
        old_sql = (
            "INSERT INTO orderbook_snapshots(time,symbol,receipt_timestamp,bids,asks) "
            "VALUES($1,$2,$1,'[[99,2]]','[[101,3]]')"
        )
        await setup.execute(old_sql, previous, "BTC-USDT-SWAP")
        before = await setup.fetchrow(
            "SELECT * FROM orderbook_snapshots WHERE symbol='BTC-USDT-SWAP'"
        )
        writer = await asyncpg.connect(dsn, database=name)
        migration = await asyncpg.connect(
            dsn, database=name, server_settings={"application_name": name}
        )
        connections.extend([writer, migration])
        migration_sql = (ROOT / "scripts/migrate_book_close.sql").read_text()
        writes = []

        async def old_writer():
            async with writer.transaction():
                await writer.execute(old_sql, minute, "WRITE-USDT-SWAP")
                ready.set()
                await release.wait()
            writes.append(minute)
            while not stop.is_set():
                timestamp = minute + timedelta(microseconds=len(writes))
                await writer.execute(old_sql, timestamp, "WRITE-USDT-SWAP")
                writes.append(timestamp)
                await asyncio.sleep(0.02)

        task = asyncio.create_task(old_writer())
        await asyncio.wait_for(ready.wait(), 5)
        began = monotonic()
        with pytest.raises(asyncpg.LockNotAvailableError, match="lock timeout"):
            await migration.execute(migration_sql)
        elapsed = monotonic() - began
        # The SQL lock timeout is exactly 2s; allow scheduling/CPU quota overhead.
        assert 1.9 <= elapsed < 3.5
        report["lock_timeout_seconds"] = elapsed
        assert not release.is_set() and not task.done()
        assert not await setup.fetchval(exists_sql)
        with pytest.raises(asyncpg.InFailedSQLTransactionError):
            await migration.fetchval("SELECT 1")
        await migration.execute("ROLLBACK")
        assert not migration.is_in_transaction()
        assert await migration.fetchval("SELECT 1") == 1
        assert not await setup.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND NOT granted)",
            migration.get_server_pid(),
        )
        report["timeout_left_no_column_or_queued_lock"] = True
        report["connection_reusable_after_rollback"] = True

        began = monotonic()
        upgrade = asyncio.create_task(migration.execute(migration_sql))
        for _ in range(100):
            waiting = await setup.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                "WHERE pid=$1 AND wait_event_type='Lock')",
                migration.get_server_pid(),
            )
            if waiting:
                break
            await asyncio.sleep(0.01)
        assert waiting
        release.set()
        await upgrade
        report["migration_seconds"] = monotonic() - began
        assert not task.done()
        began = monotonic()
        await migration.execute(migration_sql)
        report["repeat_seconds"] = monotonic() - began
        assert not task.done()
        # Let the old omitted-column INSERT commit again after both migrations.
        before_writes = len(writes)
        for _ in range(100):
            if len(writes) > before_writes:
                break
            await asyncio.sleep(0.01)
        assert len(writes) > before_writes
        stop.set()
        await task
        assert await setup.fetchval(exists_sql)
        after = dict(
            await setup.fetchrow(
                "SELECT * FROM orderbook_snapshots WHERE symbol='BTC-USDT-SWAP'"
            )
        )
        assert after.pop("book_timestamp") is None
        assert after == dict(before)
        writer_rows = await setup.fetchval(
            "SELECT count(*) FROM orderbook_snapshots "
            "WHERE symbol='WRITE-USDT-SWAP' AND book_timestamp IS NULL"
        )
        assert writer_rows == len(writes)
        report["old_writer_rows"] = writer_rows
        report["old_writer_errors"] = 0
        report["old_rows_unchanged_and_null"] = True

        pool = await asyncpg.create_pool(dsn, database=name, min_size=1, max_size=3)
        database = TimescaleClient(Settings(_env_file=None))
        database.pool = pool
        new_rows = [
            OrderBookSnapshot(
                time=previous,
                receipt_timestamp=minute + timedelta(seconds=1),
                book_timestamp=minute - timedelta(milliseconds=123),
                symbol="ETH-USDT-SWAP",
                bids=[(99, 2)],
                asks=[(101, 3)],
            ),
            OrderBookSnapshot(
                time=end - timedelta(microseconds=1),
                receipt_timestamp=end + timedelta(seconds=1),
                book_timestamp=end - timedelta(seconds=30),
                symbol="SOL-USDT-SWAP",
                bids=[(99, 2)],
                asks=[(101, 3)],
            ),
        ]
        await setup.execute((ROOT / "scripts/migrate_book_band_depth.sql").read_text())
        # Production upgrades the queue schema before deploying the new writer.
        await setup.execute(
            (ROOT / "scripts/migrate_feature_invalidation_recent.sql").read_text()
        )
        await database.insert_batch(new_rows)
        assert database.inserted_rows == 2
        for row in new_rows:
            assert (
                await setup.fetchval(
                    "SELECT book_timestamp FROM orderbook_snapshots WHERE symbol=$1",
                    row.symbol,
                )
                == row.book_timestamp
            )
        # A rejected current-minute response cannot revive the previous REST row.
        rest = SimpleNamespace(
            pacer=BookPacer(),
            get=AsyncMock(
                return_value=[
                    {
                        "ts": str(
                            int((end + timedelta(milliseconds=1)).timestamp() * 1000)
                        ),
                        "bids": [["99", "2"]],
                        "asks": [["101", "3"]],
                    }
                ]
            ),
        )
        publish = AsyncMock()
        sampler = BookRestSampler(rest, lambda: {"ETH-USDT-SWAP"}, publish)
        with patch(
            "backend.collector.book_rest.time", return_value=end.timestamp() - 1
        ):
            await sampler.sweep(end.timestamp())
        assert sampler.counts["after_close"] == 2
        publish.assert_not_awaited()
        # Current calculator also reads the separately deployed raw ratio table.
        await setup.execute((ROOT / "scripts/migrate_long_short.sql").read_text())
        await setup.execute(
            (ROOT / "scripts/migrate_mark_index_candles.sql").read_text()
        )
        await setup.execute((ROOT / "scripts/migrate_basis_feature.sql").read_text())
        await setup.execute((ROOT / "scripts/migrate_collection_modes.sql").read_text())
        calculator = MarketFeatureCalculator(pool)
        legacy_feature = await calculator.calculate("BTC-USDT-SWAP", minute, 0.01)
        new_previous = await calculator.calculate("ETH-USDT-SWAP", minute, 0.01)
        new_own_minute = await calculator.calculate(
            "ETH-USDT-SWAP", minute - timedelta(minutes=1), 0.01
        )
        new_current = await calculator.calculate("SOL-USDT-SWAP", minute, 0.01)
        new_next = await calculator.calculate("SOL-USDT-SWAP", end, 0.01)
        assert legacy_feature.obi is not None and legacy_feature.spread_bps == 200
        assert new_previous.obi is None and new_previous.spread_bps is None
        assert new_own_minute.obi == legacy_feature.obi
        assert new_current.obi == legacy_feature.obi
        assert new_next.obi is None and new_next.spread_bps is None
        report["calculator"] = {
            "legacy_previous_minute_read": True,
            "rest_previous_minute_excluded": True,
            "rest_current_minute_read": True,
            "rest_next_minute_not_carried": True,
            "actual_source_timestamps_preserved": True,
        }
        if os.getenv("BOOK_DB_REPORT"):
            Path(os.environ["BOOK_DB_REPORT"]).write_text(json.dumps(report, indent=2))
        print("BOOK_REST_MIGRATION", json.dumps(report, sort_keys=True))
    finally:
        release.set()
        stop.set()
        for pending in (task, upgrade):
            if pending is not None and not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
        if pool:
            await pool.close()
        for connection in reversed(connections):
            await connection.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


@pytest.mark.parametrize(
    "bids,asks,reason",
    [
        ([[str(99 - i), "1"] for i in range(21)], [["101", "1"]], "level_count"),
        (
            [[str(99 - i), "1"] for i in range(20)] + [["NaN", "1"]],
            [["101", "1"]],
            "nonfinite",
        ),
    ],
)
async def test_band_invalid_raw_rows_are_durable(bids, asks, reason):
    symbol = "BAND" + uuid4().hex.upper() + "-USDT-SWAP"
    database = TimescaleClient(
        Settings(
            _env_file=None, database_url=os.environ["TEST_DATABASE_URL"], db_pool_size=3
        )
    )
    await database.connect()
    close = datetime.now(timezone.utc).timestamp() + 1
    rest = SimpleNamespace(
        get=AsyncMock(
            return_value=[dict(ts=str(int((close - 1) * 1000)), bids=bids, asks=asks)]
        ),
        pacer=BookPacer(),
    )

    async def publish(event):
        await database.insert_batch([event])

    sampler = BookRestSampler(
        rest, lambda: {symbol}, publish, depth_sz=20 if reason == "level_count" else 400
    )
    try:
        with patch("backend.collector.book_rest.time", return_value=close - 0.5):
            await sampler.sweep(close)
        await sampler.close()  # Admission is owned outside the HTTP sweep.
        row = await database.pool.fetchrow(
            "SELECT * FROM orderbook_snapshots WHERE symbol=$1", symbol
        )
        assert row is not None
        assert json.loads(row["bids"]) == bids[:20]
        assert json.loads(row["asks"]) == asks
        assert row["mid"] is row["bid_qty_px_10bps"] is None
        assert row["depth_source"] == (
            "books:20" if reason == "level_count" else "books:400"
        )
        assert sampler.status()["band_invalid"] == {reason: 1}
        assert rest.get.await_count == 1
    finally:
        await database.pool.execute(
            "DELETE FROM orderbook_snapshots WHERE symbol=$1", symbol
        )
        await database.close()

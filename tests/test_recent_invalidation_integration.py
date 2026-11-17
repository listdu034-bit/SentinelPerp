"""Disposable CI database only: range split, generation CAS and lossless rollback."""

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.features.invalidation import acknowledge_range, split_ranges, upsert_ranges

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable TimescaleDB required"
)
MINUTE = timedelta(minutes=1)
SYMBOL = "LANE-USDT-SWAP"
MIGRATE = Path("scripts/migrate_feature_invalidation_recent.sql")
ROLLBACK = Path("scripts/rollback_feature_invalidation_recent.sql")


@pytest.fixture
async def lane_db():
    url = os.environ["TEST_DATABASE_URL"]
    schema = "recent_lane_" + uuid4().hex
    admin = await asyncpg.connect(url)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    for table in ("feature_invalidations", "market_features_1m"):
        await admin.execute(
            f'CREATE TABLE "{schema}".{table} (LIKE public.{table} INCLUDING ALL)'
        )
    pool = await asyncpg.create_pool(
        url,
        min_size=1,
        max_size=4,
        server_settings={"search_path": schema + ",public"},
    )
    await pool.execute(MIGRATE.read_text())
    try:
        yield pool, schema
    finally:
        await pool.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


async def seed(pool, first, last):
    await pool.execute(
        "INSERT INTO market_features_1m(time,symbol,coverage,quality,age_seconds,"
        "source_flags) SELECT m,$1,1,1,0,0 FROM generate_series("
        "$2::timestamptz,$3::timestamptz,interval '1 minute') m "
        "ON CONFLICT DO NOTHING",
        SYMBOL,
        first,
        last,
    )


@pytest.mark.parametrize("offset", [-120, -30, 0])
async def test_split_upserts_intersect_existing_rows_in_both_lanes(lane_db, offset):
    pool, _ = lane_db
    boundary = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    first = boundary + offset * MINUTE
    last = first + 59 * MINUTE
    # Endpoints are intentionally absent; intersection must shrink the queued range.
    await seed(pool, first + MINUTE, last - MINUTE)
    history, recent = split_ranges({SYMBOL: (first, last)}, boundary)
    async with pool.acquire() as db:
        async with db.transaction():
            await upsert_ranges(db, "feature_invalidations", history)
            await upsert_ranges(db, "feature_invalidations_recent", recent)
    for table, ranges in [
        ("feature_invalidations", history),
        ("feature_invalidations_recent", recent),
    ]:
        row = await pool.fetchrow(f"SELECT * FROM {table}")
        if not ranges:
            assert row is None
        else:
            left, right = ranges[SYMBOL]
            assert row["first_minute"] == max(left, first + MINUTE)
            assert row["last_minute"] == min(right, last - MINUTE)
            assert row["generation"] == 0
    async with pool.acquire() as db:
        await upsert_ranges(
            db, "feature_invalidations_recent", {"NOFEATURE-USDT-SWAP": (first, last)}
        )
    assert not await pool.fetchval(
        "SELECT 1 FROM feature_invalidations_recent WHERE symbol='NOFEATURE-USDT-SWAP'"
    )


@pytest.mark.parametrize(
    "table", ["feature_invalidations", "feature_invalidations_recent"]
)
async def test_merge_head_fence_and_tail_cas_are_identical_in_both_lanes(
    lane_db,
    table,
):
    pool, _ = lane_db
    first = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        days=1
    )
    await seed(pool, first, first + 180 * MINUTE)
    async with pool.acquire() as db:
        await upsert_ranges(db, table, {SYMBOL: (first, first + 119 * MINUTE)})
        before = await db.fetchrow(f"SELECT * FROM {table}")
        await upsert_ranges(db, table, {SYMBOL: (first + 150 * MINUTE,) * 2})
        assert await db.fetchval(f"SELECT generation FROM {table}") == 0
        await acknowledge_range(db, before, first + 59 * MINUTE, table)
        assert (
            await db.fetchval(f"SELECT first_minute FROM {table}")
            == first + 60 * MINUTE
        )
        selected = await db.fetchrow(f"SELECT * FROM {table}")
        await upsert_ranges(db, table, {SYMBOL: (first + 61 * MINUTE,) * 2})
        await acknowledge_range(db, selected, first + 119 * MINUTE, table)
        assert (
            await db.fetchval(f"SELECT first_minute FROM {table}")
            == first + 60 * MINUTE
        )
        assert await db.fetchval(f"SELECT generation FROM {table}") == 1


@asynccontextmanager
async def split_script(db, boundary):
    # Execute the actual SQL body, replacing only psql's boundary binding. CI's
    # generic roundtrip runner separately exercises the additive migrate/rollback.
    raw = Path("scripts/split_feature_invalidations.sql").read_text()
    body = "CREATE TEMP TABLE" + raw.split("CREATE TEMP TABLE", 1)[1]
    body = body.rsplit("COMMIT;", 1)[0]
    body = body.replace(":'boundary'", "'" + boundary.isoformat() + "'")
    async with db.transaction():
        await db.execute(body)
        yield


@pytest.mark.parametrize("cross_boundary_ack", [False, True])
async def test_manual_split_preserves_an_already_selected_history_prefix_cas(
    lane_db, cross_boundary_ack
):
    pool, _ = lane_db
    boundary = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    first, last = boundary - 30 * MINUTE, boundary + 30 * MINUTE
    await pool.execute(
        "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
        "VALUES($1,$2,$3)",
        SYMBOL,
        first,
        last,
    )
    before = await pool.fetchrow("SELECT * FROM feature_invalidations")
    async with pool.acquire() as db:
        async with split_script(db, boundary):
            pass
    history = await pool.fetchrow("SELECT * FROM feature_invalidations")
    recent = await pool.fetchrow("SELECT * FROM feature_invalidations_recent")
    assert history["first_minute"] == first
    assert history["generation"] == before["generation"]
    assert history["last_minute"] == boundary - MINUTE
    assert recent["first_minute"] == boundary and recent["last_minute"] == last
    assert recent["pending_since"] == before["pending_since"]
    stop = boundary + 10 * MINUTE if cross_boundary_ack else boundary - 10 * MINUTE
    async with pool.acquire() as db:
        await acknowledge_range(db, before, stop)
    if cross_boundary_ack:
        assert not await pool.fetchval("SELECT 1 FROM feature_invalidations")
    else:
        assert (
            await pool.fetchval("SELECT first_minute FROM feature_invalidations")
            == stop + MINUTE
        )
    # The copied recent tail remains queued regardless of an in-flight history ack.
    queued = await pool.fetchrow("SELECT * FROM feature_invalidations_recent")
    assert dict(queued) == dict(recent)
    async with pool.acquire() as db:
        async with split_script(db, boundary):
            pass
    queued = await pool.fetchrow("SELECT * FROM feature_invalidations_recent")
    assert dict(queued) == dict(recent)


async def test_all_recent_manual_split_and_lossless_migration_roundtrip(lane_db):
    pool, schema = lane_db
    boundary = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    await pool.execute(
        "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
        "VALUES($1,$2,$3)",
        SYMBOL,
        boundary,
        boundary + MINUTE,
    )
    async with pool.acquire() as db:
        async with split_script(db, boundary):
            pass
    assert not await pool.fetchval("SELECT 1 FROM feature_invalidations")
    await pool.execute(MIGRATE.read_text())  # Additive idempotence.
    await pool.execute(ROLLBACK.read_text())
    assert await pool.fetchval("SELECT count(*) FROM feature_invalidations") == 1
    assert (
        await pool.fetchval("SELECT first_minute FROM feature_invalidations")
        == boundary
    )
    assert (
        await pool.fetchval("SELECT last_minute FROM feature_invalidations")
        == boundary + MINUTE
    )
    await pool.execute(MIGRATE.read_text())
    assert await pool.fetchval("SELECT count(*) FROM feature_invalidations_recent") == 0
    columns = await pool.fetch(
        "SELECT table_name,column_name,data_type,is_nullable,column_default "
        "FROM information_schema.columns WHERE table_schema=$1 "
        "AND table_name IN ('feature_invalidations','feature_invalidations_recent') "
        "ORDER BY table_name,ordinal_position",
        schema,
    )
    history = [
        tuple(row)[1:]
        for row in columns
        if row["table_name"] == "feature_invalidations"
    ]
    recent = [
        tuple(row)[1:]
        for row in columns
        if row["table_name"] == "feature_invalidations_recent"
    ]
    assert history == recent


async def test_rollback_merges_existing_history_and_preserves_oldest_pending(lane_db):
    pool, _ = lane_db
    boundary = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    oldest = boundary - timedelta(days=2)
    await pool.execute(
        "INSERT INTO feature_invalidations VALUES($1,$2,$3,7,$4)",
        SYMBOL,
        boundary - 10 * MINUTE,
        boundary - 6 * MINUTE,
        boundary - timedelta(days=1),
    )
    await pool.execute(
        "INSERT INTO feature_invalidations_recent VALUES($1,$2,$3,2,$4)",
        SYMBOL,
        boundary - 8 * MINUTE,
        boundary + 5 * MINUTE,
        oldest,
    )
    await pool.execute(ROLLBACK.read_text())
    row = await pool.fetchrow("SELECT * FROM feature_invalidations")
    assert row["first_minute"] == boundary - 10 * MINUTE
    assert row["last_minute"] == boundary + 5 * MINUTE
    assert row["pending_since"] == oldest and row["generation"] == 8
    await pool.execute(MIGRATE.read_text())

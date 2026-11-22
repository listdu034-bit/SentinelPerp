"""Fresh schema, real old/new writers and reversible metadata-only retirement."""

import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.features.calculator import MarketFeatureCalculator

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
ROOT = Path(__file__).parents[1]
# M2 dependencies first; collection intent follows OI retirement, as in CI.
MIGRATIONS = [
    "init_db.sql",
    "migrate_m2.sql",
    "migrate_mark_index_prices.sql",
    "migrate_trade_repair.sql",
    "migrate_liquidations_unique.sql",
    "migrate_feature_invalidations.sql",
    "migrate_invalidation_pending_since.sql",
    "migrate_book_close.sql",
    "migrate_source_status.sql",
    "migrate_long_short.sql",
    "migrate_long_short_features.sql",
    "migrate_mark_index_candles.sql",
    "migrate_basis_feature.sql",
    "migrate_book_band_depth.sql",
    "migrate_obi_10bps_feature.sql",
    "migrate_cvd_rollup.sql",
    "migrate_retire_oi_direction.sql",
    "migrate_collection_modes.sql",
]


async def test_fresh_schema_new_writer_old_schema_drop_and_rollback():
    admin = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    name = "retire_oi_" + uuid4().hex
    db = pool = None
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"], database=name)
        # Fresh init + m2 never create the column, even before the retirement DDL.
        for file in MIGRATIONS[:2]:
            await db.execute((ROOT / "scripts" / file).read_text())
        exists = (
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='market_features_1m' "
            "AND column_name='oi_direction')"
        )
        assert not await db.fetchval(exists)
        for file in MIGRATIONS[2:]:
            await db.execute((ROOT / "scripts" / file).read_text())
        assert not await db.fetchval(exists)
        rollback = (ROOT / "scripts/rollback_retire_oi_direction.sql").read_text()
        upgrade = (ROOT / "scripts/migrate_retire_oi_direction.sql").read_text()
        await db.execute(rollback)
        await db.execute(rollback)
        assert await db.fetchval(exists)
        stamp = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
            hours=2
        )
        symbol = "RETIRED-USDT-SWAP"
        pool = await asyncpg.create_pool(
            os.environ["TEST_DATABASE_URL"], database=name, min_size=1, max_size=2
        )
        new = await MarketFeatureCalculator(pool).calculate(symbol, stamp, 1)
        row = dict(
            await db.fetchrow(
                "SELECT * FROM market_features_1m WHERE time=$1 AND symbol=$2",
                stamp,
                symbol,
            )
        )
        assert row["oi_direction"] is None and "oi_direction" not in new.model_dump()
        # Load the exact pre-retirement model: its columns reproduce the old
        # calculator's named INSERT, rather than assuming incompatibility.
        ns = {"__name__": "retire_oi_old_model"}
        source = subprocess.check_output(
            ["git", "show", "558b79a:backend/features/models.py"], cwd=ROOT, text=True
        )
        exec(compile(source, "558b79a:models.py", "exec"), ns)
        old = ns["MarketFeature1Min"](
            time=stamp + timedelta(minutes=1),
            symbol=symbol,
            coverage=0,
            quality=0,
            age_seconds=600,
            source_flags=0,
            oi_direction="long_build",
        ).model_dump()
        columns = list(old)
        insert = (
            "INSERT INTO market_features_1m ("
            + ",".join(columns)
            + ") VALUES ("
            + ",".join(f"${i + 1}" for i in range(len(columns)))
            + ")"
        )
        # System-column subqueries segfault on TimescaleDB 2.17.2-pg15.
        files = (
            "SELECT c.oid,c.relfilenode FROM pg_class c WHERE c.oid IN "
            "(SELECT show_chunks('market_features_1m')::oid) ORDER BY c.oid"
        )
        before = await db.fetch(files)
        await db.execute(upgrade)
        await db.execute(upgrade)
        assert await db.fetch(files) == before  # No chunk rewrite.
        after = dict(
            await db.fetchrow(
                "SELECT * FROM market_features_1m WHERE time=$1 AND symbol=$2",
                stamp,
                symbol,
            )
        )
        assert after == {k: v for k, v in row.items() if k != "oi_direction"}
        assert not await db.fetchval(exists)
        with pytest.raises(asyncpg.UndefinedColumnError):
            await db.execute(insert, *old.values())
        await db.execute(rollback)
        await db.execute(rollback)
        await db.execute(insert, *old.values())
        assert (
            await db.fetchval(
                "SELECT oi_direction FROM market_features_1m "
                "WHERE time=$1 AND symbol=$2",
                old["time"],
                symbol,
            )
            == "long_build"
        )
        await db.execute(upgrade)
        assert await db.fetchval("SELECT count(*) FROM market_features_1m") == 2
    finally:
        if pool:
            await pool.close()
        if db:
            await db.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()

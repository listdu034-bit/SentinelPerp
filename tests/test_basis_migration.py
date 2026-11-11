"""Online nullable DDL on actual Timescale compressed chunks and old API schema."""

import asyncio
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from pydantic import ValidationError

from backend.features.models import MarketFeature1Min

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
ROOT = Path(__file__).parents[1]
COLUMNS = ["mark_close", "index_close", "basis_mark_index_bps", "basis_status"]


async def test_basis_ddl_online_compressed_metadata_rollback_and_old_api():
    url = os.environ["TEST_DATABASE_URL"]
    name = "basis_ddl_" + uuid4().hex
    admin = await asyncpg.connect(url)
    conns = []
    task = None
    ready, release, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        db = await asyncpg.connect(url, database=name)
        conns.append(db)
        for file in ["init_db.sql", "migrate_m2.sql"]:
            await db.execute(
                subprocess.check_output(
                    ["git", "show", "bd495ed:scripts/" + file], cwd=ROOT, text=True
                )
            )
        stamp = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
            days=15
        )
        await db.execute(
            "INSERT INTO market_features_1m(time,symbol,cover"
            "age,quality,age_seconds,source_flags,is_final,re"
            "vision_count) SELECT $1::timestamptz+i*interval "
            "'1 minute','META-USDT-SWAP',1,1,0,31,true,0 FROM"
            " generate_series(0,999) i",
            stamp,
        )
        writer = await asyncpg.connect(url, database=name)
        conns.append(writer)
        insert = (
            "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
            "age_seconds,source_flags) VALUES($1,'WRITE-USDT-SWAP',1,1,0,0)"
        )
        current = datetime.now(timezone.utc).replace(second=0, microsecond=0)

        async def write():
            async with writer.transaction():
                await writer.execute(insert, current)
                ready.set()
                await release.wait()
            i = 1
            while not stop.is_set():
                await writer.execute(insert, current + timedelta(seconds=i))
                i += 1
                await asyncio.sleep(0.02)

        task = asyncio.create_task(write())
        await ready.wait()
        upgrade = (ROOT / "scripts/migrate_basis_feature.sql").read_text()
        rollback = (ROOT / "scripts/rollback_basis_feature.sql").read_text()
        with pytest.raises(asyncpg.LockNotAvailableError):
            await db.execute(upgrade)
        await db.execute("ROLLBACK")
        release.set()
        await db.execute(upgrade)
        await db.execute(upgrade)
        await asyncio.sleep(0.05)
        stop.set()
        await task
        assert (
            await db.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE symbol='WRITE-USDT-SWAP'"
            )
            > 1
        )
        await db.execute(rollback)
        await db.execute(rollback)
        await db.execute(
            "ALTER TABLE market_features_1m SET (timescaledb."
            "compress,timescaledb.compress_segmentby='symbol'"
            ",timescaledb.compress_orderby='time')"
        )
        await db.execute(
            "SELECT compress_chunk(c) FROM show_chunks('marke"
            "t_features_1m',older_than=>interval '7 days') c"
        )
        assert (
            await db.fetchval(
                "SELECT count(*) FROM timescaledb_information.chu"
                "nks WHERE hypertable_name='market_features_1m' A"
                "ND is_compressed"
            )
            > 0
        )
        files_sql = """
WITH ids AS (SELECT id FROM _timescaledb_catalog.hypertable
 WHERE table_name='market_features_1m' UNION SELECT compressed_hypertable_id
 FROM _timescaledb_catalog.hypertable WHERE table_name='market_features_1m'),
rels AS (SELECT to_regclass(format('%I.%I',schema_name,table_name)) AS oid
 FROM _timescaledb_catalog.chunk WHERE hypertable_id IN (SELECT id FROM ids))
SELECT c.oid::bigint AS oid,c.relname,c.relfilenode::bigint AS filenode,
 pg_relation_size(c.oid) AS bytes FROM pg_class c
WHERE c.oid IN (SELECT oid FROM rels) OR c.oid IN
 (SELECT indexrelid FROM pg_index WHERE indrelid IN (SELECT oid FROM rels))
ORDER BY c.oid
"""
        before = [dict(r) for r in await db.fetch(files_sql)]
        await db.execute(upgrade)
        await db.execute(upgrade)
        after = [dict(r) for r in await db.fetch(files_sql)]
        assert before == after  # Same physical files AND bytes, compressed and plain.
        attrs = await db.fetch(
            "SELECT attname,attnotnull,atthasdef FROM pg_attr"
            "ibute WHERE attrelid='market_features_1m'::regcl"
            "ass AND attname=ANY($1::text[])",
            COLUMNS,
        )
        assert len(attrs) == 4 and all(
            not r["attnotnull"] and not r["atthasdef"] for r in attrs
        )
        row = dict(
            await db.fetchrow(
                "SELECT * FROM market_features_1m WHERE symbol='M"
                "ETA-USDT-SWAP' ORDER BY time LIMIT 1"
            )
        )
        assert all(row[k] is None for k in COLUMNS)
        assert (
            row["quality"] == 1
            and await db.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE symbol='META-USDT-SWAP'"
            )
            == 1000
        )
        source = subprocess.check_output(
            ["git", "show", "bd495ed:backend/features/models.py"], cwd=ROOT, text=True
        )
        ns = {"__name__": "basis_legacy_model"}
        exec(compile(source, "bd495ed:models.py", "exec"), ns)
        old = ns["MarketFeature1Min"]
        with pytest.raises(ValidationError) as error:
            old.model_validate(row)
        assert len(error.value.errors()) == 4 and all(
            e["type"] == "extra_forbidden" for e in error.value.errors()
        )
        # New API projects its model contract when reading a historical schema.
        MarketFeature1Min.model_validate(
            {k: v for k, v in row.items() if k in MarketFeature1Min.model_fields}
        )
        await db.execute(rollback)
        await db.execute(rollback)
        restored = dict(
            await db.fetchrow(
                "SELECT * FROM market_features_1m WHERE symbol='M"
                "ETA-USDT-SWAP' ORDER BY time LIMIT 1"
            )
        )
        old.model_validate(restored)
        await db.execute(upgrade)
        assert (
            await db.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE symbol='META-USDT-SWAP'"
            )
            == 1000
        )
        report = os.getenv("BASIS_MIGRATION_REPORT")
        if report:
            Path(report).write_text(
                json.dumps(
                    dict(
                        timescale_version=await db.fetchval(
                            "SELECT extversion FROM pg_extension WHERE extnam"
                            "e='timescaledb'"
                        ),
                        metadata_only=before == after,
                        relations=before,
                        rows_preserved=1000,
                        old_api_rejects=4,
                        compressed=True,
                    ),
                    indent=2,
                    default=str,
                )
            )
    finally:
        release.set()
        stop.set()
        if task:
            await asyncio.gather(task, return_exceptions=True)
        for conn in conns:
            await conn.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()

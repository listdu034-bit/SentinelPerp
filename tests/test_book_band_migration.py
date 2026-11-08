"Metadata-only nullable NUMERIC upgrade with a live legacy writer."

import asyncio
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
ROOT = Path(__file__).parents[1]
COLS = (
    ["mid"]
    + [f"{s}_qty_px_{b}bps" for s in ("bid", "ask") for b in (5, 10, 25)]
    + [
        "bid_covered_bps",
        "ask_covered_bps",
        "bid_exhausted",
        "ask_exhausted",
        "depth_source",
    ]
)


async def test_online_idempotent_compressed_metadata_and_rollback():
    url = os.environ["TEST_DATABASE_URL"]
    name = "band_ddl_" + uuid4().hex
    admin = await asyncpg.connect(url)
    conns = []
    task = None
    release = asyncio.Event()
    ready = asyncio.Event()
    stop = asyncio.Event()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        db = await asyncpg.connect(url, database=name)
        conns.append(db)
        await db.execute(
            subprocess.check_output(
                ["git", "show", "ac45b84:scripts/init_db.sql"], cwd=ROOT, text=True
            )
        )
        stamp = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
            days=2
        )
        await db.execute(
            (
                "INSERT INTO orderbook_snapshots(time,symbol,receipt_ti"
                "mestamp,bids,asks) SELECT $1::timestamptz+i*interval '"
                "1 second','META-USDT-SWAP',$1,'[[99,1]]','[[101,1]]' F"
                "ROM generate_series(0,999)i"
            ),
            stamp,
        )
        await db.execute(
            (
                "ALTER TABLE orderbook_snapshots SET (timescaledb.compr"
                "ess,timescaledb.compress_segmentby='symbol,exchange',t"
                "imescaledb.compress_orderby='time')"
            )
        )
        await db.execute(
            (
                "SELECT compress_chunk(c) FROM show_chunks('orderbook_s"
                "napshots',older_than=>interval '1 day')c"
            )
        )
        assert (
            await db.fetchval(
                (
                    "SELECT count(*) FROM timescaledb_information.chunks WH"
                    "ERE hypertable_name='orderbook_snapshots' AND is_compr"
                    "essed"
                )
            )
            > 0
        )
        writer = await asyncpg.connect(url, database=name)
        conns.append(writer)
        now = datetime.now(timezone.utc)
        insert = (
            "INSERT INTO orderbook_snapshots(time,symbol,receipt_ti"
            "mestamp,bids,asks) VALUES($1,'LIVE-USDT-SWAP',$1,'[[99"
            ",1]]','[[101,1]]')"
        )

        async def writing():
            async with writer.transaction():
                await writer.execute(insert, now)
                ready.set()
                await release.wait()
            i = 1
            while not stop.is_set():
                await writer.execute(insert, now + timedelta(seconds=i))
                i += 1
                await asyncio.sleep(0.02)

        task = asyncio.create_task(writing())
        await ready.wait()
        upgrade = (ROOT / "scripts/migrate_book_band_depth.sql").read_text()
        rollback = (ROOT / "scripts/rollback_book_band_depth.sql").read_text()
        with pytest.raises(asyncpg.LockNotAvailableError):
            await db.execute(upgrade)
        await db.execute("ROLLBACK")
        release.set()
        # Compare old compressed files, excluding the active writer's chunk.
        # The catalog's chunks do not carry time bounds; select the known old
        # raw chunk and its compression companion through their IDs instead.
        raw_chunk = await db.fetchval(
            (
                "SELECT format('%I.%I',chunk_schema,chunk_name) FROM ti"
                "mescaledb_information.chunks WHERE hypertable_name='or"
                "derbook_snapshots' AND is_compressed LIMIT 1"
            )
        )
        ids = await db.fetch(
            (
                "SELECT c.id,c.compressed_chunk_id FROM _timescaledb_ca"
                "talog.chunk c WHERE format('%I.%I',c.schema_name,c.tab"
                "le_name)=$1"
            ),
            raw_chunk,
        )
        files = """WITH rels AS (
 SELECT to_regclass(format('%I.%I',schema_name,table_name)) oid
 FROM _timescaledb_catalog.chunk WHERE id=ANY($1::int[]))
 SELECT c.oid::bigint,c.relname,c.relfilenode::bigint,pg_relation_size(c.oid) bytes
 FROM pg_class c WHERE c.oid IN(SELECT oid FROM rels) OR c.oid IN
 (SELECT indexrelid FROM pg_index WHERE indrelid IN(SELECT oid FROM rels))
 ORDER BY c.oid"""
        chunk_ids = [ids[0]["id"], ids[0]["compressed_chunk_id"]]
        before = [dict(r) for r in await db.fetch(files, chunk_ids)]
        await db.execute(upgrade)
        await db.execute(upgrade)
        after = [dict(r) for r in await db.fetch(files, chunk_ids)]
        assert before == after
        attrs = await db.fetch(
            (
                "SELECT attname,attnotnull,atthasdef FROM pg_attribute "
                "WHERE attrelid='orderbook_snapshots'::regclass AND att"
                "name=ANY($1::text[])"
            ),
            COLS,
        )
        assert len(attrs) == 12 and all(
            not r["attnotnull"] and not r["atthasdef"] for r in attrs
        )
        old = dict(
            await db.fetchrow(
                (
                    "SELECT * FROM orderbook_snapshots WHERE symbol='META-U"
                    "SDT-SWAP' LIMIT 1"
                )
            )
        )
        assert all(old[c] is None for c in COLS)
        assert (
            await db.fetchval(
                (
                    "SELECT count(*) FROM orderbook_snapshots WHERE symbol="
                    "'META-USDT-SWAP'"
                )
            )
            == 1000
        )
        stop.set()
        await task
        assert (
            await db.fetchval(
                (
                    "SELECT count(*) FROM orderbook_snapshots WHERE symbol="
                    "'LIVE-USDT-SWAP'"
                )
            )
            > 1
        )
        await db.execute(rollback)
        await db.execute(rollback)
        await db.execute(upgrade)
        out = ROOT / "data/book-band-depth"
        out.mkdir(parents=True, exist_ok=True)
        (out / "migration.json").write_text(
            json.dumps(
                {
                    "version": await db.fetchval(
                        "SELECT extversion FROM pg_extension "
                        "WHERE extname='timescaledb'"
                    ),
                    "before": before,
                    "after": after,
                    "old_rows": 1000,
                    "lock_timeout_verified": True,
                    "nullable_no_default": True,
                    "rollback_reupgrade": True,
                },
                indent=2,
            )
        )
    finally:
        release.set()
        stop.set()
        if task:
            await asyncio.gather(task, return_exceptions=True)
        for c in reversed(conns):
            await c.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()

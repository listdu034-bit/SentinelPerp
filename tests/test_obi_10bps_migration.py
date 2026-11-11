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
COLUMNS = [
    "bid_depth_10bps_usd",
    "ask_depth_10bps_usd",
    "obi_10bps",
    "obi_10bps_status",
]


async def test_obi_ddl_online_compressed_metadata_rollback_and_old_api():
    url = os.environ["TEST_DATABASE_URL"]
    name = "obi_ddl_" + uuid4().hex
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
                    ["git", "show", "ef59268:scripts/" + file], cwd=ROOT, text=True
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
        upgrade = (ROOT / "scripts/migrate_obi_10bps_feature.sql").read_text()
        rollback = (ROOT / "scripts/rollback_obi_10bps_feature.sql").read_text()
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
            ["git", "show", "ef59268:backend/features/models.py"], cwd=ROOT, text=True
        )
        ns = {"__name__": "obi_legacy_model"}
        exec(compile(source, "ef59268:models.py", "exec"), ns)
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
        # Final rollback gives the legacy API a compatible schema; perform the
        # stop / migrate / new-start sequence on a real loopback HTTP server.
        await db.execute(rollback)
        downtime = await api_upgrade_downtime(url, name, db, upgrade)
        report = os.getenv("OBI_MIGRATION_REPORT")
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
                        api_downtime=downtime,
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


async def api_upgrade_downtime(url, name, db, upgrade):
    """Actual old/new route and process startup, with all production startup off."""
    import socket
    import sys
    import tempfile
    from time import monotonic
    from urllib.parse import urlsplit, urlunsplit

    import httpx

    with tempfile.TemporaryDirectory(prefix="obi-api-") as directory:
        root = Path(directory)
        (root / "old_model.py").write_text(
            subprocess.check_output(
                ["git", "show", "ef59268:backend/features/models.py"],
                cwd=ROOT,
                text=True,
            )
        )
        (root / "obi_probe.py").write_text("""import os
from pathlib import Path
from contextlib import asynccontextmanager
import asyncpg
from fastapi import FastAPI
import backend.features.models as models
if os.environ["PROBE_MODE"] == "old":
    ns = {"__name__": "legacy_probe_model"}
    source = Path(__file__).with_name("old_model.py").read_text()
    exec(compile(source, "old_model.py", "exec"), ns)
    models.MarketFeature1Min = ns["MarketFeature1Min"]
from backend.api.routes.m2 import router
from backend.api.dependencies import get_db
@asynccontextmanager
async def lifespan(app):
    app.state.pool = await asyncpg.create_pool(
        os.environ["PROBE_DSN"], min_size=1, max_size=2
    )
    try:
        yield
    finally:
        await app.state.pool.close()
app = FastAPI(lifespan=lifespan)
app.include_router(router, prefix="/api")
async def connection():
    async with app.state.pool.acquire() as db:
        yield db
app.dependency_overrides[get_db] = connection
""")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        parsed = urlsplit(url)
        env = dict(os.environ, PROBE_DSN=urlunsplit(parsed._replace(path="/" + name)))
        process = None
        address = f"http://127.0.0.1:{port}/api/features/META-USDT-SWAP?limit=1"

        async def start(mode, client):
            nonlocal process
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "uvicorn",
                "obi_probe:app",
                "--app-dir",
                str(root),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "error",
                env=dict(env, PROBE_MODE=mode),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            async with asyncio.timeout(20):
                while True:
                    if process.returncode is not None:
                        raise AssertionError("Disposable API startup failed")
                    try:
                        response = await client.get(address)
                        if response.status_code == 200:
                            return response
                    except httpx.TransportError:
                        pass
                    await asyncio.sleep(0.05)

        async def stop():
            nonlocal process
            if process and process.returncode is None:
                process.terminate()
                await asyncio.wait_for(process.wait(), 10)
            process = None

        try:
            async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
                old = await start("old", client)
                assert "obi_10bps_status" not in old.json()[0]
                begin = monotonic()
                await stop()  # Old API is fully stopped before adding columns.
                ddl_begin = monotonic()
                await db.execute(upgrade)
                ddl_seconds = monotonic() - ddl_begin
                new = await start("new", client)
                seconds = monotonic() - begin
                assert "obi_10bps_status" in new.json()[0]
                assert new.json()[0]["obi_10bps_status"] is None
                return dict(
                    seconds=seconds,
                    ddl_seconds=ddl_seconds,
                    sequence="stop old API -> migrate -> start new API",
                    old_http=200,
                    new_http=200,
                )
        finally:
            await stop()

"""Real as-of SQL, safe nullable DDL/caggs and the deployed old API model."""

import asyncio
import json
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


def old_api(row, rejects):
    image = os.getenv("LS_OLD_API_IMAGE")
    assert image, (
        "LS_OLD_API_IMAGE is required: build the API image from the parent of "
        "the commit introducing scripts/migrate_long_short_features.sql "
        "(CI: bash ci/build-old-api.sh). This compatibility check must not skip."
    )
    code = """import json,sys
from pydantic import ValidationError
from backend.features.models import MarketFeature1Min
p=json.load(sys.stdin)
try:
 MarketFeature1Min.model_validate(p['row'])
except ValidationError as e:
 assert p['rejects'] and len(e.errors())==6
 assert all(x['type']=='extra_forbidden' for x in e.errors())
 print('old API rejects six added columns')
else:
 assert not p['rejects']
 print('old API validates SELECT * after rollback')
"""
    result = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            "none",
            "--cpus",
            "0.25",
            "--memory",
            "256m",
            "--entrypoint",
            "python",
            image,
            "-c",
            code,
        ],
        input=json.dumps(dict(row=dict(row), rejects=rejects), default=str),
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.strip()


async def test_asof_migration_caggs_and_old_api_rollback():
    url = os.environ["TEST_DATABASE_URL"]
    name = "ls_features_" + uuid4().hex
    admin = await asyncpg.connect(url)
    conns = []
    pool = None
    writer_task = None
    ready = asyncio.Event()
    release = asyncio.Event()
    stop = asyncio.Event()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        db = await asyncpg.connect(url, database=name)
        conns.append(db)
        for filename in ["init_db.sql", "migrate_m2.sql"]:
            await db.execute(
                subprocess.check_output(
                    ["git", "show", "5512582:scripts/" + filename], cwd=ROOT, text=True
                )
            )
        c = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
            minutes=20
        )
        m = c - timedelta(minutes=1)
        old_insert = (
            "INSERT INTO market_features_1m(time,symbol,quality,coverage,"
            "age_seconds,source_flags,revision_count,is_final) "
            "VALUES($1,'OLD-USDT-SWAP',1,1,0,31,0,false)"
        )
        await db.execute(old_insert, m)
        writer = await asyncpg.connect(url, database=name)
        conns.append(writer)
        writes = []

        async def old_writer():
            async with writer.transaction():
                await writer.execute(old_insert, m + timedelta(seconds=1))
                ready.set()
                await release.wait()
            writes.append(1)
            while not stop.is_set():
                await writer.execute(old_insert, m + timedelta(seconds=len(writes) + 1))
                writes.append(1)
                await asyncio.sleep(0.02)

        writer_task = asyncio.create_task(old_writer())
        await ready.wait()
        upgrade = (ROOT / "scripts/migrate_long_short_features.sql").read_text()
        with pytest.raises(asyncpg.LockNotAvailableError):
            await db.execute(upgrade)
        await db.execute("ROLLBACK")
        release.set()
        await db.execute(upgrade)
        await db.execute(upgrade)
        await asyncio.sleep(0.1)
        stop.set()
        await writer_task
        assert len(writes) > 1
        legacy = await db.fetchrow("SELECT * FROM market_features_1m WHERE time=$1", m)
        assert legacy["account_ls_status"] is legacy["top_account_ls_status"] is None
        assert legacy["quality"] == 1
        before_api = old_api(legacy, True)
        await db.execute((ROOT / "scripts/migrate_collection_modes.sql").read_text())
        await db.execute((ROOT / "scripts/migrate_mark_index_candles.sql").read_text())
        await db.execute((ROOT / "scripts/migrate_basis_feature.sql").read_text())
        await db.execute((ROOT / "scripts/migrate_obi_10bps_feature.sql").read_text())
        position_upgrade = (ROOT / "scripts/migrate_top_position_ratio.sql").read_text()
        async with writer.transaction():
            await writer.execute("LOCK TABLE market_features_1m IN ACCESS SHARE MODE")
            with pytest.raises(asyncpg.LockNotAvailableError):
                await db.execute(position_upgrade)
            await db.execute("ROLLBACK")
        constraint = await db.fetchval(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid='long_short_ratios'::regclass "
            "AND conname='long_short_ratios_metric_check'"
        )
        assert "top_positions" not in constraint
        await db.execute(position_upgrade)
        await db.execute(position_upgrade)
        legacy = await db.fetchrow("SELECT * FROM market_features_1m WHERE time=$1", m)
        assert legacy["top_position_ls_ratio"] is None
        assert legacy["top_position_ls_status"] is None
        assert legacy["top_position_ls_time"] is None
        pool = await asyncpg.create_pool(url, database=name, min_size=1, max_size=3)
        calc = MarketFeatureCalculator(pool)
        symbol = "SQL-USDT-SWAP"

        async def point(ts, receipt, value, metric="all_accounts"):
            await db.execute(
                "INSERT INTO long_short_ratios "
                "(time,symbol,metric,period,ratio,receipt_timestamp) "
                "VALUES($1,$2,$3,'5m',$4,$5)",
                ts,
                symbol,
                metric,
                value,
                receipt,
            )

        slot = c - timedelta(minutes=5)
        await point(slot, c - timedelta(seconds=10), 1.5)
        await point(slot, c - timedelta(seconds=5), 2.5)
        await point(slot, c + timedelta(seconds=1), 99)
        # Newer slot's first observation is after C; an older slot's later
        # receipt must not outrank the newest known source slot.
        await point(c, c + timedelta(seconds=2), 77)
        await point(c - timedelta(minutes=10), c - timedelta(microseconds=1), 88)
        r = await calc.calculate(symbol, m, 1)
        assert r.account_ls_ratio == 2.5 and r.account_ls_time == slot
        assert r.account_ls_status == "VALID" and r.top_account_ls_status == "MISSING"
        await point(
            c - timedelta(seconds=600), c - timedelta(seconds=1), 3, "top_accounts"
        )
        r = await calc.calculate(symbol, m, 1)
        assert r.top_account_ls_status == "VALID" and r.top_account_ls_ratio == 3
        await db.execute("DELETE FROM long_short_ratios WHERE symbol=$1", symbol)
        await point(c - timedelta(seconds=601), c - timedelta(seconds=1), 3)
        r = await calc.calculate(symbol, m, 1)
        assert r.account_ls_status == "STALE" and r.account_ls_ratio is None
        assert r.account_ls_time == c - timedelta(seconds=601)
        await db.execute("DELETE FROM long_short_ratios WHERE symbol=$1", symbol)
        await point(c - timedelta(minutes=30), c - timedelta(seconds=1), 5)
        r = await calc.calculate(symbol, m, 1)
        assert r.account_ls_status == "MISSING" and r.account_ls_time is None
        assert r.account_ls_ratio is None
        with pytest.raises(asyncpg.CheckViolationError):
            await point(slot, c, 1, "unknown")
        await point(slot, c, 1.75, "top_positions")
        await calc.calculate(symbol, m, 1)
        position = await db.fetchrow(
            "SELECT top_position_ls_ratio,top_position_ls_status,top_position_ls_time "
            "FROM market_features_1m WHERE symbol=$1 AND time=$2",
            symbol,
            m,
        )
        assert tuple(position) == (1.75, "VALID", slot)
        aggs = await db.fetch(
            "SELECT view_name FROM timescaledb_information.continuous_aggregates "
            "WHERE hypertable_name='market_features_1m' ORDER BY 1"
        )
        assert len(aggs) == 3
        start = m.replace(hour=0, minute=0)
        for a in aggs:
            await db.execute(
                f"CALL refresh_continuous_aggregate('{a['view_name']}', "
                "$1::timestamptz, $2::timestamptz)",
                start,
                start + timedelta(days=1),
            )
            assert await db.fetch(f"SELECT * FROM {a['view_name']}")
        rollback = (ROOT / "scripts/rollback_long_short_features.sql").read_text()
        await pool.close()
        pool = None
        await writer.close()
        conns.remove(writer)
        await db.execute((ROOT / "scripts/rollback_obi_10bps_feature.sql").read_text())
        await db.execute((ROOT / "scripts/rollback_basis_feature.sql").read_text())
        # Restore this test's pre-long/short schema, not a reference-mode rollback.
        # No modes were enabled; the unrelated nullable CVD status was introduced
        # only to run today's calculator inside this compatibility fixture.
        assert await db.fetchval("SELECT count(*) FROM collection_modes") == 0
        await db.execute("ALTER TABLE market_features_1m DROP COLUMN cvd_status")
        position_rollback = (
            ROOT / "scripts/rollback_top_position_ratio.sql"
        ).read_text()
        await db.execute(position_rollback)
        await db.execute(position_rollback)
        assert not await db.fetchval(
            "SELECT EXISTS(SELECT 1 FROM long_short_ratios "
            "WHERE metric='top_positions')"
        )
        with pytest.raises(asyncpg.CheckViolationError):
            await point(slot, c, 1, "top_positions")
        assert (
            await db.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE metric='all_accounts'"
            )
            == 1
        )
        await db.execute(rollback)
        await db.execute(rollback)
        restored = await db.fetchrow(
            "SELECT * FROM market_features_1m WHERE time=$1", m
        )
        after_api = old_api(restored, False)
        assert restored["quality"] == 1
        assert "account_ls_status" not in restored
        for a in aggs:
            assert await db.fetch(f"SELECT * FROM {a['view_name']}")
        report = os.getenv("LS_FEATURE_REPORT")
        if report:
            Path(report).write_text(
                json.dumps(
                    dict(
                        api_image=os.environ["LS_OLD_API_IMAGE"],
                        api_image_source_commit=os.getenv("LS_OLD_API_SOURCE_COMMIT"),
                        before=before_api,
                        after=after_api,
                        aggregates=[dict(a) for a in aggs],
                        old_writes=len(writes),
                    ),
                    indent=2,
                )
            )
    finally:
        release.set()
        stop.set()
        if writer_task:
            await asyncio.gather(writer_task, return_exceptions=True)
        if pool:
            await pool.close()
        for conn in conns:
            await conn.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


async def test_delayed_commit_revises_final_through_runtime_and_is_atomic():
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, patch

    from backend.collector.long_short import LongShortCollector
    from backend.config.settings import Settings
    from backend.features.runtime import M2Runtime
    from backend.storage.models import LongShortRatio
    from backend.storage.timescale_client import TimescaleClient

    settings = Settings(
        _env_file=None,
        database_url=os.environ["TEST_DATABASE_URL"],
        db_pool_min_size=1,
        db_pool_size=4,
        feature_max_calculations_per_tick=20,
    )
    db = TimescaleClient(settings)
    await db.connect()
    symbol = "LATE" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    minute = now - timedelta(minutes=10)
    receipt = minute + timedelta(seconds=20)
    slot = datetime.fromtimestamp(int(minute.timestamp()) // 300 * 300, timezone.utc)
    calc = MarketFeatureCalculator(db.pool)
    owner = LongShortCollector(
        db,
        SimpleNamespace(pacer=SimpleNamespace(counts={"rate_limits": 0})),
        lambda: {symbol},
    )
    observation = LongShortRatio(
        time=slot,
        symbol=symbol,
        metric="all_accounts",
        ratio="2.5",
        receipt_timestamp=receipt,
    )
    try:
        first = await calc.calculate(symbol, minute, 1)
        assert first.is_final and first.account_ls_status == "MISSING"
        # If invalidation fails, the source INSERT must roll back as well.
        with patch(
            "backend.collector.long_short.invalidate",
            AsyncMock(side_effect=RuntimeError("invalidation failed")),
        ):
            with pytest.raises(RuntimeError):
                await owner.persist([observation])
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM long_short_ratios WHERE symbol=$1", symbol
            )
            == 0
        )
        assert not owner.values
        await owner.persist([observation])
        dirty = await db.pool.fetchrow(
            "SELECT * FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        assert dirty["first_minute"] == dirty["last_minute"] == minute
        runtime = M2Runtime(db.pool, None, settings)
        runtime.instruments = AsyncMock(return_value={symbol: 1})
        runtime.startup_cursor = runtime.startup_end = now
        await runtime.feature_tick()
        row = dict(
            await db.pool.fetchrow(
                "SELECT * FROM market_features_1m WHERE symbol=$1 AND time=$2",
                symbol,
                minute,
            )
        )
        assert row["is_final"] and row["account_ls_ratio"] == 2.5
        assert row["account_ls_status"] == "VALID" and row["revision_count"] == 1
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM feature_invalidations_recent WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        fresh = await calc.calculate(symbol, minute, 1)
        row.pop("revision_count")
        assert {k: v for k, v in row.items() if k in type(fresh).model_fields} == (
            fresh.model_dump(exclude={"revision_count"})
        )
    finally:
        for table in [
            "long_short_ratios",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ]:
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()


async def test_catchup_receipt_only_repairs_minutes_that_can_know_it(monkeypatch):
    from test_long_short import make_rest
    from test_long_short_catchup import VirtualClock, install_clock, pair

    from backend.collector import long_short
    from backend.collector.long_short import LongShortCollector
    from backend.config.settings import Settings
    from backend.storage.timescale_client import TimescaleClient

    now = datetime.now(timezone.utc)
    slot = datetime.fromtimestamp(
        int((now - timedelta(minutes=15)).timestamp()) // 300 * 300, timezone.utc
    )
    clock = VirtualClock(base=slot)
    install_clock(monkeypatch, clock)
    settings = Settings(
        _env_file=None,
        database_url=os.environ["TEST_DATABASE_URL"],
        db_pool_min_size=1,
        db_pool_size=3,
    )
    db = TimescaleClient(settings)
    await db.connect()
    symbol = "CATCHUP" + uuid4().hex.upper() + "-USDT-SWAP"
    calc = MarketFeatureCalculator(db.pool)
    before_receipt = slot + timedelta(minutes=1)  # Close +120s, before receipt.
    after_receipt = slot + timedelta(minutes=2)  # Close +180s, after receipt.
    calls = {}

    def respond(path):
        _, metric = pair(path)
        calls[metric] = calls.get(metric, 0) + 1
        stamp = slot - timedelta(minutes=10) if calls[metric] == 1 else slot
        return [[str(int(stamp.timestamp() * 1000)), "2.5"]]

    async def before_catchup(seconds):
        # The main batch is already committed before the catch-up delay.
        for minute in (before_receipt, after_receipt):
            result = await calc.calculate(symbol, minute, 1)
            assert result.account_ls_status == result.top_account_ls_status == "STALE"
        await clock.sleep(seconds)

    monkeypatch.setattr(long_short.asyncio, "sleep", before_catchup)
    owner = LongShortCollector(db, make_rest(respond), lambda: {symbol})
    try:
        await owner.round()
        receipts = await db.pool.fetch(
            "SELECT receipt_timestamp FROM long_short_ratios "
            "WHERE symbol=$1 AND time=$2 ORDER BY metric",
            symbol,
            slot,
        )
        assert len(receipts) == 3
        assert all(
            row["receipt_timestamp"] == slot + timedelta(seconds=150)
            for row in receipts
        )
        early = await calc.calculate(symbol, before_receipt, 1)
        late = await calc.calculate(symbol, after_receipt, 1)
        assert early.account_ls_status == early.top_account_ls_status == "STALE"
        assert early.account_ls_time == slot - timedelta(minutes=10)
        assert late.account_ls_status == late.top_account_ls_status == "VALID"
        assert late.account_ls_time == late.top_account_ls_time == slot
        assert late.account_ls_ratio == late.top_account_ls_ratio == 2.5
        assert early.top_position_ls_status == "STALE"
        assert late.top_position_ls_status == "VALID"
        assert late.top_position_ls_time == slot
        assert late.top_position_ls_ratio == 2.5
        assert owner.status()["catchup_recovered"] == 3
    finally:
        for table in (
            "long_short_ratios",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ):
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()

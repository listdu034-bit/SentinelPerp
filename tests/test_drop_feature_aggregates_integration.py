"""CI-only private databases: policy cleanup, rollback and fresh schema parity."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

ROOT = Path(__file__).parents[1]
RETIRED = ("market_features_5m", "market_features_1h", "market_features_1d")
DSN = os.getenv("TEST_M2_DATABASE_URL") or os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="Disposable database required")


async def apply(db, filename):
    await db.execute((ROOT / "scripts" / filename).read_text())


async def aggregates(db):
    return {
        row["view_name"]: dict(row)
        for row in await db.fetch(
            "SELECT view_name,view_definition,materialized_only,"
            "materialization_hypertable_schema,materialization_hypertable_name "
            "FROM timescaledb_information.continuous_aggregates "
            "WHERE view_schema='public' ORDER BY view_name"
        )
    }


async def jobs(db):
    return {
        row["job_id"]: dict(row)
        for row in await db.fetch(
            "SELECT job_id,proc_name,hypertable_schema,hypertable_name,"
            "schedule_interval,config FROM timescaledb_information.jobs "
            "ORDER BY job_id"
        )
    }


def job_table(job):
    return job["hypertable_schema"], job["hypertable_name"]


def policies(views, all_jobs):
    # Materialization IDs and job IDs differ across databases and recreations.
    result = {}
    for name, view in views.items():
        materialization = (
            view["materialization_hypertable_schema"],
            view["materialization_hypertable_name"],
        )
        entries = []
        for job in all_jobs.values():
            if job_table(job) == materialization:
                config = json.loads(job["config"])
                config.pop("mat_hypertable_id", None)
                config.pop("hypertable_id", None)
                entries.append((job["proc_name"], job["schedule_interval"], config))
        result[name] = entries
    return result


async def schema_shape(db):
    columns = [
        tuple(row)
        for row in await db.fetch(
            "SELECT table_name,column_name,data_type,udt_name,is_nullable "
            "FROM information_schema.columns WHERE table_schema='public' "
            "ORDER BY table_name,ordinal_position"
        )
    ]
    views = await aggregates(db)
    definitions = {
        name: (view["view_definition"], view["materialized_only"])
        for name, view in views.items()
    }
    return columns, definitions, policies(views, await jobs(db))


async def assert_retired(db, removed_jobs):
    for view in RETIRED:
        assert await db.fetchval("SELECT to_regclass($1)::text", view) is None
    assert not set(RETIRED).intersection(await aggregates(db))
    assert not set(removed_jobs).intersection(await jobs(db))


async def test_drop_roundtrip_preserves_other_aggregates_and_matches_fresh_schema():
    admin = await asyncpg.connect(DSN)
    databases = []
    connections = []
    try:
        for suffix in ("upgraded", "fresh"):
            name = "drop_features_" + suffix + "_" + uuid4().hex
            await admin.execute(f'CREATE DATABASE "{name}"')
            databases.append(name)
            db = await asyncpg.connect(DSN, database=name)
            connections.append(db)
            await apply(db, "init_db.sql")
            await apply(db, "migrate_m2.sql")
            await apply(db, "migrate_collection_modes.sql")
            await apply(db, "migrate_feature_status_1h.sql")
            if suffix == "upgraded":
                # Construct the legacy views without relying on shallow Git history.
                await apply(db, "rollback_drop_feature_aggregates.sql")
        upgraded, fresh = connections
        await assert_retired(fresh, ())
        before = await aggregates(upgraded)
        before_jobs = await jobs(upgraded)
        assert set(RETIRED).issubset(before)
        assert "market_features_status_1h" in before
        assert any(name.startswith("candles_") for name in before)
        assert any(name.endswith("_daily") for name in before)
        assert any(name.endswith("_hourly") for name in before)
        retired_materializations = {
            (
                before[name]["materialization_hypertable_schema"],
                before[name]["materialization_hypertable_name"],
            )
            for name in RETIRED
        }
        removed_jobs = {
            key: job
            for key, job in before_jobs.items()
            if job_table(job) in retired_materializations
        }
        assert len(removed_jobs) == 3
        assert all(
            j["proc_name"] == "policy_refresh_continuous_aggregate"
            for j in removed_jobs.values()
        )
        kept_views = {k: v for k, v in before.items() if k not in RETIRED}
        kept_jobs = {k: v for k, v in before_jobs.items() if k not in removed_jobs}
        stamp = datetime.now(timezone.utc) - timedelta(days=1)
        await upgraded.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,volume_usd,trade_status,coverage,quality,age_seconds,"
            "source_flags) VALUES($1,'RETIRE-USDT-SWAP',42,'PARTIAL',.5,.5,0,1)",
            stamp,
        )
        raw_before = await upgraded.fetchrow("SELECT * FROM market_features_1m")
        await apply(upgraded, "migrate_drop_feature_aggregates.sql")
        await apply(upgraded, "migrate_drop_feature_aggregates.sql")
        await assert_retired(upgraded, removed_jobs)
        assert await aggregates(upgraded) == kept_views
        assert await jobs(upgraded) == kept_jobs
        assert await schema_shape(upgraded) == await schema_shape(fresh)
        await apply(upgraded, "rollback_drop_feature_aggregates.sql")
        await apply(upgraded, "rollback_drop_feature_aggregates.sql")
        restored = await aggregates(upgraded)
        for view in RETIRED:
            assert restored[view]["view_definition"] == before[view]["view_definition"]
            materialization = restored[view]["materialization_hypertable_name"]
            indexes = await upgraded.fetch(
                "SELECT indexdef FROM pg_indexes WHERE schemaname="
                "'_timescaledb_internal' AND tablename=$1",
                materialization,
            )
            assert any(
                all(part in row["indexdef"] for part in ("symbol", "time", "DESC"))
                for row in indexes
            ), view
        restored_jobs = await jobs(upgraded)
        assert policies(restored, restored_jobs) == policies(before, before_jobs)
        assert len(restored_jobs) == len(before_jobs)
        assert all(restored_jobs[key] == job for key, job in kept_jobs.items())
        # Interrupt after each committed intermediate phase, then rerun fully.
        migration = (ROOT / "scripts/migrate_drop_feature_aggregates.sql").read_text()
        phases = migration.split("COMMIT;")[:-1]
        assert len(phases) == 6
        for completed in range(1, len(phases)):
            await apply(upgraded, "rollback_drop_feature_aggregates.sql")
            phase_views = await aggregates(upgraded)
            phase_jobs = await jobs(upgraded)
            retiring_ids = set(phase_jobs) - set(kept_jobs)
            assert len(retiring_ids) == 3
            removed_tables = {
                (
                    phase_views[name]["materialization_hypertable_schema"],
                    phase_views[name]["materialization_hypertable_name"],
                )
                for name in RETIRED[: max(0, completed - 2)]
            }
            expected_jobs = {
                job_id: job
                for job_id, job in phase_jobs.items()
                if job_table(job) not in removed_tables
            }
            prefix = "COMMIT;".join(phases[:completed]) + "COMMIT;"
            await upgraded.execute(prefix)
            assert await aggregates(upgraded) == phase_views
            assert await jobs(upgraded) == expected_jobs
            paused = await upgraded.fetch(
                "SELECT job_id,scheduled FROM timescaledb_information.jobs "
                "WHERE job_id=ANY($1::integer[])",
                list(retiring_ids),
            )
            assert {j["job_id"] for j in paused} == retiring_ids.intersection(
                expected_jobs
            )
            assert all(not j["scheduled"] for j in paused)
            await apply(upgraded, "migrate_drop_feature_aggregates.sql")
            await assert_retired(upgraded, retiring_ids)
            assert await aggregates(upgraded) == kept_views
            assert await jobs(upgraded) == kept_jobs
        raw_after = await upgraded.fetchrow("SELECT * FROM market_features_1m")
        assert raw_after == raw_before
        assert await schema_shape(upgraded) == await schema_shape(fresh)

        # Reproduce the scheduler's immediate first-run window twenty times.
        # No manual run_job, advisory-lock assumptions or artificial waits.
        for cycle in range(20):
            await apply(upgraded, "rollback_drop_feature_aggregates.sql")
            await apply(upgraded, "migrate_drop_feature_aggregates.sql")
            await assert_retired(upgraded, ())
            assert await aggregates(upgraded) == kept_views, f"cycle {cycle + 1}"
            # Exact job equality also excludes all three newly created policies.
            assert await jobs(upgraded) == kept_jobs, f"cycle {cycle + 1}"
        assert await schema_shape(upgraded) == await schema_shape(fresh)
    finally:
        for db in connections:
            await db.close()
        for name in databases:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()

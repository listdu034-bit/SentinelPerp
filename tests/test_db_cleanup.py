"""Real 2.17 policy ownership: raw retention and internal cagg jobs are removed."""

import os
from uuid import uuid4

import asyncpg
import pytest

from tests.db_cleanup import drop_test_schema

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


async def test_schema_cleanup_removes_raw_and_cagg_jobs_only_for_its_schema():
    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    schema, control = "cleanup_" + uuid4().hex, "control_" + uuid4().hex
    try:
        for name in (schema, control):
            await db.execute(f'CREATE SCHEMA "{name}"')
            await db.execute(
                f'CREATE TABLE "{name}".raw(time timestamptz NOT NULL,value float8)'
            )
            await db.execute(
                "SELECT create_hypertable($1::regclass,'time')", name + ".raw"
            )
        raw_job = await db.fetchval(
            "SELECT add_retention_policy($1::regclass,interval '7 days')",
            schema + ".raw",
        )
        control_job = await db.fetchval(
            "SELECT add_retention_policy($1::regclass,interval '7 days')",
            control + ".raw",
        )
        await db.execute(
            f'CREATE MATERIALIZED VIEW "{schema}".hourly '
            "WITH(timescaledb.continuous) AS SELECT "
            "time_bucket(interval '1 hour',time) AS time,sum(value) AS value "
            f'FROM "{schema}".raw '
            "GROUP BY 1 WITH NO DATA"
        )
        refresh_job = await db.fetchval(
            "SELECT add_continuous_aggregate_policy($1::regclass, "
            "start_offset=>interval '2 days',end_offset=>interval '1 hour', "
            "schedule_interval=>interval '1 day')",
            schema + ".hourly",
        )
        cagg_retention = await db.fetchval(
            "SELECT add_retention_policy($1::regclass,interval '30 days')",
            schema + ".hourly",
        )
        materialization = await db.fetchrow(
            "SELECT materialization_hypertable_schema,materialization_hypertable_name "
            "FROM timescaledb_information.continuous_aggregates "
            "WHERE view_schema=$1 AND view_name='hourly'",
            schema,
        )
        policies = await db.fetch(
            "SELECT hypertable_schema,hypertable_name "
            "FROM timescaledb_information.jobs "
            "WHERE job_id=ANY($1::int[])",
            [refresh_job, cagg_retention],
        )
        assert len(policies) == 2
        assert all(
            tuple(row.values()) == tuple(materialization.values()) for row in policies
        )
        assert (
            materialization["materialization_hypertable_schema"]
            == "_timescaledb_internal"
        )
        await drop_test_schema(db, schema)
        assert await db.fetchval("SELECT to_regnamespace($1)", schema) is None
        assert (
            await db.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs "
                "WHERE job_id=ANY($1::int[])",
                [raw_job, refresh_job, cagg_retention],
            )
            == 0
        )
        assert (
            await db.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs WHERE job_id=$1",
                control_job,
            )
            == 1
        )
    finally:
        await drop_test_schema(db, schema)
        await drop_test_schema(db, control)
        await db.close()

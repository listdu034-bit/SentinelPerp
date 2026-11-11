"""Remove Timescale policy jobs before dropping disposable test schemas."""


async def drop_test_schema(connection, schema):
    # Cagg policies belong to internal materialization hypertables on 2.17;
    # match their owning view schema as well as regular hypertable schemas.
    await connection.execute(
        "SELECT delete_job(j.job_id) FROM timescaledb_information.jobs j "
        "WHERE j.hypertable_schema=$1 OR EXISTS ("
        "SELECT 1 FROM timescaledb_information.continuous_aggregates ca "
        "WHERE ca.view_schema=$1 "
        "AND ca.materialization_hypertable_schema=j.hypertable_schema "
        "AND ca.materialization_hypertable_name=j.hypertable_name)",
        schema,
    )
    quoted = '"' + schema.replace('"', '""') + '"'
    await connection.execute(f"DROP SCHEMA IF EXISTS {quoted} CASCADE")

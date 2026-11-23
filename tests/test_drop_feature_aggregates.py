"""Retirement SQL contracts independent of Git history and databases."""

from pathlib import Path

ROOT = Path(__file__).parents[1]
RETIRED = ("market_features_5m", "market_features_1h", "market_features_1d")


def test_rollback_contains_the_three_complete_legacy_aggregate_definitions():
    rollback = (ROOT / "scripts/rollback_drop_feature_aggregates.sql").read_text()
    assert rollback.count("CREATE MATERIALIZED VIEW IF NOT EXISTS") == 3
    assert rollback.count("SELECT add_continuous_aggregate_policy(") == 3
    assert rollback.count("CREATE INDEX IF NOT EXISTS") == 3
    for suffix, interval in (("5m", "5 minutes"), ("1h", "1 hour"), ("1d", "1 day")):
        view = "market_features_" + suffix
        start = rollback.index("CREATE MATERIALIZED VIEW IF NOT EXISTS " + view)
        end = rollback.index(
            f"CREATE INDEX IF NOT EXISTS idx_features_{suffix}_symbol_time", start
        )
        block = rollback[start:end]
        assert "WITH (timescaledb.continuous) AS" in block
        assert f"time_bucket(INTERVAL '{interval}', time) AS time, symbol" in block
        assert "FROM market_features_1m" in block
        assert (
            f"GROUP BY time_bucket(INTERVAL '{interval}', time), symbol WITH NO DATA;"
        ) in block
        for expression in (
            "first(price_open,time) AS price_open",
            "max(price_high) AS price_high",
            "min(price_low) AS price_low",
            "last(price_close,time) AS price_close",
            "sum(volume) AS volume",
            "sum(volume_usd) AS volume_usd",
            "sum(delta_usd) AS delta_usd",
            "last(cvd,time) AS cvd",
            "last(oi,time) AS oi",
            "last(funding_rate,time) AS funding_rate",
            "avg(obi) AS obi",
            "sum(long_liq_usd) AS long_liq_usd",
            "sum(short_liq_usd) AS short_liq_usd",
            "min(quality) AS quality",
        ):
            assert expression in block
        assert f"add_continuous_aggregate_policy('{view}'," in block
        assert "start_offset => INTERVAL '59 days'" in block
        assert f"end_offset => INTERVAL '{interval}'" in block
        assert f"schedule_interval => INTERVAL '{interval}'" in block
        assert "if_not_exists => TRUE" in block
        assert (
            f"CREATE INDEX IF NOT EXISTS idx_features_{suffix}_symbol_time "
            f"ON {view}(symbol, time DESC);"
        ) in rollback
    assert "CALL refresh_continuous_aggregate" not in rollback


def test_drop_is_narrow_and_ci_discovers_its_matching_rollback():
    migration = (ROOT / "scripts/migrate_drop_feature_aggregates.sql").read_text()
    statements = [line for line in migration.splitlines() if line.startswith("DROP ")]
    assert statements == [
        "DROP FUNCTION pg_temp.retire_feature_refresh_policy(TEXT);",
        "DROP MATERIALIZED VIEW IF EXISTS " + ", ".join(RETIRED) + ";",
    ]
    assert all(" CASCADE" not in statement for statement in statements)
    assert "market_features_status_1h" not in migration
    assert "candles_" not in migration and "_daily" not in migration
    ci = (ROOT / "ci/backend.sh").read_text()
    assert "scripts/migrate_*.sql" in ci and "rollback_$stem.sql" in ci
    assert (ROOT / "scripts/rollback_drop_feature_aggregates.sql").is_file()


def test_pause_wait_remove_and_drop_are_six_ordered_independent_transactions():
    migration = (ROOT / "scripts/migrate_drop_feature_aggregates.sql").read_text()
    pause, wait, remove_5m, remove_1h, remove_1d, drop, tail = migration.split(
        "COMMIT;"
    )
    removals = (remove_5m, remove_1h, remove_1d)
    assert not tail.strip()
    for phase in (pause, wait, *removals, drop):
        assert phase.count("BEGIN;") == 1
    for phase in (pause, *removals, drop):
        assert "SET LOCAL lock_timeout = '2s';" in phase
    for phase in (pause, wait):
        assert "timescaledb_information.continuous_aggregates" in phase
        assert "timescaledb_information.jobs" in phase
        assert "j.hypertable_schema = ca.materialization_hypertable_schema" in phase
        assert "j.hypertable_name = ca.materialization_hypertable_name" in phase
        assert "j.proc_name = 'policy_refresh_continuous_aggregate'" in phase
        for view in RETIRED:
            assert "'" + view + "'" in phase
        assert "DROP MATERIALIZED VIEW" not in phase
        assert "remove_continuous_aggregate_policy(" not in phase
    assert (
        "alter_job(refresh_job.job_id, scheduled => FALSE, if_exists => TRUE)"
    ) in pause
    assert "timescaledb_information.job_stats" in wait
    assert "job_id = ANY(refresh_jobs) AND job_status = 'Running'" in wait
    assert "FROM pg_locks" in wait
    assert "locktype = 'advisory' AND granted" in wait
    assert "database = database_oid" in wait
    assert "classid = ANY(refresh_jobs::oid[])" in wait
    assert "objid = 0 AND objsubid = 29749" in wait
    assert "pg_stat_clear_snapshot()" in wait
    assert "INTERVAL '60 seconds'" in wait and "clock_timestamp() >= deadline" in wait
    assert "pg_sleep(least(0.2" in wait and "RAISE EXCEPTION" in wait
    assert "Jobs remain paused. ROLLBACK, then rerun" in wait
    assert "LOCK TABLE" not in wait and "FOR UPDATE" not in wait
    assert "alter_job(" not in wait
    assert "remove_continuous_aggregate_policy(" in remove_5m
    assert "if_exists => TRUE" in remove_5m
    assert "ca.view_schema = 'public' AND ca.view_name = target_view" in remove_5m
    assert "EXCEPTION WHEN deadlock_detected OR lock_not_available" in remove_5m
    for view, phase in zip(RETIRED, removals):
        assert "SET LOCAL statement_timeout = '10s';" in phase
        assert phase.count("SELECT pg_temp.retire_feature_refresh_policy(") == 1
        assert f"SELECT pg_temp.retire_feature_refresh_policy('{view}');" in phase
        assert "DROP MATERIALIZED VIEW" not in phase
    assert "DROP MATERIALIZED VIEW IF EXISTS" in drop

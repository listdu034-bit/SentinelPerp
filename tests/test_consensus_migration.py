"""consensus_runs and consensus_conditions DDL."""

from pathlib import Path

ROOT = Path(__file__).parents[1]


def test_consensus_sql_matches_init_and_follows_ci_order():
    migration = (ROOT / "scripts/migrate_consensus.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_consensus.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert migration in init
    assert "SET LOCAL lock_timeout = '2s';" in migration
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert "CREATE TABLE IF NOT EXISTS consensus_runs" in migration
    assert "CREATE TABLE IF NOT EXISTS consensus_conditions" in migration
    assert "id UUID PRIMARY KEY" in migration
    assert "REFERENCES consensus_runs (id) ON DELETE CASCADE" in migration
    assert (
        "CHECK (status IN ('pending', 'running', 'completed', 'failed'))" in migration
    )
    assert "CHECK (trigger IN ('manual', 'daily'))" in migration
    assert "CHECK (side IN ('long', 'short'))" in migration
    assert "CHECK (char_length(name) BETWEEN 1 AND 12)" in migration
    assert "CHECK (char_length(rationale) BETWEEN 1 AND 120)" in migration
    assert "CHECK (ordinal >= 0)" in migration
    assert "UNIQUE (run_id, ordinal)" in migration
    assert "idx_consensus_runs_one_current" in migration
    assert "ON consensus_runs (is_current)" in migration
    assert "WHERE is_current" in migration
    assert "idx_consensus_runs_active" in migration
    assert "WHERE status IN ('pending', 'running')" in migration
    for name in (
        "created_at",
        "updated_at",
        "error_kind",
        "error",
        "provider",
        "model",
        "prompt_version",
        "case_ids",
        "skipped_cases",
        "input",
        "result",
        "duration_ms",
        "is_current",
        "clauses",
        "support_count",
        "support_total",
        "support_case_ids",
        "stats",
        "verdict",
        "unstable",
        "enabled",
        "enabled_by_user",
        "stats_at",
    ):
        assert name in migration
    assert rollback.index("consensus_conditions") < rollback.index("consensus_runs")
    assert "DROP TABLE IF EXISTS consensus_conditions;" in rollback
    assert "DROP TABLE IF EXISTS consensus_runs;" in rollback
    assert "DROP TABLE IF EXISTS library_cases" not in rollback
    assert "DROP TABLE IF EXISTS feature_hourly" not in rollback
    ordered = ci.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert (
        ordered.index("migrate_consensus")
        == ordered.index("migrate_drop_legacy_opportunities") + 1
    )
    assert ordered.index("migrate_consensus_signals") == (
        ordered.index("migrate_consensus") + 1
    )
    assert ordered.index("migrate_consensus_bracket") == (
        ordered.index("migrate_consensus_signals") + 1
    )


def test_consensus_signals_sql_matches_init_and_rolls_back():
    migration = (ROOT / "scripts/migrate_consensus_signals.sql").read_text()
    rollback = (ROOT / "scripts/rollback_consensus_signals.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    assert migration.split("BEGIN;", 1)[1] in init
    assert "SET LOCAL lock_timeout = '2s';" in migration
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert "CREATE TABLE IF NOT EXISTS consensus_scans" in migration
    assert "CREATE TABLE IF NOT EXISTS consensus_signals" in migration
    assert "PRIMARY KEY (run_id, hour)" in migration
    assert "PRIMARY KEY (condition_id, symbol, hour)" in migration
    assert "CHECK (streak_hours >= 1)" in migration
    assert "WHERE outcome_at IS NULL" in migration
    assert rollback.index("consensus_signals") < rollback.index("consensus_scans")
    assert "DROP TABLE IF EXISTS consensus_runs" not in rollback


def test_consensus_bracket_sql_matches_init_and_rolls_back():
    migration = (ROOT / "scripts/migrate_consensus_bracket.sql").read_text()
    rollback = (ROOT / "scripts/rollback_consensus_bracket.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    assert migration in init
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert "WHERE trade_at IS NULL AND episode_start" in migration
    for column in ("trade_kind", "trade_ret", "trade_at"):
        assert f"ADD COLUMN IF NOT EXISTS {column}" in migration
        assert f"DROP COLUMN IF EXISTS {column}" in rollback

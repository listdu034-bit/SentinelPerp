"""mover_events stays a plain table and follows library_cases in CI."""

from pathlib import Path

ROOT = Path(__file__).parents[1]


def text(name):
    return (ROOT / name).read_text()


def test_mover_sql_matches_init_guard_and_ci_order():
    migration = text("scripts/migrate_mover_events.sql")
    init = text("scripts/init_db.sql")
    rollback = text("scripts/rollback_mover_events.sql")
    ci = text("ci/backend.sh")
    for statement in (
        "CREATE TABLE IF NOT EXISTS mover_engine_state",
        "CREATE TABLE IF NOT EXISTS mover_events",
        "UNIQUE (symbol, opened_at)",
        "idx_mover_events_one_open",
        "WHERE ended_at IS NULL",
        "REFERENCES library_cases(id) ON DELETE SET NULL",
        "chg24>=0.20/merge72h/track7d",
        "CHECK (status IN ('rising', 'falling', 'back', 'ended'))",
        "spark JSONB NOT NULL DEFAULT '[]'::jsonb",
        "trough_at TIMESTAMPTZ",
        "trough_price DOUBLE PRECISION",
    ):
        assert statement in migration
        assert statement in init
    assert "lock_timeout = '2s'" in migration
    assert "to_regclass('library_cases') IS NULL" in init
    assert (
        "CREATE TABLE IF NOT EXISTS mover_events"
        not in init.split("to_regclass('library_cases')")[0]
    )
    assert rollback.count("DROP TABLE IF EXISTS") == 2
    assert "DROP TABLE IF EXISTS mover_events" in rollback
    assert "DROP TABLE IF EXISTS mover_engine_state" in rollback
    case_at = ci.index("migrate_case_library")
    mover_at = ci.index("migrate_mover_events")
    assert case_at < mover_at

"""mover case columns follow library_cases and mover_events in CI."""

from pathlib import Path

ROOT = Path(__file__).parents[1]


def text(name):
    return (ROOT / name).read_text()


def test_mover_case_columns_are_idempotent_and_ordered_after_both_tables():
    migration = text("scripts/migrate_mover_cases.sql")
    rollback = text("scripts/rollback_mover_cases.sql")
    ci = text("ci/backend.sh")
    for statement in (
        "ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'manual'",
        "ADD COLUMN IF NOT EXISTS review TEXT NOT NULL DEFAULT 'kept'",
        "CHECK (source IN ('manual', 'mover'))",
        "CHECK (review IN ('pending', 'kept'))",
        "ADD COLUMN IF NOT EXISTS case_dismissed_at TIMESTAMPTZ",
        "ADD COLUMN IF NOT EXISTS case_skip_reason TEXT",
        "library_cases_source_check",
        "library_cases_review_check",
    ):
        assert statement in migration
    assert "lock_timeout = '2s'" in migration
    assert migration.count("IF NOT EXISTS") >= 6
    for column in ("source", "review", "case_dismissed_at", "case_skip_reason"):
        assert f"DROP COLUMN IF EXISTS {column}" in rollback
    assert rollback.count("DROP COLUMN IF EXISTS") == 4
    case_at = ci.index("migrate_case_library")
    mover_at = ci.index("migrate_mover_events")
    added_at = ci.index("migrate_mover_cases")
    assert case_at < mover_at < added_at

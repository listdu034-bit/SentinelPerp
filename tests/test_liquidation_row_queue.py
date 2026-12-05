"""Exact-minute queue for late liquidations."""

from pathlib import Path

ROOT = Path(__file__).parents[1]
TABLE = """CREATE TABLE IF NOT EXISTS liquidation_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);"""


def test_liquidation_queue_sql_matches_init_and_follows_ci_order():
    migration = (ROOT / "scripts/migrate_liquidation_row_queue.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_liquidation_row_queue.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert TABLE in migration
    assert TABLE in init
    assert "lock_timeout = '2s'" in migration
    assert "lock_timeout = '2s'" in rollback
    assert "ALTER TABLE" not in migration
    assert "UPDATE " not in migration
    assert rollback.count("DROP TABLE IF EXISTS") == 1
    assert "DROP TABLE IF EXISTS liquidation_feature_invalidations;" in rollback
    ordered = ci.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert ordered.index("migrate_liquidation_row_queue") == ordered.index(
        "migrate_case_analysis"
    ) + 1
    assert ordered[ordered.index("migrate_retire_oi_direction") :][:3] == [
        "migrate_retire_oi_direction",
        "migrate_case_library",
        "migrate_collection_modes",
    ]

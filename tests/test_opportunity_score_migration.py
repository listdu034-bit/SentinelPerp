"""opportunity_models and opportunity_predictions DDL."""

from pathlib import Path

ROOT = Path(__file__).parents[1]


def test_opportunity_score_sql_matches_init_and_follows_ci_order():
    migration = (ROOT / "scripts/migrate_opportunity_score.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_opportunity_score.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert migration in init
    assert "PRIMARY KEY" in migration
    assert "version TEXT PRIMARY KEY" in migration
    assert "PRIMARY KEY (hour, symbol, model_version)" in migration
    assert "REFERENCES opportunity_models (version)" in migration
    assert "idx_opportunity_models_one_active" in migration
    assert "ON opportunity_models (kind)" in migration
    assert "WHERE active" in migration
    assert "idx_opportunity_predictions_pending" in migration
    assert "WHERE outcome_at IS NULL" in migration
    assert "CHECK (kind IN ('move', 'up'))" in migration
    for name in (
        "label",
        "features",
        "weights",
        "intercept",
        "mean",
        "sd",
        "trained_from",
        "trained_until",
        "calibration",
        "metrics",
        "active",
        "created_at",
        "score",
        "rank",
        "eligible",
        "already_moving",
        "contributions",
        "max_up",
        "max_down",
        "up20",
        "down20",
        "up_first",
        "outcome_at",
    ):
        assert name in migration
    assert "SET LOCAL lock_timeout = '2s';" in migration
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert rollback.index("opportunity_predictions") < rollback.index(
        "opportunity_models"
    )
    assert "DROP TABLE IF EXISTS opportunity_predictions;" in rollback
    assert "DROP TABLE IF EXISTS opportunity_models;" in rollback
    assert "DROP TABLE IF EXISTS feature_hourly" not in rollback
    assert "DROP TABLE IF EXISTS opportunities;" not in rollback
    ordered = ci.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert (
        ordered.index("migrate_opportunity_score")
        == ordered.index("migrate_feature_hourly") + 1
    )
    assert (
        ordered.index("migrate_drop_legacy_opportunities")
        == ordered.index("migrate_opportunity_score") + 1
    )


def test_legacy_opportunities_table_is_dropped_and_not_in_init():
    raw = (ROOT / "scripts/migrate_m2.sql").read_text()
    body = raw.split("CREATE TABLE IF NOT EXISTS opportunities (", 1)[1]
    body = body.split(");", 1)[0]
    created = "CREATE TABLE IF NOT EXISTS opportunities (" + body + ");"
    drop = (ROOT / "scripts/migrate_drop_legacy_opportunities.sql").read_text()
    rollback = (ROOT / "scripts/rollback_drop_legacy_opportunities.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    assert "DROP TABLE IF EXISTS opportunities;" in drop
    assert "SET LOCAL lock_timeout = '2s';" in drop
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert created in rollback
    assert "CREATE TABLE IF NOT EXISTS opportunities" not in init

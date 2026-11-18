"""Small status/model/SQL contract tests; no database or network."""

from pathlib import Path

import pytest
from test_rolling_features import T, minute

from backend.features.cross_section import aggregate_query, cross_section, read_bounds
from backend.features.rolling import LIQUIDATIONS, TRADES, WINDOWS


@pytest.mark.parametrize("w", [1440, 4320])
@pytest.mark.parametrize("count_kind", ["full", "partial", "none"])
def test_long_sum_status_count_and_nullable_values(w, count_kind):
    count = {"full": w, "partial": w - 1, "none": 0}[count_kind]
    label = WINDOWS[w]
    summary = dict(symbol=minute(0)["symbol"], all_final=True, unsettled_present=0)
    for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
        summary[f"{group}_valid_minutes_{label}"] = count
        summary.update({f"{metric}_{label}": None for metric in metrics})
    result = cross_section([summary], [minute(0)], (w,), T, T)[0]
    actual = result.model_dump(exclude_unset=True)
    for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
        assert actual[f"{group}_valid_minutes_{label}"] == count
        assert (
            actual[f"{group}_status_{label}"]
            == {"full": "VALID", "partial": "INCOMPLETE", "none": "MISSING"}[count_kind]
        )
        # NULL SQL sums with usable ZERO/NONE_OBSERVED minutes become valid zero.
        for metric in metrics:
            assert actual[f"{metric}_{label}"] == (0 if count == w else None)


def test_only_long_windows_still_read_full_finality_interval_and_two_sources():
    lower, _ = read_bounds(T, (1440, 4320))
    assert lower == T - 4320 * (T - minute(-1)["time"])
    sql = aggregate_query((1440, 4320))
    assert "market_features_status_1h" in sql
    assert "WITH watermark AS MATERIALIZED" in sql
    assert "_timescaledb_functions.cagg_watermark" in sql
    assert "(SELECT wm FROM watermark)" in sql
    assert "UNION ALL" in sql
    assert "time_bucket('1 hour', $3::timestamptz)" in sql
    assert "trade_valid_minutes AS trade_count" in sql
    assert "bool_and(all_final)" in sql
    assert "bucket <= 1440" in sql and "bucket <= 4320" in sql
    assert "time >= $2 AND time <= $1" not in sql
    assert "market_features_status_1h" not in aggregate_query((15, 60, 360))


def test_migration_has_no_materialization_and_init_mirrors_definition():
    migration = Path("scripts/migrate_feature_status_1h.sql").read_text()
    init = Path("scripts/init_db.sql").read_text()
    definition = migration[
        migration.index("CREATE MATERIALIZED") : migration.index(
            "SELECT add_continuous"
        )
    ]
    assert definition.strip() in init
    # Fresh init + M2 + status migration matches the retired upgrade schema.
    m2 = Path("scripts/migrate_m2.sql").read_text()
    for view in ("market_features_5m", "market_features_1h", "market_features_1d"):
        assert view not in init and view not in m2
    assert "timescaledb.materialized_only = true" in definition
    assert "WITH NO DATA" in definition
    assert "refresh_continuous_aggregate(" not in migration
    assert "present_minutes" in definition and "all_final" in definition
    assert "CREATE INDEX" not in migration and "add_retention_policy" not in migration
    assert "INTERVAL '4 days'" in migration and "INTERVAL '5 minutes'" in migration
    script = Path("scripts/backfill_feature_status_1h.sql").read_text()
    assert "\\gexec" in script and "\\timing on" in script
    assert "\\set AUTOCOMMIT on" in script

"""feature_hourly DDL and the single aggregation statement."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from backend.features.hourly import (
    _EXPRESSIONS,
    AGGREGATE_SQL,
    HOURLY_LOCK,
    LOCK_TIMEOUT_SQL,
    PLAN_SQL,
    STATEMENT_TIMEOUT_SQL,
    UPSERT_SQL,
    VALUE_COLUMNS,
    _value,
    align_hour,
    complete_window,
    plan_hours,
    upsert_hours,
)

ROOT = Path(__file__).parents[1]
UTC = timezone.utc


def test_feature_hourly_sql_matches_init_and_follows_ci_order():
    migration = (ROOT / "scripts/migrate_feature_hourly.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_feature_hourly.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert migration in init
    no_daily = (ROOT / "scripts/migrate_no_daily.sql").read_text()
    assert no_daily in init
    assert "PRIMARY KEY (hour, symbol)" in migration
    assert "idx_feature_hourly_symbol_hour" in migration
    assert "ON feature_hourly (symbol, hour)" in migration
    assert "create_hypertable" not in migration
    assert "add_retention_policy" not in migration
    assert "SET LOCAL lock_timeout = '2s';" in migration
    assert "SET LOCAL lock_timeout = '2s';" in rollback
    assert rollback.count("DROP TABLE IF EXISTS") == 1
    assert "DROP TABLE IF EXISTS feature_hourly;" in rollback
    for name in ("hour", "symbol", *VALUE_COLUMNS, "computed_at"):
        assert name in migration + no_daily
    ordered = ci.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert (
        ordered.index("migrate_feature_hourly")
        == ordered.index("migrate_liquidation_row_queue") + 1
    )


def test_aggregate_sql_follows_the_reference_filters():
    assert "time_bucket('1 hour', time)" in AGGREGATE_SQL
    assert "WHERE time >= $1 AND time < $2" in AGGREGATE_SQL
    assert "GROUP BY 1, 2" in AGGREGATE_SQL
    assert "trade_status IN ('VALID', 'ZERO')" in AGGREGATE_SQL
    assert "oi_status = 'VALID' AND oi_usd > 0" in AGGREGATE_SQL
    assert "funding_status = 'VALID'" in AGGREGATE_SQL
    assert "basis_status = 'VALID'" in AGGREGATE_SQL
    assert "obi_10bps_status = 'VALID'" in AGGREGATE_SQL
    assert "account_ls_status = 'VALID'" in AGGREGATE_SQL
    assert "top_account_ls_status = 'VALID'" in AGGREGATE_SQL
    assert "funding_status = 'VALID' AND funding_rate IS NOT NULL" in AGGREGATE_SQL
    assert (
        "account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL" in AGGREGATE_SQL
    )
    assert (
        "top_account_ls_status = 'VALID' AND top_account_ls_ratio IS NOT NULL"
        in AGGREGATE_SQL
    )
    assert "is_final IS TRUE" in AGGREGATE_SQL
    assert "array_agg(price_open ORDER BY time)" in AGGREGATE_SQL
    assert "array_agg(price_close ORDER BY time DESC)" in AGGREGATE_SQL
    assert AGGREGATE_SQL.count("coalesce(") == 2
    ordered_sums = (
        "sum(volume_usd ORDER BY time)",
        "sum(volume_usd ORDER BY time) FILTER "
        "(WHERE trade_status IN ('VALID', 'ZERO'))",
        "sum(delta_usd ORDER BY time) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))",
        "coalesce(sum(long_liq_usd ORDER BY time), 0)",
        "coalesce(sum(short_liq_usd ORDER BY time), 0)",
    )
    ordered_avgs = (
        "avg(funding_rate ORDER BY time) FILTER (WHERE funding_status = 'VALID')",
        "avg(basis_mark_index_bps ORDER BY time) FILTER (WHERE basis_status = 'VALID')",
        "avg(obi_10bps ORDER BY time) FILTER (WHERE obi_10bps_status = 'VALID')",
    )
    for expr in (*ordered_sums, *ordered_avgs):
        assert expr in AGGREGATE_SQL
    assert "sum(liq_count)" in AGGREGATE_SQL
    assert "sum(liq_count ORDER BY" not in AGGREGATE_SQL
    assert "max(price_high ORDER BY" not in AGGREGATE_SQL
    assert "min(price_low ORDER BY" not in AGGREGATE_SQL
    assert "coalesce(sum(liq_count)" not in AGGREGATE_SQL
    assert ";" not in AGGREGATE_SQL
    assert AGGREGATE_SQL in UPSERT_SQL
    assert AGGREGATE_SQL in PLAN_SQL


def test_unchanged_rows_do_not_compare_computed_at():
    assignment, where = UPSERT_SQL.split("DO UPDATE SET", 1)[1].split("WHERE", 1)
    where = where.split("RETURNING", 1)[0]
    for name in VALUE_COLUMNS:
        effective = _value("feature_hourly", "EXCLUDED", name)
        assert f"{name} = {effective}" in assignment
        assert where.count(f"feature_hourly.{name} IS DISTINCT FROM {effective}") == 1
        assert f"f.{name} IS DISTINCT FROM {_value('f', 'agg', name)}" in PLAN_SQL
    assert "computed_at = now()" in assignment
    assert "computed_at" not in where
    assert UPSERT_SQL.count("INSERT INTO") == 1
    assert ";" not in UPSERT_SQL
    assert "f.symbol IS NULL" in PLAN_SQL
    assert HOURLY_LOCK == 420215


def test_complete_window_is_the_last_24_finished_hours():
    now = datetime(2026, 12, 6, 12, 12, 10, tzinfo=UTC)
    start, end = complete_window(now)
    assert start == datetime(2026, 12, 5, 12, tzinfo=UTC)
    assert end == datetime(2026, 12, 6, 12, tzinfo=UTC)
    current = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    assert not (start <= current < end)
    last = datetime(2026, 12, 6, 11, 59, tzinfo=UTC)
    assert start <= last < end
    assert complete_window(datetime(2026, 12, 6, 12, 0, tzinfo=UTC)) == (start, end)
    early = datetime(2026, 12, 6, 11, 59, 59, tzinfo=UTC)
    assert complete_window(early) == (
        datetime(2026, 12, 5, 11, tzinfo=UTC),
        datetime(2026, 12, 6, 11, tzinfo=UTC),
    )
    with pytest.raises(ValueError):
        complete_window(datetime(2026, 12, 6, 12, 12, 10))
    with pytest.raises(ValueError):
        align_hour(now)


class Conn:
    def __init__(self, record, *, in_transaction=False):
        self.record = record
        self.in_transaction = in_transaction
        self.calls = []
        self.transactions = 0

    def is_in_transaction(self):
        return self.in_transaction

    def transaction(self, **kwargs):
        return _Tx(self, kwargs)

    async def execute(self, sql, *args):
        self.calls.append((sql, args))

    async def fetchrow(self, sql, *args):
        self.calls.append((sql, args))
        return self.record


class _Tx:
    def __init__(self, conn, kwargs):
        self.conn = conn
        self.kwargs = kwargs

    async def __aenter__(self):
        self.conn.transactions += 1
        self.conn.in_transaction = True
        return None

    async def __aexit__(self, *args):
        self.conn.in_transaction = False


async def test_upsert_is_one_statement_and_reuses_an_open_transaction():
    start = datetime(2026, 11, 5, 10, tzinfo=UTC)
    end = datetime(2026, 11, 5, 12, tzinfo=UTC)
    conn = Conn({"rows": 4, "written": 1}, in_transaction=True)
    stats = await upsert_hours(conn, start, end)
    assert stats == {
        "hours": 2,
        "rows": 4,
        "rows_written": 1,
        "rows_unchanged": 3,
    }
    assert conn.transactions == 0
    assert [sql for sql, _ in conn.calls] == [
        LOCK_TIMEOUT_SQL,
        STATEMENT_TIMEOUT_SQL,
        UPSERT_SQL,
    ]
    assert conn.calls[-1][1] == (start, end)
    with pytest.raises(ValueError):
        await upsert_hours(conn, start, datetime(2026, 11, 5, 12, 30, tzinfo=UTC))


async def test_hourly_tick_rewrites_the_last_24_complete_hours(monkeypatch, caplog):
    import logging

    from backend.features import runtime as runtime_module

    fixed = datetime(2026, 12, 6, 12, 12, 10, tzinfo=UTC)

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed

    monkeypatch.setattr(runtime_module, "datetime", Frozen)
    seen = {}
    runtime = runtime_module.M2Runtime.__new__(runtime_module.M2Runtime)

    async def job(name, callback, *, with_connection):
        assert name == "hourly" and with_connection
        conn = Conn({"rows": 3, "written": 1}, in_transaction=True)
        await callback(conn)
        seen["args"] = conn.calls[-1][1]
        seen["sql"] = conn.calls[-1][0]

    runtime._job = job
    with caplog.at_level(logging.INFO):
        await runtime.hourly_tick()
    assert seen["args"] == complete_window(fixed)
    assert seen["sql"] == UPSERT_SQL
    current = datetime(2026, 12, 6, 12, 5, tzinfo=UTC)
    assert not (seen["args"][0] <= current < seen["args"][1])
    assert "hourly hours=24 rows_written=1 rows_unchanged=2 " in caplog.text
    assert "duration_seconds=" in caplog.text


async def test_hourly_tick_does_not_summarize_a_missed_lock_or_a_failure(caplog):
    import logging

    from backend.features import runtime as runtime_module

    runtime = runtime_module.M2Runtime.__new__(runtime_module.M2Runtime)

    async def skipped(name, callback, *, with_connection):
        return None

    runtime._job = skipped
    with caplog.at_level(logging.INFO):
        await runtime.hourly_tick()
    assert "rows_written=" not in caplog.text

    async def broken(name, callback, *, with_connection):
        raise RuntimeError("db down")

    runtime._job = broken
    with caplog.at_level(logging.ERROR):
        await runtime.hourly_tick()
    assert "hourly failed" in caplog.text
    assert "rows_written=" not in caplog.text


def test_hourly_leaves_liquidation_sums_coalesced_and_trade_volume_unfiltered():
    paired = dict(zip(VALUE_COLUMNS, _EXPRESSIONS, strict=True))
    assert "oi_status" not in paired["open"]
    assert "oi_status = 'VALID' AND oi_usd > 0" in paired["oi_usd"]
    assert paired["volume_usd"] == "sum(volume_usd ORDER BY time)"
    assert paired["long_liq_usd"] == "coalesce(sum(long_liq_usd ORDER BY time), 0)"
    assert paired["short_liq_usd"] == "coalesce(sum(short_liq_usd ORDER BY time), 0)"


async def test_plan_hours_does_not_write():
    start = datetime(2026, 11, 5, 10, tzinfo=UTC)
    end = datetime(2026, 11, 5, 11, tzinfo=UTC)
    conn = Conn({"rows": 2, "would_write": 2})
    stats = await plan_hours(conn, start, end)
    assert stats == {"hours": 1, "rows": 2, "would_write": 2}
    assert conn.transactions == 1
    sqls = [sql for sql, _ in conn.calls]
    assert UPSERT_SQL not in sqls
    assert PLAN_SQL in sqls
    assert all(
        token not in sql.upper()
        for sql in sqls
        for token in ("INSERT", "UPDATE", "DELETE")
    )

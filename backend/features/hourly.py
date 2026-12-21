"""One statement aggregates market_features_1m into permanent feature_hourly rows.

The same upsert serves the scheduler and the backfill. Missing inputs stay
NULL. Liquidation notionals are the exception: a bucket with no liquidation
values stores 0. Float sums and averages add in time order, so the same
minute rows produce the same bits. computed_at is excluded from the conflict
check so that rerun does not write.
"""

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

HOUR = timedelta(hours=1)
HOURLY_LOCK = 420215
TOP_POSITION_START = datetime(2026, 12, 13, 3, 1, tzinfo=timezone.utc)
LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '2s'"
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '30s'"
# Value columns compared on conflict. hour, symbol, and computed_at are not.
VALUE_COLUMNS = (
    "open",
    "close",
    "high",
    "low",
    "volume_usd",
    "trade_volume_usd",
    "delta_usd",
    "oi_usd",
    "funding_avg",
    "funding_last",
    "basis_avg",
    "obi_10bps_avg",
    "long_liq_usd",
    "short_liq_usd",
    "liq_count",
    "account_ls_last",
    "top_account_ls_last",
    "top_position_ls_last",
    "minutes",
    "final_minutes",
    "trade_minutes",
    "oi_minutes",
    "funding_minutes",
    "basis_minutes",
    "obi_minutes",
)
# Parallel to VALUE_COLUMNS. array_agg keeps NULL inputs, so every last-value
# FILTER also requires the value. A VALID row with a NULL value is counted
# in the minute counters and ignored by the averages and last values.
_EXPRESSIONS = (
    "(array_agg(price_open ORDER BY time) FILTER (WHERE price_open IS NOT NULL))[1]",
    "(array_agg(price_close ORDER BY time DESC) "
    "FILTER (WHERE price_close IS NOT NULL))[1]",
    "max(price_high)",
    "min(price_low)",
    "sum(volume_usd ORDER BY time)",
    "sum(volume_usd ORDER BY time) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))",
    "sum(delta_usd ORDER BY time) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))",
    "(array_agg(oi_usd ORDER BY time DESC) "
    "FILTER (WHERE oi_status = 'VALID' AND oi_usd > 0))[1]",
    "avg(funding_rate ORDER BY time) FILTER (WHERE funding_status = 'VALID')",
    "(array_agg(funding_rate ORDER BY time DESC) "
    "FILTER (WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL))[1]",
    "avg(basis_mark_index_bps ORDER BY time) FILTER (WHERE basis_status = 'VALID')",
    "avg(obi_10bps ORDER BY time) FILTER (WHERE obi_10bps_status = 'VALID')",
    "coalesce(sum(long_liq_usd ORDER BY time), 0)",
    "coalesce(sum(short_liq_usd ORDER BY time), 0)",
    "sum(liq_count)",
    "(array_agg(account_ls_ratio ORDER BY time DESC) "
    "FILTER (WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL))[1]",
    "(array_agg(top_account_ls_ratio ORDER BY time DESC) FILTER (WHERE "
    "top_account_ls_status = 'VALID' AND top_account_ls_ratio IS NOT NULL))[1]",
    "(array_agg(top_position_ls_ratio ORDER BY time DESC) FILTER (WHERE "
    "top_position_ls_status = 'VALID' AND top_position_ls_ratio IS NOT NULL))[1]",
    "count(*)::integer",
    "(count(*) FILTER (WHERE is_final IS TRUE))::integer",
    "(count(*) FILTER (WHERE trade_status IN ('VALID', 'ZERO')))::integer",
    "(count(*) FILTER (WHERE oi_status = 'VALID' AND oi_usd > 0))::integer",
    "(count(*) FILTER (WHERE funding_status = 'VALID'))::integer",
    "(count(*) FILTER (WHERE basis_status = 'VALID'))::integer",
    "(count(*) FILTER (WHERE obi_10bps_status = 'VALID'))::integer",
)


_BN_LIQ_EXPRESSIONS = {
    "long_liq_usd": (
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::double precision "
        "ELSE coalesce(sum(long_liq_usd ORDER BY time), 0) END"
    ),
    "short_liq_usd": (
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::double precision "
        "ELSE coalesce(sum(short_liq_usd ORDER BY time), 0) END"
    ),
    "liq_count": (
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::bigint "
        "ELSE sum(liq_count) END"
    ),
}


def _aggregate_sql(*, null_uncollected_liq=False):
    selected = ",\n    ".join(
        f"{(_BN_LIQ_EXPRESSIONS.get(name, expr) if null_uncollected_liq else expr)}"
        f" AS {name}"
        for name, expr in zip(VALUE_COLUMNS, _EXPRESSIONS, strict=True)
    )
    return (
        "SELECT time_bucket('1 hour', time) AS hour, symbol,\n    "
        + selected
        + "\nFROM market_features_1m\nWHERE time >= $1 AND time < $2\nGROUP BY 1, 2"
    )


def _value(left, right, name):
    incoming = f"{right}.{name}"
    if name == "top_position_ls_last":
        # Before collection, an hourly rewrite may overlap the one-off seed.
        return (
            f"CASE WHEN {left}.hour + INTERVAL '1 hour' <= "
            f"TIMESTAMPTZ '{TOP_POSITION_START.isoformat()}' "
            f"THEN coalesce({incoming}, {left}.{name}) ELSE {incoming} END"
        )
    return incoming


def _distinct(left, right):
    return "\n        OR ".join(
        f"{left}.{name} IS DISTINCT FROM {_value(left, right, name)}"
        for name in VALUE_COLUMNS
    )


def _upsert_sql(aggregate_sql=None):
    agg_sql = AGGREGATE_SQL if aggregate_sql is None else aggregate_sql
    columns = ", ".join(("hour", "symbol", *VALUE_COLUMNS, "computed_at"))
    selected = ", ".join(("hour", "symbol", *VALUE_COLUMNS, "now()"))
    assignments = ",\n        ".join(
        f"{name} = {_value('feature_hourly', 'EXCLUDED', name)}"
        for name in VALUE_COLUMNS
    )
    return (
        "WITH agg AS (\n"
        + agg_sql
        + "\n), written AS (\n"
        + f"    INSERT INTO feature_hourly ({columns})\n"
        + f"    SELECT {selected}\n"
        + "    FROM agg\n"
        + "    ON CONFLICT (hour, symbol) DO UPDATE SET\n"
        + f"        {assignments},\n"
        + "        computed_at = now()\n"
        + "    WHERE "
        + _distinct("feature_hourly", "EXCLUDED")
        + "\n    RETURNING 1\n"
        + ")\n"
        + "SELECT (SELECT count(*)::integer FROM agg) AS rows,\n"
        + "       (SELECT count(*)::integer FROM written) AS written"
    )


def _plan_sql(aggregate_sql=None):
    agg_sql = AGGREGATE_SQL if aggregate_sql is None else aggregate_sql
    return (
        "WITH agg AS (\n"
        + agg_sql
        + "\n)\n"
        + "SELECT count(*)::integer AS rows,\n"
        + "       (count(*) FILTER (\n"
        + "           WHERE f.symbol IS NULL\n"
        + "           OR "
        + _distinct("f", "agg")
        + "\n       ))::integer AS would_write\n"
        + "FROM agg\n"
        + "LEFT JOIN feature_hourly f ON f.hour = agg.hour AND f.symbol = agg.symbol"
    )


AGGREGATE_SQL = _aggregate_sql()
UPSERT_SQL = _upsert_sql()
PLAN_SQL = _plan_sql()
BN_AGGREGATE_SQL = _aggregate_sql(null_uncollected_liq=True)
BN_UPSERT_SQL = _upsert_sql(BN_AGGREGATE_SQL)
BN_PLAN_SQL = _plan_sql(BN_AGGREGATE_SQL)


# Fill only missing history so surviving permanent bars keep their original data.
_CYCLE_HISTORY_AGGREGATE = AGGREGATE_SQL.replace(
    "time_bucket('1 hour', time)", "date_trunc('hour', time, 'UTC')"
).replace(
    "WHERE time >= $1 AND time < $2",
    "WHERE time >= $1 AND time < $2 AND symbol=$3 AND is_final IS TRUE",
)
CYCLE_HISTORY_SQL = f"""
INSERT INTO feature_hourly (hour, symbol, {", ".join(VALUE_COLUMNS)})
{_CYCLE_HISTORY_AGGREGATE}
ON CONFLICT (hour, symbol) DO NOTHING
"""


def floor_hour(value):
    if value is None or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    value = value.astimezone(timezone.utc)
    return value.replace(minute=0, second=0, microsecond=0)


def align_hour(value, name="timestamp"):
    floored = floor_hour(value)
    if value.astimezone(timezone.utc) != floored:
        raise ValueError(f"{name} must be an hour boundary")
    return floored


def complete_window(now, hours=24):
    """Last ``hours`` complete UTC hours, ending where the current hour starts."""
    if hours < 1:
        raise ValueError("hours must be positive")
    end = floor_hour(now)
    return end - hours * HOUR, end


def _bounds(start, end):
    start = align_hour(start, "start")
    end = align_hour(end, "end")
    if start >= end:
        raise ValueError("start must precede end")
    return start, end


def _is_pool(db):
    return callable(getattr(db, "acquire", None)) and not hasattr(
        db, "is_in_transaction"
    )


@asynccontextmanager
async def _session(db, *, readonly=False):
    """Use the caller's transaction when it already holds the hourly lock."""
    if _is_pool(db):
        async with db.acquire() as conn:
            async with conn.transaction(readonly=readonly):
                yield conn
        return
    if db.is_in_transaction():
        if readonly:
            raise RuntimeError("read-only plan cannot join a write transaction")
        yield db
        return
    async with db.transaction(readonly=readonly):
        yield db


async def _prepare(db):
    await db.execute(LOCK_TIMEOUT_SQL)
    await db.execute(STATEMENT_TIMEOUT_SQL)


def _span(start, end):
    return int((end - start) / HOUR)


async def upsert_hours(pool, start, end, *, null_uncollected_liq=False):
    """Insert or update feature_hourly for ``[start, end)``.

    ``pool`` is an asyncpg pool or a connection. Returns hours in the window
    (including hours with no minute rows), rows aggregated, rows written, and
    rows left untouched. When ``null_uncollected_liq`` is True (schema ``bn``),
    any hour containing ``liq_status = 'NOT_COLLECTED'`` stores NULL for
    liquidation columns instead of 0.
    """
    start, end = _bounds(start, end)
    sql = BN_UPSERT_SQL if null_uncollected_liq else UPSERT_SQL
    async with _session(pool) as db:
        await _prepare(db)
        record = await db.fetchrow(sql, start, end)
    rows = int(record["rows"])
    written = int(record["written"])
    return {
        "hours": _span(start, end),
        "rows": rows,
        "rows_written": written,
        "rows_unchanged": rows - written,
    }


async def plan_hours(pool, start, end, *, null_uncollected_liq=False):
    """Count rows the upsert would write. Does not insert or update."""
    start, end = _bounds(start, end)
    sql = BN_PLAN_SQL if null_uncollected_liq else PLAN_SQL
    async with _session(pool, readonly=True) as db:
        await _prepare(db)
        record = await db.fetchrow(sql, start, end)
    return {
        "hours": _span(start, end),
        "rows": int(record["rows"]),
        "would_write": int(record["would_write"]),
    }

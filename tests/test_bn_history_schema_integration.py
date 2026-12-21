"""DB integration tests for Step S6 Binance archive history schema and rollback."""

from __future__ import annotations

import os
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _sym() -> str:
    return f"BNHSCH{uuid4().hex[:6].upper()}-USDT-SWAP"


async def _insert_minute(
    conn: asyncpg.Connection, ts: datetime, symbol: str, data_source: str
) -> None:
    await conn.execute(
        "INSERT INTO bn.market_features_1m "
        "(time, symbol, coverage, quality, age_seconds, source_flags, data_source) "
        "VALUES ($1, $2, 0.8, 0.8, 0, 1, $3) "
        "ON CONFLICT (time, symbol) DO UPDATE SET data_source = EXCLUDED.data_source",
        ts,
        symbol,
        data_source,
    )


async def _insert_hour(
    conn: asyncpg.Connection,
    hour: datetime,
    symbol: str,
    long_liq: float | None,
    short_liq: float | None,
    liq_count: int | None,
) -> None:
    await conn.execute(
        "INSERT INTO bn.feature_hourly "
        "(hour, symbol, long_liq_usd, short_liq_usd, liq_count, "
        "minutes, final_minutes, trade_minutes, oi_minutes, "
        "funding_minutes, basis_minutes, obi_minutes) "
        "VALUES ($1, $2, $3, $4, $5, 60, 60, 60, 60, 60, 60, 0) "
        "ON CONFLICT (hour, symbol) DO UPDATE SET "
        "long_liq_usd = EXCLUDED.long_liq_usd, "
        "short_liq_usd = EXCLUDED.short_liq_usd, "
        "liq_count = EXCLUDED.liq_count",
        hour,
        symbol,
        long_liq,
        short_liq,
        liq_count,
    )


async def test_bn_history_schema_migrate_constraints_and_rollback():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    mig_features = (SCRIPTS / "migrate_bn_features.sql").read_text()
    mig_history = (SCRIPTS / "migrate_bn_history.sql").read_text()
    rb_history = (SCRIPTS / "rollback_bn_history.sql").read_text()
    sym = _sym()

    t_archive_prev = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    t_archive_split = datetime(2026, 12, 21, 8, 41, tzinfo=timezone.utc)
    t_live_split = datetime(2026, 12, 21, 8, 42, tzinfo=timezone.utc)

    h_archive_prev = datetime(2026, 12, 20, 23, 0, tzinfo=timezone.utc)
    h_archive_split = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)
    h_live_first = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)

    try:
        # Ensure prerequisite S5 schema + idempotent S6 migrate
        await conn.execute(mig_features)
        await conn.execute(mig_history)
        await conn.execute(mig_history)

        # Verify bn.history_progress columns, PK, and (day DESC, state) index
        cols = {
            r["column_name"]: r["data_type"]
            for r in await conn.fetch(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'history_progress'"
            )
        }
        assert set(cols) == {
            "symbol",
            "day",
            "state",
            "rows",
            "source_files",
            "error",
            "updated_at",
        }
        assert cols["day"] == "date"
        assert cols["source_files"] == "jsonb"

        pk_def = await conn.fetchval(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'bn.history_progress'::regclass AND contype = 'p'"
        )
        assert pk_def == "PRIMARY KEY (symbol, day)"

        idx_def = await conn.fetchval(
            "SELECT indexdef FROM pg_indexes "
            "WHERE schemaname = 'bn' AND tablename = 'history_progress' "
            "AND indexname = 'idx_bn_history_progress_day_state'"
        )
        assert idx_def is not None
        assert "day DESC, state" in idx_def

        # Verify PK uniqueness and CHECK constraints on bn.history_progress
        for idx, state in enumerate(("pending", "done", "error")):
            await conn.execute(
                "INSERT INTO bn.history_progress "
                "(symbol, day, state, rows, source_files) "
                "VALUES ($1, $2, $3, $4, $5::jsonb)",
                sym,
                date(2026, 12, 10 + idx),
                state,
                1440 if state == "done" else 0,
                '{"klines": "ok"}',
            )
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                "INSERT INTO bn.history_progress (symbol, day, state) "
                "VALUES ($1, $2, 'pending')",
                sym,
                date(2026, 12, 10),
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn.history_progress (symbol, day, state) "
                "VALUES ($1, $2, 'running')",
                sym,
                date(2026, 12, 15),
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn.history_progress (symbol, day, state, rows) "
                "VALUES ($1, $2, 'done', -1)",
                sym,
                date(2026, 12, 16),
            )

        # Verify bn.feature_hourly accepts NULL long_liq_usd and short_liq_usd
        nullable = {
            r["column_name"]: r["is_nullable"]
            for r in await conn.fetch(
                "SELECT column_name, is_nullable FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'feature_hourly' "
                "AND column_name IN ('long_liq_usd', 'short_liq_usd')"
            )
        }
        assert nullable == {"long_liq_usd": "YES", "short_liq_usd": "YES"}

        # Seed minute & hourly rows across archive (< 2026-12-21), split day, and live
        await _insert_minute(conn, t_archive_prev, sym, "archive")
        await _insert_minute(conn, t_archive_split, sym, "archive")
        await _insert_minute(conn, t_live_split, sym, "live")

        await _insert_hour(conn, h_archive_prev, sym, None, None, None)
        await _insert_hour(conn, h_archive_split, sym, None, None, None)
        await _insert_hour(conn, h_live_first, sym, 12.5, 25.0, 4)

        # Compress both 2026-12-20 and 2026-12-21 chunks to prove rollback handles
        # compressed chunks via drop_chunks + decompress_chunk before DELETE
        await conn.execute(
            "SELECT public.compress_chunk(chunks.chunk, if_not_compressed => TRUE) "
            "FROM public.show_chunks("
            "    'bn.market_features_1m',"
            "    older_than => TIMESTAMPTZ '2026-12-22 00:00:00+00',"
            "    newer_than => TIMESTAMPTZ '2026-12-19 23:59:59+00'"
            ") AS chunks(chunk)"
        )

        # Run rollback twice to prove idempotence
        await conn.execute(rb_history)
        await conn.execute(rb_history)

        assert await conn.fetchval("SELECT to_regclass('bn.history_progress')") is None

        # Verify minute rows: archive < 2026-12-21 and 2026-12-21 < 08:42 removed;
        # live >= 08:42 preserved
        remaining_minutes = [
            (r["time"], r["data_source"])
            for r in await conn.fetch(
                "SELECT time, data_source FROM bn.market_features_1m "
                "WHERE symbol = $1 ORDER BY time",
                sym,
            )
        ]
        assert remaining_minutes == [(t_live_split, "live")]

        # Verify hourly rows: < 2026-12-21 09:00 removed; >= 09:00 preserved
        remaining_hours = [
            (r["hour"], r["long_liq_usd"], r["short_liq_usd"], r["liq_count"])
            for r in await conn.fetch(
                "SELECT hour, long_liq_usd, short_liq_usd, liq_count "
                "FROM bn.feature_hourly WHERE symbol = $1 ORDER BY hour",
                sym,
            )
        ]
        assert remaining_hours == [(h_live_first, 12.5, 25.0, 4)]

        # After removing NULL archive hours, NOT NULL is restored on bn.feature_hourly
        nullable_after_rb = {
            r["column_name"]: r["is_nullable"]
            for r in await conn.fetch(
                "SELECT column_name, is_nullable FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'feature_hourly' "
                "AND column_name IN ('long_liq_usd', 'short_liq_usd')"
            )
        }
        assert nullable_after_rb == {"long_liq_usd": "NO", "short_liq_usd": "NO"}

        # Clean remigrate restores bn.history_progress and nullable liq columns
        await conn.execute(mig_history)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.history_progress')") is not None
        )
        nullable_remig = {
            r["column_name"]: r["is_nullable"]
            for r in await conn.fetch(
                "SELECT column_name, is_nullable FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'feature_hourly' "
                "AND column_name IN ('long_liq_usd', 'short_liq_usd')"
            )
        }
        assert nullable_remig == {"long_liq_usd": "YES", "short_liq_usd": "YES"}
    finally:
        # Clear any aborted transaction left by a mid-test SQL error so cleanup runs.
        if conn.is_in_transaction():
            await conn.execute("ROLLBACK")
        try:
            await conn.execute(mig_features)
            await conn.execute(mig_history)
            await conn.execute(
                "SELECT public.decompress_chunk(chunks.chunk, if_compressed => TRUE) "
                "FROM public.show_chunks("
                "    'bn.market_features_1m',"
                "    older_than => TIMESTAMPTZ '2026-12-22 00:00:00+00',"
                "    newer_than => TIMESTAMPTZ '2026-12-19 23:59:59+00'"
                ") AS chunks(chunk)"
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = $1", sym
            )
            await conn.execute("DELETE FROM bn.feature_hourly WHERE symbol = $1", sym)
            await conn.execute("DELETE FROM bn.history_progress WHERE symbol = $1", sym)
        finally:
            await conn.close()

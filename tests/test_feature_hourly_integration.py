"""feature_hourly on a private schema. Skipped unless TEST_DATABASE_URL is set."""

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.features.hourly import VALUE_COLUMNS, complete_window, upsert_hours
from scripts.backfill_feature_hourly import backfill

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
ROOT = Path(__file__).parents[1]
UTC = timezone.utc
SOL = "SOL-USDT-SWAP"
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
FIELDS = (
    "time",
    "symbol",
    "price_open",
    "price_high",
    "price_low",
    "price_close",
    "volume_usd",
    "delta_usd",
    "oi_usd",
    "funding_rate",
    "basis_mark_index_bps",
    "obi_10bps",
    "long_liq_usd",
    "short_liq_usd",
    "liq_count",
    "trade_status",
    "oi_status",
    "funding_status",
    "basis_status",
    "obi_10bps_status",
    "account_ls_ratio",
    "top_account_ls_ratio",
    "account_ls_status",
    "top_account_ls_status",
    "top_position_ls_ratio",
    "top_position_ls_status",
    "is_final",
)
MINUTE_DDL = (
    "CREATE TABLE market_features_1m ("
    "time TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, "
    "price_open DOUBLE PRECISION, price_high DOUBLE PRECISION, "
    "price_low DOUBLE PRECISION, price_close DOUBLE PRECISION, "
    "volume_usd DOUBLE PRECISION, delta_usd DOUBLE PRECISION, "
    "oi_usd DOUBLE PRECISION, funding_rate DOUBLE PRECISION, "
    "basis_mark_index_bps DOUBLE PRECISION, obi_10bps DOUBLE PRECISION, "
    "long_liq_usd DOUBLE PRECISION, short_liq_usd DOUBLE PRECISION, "
    "liq_count INTEGER, trade_status TEXT, oi_status TEXT, "
    "funding_status TEXT, basis_status TEXT, obi_10bps_status TEXT, "
    "account_ls_ratio DOUBLE PRECISION, top_account_ls_ratio DOUBLE PRECISION, "
    "account_ls_status TEXT, top_account_ls_status TEXT, "
    "top_position_ls_ratio DOUBLE PRECISION, top_position_ls_status TEXT, "
    "is_final BOOLEAN, "
    "PRIMARY KEY (time, symbol))"
)


def minute(when, symbol=SOL, **extra):
    row = dict.fromkeys(FIELDS)
    row["time"] = when
    row["symbol"] = symbol
    row["is_final"] = True
    row.update(extra)
    return row


async def insert(conn, rows):
    slots = ", ".join(f"${i}" for i in range(1, len(FIELDS) + 1))
    await conn.executemany(
        f"INSERT INTO market_features_1m ({', '.join(FIELDS)}) VALUES ({slots})",
        [tuple(row[name] for name in FIELDS) for row in rows],
    )


@asynccontextmanager
async def database():
    schema = "fh_" + uuid4().hex
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}", public')
        await conn.execute(MINUTE_DDL)
        migration = (ROOT / "scripts/migrate_feature_hourly.sql").read_text()
        await conn.execute(migration)
        await conn.execute(migration)
        await conn.execute((ROOT / "scripts/migrate_no_daily.sql").read_text())
        yield conn
    finally:
        if not conn.is_closed():
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()


def expect(row, **wanted):
    for name, value in wanted.items():
        assert row[name] == value, (name, row[name], value)


async def test_partial_hour_keeps_nulls_order_and_reference_symbols():
    """Five SOL minutes plus a NOT_COLLECTED BTC minute.

    10:00 null open, high 50, low 40, volume 1000 MISSING, oi 0, funding 9
    MISSING, account 1.5, not final.
    10:01 open 10, close 11, high 12, low 9, trade 100/40 VALID, oi 100,
    funding 1, basis 2, obi 0.5, long liq 10 count 2, top account 4, final.
    10:02 open 20, low 8, ZERO trade, oi 999 STALE, funding NULL VALID,
    basis 4, obi -0.5, short liq 4 count 1, account 2.5, top NULL VALID.
    10:50 funding 3 VALID only.
    10:59 close 30, high 15, low 14, delta 5 VALID, oi -5, funding NULL VALID,
    basis 100 INVALID, obi 9 MISSING, account NULL VALID, not final.
    The trailing VALID nulls leave funding_last, account_ls_last, and
    top_account_ls_last on the earlier numbers.
    """
    hour = datetime(2026, 11, 5, 10, tzinfo=UTC)
    later = hour + timedelta(hours=1)
    end = hour + timedelta(hours=2)
    async with database() as conn:
        await insert(
            conn,
            [
                minute(
                    hour - timedelta(minutes=1),
                    price_close=1,
                    volume_usd=1_000_000,
                    trade_status="VALID",
                ),
                minute(
                    hour,
                    price_high=50,
                    price_low=40,
                    volume_usd=1000,
                    delta_usd=100,
                    trade_status="MISSING",
                    oi_usd=0,
                    oi_status="VALID",
                    funding_rate=9,
                    funding_status="MISSING",
                    account_ls_ratio=1.5,
                    account_ls_status="VALID",
                    top_account_ls_ratio=3,
                    top_account_ls_status="INVALID",
                    is_final=False,
                ),
                minute(
                    hour + timedelta(minutes=1),
                    price_open=10,
                    price_high=12,
                    price_low=9,
                    price_close=11,
                    volume_usd=100,
                    delta_usd=40,
                    trade_status="VALID",
                    oi_usd=100,
                    oi_status="VALID",
                    funding_rate=1,
                    funding_status="VALID",
                    basis_mark_index_bps=2,
                    basis_status="VALID",
                    obi_10bps=0.5,
                    obi_10bps_status="VALID",
                    long_liq_usd=10,
                    liq_count=2,
                    account_ls_ratio=9,
                    account_ls_status="INVALID",
                    top_account_ls_ratio=4,
                    top_position_ls_ratio=1.25,
                    top_position_ls_status="VALID",
                    top_account_ls_status="VALID",
                ),
                minute(
                    hour + timedelta(minutes=2),
                    price_open=20,
                    price_low=8,
                    trade_status="ZERO",
                    oi_usd=999,
                    oi_status="STALE",
                    funding_status="VALID",
                    basis_mark_index_bps=4,
                    basis_status="VALID",
                    obi_10bps=-0.5,
                    obi_10bps_status="VALID",
                    short_liq_usd=4,
                    liq_count=1,
                    account_ls_ratio=2.5,
                    account_ls_status="VALID",
                    top_account_ls_status="VALID",
                    top_position_ls_ratio=5,
                    top_position_ls_status="STALE",
                ),
                minute(
                    hour + timedelta(minutes=50),
                    funding_rate=3,
                    funding_status="VALID",
                ),
                minute(
                    hour + timedelta(minutes=59),
                    price_high=15,
                    price_low=14,
                    price_close=30,
                    delta_usd=5,
                    trade_status="VALID",
                    oi_usd=-5,
                    oi_status="VALID",
                    funding_status="VALID",
                    basis_mark_index_bps=100,
                    account_ls_status="VALID",
                    basis_status="INVALID",
                    obi_10bps=9,
                    obi_10bps_status="MISSING",
                    is_final=False,
                ),
                minute(
                    later,
                    price_open=90,
                    price_high=99,
                    price_low=90,
                    price_close=99,
                    volume_usd=7,
                    trade_status="VALID",
                ),
                minute(
                    end,
                    price_close=12345,
                    volume_usd=1,
                    trade_status="VALID",
                ),
                minute(
                    hour + timedelta(minutes=15),
                    BTC,
                    price_open=1,
                    price_high=3,
                    price_low=0.5,
                    price_close=2,
                    volume_usd=50,
                    delta_usd=9,
                    trade_status="NOT_COLLECTED",
                    oi_usd=8,
                    oi_status="VALID",
                ),
            ],
        )
        stats = await upsert_hours(conn, hour, end)
        assert stats == {
            "hours": 2,
            "rows": 3,
            "rows_written": 3,
            "rows_unchanged": 0,
        }
        found = {
            (row["symbol"], row["hour"]): row
            for row in await conn.fetch("SELECT * FROM feature_hourly")
        }
        assert set(found) == {(SOL, hour), (SOL, later), (BTC, hour)}
        expect(
            found[SOL, hour],
            open=10,
            close=30,
            high=50,
            low=8,
            volume_usd=1100,
            trade_volume_usd=100,
            delta_usd=45,
            oi_usd=100,
            funding_avg=2,
            funding_last=3,
            basis_avg=3,
            obi_10bps_avg=0,
            long_liq_usd=10,
            short_liq_usd=4,
            liq_count=3,
            account_ls_last=2.5,
            top_position_ls_last=1.25,
            top_account_ls_last=4,
            minutes=5,
            final_minutes=3,
            trade_minutes=3,
            oi_minutes=1,
            funding_minutes=4,
            basis_minutes=2,
            obi_minutes=2,
        )
        expect(
            found[SOL, later],
            open=90,
            close=99,
            high=99,
            low=90,
            volume_usd=7,
            trade_volume_usd=7,
            delta_usd=None,
            oi_usd=None,
            funding_avg=None,
            funding_last=None,
            basis_avg=None,
            obi_10bps_avg=None,
            long_liq_usd=0,
            short_liq_usd=0,
            liq_count=None,
            account_ls_last=None,
            top_account_ls_last=None,
            minutes=1,
            final_minutes=1,
            trade_minutes=1,
            oi_minutes=0,
            funding_minutes=0,
            basis_minutes=0,
            obi_minutes=0,
        )
        expect(
            found[BTC, hour],
            open=1,
            close=2,
            high=3,
            low=0.5,
            volume_usd=50,
            trade_volume_usd=None,
            delta_usd=None,
            oi_usd=8,
            long_liq_usd=0,
            short_liq_usd=0,
            liq_count=None,
            minutes=1,
            final_minutes=1,
            trade_minutes=0,
            oi_minutes=1,
            funding_minutes=0,
            basis_minutes=0,
            obi_minutes=0,
        )
        fixed = datetime(2020, 1, 1, tzinfo=UTC)
        await conn.execute("UPDATE feature_hourly SET computed_at = $1", fixed)
        again = await upsert_hours(conn, hour, end)
        assert again["rows_written"] == 0 and again["rows_unchanged"] == 3
        stamps = await conn.fetch("SELECT computed_at FROM feature_hourly")
        assert len(stamps) == 3
        assert all(row["computed_at"] == fixed for row in stamps)


async def test_many_rows_in_an_unchanged_hour_write_nothing():
    """Float sums and averages stay bit-stable when the minutes do not change."""
    hour = datetime(2026, 11, 5, 10, tzinfo=UTC)
    rows = []
    for offset in range(40):
        when = hour + timedelta(minutes=offset)
        rows.append(
            minute(
                when,
                price_open=100 + offset * 0.1,
                price_high=110 + offset * 0.1,
                price_low=90 + offset * 0.1,
                price_close=105 + offset * 0.1,
                volume_usd=0.1 * (offset + 1),
                delta_usd=0.1 * offset - 0.3,
                trade_status="VALID",
                funding_rate=0.0001 * (offset + 1),
                funding_status="VALID",
                basis_mark_index_bps=0.2 * offset - 0.15,
                basis_status="VALID",
                obi_10bps=0.01 * offset - 0.05,
                obi_10bps_status="VALID",
                long_liq_usd=0.3 * offset,
                short_liq_usd=0.2 * offset + 0.05,
                liq_count=offset,
            )
        )
    async with database() as conn:
        await insert(conn, rows)
        first = await upsert_hours(conn, hour, hour + timedelta(hours=1))
        assert first["rows_written"] == 1 and first["rows_unchanged"] == 0
        stored = dict(await conn.fetchrow("SELECT * FROM feature_hourly"))
        assert stored["volume_usd"] is not None
        assert stored["funding_avg"] is not None
        second = await upsert_hours(conn, hour, hour + timedelta(hours=1))
        assert second["rows_written"] == 0 and second["rows_unchanged"] == 1
        again = dict(await conn.fetchrow("SELECT * FROM feature_hourly"))
        for name in (*VALUE_COLUMNS, "computed_at"):
            assert again[name] == stored[name], name


async def test_late_liquidation_rewrites_only_that_hour():
    hour = datetime(2026, 11, 5, 10, tzinfo=UTC)
    later = hour + timedelta(hours=1)
    fixed = datetime(2020, 1, 1, tzinfo=UTC)
    async with database() as conn:
        await insert(
            conn,
            [
                minute(
                    hour,
                    price_close=10,
                    long_liq_usd=1,
                    short_liq_usd=1,
                    liq_count=1,
                ),
                minute(
                    hour + timedelta(minutes=30),
                    price_close=11,
                    long_liq_usd=1,
                    short_liq_usd=0,
                    liq_count=1,
                ),
                minute(hour, ETH, price_close=20, long_liq_usd=5),
                minute(later, price_close=30, long_liq_usd=7),
            ],
        )
        first = await upsert_hours(conn, hour, later + timedelta(hours=1))
        assert first["rows_written"] == 3
        await conn.execute("UPDATE feature_hourly SET computed_at = $1", fixed)
        await conn.execute(
            "UPDATE market_features_1m SET long_liq_usd = 4 "
            "WHERE symbol = $1 AND time = $2",
            SOL,
            hour,
        )
        second = await upsert_hours(conn, hour, later + timedelta(hours=1))
        assert second == {
            "hours": 2,
            "rows": 3,
            "rows_written": 1,
            "rows_unchanged": 2,
        }
        changed = await conn.fetchrow(
            "SELECT long_liq_usd, short_liq_usd, close, computed_at "
            "FROM feature_hourly WHERE symbol = $1 AND hour = $2",
            SOL,
            hour,
        )
        assert changed["long_liq_usd"] == 5
        assert changed["short_liq_usd"] == 1
        assert changed["close"] == 11
        assert changed["computed_at"] != fixed
        untouched = await conn.fetch(
            "SELECT symbol, hour, long_liq_usd, computed_at FROM feature_hourly "
            "WHERE NOT (symbol = $1 AND hour = $2) ORDER BY symbol, hour",
            SOL,
            hour,
        )
        assert [(row["symbol"], row["long_liq_usd"]) for row in untouched] == [
            (ETH, 5),
            (SOL, 7),
        ]
        assert [row["computed_at"] for row in untouched] == [fixed, fixed]
        stamp = changed["computed_at"]
        third = await upsert_hours(conn, hour, later + timedelta(hours=1))
        assert third["rows_written"] == 0 and third["rows_unchanged"] == 3
        kept = await conn.fetchval(
            "SELECT computed_at FROM feature_hourly WHERE symbol = $1 AND hour = $2",
            SOL,
            hour,
        )
        assert kept == stamp


async def test_upsert_window_never_includes_the_current_hour():
    now = datetime(2026, 12, 6, 12, 12, 10, tzinfo=UTC)
    start, end = complete_window(now)
    async with database() as conn:
        await insert(
            conn,
            [
                minute(
                    datetime(2026, 12, 5, 11, 59, tzinfo=UTC),
                    price_close=3,
                ),
                minute(
                    datetime(2026, 12, 5, 12, 0, tzinfo=UTC),
                    price_close=4,
                ),
                minute(
                    datetime(2026, 12, 6, 11, 30, tzinfo=UTC),
                    price_close=5,
                ),
                minute(
                    datetime(2026, 12, 6, 12, 0, tzinfo=UTC),
                    price_close=9,
                ),
            ],
        )
        stats = await upsert_hours(conn, start, end)
        assert stats["hours"] == 24
        assert stats["rows_written"] == 2
        found = await conn.fetch("SELECT hour, close FROM feature_hourly ORDER BY hour")
        assert [(row["hour"], row["close"]) for row in found] == [
            (datetime(2026, 12, 5, 12, tzinfo=UTC), 4),
            (datetime(2026, 12, 6, 11, tzinfo=UTC), 5),
        ]


def _hours(rows):
    return [(row["hour"], row["close"]) for row in rows]


async def test_backfill_dry_run_writes_nothing_and_apply_is_idempotent():
    now = datetime(2026, 11, 7, 0, 30, tzinfo=UTC)
    async with database() as conn:
        await insert(
            conn,
            [
                minute(datetime(2026, 11, 5, 10, 30, tzinfo=UTC), price_close=1),
                minute(datetime(2026, 11, 6, 1, tzinfo=UTC), price_close=2),
                minute(datetime(2026, 11, 7, 0, 10, tzinfo=UTC), price_close=99),
            ],
        )
        lines = []
        dry = await backfill(conn, now=now, pause=0, emit=lines.append)
        assert await conn.fetchval("SELECT count(*) FROM feature_hourly") == 0
        assert [item["would_write"] for item in dry] == [1, 1]
        assert lines[0].startswith("2026-11-05T10:00:00+00:00 ")
        assert lines[1].startswith("2026-11-06T00:00:00+00:00 ")
        await backfill(conn, apply=True, now=now, pause=0, emit=lines.append)
        stored = await conn.fetch(
            "SELECT hour, close, computed_at FROM feature_hourly ORDER BY hour"
        )
        assert _hours(stored) == [
            (datetime(2026, 11, 5, 10, tzinfo=UTC), 1),
            (datetime(2026, 11, 6, 1, tzinfo=UTC), 2),
        ]
        stamps = [row["computed_at"] for row in stored]
        second = await backfill(conn, apply=True, now=now, pause=0, emit=lines.append)
        assert [item["rows_written"] for item in second] == [0, 0]
        again = await conn.fetch(
            "SELECT hour, computed_at FROM feature_hourly ORDER BY hour"
        )
        assert [row["computed_at"] for row in again] == stamps


async def test_backfill_start_and_end_limit_the_write():
    now = datetime(2026, 11, 7, 0, 30, tzinfo=UTC)
    start = datetime(2026, 11, 6, tzinfo=UTC)
    end = datetime(2026, 11, 7, tzinfo=UTC)
    async with database() as conn:
        await insert(
            conn,
            [
                minute(datetime(2026, 11, 5, 10, 30, tzinfo=UTC), price_close=1),
                minute(datetime(2026, 11, 6, 1, tzinfo=UTC), price_close=2),
                minute(datetime(2026, 11, 7, 0, 10, tzinfo=UTC), price_close=99),
            ],
        )
        lines = []
        dry = await backfill(
            conn, start=start, end=end, now=now, pause=0, emit=lines.append
        )
        assert await conn.fetchval("SELECT count(*) FROM feature_hourly") == 0
        assert len(dry) == 1 and dry[0]["would_write"] == 1
        await backfill(
            conn,
            apply=True,
            start=start,
            end=end,
            now=now,
            pause=0,
            emit=lines.append,
        )
        found = await conn.fetch("SELECT hour, close FROM feature_hourly ORDER BY hour")
        assert _hours(found) == [(datetime(2026, 11, 6, 1, tzinfo=UTC), 2)]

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
        past_top = (ROOT / "scripts/migrate_top_warning_past_top.sql").read_text()
        await conn.execute(past_top)
        await conn.execute(past_top)
        await conn.execute((ROOT / "scripts/migrate_cycle_library.sql").read_text())
        await conn.execute((ROOT / "scripts/migrate_complete_cycles.sql").read_text())
        from backend.opportunities import top_warning_live as live

        live.reset_history_cache()
        yield conn
    finally:
        from backend.opportunities import top_warning_live as live

        live.reset_history_cache()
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


async def test_top_position_seed_pages_by_open_hour_and_only_updates_nulls(caplog):
    from backend.opportunities import seed_top_position as seed

    cutoff = datetime(2026, 12, 13, 3, tzinfo=UTC)
    hour = timedelta(hours=1)
    early = cutoff - 102 * hour
    fixed = early + hour
    last = cutoff - hour

    async with database() as db:
        await db.executemany(
            """
            INSERT INTO feature_hourly
              (hour, symbol, close, top_position_ls_last, long_liq_usd, short_liq_usd,
               minutes, final_minutes, trade_minutes, oi_minutes, funding_minutes,
               basis_minutes, obi_minutes, computed_at)
            VALUES ($1, $2, 11, $3, 0, 0, 0, 0, 0, 0, 0, 0, 0, $4)
            """,
            [
                (stamp, SOL, value, cutoff)
                for stamp, value in (
                    (early, None),
                    (fixed, 6),
                    (last, None),
                    (cutoff, None),
                )
            ]
            + [(early, "DELISTED-USDT-SWAP", None, cutoff)],
        )

        class OKX:
            def __init__(self, race=False):
                self.cursors = []
                self.race = race

            async def get(self, path, *, instId, period, limit, end):
                assert path == seed.PATH
                if instId == "DELISTED-USDT-SWAP":
                    raise ValueError("OKX code 51001")
                assert (instId, period, limit) == (SOL, "1H", "100")
                self.cursors.append(int(end))
                if len(self.cursors) == 1:
                    if self.race:
                        await db.execute(seed.UPDATE_SQL, SOL, last, 9)
                    return [
                        (str(int((cutoff - n * hour).timestamp() * 1000)), "1.5")
                        for n in range(1, 101)
                    ]
                return [
                    (str(int(stamp.timestamp() * 1000)), "2.5")
                    for stamp in (fixed, early)
                ]

        dry = OKX()
        assert await seed.seed(db, dry, cutoff, 12) == seed.SeedResult(1, 1, 2, 0)
        assert dry.cursors == [
            int(cutoff.timestamp() * 1000),
            int((cutoff - 100 * hour).timestamp() * 1000) - 1,
        ]
        assert (
            await db.fetchval(
                "SELECT top_position_ls_last FROM feature_hourly "
                "WHERE hour=$1 AND symbol=$2",
                early,
                SOL,
            )
            is None
        )
        assert await seed.seed(
            db, OKX(race=True), cutoff, 12, apply=True
        ) == seed.SeedResult(1, 1, 2, 1)
        rows = await db.fetch(
            "SELECT hour, top_position_ls_last, close, computed_at "
            "FROM feature_hourly WHERE symbol=$1 ORDER BY hour",
            SOL,
        )
        assert [tuple(row) for row in rows] == [
            (early, 2.5, 11, cutoff),
            (fixed, 6, 11, cutoff),
            (last, 9, 11, cutoff),
            (cutoff, None, 11, cutoff),
        ]
        assert "DELISTED-USDT-SWAP: ValueError: OKX code 51001" in caplog.text
        assert (
            await db.fetchval(
                "SELECT top_position_ls_last FROM feature_hourly WHERE symbol=$1",
                "DELISTED-USDT-SWAP",
            )
            is None
        )
        await insert(db, [minute(last, price_close=12)])
        await upsert_hours(db, last, cutoff)
        assert (
            await db.fetchval(
                "SELECT top_position_ls_last FROM feature_hourly WHERE hour=$1", last
            )
            == 9
        )


async def test_live_top_warning_postgres_and_events():
    import json

    from backend.opportunities import top_warning_live as live
    from backend.opportunities.top_warning_read import read_top_warnings

    now = datetime(2026, 12, 20, 3, 33, 45, tzinfo=UTC)
    base = now.replace(second=0)
    minute_delta = timedelta(minutes=1)
    async with database() as db:
        await db.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, low, account_ls_last, top_position_ls_last,
               long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes,
               oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            SELECT hour, symbol, 1.5, 0.5, CASE WHEN symbol = $2 THEN 1 END,
                   0, 0, 60, 60, 0, 0, 0, 0, 0
            FROM generate_series($1::timestamptz - interval '210 hours',
                                 $1 - interval '1 hour', interval '1 hour') AS hour
            CROSS JOIN unnest(ARRAY[$2::text, $3::text]) AS symbol
            """,
            now.replace(minute=0, second=0),
            SOL,
            ETH,
        )

        old_hour = now.replace(minute=0, second=0) - timedelta(hours=3)
        await db.execute(
            "UPDATE feature_hourly SET low=0.8 WHERE symbol=$1 AND hour=$2",
            ETH,
            old_hour,
        )
        await insert(db, [minute(old_hour, SOL, price_low=0.1)])

        async def tick(offset, *, ls=1, tp=0.7, missing=False, both=False):
            at = base + offset * minute_delta
            async with db.transaction():
                if not missing:
                    await insert(
                        db,
                        [
                            minute(
                                at,
                                symbol,
                                price_low=1,
                                price_close=2,
                                account_ls_ratio=ls,
                                account_ls_status="VALID",
                                top_position_ls_ratio=tp,
                                top_position_ls_status="VALID",
                                is_final=False,
                            )
                            for symbol in ([SOL, ETH] if both else [SOL])
                        ],
                    )
                await live.run(db, at.replace(second=45))

        await tick(0, both=True)
        lows = await db.fetch("SELECT symbol, low30 FROM top_warning_live")
        assert {row["symbol"]: row["low30"] for row in lows} == {SOL: 1, ETH: 0.8}
        payload = await read_top_warnings(db, now)
        assert [(r.symbol, r.first, r.since) for r in payload.lit] == [(SOL, True, 0)]
        assert [(r.symbol, r.state, r.top.needed) for r in payload.watch] == [
            (ETH, "pump", None)
        ]
        watch = payload.model_dump(mode="json")["watch"][0]
        assert {key: watch[key] for key in ("ls", "tp", "ls_min", "tp_max")} == {
            "ls": 1,
            "tp": 0.7,
            "ls_min": 0.5,
            "tp_max": None,
        }
        assert payload.history[0].lit_at == base
        assert payload.run.next_at == now + minute_delta

        await tick(1, tp=0.8)
        assert (
            await db.fetchval("SELECT state FROM top_warning_live WHERE symbol=$1", SOL)
            == "half"
        )
        await tick(2)
        await tick(8, missing=True)
        assert (
            await db.fetchval("SELECT state FROM top_warning_live WHERE symbol=$1", SOL)
            == "unknown"
        )
        for offset in range(9, 69):
            await tick(offset, ls=0.9, tp=0.8)
        assert await db.fetchval("SELECT cleared_at FROM top_warning_events") is None
        await tick(69, ls=0.9, tp=0.8)
        assert await db.fetchval("SELECT cleared_at FROM top_warning_events") == (
            base + 69 * minute_delta
        )
        await tick(70)
        assert await db.fetchval("SELECT count(*) FROM top_warning_events") == 2
        await insert(db, [minute(base + timedelta(days=1), price_close=3)])
        payload = await read_top_warnings(db, now + timedelta(days=1, minutes=2))
        assert payload.run.status == "stale" and not payload.lit
        assert payload.history[1].change_1d == 0.5
        assert payload.history[1].cleared_at == base + 69 * minute_delta

        await db.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, low, account_ls_last, top_position_ls_last,
               long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes,
               oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            SELECT hour, 'PERF' || n, 1, 0.5, 1, 0, 0, 60, 60, 0, 0, 0, 0, 0
            FROM generate_series($1::timestamptz - interval '40 days',
                                 $1 - interval '1 hour', interval '1 hour') AS hour
            CROSS JOIN generate_series(1, 300) AS n
            """,
            now.replace(minute=0, second=0),
        )
        await db.execute(
            """
            INSERT INTO market_features_1m (time, symbol, price_low, price_close)
            SELECT time, 'PERF' || n, 1, 2
            FROM generate_series($1::timestamptz - interval '24 hours',
                                 $1, interval '1 minute') AS time
            CROSS JOIN generate_series(1, 300) AS n
            """,
            base,
        )
        await db.execute("ANALYZE feature_hourly")
        await db.execute("ANALYZE market_features_1m")
        artifacts = os.environ.get("CI_ARTIFACTS")
        for name, sql, bounds in (
            ("hourly", live.HISTORY_SQL, live.history_bounds(now)),
            ("minutes", live.MINUTES_SQL, live.minute_bounds(now)),
        ):
            plan = json.loads(
                await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *bounds
                )
            )
            if artifacts:
                (Path(artifacts) / f"top-warning-{name}-explain.json").write_text(
                    json.dumps(plan, indent=2) + "\n"
                )
            assert plan[0]["Execution Time"] < 750


@pytest.mark.parametrize(
    ("price", "ls", "tp", "ls_min", "tp_max", "high_since_low", "state"),
    [
        (1.99, 1, 0.7, 0.5, 1, None, "none"),
        (2, 0.99, 0.71, 0.4, 1, 2.2, "pump"),
        (2, 1, 0.71, 0.5, 1, 2.2, "half"),
        (2, 1, 0.7, 0.6, 1, 2.2, "half"),
        (2, 1, 0.7, 0.5, 1, 2.2, "lit"),
        # Rule v2 boundary: 0.70 * high passes, below 0.70 * high is past_top.
        (2.1, 1, 0.7, 0.5, 1, 3.0, "lit"),
        (2.09, 1, 0.7, 0.5, 1, 3.0, "past_top"),
        # Crashed below 2x after pumping (>= 2x) -> still past_top, not none.
        (1.6, 1, 0.7, 0.5, 1, 2.5, "past_top"),
        # Never pumped (high_since_low < 2x) -> none.
        (1.0, 1, 0.7, 0.5, 1, 1.8, "none"),
        # EDEN-like: 0.0824 / 0.0353 = 2.33x, 0.0824 / 0.2067 = 0.399 -> past_top.
        (0.0824, 1.08, 0.86, 0.23, 1.55, 0.2067, "past_top"),
        (2, 1, 0.7, None, 1, 2.2, "pump"),
        (2, None, 0.7, 0.5, 1, 2.2, "pump"),
        (None, None, None, 0.5, 1, None, "unknown"),
    ],
)
def test_top_warning_thresholds(price, ls, tp, ls_min, tp_max, high_since_low, state):
    from backend.opportunities.top_warning_live import evaluate

    low30 = 0.0353 if price == 0.0824 else 1
    assert (
        evaluate(price, ls, tp, low30, ls_min, tp_max, high_since_low=high_since_low)
        == state
    )


async def test_live_top_warning_v2_near_high_gate_low30_at_trap_and_unlit():
    from backend.opportunities import top_warning_live as live

    now = datetime(2026, 12, 20, 10, 0, 45, tzinfo=UTC)
    base = now.replace(second=0)
    hour0 = now.replace(minute=0, second=0)
    eden = "EDEN-USDT-SWAP"
    rebound = "REBOUND-USDT-SWAP"
    spike = "SPIKE-USDT-SWAP"
    async with database() as db:
        # Seed 11d of valid ratios for all three symbols.
        await db.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, low, high, close, account_ls_last, top_position_ls_last,
               long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes,
               oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            SELECT hour, symbol, 0.5, 0.5, 0.5, 0.23, 1.55,
                   0, 0, 60, 60, 0, 0, 0, 0, 0
            FROM generate_series($1::timestamptz - interval '210 hours',
                                 $1 - interval '1 hour', interval '1 hour') AS hour
            CROSS JOIN unnest(ARRAY[$2::text, $3::text, $4::text]) AS symbol
            """,
            hour0,
            eden,
            rebound,
            spike,
        )
        # 1. EDEN-like: low30=0.0353 at -50h, high=0.2067 at -10h, now 0.0824 (-60%).
        await db.execute(
            "UPDATE feature_hourly SET low=0.0353, high=0.04, close=0.04 "
            "WHERE symbol=$1 AND hour=$2",
            eden,
            hour0 - timedelta(hours=50),
        )
        await db.execute(
            "UPDATE feature_hourly SET low=0.10, high=0.2067, close=0.18 "
            "WHERE symbol=$1 AND hour=$2",
            eden,
            hour0 - timedelta(hours=10),
        )
        # 2. low30_at trap: fell from $1.00 (-60h) -> $0.10 (-20h) -> pumped to $0.25.
        await db.execute(
            "UPDATE feature_hourly SET low=0.80, high=1.00, close=0.90 "
            "WHERE symbol=$1 AND hour=$2",
            rebound,
            hour0 - timedelta(hours=60),
        )
        await db.execute(
            "UPDATE feature_hourly SET low=0.10, high=0.12, close=0.11 "
            "WHERE symbol=$1 AND hour=$2",
            rebound,
            hour0 - timedelta(hours=20),
        )
        await db.execute(
            "UPDATE feature_hourly SET low=0.11, high=0.25, close=0.24 "
            "WHERE symbol=$1 AND hour > $2",
            rebound,
            hour0 - timedelta(hours=20),
        )
        # 3. Fast minute spike: low=0.10 at -30m, minute price_high=0.40 at -15m,
        #    then crashes to 0.25 (0.625 * 0.40 < 0.70) -> past_top.
        await insert(
            db,
            [
                minute(
                    base - timedelta(minutes=30),
                    spike,
                    price_low=0.10,
                    price_high=0.12,
                    price_close=0.11,
                ),
                minute(
                    base - timedelta(minutes=15),
                    spike,
                    price_low=0.20,
                    price_high=0.40,
                    price_close=0.38,
                ),
                minute(
                    base,
                    eden,
                    price_low=0.08,
                    price_high=0.085,
                    price_close=0.0824,
                    account_ls_ratio=1.08,
                    account_ls_status="VALID",
                    top_position_ls_ratio=0.86,
                    top_position_ls_status="VALID",
                    is_final=False,
                ),
                minute(
                    base,
                    rebound,
                    price_low=0.24,
                    price_high=0.25,
                    price_close=0.25,
                    account_ls_ratio=1.08,
                    account_ls_status="VALID",
                    top_position_ls_ratio=0.86,
                    top_position_ls_status="VALID",
                    is_final=False,
                ),
                minute(
                    base,
                    spike,
                    price_low=0.24,
                    price_high=0.26,
                    price_close=0.25,
                    account_ls_ratio=1.08,
                    account_ls_status="VALID",
                    top_position_ls_ratio=0.86,
                    top_position_ls_status="VALID",
                    is_final=False,
                ),
            ],
        )
        async with db.transaction():
            await live.run(db, now)

        states = {
            r["symbol"]: r["state"]
            for r in await db.fetch("SELECT symbol, state FROM top_warning_live")
        }
        assert states[eden] == "past_top"
        assert states[rebound] == "lit"
        assert states[spike] == "past_top"
        events = await db.fetch("SELECT symbol, cleared_at FROM top_warning_events")
        assert [(e["symbol"], e["cleared_at"]) for e in events] == [(rebound, None)]

        # Active lit event (rebound) crashes into past_top -> sets unlit_since & clears
        # after 60 minutes.
        for offset in range(1, 62):
            at = base + timedelta(minutes=offset)
            async with db.transaction():
                await insert(
                    db,
                    [
                        minute(
                            at,
                            rebound,
                            price_low=0.16,
                            price_high=0.17,
                            price_close=0.16,
                            account_ls_ratio=1.2,
                            account_ls_status="VALID",
                            top_position_ls_ratio=0.8,
                            top_position_ls_status="VALID",
                            is_final=False,
                        )
                    ],
                )
                await live.run(db, at.replace(second=45))
        assert (
            await db.fetchval(
                "SELECT state FROM top_warning_live WHERE symbol=$1", rebound
            )
            == "past_top"
        )
        cleared = await db.fetchval(
            "SELECT cleared_at FROM top_warning_events WHERE symbol=$1", rebound
        )
        assert cleared == base + timedelta(minutes=61)


async def test_reference_high_v21_meme_eden_fallbacks_and_minute_high():
    from backend.opportunities import reference_high as rh
    from backend.opportunities import top_warning_live as live

    # Run at 10:05:45 UTC so latest_pub = 08:00 and [09:00, 10:05] is unpublished.
    now = datetime(2026, 12, 20, 10, 5, 45, tzinfo=UTC)
    base = now.replace(second=0)
    hour0 = now.replace(minute=0, second=0)
    meme = "MEME-USDT-SWAP"
    eden = "EDEN-USDT-SWAP"
    aband = "ABAND-USDT-SWAP"
    done = "DONE-USDT-SWAP"
    unver = "UNVER-USDT-SWAP"
    fut = "FUT-USDT-SWAP"
    minhi = "MINHI-USDT-SWAP"
    syms = [meme, eden, aband, done, unver, fut, minhi]

    async with database() as db:
        await db.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, low, high, close, account_ls_last, top_position_ls_last,
               long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes,
               oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            SELECT hour, symbol, 0.10, 0.12, 0.11, 0.25, 1.50,
                   0, 0, 60, 60, 0, 0, 0, 0, 0
            FROM generate_series($1::timestamptz - interval '210 hours',
                                 $1 - interval '2 hours', interval '1 hour') AS hour
            CROSS JOIN unnest($2::text[]) AS symbol
            """,
            hour0,
            syms,
        )
        # Old 30d spike to 0.50 (-120h) after low30=0.10 (-150h) for all symbols.
        await db.execute(
            "UPDATE feature_hourly SET low=0.10, high=0.11, close=0.10 WHERE hour=$1",
            hour0 - timedelta(hours=150),
        )
        await db.execute(
            "UPDATE feature_hourly SET low=0.20, high=0.50, close=0.45 WHERE hour=$1",
            hour0 - timedelta(hours=120),
        )
        # MEME: new open cycle starts -10h (low 0.10, high 0.26 at -5h, now 0.24 >= 2x).
        # Old 30d spike (0.50) must NOT make MEME past_top -> stays pump!
        await db.execute(
            "UPDATE feature_hourly SET low=0.18, high=0.26, close=0.25 "
            "WHERE symbol=$1 AND hour=$2",
            meme,
            hour0 - timedelta(hours=5),
        )
        # MINHI: open cycle published hourly high 0.30 at 08:00 (-2h), unpublished
        # minute high 0.60 at 09:30 -> current 0.38 (< 0.70 * 0.60) => past_top!
        await db.execute(
            "UPDATE feature_hourly SET low=0.20, high=0.30, close=0.28 "
            "WHERE symbol=$1 AND hour=$2",
            minhi,
            hour0 - timedelta(hours=2),
        )
        # Seed library_cycles covering all filters:
        await db.execute(
            """
            INSERT INTO library_cycles
              (symbol, direction, kind, status, start_at, start_price, trigger_at,
               extreme_at, extreme_price, end_at, end_reason, sources)
            VALUES
              ($1, 'up', 'fast', 'open', $8, 0.12, $9, $10, 0.26, NULL, NULL,
               ARRAY['detector']),
              ($2, 'up', 'fast', 'open', $11, 0.10, $12, $13, 0.50, NULL, NULL,
               ARRAY['detector']),
              ($3, 'up', 'fast', 'abandoned', $8, 0.12, $9, $10, 0.26, $10,
               'abandoned', ARRAY['detector']),
              ($4, 'up', 'fast', 'complete', $8, 0.12, $9, $10, 0.26, $10,
               'round_trip', ARRAY['detector']),
              ($5, 'up', 'fast', 'open', $8, 0.12, $9, $10, 0.26, NULL,
               'unverified', ARRAY['detector']),
              ($6, 'up', 'fast', 'open', $8, 0.12, $14, $10, 0.26, NULL, NULL,
               ARRAY['detector']),
              ($7, 'up', 'fast', 'open', $8, 0.12, $9, $15, 0.30, NULL, NULL,
               ARRAY['detector'])
            """,
            meme,
            eden,
            aband,
            done,
            unver,
            fut,
            minhi,
            hour0 - timedelta(hours=10),
            hour0 - timedelta(hours=8),
            hour0 - timedelta(hours=5),
            hour0 - timedelta(hours=150),
            hour0 - timedelta(hours=140),
            hour0 - timedelta(hours=120),
            now + timedelta(hours=1),
            hour0 - timedelta(hours=2),
        )
        await insert(
            db,
            [
                minute(
                    hour0 - timedelta(minutes=30),
                    minhi,
                    price_low=0.35,
                    price_high=0.60,
                    price_close=0.55,
                    is_final=False,
                ),
                minute(
                    base,
                    meme,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    eden,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    aband,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    done,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    unver,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    fut,
                    price_low=0.23,
                    price_high=0.245,
                    price_close=0.24,
                    is_final=False,
                ),
                minute(
                    base,
                    minhi,
                    price_low=0.37,
                    price_high=0.39,
                    price_close=0.38,
                    is_final=False,
                ),
            ],
        )

        refs = await rh.read_reference_highs(db, now, syms)
        assert refs[meme].source == "cycle"
        assert refs[meme].high == pytest.approx(0.26)
        assert refs[eden].source == "cycle"
        assert refs[eden].high == pytest.approx(0.50)
        for fallback_sym in (aband, done, unver, fut):
            assert refs[fallback_sym].source == "low30"
            assert refs[fallback_sym].high == pytest.approx(0.50)
        assert refs[minhi].source == "cycle"
        assert refs[minhi].high == pytest.approx(0.60)
        assert refs[minhi].high_at == hour0 - timedelta(minutes=30)

        async with db.transaction():
            await live.run(db, now)

        states = {
            r["symbol"]: r["state"]
            for r in await db.fetch("SELECT symbol, state FROM top_warning_live")
        }
        # MEME stays 'pump' (near new cycle high 0.26, ignores old 30d 0.50 spike).
        assert states[meme] == "pump"
        # EDEN (cycle high == 30d high 0.50), fallbacks, and MINHI (0.38 < 0.7*0.60)
        # are all past_top.
        assert states[eden] == "past_top"
        assert states[aband] == "past_top"
        assert states[done] == "past_top"
        assert states[unver] == "past_top"
        assert states[fut] == "past_top"
        assert states[minhi] == "past_top"

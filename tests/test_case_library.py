"""Case snapshots against the same disposable DB used by M2 integration tests."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from backend.api.routes import library

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
START = datetime(2026, 11, 19, tzinfo=timezone.utc)
MIN = timedelta(minutes=1)
SYMBOL = "BLUR-USDT-SWAP"
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
SETTINGS = SimpleNamespace(library_context_symbols=f"{BTC},{ETH},{SYMBOL},{BTC},EMPTY")


def at(minute):
    return START + minute * MIN


def body(**changes):
    return library.CaseCreate(
        **{
            "symbol": SYMBOL,
            "window_start": START,
            "window_end": at(60),
            "bottom_at": at(1),
            "top_at": at(2),
            "end_bottom_at": at(3),
            "title": "BLUR 周期",
            **changes,
        }
    )


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    connection = await asyncpg.connect(dsn)
    schema = "case_library_" + uuid4().hex
    try:
        await connection.execute(f"CREATE SCHEMA {schema}")
        await connection.execute(f"SET search_path TO {schema}")
        await connection.execute(
            "CREATE TABLE market_features_1m (LIKE public.market_features_1m "
            "INCLUDING DEFAULTS INCLUDING INDEXES)"
        )
        migration = (SCRIPTS / "migrate_case_library.sql").read_text()
        await connection.execute(migration)
        await connection.execute(migration)
        analysis = (SCRIPTS / "migrate_case_analysis.sql").read_text()
        await connection.execute(analysis)
        await connection.execute(analysis)
        yield connection
    finally:
        if connection.is_in_transaction():
            await connection.execute("ROLLBACK")
        await connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await connection.close()


async def seed(db):
    await db.executemany(
        "INSERT INTO market_features_1m "
        "(symbol,time,price_close,is_final,trade_status,volume_usd,book_status,"
        "oi_status,liq_status,oi_time,quality,coverage,age_seconds,source_flags) "
        "VALUES ($1,$2,$3,$4,$5,$6,'STALE','MISSING','NONE_OBSERVED',$2,0,0,0,0)",
        [
            (SYMBOL, at(-1), 99, True, "VALID", 10),
            (SYMBOL, at(0), None, True, None, None),
            (SYMBOL, at(1), 10, True, "ZERO", 0),
            (SYMBOL, at(2), 30, True, "VALID", 52),
            (SYMBOL, at(3), 12, True, "MISSING", None),
            (SYMBOL, at(4), 15, True, "STALE", None),
            (SYMBOL, at(59), 16, True, "VALID", 1),
            (SYMBOL, at(60), 17, False, "VALID", 1),
            (BTC, at(-1), 595, True, "VALID", None),
            (BTC, at(2), 600, False, "NOT_COLLECTED", None),
            (ETH, at(59), 400, True, "VALID", None),
            (ETH, at(60), 405, True, "VALID", None),
        ],
    )


async def test_verbatim_snapshot_preview_patch_and_cascade(db):
    await seed(db)
    draft = await library.preview(SYMBOL, START, at(60), db)
    assert len(draft["series"]) == 60
    assert draft["series"][0]["close"] is None
    assert draft["series"][5]["close"] is None
    assert draft["suggested_markers"] == dict(zip(library.MARKERS, map(at, (1, 2, 3))))
    saved = await library.create_case(body(), db, SETTINGS)
    case_id = saved["id"]
    assert saved["context_symbols"] == [BTC, ETH]
    source = await db.fetch(
        "SELECT * FROM market_features_1m WHERE time >= $1 AND time < $2 "
        "ORDER BY symbol,time",
        START,
        at(60),
    )
    copied = await db.fetch(
        "SELECT * FROM library_case_minutes WHERE case_id=$1 ORDER BY symbol,time",
        case_id,
    )
    assert all(row["case_id"] == case_id for row in copied)
    assert [
        {k: v for k, v in dict(row).items() if k != "case_id"} for row in copied
    ] == [dict(row) for row in source]
    assert (await library.list_cases(db))[0]["id"] == case_id
    summary = saved["summary"]
    assert summary["gap_minutes"] == 60
    assert (summary["minutes_present"], summary["minutes_expected"]) == (6, 60)
    assert summary["status_counts"]["trade_status"] == {
        "NULL": 1,
        "ZERO": 1,
        "VALID": 2,
        "MISSING": 1,
        "STALE": 1,
    }
    assert summary["rise_pct"] == 2
    assert summary["fall_pct"] == pytest.approx(-0.6)
    assert (summary["rise_minutes"], summary["fall_minutes"]) == (1, 1)

    await db.execute("DELETE FROM market_features_1m")
    series = await library.get_series(case_id, db)
    assert list(series) == [SYMBOL, BTC, ETH]
    assert series[SYMBOL][1]["statuses"]["trade_status"] == "ZERO"
    assert not series[SYMBOL][5]["present"]
    assert series[BTC][2]["close"] == 600
    edited = await library.edit_case(case_id, library.CaseEdit(end_bottom_at=at(4)), db)
    assert edited["summary"]["fall_pct"] == pytest.approx(-0.5)
    assert edited["summary"]["fall_minutes"] == 2
    assert (await library.get_case(case_id, db))["summary"] == edited["summary"]
    await library.delete_case(case_id, db)
    assert await db.fetchval("SELECT count(*) FROM library_case_minutes") == 0


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"symbol": "UNKNOWN-USDT-SWAP"}, "未知合约"),
        ({"window_end": at(61)}, "超出最新最终分钟"),
        ({"window_end": at(59)}, "60 分钟至 14 天"),
        ({"window_end": at(14 * 1440 + 1)}, "60 分钟至 14 天"),
        ({"window_end": at(60) + timedelta(seconds=1)}, "整分钟"),
        ({"window_start": at(-2)}, "早于最早保留分钟"),
        ({"top_at": at(1)}, "顺序"),
        ({"end_bottom_at": at(60)}, "顺序"),
        ({"bottom_at": at(0)}, "真实收盘价"),
        ({"end_bottom_at": at(6)}, "真实收盘价"),
    ],
)
async def test_save_rejections_are_atomic(db, changes, reason):
    await seed(db)
    with pytest.raises(HTTPException, match=reason) as error:
        await library.create_case(body(**changes), db, SETTINGS)
    assert 400 <= error.value.status_code < 500
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0
    assert await db.fetchval("SELECT count(*) FROM library_case_minutes") == 0


async def test_preview_and_save_reject_non_final(db):
    await seed(db)
    await db.execute(
        "UPDATE market_features_1m SET is_final=NULL WHERE symbol=$1 AND time=$2",
        SYMBOL,
        at(4),
    )
    with pytest.raises(HTTPException, match="尚未最终确定"):
        await library.preview(SYMBOL, START, at(60), db)
    with pytest.raises(HTTPException, match="尚未最终确定"):
        await library.create_case(body(), db, SETTINGS)
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0


@pytest.mark.parametrize(
    ("closes", "expected", "missing"),
    [
        ([1, 1, 9, 9, 3, 3], (0, 2, 4), []),
        ([9, None, 3], (None, 0, 2), ["bottom_at"]),
        ([3, 9], (0, 1, None), ["end_bottom_at"]),
    ],
)
def test_suggestions_take_first_tie_and_report_edges(closes, expected, missing):
    rows = [{"time": at(i), "price_close": close} for i, close in enumerate(closes)]
    points, absent = library.suggested_markers(rows[::-1])
    assert tuple(points.values()) == tuple(
        None if i is None else at(i) for i in expected
    )
    assert absent == missing


async def test_stored_schema_parity_and_migration_roundtrip(db):
    # Check the deployed CI schema too, so a later source migration cannot
    # silently pass just because a fresh LIKE encountered the added column.
    async def shape(table):
        return dict(
            await db.fetch(
                "SELECT attname, format_type(atttypid,atttypmod) FROM pg_attribute "
                "WHERE attrelid=$1::text::regclass AND attnum>0 AND NOT attisdropped",
                table,
            )
        )

    for schema in ("", "public."):
        source = await shape(schema + "market_features_1m")
        stored = await shape(schema + "library_case_minutes")
        assert {name: stored.get(name) for name in source} == source
        assert stored["case_id"] == "uuid"

    # Digests and analyses reference library_cases. Drop those first.
    analysis_rollback = (SCRIPTS / "rollback_case_analysis.sql").read_text()
    library_rollback = (SCRIPTS / "rollback_case_library.sql").read_text()
    for _ in range(2):
        await db.execute(analysis_rollback)
        await db.execute(library_rollback)
    dropped = (
        "library_case_analyses",
        "library_case_digests",
        "library_cases",
        "library_case_minutes",
    )
    for name in dropped:
        assert (
            await db.fetchval(
                "SELECT to_regclass(current_schema() || '.' || $1::text)",
                name,
            )
            is None
        )
    await db.execute((SCRIPTS / "migrate_case_library.sql").read_text())
    await db.execute((SCRIPTS / "migrate_case_analysis.sql").read_text())
    assert (await shape("library_case_minutes"))["case_id"] == "uuid"
    for name in dropped:
        assert (
            await db.fetchval(
                "SELECT to_regclass(current_schema() || '.' || $1::text)",
                name,
            )
            is not None
        )

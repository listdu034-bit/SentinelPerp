"""Case snapshots against the same disposable DB used by M2 integration tests."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from backend.api.routes import library
from backend.library.analysis import ensure_digest
from backend.library.cases import create_case as save_case
from backend.library.digest import digest_key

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
        movers = (SCRIPTS / "migrate_mover_events.sql").read_text()
        await connection.execute(movers)
        await connection.execute(movers)
        mover_cases = (SCRIPTS / "migrate_mover_cases.sql").read_text()
        await connection.execute(mover_cases)
        await connection.execute(mover_cases)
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
    assert (await library.list_cases(db))["cases"][0]["id"] == case_id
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

    # Simulate an existing library snapshot table from before the ratio deploy.
    ratio_columns = {
        "top_position_ls_ratio": "double precision",
        "top_position_ls_status": "text",
        "top_position_ls_time": "timestamp with time zone",
    }
    await db.execute((SCRIPTS / "rollback_case_minutes_top_position.sql").read_text())
    assert ratio_columns.keys().isdisjoint(await shape("library_case_minutes"))
    migration = (SCRIPTS / "migrate_case_minutes_top_position.sql").read_text()
    await db.execute(migration)
    await db.execute(migration)
    source = await shape("market_features_1m")
    stored = await shape("library_case_minutes")
    assert {name: stored.get(name) for name in source} == source
    assert {name: stored[name] for name in ratio_columns} == ratio_columns
    assert (
        await db.fetchval(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema=current_schema() AND table_name='library_case_minutes' "
            "AND column_name=ANY($1::text[]) AND is_nullable='YES'",
            list(ratio_columns),
        )
        == 3
    )

    # Digests, analyses, and mover_events.case_id all reference library_cases.
    # Drop that dependency before the library. The column rollback is not
    # idempotent once the tables are gone, so it runs once; the drops run twice.
    # Production rollbacks stay without CASCADE. Re-apply in CI order so a
    # later test on this connection still sees mover events and case columns.
    mover_cases_rollback = (SCRIPTS / "rollback_mover_cases.sql").read_text()
    mover_events_rollback = (SCRIPTS / "rollback_mover_events.sql").read_text()
    analysis_rollback = (SCRIPTS / "rollback_case_analysis.sql").read_text()
    library_rollback = (SCRIPTS / "rollback_case_library.sql").read_text()
    await db.execute(mover_cases_rollback)
    for _ in range(2):
        await db.execute(mover_events_rollback)
        await db.execute(analysis_rollback)
        await db.execute(library_rollback)
    dropped = (
        "library_case_analyses",
        "library_case_digests",
        "library_cases",
        "library_case_minutes",
        "mover_events",
        "mover_engine_state",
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
    await db.execute((SCRIPTS / "migrate_mover_events.sql").read_text())
    await db.execute((SCRIPTS / "migrate_mover_cases.sql").read_text())
    assert (await shape("library_case_minutes"))["case_id"] == "uuid"
    for name in dropped:
        assert (
            await db.fetchval(
                "SELECT to_regclass(current_schema() || '.' || $1::text)",
                name,
            )
            is not None
        )
    assert (
        await db.fetchval(
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = 'mover_events' "
            "AND column_name = 'case_skip_reason'"
        )
        == 1
    )


TAG = "上涨期资金费走高"


async def _save_tagged(db, **changes):
    saved = await library.create_case(body(**changes), db, SETTINGS)
    await db.execute(
        "UPDATE library_case_minutes SET funding_rate=$4, funding_status='VALID' "
        "WHERE case_id=$1 AND symbol=$2 AND time=$3",
        saved["id"],
        SYMBOL,
        at(1),
        0.001,
    )
    digest = await ensure_digest(db, saved)
    assert TAG in [tag["tag"] for tag in digest["tags"]]
    return saved, digest


async def _store_analysis(db, case_id, fingerprint, driver):
    await db.execute(
        "INSERT INTO library_case_analyses "
        "(id,case_id,fingerprint,prompt_version,provider,model,status,input,result) "
        "VALUES ($1,$2,$3,'case-v2','deepseek','test-model','completed',"
        "'{}'::jsonb,$4::jsonb)",
        uuid4(),
        case_id,
        fingerprint,
        json.dumps({"driver": driver}),
    )


async def _shift_key(db, case_id):
    await db.execute(
        "UPDATE library_case_digests SET digest_key=$2 WHERE case_id=$1",
        case_id,
        "digest-v1",
    )


def _by_id(items):
    return {item["id"]: item for item in items}


async def test_list_recomputes_a_digest_miss_and_then_only_looks_it_up(db, monkeypatch):
    await seed(db)
    saved, digest = await _save_tagged(db)
    await _store_analysis(db, saved["id"], digest["fingerprint"], "leverage")
    await _shift_key(db, saved["id"])
    item = (await library.list_cases(db))["cases"][0]
    assert item["analysis_status"] == "completed"
    assert item["driver"] == "leverage"
    assert TAG in item["rule_tags"]
    current = digest_key(
        await db.fetchrow("SELECT * FROM library_cases WHERE id=$1", saved["id"])
    )
    assert (
        await db.fetchval(
            "SELECT digest_key FROM library_case_digests "
            "WHERE case_id=$1 AND fingerprint=$2",
            saved["id"],
            digest["fingerprint"],
        )
        == current
    )
    count = await db.fetchval("SELECT count(*) FROM library_case_digests")
    called = False

    async def forbidden(pool, case, rows=None, *, refresh=False):
        del pool, case, rows, refresh
        nonlocal called
        called = True
        raise RuntimeError("second list should not compute")

    monkeypatch.setattr(library, "ensure_digest", forbidden)
    again = (await library.list_cases(db))["cases"][0]
    assert called is False
    assert again["analysis_status"] == "completed"
    assert again["driver"] == "leverage"
    assert TAG in again["rule_tags"]
    assert await db.fetchval("SELECT count(*) FROM library_case_digests") == count


async def test_list_stays_stale_when_markers_change_the_fingerprint(db):
    await seed(db)
    saved, digest = await _save_tagged(db)
    await _store_analysis(db, saved["id"], digest["fingerprint"], "leverage")
    await db.execute(
        "UPDATE library_cases SET end_bottom_at=$2 WHERE id=$1",
        saved["id"],
        at(4),
    )
    item = (await library.list_cases(db))["cases"][0]
    assert item["analysis_status"] == "stale"
    assert item["driver"] == "leverage"
    assert TAG in item["rule_tags"]
    stored = await db.fetchrow("SELECT * FROM library_cases WHERE id=$1", saved["id"])
    fresh = await db.fetchval(
        "SELECT fingerprint FROM library_case_digests "
        "WHERE case_id=$1 AND digest_key=$2",
        saved["id"],
        digest_key(stored),
    )
    assert fresh is not None
    assert fresh != digest["fingerprint"]


async def test_list_digest_failure_is_unknown_and_leaves_other_cases(
    db, monkeypatch, caplog
):
    await seed(db)
    good, good_digest = await _save_tagged(db)
    await _store_analysis(db, good["id"], good_digest["fingerprint"], "leverage")
    await _shift_key(db, good["id"])
    bad = await library.create_case(body(title="BILL 周期"), db, SETTINGS)
    await _store_analysis(db, bad["id"], "f" * 64, "short_squeeze")
    await db.execute(
        "UPDATE library_cases SET created_at=$2 WHERE id=$1", bad["id"], at(30)
    )
    await db.execute(
        "UPDATE library_cases SET created_at=$2 WHERE id=$1", good["id"], at(0)
    )

    async def explode(pool, case, rows=None, *, refresh=False):
        if case["id"] == bad["id"]:
            raise RuntimeError("digest failed")
        return await ensure_digest(pool, case, rows, refresh=refresh)

    monkeypatch.setattr(library, "ensure_digest", explode)
    listed = _by_id((await library.list_cases(db))["cases"])
    assert listed[bad["id"]]["analysis_status"] == "unknown"
    assert listed[bad["id"]]["driver"] == "short_squeeze"
    assert listed[bad["id"]]["rule_tags"] == []
    assert listed[good["id"]]["analysis_status"] == "completed"
    assert listed[good["id"]]["driver"] == "leverage"
    assert TAG in listed[good["id"]]["rule_tags"]
    assert caplog.text.count("case_list_digest_failed") == 1
    assert f"case_list_digest_failed case_id={good['id']} exc_type=" not in caplog.text
    assert (
        f"case_list_digest_failed case_id={bad['id']} exc_type=RuntimeError"
        in caplog.text
    )


async def test_mover_case_is_queued_until_kept_or_deleted(db):
    await seed(db)
    saved = await save_case(
        db,
        body().model_dump(),
        context=[],
        source="mover",
        review="pending",
    )
    event_id = await db.fetchval(
        "INSERT INTO mover_events ("
        "symbol, opened_at, last_trigger_at, max_change_24h, "
        "low_at, low_price, peak_at, peak_price, last_at, last_price, status, "
        "back_at, case_id"
        ") VALUES ($1,$2,$2,1,$3,10,$4,20,$4,12,'back',$5,$6) RETURNING id",
        SYMBOL,
        START,
        at(1),
        at(2),
        at(5),
        saved["id"],
    )
    await db.execute(
        "INSERT INTO mover_events ("
        "symbol, opened_at, last_trigger_at, max_change_24h, "
        "low_at, low_price, peak_at, peak_price, last_at, last_price, status, "
        "ended_at, case_skip_reason"
        ") VALUES ($1,$2,$2,0.1,$2,10,$2,10,$2,10,'ended',$2,'no_fall')",
        "NOFALL-USDT-SWAP",
        START,
    )
    listed = await library.list_cases(db)
    assert listed["skipped_no_fall"] == 1
    item = listed["cases"][0]
    assert item["source"] == "mover"
    assert item["review"] == "pending"
    assert item["analysis_status"] == "queued"
    assert item["mover_event_id"] == event_id
    assert item["back_at"] == at(5)
    edited = await library.edit_case(saved["id"], library.CaseEdit(notes="看过"), db)
    assert edited["review"] == "kept"
    assert edited["mover_event_id"] == event_id
    assert (
        await db.fetchval("SELECT review FROM library_cases WHERE id=$1", saved["id"])
        == "kept"
    )
    await library.delete_case(saved["id"], db)
    dismissed = await db.fetchrow(
        "SELECT case_id, case_dismissed_at FROM mover_events WHERE id=$1", event_id
    )
    assert dismissed["case_id"] is None
    assert dismissed["case_dismissed_at"] is not None
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0

"""Mover cases against the disposable M2 database."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from backend.api.routes import library
from backend.library.cases import case_title
from backend.library.mover_cases import run_mover_cases

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
UTC = timezone.utc
SYMBOL = "RIVER-USDT-SWAP"
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
BOTTOM = datetime(2026, 11, 29, 16, tzinfo=UTC)
TOP = BOTTOM + timedelta(hours=4)
END_BOTTOM = BOTTOM + timedelta(hours=8)
START = BOTTOM - timedelta(hours=24)
END = END_BOTTOM + timedelta(hours=12)
SETTINGS = SimpleNamespace(
    library_context_symbols=f"{BTC},{ETH}",
    mover_cases_enabled=True,
    mover_cases_per_run=1,
)


class Analyses:
    def __init__(self, configured=True):
        self._configured = configured
        self.persisted = []
        self.requested = []
        self.error = None

    def configured(self):
        return self._configured

    async def persist(self, case_id):
        self.persisted.append(case_id)

    async def request(self, case_id):
        self.requested.append(case_id)
        if self.error == "overflow":
            raise OverflowError("full")


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    connection = await asyncpg.connect(dsn)
    schema = "mover_cases_" + uuid4().hex
    try:
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        await connection.execute(f'SET search_path TO "{schema}"')
        await connection.execute(
            "CREATE TABLE market_features_1m (LIKE public.market_features_1m "
            "INCLUDING DEFAULTS INCLUDING INDEXES)"
        )
        for name in (
            "migrate_case_library.sql",
            "migrate_case_analysis.sql",
            "migrate_mover_events.sql",
            "migrate_mover_cases.sql",
        ):
            migration = (SCRIPTS / name).read_text()
            await connection.execute(migration)
            await connection.execute(migration)
        yield connection
    finally:
        if connection.is_in_transaction():
            await connection.execute("ROLLBACK")
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await connection.close()


async def insert_event(db, **overrides):
    row = {
        "symbol": SYMBOL,
        "opened_at": BOTTOM,
        "last_trigger_at": TOP,
        "max_change_24h": 1,
        "low_at": BOTTOM,
        "low_price": 10,
        "peak_at": TOP,
        "peak_price": 20,
        "trough_at": END_BOTTOM,
        "trough_price": 10,
        "back_at": END_BOTTOM,
        "last_at": END_BOTTOM,
        "last_price": 10,
        "status": "back",
        "ended_at": None,
    }
    row.update(overrides)
    return await db.fetchval(
        "INSERT INTO mover_events ("
        "symbol, opened_at, last_trigger_at, max_change_24h, "
        "low_at, low_price, peak_at, peak_price, trough_at, trough_price, "
        "back_at, last_at, last_price, status, ended_at"
        ") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) "
        "RETURNING id",
        row["symbol"],
        row["opened_at"],
        row["last_trigger_at"],
        row["max_change_24h"],
        row["low_at"],
        row["low_price"],
        row["peak_at"],
        row["peak_price"],
        row["trough_at"],
        row["trough_price"],
        row["back_at"],
        row["last_at"],
        row["last_price"],
        row["status"],
        row["ended_at"],
    )


async def minute(db, symbol, when, close):
    await db.execute(
        "INSERT INTO market_features_1m "
        "(symbol,time,price_close,is_final,trade_status,volume_usd,book_status,"
        "oi_status,liq_status,oi_time,quality,coverage,age_seconds,source_flags) "
        "VALUES ($1,$2,$3,TRUE,'VALID',1,'STALE','MISSING','NONE_OBSERVED',$2,0,0,0,0)",
        symbol,
        when,
        close,
    )


async def seed_river(db, **overrides):
    event_id = await insert_event(db, **overrides)
    for symbol, when, close in (
        (SYMBOL, START, 9),
        (SYMBOL, BOTTOM, 10),
        (SYMBOL, TOP, 20),
        (SYMBOL, END_BOTTOM, 10),
        (SYMBOL, END, 11),
        (BTC, BOTTOM, 100),
        (ETH, TOP, 200),
    ):
        await minute(db, symbol, when, close)
    return event_id


async def test_job_creates_one_case_and_skips_no_fall_once(db):
    event_id = await seed_river(db)
    await insert_event(
        db,
        symbol="NOFALL-USDT-SWAP",
        opened_at=BOTTOM + timedelta(days=1),
        status="ended",
        back_at=None,
        peak_price=100,
        trough_price=90,
        ended_at=END_BOTTOM,
    )
    analyses = Analyses()
    first = await run_mover_cases(db, SETTINGS, analyses, {})
    case = await db.fetchrow("SELECT * FROM library_cases")
    assert first["created"] == 1
    assert first["skipped"] == 1
    assert case["source"] == "mover"
    assert case["review"] == "pending"
    assert case["title"] == case_title(SYMBOL, BOTTOM, 1.0, -0.5)
    assert case["title"] == "RIVER 11-30 +100% / −50%"
    assert list(case["context_symbols"]) == [BTC, ETH]
    assert (
        await db.fetchval("SELECT case_id FROM mover_events WHERE id=$1", event_id)
        == case["id"]
    )
    copied = await db.fetch(
        "SELECT symbol, time FROM library_case_minutes ORDER BY symbol, time"
    )
    assert [(row["symbol"], row["time"]) for row in copied] == [
        (BTC, BOTTOM),
        (ETH, TOP),
        (SYMBOL, START),
        (SYMBOL, BOTTOM),
        (SYMBOL, TOP),
        (SYMBOL, END_BOTTOM),
    ]
    assert (
        await db.fetchval(
            "SELECT case_skip_reason FROM mover_events WHERE symbol=$1",
            "NOFALL-USDT-SWAP",
        )
        == "no_fall"
    )
    assert analyses.persisted == [case["id"]]
    second = await run_mover_cases(db, SETTINGS, analyses, {})
    assert second["created"] == 0
    assert second["skipped"] == 0
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 1
    assert analyses.persisted == [case["id"]]


async def test_a_waiting_event_does_not_block_a_newer_one(db):
    waiting = datetime(2026, 6, 1, tzinfo=UTC)
    wait_id = await insert_event(
        db,
        symbol="WAIT-USDT-SWAP",
        opened_at=waiting,
        low_at=waiting,
        peak_at=waiting + timedelta(hours=4),
        back_at=waiting + timedelta(hours=8),
        trough_at=waiting + timedelta(hours=8),
        last_at=waiting + timedelta(hours=8),
    )
    await minute(db, "WAIT-USDT-SWAP", waiting + timedelta(hours=9), 10)
    river_id = await seed_river(db)
    result = await run_mover_cases(db, SETTINGS, None, {})
    assert result["created"] == 1
    assert (
        await db.fetchval("SELECT case_id FROM mover_events WHERE id=$1", wait_id)
        is None
    )
    assert (
        await db.fetchval(
            "SELECT case_skip_reason FROM mover_events WHERE id=$1", wait_id
        )
        is None
    )
    assert (
        await db.fetchval("SELECT case_id FROM mover_events WHERE id=$1", river_id)
        is not None
    )


async def test_a_dismissed_event_is_not_recreated(db):
    event_id = await seed_river(db)
    await db.execute(
        "UPDATE mover_events SET case_dismissed_at=now() WHERE id=$1", event_id
    )
    result = await run_mover_cases(db, SETTINGS, None, {})
    assert result == {
        "created": 0,
        "skipped": 0,
        "analysed": 0,
        "pending_events": 0,
    }
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0
    assert (
        await db.fetchval("SELECT case_id FROM mover_events WHERE id=$1", event_id)
        is None
    )


async def test_too_long_is_recorded_once(db):
    bottom = datetime(2026, 1, 1, tzinfo=UTC)
    end_bottom = bottom + timedelta(hours=336)
    await insert_event(
        db,
        opened_at=bottom,
        low_at=bottom,
        peak_at=bottom + timedelta(hours=1),
        back_at=end_bottom,
        trough_at=end_bottom,
        last_at=end_bottom,
    )
    await minute(db, SYMBOL, end_bottom + timedelta(hours=12), 10)
    first = await run_mover_cases(db, SETTINGS, None, {})
    second = await run_mover_cases(db, SETTINGS, None, {})
    assert first["skipped"] == 1
    assert first["created"] == 0
    assert second["skipped"] == 0
    assert await db.fetchval("SELECT case_skip_reason FROM mover_events") == "too_long"
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0


async def test_bounds_failures_skip_after_three_runs(db):
    await insert_event(db)
    await minute(db, SYMBOL, END, 11)
    attempts = {}
    for _ in range(2):
        result = await run_mover_cases(db, SETTINGS, None, attempts)
        assert result["created"] == 0
        assert result["skipped"] == 0
    result = await run_mover_cases(db, SETTINGS, None, attempts)
    assert result["skipped"] == 1
    assert attempts == {}
    assert await db.fetchval("SELECT case_skip_reason FROM mover_events") == "bounds"
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 0


async def test_skip_locked_does_not_create_or_skip(db):
    event_id = await seed_river(db)
    schema = await db.fetchval("SELECT current_schema()")
    other = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    try:
        await other.execute(f'SET search_path TO "{schema}"')
        async with db.transaction():
            await db.fetchrow(
                "SELECT id FROM mover_events WHERE id=$1 FOR UPDATE", event_id
            )
            result = await run_mover_cases(other, SETTINGS, None, {})
            assert result["created"] == 0
            assert result["skipped"] == 0
        assert (
            await db.fetchval("SELECT case_id FROM mover_events WHERE id=$1", event_id)
            is None
        )
        assert (
            await db.fetchval(
                "SELECT case_skip_reason FROM mover_events WHERE id=$1", event_id
            )
            is None
        )
        assert await db.fetchval("SELECT count(*) FROM library_cases") == 0
    finally:
        await other.close()


async def test_manual_create_after_the_job_is_a_conflict(db):
    event_id = await seed_river(db)
    assert (await run_mover_cases(db, SETTINGS, None, {}))["created"] == 1
    saved = await db.fetchrow("SELECT * FROM library_cases")
    with pytest.raises(HTTPException) as error:
        await library.create_case(
            library.CaseCreate(
                symbol=saved["symbol"],
                window_start=saved["window_start"],
                window_end=saved["window_end"],
                bottom_at=saved["bottom_at"],
                top_at=saved["top_at"],
                end_bottom_at=saved["end_bottom_at"],
                title="RIVER 再次保存",
                mover_event_id=event_id,
            ),
            db,
            SETTINGS,
        )
    assert error.value.status_code == 409
    assert error.value.detail == "该异动已存入特征库。"
    assert await db.fetchval("SELECT count(*) FROM library_cases") == 1


async def insert_case(db, *, source, review, created_at, symbol):
    case_id = uuid4()
    start = datetime(2026, 11, 1, tzinfo=UTC)
    await db.execute(
        "INSERT INTO library_cases ("
        "id, symbol, window_start, window_end, bottom_at, top_at, end_bottom_at, "
        "title, source, review, created_at"
        ") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
        case_id,
        symbol,
        start,
        start + timedelta(minutes=60),
        start + timedelta(minutes=1),
        start + timedelta(minutes=2),
        start + timedelta(minutes=3),
        "标题",
        source,
        review,
        created_at,
    )
    return case_id


async def test_requests_the_oldest_mover_case_without_an_analysis(db):
    start = datetime(2026, 11, 1, tzinfo=UTC)
    await insert_case(
        db,
        source="manual",
        review="kept",
        created_at=start,
        symbol="BLUR-USDT-SWAP",
    )
    failed = await insert_case(
        db,
        source="mover",
        review="pending",
        created_at=start + timedelta(minutes=1),
        symbol=SYMBOL,
    )
    older = await insert_case(
        db,
        source="mover",
        review="pending",
        created_at=start + timedelta(minutes=2),
        symbol="SOL-USDT-SWAP",
    )
    newer = await insert_case(
        db,
        source="mover",
        review="pending",
        created_at=start + timedelta(minutes=3),
        symbol="DOGE-USDT-SWAP",
    )
    await db.execute(
        "INSERT INTO library_case_analyses ("
        "id, case_id, fingerprint, prompt_version, provider, model, status, input"
        ") VALUES ($1,$2,'fp','v','openai','m','failed','{}'::jsonb)",
        uuid4(),
        failed,
    )
    analyses = Analyses()
    result = await run_mover_cases(db, SETTINGS, analyses, {})
    assert result["analysed"] == 1
    assert analyses.requested == [older]
    assert newer not in analyses.requested
    analyses.error = "overflow"
    result = await run_mover_cases(db, SETTINGS, analyses, {})
    assert result["analysed"] == 0
    assert analyses.requested == [older, older]
    quiet = Analyses(configured=False)
    result = await run_mover_cases(db, SETTINGS, quiet, {})
    assert result["analysed"] == 0
    assert quiet.requested == []

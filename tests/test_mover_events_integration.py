"""mover_events on a private schema. Skipped unless TEST_DATABASE_URL is set."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from asyncpg.exceptions import UniqueViolationError
from fastapi import HTTPException

from backend.api.routes import library
from backend.api.routes.movers import get_mover, list_movers, mover_summary
from backend.features.rolling import MINUTE
from backend.movers.engine import Bar, fold
from backend.movers.live import _write

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
ROOT = Path(__file__).parents[1]
SOL = "SOL-USDT-SWAP"


def sql(name):
    return (ROOT / "scripts" / name).read_text()


def bar(when, close, low, high):
    return Bar(when, SOL, high, low, close, True)


async def test_migration_engine_unique_open_and_case_link():
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    case_start = (now - timedelta(days=2)).replace(hour=0, minute=0)
    trigger = case_start - timedelta(days=2)
    base = trigger - timedelta(hours=24)
    later = trigger + timedelta(hours=1)
    schema = "mover_it_" + uuid4().hex
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            "CREATE TABLE market_features_1m ("
            "time TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, "
            "price_high DOUBLE PRECISION, price_low DOUBLE PRECISION, "
            "price_close DOUBLE PRECISION, is_final BOOLEAN, "
            "PRIMARY KEY (symbol, time))"
        )
        for name in (
            "migrate_case_library.sql",
            "migrate_mover_events.sql",
            "migrate_mover_cases.sql",
            "migrate_cycle_library.sql",
            "migrate_complete_cycles.sql",
            "migrate_cycle_watch.sql",
            "migrate_cycle_watch_kind.sql",
        ):
            text = sql(name)
            await conn.execute(text)
            await conn.execute(text)
        await conn.executemany(
            "INSERT INTO market_features_1m "
            "(time,symbol,price_high,price_low,price_close,is_final) "
            "VALUES ($1,$2,$3,$4,$5,TRUE)",
            [
                (base, SOL, 100, 50, 100),
                (trigger, SOL, 130, 80, 120),
                (later, SOL, 160, 90, 140),
                *[(case_start + i * MINUTE, SOL, 12, 10, 11) for i in range(60)],
            ],
        )
        state = fold(
            [
                bar(base, 100, 50, 100),
                bar(trigger, 120, 80, 130),
                bar(later, 140, 90, 160),
            ],
            [],
        )
        await _write(conn, state)
        stored = await conn.fetchrow("SELECT * FROM mover_events")
        assert stored["symbol"] == SOL
        assert stored["opened_at"] == trigger
        assert stored["peak_price"] == 160
        assert stored["low_price"] == 80
        state.events[0].peak_price = 170
        state.events[0].persisted = True
        await _write(conn, state)
        updated = await conn.fetchrow("SELECT peak_price, case_id FROM mover_events")
        assert updated["peak_price"] == 170
        assert updated["case_id"] is None
        with pytest.raises(UniqueViolationError):
            await conn.execute(
                "INSERT INTO mover_events ("
                "symbol, opened_at, last_trigger_at, max_change_24h, "
                "low_at, low_price, peak_at, peak_price, last_at, last_price, status"
                ") VALUES ($1,$2,$2,0.2,$2,1,$2,1,$2,1,'rising')",
                SOL,
                trigger + timedelta(days=1),
            )
        body = library.CaseCreate(
            symbol=SOL,
            window_start=case_start,
            window_end=case_start + timedelta(minutes=60),
            bottom_at=case_start + MINUTE,
            top_at=case_start + 2 * MINUTE,
            end_bottom_at=case_start + 3 * MINUTE,
            title="SOL 周期",
            mover_event_id=stored["id"],
        )
        saved = await library.create_case(
            body, conn, SimpleNamespace(library_context_symbols="")
        )
        linked = await conn.fetchval(
            "SELECT case_id FROM mover_events WHERE id=$1", stored["id"]
        )
        assert linked == saved["id"]
        listed = await list_movers(conn, days=30)
        assert [item["id"] for item in listed] == [stored["id"]]
        detail = await get_mover(stored["id"], conn)
        assert detail["window_end"] <= detail["window_start"] + timedelta(days=14)
        assert detail["data_expires_at"] == detail["window_start"] + timedelta(days=60)
        assert detail["cycle_state"] is None
        cycle_id = await conn.fetchval(
            """INSERT INTO library_cycles
               (symbol, direction, kind, status, start_at, start_price, trigger_at,
                extreme_at, extreme_price, evaluated_at, sources)
               VALUES ($1,'up','fast','open',$2,80,$3,$4,170,
                       $4::timestamptz + interval '3 hours',ARRAY['detector'])
               RETURNING id""",
            SOL,
            trigger - MINUTE,
            trigger,
            later,
        )
        assert (await get_mover(stored["id"], conn))["cycle_state"] == "rising"
        assert (await get_mover(stored["id"], conn))["squeeze_danger"] is False
        # kind='fall' must NOT trigger the /movers 逼空中·禁空 badge.
        await conn.execute(
            """INSERT INTO cycle_watch_squeeze
               (cycle_id, kind, symbol, on_at, funding_bps_on, funding_bps_last,
                updated_at)
               VALUES ($1, 'fall', $2, $3, -25.0, -30.0, $3)""",
            cycle_id,
            SOL,
            later,
        )
        assert (await get_mover(stored["id"], conn))["squeeze_danger"] is False
        await conn.execute(
            """INSERT INTO cycle_watch_squeeze
               (cycle_id, kind, symbol, on_at, funding_bps_on, funding_bps_last,
                updated_at)
               VALUES ($1, 'pump', $2, $3, -8.5, -9.2, $3)""",
            cycle_id,
            SOL,
            later,
        )
        assert (await get_mover(stored["id"], conn))["squeeze_danger"] is True
        await conn.execute(
            "UPDATE cycle_watch_squeeze SET off_at=$2 WHERE cycle_id=$1",
            cycle_id,
            later + MINUTE,
        )
        assert (await get_mover(stored["id"], conn))["squeeze_danger"] is False
        await conn.execute(
            "UPDATE library_cycles SET low_at=$2, low_price=100 WHERE id=$1",
            cycle_id,
            later + MINUTE,
        )
        assert (await list_movers(conn, days=30))[0]["cycle_state"] == "rising"
        await conn.execute(
            """UPDATE library_cycles SET evaluated_at=top_at + interval '4 hours'
               WHERE id=$1""",
            cycle_id,
        )
        assert (await list_movers(conn, days=30))[0]["cycle_state"] == "falling"
        await conn.execute(
            "UPDATE library_cycles SET status='complete', end_at=low_at WHERE id=$1",
            cycle_id,
        )
        detail = await get_mover(stored["id"], conn)
        assert (detail["cycle_id"], detail["cycle_state"]) == (cycle_id, "complete")
        summary = await mover_summary(conn, days=30)
        assert summary["count"] == 1
        try:
            await get_mover(stored["id"] + 1, conn)
        except HTTPException as error:
            assert error.status_code == 404
        else:
            raise AssertionError("expected 404")
        await library.delete_case(saved["id"], conn)
        assert (
            await conn.fetchval(
                "SELECT case_id FROM mover_events WHERE id=$1", stored["id"]
            )
            is None
        )
    finally:
        if not conn.is_closed():
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()

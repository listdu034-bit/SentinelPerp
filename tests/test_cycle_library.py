"""Directional detection, permanent snapshots, and read APIs on disposable CI data."""

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.library_cycles import router
from backend.features.hourly import HOUR
from backend.library import cycle_analysis, cycle_pump_refresh, cycles_backfill
from backend.library.cycle_analysis import run_pending
from backend.library.cycle_detector import DAY, detect
from backend.library.cycle_matches import features, nearest, percentile, prepare
from backend.library.cycle_profiles import profile, pump_window, segments
from backend.library.cycles import LOCK, MINUTE, feature_columns, run
from backend.library.cycles_backfill import backfill

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
START = datetime(2026, 11, 5, tzinfo=timezone.utc)
END = datetime(2026, 12, 14, 4, tzinfo=timezone.utc)
NOW = END + 16 * MINUTE
SYMBOL = "CYCLE1-USDT-SWAP"


def bar(hour, close, *, high=None, low=None):
    return {
        "hour": START + hour * HOUR,
        "close": close,
        "high": close if high is None else high,
        "low": close if low is None else low,
    }


def pump():
    return [*(bar(i, 100) for i in range(25)), bar(25, 130), bar(30, 150)]


@pytest.mark.parametrize(
    ("tail", "status", "top", "low", "end"),
    [
        ([(31, 100)], "complete", 30, 31, 31),
        ([(31, 125), (102, 128), (103, 129)], "complete", 30, 31, 31),
        ([(31, 125), (102, 124), (103, 129)], "open", 30, 102, None),
        ([(31, 125), (102, 160), (103, 130)], "open", 102, 103, None),
        ([(31, 126), (750, 135)], "abandoned", 30, 31, 750),
        ([(31, 126), (751, 100)], "abandoned", 30, 31, 750),
    ],
)
def test_cycle_end_rule(tail, status, top, low, end):
    [cycle] = detect(SYMBOL, pump() + [bar(i, close) for i, close in tail])
    assert cycle.status == status
    assert cycle.start_at == START + HOUR
    assert cycle.extreme_at == START + top * HOUR
    assert cycle.low_at == START + low * HOUR
    assert cycle.end_at == (START + end * HOUR if end is not None else None)


def test_down_launch_is_ignored():
    assert list(detect(SYMBOL, [*(bar(i, 100) for i in range(25)), bar(25, 65)])) == []


def test_resume_keeps_post_top_trough():
    prefix = [*pump(), bar(31, 125), bar(102, 128)]
    [open_cycle] = detect(SYMBOL, prefix)
    [complete] = detect(SYMBOL, [*prefix, bar(103, 128)], existing=[open_cycle])
    assert complete.status == "complete" and complete.end_at == prefix[-2]["hour"]


def test_detect_use_base_trigger_false_blocks_fight_recross_and_keeps_daily_pump():
    """FIGHT-like 1.29x->1.30x 30d-base recross during a fall is blocked when
    use_base_trigger=False while real 24h-low pumps still fire and keep base30.
    """
    baseline = [bar(i, 0.0220) for i in range(620)]
    falling = [
        bar(620, 0.0365),
        bar(621, 0.0330),
        bar(622, 0.0305),
        bar(623, 0.0298),
        bar(624, 0.0295, high=0.0327, low=0.0285),
        bar(625, 0.0286, low=0.0285),  # ~1.29x base30 -> prior_base=False
        bar(626, 0.0286, low=0.0285),  # ~1.29x base30
        bar(627, 0.0293, low=0.0288),  # ~1.32x base30 recross; 1.028x 24h low (<1.20x)
        bar(628, 0.0280, low=0.0278),
    ]
    fight_rows = baseline + falling
    window_start = START + 625 * HOUR

    # Default (OKX: use_base_trigger=True) still triggers on the base recross
    with_base = list(detect("FIGHT-USDT-SWAP", fight_rows, start=window_start))
    assert len(with_base) == 1
    assert with_base[0].trigger_at == START + 627 * HOUR
    assert with_base[0].base30 is not None

    # Binance (use_base_trigger=False) blocks the FIGHT recross fake cycle
    without_base = list(
        detect(
            "FIGHT-USDT-SWAP",
            fight_rows,
            start=window_start,
            use_base_trigger=False,
        )
    )
    assert without_base == []

    # A genuine 24h-low pump (+25% off 0.0278) still triggers and records base30
    real_pump = [bar(629, 0.0282), bar(630, 0.0350), bar(631, 0.0380)]
    detected = list(
        detect(
            "FIGHT-USDT-SWAP",
            fight_rows + real_pump,
            start=window_start,
            use_base_trigger=False,
        )
    )
    assert len(detected) == 1
    assert detected[0].trigger_at == START + 630 * HOUR
    assert detected[0].base30 is not None
    assert detected[0].base30 == pytest.approx(0.0222, rel=0.05)


async def test_cycles_run_passes_use_base_trigger_by_venue(monkeypatch):
    from backend.library import cycles as cycles_mod

    seen: list[tuple[str, bool]] = []

    def spy_detect(
        symbol,
        rows,
        *,
        start=None,
        existing=(),
        complete_from=None,
        use_base_trigger=True,
    ):
        seen.append((symbol, use_base_trigger))
        return iter(())

    monkeypatch.setattr(cycles_mod, "detect", spy_detect)
    monkeypatch.setattr(cycles_mod, "minute_columns", AsyncMock(return_value=[]))
    monkeypatch.setattr(cycles_mod, "append_snapshots", AsyncMock(return_value=0))
    monkeypatch.setattr(cycles_mod, "record_matches", AsyncMock())

    hour_row = {
        "symbol": "FIGHT-USDT-SWAP",
        "hour": START + 10 * HOUR,
        "close": 1.0,
        "high": 1.0,
        "low": 1.0,
    }

    async def fake_fetch(sql, *args):
        if "SELECT DISTINCT symbol FROM feature_hourly" in sql:
            return [{"symbol": "FIGHT-USDT-SWAP"}]
        if "FROM library_cycles" in sql:
            return []
        if "FROM feature_hourly" in sql:
            return [hour_row]
        return []

    fake_db = SimpleNamespace(fetch=fake_fetch)
    now = START + 20 * HOUR + 16 * MINUTE

    await run(fake_db, now, venue="binance")
    await run(fake_db, now, venue="okx")
    assert seen == [("FIGHT-USDT-SWAP", False), ("FIGHT-USDT-SWAP", True)]


def test_phase_bounds():
    cycle = {
        "start_at": START,
        "trigger_at": START + 2 * HOUR,
        "top_at": START + 5 * HOUR,
        "low_at": START + 9 * HOUR,
    }
    bounds = segments(cycle, START - 4 * DAY)
    assert bounds == {
        "pre": (START - 4 * DAY, START),
        "launch": (START, START + 2 * HOUR),
        "rise": (START + 2 * HOUR, START + 4 * HOUR),
        "top": (START + 4 * HOUR, START + 6 * HOUR),
        "fall": (START + 6 * HOUR, START + 9 * HOUR),
    }
    assert tuple(bounds) == ("pre", "launch", "rise", "top", "fall")
    assert pump_window(cycle) == (START, START + 6 * HOUR)


def test_open_profile_ends_at_evaluated_hour_even_without_a_post_top_low():
    start, top = START, START + 5 * HOUR
    cycle = {
        "status": "open",
        "start_at": start,
        "trigger_at": start + HOUR,
        "top_at": top,
        "low_at": None,
        "evaluated_at": top,
    }
    assert segments(cycle)["fall"] == (top, top)
    assert pump_window(cycle) == (start, top + HOUR)
    cycle.update(low_at=top + HOUR, evaluated_at=top + 9 * HOUR)
    assert segments(cycle)["fall"] == (top + HOUR, top + 9 * HOUR)
    assert pump_window(cycle) == (start, top + HOUR)


def test_pump_window_covers_zero_length_rise():
    cycle = {
        "start_at": START,
        "trigger_at": START + 2 * HOUR,
        "top_at": START + 2 * HOUR,
        "low_at": START + 3 * HOUR,
    }
    bounds = segments(cycle)
    assert tuple(bounds) == ("pre", "launch", "rise", "top", "fall")
    assert bounds["rise"] == (START + 2 * HOUR, START + 2 * HOUR)
    assert pump_window(cycle) == (START, START + 3 * HOUR)


def test_pump_window_when_start_equals_top():
    cycle = {
        "status": "open",
        "start_at": START,
        "trigger_at": START,
        "top_at": START,
        "low_at": None,
        "evaluated_at": START,
    }
    assert pump_window(cycle) == (START, START + HOUR)


async def test_cycle_pump_refresh_write_batch_locks():
    calls = []

    @asynccontextmanager
    async def transaction():
        calls.append("begin")
        yield
        calls.append("commit")

    async def execute(sql, *args):
        calls.append((sql, args))
        return "UPDATE 1"

    fake_db = SimpleNamespace(transaction=transaction, execute=execute)
    updated = await cycle_pump_refresh.write_batch(fake_db, [(7, '{"pump":{}}')])
    assert updated == 1
    assert calls[0] == "begin"
    assert calls[1] == ("SELECT pg_advisory_xact_lock($1)", (LOCK,))
    assert calls[2][1] == (7, '{"pump":{}}')
    assert calls[-1] == "commit"


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "cycle_library_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("market_features_1m", "feature_hourly"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING INDEXES)"
            )
        await conn.execute("CREATE INDEX ON market_features_1m (symbol, time DESC)")
        await conn.execute((SCRIPTS / "migrate_case_library.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_case_analysis.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_cycle_library.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_complete_cycles.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_cycle_matches.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_cycle_type_events.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_fall_labels.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_st_labels.sql").read_text())
        yield conn
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_cycle_minute_column_parity(db):
    source = await feature_columns(db, "market_features_1m")
    target = await feature_columns(db, "library_cycle_minutes")
    reference = await feature_columns(db, "library_reference_minutes")
    assert reference == source
    assert [column["attname"] for column in target] == [
        *(column["attname"] for column in source),
        "cycle_id",
    ]


async def test_stats_route_sets_readonly_timeout():
    calls = []

    @asynccontextmanager
    async def transaction(*, readonly):
        calls.append(readonly)
        yield

    async def execute(sql):
        calls.append(sql)

    async def fetchval(sql):
        assert "percentile_cont(0.5)" in sql
        return '{"total":0}'

    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: SimpleNamespace(
        transaction=transaction, execute=execute, fetchval=fetchval
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/library/cycles/stats")
    assert response.status_code == 200 and response.json() == {"total": 0}
    assert calls == [True, "SET LOCAL statement_timeout = '5s'"]


async def test_cycle_stats_and_type_filter(db):
    now = datetime.now(timezone.utc)
    squeeze = {
        "retail_start": 1.4,
        "retail_end": 0.9,
        "short_liq_usd": 20,
        "long_liq_usd": 10,
        "oi_change_pct": 25,
    }
    new_money = {
        "retail_start": 1,
        "retail_end": None,
        "short_liq_usd": 12,
        "long_liq_usd": 4,
        "oi_change_pct": 20,
    }
    other = {**squeeze, "short_liq_usd": 10, "oi_change_pct": 19}
    records = [
        ("C-LOW", "up", "complete", now, 0.4, 30, 12, 24, "round_trip", other),
        ("C-SQ", "up", "complete", now, 0.5, 40, 24, 48, "settled", squeeze),
        ("C-NEW", "up", "complete", now, 1, 50, 36, 72, "round_trip", new_money),
        ("C-NULL", "up", "complete", now, 1.2, 60, 48, 96, "settled", None),
        ("OPEN-OLD", "up", "open", now - 4 * DAY, None, None, None, None, None, None),
        ("OPEN-NEW", "up", "open", now - DAY, None, None, None, None, None, None),
        ("STALE", "up", "abandoned", now, None, None, None, None, "stale", None),
        ("DOWN", "down", "complete", now, 0.8, 80, 80, 80, "stale", squeeze),
    ]
    await db.executemany(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, end_at, end_reason, move_pct,
            fall_pct, hours_up, hours_down, profile, sources)
           VALUES ($1,$2,'multi',$3,$4::timestamptz - interval '1 day',100,
                   $4,$4,150,CASE WHEN $3='open' THEN NULL ELSE $4 END,
                   $9,$5,$6,$7,$8,$10::jsonb,ARRAY['detector'])""",
        [(*row[:-1], json.dumps({"pump": row[-1]})) for row in records],
    )
    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = "/api/library/cycles"
        data = (await client.get(url)).json()
        assert data["total"] == 4
        assert {row["symbol"]: row["type"] for row in data["cycles"]} == {
            "C-LOW": "other",
            "C-SQ": "squeeze",
            "C-NEW": "new_money",
            "C-NULL": "other",
        }
        assert (await client.get(url, params={"type": "no"})).status_code == 422
        filtered = (
            await client.get(
                url,
                params={
                    "type": "other",
                    "limit": 1,
                    "offset": 1,
                },
            )
        ).json()
        assert filtered["total"] == 2 and len(filtered["cycles"]) == 1
        assert filtered["cycles"][0]["symbol"] == "C-LOW"
        assert (
            await client.get(
                url,
                params={
                    "type": "other",
                    "symbol": "NEW",
                },
            )
        ).json()["total"] == 0
        response = await client.get(f"{url}/stats")
        assert response.status_code == 200
        stats = response.json()
        assert datetime.fromisoformat(stats.pop("as_of")) >= now
        assert stats == {
            "total": 4,
            "median_rise_pct": 75,
            "median_fall_pct": 45,
            "median_hours_up": 30,
            "median_hours_down": 60,
            "round_trip_pct": 50,
            "by_rise": [
                {
                    "bucket": "<50",
                    "count": 1,
                    "median_fall_pct": 30,
                    "median_hours_down": 24,
                },
                {
                    "bucket": "50–100",
                    "count": 1,
                    "median_fall_pct": 40,
                    "median_hours_down": 48,
                },
                {
                    "bucket": ">=100",
                    "count": 2,
                    "median_fall_pct": 55,
                    "median_hours_down": 84,
                },
            ],
            "by_type": [
                {
                    "type": kind,
                    "count": count,
                    "median_rise_pct": rise,
                    "median_fall_pct": fall,
                    "median_hours_down": hours,
                    "round_trip_pct": trip,
                }
                for kind, count, rise, fall, hours, trip in (
                    ("squeeze", 1, 50, 40, 48, 0),
                    ("new_money", 1, 100, 50, 72, 100),
                    ("other", 2, 80, 45, 60, 50),
                )
            ],
            "open": {"total": 2, "topped_over_72h": 1},
            "stale": 1,
        }


async def write_hours(db, symbol, rows):
    await db.executemany(
        """INSERT INTO feature_hourly
           (symbol, hour, close, high, low, long_liq_usd, short_liq_usd,
            minutes, final_minutes, trade_minutes, oi_minutes, funding_minutes,
            basis_minutes, obi_minutes)
           VALUES ($1,$2,$3,$4,$5,0,0,60,60,0,0,0,0,0)""",
        [(symbol, r["hour"], r["close"], r["high"], r["low"]) for r in rows],
    )


async def write_minute(db, stamp, *, final=True):
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol,time,price_close,is_final,quality,coverage,age_seconds,source_flags)
           VALUES ($1,$2,100,$3,1,1,0,0)""",
        SYMBOL,
        stamp,
        final,
    )


async def publish(db, now):
    async with db.transaction():
        return await run(db, now)


async def test_reconcile_dry_run_documents_and_analysis_queue(db, monkeypatch, capsys):
    await db.execute((SCRIPTS / "rollback_complete_cycles.sql").read_text())
    legacy_cycle_id = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, end_at, end_reason, sources)
           VALUES ($1,'up','multi','closed',$2,100,$3,$4,130,$5,'stale',
                   ARRAY['detector'])
           RETURNING id""",
        SYMBOL,
        START + HOUR,
        START + 25 * HOUR,
        START + 25 * HOUR,
        START + 29 * HOUR,
    )
    await db.execute((SCRIPTS / "migrate_complete_cycles.sql").read_text())
    assert await db.fetchval("SELECT end_reason FROM library_cycles") == "unverified"
    case_id = uuid4()
    await db.execute(
        """INSERT INTO library_cases
           (id,symbol,window_start,window_end,bottom_at,top_at,end_bottom_at,title)
           VALUES ($1,$2,$3::timestamptz,$4::timestamptz,
                   $3 + interval '1 hour',$4 - interval '2 hours',
                   $4 - interval '1 hour','旧版')""",
        case_id,
        SYMBOL,
        START,
        START + 32 * HOUR,
    )
    await db.execute(
        """INSERT INTO library_case_analyses
           (id, case_id, fingerprint, prompt_version, provider, model,
            status, input, result)
           VALUES ($1,$2,'fixture','case-v2','deepseek','fixture','completed',
                   '{}','{"summary":"旧版复盘"}')""",
        uuid4(),
        case_id,
    )
    await write_hours(db, SYMBOL, pump() + [bar(31, 100)])
    await write_hours(db, "OPEN-USDT-SWAP", pump())
    await write_hours(db, "OLD-USDT-SWAP", pump() + [bar(31, 126), bar(750, 135)])
    await write_hours(
        db, "DOWN-USDT-SWAP", [*(bar(i, 100) for i in range(25)), bar(25, 65)]
    )
    await write_minute(db, START - 2 * DAY)
    await db.execute(
        """UPDATE feature_hourly SET open=close, volume_usd=6000, trade_volume_usd=6000,
           delta_usd=2000, funding_avg=0.0001, funding_minutes=60, oi_usd=12000"""
    )
    dry = await backfill(db, NOW)
    assert dry["counts_by_status"] == {"open": 1, "complete": 1, "abandoned": 1}
    assert dry["analysis_estimate"]["maximum_new_jobs"] == 1
    assert await db.fetchval("SELECT count(*) FROM library_cycles") == 1
    assert await db.fetchval("SELECT end_reason FROM library_cycles") == "unverified"
    if path := os.getenv("CI_ARTIFACTS"):
        (Path(path) / "cycle-library-job-and-dry-run.json").write_text(
            json.dumps(dry, indent=2) + "\n"
        )
    applied = await backfill(db, NOW, apply=True)
    assert applied["counts_by_status"] == dry["counts_by_status"]
    assert (await backfill(db, NOW, apply=True))["minutes_copied"]["total_rows"] == 0
    assert await db.fetchval("SELECT count(*) FROM library_cycles") == 3
    assert await db.fetchval("SELECT count(*) FROM library_cycle_analyses") == 1

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    config = SimpleNamespace(provider="deepseek", model="fixture")
    settings = SimpleNamespace(ai_config=lambda: config, ai_timeout_seconds=1)

    labels = ("蓄势", "起爆", "拉升", "见顶", "下跌")
    overview = "CYCLE1 从 11 月 5 日到 6 日先涨 50%，再跌约 33%。"
    sections = [{"phase": label, "text": f"{label}阶段数据。"} for label in labels]

    async def wrong_phase_count(*args):
        return {"overview": overview, "phases": sections[:-1]}

    assert await run_pending(db, settings, wrong_phase_count)
    row = await db.fetchrow("SELECT status, attempts, text FROM library_cycle_analyses")
    assert dict(row) == {"status": "pending", "attempts": 1, "text": None}
    assert not await run_pending(db, settings, wrong_phase_count)
    await db.execute("UPDATE library_cycle_analyses SET next_at=now()")

    async def wrong_phase_order(*args):
        return {"overview": overview, "phases": sections[::-1]}

    assert await run_pending(db, settings, wrong_phase_order)
    assert await db.fetchval("SELECT attempts FROM library_cycle_analyses") == 2
    await db.execute("UPDATE library_cycle_analyses SET next_at=now()")

    async def fake(model, prompt, inputs, timeout, *, deepseek):
        assert model is config and timeout == 1 and deepseek
        system, human = prompt.format_messages(**inputs)
        assert "每段第一句先解释发生了什么" in system.content
        assert "最多4个" in system.content
        document = json.loads(human.content)
        header = document["header"]
        assert header["symbol"] == SYMBOL
        for key, hour, value in (("start", 1, 100), ("top", 30, 150), ("low", 31, 100)):
            assert header[f"{key}_at"] == (START + hour * HOUR).isoformat()
            assert header[f"{key}_price"] == value
        assert header["rise_pct"] == 50
        assert header["fall_pct"] == pytest.approx(100 / 3)
        assert (header["hours_up"], header["hours_down"]) == (29, 1)
        assert set(header["phase_ranges"]) == {"蓄势", "起爆", "拉升", "见顶", "下跌"}
        assert header["phase_ranges"]["起爆"] == {
            "start_at": header["start_at"],
            "end_at": (START + 25 * HOUR).isoformat(),
        }
        phases = document["phases"]
        assert set(phases) == set(labels)
        assert "pump" not in human.content
        assert phases["起爆"]["buy_sell_ratio"] == 2
        assert phases["起爆"]["funding_bps"] == 1
        return json.dumps(
            {"overview": overview, "phases": sections}, ensure_ascii=False
        )

    monkeypatch.setattr(cycle_analysis, "json_mode_text", fake)
    assert await run_pending(db, settings) == 1
    assert (
        await db.fetchval("SELECT prompt_version FROM library_cycle_analyses")
        == "cycle-v4"
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = "/api/library/cycles"
        data = (await client.get(url)).json()
        assert data["total"] == 1 and data["cycles"][0]["symbol"] == SYMBOL
        assert data["cycles"][0]["analysis_status"] == "completed"
        assert data["cycles"][0]["has_legacy"] is True
        assert (await client.get(f"{url}/by-case/{case_id}")).json() == {
            "id": legacy_cycle_id
        }
        assert (await client.get(url, params={"symbol": "OPEN"})).json()["total"] == 0
        cycle_id = data["cycles"][0]["id"]
        detail = (await client.get(f"{url}/{cycle_id}")).json()
        assert detail["type"] == "other"
        assert set(detail["segments"]) == {"pre", "launch", "rise", "top", "fall"}
        assert "pump" in detail["profile"]
        assert detail["profile"]["fall"]["long_liq_usd"] == 0
        assert cycle_id == legacy_cycle_id
        expected = "\n\n".join(
            [overview, *(f"{label}：{label}阶段数据。" for label in labels)]
        )
        assert detail["analysis_text"] == expected
        assert detail["legacy_analysis"]["summary"] == "旧版复盘"
        assert detail["hourly"][0]["hour"].startswith("2026-11-03")
        assert any(hour["open"] == 150 for hour in detail["hourly"])
        assert (await client.post(f"{url}/{cycle_id}/analysis")).status_code == 202
        open_id = await db.fetchval("SELECT id FROM library_cycles WHERE status='open'")
        assert (await client.get(f"{url}/{open_id}")).status_code == 404
        assert (await client.post(f"{url}/{open_id}/analysis")).status_code == 404

    connection = SimpleNamespace(
        transaction=db.transaction,
        execute=db.execute,
        fetchval=db.fetchval,
        close=AsyncMock(),
    )
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setenv("DATABASE_URL", "postgresql://fixture")

    async def requeue(count):
        await cycle_analysis.main(["--requeue-older"])
        connect.assert_awaited_with("postgresql://fixture")
        assert json.loads(capsys.readouterr().out) == {
            "prompt_version": "cycle-v4",
            "requeued_stories": count,
        }

    await db.execute(
        """UPDATE library_cycle_analyses
           SET prompt_version='cycle-v3', status='completed', attempts=3,
               next_at=now()+interval '1 day', error='旧错误'"""
    )
    await requeue(1)
    row = await db.fetchrow(
        """SELECT status, attempts, text, error, prompt_version, next_at <= now() AS due
           FROM library_cycle_analyses"""
    )
    assert dict(row) == {
        "status": "pending",
        "attempts": 0,
        "text": expected,
        "error": None,
        "prompt_version": "cycle-v3",
        "due": True,
    }
    await db.execute("UPDATE library_cycle_analyses SET attempts=1")
    await requeue(0)
    assert await db.fetchval("SELECT attempts FROM library_cycle_analyses") == 1

    for status, version in (
        ("completed", "cycle-v4"),
        ("completed", "cycle-v10"),
        ("failed", "cycle-v2"),
    ):
        await db.execute(
            "UPDATE library_cycle_analyses SET status=$1, prompt_version=$2",
            status,
            version,
        )
        await requeue(0)
        assert await db.fetchval("SELECT status FROM library_cycle_analyses") == status
    assert connection.close.await_count == 5


async def test_analysis_tick_drains_sequentially_until_time_budget(db):
    symbols = ("COIN-A", "COIN-B", "COIN-C", "COIN-D")
    for symbol in symbols:
        await write_hours(db, symbol, pump() + [bar(31, 100)])
    await backfill(db, NOW, apply=True)
    config = SimpleNamespace(provider="deepseek", model="fixture")
    settings = SimpleNamespace(ai_config=lambda: config, ai_timeout_seconds=1)
    elapsed = 0
    generated = []

    async def fake(model, payload, timeout):
        nonlocal elapsed
        generated.append(json.loads(payload)["header"]["symbol"])
        elapsed += 15
        return {
            "overview": "周期概述。",
            "phases": [
                {"phase": label, "text": "阶段正文。"}
                for label in ("蓄势", "起爆", "拉升", "见顶", "下跌")
            ],
        }

    assert await run_pending(db, settings, fake, clock=lambda: elapsed) == 3
    assert elapsed == 45 and generated == list(symbols[:3])
    assert (
        await db.fetchval(
            "SELECT count(*) FROM library_cycle_analyses WHERE status='pending'"
        )
        == 1
    )
    assert await run_pending(db, settings, fake, clock=lambda: elapsed) == 1
    assert generated == list(symbols)
    assert await run_pending(db, settings, fake, clock=lambda: elapsed) == 0


async def test_hourly_completion_enqueues_once(db):
    await write_hours(db, SYMBOL, pump())
    await publish(db, START + 31 * HOUR + 16 * MINUTE)
    assert await db.fetchval("SELECT status FROM library_cycles") == "open"
    await write_hours(db, SYMBOL, [bar(31, 100)])
    now = START + 32 * HOUR + 16 * MINUTE
    await publish(db, now)
    await publish(db, now)
    assert await db.fetchval("SELECT status FROM library_cycles") == "complete"
    assert await db.fetchval("SELECT count(*) FROM library_cycle_analyses") == 1


async def test_backfill_resumes_after_failed_batch(db, monkeypatch):
    for symbol in ("COIN-A", "COIN-B", "COIN-C"):
        await write_hours(db, symbol, pump() + [bar(31, 100)])
    apply_batch = cycles_backfill.apply_batch
    attempts = 0

    async def fail_second(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        result = await apply_batch(*args, **kwargs)
        if attempts == 2:
            raise RuntimeError("injected batch failure")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(cycles_backfill, "apply_batch", fail_second)
        with pytest.raises(RuntimeError, match="injected batch failure"):
            await backfill(db, NOW, apply=True, batch_size=1)
    [committed] = await db.fetch("SELECT id, symbol FROM library_cycles")
    assert committed["symbol"] == "COIN-A"
    assert await db.fetchval("SELECT count(*) FROM library_cycle_analyses") == 1
    resumed = await backfill(db, NOW, apply=True, batch_size=1)
    assert resumed["total"] == 3
    assert await db.fetchval("SELECT count(*) FROM library_cycle_analyses") == 3
    assert (
        await db.fetchval("SELECT id FROM library_cycles WHERE symbol='COIN-A'")
        == committed["id"]
    )


def test_percentile_ranks_use_midpoints_for_ties():
    assert percentile(20, [10, 20, 20, 30]) == 0.5
    assert percentile(15, [10, 20, 20, 30]) == 0.25
    assert percentile(9, [10, 20]) == 0
    assert percentile(45, [10, 20]) == 1
    assert percentile(None, [10]) is None
    assert percentile(10, []) is None


def test_features_reads_pump_instead_of_rise():
    cycle = {
        "rise_pct": 55,
        "hours_up": 3,
        "profile": {
            "rise": {
                "volume_x_pre": None,
                "oi_change_pct": 0,
                "retail_start": 1.0,
                "retail_end": 1.0,
                "short_liq_usd": 0,
                "long_liq_usd": 0,
            },
            "pump": {
                "volume_x_pre": 4.5,
                "oi_change_pct": 32.0,
                "retail_start": 1.2,
                "retail_end": 0.9,
                "short_liq_usd": 99,
                "long_liq_usd": 9,
            },
        },
    }
    vector = features(cycle)
    assert vector["rise_pct"] == 55
    assert vector["hours_up"] == 3
    assert vector["volume_x_pre"] == 4.5
    assert vector["oi_change_pct"] == 32.0
    assert vector["retail_change"] == pytest.approx(0.9 / 1.2 - 1)
    assert vector["liquidation_log_ratio"] == pytest.approx(2.302585092994046)


def test_nearest_filters_overlap_and_missing_features_and_breaks_ties_by_id():
    pump_metrics = {
        "volume_x_pre": 2,
        "oi_change_pct": 20,
        "retail_start": 1,
        "retail_end": 0.9,
        "short_liq_usd": 30,
        "long_liq_usd": 10,
    }
    cycle = {
        "symbol": SYMBOL,
        "start_at": START,
        "end_at": START + DAY,
        "evaluated_at": START + DAY,
        "rise_pct": 50,
        "hours_up": 4,
        "profile": {"pump": pump_metrics},
    }
    completed = [
        {**cycle, "id": 8, "symbol": "ANOTHER"},
        {**cycle, "id": 9},
        {**cycle, "id": 2, "start_at": START - 4 * DAY, "end_at": START - DAY},
        {
            **cycle,
            "id": 5,
            "symbol": "ANOTHER",
            "profile": {"pump": {"volume_x_pre": 2}},
        },
        {**cycle, "id": 4, "symbol": "THIRD", "rise_pct": 65},
        {**cycle, "id": 6, "symbol": "FOURTH", "rise_pct": 80},
    ]
    candidates, distributions = prepare(completed)
    matches = nearest(cycle, candidates, distributions)
    assert [match["id"] for match in matches] == [2, 8, 4]
    assert [match["distance"] for match in matches[:2]] == [0, 0]
    assert matches[2]["distance"] > 0
    assert nearest({**cycle, "profile": None}, candidates, distributions) == []


async def test_open_cycle_matching_job_at_ci_scale(db):
    current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = current_hour - 744 * HOUR
    now = current_hour + 16 * MINUTE
    await db.execute(
        """INSERT INTO feature_hourly
           (symbol,hour,close,high,low,volume_usd,oi_usd,account_ls_last,
            long_liq_usd,short_liq_usd,minutes,final_minutes,trade_minutes,
            oi_minutes,funding_minutes,basis_minutes,obi_minutes)
           SELECT 'OPEN-' || coin, $1::timestamptz + i * interval '1 hour',
                  price, price, price, 20000 + i, 100000 + 300*i, 1.4 - i/4000.0,
                  100, 200, 60,60,60,60,0,0,0
           FROM generate_series(1,80) coin CROSS JOIN generate_series(0,743) i
           CROSS JOIN LATERAL (
               SELECT CASE WHEN i < 720 THEN 100 WHEN i <= 742 THEN 125 + i - 720
                   ELSE 136 END AS price
           ) p""",
        start,
    )
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol,time,price_close,volume_usd,oi_usd,account_ls_ratio,short_liq_usd,
            long_liq_usd,is_final,quality,coverage,age_seconds,source_flags)
           SELECT 'OPEN-' || coin,
                  $1::timestamptz + interval '672 hours' + i * interval '2 minutes',
                  100 + i/100.0, 350+i, 100000+130*i, 1.2-i/10000.0, 20, 10,
                  TRUE,1,1,0,0
           FROM generate_series(1,80) coin CROSS JOIN generate_series(0,2159) i""",
        start,
    )
    await db.execute(
        """INSERT INTO library_cycles
           (symbol,direction,kind,status,start_at,start_price,trigger_at,extreme_at,
            extreme_price,low_at,end_at,end_reason,move_pct,fall_pct,hours_up,hours_down,
            profile,sources)
           SELECT 'CLOSED-' || i,'up','multi','complete',$1::timestamptz,100,
                  $1,$1 + interval '1 day',150,$1 + interval '2 days',
                  $1 + interval '2 days','settled',(.25+i/400.0),20+i/8.0,24+i/8.0,
                  20+i/4.0,jsonb_build_object('pump', jsonb_build_object(
                      'volume_x_pre',1+i/90.0,'oi_change_pct',i/4.0,
                      'retail_start',1.2,'retail_end',1.2-i/1000.0,
                      'short_liq_usd',40+i,'long_liq_usd',30)), ARRAY['detector']
           FROM generate_series(1,172) i""",
        start - 10 * DAY,
    )
    result = await publish(db, now)
    added = result["open_profile_seconds"] + result["match_seconds"]
    if path := os.getenv("CI_ARTIFACTS"):
        report = {
            **result,
            "added_seconds": added,
            "complete_reference_cycles": 172,
            "minute_rows": 80 * 2160,
        }
        (Path(path) / "cycle-library-match-job.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    assert result["open_profiles"] == 80
    assert added <= 15
    assert await db.fetchval("SELECT count(*) FROM library_cycle_matches") == 80
    assert await db.fetchval("SELECT count(*) FROM library_cycle_analyses") == 0
    stored = await db.fetchrow(
        """SELECT c.id,c.profile,m.hour,m.matches FROM library_cycles c
           JOIN library_cycle_matches m ON m.cycle_id=c.id WHERE c.symbol='OPEN-1'"""
    )
    assert json.loads(stored["profile"])["fall"]["hours"] >= 0
    assert len(json.loads(stored["matches"])) == 3
    assert stored["hour"] == start + 743 * HOUR
    assert (await publish(db, now))["open_profiles"] == 0
    assert await db.fetchval("SELECT count(*) FROM library_cycle_matches") == 80

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = "/api/library/cycles"
        response = await client.get(f"{url}/{stored['id']}/match")
        assert response.status_code == 200
        data = response.json()
        assert data["current"]["symbol"] == "OPEN-1"
        assert data["current"]["features"]["volume_x_pre"] is not None
        assert len(data["matches"]) == 3
        assert data["matches"][0]["symbol"].startswith("CLOSED-")
        assert data["similar_median_hours_down"] > 0
        assert data["bucket"]["open_topped_over_72h"] == 0
        await db.execute(
            """UPDATE library_cycles
               SET extreme_at=extreme_at-interval '4 days',
                   start_at=start_at-interval '4 days',
                   trigger_at=trigger_at-interval '4 days'
               WHERE symbol='OPEN-2'"""
        )
        updated = (await client.get(f"{url}/{stored['id']}/match")).json()
        assert updated["bucket"]["open_topped_over_72h"] == 1
        assert (await client.get(f"{url}/0/match")).status_code == 404
        assert (
            await client.get(f"{url}/{data['matches'][0]['id']}/match")
        ).status_code == 404


async def write_rich_hours(db, symbol, origin, rows):
    await db.executemany(
        """INSERT INTO feature_hourly
           (symbol, hour, close, high, low, volume_usd, oi_usd, account_ls_last,
            long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes,
            oi_minutes, funding_minutes, basis_minutes, obi_minutes)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,60,60,60,60,0,0,0)""",
        [(symbol, origin + offset * HOUR, *rest) for offset, *rest in rows],
    )


def _fast_pump_series():
    base = [(i, 100, 100, 100, 1000, 10000, 1.5, 0, 0) for i in range(24)]
    return [
        *base,
        (24, 100, 100, 95, 1000, 10000, 1.5, 0, 0),
        (25, 130, 150, 100, 5000, 14300, 0.9, 500, 5000),
        (26, 90, 120, 90, 2000, 11000, 2.0, 3000, 100),
    ]


def _short_rise_series():
    base = [(i, 100, 100, 100, 1000, 10000, 1.0, 0, 0) for i in range(24)]
    return [
        *base,
        (24, 100, 100, 95, 1000, 10000, 1.0, 0, 0),
        (25, 130, 130, 100, 4000, 15600, 1.2, 400, 200),
        (26, 140, 140, 125, 4000, 17500, 1.25, 300, 200),
        (27, 150, 160, 135, 6000, 22500, 1.35, 500, 300),
        (28, 130, 145, 125, 3000, 10400, 1.3, 800, 100),
        (29, 90, 120, 90, 2000, 9000, 1.1, 2000, 100),
    ]


def _long_squeeze_series():
    base = [(i, 100, 100, 100, 1000, 10000, 1.5, 0, 0) for i in range(24)]
    return [
        *base,
        (24, 100, 100, 95, 1000, 10000, 1.5, 0, 0),
        (25, 130, 130, 100, 4000, 11000, 1.4, 100, 2000),
        (26, 140, 140, 125, 4000, 11500, 1.2, 100, 2000),
        (27, 150, 150, 135, 4000, 11500, 1.1, 100, 2000),
        (28, 160, 160, 145, 4000, 11500, 1.0, 100, 2000),
        (29, 90, 120, 90, 2000, 10500, 1.05, 2000, 100),
    ]


async def test_pump_window_for_zero_and_short_rise_cycles(db, monkeypatch):
    current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    origin = current_hour - 5 * DAY
    await write_rich_hours(db, "FAST-SQ-USDT-SWAP", origin, _fast_pump_series())
    await write_rich_hours(db, "SHORT-NM-USDT-SWAP", origin, _short_rise_series())
    await backfill(db, current_hour + 16 * MINUTE, apply=True)

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        listed = (await client.get("/api/library/cycles")).json()
        by_symbol = {row["symbol"]: row for row in listed["cycles"]}
        assert by_symbol["FAST-SQ-USDT-SWAP"]["type"] == "squeeze"
        assert by_symbol["SHORT-NM-USDT-SWAP"]["type"] == "new_money"

        fast_id = by_symbol["FAST-SQ-USDT-SWAP"]["id"]
        fast = (await client.get(f"/api/library/cycles/{fast_id}")).json()
        assert set(fast["segments"]) == {"pre", "launch", "rise", "top", "fall"}
        assert fast["profile"]["rise"]["hours"] == 0
        assert fast["profile"]["rise"]["volume_x_pre"] is None
        assert fast["profile"]["pump"]["hours"] == 2
        assert fast["profile"]["pump"]["volume_x_pre"] == pytest.approx(3.0)
        assert fast["profile"]["pump"]["oi_change_pct"] == pytest.approx(10.0)
        assert fast["profile"]["pump"]["retail_start"] == pytest.approx(1.5)
        assert fast["profile"]["pump"]["retail_end"] == pytest.approx(0.9)
        assert fast["profile"]["pump"]["short_liq_usd"] == pytest.approx(5000.0)
        assert fast["profile"]["pump"]["long_liq_usd"] == pytest.approx(500.0)

        short_id = by_symbol["SHORT-NM-USDT-SWAP"]["id"]
        short = (await client.get(f"/api/library/cycles/{short_id}")).json()
        assert short["profile"]["rise"]["hours"] == 1
        assert short["profile"]["rise"]["oi_change_pct"] < 20
        assert short["profile"]["pump"]["hours"] == 4
        assert short["profile"]["pump"]["volume_x_pre"] == pytest.approx(3.75)
        assert short["profile"]["pump"]["oi_change_pct"] == pytest.approx(50.0)
        assert short["profile"]["pump"]["retail_start"] == pytest.approx(1.0)
        assert short["profile"]["pump"]["retail_end"] == pytest.approx(1.35)
        assert short["profile"]["pump"]["short_liq_usd"] == pytest.approx(700.0)
        assert short["profile"]["pump"]["long_liq_usd"] == pytest.approx(1200.0)

    labels = ("蓄势", "起爆", "拉升", "见顶", "下跌")
    prompts = []

    async def capture(model, prompt, inputs, timeout, *, deepseek):
        _, human = prompt.format_messages(**inputs)
        prompts.append(human.content)
        document = json.loads(human.content)
        assert set(document["phases"]) == set(labels)
        assert set(document["header"]["phase_ranges"]) == set(labels)
        assert "pump" not in human.content
        return json.dumps(
            {
                "overview": "周期概述。",
                "phases": [{"phase": label, "text": "阶段正文。"} for label in labels],
            },
            ensure_ascii=False,
        )

    config = SimpleNamespace(provider="deepseek", model="fixture")
    settings = SimpleNamespace(ai_config=lambda: config, ai_timeout_seconds=1)
    monkeypatch.setattr(cycle_analysis, "json_mode_text", capture)
    assert await run_pending(db, settings) == 2
    assert len(prompts) == 2


async def test_cycle_pump_refresh_dry_run_apply_and_resume(db, monkeypatch, capsys):
    current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    origin = current_hour - 5 * DAY
    open_origin = current_hour - 30 * HOUR
    abandoned_origin = current_hour - 800 * HOUR

    await write_rich_hours(db, "FAST-SQ-USDT-SWAP", origin, _fast_pump_series())
    await write_rich_hours(db, "SHORT-NM-USDT-SWAP", origin, _short_rise_series())
    await write_rich_hours(db, "LONG-SQ-USDT-SWAP", origin, _long_squeeze_series())
    open_base = [(i, 100, 100, 100, 1000, 10000, 1.0, 0, 0) for i in range(24)]
    await write_rich_hours(
        db,
        "OPEN-PUMP-USDT-SWAP",
        open_origin,
        [
            *open_base,
            (24, 100, 100, 95, 1000, 10000, 1.0, 0, 0),
            (25, 130, 150, 100, 5000, 18200, 1.2, 200, 100),
        ],
    )
    await write_rich_hours(
        db,
        "ABANDONED-USDT-SWAP",
        abandoned_origin,
        [
            *((i, 100, 100, 100, 1000, 10000, 1.0, 0, 0) for i in range(25)),
            (25, 130, 130, 130, 2000, 12000, 1.0, 0, 0),
            (30, 150, 150, 150, 2000, 12000, 1.0, 0, 0),
            (31, 126, 126, 126, 2000, 12000, 1.0, 0, 0),
            (750, 135, 135, 135, 2000, 12000, 1.0, 0, 0),
        ],
    )
    await backfill(db, current_hour + 16 * MINUTE, apply=True)

    # Simulate pre-change profiles without `pump` and a completed story.
    await db.execute(
        "UPDATE library_cycles SET profile = profile - 'pump' WHERE profile IS NOT NULL"
    )
    await db.execute(
        """UPDATE library_cycle_analyses
           SET status='completed', prompt_version='cycle-v4', text='已有复盘。'"""
    )
    cycles_sql = (
        "SELECT id, symbol, status, profile, updated_at FROM library_cycles ORDER BY id"
    )
    analyses_sql = "SELECT * FROM library_cycle_analyses ORDER BY cycle_id"
    before_cycles = await db.fetch(cycles_sql)
    before_analyses = await db.fetch(analyses_sql)

    dry = await cycle_pump_refresh.refresh(db, apply=False, batch_size=2)
    assert dry == {
        "mode": "dry-run",
        "scanned": 4,
        "missing_pump": 4,
        "skipped": 0,
        "updated": 0,
        "batches": 0,
        "type_transitions": {
            "other->new_money": 2,
            "other->squeeze": 1,
            "squeeze->squeeze": 1,
        },
        "type_transitions_by_status": {
            "complete": {
                "other->new_money": 1,
                "other->squeeze": 1,
                "squeeze->squeeze": 1,
            },
            "open": {"other->new_money": 1},
        },
    }
    assert await db.fetch(cycles_sql) == before_cycles
    assert await db.fetch(analyses_sql) == before_analyses

    real_write_batch = cycle_pump_refresh.write_batch
    calls = 0

    async def fail_second(conn, updates):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("injected refresh batch failure")
        return await real_write_batch(conn, updates)

    with monkeypatch.context() as patch:
        patch.setattr(cycle_pump_refresh, "write_batch", fail_second)
        with pytest.raises(RuntimeError, match="injected refresh batch failure"):
            await cycle_pump_refresh.refresh(db, apply=True, batch_size=1)
    pump_count = (
        "SELECT count(*) FROM library_cycles "
        "WHERE jsonb_typeof(profile->'pump') = 'object'"
    )
    assert await db.fetchval(pump_count) == 1

    resumed = await cycle_pump_refresh.refresh(db, apply=True, batch_size=2)
    assert resumed["mode"] == "apply"
    assert resumed["scanned"] == 4
    assert resumed["missing_pump"] == 3
    assert resumed["skipped"] == 1
    assert resumed["updated"] == 3
    assert resumed["batches"] == 2
    active_pump_count = (
        "SELECT count(*) FROM library_cycles "
        "WHERE status IN ('complete','open') "
        "AND jsonb_typeof(profile->'pump') = 'object'"
    )
    assert await db.fetchval(active_pump_count) == 4
    open_profile = json.loads(
        await db.fetchval(
            "SELECT profile FROM library_cycles WHERE symbol='OPEN-PUMP-USDT-SWAP'"
        )
    )
    assert open_profile["pump"]["hours"] == 2
    assert open_profile["pump"]["volume_x_pre"] == pytest.approx(3.0)
    assert open_profile["pump"]["oi_change_pct"] == pytest.approx(40.0)
    abandoned_profile = await db.fetchval(
        "SELECT profile FROM library_cycles WHERE status='abandoned'"
    )
    assert abandoned_profile is None
    assert await db.fetch(analyses_sql) == before_analyses

    second = await cycle_pump_refresh.refresh(db, apply=True, batch_size=2)
    assert second == {
        "mode": "apply",
        "scanned": 4,
        "missing_pump": 0,
        "skipped": 4,
        "updated": 0,
        "batches": 0,
        "type_transitions": {},
        "type_transitions_by_status": {},
    }

    connection = SimpleNamespace(
        fetch=db.fetch,
        fetchrow=db.fetchrow,
        fetchval=db.fetchval,
        execute=db.execute,
        transaction=db.transaction,
        close=AsyncMock(),
    )
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setenv("DATABASE_URL", "postgresql://fixture")

    await cycle_pump_refresh.main(["--batch", "10"])
    connect.assert_awaited_with(
        "postgresql://fixture",
        server_settings={
            "statement_timeout": "60s",
            "default_transaction_read_only": "on",
        },
    )
    assert json.loads(capsys.readouterr().out)["mode"] == "dry-run"

    await cycle_pump_refresh.main(["--apply", "--batch", "10"])
    connect.assert_awaited_with(
        "postgresql://fixture", server_settings={"statement_timeout": "60s"}
    )
    assert json.loads(capsys.readouterr().out)["mode"] == "apply"
    assert connection.close.await_count == 2


async def test_pump_start_equals_top_and_mixed_minute_hourly_oi(db):
    current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    origin = current_hour - 2 * DAY

    # Part 1: start_at == top_at open cycle with minutes in [T, T+1h) and at T+1h.
    await write_rich_hours(
        db,
        "SPIKE-USDT-SWAP",
        origin,
        [(i, 100, 100, 100, 1000, 10000, 1.4, 0, 0) for i in range(3)],
    )
    t0 = origin + 3 * HOUR
    spike = await db.fetchrow(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at, sources)
           VALUES ($1,'up','fast','open',$2,100,$2,$2,150,$2,ARRAY['detector'])
           RETURNING *""",
        "SPIKE-USDT-SWAP",
        t0,
    )
    await db.executemany(
        """INSERT INTO library_cycle_minutes
           (cycle_id, symbol, time, price_close, volume_usd, oi, oi_usd,
            account_ls_ratio, long_liq_usd, short_liq_usd,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,TRUE,1,1,0,0)""",
        [
            (spike["id"], "SPIKE-USDT-SWAP", t0, 100, 100, 1, 10000, 1.4, 0, 0),
            (
                spike["id"],
                "SPIKE-USDT-SWAP",
                t0 + 59 * MINUTE,
                150,
                500,
                1.4,
                21000,
                0.8,
                100,
                5000,
            ),
            (
                spike["id"],
                "SPIKE-USDT-SWAP",
                t0 + HOUR,
                90,
                9000,
                0.5,
                4500,
                2.0,
                99999,
                0,
            ),
        ],
    )
    spike_profile = await profile(db, spike)
    assert spike_profile["pump"]["hours"] == 1
    assert spike_profile["pump"]["price_change_pct"] == pytest.approx(50.0)
    assert spike_profile["pump"]["oi_change_pct"] == pytest.approx(40.0)
    assert spike_profile["pump"]["retail_start"] == pytest.approx(1.4)
    assert spike_profile["pump"]["retail_end"] == pytest.approx(0.8)
    assert spike_profile["pump"]["short_liq_usd"] == pytest.approx(5000.0)
    assert spike_profile["pump"]["long_liq_usd"] == pytest.approx(100.0)

    # Part 2: mixed hourly and minute rows with contract_size != 1.
    await write_rich_hours(
        db,
        "MIXED-OI-USDT-SWAP",
        origin,
        [
            (0, 100, 100, 100, 1000, 100000, 1.0, 0, 0),
            (1, 100, 100, 100, 1000, 100000, 1.0, 0, 0),
            (2, 100, 100, 95, 1000, 100000, 1.0, 0, 0),
            (3, 120, 120, 100, 3000, 132000, 1.1, 0, 0),
            (5, 100, 110, 95, 2000, 90000, 1.2, 0, 0),
        ],
    )
    mixed = await db.fetchrow(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, end_at, end_reason, sources)
           VALUES ($1,'up','fast','complete',$2,95,$3,$4,150,$5,$5,
                   'round_trip',ARRAY['detector'])
           RETURNING *""",
        "MIXED-OI-USDT-SWAP",
        origin + 2 * HOUR,
        origin + 3 * HOUR,
        origin + 4 * HOUR,
        origin + 5 * HOUR,
    )
    await db.execute(
        """INSERT INTO library_cycle_minutes
           (cycle_id, symbol, time, price_close, volume_usd, oi, oi_usd,
            account_ls_ratio, long_liq_usd, short_liq_usd,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ($1,$2,$3,150,4000,12,180000,1.15,100,300,TRUE,1,1,0,0)""",
        mixed["id"],
        "MIXED-OI-USDT-SWAP",
        origin + 4 * HOUR + 30 * MINUTE,
    )
    mixed_profile = await profile(db, mixed)
    assert mixed_profile["pump"]["hours"] == 3
    assert mixed_profile["pump"]["oi_change_pct"] == pytest.approx(20.0)
    assert mixed_profile["launch"]["oi_change_pct"] == pytest.approx(10.0)
    assert mixed_profile["top"]["oi_change_pct"] == pytest.approx(
        (900 / 1100 - 1) * 100
    )

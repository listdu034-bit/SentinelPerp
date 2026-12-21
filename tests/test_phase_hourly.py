"""Verify the hourly phase rules, persistence, HTTP views and hosted run time."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import Random
from time import perf_counter
from uuid import uuid4

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.routes import opportunity_model
from backend.features.hourly import HOUR
from backend.opportunities import phase_hourly as job
from backend.opportunities import phase_read
from tests.test_desk import MemoryCache
from tests.test_phase import series

SCRIPTS = Path(__file__).parents[1] / "scripts"
NOW = datetime(2026, 12, 13, 3, 14, 10, tzinfo=timezone.utc)
END = NOW.replace(minute=0, second=0)
START = END - job.RETAIN_HOURS * HOUR
SYMBOL = "HOURLY-USDT-SWAP"


@pytest.fixture
async def db():
    if not (dsn := os.getenv("TEST_DATABASE_URL")):
        pytest.skip("Disposable Postgres required")
    db = await asyncpg.connect(dsn)
    schema = "phase_hourly_" + uuid4().hex
    try:
        await db.execute(f'CREATE SCHEMA "{schema}"')
        await db.execute(f'SET search_path TO "{schema}"')
        for migration in (
            "feature_hourly",
            "no_daily",
            "phase",
            "phase_cycles",
            "phase_live",
            "phase_hours",
            "phase_hours",
        ):
            await db.execute((SCRIPTS / f"migrate_{migration}.sql").read_text())
        await db.execute(
            "CREATE TABLE market_features_1m "
            "(time timestamptz, symbol text, price_close double precision, "
            "is_final bool)"
        )
        await db.execute(
            "CREATE TABLE candles (time timestamptz, symbol text, exchange text)"
        )
        yield db
    finally:
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


def hourly_series(closes, *, funding=None, missing=(), **kwargs):
    funding = funding or {}
    rows = (
        {
            "hour": START + offset * HOUR,
            "close": close,
            "volume_usd": 26 if offset >= 65 else 1,
            "oi_usd": 100 + 10 * offset,
            "account_ls_last": 1.9 if offset < 65 else 0.6,
            "top_position_ls_last": 0.7 if offset < 65 else 1.4,
            "funding_last": funding.get(offset, (None, None))[0],
            "funding_avg": funding.get(offset, (None, None))[1],
        }
        for offset, close in enumerate(closes)
        if offset not in missing
    )
    return list(job.evaluate(rows, start=START, **kwargs))


@pytest.mark.parametrize(
    "tail",
    [
        [1.3, 2, 1.7, 1.4, 1.1],
        [2, 1.2, 2.1],
        [2] * 31,
        [1.3, 1.1, 2],
    ],
)
def test_hourly_transition_parity(tail):
    closes = [1] * 65 + tail
    hours = hourly_series(closes, base_hours=30, min_closes=30)
    days = series(closes)
    assert [row.phase for row in hours[60:]] == [row.phase for row in days[60:]]
    for hour, day in zip(hours[65:], days[65:], strict=True):
        for field in (
            "base_next",
            "above",
            "day_in_cycle",
            "days_since_peak",
            "drawdown",
            "vol_x",
            "oi_vs_launch",
            "oi_vs_peak",
            "ls_pre",
            "tp_pre",
        ):
            assert getattr(hour, field) == pytest.approx(getattr(day, field))


def test_hourly_edges_and_gap_with_real_windows():
    rows = hourly_series([1] * 720 + [1.3, 2, 1.7, 1.4, 1.1, None, 2])
    assert rows[599].status == "insufficient"
    assert rows[599].base_next == 1
    assert rows[600].phase == "range"
    assert rows[719].base_next == 1
    assert [row.phase for row in rows[720:]] == [
        "launch",
        "rally",
        "pullback",
        "decline",
        "range",
        None,
        "launch",
    ]
    assert rows[725].above is False
    assert rows[725].base_next is not None
    assert rows[721].peak_bar == START + 721 * HOUR
    timed = hourly_series([1] * 720 + [2] * 721)
    assert timed[-2].phase == "rally"
    assert timed[-1].phase == "range"
    decimal = hourly_series([0.1] * 720 + [1.3 * 0.1])
    assert decimal[-1].phase == "launch"


def test_first_ready_hour_above_threshold_is_not_a_launch():
    closes = [1.0] * 600 + [1.4, None, 1.5, 1.1, 1.5]
    rows = hourly_series(closes, missing={601})
    assert rows[599].phase is None and rows[599].above is None
    assert [(row.phase, row.above) for row in rows[600:]] == [
        ("range", True),
        ("range", True),
        ("range", False),
        ("launch", True),
    ]
    [cycle] = job.hourly_cycles(SYMBOL, rows)
    assert dict(zip(job.CYCLE_COLUMNS, cycle, strict=True))["launch_bar"] == (
        START + 604 * HOUR
    )


def test_60_day_series_with_outage_still_launches_and_closes():
    closes = [1.0] * 1440
    closes[750:753] = [1.3, 2, None]
    closes[753:760] = [1.7] * 7
    closes[760:763] = [None, None, 1.1]
    missing = set(range(180, 225))
    missing.update(Random(42).sample(range(300, 700), 24))
    missing.update((726, 728, 730, 732, 734, 749, 754, 761))
    rows = {
        int((row.bar_open - START) / HOUR): row
        for row in hourly_series(closes, missing=missing)
    }
    assert rows[600].phase is None
    assert rows[748].phase == "range"
    assert rows[748].base_next == 1
    assert rows[750].phase == "launch"
    assert rows[750].vol_x == 1  # Exactly 18 available volume samples.
    assert rows[752].phase is None and rows[752].above is True
    assert rows[752].launch_bar == rows[750].bar_open
    assert rows[755].phase == "pullback"
    assert rows[755].day_in_cycle == 6
    [cycle] = job.hourly_cycles(SYMBOL, rows.values())
    cycle = dict(zip(job.CYCLE_COLUMNS, cycle, strict=True))
    assert cycle["launch_bar"] == rows[750].bar_open
    assert cycle["peak_bar"] == rows[751].bar_open
    assert cycle["end_bar"] == rows[762].bar_open
    assert cycle["end_reason"] == "base"

    rows = hourly_series(closes[:751], missing=missing | {748})
    assert rows[-1].phase == "launch" and rows[-1].vol_x is None


def test_price_window_expires_during_outage_while_active_cycle_survives():
    closes = [1] * 601 + [2, None] + [1.8] * 124
    missing = set(range(603, 727))
    [last_before_gap, missing_close] = hourly_series(closes, missing=missing)[-2:]
    assert last_before_gap.phase == "launch"
    assert missing_close.phase is None
    assert missing_close.launch_bar == last_before_gap.bar_open

    closes.append(1.7)
    rows = hourly_series(closes, missing=missing)
    after_gap = rows[-1]
    assert after_gap.status == "insufficient"
    assert after_gap.base_next is None
    assert after_gap.launch_bar == last_before_gap.bar_open
    assert after_gap.peak_bar == last_before_gap.bar_open
    assert len(list(job.hourly_cycles(SYMBOL, rows))) == 1


def test_funding_uses_hourly_rate_and_time_bounded_mean():
    funding = dict.fromkeys(range(167), (0.0003, -0.0002))
    funding[167] = (-0.00005, None)
    funding[168] = (None, 0.0)
    closes = [1] * 337
    closes[167] = None
    rows = hourly_series(closes, funding=funding)
    assert rows[166].fund_1d == 0.0003
    assert rows[166].fund_14d is None
    assert rows[167].fund_1d == -0.00005
    assert rows[167].fund_14d is None
    assert rows[168].fund_1d is None
    assert rows[168].fund_14d == pytest.approx(167 * -0.0002 / 168)
    assert rows[335].fund_14d == pytest.approx(rows[168].fund_14d)
    assert rows[336].fund_14d is None


def test_prune_deleted_hours_sql_bounds_feature_hourly():
    assert "AND f.hour >= $1 AND f.hour < $2" in job.PRUNE_DELETED_HOURS_SQL


async def fill(db, symbols, *, start=START, hours=1440, outage=(0, 0), scattered=False):
    await db.execute(
        """
        INSERT INTO feature_hourly
          (hour, symbol, close, volume_usd, oi_usd, account_ls_last,
           funding_last, funding_avg,
           top_position_ls_last, long_liq_usd, short_liq_usd, minutes,
           final_minutes, trade_minutes, oi_minutes, funding_minutes,
           basis_minutes, obi_minutes)
        SELECT $1::timestamptz + i * interval '1 hour', symbol,
               CASE WHEN i >= $3 - 2 THEN 2.0 WHEN i >= $3 - 11 THEN 1.5 ELSE 1 END,
               CASE WHEN i >= $3 - 11 THEN 30 ELSE 10 END,
               100 + i, .6,
               CASE WHEN i >= $3 - 2 THEN .0003 WHEN i % 4 <> 0 THEN .0001 END,
               CASE WHEN i % 4 <> 0 THEN .0002 END,
               1.4, 0, 0, 60, 60, 0, 0, CASE WHEN i % 4 <> 0 THEN 60 ELSE 0 END,
               0, 0
        FROM generate_series(0, $3::integer - 1) i
        CROSS JOIN unnest($2::text[]) WITH ORDINALITY AS symbols(symbol, position)
        WHERE (i < $4 OR i >= $5)
          AND (NOT $6::boolean OR i >= $3 - 48 OR (i * 37 + position * 17) % 113 <> 0)
        """,
        start,
        symbols,
        hours,
        *outage,
        scattered,
    )
    await db.execute("ANALYZE feature_hourly")


async def publish(db, *, full=False, now=NOW):
    async with db.transaction():
        return await job.run(db, now, full=full)


async def test_hourly_writer_live_history_and_cycles_http(db, monkeypatch):
    await fill(db, [SYMBOL])
    await db.execute(
        "INSERT INTO phase_days (bar_open, symbol, status, phase, fetched_at) "
        "VALUES ($1, $2, 'ready', 'decline', $1)",
        START,
        SYMBOL,
    )
    summary = await publish(db, full=True)
    assert (summary["symbols"], summary["rows_written"], summary["cycles"]) == (
        1,
        1440,
        1,
    )
    assert await db.fetchval("SELECT count(*) FROM phase_hours") == 1440
    assert await db.fetchval("SELECT count(*) FROM phase_days") == 1

    class FixedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(phase_read, "datetime", FixedTime)
    await db.execute(
        "INSERT INTO market_features_1m VALUES ($1, $2, 1.05, false)",
        NOW.replace(second=0) - timedelta(minutes=1),
        SYMBOL,
    )
    await db.execute("INSERT INTO candles VALUES (now(), 'YOUNG-USDT-SWAP', 'OKX')")
    app = FastAPI()
    app.include_router(
        opportunity_model.router,
        prefix="/api",
        dependencies=[Depends(current_user)],
    )
    cache = MemoryCache()
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_redis] = lambda: cache
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        root = "/api/opportunity-model"
        path = f"{root}/phases/{SYMBOL}"
        assert (await c.get(path)).status_code == 401
        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        phases = (await phase_read.read_phases(db)).model_dump(mode="json")
        assert phases["run"]["status"] == "ok"
        assert phases["counts"]["ended"] == 1
        assert phases["confirmed_counts"]["rally"] == 1
        [latest] = phases["rows"]
        assert latest["bar_open"] == "2026-12-13T02:00:00Z"
        assert (latest["hour_in_cycle"], latest["hours_since_peak"]) == (11, 1)
        assert latest["live"]["price"] == 1.05
        assert latest["live"]["phase"] == "ended"
        assert latest["base_next"] is not None
        assert latest["fund_1d"] == 0.0003
        assert latest["fund_14d"] == pytest.approx(0.0002)

        history = (await c.get(path)).json()["rows"]
        assert len(history) == 60
        assert history[0] == latest
        assert history[1]["bar_open"] == "2026-12-12T15:00:00Z"
        assert history[1]["phase"] == "range"
        assert history[1]["live"] is None
        assert len((await c.get(path, params={"days": 30})).json()["rows"]) == 30
        assert (await c.get(path, params={"days": 61})).status_code == 422
        assert (await c.get(f"{root}/phases/YOUNG-USDT-SWAP")).json()["rows"] == []
        assert (await c.get(f"{root}/phases/UNKNOWN-USDT-SWAP")).status_code == 404

        cycles = (await phase_read.read_cycles(db, "open", None, 1000)).model_dump(
            mode="json"
        )
        [cycle] = cycles["rows"]
        assert cycle["launch_bar"] == "2026-12-12T16:00:00Z"
        assert cycle["peak_bar"] == "2026-12-13T01:00:00Z"
        assert cycle["hours_to_peak"] == 9
        assert cycle["l_vol_x"] == 3
        assert cycle["l_fund_1d"] == 0.0001
        assert cycle["p_fund_1d"] == 0.0003
        assert cycle["live"] == latest["live"]
        assert cycles["summary"]["median_days_to_peak"] == 9 / 24
        assert (await phase_read.read_cycles(db, "closed", None, 1000)).rows == []

        await db.execute(
            """UPDATE feature_hourly SET close=1.1 WHERE hour=$1 AND symbol=$2""",
            END - HOUR,
            SYMBOL,
        )
        await db.execute("DELETE FROM market_features_1m")
        old = END - 49 * HOUR
        next_now = NOW + timedelta(minutes=1)
        summary = await publish(db, now=next_now)
        assert summary["rows_written"] == 48
        written = await db.fetch(
            "SELECT hour, fetched_at FROM phase_hours WHERE hour >= $1 ORDER BY hour",
            old,
        )
        assert written[0]["fetched_at"] == NOW
        assert all(row["fetched_at"] == next_now for row in written[1:])
        cache.values.clear()
        phases = (await phase_read.read_phases(db)).model_dump(mode="json")
        assert phases["rows"][0]["phase"] == "range"
        assert phases["rows"][0]["live"]["phase"] == "unknown"
        [closed] = (await phase_read.read_cycles(db, None, None, 1000)).model_dump(
            mode="json"
        )["rows"]
        assert closed["end_bar"] == "2026-12-13T02:00:00Z"
        assert closed["end_reason"] == "base"

    await publish(db, now=NOW + HOUR)
    assert await db.fetchval("SELECT min(hour) FROM phase_hours") == START + HOUR


async def test_hourly_phase_runtime_289_by_60_days(db):
    symbols = [f"PERF{i}-USDT-SWAP" for i in range(289)]
    await fill(db, symbols, outage=(180, 225), scattered=True)
    input_rows = await db.fetchval("SELECT count(*) FROM feature_hourly")
    assert input_rows < 289 * (60 * 24 - 45)
    began = perf_counter()
    result = await publish(db)
    elapsed = perf_counter() - began
    report = {
        "input_symbols": 289,
        "input_hours": 60 * 24,
        "input_rows": input_rows,
        "outage_hours": 45,
        "wall_seconds_including_commit": elapsed,
        **result,
    }
    if artifacts := os.getenv("CI_ARTIFACTS"):
        (Path(artifacts) / "phase-hourly-benchmark.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    assert result["symbols"] == 289
    assert result["rows_written"] == 289 * 48
    assert result["cycles"] == 289
    assert elapsed < 30, report


async def test_production_shaped_full_fill_with_outage(db):
    start = datetime(2026, 11, 5, 6, tzinfo=timezone.utc)
    gap_start = datetime(2026, 11, 12, 9, tzinfo=timezone.utc)
    gap_end = datetime(2026, 11, 14, 4, tzinfo=timezone.utc)
    end = datetime(2026, 12, 14, 23, tzinfo=timezone.utc)
    symbols = [f"PROD{i}-USDT-SWAP" for i in range(291)]
    await fill(
        db,
        symbols,
        start=start,
        hours=(end - start) // HOUR,
        outage=((gap_start - start) // HOUR, (gap_end - start) // HOUR),
        scattered=True,
    )
    result = await publish(db, full=True, now=end)
    counts = dict(
        await db.fetch(
            "SELECT coalesce(phase, 'insufficient'), count(*) "
            "FROM phase_hours GROUP BY 1"
        )
    )
    latest_ready = await db.fetchval(
        "SELECT count(*) FROM phase_hours WHERE hour=$1 AND status='ready'", end - HOUR
    )
    report = {
        "start_utc": start.isoformat(),
        "end_utc_exclusive": end.isoformat(),
        "outage_start_utc": gap_start.isoformat(),
        "outage_end_utc_exclusive": gap_end.isoformat(),
        "phase_counts": counts,
        "ready_rows": result["rows_written"] - counts["insufficient"],
        "latest_ready_symbols": latest_ready,
        **result,
    }
    if artifacts := os.getenv("CI_ARTIFACTS"):
        (Path(artifacts) / "phase-hourly-production-shape.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    assert result["rows_written"] == sum(counts.values())
    assert latest_ready == result["cycles"] == counts["launch"] == 291
    assert (
        await db.fetchval("SELECT min(launch_bar) FROM phase_cycles") == end - 11 * HOUR
    )

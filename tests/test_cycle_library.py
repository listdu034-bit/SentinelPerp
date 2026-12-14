"""Directional detection, permanent snapshots, and read APIs on disposable CI data."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.library_cycles import router
from backend.features.hourly import HOUR
from backend.library import cycles_backfill
from backend.library.cases import MINUTE, feature_columns
from backend.library.cycle_detector import DAY, detect
from backend.library.cycle_profiles import BTC, ETH, METRICS, segments
from backend.library.cycles import finish_snapshot, run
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


@pytest.mark.parametrize(
    ("direction", "jump", "retrace"),
    [("up", 121, 102), ("down", 79, 98)],
)
def test_daily_crossing_extends_with_gaps_then_retraces(direction, jump, retrace):
    sign = 1 if direction == "up" else -1
    rows = [bar(i, 100) for i in range(28) if i not in (6, 17, 26)]
    rows += [bar(28, jump), bar(45, jump), bar(55, jump + sign * 10), bar(57, retrace)]
    cycle = next(c for c in detect(SYMBOL, rows) if c.direction == direction)
    assert (cycle.start_at, cycle.trigger_at) == (bar(4, 0)["hour"], bar(28, 0)["hour"])
    assert cycle.base30 is None
    assert cycle.extreme_price == jump + sign * 10
    assert cycle.end_reason == "retrace"
    assert cycle.end_at == bar(57, 0)["hour"]
    assert cycle.kind == "multi"


@pytest.mark.parametrize(("direction", "trigger"), [("up", 130), ("down", 70)])
def test_base_crosses_previous_ready_hour_with_no_daily_cross(direction, trigger):
    sign = 1 if direction == "up" else -1
    preceding = 120 if direction == "up" else 80
    # The daily condition becomes true only when the previous close is already
    # across its daily threshold. At the test hour, only the base can trigger.
    rows = [bar(i, 100) for i in range(720) if not (250 <= i < 295) and i != 699]
    rows[-2] = bar(718, 100, high=145, low=90)
    rows[-1] = bar(719, preceding)
    # Offset the changed previous close so the exact boundary remains 130/70.
    rows[1] = bar(1, 100 - (preceding - 100))
    rows += [bar(720, trigger), bar(720 + 168 + 4, trigger)]
    [cycle] = [
        c
        for c in detect(SYMBOL, rows, start=rows[-2]["hour"])
        if c.direction == direction
    ]
    assert cycle.trigger_at == rows[-2]["hour"]
    assert cycle.base30 == 100
    assert cycle.extreme_price == (145 if sign == 1 else trigger)
    assert cycle.end_reason == "stale"
    assert cycle.kind == "fast"


@pytest.mark.parametrize(("direction", "trigger"), [("up", 125), ("down", 75)])
def test_already_across_daily_threshold_without_new_crossing(direction, trigger):
    rows = [bar(i, 100) for i in range(25)] + [bar(25, trigger), bar(27, trigger)]
    assert list(detect(SYMBOL, rows, start=rows[-1]["hour"])) == []


@pytest.mark.parametrize(("direction", "leg"), [("up", "rise2"), ("down", "drop2")])
def test_short_leg_has_empty_second_segment(direction, leg):
    cycle = {
        "direction": direction,
        "start_at": START,
        "extreme_at": START + 2 * HOUR,
        "end_at": START + 5 * HOUR,
    }
    windows = segments(cycle, START + DAY)
    assert windows[leg] == (START + HOUR, START + HOUR)
    assert windows["pre"] == (START - DAY, START)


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
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_cycle_library.sql").read_text())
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


async def test_cycle_link_append_and_http(db):
    rows = [bar(i, 100) for i in range(32)]
    rows += [bar(32, 130), bar(33, 150), bar(34, 102), bar(35, 92)]
    await write_hours(db, SYMBOL, rows)
    now = rows[3]["hour"] + 33 * HOUR + 16 * MINUTE
    await write_minute(db, rows[4]["hour"])
    await write_minute(db, now - 5 * MINUTE, final=True)
    await write_minute(db, now - 4 * MINUTE, final=False)
    await publish(db, now)
    up, down = await db.fetch("SELECT * FROM library_cycles ORDER BY id")
    assert up["direction"] == "up" and up["end_reason"] == "retrace"
    assert down["direction"] == "down" and down["status"] == "open"
    assert up["linked_cycle_id"] == down["id"] and down["linked_cycle_id"] == up["id"]
    assert (
        await db.fetchval("SELECT max(time) FROM library_cycle_minutes")
        < now - 5 * MINUTE
    )

    await publish(db, now + HOUR)
    assert (
        await db.fetchval(
            "SELECT max(time) FROM library_cycle_minutes WHERE cycle_id=$1", down["id"]
        )
        == now - 5 * MINUTE
    )
    assert await db.fetchval("SELECT count(*) FROM library_cycles") == 2

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    url = "/api/library/cycles"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(url, params={"direction": "up", "status": "closed"})
        assert response.status_code == 200
        assert response.headers["cache-control"] == "private, max-age=60"
        [listed] = response.json()["cycles"]
        assert listed["id"] == up["id"]
        assert (await client.get(url, params={"offset": 2})).json()["cycles"] == []
        assert (await client.get(url, params={"kind": "invalid"})).status_code == 422
        response = await client.get(f"{url}/{up['id']}")
        assert response.status_code == 200
        detail = response.json()
        assert detail["profile"]["pre"]["long_liq_per_minute"] == 0
        assert detail["hourly"][-1]["close"] == 102
        response = await client.get(f"{url}/summary", params={"direction": "up"})
        assert response.status_code == 200
        report = response.json()
        assert report["segments"]["pre"]["medians"]["long_liq_per_minute"] == 0
        assert report["segments"]["pre"]["medians"]["minutes"] == 1
        case_id = uuid4()
        await db.execute(
            "INSERT INTO library_cycle_legacy_cases (case_id, cycle_id) "
            "VALUES ($1, $2)",
            case_id,
            up["id"],
        )
        response = await client.get(f"{url}/by-case/{case_id}")
        assert response.status_code == 200
        assert response.json() == {"id": up["id"]}
        assert (await client.get(f"{url}/by-case/{uuid4()}")).status_code == 404
        assert (await client.get(f"{url}/99999")).status_code == 404
        assert (await client.post(url)).status_code == 405


async def test_market_context_and_matching_summary(db):
    start = START
    trigger = start + 2 * HOUR
    extreme = start + 3 * HOUR
    profiles = [
        json.dumps(
            {
                name: dict.fromkeys(METRICS)
                | {"funding_bps": funding if name == "top" else 1}
                for name in ("pre", "rise1", "rise2", "top", "after", "fall")
            }
        )
        for funding in (2, 1, None)
    ]
    peers = [
        ("CENTER", "up", trigger, extreme + HOUR, profiles[0]),
        ("LEFT", "up", trigger - 6 * HOUR, None, profiles[1]),
        ("OUTSIDE", "up", trigger - 6 * HOUR - MINUTE, None, profiles[2]),
        ("OPPOSITE", "down", trigger, None, None),
        *((f"RIGHT{i}", "up", trigger + 6 * HOUR, None, None) for i in range(9)),
    ]
    await db.executemany(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, trigger_at, extreme_at,
            end_at, profile, sources)
           VALUES ($1,$2,'fast',CASE WHEN $4::timestamptz IS NULL THEN 'open'
                   ELSE 'closed' END,$6,$3,$7,$4,$5,ARRAY['detector'])""",
        [(*row, start, extreme) for row in peers],
    )
    await write_hours(db, BTC, [bar(0, 100), bar(3, 120)])
    await write_hours(db, ETH, [bar(0, 100), bar(3, 90)])
    await db.execute(
        """INSERT INTO library_reference_minutes
           (symbol,time,price_close,is_final,quality,coverage,age_seconds,source_flags)
           VALUES ($1,$2,110,true,1,1,0,0)""",
        BTC,
        extreme,
    )
    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    url = "/api/library/cycles"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        page = (await client.get(url, params={"market": "market_wide"})).json()
        assert page["total"] == 1
        [center] = page["cycles"]
        assert center["symbol"] == "CENTER"
        assert center["peers_6h"] == 10 and center["market_wide"] is True
        assert center["btc_move_pct"] == pytest.approx(10)
        assert center["eth_move_pct"] == pytest.approx(-10)
        detail = (await client.get(f"{url}/{center['id']}")).json()
        for key in ("peers_6h", "market_wide", "btc_move_pct", "eth_move_pct"):
            assert detail[key] == center[key]

        page = (
            await client.get(
                url, params={"market": "independent", "symbol": "right", "limit": 1}
            )
        ).json()
        assert page["total"] == 9
        [right] = page["cycles"]
        assert right["symbol"] == "RIGHT8"
        assert right["peers_6h"] == 9 and right["market_wide"] is False
        empty = (await client.get(url, params={"offset": 500})).json()
        assert empty["cycles"] == [] and empty["total"] == len(peers)

        summary = (await client.get(f"{url}/summary")).json()
        assert summary["cycles"] == 3
        assert "vs_pre" not in summary["segments"]["pre"]
        comparisons = summary["segments"]["top"]["vs_pre"]
        assert comparisons["funding_bps"] == {"higher_share": 0.5, "n": 2}
        assert comparisons["basis_bps"] == {"higher_share": None, "n": 0}
        closed = await client.get(
            f"{url}/summary", params={"status": "closed", "market": "market_wide"}
        )
        assert closed.json()["cycles"] == 1
        independent = await client.get(
            f"{url}/summary", params={"status": "closed", "market": "independent"}
        )
        assert independent.json()["cycles"] == 0


async def fixture_hours(db):
    await db.execute(
        """INSERT INTO feature_hourly
           (symbol, hour, close, high, low, long_liq_usd, short_liq_usd,
            minutes, final_minutes, trade_minutes, oi_minutes, funding_minutes,
            basis_minutes, obi_minutes)
           SELECT 'CYCLE'||i||'-USDT-SWAP', hour, px, px, px, 0, 0, 60,60,0,0,0,0,0
           FROM generate_series(1,289) i
           CROSS JOIN generate_series($1::timestamptz,
                                      $2::timestamptz - interval '1 hour',
                                      interval '1 hour') AS h(hour)
           CROSS JOIN LATERAL (
               SELECT CASE WHEN hour >= $2::timestamptz - interval '3 hours'
                                AND i <= 130
                           THEN CASE WHEN i % 2 = 1 THEN 135 ELSE 65 END
                           ELSE 100 END AS px
           ) p
           WHERE hour NOT BETWEEN '2026-11-12 09:00+00' AND '2026-11-14 03:00+00'
             AND (hour >= $2::timestamptz - interval '3 days'
                  OR (extract(epoch FROM hour)::bigint / 3600 + i) % 103 <> 0)""",
        START,
        END,
    )


async def fixture_minutes(db, *, first=0, last=3316, latest_final=3310):
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol,time,price_close,is_final,quality,coverage,age_seconds,source_flags,
            long_liq_usd, short_liq_usd, volume_usd, oi_usd, funding_rate)
           SELECT symbol, $1::timestamptz + m * interval '1 minute', 100 + m / 1000.0,
                  m <= $5, 1, 1, 0, 0,
                  CASE WHEN m % 101 = 0 THEN 100 END,
                  CASE WHEN m % 103 = 0 THEN 200 END, 200, 300 + m, 0.0001
           FROM generate_series($3::integer, $4::integer) m
           CROSS JOIN unnest($2::text[]) AS names(symbol)
           WHERE m % 27 <> 0 ORDER BY m, symbol
           ON CONFLICT (time, symbol) DO UPDATE SET is_final=EXCLUDED.is_final""",
        END - 55 * HOUR,
        [*(f"CYCLE{i}-USDT-SWAP" for i in range(1, 131)), BTC, ETH],
        first,
        last,
        latest_final,
    )


async def legacy_case(db, symbol, bottom):
    case_id = uuid4()
    await db.execute(
        """INSERT INTO library_cases
           (id,symbol,window_start,window_end,bottom_at,top_at,end_bottom_at,title,summary)
           VALUES ($1,$2,$3::timestamptz - interval '1 hour',$3 + interval '4 hours',$3,
                   $3 + interval '1 hour',$3 + interval '2 hours','Legacy',
                   '{"bottom_close": 90, "top_close": 140}')""",
        case_id,
        symbol,
        bottom,
    )
    await db.execute(
        """INSERT INTO library_case_minutes
           (case_id,symbol,time,price_close,is_final,quality,coverage,age_seconds,source_flags)
           VALUES ($1,$2,$3,90,TRUE,1,1,0,0)""",
        case_id,
        symbol,
        bottom,
    )
    return case_id


async def test_289_symbol_job_and_backfill(db):
    await fixture_hours(db)
    await fixture_minutes(db)
    merged_start = END - 28 * HOUR
    merged = await legacy_case(db, SYMBOL, merged_start)
    standalone = await legacy_case(db, "EXPIRED-USDT-SWAP", START - 80 * DAY)

    dry = await backfill(db, NOW)
    assert dry["mode"] == "dry-run" and dry["total"] == 131
    for table in (
        "library_cycles",
        "library_cycle_minutes",
        "library_cycle_legacy_cases",
        "library_reference_minutes",
    ):
        assert await db.fetchval(f"SELECT count(*) FROM {table}") == 0

    began = perf_counter()
    applied = await backfill(db, NOW, apply=True)
    apply_elapsed = perf_counter() - began
    assert applied["counts"] == dry["counts"]
    assert applied["minutes_copied"] == dry["minutes_to_copy"]
    assert applied["apply_timing"]["batches"] == 6

    await fixture_minutes(db, first=3311, last=3376, latest_final=3370)
    began = perf_counter()
    stats = await publish(db, NOW + HOUR)
    elapsed = perf_counter() - began
    evidence = {
        "job": {**stats, "wall_seconds_including_commit": elapsed},
        "backfill_apply": {
            **applied["apply_timing"],
            "end_to_end_seconds": apply_elapsed,
            "end_to_end_seconds_per_cycle": apply_elapsed / applied["total"],
            "minutes_copied": applied["minutes_copied"],
        },
        "fixture": {
            "hourly_rows": await db.fetchval("SELECT count(*) FROM feature_hourly"),
            "minute_rows": await db.fetchval("SELECT count(*) FROM market_features_1m"),
            "hours_in_outage": 43,
            "null_long_liq_share": await db.fetchval(
                "SELECT avg((long_liq_usd IS NULL)::int)::float8 "
                "FROM market_features_1m"
            ),
        },
        "backfill_dry_run": dry,
        "dry_run_wrote_rows": False,
    }
    if path := os.getenv("CI_ARTIFACTS"):
        (Path(path) / "cycle-library-job-and-dry-run.json").write_text(
            json.dumps(evidence, indent=2) + "\n"
        )
    assert stats["symbols"] == 289 and stats["cycles"] == 130
    assert stats["copy_statements"] == 1
    assert elapsed < 30, evidence
    assert (
        await db.fetchval(
            "SELECT count(*) FROM library_cycles WHERE profile IS NOT NULL"
        )
        == 131
    )
    assert await db.fetchval("SELECT max(time) FROM library_cycle_minutes") == (
        NOW + HOUR - 6 * MINUTE
    )
    rows = await db.fetch(
        "SELECT id, symbol, sources, start_at, legacy_case_ids "
        "FROM library_cycles ORDER BY id"
    )
    assert len(rows) == 131
    for case_id, symbol in ((merged, SYMBOL), (standalone, "EXPIRED-USDT-SWAP")):
        row = next(row for row in rows if row["symbol"] == symbol)
        assert row["legacy_case_ids"] == [
            await db.fetchval(
                "SELECT id FROM library_cycle_legacy_cases "
                "WHERE case_id=$1 AND cycle_id=$2",
                case_id,
                row["id"],
            )
        ]
    [cycle] = [row for row in rows if row["symbol"] == SYMBOL]
    assert (
        cycle["sources"] == ["detector", "legacy"] and cycle["start_at"] == merged_start
    )
    assert (
        await db.fetchval(
            "SELECT count(*) FROM library_cycle_minutes "
            "WHERE symbol='EXPIRED-USDT-SWAP'"
        )
        == 1
    )
    repeated = await backfill(db, NOW + HOUR, apply=True)
    assert repeated["counts"] == applied["counts"]
    assert repeated["minutes_copied"]["total_rows"] == 0
    assert await db.fetchval("SELECT count(*) FROM library_cycles") == len(rows)


async def test_expired_detection_keeps_cycle_without_profile(db):
    await write_hours(db, SYMBOL, [*(bar(i, 100) for i in range(25)), bar(25, 130)])
    await backfill(db, NOW, apply=True)
    [cycle] = await db.fetch("SELECT profile, minutes_missing FROM library_cycles")
    assert cycle["profile"] is None and cycle["minutes_missing"] is True


async def test_bounded_snapshot_uses_hourly_tail_and_shared_references(db):
    # The cycle holds its high for six days without retracing.
    rows = [*(bar(i, 100) for i in range(32)), bar(32, 130)]
    rows += [bar(i, 125) for i in range(33, 32 + 6 * 24)]
    await write_hours(db, SYMBOL, rows)
    pivot = rows[32]["hour"]
    cap = pivot + 48 * HOUR
    tail = cap + HOUR
    for stamp in (pivot, cap, tail):
        await write_minute(db, stamp)
        await db.execute(
            """INSERT INTO market_features_1m
               (symbol,time,price_close,is_final,quality,coverage,age_seconds,source_flags)
               VALUES ($1,$2,100,TRUE,1,1,0,0)""",
            BTC,
            stamp,
        )
    await db.execute(
        "UPDATE market_features_1m SET buy_volume_usd=30, sell_volume_usd=10 "
        "WHERE symbol=$1",
        SYMBOL,
    )
    now = rows[-1]["hour"] + HOUR + 16 * MINUTE
    report = await backfill(db, now, apply=True)
    assert report["minutes_copied"] == {
        "cycle_symbol_rows": 2,
        "shared_reference_rows": 2,
        "total_rows": 4,
    }
    assert await db.fetchval("SELECT max(time) FROM library_cycle_minutes") == cap
    assert await db.fetchval("SELECT max(time) FROM library_reference_minutes") == cap
    cycle = await db.fetchrow("SELECT * FROM library_cycles")
    fall = json.loads(cycle["profile"])["fall"]
    assert fall["snapshot_minutes"] == 2
    assert fall["hourly_minutes"] == 95 * 60
    assert fall["minutes"] == 2 + 95 * 60
    assert fall["buy_sell_ratio_source"] == "snapshot_minutes"
    assert fall["buy_sell_ratio"] == 3
    assert fall["price_change_pct"] == 25

    # Reprofiling still works with no permission to read the market minute table.
    await db.execute("ALTER TABLE market_features_1m RENAME TO hidden_market_minutes")
    await finish_snapshot(db, cycle, now - 6 * MINUTE)
    assert await db.fetchval("SELECT profile FROM library_cycles") == cycle["profile"]
    await db.execute("ALTER TABLE hidden_market_minutes RENAME TO market_features_1m")

    # A later high extends the bounded snapshot into the previously skipped tail.
    await write_hours(db, SYMBOL, [bar(32 + 6 * 24, 150)])
    await publish(db, now + HOUR)
    assert await db.fetchval("SELECT max(time) FROM library_cycle_minutes") == tail
    assert await db.fetchval("SELECT count(*) FROM library_reference_minutes") == 3

    await db.execute(
        "UPDATE feature_hourly SET high=125, close=125 WHERE hour=$1",
        bar(32 + 6 * 24, 0)["hour"],
    )
    await backfill(db, now + HOUR, apply=True)
    assert await db.fetchval("SELECT max(time) FROM library_cycle_minutes") == cap
    assert await db.fetchval("SELECT count(*) FROM library_reference_minutes") == 3


async def test_full_backfill_reuses_open_cycle_first_seen_by_hourly_job(db):
    rows = [bar(i, 100) for i in range(25)]
    rows += [bar(25, 130), bar(26, 140)]
    rows += [bar(i, 110) for i in range(27, 80)]
    rows += [bar(i, 135) for i in range(80, 83)]
    await write_hours(db, SYMBOL, rows)
    now = bar(83, 0)["hour"] + 16 * MINUTE
    await publish(db, now)
    prior = await db.fetchrow(
        "SELECT id, trigger_at FROM library_cycles WHERE direction='up'"
    )
    assert prior["trigger_at"] == rows[80]["hour"]
    await backfill(db, now, apply=True)
    [replayed] = await db.fetch(
        "SELECT id, trigger_at FROM library_cycles WHERE direction='up'"
    )
    assert replayed["id"] == prior["id"]
    assert replayed["trigger_at"] == rows[25]["hour"]


async def test_reference_symbol_cycles_use_shared_minutes_for_their_own_symbol(db):
    await legacy_case(db, BTC, START)
    result = await backfill(db, NOW, apply=True)
    assert result["minutes_copied"] == {
        "cycle_symbol_rows": 0,
        "shared_reference_rows": 1,
        "total_rows": 1,
    }
    assert await db.fetchval("SELECT count(*) FROM library_cycle_minutes") == 0
    assert await db.fetchval("SELECT count(*) FROM library_reference_minutes") == 1
    cycle = await db.fetchrow("SELECT profile, minutes_missing FROM library_cycles")
    assert cycle["minutes_missing"] is False
    assert json.loads(cycle["profile"])["rise1"]["minutes"] == 0
    assert json.loads(cycle["profile"])["top"]["minutes"] == 1


async def test_backfill_resumes_after_failed_batch(db, monkeypatch):
    for symbol in ("OLD-A", "OLD-B", "OLD-C"):
        await legacy_case(db, symbol, START)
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
    assert committed["symbol"] == "OLD-A"
    assert await db.fetchval("SELECT count(*) FROM library_cycle_minutes") == 1
    resumed = await backfill(db, NOW, apply=True, batch_size=1)
    assert resumed["total"] == 3
    assert resumed["minutes_copied"]["cycle_symbol_rows"] == 2
    assert (
        await db.fetchval("SELECT id FROM library_cycles WHERE symbol='OLD-A'")
        == committed["id"]
    )

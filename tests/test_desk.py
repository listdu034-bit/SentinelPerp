"""Desk HTTP contracts and persisted reads on the hosted TimescaleDB fixture."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import CACHE_KEY
from backend.api.routes import desk, opportunity_model
from backend.api.schemas import PipelineStatusResponse
from backend.opportunities.phase_read import LIVE_MINUTE_SQL

START = datetime(2026, 12, 13, 2, tzinfo=timezone.utc)
NOW = START + timedelta(hours=3)
SYMBOL = "DESKTEST-USDT-SWAP"


class MemoryCache:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, ex):
        self.values[key] = value
        self.ttls[key] = ex


def test_desk_http(monkeypatch):
    app = FastAPI()
    app.include_router(desk.router, prefix="/api", dependencies=[Depends(current_user)])
    cache = MemoryCache()
    app.dependency_overrides[get_db] = lambda: None
    app.dependency_overrides[get_redis] = lambda: cache

    async def snapshot(db, redis, now):
        return desk.DeskResponse(
            header=desk.Header(
                contracts=0,
                latest_final_minute=None,
                bot_enabled=False,
                pipeline=PipelineStatusResponse(time=now),
            ),
            watch=[],
            radar=[],
            up=[],
            up_hour=None,
            backtest=desk.PrecisionSlice(),
            bot=desk.BotSummary(
                total_pnl=0, real=zero, signals=zero, ordered=0, skipped=0, failed=0
            ),
            log=[],
            coins=[],
            curve=[],
        )

    async def warnings(db, now, *, include_history):
        assert not include_history
        return SimpleNamespace(lit=[], watch=[])

    async def chart(db, symbol, bar, now, watch_line):
        return desk.ChartResponse(
            symbol=symbol, bar=bar, buckets=[], watch_line=watch_line, markers=[]
        )

    zero = desk.Outcomes(n=0, avg_ret=None, tp=0, sl=0, time=0)
    monkeypatch.setattr(desk, "read_desk", snapshot)
    monkeypatch.setattr(desk, "read_top_warnings", warnings)
    monkeypatch.setattr(desk, "read_chart", chart)

    with TestClient(app) as client:
        assert client.get("/api/desk").status_code == 401
        path = "/api/desk/chart/UNKNOWN-USDT-SWAP"
        assert client.get(path).status_code == 401
        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        response = client.get("/api/desk")
        assert response.status_code == 200
        assert response.json()["bot"]["signals"]["n"] == 0
        assert response.json()["radar"] == []
        assert client.get("/api/desk").json() == response.json()
        assert client.get(path, params={"bar": "1m"}).status_code == 422
        response = client.get(path, params={"bar": "4H"})
        assert response.status_code == 200
        assert response.json()["bar"] == "4H"
        assert response.json()["buckets"] == []
        assert cache.ttls == {
            "api:desk:v6": 30,
            "api:desk:chart:v3:UNKNOWN-USDT-SWAP:4H": 60,
        }


async def seed_features(db):
    await db.execute(
        """
        INSERT INTO market_features_1m
          (time, symbol, price_open, price_high, price_low, price_close,
           account_ls_ratio, account_ls_status, top_position_ls_ratio,
           top_position_ls_status, oi_usd, oi_status, coverage, quality,
           age_seconds, source_flags, is_final)
        VALUES
          ($1, $5, 10, 13, 8, 12,
              0.9, 'VALID', 1.1, 'VALID', 100, 'VALID', 1,1,0,0,true),
          ($1::timestamptz + interval '59 minutes', $5, 12, 14, 11, 13,
              4, 'STALE', 1.4, 'VALID', 200, 'VALID', 1,1,0,0,true),
          ($2, $5, 20, 24, 19, 23,
              1.2, 'VALID', 0.9, 'VALID', 300, 'VALID', 1,1,0,0,true),
          ($3, $5, 23, 25, 21, 24,
              4, 'STALE', 0.8, 'VALID', 400, 'VALID', 1,1,0,0,true),
          ($4, $5, 25, 25, 25, 25,
              10, 'VALID', 10, 'VALID', 999, 'VALID', 1,1,0,0,false)
        """,
        START,
        START + timedelta(hours=2),
        NOW - timedelta(minutes=1),
        NOW,
        SYMBOL,
    )
    await db.execute(
        """
        INSERT INTO market_features_1m
          (time, symbol, price_close, coverage, quality, age_seconds,
           source_flags, is_final)
        SELECT stamp, 'DESKFIXTURE' || n || '-USDT-SWAP', 10, 1, 1, 0, 0, true
        FROM generate_series($1::timestamptz - interval '6 hours', $1,
                             interval '1 minute') AS stamp
        CROSS JOIN generate_series(1, 289) AS n
        """,
        NOW - timedelta(minutes=1),
    )


async def seed_market_signals(db):
    bar = NOW - timedelta(hours=1)
    await db.execute(
        """
        INSERT INTO top_warning_live
          (symbol, state, price, low30, ls, ls_min, tp, tp_max, minute_at, updated_at)
        VALUES ($1, 'pump', 24, 9, 0.327, 0.226, 1.427, 1.5, $2, $2)
        """,
        SYMBOL,
        NOW,
    )
    await db.execute(
        """
        INSERT INTO phase_hours
          (hour, symbol, status, phase, fetched_at, launch_bar, base,
           peak_close, base_next, above, fund_1d, fund_14d)
        VALUES ($1, $2, 'ready', 'rally', $3, $1, 23, 56, 23, true, .0001, .0002),
               ($1, 'DESKFIXTURE1-USDT-SWAP', 'ready', 'range', $3,
                NULL, NULL, NULL, 7, false, NULL, NULL)
        """,
        bar,
        SYMBOL,
        NOW,
    )
    await db.execute("UPDATE opportunity_models SET active=false WHERE kind='up'")
    await db.execute(
        """
        INSERT INTO opportunity_models
          (version, kind, label, features, weights, intercept, mean, sd, trained_from,
           trained_until, calibration, metrics, active)
        VALUES ('desk-fixture', 'up', 'Desk', '[]', '[]', 0, '[]', '[]', $1, $1, '{}',
                '{"precision":{"10":{"rate":0.12,"base":0.021}}}', true)
        """,
        START,
    )
    await db.execute(
        """
        INSERT INTO opportunity_predictions
          (hour, symbol, model_version, kind, rank, score, eligible, already_moving)
        VALUES ($1, 'DESKFIXTURE1-USDT-SWAP', 'desk-fixture', 'up', 1, 0.7, true, false)
        """,
        START,
    )


async def seed_trades(db):
    run, condition = uuid4(), uuid4()
    await db.execute(
        "INSERT INTO consensus_runs (id, status, trigger) "
        "VALUES ($1, 'completed', 'manual')",
        run,
    )
    await db.execute(
        """
        INSERT INTO consensus_conditions
          (id, run_id, ordinal, name, side, clauses, rationale)
        VALUES ($1, $2, 1, 'Desk fixture', 'long', '[]', 'Desk fixture')
        """,
        condition,
        run,
    )
    for n, (status, ret) in enumerate(
        [("skipped", 0.1), ("failed", -0.05), ("closed", 0.02)]
    ):
        hour = START + timedelta(minutes=n)
        await db.execute(
            """
            INSERT INTO consensus_signals
              (hour, symbol, condition_id, run_id, side, enabled, actual, episode_start,
               streak_hours, trade_kind, trade_ret)
            VALUES ($1, $2, $3, $4, 'long', true, '{}', true, 1, 'time', $5)
            """,
            hour,
            SYMBOL,
            condition,
            run,
            ret,
        )
        await db.execute(
            """
            INSERT INTO trade_bot_trades
              (exchange, env, signal_hour, symbol, condition_id, side, cl_ord_id,
               status, entry_px, opened_at, real_kind, real_at, real_px, real_ret,
               pnl_usdt)
            VALUES ('okx', 'demo', $1, $2, $3, 'long', $4, $5,
               CASE WHEN $5 = 'closed' THEN 22 END,
               CASE WHEN $5 = 'closed' THEN $6::timestamptz END,
               CASE WHEN $5 = 'closed' THEN 'sl' END,
               CASE WHEN $5 = 'closed' THEN $6::timestamptz + interval '1 minute' END,
               CASE WHEN $5 = 'closed' THEN 21 END,
               CASE WHEN $5 = 'closed' THEN -.04 END,
               CASE WHEN $5 = 'closed' THEN -11.99 END)
            """,
            hour,
            SYMBOL,
            condition,
            uuid4().hex,
            status,
            START + timedelta(hours=2),
        )


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="CI Timescale required"
)
async def test_desk_queries(monkeypatch):
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    tx = db.transaction(isolation="repeatable_read")
    await tx.start()
    try:
        await seed_features(db)
        await seed_trades(db)
        await seed_market_signals(db)
        cache = MemoryCache()
        latest = NOW - timedelta(minutes=1)
        await cache.set(
            CACHE_KEY,
            PipelineStatusResponse(
                time=NOW, latest_final_minute=latest
            ).model_dump_json(),
            ex=30,
        )
        data = await desk.read_desk(db, cache, NOW)
        assert data.header.contracts == 290
        assert data.watch[0].multiple == pytest.approx(24 / 9)
        assert data.watch[0].ls_min == 0.226
        assert data.up[0].symbol == "DESKFIXTURE1-USDT-SWAP"
        assert data.watch[0].phase.phase == "rally"
        assert data.up[0].phase.phase == "range"
        assert next(row for row in data.radar if row.symbol == SYMBOL).phase.phase == (
            "rally"
        )
        assert data.watch[0].phase.live.phase == "ended"
        assert data.up[0].phase.live.phase == "launch"
        assert next(row for row in data.radar if row.symbol == SYMBOL).phase.live == (
            data.watch[0].phase.live
        )

        class FixedTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return NOW

        monkeypatch.setattr(desk, "datetime", FixedTime)
        monkeypatch.setattr(opportunity_model, "datetime", FixedTime)
        app = FastAPI()
        app.include_router(desk.router, prefix="/api")
        app.include_router(opportunity_model.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        app.dependency_overrides[get_redis] = lambda: cache
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/api/desk")
            warnings = await client.get("/api/opportunity-model/top-warnings")
            assert warnings.status_code == 200
            [watch] = warnings.json()["watch"]
            assert watch["state"] == "pump"
            assert {key: watch[key] for key in ("ls", "tp", "ls_min", "tp_max")} == {
                "ls": 0.327,
                "tp": 1.427,
                "ls_min": 0.226,
                "tp_max": 1.5,
            }
            assert watch["retail"] == {"current": 0.327, "needed": 1.0, "met": False}
            assert watch["top"] == {
                "current": 1.427,
                "needed": pytest.approx(1.05),
                "met": False,
            }
        assert response.status_code == 200
        assert response.json()["watch"][0]["phase"]["fund_1d"] == 0.0001
        assert response.json()["watch"][0]["phase"]["fund_14d"] == 0.0002
        assert response.json()["watch"][0]["phase"]["live"] == {
            "phase": "ended",
            "price": 25,
            "drawdown": pytest.approx(25 / 56 - 1),
            "x": pytest.approx(25 / 23),
            "changed": True,
            "at": NOW.isoformat().replace("+00:00", "Z"),
        }
        assert data.backtest.rate == 0.12
        assert {row.band for row in data.radar} == {"watch", "up", "other"}
        assert data.bot.signals.n == 3
        assert data.bot.signals.avg_ret == pytest.approx(0.07 / 3)
        assert data.bot.total_pnl == -11.99
        assert data.curve == pytest.approx([0, 0.1, 0.05, 0.07])
        assert data.coins[0].real_ret == pytest.approx(0.01)
        log = {row.status: row for row in data.log}
        assert log["failed"].sig_trade_ret == -0.05
        assert log["skipped"].sig_trade_ret == 0.1
        assert log["closed"].real_ret == -0.04

        stats = await desk.latest_stats(db, latest)
        assert stats[SYMBOL].price == 24
        assert stats[SYMBOL].ls is None
        assert not await db.fetch(LIVE_MINUTE_SQL, NOW + timedelta(minutes=6))
        chart = await desk.read_chart(db, SYMBOL, "1H", NOW, 18)
        assert chart.watch_line == 18
        assert [row.close for row in chart.buckets] == [13, None, 24]
        assert [row.ls for row in chart.buckets] == [0.9, None, 1.2]
        # Final rows before 03:01 UTC carry OI just like later rows.
        assert chart.buckets[0].time == START
        assert [row.oi for row in chart.buckets] == [200, None, 400]
        assert (chart.buckets[0].open, chart.buckets[0].high, chart.buckets[0].low) == (
            10,
            14,
            8,
        )
        assert [(m.kind, m.price, m.real_kind) for m in chart.markers] == [
            ("entry", 22, None),
            ("exit", 21, "sl"),
        ]
        for bar in ("4H", "1D"):
            coarse = await desk.read_chart(db, SYMBOL, bar, NOW, None)
            assert len(coarse.buckets) <= 2
            assert coarse.buckets[-1].close == 24
        empty = await desk.read_chart(db, "UNKNOWN-USDT-SWAP", "1H", NOW, None)
        assert not empty.buckets

        artifacts = os.environ.get("CI_ARTIFACTS")
        if artifacts:
            await db.execute("ANALYZE market_features_1m")
            plans = {}
            for name, sql, args in (
                ("latest_minute", desk.MINUTE_STATS_SQL, (latest,)),
                ("phase_live_minute", LIVE_MINUTE_SQL, (NOW,)),
                (
                    "chart_1h",
                    desk.CHART_SQL,
                    (SYMBOL, desk.STEPS["1H"], NOW - timedelta(hours=55), NOW),
                ),
                (
                    "chart_1d",
                    desk.CHART_SQL,
                    (SYMBOL, desk.STEPS["1D"], NOW - timedelta(days=55), NOW),
                ),
            ):
                plan = await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *args
                )
                plans[name] = json.loads(plan)
            evidence = {
                "response_bytes": {
                    "desk": len(data.model_dump_json().encode()),
                    "chart_1h": len(chart.model_dump_json().encode()),
                },
                "plans": plans,
            }
            (Path(artifacts) / "desk-query-plans.json").write_text(
                json.dumps(evidence, indent=2) + "\n"
            )
    finally:
        await tx.rollback()
        await db.close()

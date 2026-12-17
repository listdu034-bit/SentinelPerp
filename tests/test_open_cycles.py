"""Tests for GET /api/library/cycles/open (route order, S/T, live price, cache)."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.exceptions import RedisError

from backend.api.dependencies import get_db, get_redis
from backend.api.routes.library_cycles import router
from backend.library.open_cycles import (
    OPEN_CYCLES_CACHE_KEY,
    OPEN_CYCLES_CACHE_TTL,
    OPEN_TIMEOUT_SQL,
    filter_open_cycles,
    read_open_cycles,
    select_open_cycle_s_t,
)
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    ExitTrigger,
    LiveExitState,
)

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
NOW = datetime(2026, 12, 17, 8, 0, tzinfo=timezone.utc)


def test_select_open_cycle_s_t_keeps_cleared_rise_and_active_or_recent_t3_broke():
    events = [
        # Cleared rise event must still be retained so S1 -> T1 shows both
        {
            "id": 1,
            "kind": "rise",
            "type": "s1_slow",
            "first_at": NOW - timedelta(hours=5),
            "ref_high": 1.2,
            "cleared_at": NOW - timedelta(hours=2),
            "clear_reason": "cycle_end",
        },
        {
            "id": 2,
            "kind": "rise",
            "type": "s4_build",
            "first_at": NOW - timedelta(hours=4),
            "ref_high": 1.15,
            "cleared_at": None,
            "clear_reason": None,
        },
        # T3 broke within 1h is eligible
        {
            "id": 3,
            "kind": "top",
            "type": "t3_platform",
            "first_at": NOW - timedelta(hours=2),
            "ref_high": 1.5,
            "cleared_at": NOW - timedelta(minutes=25),
            "clear_reason": "broke",
        },
        # Stale T1 cleared with new_high must NOT be selected
        {
            "id": 4,
            "kind": "top",
            "type": "t1_blowoff",
            "first_at": NOW - timedelta(hours=3),
            "ref_high": 1.3,
            "cleared_at": NOW - timedelta(hours=2),
            "clear_reason": "new_high",
        },
    ]
    rise, top, clear_reason, active_high = select_open_cycle_s_t(events, NOW)
    assert rise == "s1_slow"
    assert top == "t3_platform"
    assert clear_reason == "broke"
    assert active_high == pytest.approx(1.15)

    # T3 broke > 1h ago expires
    stale_t3 = [
        {**events[2], "cleared_at": NOW - timedelta(hours=1, minutes=5)},
    ]
    _, top2, reason2, _ = select_open_cycle_s_t(stale_t3, NOW)
    assert top2 is None
    assert reason2 is None

    # Active T1 beats active T4 and supplies active_ref_high
    active_tops = [
        {
            "id": 10,
            "kind": "top",
            "type": "t4_long_crowd",
            "first_at": NOW - timedelta(minutes=10),
            "ref_high": 1.6,
            "cleared_at": None,
            "clear_reason": None,
        },
        {
            "id": 11,
            "kind": "top",
            "type": "t1_blowoff",
            "first_at": NOW - timedelta(minutes=20),
            "ref_high": 1.7,
            "cleared_at": None,
            "clear_reason": None,
        },
    ]
    _, top3, reason3, active_high3 = select_open_cycle_s_t(active_tops, NOW)
    assert top3 == "t1_blowoff"
    assert reason3 is None
    assert active_high3 == pytest.approx(1.7)


async def test_read_open_cycles_live_price_drawdown_exit_and_readonly_guards(
    monkeypatch,
):
    from backend.library import open_cycles as mod

    tx_flags: list[bool] = []
    executed: list[str] = []
    seen_lookback: list[timedelta] = []

    class FakeDB:
        @asynccontextmanager
        async def transaction(self, *, readonly=False):
            tx_flags.append(readonly)
            yield

        async def execute(self, sql, *args):
            executed.append(sql)

        async def fetch(self, sql, *args):
            if "FROM library_cycles" in sql:
                assert set(args[0]) == {"BTC-USDT-SWAP", "ETH-USDT-SWAP"}
                return [
                    {
                        "id": 101,
                        "symbol": "BLUR-USDT-SWAP",
                        "start_at": NOW - timedelta(hours=20),
                        "start_price": 0.10,
                        "trigger_at": NOW - timedelta(hours=10),
                        "extreme_at": NOW - timedelta(hours=2),
                        "extreme_price": 0.18,
                        "low_at": None,
                        "low_price": None,
                        "evaluated_at": NOW - timedelta(hours=1),
                    },
                    {
                        "id": 102,
                        "symbol": "BICO-USDT-SWAP",
                        "start_at": NOW - timedelta(hours=4),
                        "start_price": 0.20,
                        "trigger_at": NOW - timedelta(hours=1),
                        "extreme_at": NOW - timedelta(minutes=30),
                        "extreme_price": 0.25,
                        "low_at": None,
                        "low_price": None,
                        "evaluated_at": NOW - timedelta(minutes=10),
                    },
                ]
            if "FROM market_features_1m" in sql:
                return [
                    {
                        "symbol": "BLUR-USDT-SWAP",
                        "price_at": NOW - timedelta(minutes=2),
                        "price_close": 0.16,
                    },
                    {
                        "symbol": "BICO-USDT-SWAP",
                        "price_at": NOW - timedelta(minutes=1),
                        "price_close": 0.28,
                    },
                ]
            if "FROM cycle_type_events" in sql:
                return [
                    {
                        "id": 1,
                        "cycle_id": 101,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": NOW - timedelta(hours=9),
                        "ref_high": 0.20,
                        "ref_high_at": NOW - timedelta(hours=1),
                        "cleared_at": None,
                        "clear_reason": None,
                    },
                    {
                        "id": 2,
                        "cycle_id": 101,
                        "kind": "top",
                        "type": "t1_blowoff",
                        "first_at": NOW - timedelta(hours=1),
                        "ref_high": 0.20,
                        "ref_high_at": NOW - timedelta(hours=1),
                        "cleared_at": None,
                        "clear_reason": None,
                    },
                ]
            return []

    async def fake_exit_signals(db, symbols, now, *, lookback):
        seen_lookback.append(lookback)
        return {
            "BLUR-USDT-SWAP": LiveExitState(
                triggers=[
                    ExitTrigger(signal="lit", event_at=NOW - timedelta(minutes=30)),
                    ExitTrigger(
                        signal="top_watch", event_at=NOW - timedelta(minutes=20)
                    ),
                ],
                t3_platform_warning=False,
            ),
            # Stale trigger BEFORE BICO trigger_at must be filtered out; T3 warning kept
            "BICO-USDT-SWAP": LiveExitState(
                triggers=[
                    ExitTrigger(
                        signal="top_watch",
                        event_at=NOW - timedelta(hours=2),
                    )
                ],
                t3_platform_warning=True,
            ),
        }

    monkeypatch.setattr(mod, "evaluate_live_exit_signals", fake_exit_signals)
    result = await read_open_cycles(FakeDB(), NOW)

    assert tx_flags == [True]
    assert OPEN_TIMEOUT_SQL in executed
    assert FORCE_CUSTOM_PLAN_SQL in executed
    assert seen_lookback == [timedelta(hours=1)]
    assert result["total"] == 2

    blur, bico = result["cycles"]
    # BLUR: running_high = max(0.18, 0.16, 0.20) = 0.20; rise = +60%; dd = -20%
    assert blur["running_high"] == pytest.approx(0.20)
    assert blur["rise_now_pct"] == pytest.approx(60.0)
    assert blur["drawdown_from_high_pct"] == pytest.approx(-20.0)
    assert blur["hours_since_trigger"] == pytest.approx(10.0)
    assert blur["rise_type"] == "s1_slow"
    assert blur["top_type"] == "t1_blowoff"
    assert blur["exit_signal"] == "top_watch"
    assert blur["exit_signal_label"] == "见顶观察"

    # BICO: live price 0.28 > extreme_price 0.25 -> running_high=0.28, dd=0.0%
    assert bico["running_high"] == pytest.approx(0.28)
    assert bico["rise_now_pct"] == pytest.approx(40.0)
    assert bico["drawdown_from_high_pct"] == pytest.approx(0.0)
    assert bico["exit_signal"] is None
    assert bico["t3_platform_warning"] is True


async def test_open_route_order_redis_cache_symbol_filter_and_fallback(monkeypatch):
    from backend.api.routes import library_cycles as route_mod

    db_calls = 0
    sample_payload = {
        "cycles": [
            {
                "id": 10,
                "symbol": "BLUR-USDT-SWAP",
                "rise_now_pct": 55.0,
                "drawdown_from_high_pct": -4.2,
                "hours_since_trigger": 6.0,
                "rise_type": "s1_slow",
                "top_type": "t1_blowoff",
                "top_clear_reason": None,
                "exit_signal": "top_watch",
                "exit_signal_label": "见顶观察",
                "t3_platform_warning": False,
            },
            {
                "id": 11,
                "symbol": "SOL-USDT-SWAP",
                "rise_now_pct": 31.0,
                "drawdown_from_high_pct": 0.0,
                "hours_since_trigger": 2.0,
                "rise_type": "s4_build",
                "top_type": None,
                "top_clear_reason": None,
                "exit_signal": None,
                "exit_signal_label": None,
                "t3_platform_warning": False,
            },
        ],
        "total": 2,
        "as_of": NOW.isoformat(),
    }

    async def fake_read_open_cycles(db):
        nonlocal db_calls
        db_calls += 1
        return sample_payload

    monkeypatch.setattr(route_mod, "read_open_cycles", fake_read_open_cycles)

    class FakeRedis:
        def __init__(self):
            self.store: dict[str, str] = {}
            self.set_calls: list[tuple[str, int]] = []
            self.broken = False

        async def get(self, key):
            if self.broken:
                raise RedisError("redis down")
            return self.store.get(key)

        async def set(self, key, value, ex=None):
            if self.broken:
                raise RedisError("redis down")
            self.store[key] = value
            self.set_calls.append((key, ex))

    fake_redis = FakeRedis()
    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    app.dependency_overrides[get_redis] = lambda: fake_redis

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1) Route order: /open hits open_cycles (200), NOT /{cycle_id} (422)
        resp1 = await client.get("/api/library/cycles/open")
        assert resp1.status_code == 200
        assert resp1.json()["total"] == 2
        assert db_calls == 1
        assert fake_redis.set_calls == [(OPEN_CYCLES_CACHE_KEY, OPEN_CYCLES_CACHE_TTL)]

        # 2) Cache hit + Python symbol filtering (no extra DB call or cache keys)
        resp2 = await client.get("/api/library/cycles/open", params={"symbol": "blur"})
        assert resp2.status_code == 200
        body2 = resp2.json()
        assert body2["total"] == 1
        assert body2["cycles"][0]["symbol"] == "BLUR-USDT-SWAP"
        assert db_calls == 1
        assert list(fake_redis.store) == [OPEN_CYCLES_CACHE_KEY]

        # 3) Redis failure degrades gracefully to DB
        fake_redis.broken = True
        resp3 = await client.get("/api/library/cycles/open")
        assert resp3.status_code == 200
        assert resp3.json()["total"] == 2
        assert db_calls == 2

    assert filter_open_cycles(sample_payload, "  sol ")["total"] == 1


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "open_cycles_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("market_features_1m", "feature_hourly"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING INDEXES)"
            )
        for name in (
            "migrate_case_library.sql",
            "migrate_case_analysis.sql",
            "migrate_cycle_library.sql",
            "migrate_complete_cycles.sql",
            "migrate_cycle_type_events.sql",
            "migrate_fall_labels.sql",
            "migrate_st_labels.sql",
            "migrate_no_daily.sql",
            "migrate_top_warning.sql",
            "migrate_top_warning_past_top.sql",
            "migrate_top_watch.sql",
        ):
            await conn.execute((SCRIPTS / name).read_text())
        yield conn
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_open_cycles_pg_integration(db):
    sym = "OPEN1-USDT-SWAP"
    btc = "BTC-USDT-SWAP"
    cycle_id = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at, sources)
           VALUES ($1, 'up', 'multi', 'open', $2, 10.0, $3, $4, 15.0, $4,
                   ARRAY['detector'])
           RETURNING id""",
        sym,
        NOW - timedelta(hours=12),
        NOW - timedelta(hours=6),
        NOW - timedelta(hours=1),
    )
    # BTC open cycle must be excluded
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at, sources)
           VALUES ($1, 'up', 'multi', 'open', $2, 100.0, $3, $4, 150.0, $4,
                   ARRAY['detector'])""",
        btc,
        NOW - timedelta(hours=12),
        NOW - timedelta(hours=6),
        NOW - timedelta(hours=1),
    )
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol, time, price_close, is_final, quality, coverage,
            age_seconds, source_flags)
           VALUES ($1, $2, 14.0, TRUE, 1, 1, 0, 0)""",
        sym,
        NOW - timedelta(minutes=2),
    )
    await db.executemany(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at, ref_high,
            ref_high_at, entry_bar_time, cleared_at, clear_reason)
           VALUES ($1,$2,$3,$4,$5,14.0,16.0,$5,$5,$6,$7)""",
        [
            (
                sym,
                cycle_id,
                "rise",
                "s1_slow",
                NOW - timedelta(hours=5),
                NOW - timedelta(hours=2),
                "cycle_end",
            ),
            (
                sym,
                cycle_id,
                "top",
                "t3_platform",
                NOW - timedelta(hours=2),
                NOW - timedelta(minutes=20),
                "broke",
            ),
        ],
    )
    await db.execute(
        """INSERT INTO top_watch_signals
           (symbol, signal_at, price, climax_at, rise, vol_x, sl60, ll60,
            buy5, sell5, obi5, long5, short5, high_since_start)
           VALUES ($1, $2, 14.2, $2, 0.5, 5.0, 50000, 1000,
                   10000, 20000, -0.1, 1.2, 0.8, 15.0)""",
        sym,
        NOW - timedelta(minutes=15),
    )

    data = await read_open_cycles(db, NOW)
    assert data["total"] == 1
    item = data["cycles"][0]
    assert item["symbol"] == sym
    assert item["running_high"] == pytest.approx(15.0)
    assert item["rise_now_pct"] == pytest.approx(40.0)
    assert item["drawdown_from_high_pct"] == pytest.approx(-6.67)
    assert item["rise_type"] == "s1_slow"
    assert item["top_type"] == "t3_platform"
    assert item["top_clear_reason"] == "broke"
    assert item["exit_signal"] == "top_watch"
    assert item["exit_signal_label"] == "见顶观察"

    # Ensure JSON serializability for Redis cache
    assert json.loads(json.dumps(data))["total"] == 1

"""Tests for GET /api/library/cycles/open (route order, live price, drawdown, cache)."""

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
    derive_open_cycle_stage,
    filter_open_cycles,
    read_open_cycles,
)
from backend.opportunities.exit_signals import FORCE_CUSTOM_PLAN_SQL

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
NOW = datetime(2026, 12, 17, 8, 0, tzinfo=timezone.utc)
REMOVED_OPEN_FIELDS = frozenset(
    {
        "rise_type",
        "top_type",
        "top_clear_reason",
        "exit_signal",
        "exit_signal_label",
        "exit_signal_at",
        "t3_platform_warning",
        "long_rule_signals",
    }
)


def test_derive_open_cycle_stage_plain_price_facts_only():
    assert derive_open_cycle_stage({"rise_now_pct": 18.0}) == "起涨"
    assert derive_open_cycle_stage({"rise_now_pct": 29.99}) == "起涨"
    assert derive_open_cycle_stage({"rise_now_pct": 30.0}) == "主升"
    assert derive_open_cycle_stage({"rise_now_pct": 55.0}) == "主升"
    # Old rule fields and drawdown no longer produce 见顶 or 回落.
    assert (
        derive_open_cycle_stage(
            {
                "rise_now_pct": 12.0,
                "drawdown_from_high_pct": -15.0,
                "top_type": "t1_blowoff",
                "exit_signal": "t1_blowoff",
                "t3_platform_warning": True,
                "rise_type": "s1_slow",
            }
        )
        == "起涨"
    )
    assert (
        derive_open_cycle_stage(
            {"rise_now_pct": 40.0, "drawdown_from_high_pct": -12.0}
        )
        == "主升"
    )


async def test_read_open_cycles_live_price_drawdown_and_readonly_guards():
    tx_flags: list[bool] = []
    executed: list[str] = []
    fetched_sql: list[str] = []

    class FakeDB:
        @asynccontextmanager
        async def transaction(self, *, readonly=False):
            tx_flags.append(readonly)
            yield

        async def execute(self, sql, *args):
            executed.append(sql)

        async def fetch(self, sql, *args):
            fetched_sql.append(sql)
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
            return []

    result = await read_open_cycles(FakeDB(), NOW)

    assert tx_flags == [True]
    assert OPEN_TIMEOUT_SQL in executed
    assert FORCE_CUSTOM_PLAN_SQL in executed
    assert not any("cycle_type_events" in q for q in fetched_sql)
    assert not any("shadow_signal_events" in q for q in fetched_sql)
    assert result["total"] == 2

    blur, bico = result["cycles"]
    # BLUR: running_high = max(0.18, 0.16) = 0.18; rise = +60%; dd = -11.11%
    assert blur["running_high"] == pytest.approx(0.18)
    assert blur["rise_now_pct"] == pytest.approx(60.0)
    assert blur["drawdown_from_high_pct"] == pytest.approx(-11.11)
    assert blur["hours_since_trigger"] == pytest.approx(10.0)
    assert REMOVED_OPEN_FIELDS.isdisjoint(blur.keys())

    # BICO: live price 0.28 > extreme_price 0.25 -> running_high=0.28, dd=0.0%
    assert bico["running_high"] == pytest.approx(0.28)
    assert bico["rise_now_pct"] == pytest.approx(40.0)
    assert bico["drawdown_from_high_pct"] == pytest.approx(0.0)
    assert REMOVED_OPEN_FIELDS.isdisjoint(bico.keys())


async def test_open_route_order_redis_cache_symbol_filter_and_fallback(monkeypatch):
    from backend.api.routes import library_cycles as route_mod

    assert OPEN_CYCLES_CACHE_KEY == "api:library:cycles:open:v2"
    db_calls = 0
    sample_payload = {
        "cycles": [
            {
                "id": 10,
                "symbol": "BLUR-USDT-SWAP",
                "rise_now_pct": 55.0,
                "drawdown_from_high_pct": -4.2,
                "hours_since_trigger": 6.0,
            },
            {
                "id": 11,
                "symbol": "SOL-USDT-SWAP",
                "rise_now_pct": 31.0,
                "drawdown_from_high_pct": 0.0,
                "hours_since_trigger": 2.0,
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
    data = await read_open_cycles(db, NOW)
    assert data["total"] == 1
    item = data["cycles"][0]
    assert item["symbol"] == sym
    assert item["running_high"] == pytest.approx(15.0)
    assert item["rise_now_pct"] == pytest.approx(40.0)
    assert item["drawdown_from_high_pct"] == pytest.approx(-6.67)
    assert REMOVED_OPEN_FIELDS.isdisjoint(item.keys())

    # Ensure JSON serializability for Redis cache
    assert json.loads(json.dumps(data))["total"] == 1

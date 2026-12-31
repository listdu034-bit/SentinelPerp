"""Unit tests for S8 VENUE=binance settings, runtime, instruments, and guards."""

from __future__ import annotations

import asyncio
import sys
import types
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.main import lifespan
from backend.api.routes import instruments as instruments_route
from backend.config.settings import (
    VENUE_EXCHANGES,
    Settings,
    venue_cache_key,
    venue_exchange,
)
from backend.features import rolling as rolling_mod
from backend.features.runtime import M2Runtime
from backend.storage.timescale_client import TimescaleClient

UTC = timezone.utc


def test_settings_venue_defaults_and_helpers():
    assert VENUE_EXCHANGES == {"okx": "OKX", "binance": "BINANCE"}
    assert venue_exchange("okx") == "OKX"
    assert venue_exchange("binance") == "BINANCE"
    assert venue_cache_key("api:instruments", "okx") == "api:instruments"
    assert venue_cache_key("api:instruments", "binance") == "binance:api:instruments"

    okx_settings = Settings(_env_file=None)
    assert okx_settings.venue == "okx"
    assert okx_settings.is_binance_venue is False
    assert okx_settings.exchange_name == "OKX"
    assert okx_settings.cache_key("api:status") == "api:status"

    bn_settings = Settings(_env_file=None, venue="binance")
    assert bn_settings.venue == "binance"
    assert bn_settings.is_binance_venue is True
    assert bn_settings.exchange_name == "BINANCE"
    assert bn_settings.cache_key("api:status") == "binance:api:status"


async def test_timescale_connect_search_path_only_when_provided(monkeypatch):
    calls: list[dict] = []

    class FakePool:
        async def close(self):
            return None

    async def fake_create_pool(dsn, **kwargs):
        calls.append(kwargs)
        return FakePool()

    monkeypatch.setattr(
        "backend.storage.timescale_client.asyncpg.create_pool", fake_create_pool
    )

    okx_client = TimescaleClient(Settings(_env_file=None))
    await okx_client.connect()
    await okx_client.close()
    assert "server_settings" not in calls[-1]

    bn_client = TimescaleClient(Settings(_env_file=None, venue="binance"))
    await bn_client.connect(search_path="bn,public")
    await bn_client.close()
    assert calls[-1]["server_settings"] == {"search_path": "bn,public"}


async def test_api_lifespan_passes_search_path_and_runs_schema_guard(monkeypatch):
    connect_calls: list[str | None] = []
    guard_calls: list[object] = []
    db_closed = False

    class FakeDB:
        def __init__(self, settings):
            self.pool = object()

        async def connect(self, *, search_path=None):
            connect_calls.append(search_path)

        async def close(self):
            nonlocal db_closed
            db_closed = True

    class FakeRedis:
        def __init__(self, settings):
            pass

        async def connect(self):
            return None

        def connection(self):
            return None

        async def close(self):
            return None

    class FakeDiscovery:
        def __init__(self, settings, redis):
            pass

        async def close(self):
            return None

    class FakeRuntime:
        def __init__(self, pool, discovery, settings, redis=None):
            pass

        def start(self):
            return None

        async def close(self):
            return None

    async def fake_publisher(app):
        await asyncio.sleep(3600)

    async def fake_guard(pool):
        guard_calls.append(pool)

    fake_guard_mod = types.ModuleType("backend.storage.venue_guard")
    fake_guard_mod.verify_binance_venue_schema = fake_guard
    monkeypatch.setitem(sys.modules, "backend.storage.venue_guard", fake_guard_mod)
    monkeypatch.setattr("backend.api.main.TimescaleClient", FakeDB)
    monkeypatch.setattr("backend.api.main.RedisClient", FakeRedis)
    monkeypatch.setattr("backend.api.main.InstrumentDiscovery", FakeDiscovery)
    monkeypatch.setattr("backend.api.main.M2Runtime", FakeRuntime)
    monkeypatch.setattr("backend.api.main.websocket.market_publisher", fake_publisher)

    app_bn = SimpleNamespace(
        state=SimpleNamespace(settings=Settings(_env_file=None, venue="binance"))
    )
    async with lifespan(app_bn):
        pass
    assert connect_calls == ["bn,public"]
    assert len(guard_calls) == 1

    # Schema guard failure refuses startup and still closes database.
    async def failing_guard(pool):
        raise RuntimeError("Missing bn.candles")

    fake_guard_mod.verify_binance_venue_schema = failing_guard
    db_closed = False
    with pytest.raises(RuntimeError, match="Missing bn.candles"):
        async with lifespan(app_bn):
            pass
    assert db_closed is True

    # OKX venue passes search_path=None and never runs verify_binance_venue_schema.
    connect_calls.clear()
    guard_calls.clear()
    app_okx = SimpleNamespace(
        state=SimpleNamespace(settings=Settings(_env_file=None, venue="okx"))
    )
    async with lifespan(app_okx):
        pass
    assert connect_calls == [None]
    assert guard_calls == []


async def test_m2_runtime_scheduler_jobs_binance_vs_okx(monkeypatch):
    removed_jobs = {"shadow_signals", "cycle_watch", "case_anchors"}

    bn_runtime = M2Runtime(None, None, Settings(_env_file=None, venue="binance"))
    try:
        bn_runtime.start()
        bn_jobs = {job.id for job in bn_runtime.scheduler.get_jobs()}
        assert "features" not in bn_jobs
        assert "hourly" not in bn_jobs
        assert "integrity" not in bn_jobs
        assert removed_jobs.isdisjoint(bn_jobs)
        assert bn_jobs == {
            "pipeline_hours",
            "cycle_review",
            "cycle_analysis",
            "cycle_library",
        }
    finally:
        await bn_runtime.close()

    # Legacy env vars for removed shadow-signal settings must not break startup.
    monkeypatch.setenv("SHADOW_SIGNALS_ENABLED", "true")
    monkeypatch.setenv("SHADOW_R1_PAPER_ENABLED", "true")
    legacy_settings = Settings(_env_file=None, venue="binance")
    assert not hasattr(legacy_settings, "shadow_signals_enabled")
    assert not hasattr(legacy_settings, "shadow_r1_paper_enabled")

    okx_runtime = M2Runtime(None, None, Settings(_env_file=None, venue="okx"))
    try:
        okx_runtime.start()
        okx_jobs = {job.id for job in okx_runtime.scheduler.get_jobs()}
        assert removed_jobs.isdisjoint(okx_jobs)
        assert okx_jobs == {
            "features",
            "hourly",
            "integrity",
            "pipeline_hours",
            "cycle_analysis",
            "cycle_library",
        }
    finally:
        await okx_runtime.close()


async def test_m2_runtime_instruments_reads_bn_symbols_without_ccxt():
    queries: list[str] = []

    class FakeConn:
        async def fetch(self, sql, *args):
            queries.append(sql)
            return [{"symbol": "BTC-USDT-SWAP"}, {"symbol": "SOL-USDT-SWAP"}]

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    class ExplodingDiscovery:
        async def discover_instruments(self):
            raise AssertionError("CCXT OKX discovery must NOT be called on Binance")

    runtime = M2Runtime(
        FakePool(),
        ExplodingDiscovery(),
        Settings(_env_file=None, venue="binance"),
    )
    try:
        catalog1 = await runtime.instruments()
        catalog2 = await runtime.instruments()
        assert catalog1 == {"BTC-USDT-SWAP": 1.0, "SOL-USDT-SWAP": 1.0}
        assert catalog2 == catalog1
        assert len(queries) == 1
        assert "public.bn_symbols" in queries[0]
        assert "status = 'active'" in queries[0]
    finally:
        await runtime.close()


def test_instruments_route_binance_reads_bn_symbols_no_ccxt():
    redis_store: dict[str, str] = {}
    db_queries: list[str] = []

    class FakeRedis:
        async def get(self, key: str):
            return redis_store.get(key)

        async def set(self, key: str, value: str, ex: int | None = None):
            redis_store[key] = value

    class FakeDB:
        async def fetch(self, sql, *args):
            db_queries.append(sql)
            return [{"symbol": "ADA-USDT-SWAP"}, {"symbol": "BTC-USDT-SWAP"}]

    class ExplodingDiscovery:
        async def discover_instruments(self):
            raise AssertionError("CCXT discovery must not be called on Binance")

    app = FastAPI()
    app.state.settings = Settings(_env_file=None, venue="binance")
    app.state.catalog_lock = asyncio.Lock()
    app.state.discovery = ExplodingDiscovery()
    app.include_router(instruments_route.router, prefix="/api/v1")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: FakeRedis()

    from fastapi_pagination import add_pagination

    add_pagination(app)
    client = TestClient(app)

    res = client.get("/api/v1/instruments")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 2
    assert [item["symbol"] for item in body["items"]] == [
        "ADA-USDT-SWAP",
        "BTC-USDT-SWAP",
    ]
    assert all(item["exchange"] == "BINANCE" for item in body["items"])
    assert "binance:api:instruments" in redis_store
    assert "api:instruments" not in redis_store
    assert len(db_queries) == 1
    assert "public.bn_symbols" in db_queries[0]

    # Second call hits Redis cache.
    res2 = client.get("/api/v1/instruments?symbol=btc")
    assert res2.status_code == 200
    assert res2.json()["total"] == 1
    assert len(db_queries) == 1


def test_fresh_start_rolling_five_hours_marks_incomplete_windows():
    t0 = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
    # rolling.rolling on 5h: 6h/24h/72h sums INCOMPLETE, endpoints ENDPOINT_MISSING,
    # funding_percentile_7d INSUFFICIENT_HISTORY.
    roll_rows = [
        {
            "time": t0 + timedelta(minutes=i),
            "symbol": "ABC-USDT-SWAP",
            "is_final": True,
            "trade_status": "VALID",
            "liq_status": "OBSERVED",
            "book_status": "VALID",
            "oi_status": "VALID",
            "delta_usd": 10.0,
            "volume_usd": 100.0,
            "buy_volume_usd": 55.0,
            "sell_volume_usd": 45.0,
            "long_liq_usd": 0.0,
            "short_liq_usd": 0.0,
            "price_close": 10.0,
            "oi": 1000.0,
            "bid_depth_10bps_usd": 5000.0,
            "ask_depth_10bps_usd": 5000.0,
            "funding_rate": 0.0001,
            "funding_status": "VALID",
        }
        for i in range(300)
    ]
    end_m = t0 + timedelta(minutes=299)
    out = rolling_mod.rolling(
        roll_rows,
        (60, 360, 1440, 4320),
        end_m,
        end_m,
        end_m + timedelta(minutes=10),
        funding_rows=roll_rows,
    )
    assert len(out) == 1
    row0 = out[0]
    assert row0.trade_status_1h == "VALID"
    assert row0.trade_status_6h == "INCOMPLETE"
    assert row0.volume_usd_6h is None
    assert row0.price_change_pct_24h is None
    assert row0.price_change_pct_24h_status == "ENDPOINT_MISSING"
    assert row0.price_change_pct_72h is None
    assert row0.price_change_pct_72h_status == "ENDPOINT_MISSING"
    assert row0.oi_acceleration_24h is None
    assert row0.funding_percentile_7d is None
    assert row0.funding_percentile_7d_status == "INSUFFICIENT_HISTORY"


async def test_pipeline_hours_tick_writes_venue_prefixed_redis_keys():
    now = datetime.now(timezone.utc).replace(minute=30, second=0, microsecond=0)
    recent_row = {
        "latest_minute": now - timedelta(minutes=1),
        "latest_final_minute": now - timedelta(minutes=7),
    }

    class FakeDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql, *args):
            return True

        async def fetchrow(self, sql, *args, **kwargs):
            return recent_row

        async def fetch(self, sql, *args, **kwargs):
            return [
                {
                    "source": "trade",
                    "status": "VALID",
                    "count": 60,
                    "final_count": 60,
                }
            ]

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeRedis:
        def __init__(self):
            self.written: list[str] = []

        async def get(self, key):
            return None

        async def pttl(self, key):
            return -2

        async def set(self, key, value, ex=None):
            self.written.append(key)

    for venue in ("okx", "binance"):
        redis = FakeRedis()
        rt = M2Runtime(
            FakePool(),
            SimpleNamespace(),
            Settings(_env_file=None, venue=venue),
            redis=redis,
        )
        await rt.pipeline_hours_tick()
        assert len(redis.written) > 0
        if venue == "binance":
            assert all(
                k.startswith("binance:api:status:pipeline:hour:") for k in redis.written
            )
            assert not any(
                k.startswith("api:status:pipeline:hour:") for k in redis.written
            )
        else:
            assert all(k.startswith("api:status:pipeline:hour:") for k in redis.written)

"""Unit tests for S8 VENUE=binance settings, runtime, instruments, and guards."""

from __future__ import annotations

import asyncio
import sys
import types
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.main import lifespan
from backend.api.routes import instruments as instruments_route
from backend.api.routes import opportunity_model as opp_model_route
from backend.config.settings import (
    VENUE_EXCHANGES,
    Settings,
    venue_cache_key,
    venue_exchange,
)
from backend.features import rolling as rolling_mod
from backend.features.runtime import M2Runtime
from backend.library import case_anchors, cycle_detector
from backend.opportunities import (
    cycle_watch,
    phase_hourly,
    reference_high,
    slots,
    top_warning_live,
    top_watch,
)
from backend.storage.timescale_client import TimescaleClient

UTC = timezone.utc
NOW = datetime(2026, 12, 21, 14, 30, 0, tzinfo=UTC)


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


async def test_m2_runtime_scheduler_jobs_binance_vs_okx():
    bn_runtime = M2Runtime(None, None, Settings(_env_file=None, venue="binance"))
    try:
        bn_runtime.start()
        bn_jobs = {job.id for job in bn_runtime.scheduler.get_jobs()}
        assert "features" not in bn_jobs
        assert "hourly" not in bn_jobs
        assert "integrity" not in bn_jobs
        assert bn_jobs == {
            "cycle_analysis",
            "top_warning",
            "top_watch",
            "cycle_watch",
            "pick_slots",
            "phase_hourly",
            "cycle_library",
            "case_anchors",
            "pipeline_hours",
        }
    finally:
        await bn_runtime.close()

    okx_runtime = M2Runtime(None, None, Settings(_env_file=None, venue="okx"))
    try:
        okx_runtime.start()
        okx_jobs = {job.id for job in okx_runtime.scheduler.get_jobs()}
        assert {"features", "hourly", "integrity"}.issubset(okx_jobs)
        assert len(okx_jobs) == 12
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


def test_opportunity_model_uses_venue_exchange_and_cache_prefix(monkeypatch):
    seen_queries: list[tuple[str, tuple]] = []
    redis_store: dict[str, str] = {}

    class FakeRedis:
        async def get(self, key: str):
            return redis_store.get(key)

        async def set(self, key: str, value: str, ex: int | None = None):
            redis_store[key] = value

    class FakeDB:
        async def fetchval(self, sql, *args, **kwargs):
            seen_queries.append((sql, args))
            return True

    async def fake_read_history(db, symbol, days):
        return opp_model_route.PhaseHistory(symbol=symbol, rows=[])

    monkeypatch.setattr(opp_model_route, "read_history", fake_read_history)

    app = FastAPI()
    app.state.settings = Settings(_env_file=None, venue="binance")
    app.include_router(opp_model_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: FakeRedis()

    res = TestClient(app).get("/api/opportunity-model/phases/BTC-USDT-SWAP")
    assert res.status_code == 200
    assert len(seen_queries) == 1
    sql, args = seen_queries[0]
    assert "exchange=$2" in sql
    assert "AND time >= $3" in sql
    assert "SELECT 1 FROM feature_hourly WHERE symbol = $1" in sql
    assert args[:2] == ("BTC-USDT-SWAP", "BINANCE")
    assert len(args) == 3 and isinstance(args[2], datetime)
    assert (
        timedelta(days=6, hours=23)
        <= datetime.now(timezone.utc) - args[2]
        <= timedelta(days=7, minutes=1)
    )
    assert any(k.startswith("binance:api:opportunity-model:") for k in redis_store)


async def test_slots_publish_uses_venue_cache_key():
    redis = SimpleNamespace(set=AsyncMock())
    await slots.publish_slots_redis(redis, [], updated_at=NOW, venue="okx")
    assert redis.set.await_args_list[0].args[0] == slots.PICK_SLOTS_REDIS_KEY
    await slots.publish_slots_redis(redis, [], updated_at=NOW, venue="binance")
    assert (
        redis.set.await_args_list[1].args[0] == f"binance:{slots.PICK_SLOTS_REDIS_KEY}"
    )


@pytest.mark.parametrize("hours", [0, 8, 24, 191, 500])
async def test_top_warning_live_binance_accumulating_before_720h(hours: int):
    top_warning_live.reset_history_cache()
    upserted: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def executemany(self, sql, rows):
            if sql == top_warning_live.UPSERT_SQL:
                upserted.extend(rows)

        async def fetch(self, sql, *args):
            if sql == top_warning_live.HISTORY_BINANCE_SQL:
                if hours == 0:
                    return []
                return [
                    {
                        "symbol": "PUMP-USDT-SWAP",
                        "low_hours": hours,
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(hours=hours),
                        "high_since_low": 3.0,
                        "ls_min": 0.5 if hours >= 192 else None,
                        "tp_max": 1.2 if hours >= 192 else None,
                        "onboard_at": NOW - timedelta(days=90),
                    }
                ]
            if sql == top_warning_live.MINUTES_SQL:
                if hours == 0:
                    return []
                return [
                    {
                        "symbol": "PUMP-USDT-SWAP",
                        "low": 1.0,
                        "low_at": NOW - timedelta(minutes=30),
                        "high_all": 3.0,
                        "high_since_min_low": 3.0,
                        "time": NOW,
                        "price_close": 2.5,
                        "ls": 1.5,
                        "tp": 0.6,
                    }
                ]
            if sql == reference_high.OPEN_CYCLE_HIGHS_SQL:
                return []
            raise AssertionError(f"Unexpected SQL: {sql}")

    await top_warning_live.run(FakeDB(), NOW, venue="binance")
    if hours == 0:
        assert upserted == []
    else:
        assert len(upserted) == 1
        row = upserted[0]
        state, low30 = row[1], row[5]
        assert state == top_warning_live.ACCUMULATING_STATE == "unknown"
        assert top_warning_live.display_state(state) == "积累中"
        assert low30 is None
    top_warning_live.reset_history_cache()


async def test_top_warning_live_binance_ready_at_720h_and_newly_listed_onboard_at():
    top_warning_live.reset_history_cache()
    upserted: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def executemany(self, sql, rows):
            if sql == top_warning_live.UPSERT_SQL:
                upserted.extend(rows)

        async def fetch(self, sql, *args):
            if sql == top_warning_live.HISTORY_BINANCE_SQL:
                return [
                    # Full 720h history + >= 192h ratios -> lit
                    {
                        "symbol": "FULL-USDT-SWAP",
                        "low_hours": 720,
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(days=10),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": NOW - timedelta(days=120),
                    },
                    # Newly listed 200h ago with complete 200h since onboard_at -> lit
                    {
                        "symbol": "NEWCOMPLETE-USDT-SWAP",
                        "low_hours": 200,
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(hours=100),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": NOW.replace(minute=0, second=0)
                        - timedelta(hours=200),
                    },
                    # Newly listed 200h ago with only 180h collected -> accumulating
                    {
                        "symbol": "NEWPARTIAL-USDT-SWAP",
                        "low_hours": 180,
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(hours=100),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": NOW.replace(minute=0, second=0)
                        - timedelta(hours=200),
                    },
                ]
            if sql == top_warning_live.MINUTES_SQL:
                return [
                    {
                        "symbol": sym,
                        "low": 2.2,
                        "low_at": NOW - timedelta(minutes=10),
                        "high_all": 2.6,
                        "high_since_min_low": 2.6,
                        "time": NOW,
                        "price_close": 2.5,
                        "ls": 1.5,
                        "tp": 0.6,
                    }
                    for sym in (
                        "FULL-USDT-SWAP",
                        "NEWCOMPLETE-USDT-SWAP",
                        "NEWPARTIAL-USDT-SWAP",
                    )
                ]
            if sql == reference_high.OPEN_CYCLE_HIGHS_SQL:
                return []
            raise AssertionError(f"Unexpected SQL: {sql}")

    await top_warning_live.run(FakeDB(), NOW, venue="binance")
    by_sym = {row[0]: (row[1], row[5]) for row in upserted}
    assert by_sym["FULL-USDT-SWAP"] == ("lit", 1.0)
    assert by_sym["NEWCOMPLETE-USDT-SWAP"] == ("lit", 1.0)
    assert by_sym["NEWPARTIAL-USDT-SWAP"] == ("unknown", None)
    assert top_warning_live.display_state(by_sym["NEWPARTIAL-USDT-SWAP"][0]) == "积累中"
    top_warning_live.reset_history_cache()


def test_has_sufficient_low30_history_real_publish_timing():
    t_early = datetime(2026, 12, 21, 12, 0, 45, tzinfo=UTC)
    t_after = datetime(2026, 12, 21, 12, 13, 0, tzinfo=UTC)
    old_onboard = datetime(2025, 1, 1, 0, 0, tzinfo=UTC)

    # Perfect old coin at hh:00:45 has 719 rows (newest hour not yet published) -> ready
    assert reference_high.has_sufficient_low30_history(
        low_hours=719, onboard_at=old_onboard, as_of=t_early
    )
    # Rows already published beyond `last` (720 at hh:00:45) must not hurt -> ready
    assert reference_high.has_sufficient_low30_history(
        low_hours=720, onboard_at=old_onboard, as_of=t_early
    )
    # At hh:13 with 720 rows -> ready; with 700 rows -> not ready
    assert reference_high.has_sufficient_low30_history(
        low_hours=720, onboard_at=old_onboard, as_of=t_after
    )
    assert not reference_high.has_sufficient_low30_history(
        low_hours=700, onboard_at=old_onboard, as_of=t_early
    )
    assert not reference_high.has_sufficient_low30_history(
        low_hours=700, onboard_at=old_onboard, as_of=t_after
    )

    # New coin listed 9d ago: 215 published hours at hh:00:45 -> ready; 3d -> not ready
    listed_9d = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)
    assert reference_high.has_sufficient_low30_history(
        low_hours=215, onboard_at=listed_9d, as_of=t_early
    )
    assert not reference_high.has_sufficient_low30_history(
        low_hours=72, onboard_at=listed_9d, as_of=t_early
    )

    # Old coin (or onboard_at=None), collection started 5 days ago (120h) -> not ready
    assert not reference_high.has_sufficient_low30_history(
        low_hours=120, onboard_at=old_onboard, as_of=t_early
    )
    assert not reference_high.has_sufficient_low30_history(
        low_hours=120, onboard_at=None, as_of=t_early
    )
    # Brand-new coin listed inside the current hour -> expected <= 0 -> False
    assert not reference_high.has_sufficient_low30_history(
        low_hours=0,
        onboard_at=datetime(2026, 12, 21, 11, 30, tzinfo=UTC),
        as_of=t_early,
    )


async def test_top_warning_live_run_cached_history_hh0045_and_hh30_and_okx_unchanged():
    top_warning_live.reset_history_cache()
    t_early = datetime(2026, 12, 21, 12, 0, 45, tzinfo=UTC)
    t_mid = datetime(2026, 12, 21, 12, 30, 0, tzinfo=UTC)
    listed_9d = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)
    old_onboard = datetime(2025, 1, 1, 0, 0, tzinfo=UTC)
    hourly_fetches = 0
    runs: list[dict[str, tuple]] = []

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def executemany(self, sql, rows):
            if sql == top_warning_live.UPSERT_SQL:
                runs.append({row[0]: (row[1], row[5]) for row in rows})

        async def fetch(self, sql, *args):
            nonlocal hourly_fetches
            if sql == top_warning_live.HISTORY_BINANCE_SQL:
                hourly_fetches += 1
                return [
                    # Perfect old coin at hh:00:45 -> 719 rows
                    {
                        "symbol": "OLD719-USDT-SWAP",
                        "low_hours": 719,
                        "low30": 1.0,
                        "low30_at": t_early - timedelta(days=10),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": old_onboard,
                    },
                    # New coin listed 9d ago with all 215 published hours
                    {
                        "symbol": "NEW9D-USDT-SWAP",
                        "low_hours": 215,
                        "low30": 1.0,
                        "low30_at": t_early - timedelta(days=5),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": listed_9d,
                    },
                    # New coin listed 9d ago, only last 3d collected -> not ready
                    {
                        "symbol": "NEW9D3D-USDT-SWAP",
                        "low_hours": 72,
                        "low30": 1.0,
                        "low30_at": t_early - timedelta(days=2),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": listed_9d,
                    },
                    # Old coin, collection started 5d ago -> not ready
                    {
                        "symbol": "OLD5D-USDT-SWAP",
                        "low_hours": 120,
                        "low30": 1.0,
                        "low30_at": t_early - timedelta(days=3),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                        "onboard_at": old_onboard,
                    },
                ]
            if sql == top_warning_live.HISTORY_SQL:
                hourly_fetches += 1
                return [
                    {
                        "symbol": "OLD5D-USDT-SWAP",
                        "low30": 1.0,
                        "low30_at": t_early - timedelta(days=3),
                        "high_since_low": 2.6,
                        "ls_min": 0.5,
                        "tp_max": 1.2,
                    }
                ]
            if sql == top_warning_live.MINUTES_SQL:
                return [
                    {
                        "symbol": sym,
                        "low": 2.2,
                        "low_at": args[2] - timedelta(minutes=10),
                        "high_all": 2.6,
                        "high_since_min_low": 2.6,
                        "time": args[2],
                        "price_close": 2.5,
                        "ls": 1.5,
                        "tp": 0.6,
                    }
                    for sym in (
                        "OLD719-USDT-SWAP",
                        "NEW9D-USDT-SWAP",
                        "NEW9D3D-USDT-SWAP",
                        "OLD5D-USDT-SWAP",
                    )
                ]
            if sql == reference_high.OPEN_CYCLE_HIGHS_SQL:
                return []
            raise AssertionError(f"Unexpected SQL: {sql}")

    db = FakeDB()
    # First call at hh:00:45 populates hourly cache; second at hh:30 reuses it.
    await top_warning_live.run(db, t_early, venue="binance")
    await top_warning_live.run(db, t_mid, venue="binance")
    assert hourly_fetches == 1
    assert len(runs) == 2
    for snap in runs:
        assert snap["OLD719-USDT-SWAP"] == ("lit", 1.0)
        assert snap["NEW9D-USDT-SWAP"] == ("lit", 1.0)
        assert snap["NEW9D3D-USDT-SWAP"] == ("unknown", None)
        assert snap["OLD5D-USDT-SWAP"] == ("unknown", None)

    # VENUE=okx path unchanged: uses HISTORY_SQL without the low30 count guard.
    await top_warning_live.run(db, t_early, venue="okx")
    assert hourly_fetches == 2
    assert runs[2]["OLD5D-USDT-SWAP"] == ("lit", 1.0)
    top_warning_live.reset_history_cache()


async def test_reference_high_binance_blocks_partial_low30_fallback():
    class FakeDB:
        async def fetch(self, sql, *args, **kwargs):
            if sql == reference_high.LOW30_BINANCE_HOURLY_HIGHS_SQL:
                return [
                    {
                        "symbol": "SHORT5H-USDT-SWAP",
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(hours=4),
                        "high_since_low": 2.5,
                        "high_at": NOW - timedelta(hours=2),
                        "low_hours": 5,
                        "onboard_at": NOW - timedelta(days=90),
                    },
                    {
                        "symbol": "FULL720H-USDT-SWAP",
                        "low30": 1.0,
                        "low30_at": NOW - timedelta(days=10),
                        "high_since_low": 2.5,
                        "high_at": NOW - timedelta(hours=2),
                        "low_hours": 720,
                        "onboard_at": NOW - timedelta(days=90),
                    },
                ]
            if sql == reference_high.LOW30_MINUTE_HIGHS_SQL:
                return [
                    {
                        "symbol": "MINUTESONLY-USDT-SWAP",
                        "low": 1.0,
                        "low_at": NOW - timedelta(minutes=30),
                        "high_all": 3.0,
                        "high_all_at": NOW - timedelta(minutes=10),
                        "high_since_min_low": 3.0,
                        "high_since_min_low_at": NOW - timedelta(minutes=10),
                    }
                ]
            raise AssertionError(f"Unexpected SQL: {sql}")

    refs = await reference_high.read_low30_highs(FakeDB(), NOW, venue="binance")
    assert "SHORT5H-USDT-SWAP" not in refs
    assert "MINUTESONLY-USDT-SWAP" not in refs
    assert "FULL720H-USDT-SWAP" in refs
    assert refs["FULL720H-USDT-SWAP"].high == pytest.approx(2.5)


async def test_fresh_start_rule_jobs_zero_and_five_hours_no_false_signals():
    # 1. phase_hourly on 5h of data: status='insufficient', phase=None, zero cycles.
    t0 = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
    bars_5h = [
        {
            "symbol": "ABC-USDT-SWAP",
            "hour": t0 + timedelta(hours=i),
            "close": 1.0 + 0.5 * i,
            "high": 1.1 + 0.5 * i,
            "low": 0.9 + 0.5 * i,
            "volume_usd": 500_000.0,
            "oi_usd": 1_000_000.0,
            "account_ls_last": 1.1,
            "top_position_ls_last": 1.0,
            "funding_last": 0.0001,
            "funding_avg": 0.0001,
        }
        for i in range(5)
    ]
    ph_rows = list(phase_hourly.evaluate(bars_5h, start=t0))
    assert len(ph_rows) == 5
    assert all(r.status == "insufficient" and r.phase is None for r in ph_rows)
    assert list(phase_hourly.hourly_cycles("ABC-USDT-SWAP", ph_rows)) == []

    # 2. cycle_detector on 5h of data: base30 is None -> rocket_fade cannot fire.
    detected = list(cycle_detector.detect("ABC-USDT-SWAP", bars_5h))
    assert all(c.base30 is None for c in detected)
    assert cycle_watch.qualifies_rocket(None, 3.0, 2.0, 100.0) is False

    # 3. cycle_watch T1/T3 gated when vol_p0 is None on Binance (<100h pre-start).
    t3_bars = [
        {
            "hour": t0 + timedelta(hours=h),
            "high": 2.0 if h == 1 else 1.9,
            "low": 1.85,
            "close": 1.9,
            "oi_usd": 190_000.0,
            "funding_avg": 0.0001,
            "funding_minutes": 60,
            "account_ls_last": 0.9,
            "basis_avg": 0.0,
            "short_liq_usd": 100.0,
            "long_liq_usd": 50.0,
            "volume_usd": 5_000_000.0,
        }
        for h in range(15)
    ]
    res_bn = cycle_watch.evaluate_squeeze_phase(
        t3_bars,
        t0,
        t0 + timedelta(hours=14),
        now=t0 + timedelta(hours=14, minutes=30),
        start_price=1.0,
        vol_p0=None,
        require_vol_p0_for_t3=True,
    )
    assert res_bn["top_type"] is None

    # 4. top_watch on 5h: baseline hourly_volume is None (<120h) -> emits nothing.
    min_rows = [
        {
            "symbol": "ABC-USDT-SWAP",
            "time": t0 + timedelta(minutes=i),
            "price_close": 2.0,
            "price_low": 1.9,
            "price_high": 2.1,
            "volume_usd": 1_000_000.0,
            "short_liq_usd": 100_000.0,
            "long_liq_usd": 1_000.0,
            "buy_volume_usd": 400_000.0,
            "sell_volume_usd": 600_000.0,
            "obi_10bps": -0.2,
        }
        for i in range(60)
    ]
    ep, sig = top_watch.evaluate(
        min_rows, {"low24": 1.0, "hourly_volume": None}, None, None
    )
    assert ep is None and sig is None

    # 5. rolling.rolling on 5h: 6h/24h/72h sums INCOMPLETE, endpoints ENDPOINT_MISSING,
    #    funding_percentile_7d INSUFFICIENT_HISTORY.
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

    # 6. case_anchors on empty pool -> returns None.
    assert (
        case_anchors.score_query(
            side="long",
            symbol="ABC-USDT-SWAP",
            cycle_id=1,
            query_hour=t0,
            query_features={"rise": 0.25, "lhrs": 1.0, "oi_chg": 0.2, "fund_bps": -5.0},
            pool_anchors=[],
            query_time=NOW,
        )
        is None
    )

    # 7. slots.run_slots_db_tick & cycle_watch.run on empty DB -> zero exceptions.
    class EmptyDB:
        async def execute(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            return None

    slot_res = await slots.run_slots_db_tick(EmptyDB(), NOW, state={})
    assert slot_res["slots"] == []
    assert slot_res["total_candidates"] == 0
    await cycle_watch.run(EmptyDB(), NOW, state={}, venue="binance")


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

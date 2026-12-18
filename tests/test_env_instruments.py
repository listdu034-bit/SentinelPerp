"""Tests for per-env OKX instrument catalog and tradable candidate pool filtering."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
from backend.config.key_store import KeyStore
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_client import OkxUnavailable
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.trading import executor

UTC = timezone.utc
T0 = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)


def _settings_obj(tmp_path: Path):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://www.okx.com",
        jev_config=lambda: None,
    )


def _save_okx_key(tmp_path: Path, env: str, uid: str = "123456"):
    store = ExchangeKeyStore(KeyStore(tmp_path))
    record = SavedExchangeKeys(
        keys={
            "api_key": f"k-{env}",
            "secret_key": f"s-{env}",
            "passphrase": f"p-{env}",
        },
        perm="read_only,trade",
        ip="203.0.113.9",
        label=f"lbl-{env}",
        uid=uid,
        saved_at=T0,
    )
    store.save("okx", env, record)
    return record


def _slot(idx: int, symbol: str, direction: str = "long") -> slots.ActiveSlot:
    return slots.ActiveSlot(
        event_id=0,
        slot_index=idx,
        symbol=symbol,
        direction=direction,
        entered_at=T0 - timedelta(hours=1),
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.5 - 0.01 * idx,
        price_at_enter=1.0,
        current_price=1.02,
        snapshot={"vol_24h_usd": 5_000_000.0},
    )


async def test_per_env_catalog_isolates_demo_and_live_and_caches_1h(
    tmp_path: Path, monkeypatch
):
    trader = executor.DemoTrader(_settings_obj(tmp_path))
    monkeypatch.setattr(executor, "_update", lambda db, tid, **kw: asyncio.sleep(0))

    demo_inst_calls = 0
    live_inst_calls = 0
    demo_orders: list[tuple] = []
    live_orders: list[tuple] = []

    class DemoClient:
        async def instruments(self):
            nonlocal demo_inst_calls
            demo_inst_calls += 1
            return [
                {
                    "instId": "SHARED-USDT-SWAP",
                    "state": "live",
                    "ctVal": "10",
                    "lotSz": "1",
                    "minSz": "1",
                    "tickSz": "0.01",
                }
            ]

        async def ticker(self, sym):
            return {"last": "10"}

        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def positions(self):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def place_order(self, *args):
            demo_orders.append(args)
            return {"ordId": "demo-1"}

        async def order(self, sym, cl_ord_id):
            return None

    class LiveClient:
        async def instruments(self):
            nonlocal live_inst_calls
            live_inst_calls += 1
            return [
                {
                    "instId": "SHARED-USDT-SWAP",
                    "state": "live",
                    "ctVal": "1",
                    "lotSz": "1",
                    "minSz": "1",
                    "tickSz": "0.01",
                },
                {
                    "instId": "LIVEONLY-USDT-SWAP",
                    "state": "live",
                    "ctVal": "1",
                    "lotSz": "1",
                    "minSz": "1",
                    "tickSz": "0.01",
                },
            ]

        async def ticker(self, sym):
            return {"last": "10"}

        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def positions(self):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def place_order(self, *args):
            live_orders.append(args)
            return {"ordId": "live-1"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            return None

        async def fetchrow(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            return []

    fake_db = FakeDB()
    demo_settings = {"pct": Decimal("0.10")}
    live_settings = {
        "pct": Decimal("0.05"),
        "max_notional_usdt": Decimal("100"),
        "auto_leverage": 1,
    }

    # 1) Demo order populates ONLY demo catalog (ctVal=10 -> 100 USDT / 100 = 1 ct).
    ok_demo = await trader._submit(
        fake_db,
        DemoClient(),
        demo_settings,
        1,
        "SHARED-USDT-SWAP",
        "long",
        "cl-demo-1",
        T0,
        sl_only=True,
        env="demo",
    )
    assert ok_demo is True
    assert demo_inst_calls == 1
    assert live_inst_calls == 0
    assert demo_orders[0][3] == Decimal("1")

    # 2) Live order on LIVEONLY MUST fetch live instruments (not reuse demo catalog)
    #    and use live ctVal=1 (50 USDT / 10 = 5 cts).
    ok_live1 = await trader._submit(
        fake_db,
        LiveClient(),
        live_settings,
        2,
        "LIVEONLY-USDT-SWAP",
        "long",
        "cl-live-1",
        T0,
        sl_only=True,
        env="live",
    )
    assert ok_live1 is True
    assert live_inst_calls == 1
    assert live_orders[0][3] == Decimal("5")

    # 3) Second live order on SHARED uses cached live ctVal=1 (5 cts, NOT demo ctVal=10)
    #    and does NOT call live instruments() again within 1h.
    ok_live2 = await trader._submit(
        fake_db,
        LiveClient(),
        live_settings,
        3,
        "SHARED-USDT-SWAP",
        "long",
        "cl-live-2",
        T0,
        sl_only=True,
        env="live",
    )
    assert ok_live2 is True
    assert live_inst_calls == 1
    assert live_orders[1][3] == Decimal("5")


async def test_tradable_symbols_caches_1h_filters_state_and_fails_open(
    tmp_path: Path, monkeypatch, caplog
):
    trader = executor.DemoTrader(_settings_obj(tmp_path))

    # 1) No saved key -> fails open (None) and warns only once per hour.
    with caplog.at_level("WARNING", logger=executor.log.name):
        assert await trader.tradable_symbols(None, "demo") is None
        assert await trader.tradable_symbols(None, "demo") is None
    demo_warns = [r for r in caplog.records if "tradable_symbols(demo)" in r.message]
    assert len(demo_warns) == 1

    # 2) Saved key + failing client -> fails open (None) and warns only once per hour.
    _save_okx_key(tmp_path, "live", uid="999")
    err_calls = 0

    class FailingClient:
        async def instruments(self):
            nonlocal err_calls
            err_calls += 1
            raise OkxUnavailable("boom")

    monkeypatch.setattr(trader, "_client_for", lambda saved, env: FailingClient())
    caplog.clear()
    with caplog.at_level("WARNING", logger=executor.log.name):
        assert await trader.tradable_symbols(None, "live") is None
        assert await trader.tradable_symbols(None, "live") is None
    assert err_calls == 2
    live_warns = [r for r in caplog.records if "tradable_symbols(live)" in r.message]
    assert len(live_warns) == 1

    # 3) Healthy client -> returns only state=='live' instIds and caches for 1h.
    ok_calls = 0

    class OkClient:
        async def instruments(self):
            nonlocal ok_calls
            ok_calls += 1
            return [
                {"instId": "BTC-USDT-SWAP", "state": "live"},
                {"instId": "AAA-USDT-SWAP", "state": "live"},
                {"instId": "SUSP-USDT-SWAP", "state": "suspend"},
            ]

    monkeypatch.setattr(trader, "_client_for", lambda saved, env: OkClient())
    syms1 = await trader.tradable_symbols(None, "live")
    syms2 = await trader.tradable_symbols(None, "live")
    assert syms1 == {"BTC-USDT-SWAP", "AAA-USDT-SWAP"}
    assert syms2 == syms1
    assert ok_calls == 1


async def test_filter_before_cap_12_and_api_preserves_jev_visible_and_not_listed():
    # 15 candidates: #1 (MON) and #5 (MMT) are NOT listed; #2..#4, #6..#15 are listed.
    pool = []
    for idx in range(1, 16):
        sym = (
            "MON-USDT-SWAP"
            if idx == 1
            else ("MMT-USDT-SWAP" if idx == 5 else f"C{idx:02d}-USDT-SWAP")
        )
        pool.append(_slot(idx, sym))

    tradable = {f"C{idx:02d}-USDT-SWAP" for idx in range(1, 16)}
    jev_cands, vis_keys, not_listed_syms = slots.filter_jev_candidates(pool, tradable)
    # Filter happens BEFORE cap=12 -> C13 and C14 move into top-12; C15 stays outside.
    assert len(jev_cands) == 12
    assert [s.symbol for s in jev_cands] == [
        "C02-USDT-SWAP",
        "C03-USDT-SWAP",
        "C04-USDT-SWAP",
        "C06-USDT-SWAP",
        "C07-USDT-SWAP",
        "C08-USDT-SWAP",
        "C09-USDT-SWAP",
        "C10-USDT-SWAP",
        "C11-USDT-SWAP",
        "C12-USDT-SWAP",
        "C13-USDT-SWAP",
        "C14-USDT-SWAP",
    ]
    assert not_listed_syms == {"MON-USDT-SWAP", "MMT-USDT-SWAP"}

    class FakeRedis:
        def __init__(self) -> None:
            self.store: dict[str, str] = {}

        async def get(self, key: str):
            return self.store.get(key)

        async def set(self, key: str, val: str, ex: int | None = None):
            self.store[key] = val

    class FakeDB:
        async def fetchrow(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            return []

    redis = FakeRedis()
    await slots.publish_slots_redis(
        redis,
        pool,
        updated_at=T0,
        visible_keys=vis_keys,
        not_listed_env="demo",
        not_listed_symbols=not_listed_syms,
    )

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: redis

    resp = TestClient(app).get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_candidates"] == 15
    by_sym = {row["symbol"]: row for row in body["slots"]}
    # Unlisted rows stay in payload with jev_visible=False and not_listed='demo'.
    assert by_sym["MON-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["MON-USDT-SWAP"]["not_listed"] == "demo"
    assert by_sym["MMT-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["MMT-USDT-SWAP"]["not_listed"] == "demo"
    # C13 & C14 promoted into Jev top-12 -> jev_visible=True.
    assert by_sym["C13-USDT-SWAP"]["jev_visible"] is True
    assert by_sym["C13-USDT-SWAP"]["not_listed"] is None
    assert by_sym["C14-USDT-SWAP"]["jev_visible"] is True
    assert by_sym["C14-USDT-SWAP"]["not_listed"] is None
    # C15 is beyond filtered cap 12 -> jev_visible=False, not_listed=None.
    assert by_sym["C15-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["C15-USDT-SWAP"]["not_listed"] is None


@pytest.mark.parametrize(
    ("live_armed", "demo_armed", "tradable_return", "expected_env", "expected_len"),
    [
        (False, False, {"C02-USDT-SWAP"}, None, 12),
        (False, True, {f"C{i:02d}-USDT-SWAP" for i in range(2, 16)}, "demo", 12),
        (True, True, {f"C{i:02d}-USDT-SWAP" for i in range(2, 16)}, "live", 12),
        (True, False, None, "live", 12),
    ],
)
async def test_runtime_env_precedence_shadow_unfiltered_and_fail_open(
    monkeypatch,
    live_armed: bool,
    demo_armed: bool,
    tradable_return: set[str] | None,
    expected_env: str | None,
    expected_len: int,
):
    tradable_calls: list[str] = []
    chosen_pools: list[list[str]] = []
    recorded_pools: list[list[str]] = []
    redis_store: dict[str, str] = {}

    class FakeRedis:
        async def set(self, key: str, val: str, ex: int | None = None):
            redis_store[key] = val

    class FakeDB:
        async def fetch(self, sql, *args):
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql and "env = 'live'" in sql:
                return {"jev_enabled": live_armed}
            if "FROM trade_bot_settings" in sql and "env = 'demo'" in sql:
                return {"jev_enabled": demo_armed}
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(self, slot_list, *, open_positions_count, now):
            chosen_pools.append([s.symbol for s in slot_list])
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    pool_15 = [_slot(1, "MON-USDT-SWAP")] + [
        _slot(i, f"C{i:02d}-USDT-SWAP") for i in range(2, 16)
    ]

    async def fake_tradable(db, env):
        tradable_calls.append(env)
        return tradable_return

    async def fake_tick_jev(pool, *, decision_id=None, env="demo"):
        return None

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": pool_15,
            "updated_at": now,
            "sample_n": 0,
            "short_sample_n": 0,
            "membership_changed": True,
        }

    async def fake_rec(db, *, decided_at, trigger_reason, slots, result):
        recorded_pools.append([s.symbol for s in slots])
        return 1, [], []

    async def _noop(val):
        return val

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = FakeRedis()
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(
        tradable_symbols=fake_tradable, tick_jev=fake_tick_jev
    )

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_rec)

    await runtime.pick_slots_tick()

    if expected_env is None:
        assert tradable_calls == []
    else:
        assert tradable_calls == [expected_env]

    assert len(chosen_pools) == 1 and len(chosen_pools[0]) == expected_len
    # Jev and baseline decision recording receive the exact same capped list.
    assert chosen_pools == recorded_pools

    snap = json.loads(redis_store[slots.PICK_SLOTS_REDIS_KEY])
    mon = next(row for row in snap["slots"] if row["symbol"] == "MON-USDT-SWAP")
    if expected_env is not None and tradable_return is not None:
        assert "MON-USDT-SWAP" not in chosen_pools[0]
        assert "C13-USDT-SWAP" in chosen_pools[0]
        assert mon["jev_visible"] is False
        assert mon["not_listed"] == expected_env
    else:
        assert "MON-USDT-SWAP" in chosen_pools[0]
        assert mon["jev_visible"] is True
        assert mon["not_listed"] is None


async def test_filtered_churn_guard_ignores_unlisted_entry_and_triggers_on_tradable(
    monkeypatch,
):
    choose_calls: list[list[str]] = []
    tick_slots: dict[str, list[slots.ActiveSlot]] = {
        "current": [_slot(1, "AAA-USDT-SWAP"), _slot(2, "BBB-USDT-SWAP")]
    }

    class FakeDB:
        async def fetch(self, sql, *args):
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql and "env = 'live'" in sql:
                return {"jev_enabled": True}
            if "FROM trade_bot_settings" in sql and "env = 'demo'" in sql:
                return {"jev_enabled": False}
            # 5m ago (>= 3m churn guard, < 15m periodic) so only slot_change fires.
            return {"decided_at": datetime.now(UTC) - timedelta(minutes=5)}

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(self, slot_list, *, open_positions_count, now):
            choose_calls.append([s.symbol for s in slot_list])
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    async def fake_tradable(db, env):
        return {"AAA-USDT-SWAP", "BBB-USDT-SWAP", "CCC-USDT-SWAP"}

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": tick_slots["current"],
            "updated_at": now,
            "sample_n": 0,
            "short_sample_n": 0,
            "membership_changed": True,
        }

    async def _noop(val):
        return val

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {
        "prev_jev_top_keys": {("AAA-USDT-SWAP", "long"), ("BBB-USDT-SWAP", "long")}
    }
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(
        tradable_symbols=fake_tradable, tick_jev=lambda *a, **kw: _noop(None)
    )

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", lambda db, **kw: _noop((1, [], [])))

    # Tick 1: unlisted MON enters at #1, filtered top-12 stays {AAA, BBB} -> NO call!
    tick_slots["current"] = [
        _slot(1, "MON-USDT-SWAP"),
        _slot(2, "AAA-USDT-SWAP"),
        _slot(3, "BBB-USDT-SWAP"),
    ]
    await runtime.pick_slots_tick()
    assert choose_calls == []

    # Tick 2: tradable CCC enters filtered top-12 -> triggers chooser!
    tick_slots["current"] = [
        _slot(1, "MON-USDT-SWAP"),
        _slot(2, "AAA-USDT-SWAP"),
        _slot(3, "BBB-USDT-SWAP"),
        _slot(4, "CCC-USDT-SWAP"),
    ]
    await runtime.pick_slots_tick()
    assert choose_calls == [["AAA-USDT-SWAP", "BBB-USDT-SWAP", "CCC-USDT-SWAP"]]

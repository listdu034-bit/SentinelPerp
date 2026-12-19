"""Tests for excluding held live symbols from Jev candidate selection."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.trading import executor

T0 = datetime(2026, 12, 19, 9, 0, tzinfo=UTC)


def _slot(rank: int, symbol: str, direction: str = "long") -> slots.ActiveSlot:
    return slots.ActiveSlot(
        event_id=rank,
        slot_index=rank,
        symbol=symbol,
        direction=direction,
        entered_at=T0 - timedelta(minutes=20),
        enter_reason="s1_slow" if direction == "long" else "t4_long_crowd",
        rule_tier=1,
        rule_sources=["s1_slow" if direction == "long" else "t4_long_crowd"],
        rule_tags=[
            slots.S1_RULE_TAG if direction == "long" else slots.T4_SHORT_RULE_TAG
        ],
        strength=2.0 - rank * 0.05,
        price_at_enter=1.0,
        current_price=1.02,
        source="feature",
    )


async def test_held_excluded_before_cap_12_and_api_held_flag():
    # 13 candidates: #1 is held MON, #2..#13 are C02..C13.
    pool = [_slot(1, "MON-USDT-SWAP")] + [
        _slot(idx, f"C{idx:02d}-USDT-SWAP") for idx in range(2, 14)
    ]

    # When nothing is held, first 12 (MON + C02..C12) are selected unchanged.
    base_cands, base_vis, base_unlisted = slots.filter_jev_candidates(pool, None)
    assert len(base_cands) == 12
    assert base_cands[0].symbol == "MON-USDT-SWAP"
    assert base_cands[-1].symbol == "C12-USDT-SWAP"
    assert ("MON-USDT-SWAP", "long") in base_vis
    assert base_unlisted == set()

    # With MON held, MON is excluded BEFORE the top-12 cap -> Jev gets C02..C13.
    held_set = {"MON-USDT-SWAP"}
    jev_cands, vis_keys, not_listed = slots.filter_jev_candidates(
        pool, None, exclude_symbols=held_set
    )
    assert len(jev_cands) == 12
    assert [s.symbol for s in jev_cands] == [
        f"C{idx:02d}-USDT-SWAP" for idx in range(2, 14)
    ]
    assert ("MON-USDT-SWAP", "long") not in vis_keys
    assert ("C13-USDT-SWAP", "long") in vis_keys
    assert not_listed == set()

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
        held_symbols=held_set,
    )

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: redis

    resp = TestClient(app).get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_candidates"] == 13
    by_sym = {row["symbol"]: row for row in body["slots"]}
    assert by_sym["MON-USDT-SWAP"]["held"] is True
    assert by_sym["MON-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["MON-USDT-SWAP"]["not_listed"] is None
    for idx in range(2, 14):
        sym = f"C{idx:02d}-USDT-SWAP"
        assert by_sym[sym]["held"] is False
        assert by_sym[sym]["jev_visible"] is True


async def test_runtime_excludes_held_for_all_arms_and_uses_known_okx_positions(
    monkeypatch,
):
    chosen_lists: list[list[str]] = []
    recorded_lists: list[list[str]] = []
    redis_store: dict[str, str] = {}

    class FakeRedis:
        async def set(self, key: str, val: str, ex: int | None = None):
            redis_store[key] = val

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                return [{"symbol": "MON-USDT-SWAP", "side": "long"}]
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": True, "jev_max_positions": 5}
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            chosen_lists.append([s.symbol for s in slot_list])
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    pool = [
        _slot(1, "MON-USDT-SWAP"),
        _slot(2, "SOL-USDT-SWAP"),
        _slot(3, "AAA-USDT-SWAP"),
        _slot(4, "BBB-USDT-SWAP"),
    ]

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": pool,
            "updated_at": now,
            "sample_n": 10,
            "short_sample_n": 0,
            "membership_changed": True,
        }

    async def fake_record(db, *, decided_at, trigger_reason, slots, result):
        recorded_lists.append([s.symbol for s in slots])
        rule2 = chooser.rule_top2_baseline(slots)
        rand2 = chooser.deterministic_random_top2(slots, 1)
        assert all(p.symbol not in {"MON-USDT-SWAP", "SOL-USDT-SWAP"} for p in rule2)
        assert all(p.symbol not in {"MON-USDT-SWAP", "SOL-USDT-SWAP"} for p in rand2)
        return 11, rand2, rule2

    async def _noop(val):
        return val

    trader = executor.AutoTrader(SimpleNamespace())
    trader._remember_open_positions(
        [{"inst_id": "SOL-USDT-SWAP", "side": "long", "size": 5.0}]
    )
    assert trader.known_open_position_symbols() == {"SOL-USDT-SWAP"}

    async def fake_tradable(db, env):
        return {"MON-USDT-SWAP", "SOL-USDT-SWAP", "AAA-USDT-SWAP", "BBB-USDT-SWAP"}

    async def fake_tick_jev(pool_arg, *, decision_id=None):
        return None

    trader.tradable_symbols = fake_tradable
    trader.tick_jev = fake_tick_jev

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = FakeRedis()
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = trader

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", lambda db, s, n: _noop({}))
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_record)

    await runtime.pick_slots_tick()

    assert chosen_lists == [["AAA-USDT-SWAP", "BBB-USDT-SWAP"]]
    assert recorded_lists == chosen_lists
    snap = json.loads(redis_store[slots.PICK_SLOTS_REDIS_KEY])
    by_sym = {row["symbol"]: row for row in snap["slots"]}
    assert by_sym["MON-USDT-SWAP"]["held"] is True
    assert by_sym["MON-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["SOL-USDT-SWAP"]["held"] is True
    assert by_sym["SOL-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["AAA-USDT-SWAP"]["held"] is False
    assert by_sym["AAA-USDT-SWAP"]["jev_visible"] is True
    assert by_sym["BBB-USDT-SWAP"]["held"] is False
    assert by_sym["BBB-USDT-SWAP"]["jev_visible"] is True

    # Cached OKX position snapshot expires cleanly after TTL.
    trader.last_open_positions_until = 0.0
    assert trader.known_open_position_symbols() == set()


async def test_runtime_held_transitions_trigger_redecision_and_respect_3min_guard(
    monkeypatch,
):
    triggers_seen: list[tuple[str, list[str]]] = []
    state = {
        "open_rows": [],
        "pool": [_slot(1, "MON-USDT-SWAP"), _slot(2, "AAA-USDT-SWAP")],
        "last_decided_age_min": 5,
        "tick_membership_changed": False,
    }

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                return list(state["open_rows"])
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": False, "jev_max_positions": 5}
            return {
                "decided_at": datetime.now(UTC)
                - timedelta(minutes=state["last_decided_age_min"])
            }

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": list(state_box["pool"]),
            "updated_at": now,
            "sample_n": 10,
            "short_sample_n": 0,
            "membership_changed": state_box["tick_membership_changed"],
        }

    state_box = state

    async def fake_record(db, *, decided_at, trigger_reason, slots, result):
        triggers_seen.append((trigger_reason, [s.symbol for s in slots]))
        return 1, [], []

    async def _noop(val):
        return val

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(tick_jev=lambda *a, **kw: _noop(None))

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", lambda db, s, n: _noop({}))
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_record)

    # 1) Nothing held and no membership change -> no trigger.
    await runtime.pick_slots_tick()
    await runtime.pick_slots_tick()
    assert triggers_seen == []

    # 2) MON becomes held -> held coin leaves Jev list -> triggers re-decision on [AAA].
    state["open_rows"] = [{"symbol": "MON-USDT-SWAP", "side": "long"}]
    await runtime.pick_slots_tick()
    assert triggers_seen == [("slot_change", ["AAA-USDT-SWAP"])]

    # 3) Steady state with MON still held -> no trigger.
    await runtime.pick_slots_tick()
    assert len(triggers_seen) == 1

    # 4) MON closes (even when MON left pool and no new candidate enters) ->
    # held set shrinks -> triggers re-decision!
    state["open_rows"] = []
    state["pool"] = [_slot(1, "AAA-USDT-SWAP")]
    await runtime.pick_slots_tick()
    assert triggers_seen[-1] == ("slot_change", ["AAA-USDT-SWAP"])

    # 5) 3-min guard still blocks rapid re-decision when a position closes < 3m later.
    state["open_rows"] = [{"symbol": "AAA-USDT-SWAP", "side": "long"}]
    state["last_decided_age_min"] = 1
    await runtime.pick_slots_tick()
    assert len(triggers_seen) == 2
    state["open_rows"] = []
    await runtime.pick_slots_tick()
    assert len(triggers_seen) == 2

"""Tests for unlimited candidate pool replacing the 8-slot pool (decision 42)."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import exchange as exchange_route
from backend.api.routes import picks as picks_route
from backend.features import runtime as rt
from backend.library import case_anchors, rules_registry
from backend.opportunities import chooser, common, exit_signals, slots
from backend.trading import executor

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
UTC = timezone.utc
T0 = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)


def _minute(
    stamp: datetime,
    *,
    price: float = 1.0,
    funding: float = 0.0001,
    ls: float = 0.85,
    tp: float = 1.0,
    oi: float = 5_000_000.0,
) -> dict:
    return {
        "time": stamp,
        "price": price,
        "funding": funding,
        "ls": ls,
        "tp": tp,
        "oi": oi,
    }


def _long_cand(
    symbol: str,
    *,
    tier: int = 1,
    rise: float = 0.15,
    first_at: datetime | None = None,
    strength: float = 1.0,
    price: float = 1.0,
) -> slots.SlotCandidate:
    rule = "s1_slow" if tier == 1 else "s4_build"
    tag = slots.S1_RULE_TAG if tier == 1 else slots.S4_RULE_TAG
    fa = first_at or (T0 - timedelta(hours=2))
    return slots.SlotCandidate(
        symbol=symbol,
        direction="long",
        rule_tier=tier,
        rule_sources=[rule],
        rule_tags=[tag],
        strength=strength,
        price=price,
        vol_24h=5_000_000.0,
        rise_so_far=rise,
        first_at=fa,
        source="feature",
        snapshot={"source": "feature", "rise_so_far": rise, "price_at": price * 0.9},
    )


def _short_cand(
    symbol: str,
    *,
    first_at: datetime | None = None,
    source: slots.SlotSource = "feature",
    strength: float = 0.07,
    price: float = 0.90,
) -> slots.SlotCandidate:
    fa = first_at or (T0 - timedelta(minutes=25))
    return slots.SlotCandidate(
        symbol=symbol,
        direction="short",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=strength,
        price=price,
        vol_24h=5_000_000.0,
        rise_so_far=0.40,
        first_at=fa,
        source=source,
        snapshot={
            "source": source,
            "ref_high": 1.0,
            "stop": 1.0,
            "price_at": 0.92,
        },
    )


async def test_unlimited_pool_15_candidates_jev_visible_and_api_contract():
    # 15 candidates: 2 T4 'both', 4 T4 feature, 5 Tier-1 S1 longs, 4 Tier-2 S4 longs.
    shorts = [
        _short_cand(f"TB{i}-USDT-SWAP", source="both", first_at=T0 - timedelta(m))
        for i, m in enumerate((1, 2), start=1)
    ] + [
        _short_cand(f"TF{i}-USDT-SWAP", source="feature", first_at=T0 - timedelta(m))
        for i, m in enumerate((3, 4, 5, 6), start=1)
    ]
    longs = [
        _long_cand(
            f"S1{i}-USDT-SWAP",
            tier=1,
            rise=0.05 * i,
            first_at=T0 - timedelta(hours=3, minutes=i),
        )
        for i in range(1, 6)
    ] + [
        _long_cand(
            f"S4{i}-USDT-SWAP",
            tier=2,
            rise=0.08 * i,
            first_at=T0 - timedelta(hours=1, minutes=i),
        )
        for i in range(1, 5)
    ]
    assert len(shorts) + len(longs) == 15

    # Tick 1: 2-minute confirmation builds streaks, 0 confirmed.
    conf1, streaks1 = slots.confirm_candidate_pool({}, longs, shorts, now=T0)
    assert conf1 == []
    assert len(streaks1) == 15

    # Tick 2: ALL 15 confirm (no 8-slot cap, no 4-short cap).
    t1 = T0 + timedelta(minutes=1)
    conf2, streaks2 = slots.confirm_candidate_pool(streaks1, longs, shorts, now=t1)
    assert len(conf2) == 15
    assert [s.slot_index for s in conf2] == list(range(1, 16))
    assert len(streaks2) == 15
    # Priority order: T4 'both' first, then Tier-1 interleaved, then Tier-2 S4 last.
    assert [s.symbol for s in conf2[:2]] == ["TB1-USDT-SWAP", "TB2-USDT-SWAP"]
    assert all(s.rule_tier == 1 for s in conf2[2:11])
    assert all(s.rule_tier == 2 for s in conf2[11:])

    # Publish to Redis and read via GET /api/picks/slots.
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
    await slots.publish_slots_redis(redis, conf2, updated_at=t1)
    assert slots.PICK_SLOTS_REDIS_KEY == "opportunities:pick_slots:v5"

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: redis

    client = TestClient(app)
    resp = client.get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["max_slots"] is None
    assert body["max_short"] is None
    assert body["jev_pool_cap"] == 12
    assert body["total_candidates"] == 15
    assert len(body["slots"]) == 15
    assert [it["slot_index"] for it in body["slots"]] == list(range(1, 16))
    # jev_visible is True ONLY for first 12, False for 13..15.
    assert all(it["jev_visible"] is True for it in body["slots"][:12])
    assert all(it["jev_visible"] is False for it in body["slots"][12:])


def test_confirmation_dropout_resets_streak_and_entered_at_persists():
    rule_start = T0 - timedelta(hours=3, minutes=17)
    cand = _long_cand("AAA-USDT-SWAP", tier=1, first_at=rule_start)

    # Tick 1 -> streak=1, not confirmed
    c1, st1 = slots.confirm_candidate_pool({}, [cand], [], now=T0)
    assert c1 == []
    assert st1 == {("AAA-USDT-SWAP", "long"): 1}

    # Tick 2 -> confirmed, entered_at uses persisted rule first_at (not now!)
    c2, st2 = slots.confirm_candidate_pool(
        st1, [cand], [], now=T0 + timedelta(minutes=1)
    )
    assert len(c2) == 1
    assert c2[0].entered_at == rule_start

    # Tick 3 -> candidate drops out, streak clears
    c3, st3 = slots.confirm_candidate_pool(st2, [], [], now=T0 + timedelta(minutes=2))
    assert c3 == []
    assert st3 == {}

    # Tick 4 -> candidate returns: needs 2 fresh ticks again, still keeps rule_start
    c4, st4 = slots.confirm_candidate_pool(
        st3, [cand], [], now=T0 + timedelta(minutes=3)
    )
    assert c4 == []
    c5, _ = slots.confirm_candidate_pool(st4, [cand], [], now=T0 + timedelta(minutes=4))
    assert len(c5) == 1
    assert c5[0].entered_at == rule_start


def test_redis_miss_returns_empty_without_db_fallback_and_removed_routes_404():
    queries: list[str] = []

    class EmptyRedis:
        async def get(self, key: str):
            return None

        async def set(self, key: str, val: str, ex: int | None = None):
            return None

    class RecordingDB:
        async def fetchrow(self, sql, *args):
            queries.append(sql)
            return None

        async def fetch(self, sql, *args):
            queries.append(sql)
            return []

        async def fetchval(self, sql, *args):
            queries.append(sql)
            return 0

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: RecordingDB()
    app.dependency_overrides[get_redis] = lambda: EmptyRedis()

    client = TestClient(app)
    resp = client.get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["slots"] == []
    assert body["updated_at"] is None
    assert body["total_candidates"] == 0
    assert body["max_slots"] is None
    assert body["jev_pool_cap"] == 12
    assert not any("pick_slot_events" in q for q in queries)

    # Retired HTTP routes return 404.
    assert client.get("/api/picks/current").status_code == 404
    assert client.get("/api/picks/history").status_code == 404
    assert client.get("/api/picks/slot-journal").status_code == 404


async def test_chooser_cap_12_timeout_10s_wording_and_apples_to_apples_baselines():
    assert chooser.JEV_TIMEOUT_SECONDS == 10.0
    assert slots.JEV_POOL_CAP == 12

    # Build 15 slots where ranks 13..15 have artificially huge strength so we prove
    # rule_top2_baseline and random2 NEVER peek beyond the top-12 Jev-visible pool.
    pool = [
        slots.ActiveSlot(
            event_id=0,
            slot_index=i,
            symbol=f"C{i:02d}-USDT-SWAP",
            direction="long",
            entered_at=T0 - timedelta(hours=2),
            enter_reason="s1_slow" if i <= 12 else "s4_build",
            rule_tier=1 if i <= 12 else 2,
            rule_sources=["s1_slow" if i <= 12 else "s4_build"],
            rule_tags=[slots.S1_RULE_TAG if i <= 12 else slots.S4_RULE_TAG],
            strength=1.0 + 0.01 * (13 - i) if i <= 12 else 999.0,
            price_at_enter=1.0,
            current_price=1.02,
            snapshot={"rise_pct": 12.0},
        )
        for i in range(1, 16)
    ]

    req, _h, lookup = chooser.build_jev_request(pool, open_positions_count=0, now=T0)
    assert len(req["state"]["slots"]) == 12
    assert len(lookup) == 12
    assert "pnet_12" in req["questions"]
    assert "pnet_13" not in req["questions"]
    assert req["state"]["schema_version"] == "jev-v3"
    instr = req["questions"]["best"]["instructions"].lower()
    assert "candidates" in instr
    assert "8 slots" not in instr
    assert "among the slots" not in instr

    # record_jev_decision caps identically for slots_json, rule_top2, and random2.
    recorded: dict[str, object] = {}

    class FakeDB:
        async def fetchval(self, sql, *args):
            recorded["slots_json"] = json.loads(args[12])
            recorded["rule_top2_json"] = json.loads(args[14])
            return 501

        async def execute(self, sql, *args):
            recorded["random_json"] = json.loads(args[1])

    res = chooser.ChooserResult(
        chooser_kind="null",
        status="no_key",
        model_id=None,
        picks=[],
        request_json=req,
        input_hash="h",
    )
    _dec_id, rand2, rule2 = await chooser.record_jev_decision(
        FakeDB(),
        decided_at=T0,
        trigger_reason="periodic",
        slots=pool,
        result=res,
    )
    top12_syms = {f"C{i:02d}-USDT-SWAP" for i in range(1, 13)}
    slots_saved = recorded["slots_json"]
    assert isinstance(slots_saved, list) and len(slots_saved) == 12
    assert {row["symbol"] for row in slots_saved} == top12_syms
    assert all(p.symbol in top12_syms for p in rule2)
    assert all(p.symbol in top12_syms for p in rand2)


async def test_churn_guard_top12_only_dropout_silent_and_3min_debounce():
    # 1) should_run_chooser debounces slot_change by 3 minutes
    one = [
        slots.ActiveSlot(
            event_id=0,
            slot_index=1,
            symbol="AAA-USDT-SWAP",
            direction="long",
            entered_at=T0 - timedelta(hours=1),
            enter_reason="s1_slow",
            rule_tier=1,
            rule_sources=["s1_slow"],
            rule_tags=[slots.S1_RULE_TAG],
            strength=1.0,
            price_at_enter=1.0,
            current_price=1.0,
        )
    ]
    assert (
        chooser.should_run_chooser(
            slots=one,
            membership_changed=True,
            last_decided_at=T0 - timedelta(minutes=2, seconds=59),
            open_positions_count=0,
            now=T0,
        )
        is None
    )
    assert (
        chooser.should_run_chooser(
            slots=one,
            membership_changed=True,
            last_decided_at=T0 - timedelta(minutes=3),
            open_positions_count=0,
            now=T0,
        )
        == "slot_change"
    )
    # 15m periodic triggers when open_positions_count < max_positions (default 5)
    for open_n in (1, 2, 4):
        assert (
            chooser.should_run_chooser(
                slots=one,
                membership_changed=False,
                last_decided_at=T0 - timedelta(minutes=15),
                open_positions_count=open_n,
                now=T0,
            )
            == "periodic"
        )
    assert (
        chooser.should_run_chooser(
            slots=one,
            membership_changed=False,
            last_decided_at=T0 - timedelta(minutes=15),
            open_positions_count=5,
            now=T0,
        )
        is None
    )
    assert (
        chooser.should_run_chooser(
            slots=one,
            membership_changed=False,
            last_decided_at=T0 - timedelta(minutes=15),
            open_positions_count=2,
            max_positions=2,
            now=T0,
        )
        is None
    )

    # 2) run_slots_db_tick membership_changed: new top-12 entry -> True;
    #    drop-out -> False; rank 13+ churn -> False.
    syms_box: dict[str, list[str]] = {
        "active": [f"M{i:02d}-USDT-SWAP" for i in range(1, 15)]
    }

    class FakeTickDB:
        async def execute(self, sql, *args):
            return "OK"

        async def fetch(self, sql, *args):
            active = syms_box["active"]
            if "FROM cycle_type_events cte" in sql:
                return [
                    {
                        "symbol": s,
                        "cycle_id": idx,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": T0 - timedelta(hours=2, minutes=idx),
                        "price_at": 1.0,
                        "ref_high": 1.1,
                        "metrics": {},
                        "start_price": 0.9 - 0.005 * idx,
                    }
                    for idx, s in enumerate(active, start=1)
                ]
            if "FROM market_features_1m" in sql:
                return [
                    {"symbol": s, **_minute(T0 - timedelta(seconds=10), price=1.0)}
                    for s in active
                ]
            if "FROM feature_hourly" in sql:
                return [{"symbol": s, "vol_24h": 5_000_000.0} for s in active]
            return []

    state: dict = {
        "pending_streaks": {(s, "long"): 1 for s in syms_box["active"]},
    }
    res1 = await slots.run_slots_db_tick(FakeTickDB(), T0, state=state)
    assert res1["total_candidates"] == 14
    assert res1["membership_changed"] is True

    # Rank 14 drops out and is replaced by new rank 14 -> top-12 unchanged -> False!
    syms_box["active"] = [f"M{i:02d}-USDT-SWAP" for i in range(1, 14)] + [
        "M99-USDT-SWAP"
    ]
    state["pending_streaks"][("M99-USDT-SWAP", "long")] = 1
    res2 = await slots.run_slots_db_tick(FakeTickDB(), T0, state=state)
    assert res2["total_candidates"] == 14
    assert res2["membership_changed"] is False

    # Drop top-12 down to 10 (pure drop-out, no new entry) -> False!
    syms_box["active"] = [f"M{i:02d}-USDT-SWAP" for i in range(1, 11)]
    res3 = await slots.run_slots_db_tick(FakeTickDB(), T0, state=state)
    assert res3["total_candidates"] == 10
    assert res3["membership_changed"] is False

    # New candidate enters top-12 -> True!
    syms_box["active"] = [f"M{i:02d}-USDT-SWAP" for i in range(1, 11)] + [
        "NEW1-USDT-SWAP"
    ]
    state["pending_streaks"][("NEW1-USDT-SWAP", "long")] = 1
    res4 = await slots.run_slots_db_tick(FakeTickDB(), T0, state=state)
    assert res4["total_candidates"] == 11
    assert res4["membership_changed"] is True


async def test_runtime_obs_syms_drops_pick_slot_events_and_caps_jev_to_12(monkeypatch):
    seen_queries: list[str] = []
    seen_obs: list[list[str]] = []
    seen_jev_len: list[int] = []
    seen_rec_len: list[int] = []

    class FakeDB:
        async def fetch(self, sql, *args):
            seen_queries.append(sql)
            if "FROM trade_bot_trades" in sql:
                return [{"env": "demo", "symbol": "AUTO1-USDT-SWAP", "side": "long"}]
            if "FROM jev_decisions" in sql:
                return [
                    {
                        "picks": json.dumps(
                            [{"symbol": "SHAD1-USDT-SWAP", "direction": "long"}]
                        ),
                        "random_picks": "[]",
                        "rule_top2_picks": "[]",
                    }
                ]
            return []

        async def fetchrow(self, sql, *args):
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            seen_jev_len.append(len(slot_list))
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    fifteen = [
        slots.ActiveSlot(
            event_id=0,
            slot_index=i,
            symbol=f"P{i:02d}-USDT-SWAP",
            direction="long",
            entered_at=T0 - timedelta(hours=1),
            enter_reason="s1_slow",
            rule_tier=1,
            rule_sources=["s1_slow"],
            rule_tags=[slots.S1_RULE_TAG],
            strength=1.0,
            price_at_enter=1.0,
            current_price=1.0,
        )
        for i in range(1, 16)
    ]

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(tick_jev=lambda *a, **kw: asyncio.sleep(0))

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": fifteen,
            "updated_at": now,
            "sample_n": 0,
            "short_sample_n": 0,
            "membership_changed": True,
        }

    async def fake_eval(db, syms, now):
        seen_obs.append(sorted(syms))
        return {}

    async def fake_rec(db, *, decided_at, trigger_reason, slots, result):
        seen_rec_len.append(len(slots))
        return 1, [], []

    async def _noop(val):
        return val

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", fake_eval)
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, x: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_rec)

    await runtime.pick_slots_tick()
    assert not any("pick_slot_events" in q for q in seen_queries)
    assert seen_obs == [["AUTO1-USDT-SWAP", "SHAD1-USDT-SWAP"]]
    assert seen_jev_len == [12]
    assert seen_rec_len == [12]


def test_rules_registry_candidate_pool_copy_banner_and_archived_x2():
    from backend.opportunities.cycle_watch_read import (
        PaperShortGroup,
        PaperShortSummary,
        RocketTally,
    )

    ps = PaperShortSummary(
        groups=[
            PaperShortGroup(key="t4", label="T4"),
            PaperShortGroup(key="t2_e1a", label="T2"),
            PaperShortGroup(key="t2_e1b", label="T2b"),
        ]
    )
    tally = RocketTally(
        n=0,
        scored=0,
        mean_x1=None,
        mean_x2=None,
        mean_rand_x1=None,
        mean_rand_x2=None,
        win_share_x1=None,
    )

    off_payload = rules_registry.build_rules_payload(
        denominators_row=None,
        rise_stats_rows=[],
        top_stats_rows=[],
        fall_stats_rows=[],
        type_event_rows=[],
        slot_x2_rows=[],
        paper_short_summary=ps,
        rocket_tally=tally,
        as_of=T0,
        live_auto_enabled=False,
    )
    on_payload = rules_registry.build_rules_payload(
        denominators_row=None,
        rise_stats_rows=[],
        top_stats_rows=[],
        fall_stats_rows=[],
        type_event_rows=[],
        slot_x2_rows=[],
        paper_short_summary=ps,
        rocket_tally=tally,
        as_of=T0,
        live_auto_enabled=True,
    )
    assert off_payload["banner"] == rules_registry.RULES_BANNER
    assert off_payload["live_auto_enabled"] is False
    assert on_payload["banner"] == rules_registry.RULES_BANNER_LIVE_ON
    assert on_payload["live_auto_enabled"] is True

    rise_rules = {r["key"]: r for r in off_payload["sections"][0]["rules"]}
    for key in ("s1_slow", "s4_build"):
        card = rise_rules[key]
        assert "候选池" in card["role_detail"]
        assert "8 做多" not in card["role_detail"]
        assert card["forward"]["archived"] is True
        assert card["forward"]["archived_at"] == "2026-12-18"
        assert card["forward"]["slot_x2"]["archived"] is True


async def test_rules_registry_banner_lookup_fails_soft_when_settings_table_missing():
    class NoTableDB:
        async def fetchval(self, sql, *args):
            return False

        async def fetchrow(self, sql, *args):
            raise AssertionError("should not query trade_bot_settings when absent")

    class BrokenDB:
        async def fetchval(self, sql, *args):
            raise RuntimeError("relation trade_bot_settings does not exist")

    class EnabledDB:
        async def fetchval(self, sql, *args):
            return True

        async def fetchrow(self, sql, *args):
            return {"jev_enabled": True}

    assert await rules_registry._read_live_auto_enabled(NoTableDB()) is False
    assert await rules_registry._read_live_auto_enabled(BrokenDB()) is False
    assert await rules_registry._read_live_auto_enabled(EnabledDB()) is True


def test_imports_defaults_and_migration_verbatim_in_init_db():
    assert executor.DEFAULT_ORDER_SOURCE == "jev"
    assert not hasattr(slots, "USED_SHORT_T4_EVENTS_SQL")
    assert not hasattr(slots, "MAX_SLOTS")
    assert not (ROOT / "backend/opportunities/picks.py").exists()
    assert callable(common.compute_outcomes)
    assert callable(exit_signals.evaluate_live_exit_signals)
    assert callable(case_anchors.score_slot_candidates)
    assert callable(exchange_route.stop_live_auto)

    init_db = (SCRIPTS / "init_db.sql").read_text()
    mig = (SCRIPTS / "migrate_candidate_pool.sql").read_text().strip()
    rb = (SCRIPTS / "rollback_candidate_pool.sql").read_text().strip()
    backend_sh = (ROOT / "ci/backend.sh").read_text()
    assert mig in init_db
    assert "migrate_candidate_pool" in backend_sh
    assert "'pool_retired'" in mig
    assert "order_source = 'jev'" in mig
    assert "jev_enabled" not in mig
    assert "DROP TABLE" not in mig.upper()
    assert "order_source = 'rule_top2'" in rb


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_candidate_pool_migration_roundtrip_and_order_source_update():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "cand_pool_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("pick_slot_events", "trade_bot_settings"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING IDENTITY "
                "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
            )

        mig_sql = (SCRIPTS / "migrate_candidate_pool.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_candidate_pool.sql").read_text()

        # Start from pre-migration state via rollback.
        await conn.execute(rb_sql)
        await conn.execute(
            """INSERT INTO pick_slot_events
               (symbol, direction, slot_index, entered_at, enter_reason, rule_tier,
                rule_sources, rule_tags, strength, snapshot, price_at_enter,
                entry_bar_time)
               VALUES ('OPEN1-USDT-SWAP', 'long', 1, $1, 's1_slow', 1,
                       '["s1_slow"]'::jsonb, '["S1 慢逼空"]'::jsonb, 1.2,
                       '{}'::jsonb, 1.0, $1)""",
            T0,
        )
        await conn.execute(
            """INSERT INTO trade_bot_settings
               (exchange, env, jev_enabled, order_source)
               VALUES ('okx', 'demo', TRUE, 'rule_top2'),
                      ('okx', 'live', FALSE, 'rule_top2')"""
        )

        # Apply migration twice (idempotent).
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)

        ev = await conn.fetchrow(
            "SELECT exited_at, exit_reason FROM pick_slot_events "
            "WHERE symbol = 'OPEN1-USDT-SWAP'"
        )
        assert ev["exited_at"] is not None
        assert ev["exit_reason"] == "pool_retired"

        rows = {
            r["env"]: (r["order_source"], r["jev_enabled"])
            for r in await conn.fetch(
                "SELECT env, order_source, jev_enabled FROM trade_bot_settings "
                "WHERE exchange = 'okx'"
            )
        }
        assert rows["demo"] == ("jev", True)
        assert rows["live"] == ("jev", False)

        # Rollback restores order_source='rule_top2' and original CHECK constraint.
        await conn.execute(rb_sql)
        ev_rb = await conn.fetchrow(
            "SELECT exit_reason FROM pick_slot_events WHERE symbol = 'OPEN1-USDT-SWAP'"
        )
        assert ev_rb["exit_reason"] == "rank_drop"
        rows_rb = {
            r["env"]: (r["order_source"], r["jev_enabled"])
            for r in await conn.fetch(
                "SELECT env, order_source, jev_enabled FROM trade_bot_settings "
                "WHERE exchange = 'okx'"
            )
        }
        assert rows_rb["demo"] == ("rule_top2", True)
        assert rows_rb["live"] == ("rule_top2", False)

        # Re-apply cleanly succeeds.
        await conn.execute(mig_sql)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()

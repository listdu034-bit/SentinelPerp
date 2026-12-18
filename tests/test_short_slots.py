"""Tests for T4 short candidates, Jev v3 long+short pool, and /api/picks/slots v5."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
from backend.features import runtime as rt
from backend.library import rules_registry
from backend.opportunities import chooser, slots

UTC = timezone.utc
T0 = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)


def _minute(
    stamp: datetime,
    *,
    price: float = 0.90,
    funding: float | None = 0.0002,
    ls: float | None = 0.75,
    tp: float | None = 1.0,
    oi: float | None = 5e6,
) -> dict:
    return {
        "time": stamp,
        "price": price,
        "funding": funding,
        "ls": ls,
        "tp": tp,
        "oi": oi,
    }


def _t4_event(
    symbol: str,
    *,
    event_id: int = 101,
    cycle_id: int = 55,
    first_at: datetime | None = None,
    ref_high: float = 1.0,
    ref_high_at: datetime | None = None,
    short_exit_reason: str | None = None,
    event_type: str = "t4_long_crowd",
) -> dict:
    fa = first_at if first_at is not None else T0 - timedelta(hours=1)
    rha = ref_high_at if ref_high_at is not None else T0 - timedelta(hours=3)
    return {
        "event_id": event_id,
        "symbol": symbol,
        "cycle_id": cycle_id,
        "kind": "top",
        "type": event_type,
        "first_at": fa,
        "price_at": 0.92,
        "ref_high": ref_high,
        "ref_high_at": rha,
        "short_exit_reason": short_exit_reason,
        "metrics": {"ls_at_h": 1.45, "funding_bps": 3.0},
        "start_price": 0.50,
    }


def test_short_eligibility_gates_and_no_live_ls_recheck():
    fresh = _minute(T0 - timedelta(minutes=1), price=0.90, funding=0.0002, ls=0.65)
    vol_ok = {"AAA-USDT-SWAP": 5e6, "BTC-USDT-SWAP": 9e9, "LOW-USDT-SWAP": 2e5}

    # 1) Valid T4 passes even when live LS dropped below 1.2 (do NOT re-check live LS)
    ranked, banned = slots.build_short_candidates(
        t4_events=[_t4_event("AAA-USDT-SWAP")],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert len(ranked) == 1
    assert banned == {}
    cand = ranked[0]
    assert cand.direction == "short"
    assert cand.rule_sources == ["t4_long_crowd"]
    assert cand.rule_tags == [slots.T4_SHORT_RULE_TAG]
    assert cand.snapshot["ref_high"] == pytest.approx(1.0)
    assert cand.snapshot["stop"] == pytest.approx(1.0)  # min(1.0, 0.90 * 1.20 = 1.08)

    # Also passes when live LS is None
    no_ls = _minute(T0 - timedelta(minutes=1), price=0.90, funding=0.0001, ls=None)
    ranked_nols, _ = slots.build_short_candidates(
        t4_events=[_t4_event("AAA-USDT-SWAP")],
        minutes={"AAA-USDT-SWAP": no_ls},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert len(ranked_nols) == 1

    # 2) pre_deploy and non-T4 (T2) events excluded
    ranked_pre, _ = slots.build_short_candidates(
        t4_events=[
            _t4_event("AAA-USDT-SWAP", short_exit_reason="pre_deploy"),
            _t4_event("AAA-USDT-SWAP", event_id=102, event_type="t2_post_short"),
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert ranked_pre == []

    # 3) 12h freshness gate: 11.9h & exact 12h pass; 12.1h & 12h + 1s rejected
    ranked_119, _ = slots.build_short_candidates(
        t4_events=[
            _t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=11, minutes=54))
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert len(ranked_119) == 1
    assert ranked_119[0].snapshot["signal_age_h"] == pytest.approx(11.9)

    ranked_12h, _ = slots.build_short_candidates(
        t4_events=[_t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=12))],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert len(ranked_12h) == 1
    assert ranked_12h[0].snapshot["signal_age_h"] == pytest.approx(12.0)

    inel: dict[str, str] = {}
    ranked_stale, _ = slots.build_short_candidates(
        t4_events=[
            _t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=12, minutes=6))
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
        ineligible_details=inel,
    )
    assert ranked_stale == []
    assert inel["AAA-USDT-SWAP"] == "t4_stale_12h"

    inel_1s: dict[str, str] = {}
    ranked_stale_1s, _ = slots.build_short_candidates(
        t4_events=[
            _t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=12, seconds=1))
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
        ineligible_details=inel_1s,
    )
    assert ranked_stale_1s == []
    assert inel_1s["AAA-USDT-SWAP"] == "t4_stale_12h"

    # 4) Price >= ref_high rejected
    at_high = _minute(T0 - timedelta(minutes=1), price=1.0, funding=0.0002)
    inel3: dict[str, str] = {}
    ranked_hi, _ = slots.build_short_candidates(
        t4_events=[_t4_event("AAA-USDT-SWAP", ref_high=1.0)],
        minutes={"AAA-USDT-SWAP": at_high},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
        ineligible_details=inel3,
    )
    assert ranked_hi == []
    assert inel3["AAA-USDT-SWAP"] == "price_ge_ref_high"

    # 5) Hard bans: BTC/ETH, stale minute, low vol, squeeze_pump, funding <= -0.0005
    assert (
        slots.check_short_hard_bans(
            "BTC-USDT-SWAP", minute=fresh, vol_24h=9e9, warning_state=None, now=T0
        )
        == "excluded_major"
    )
    assert (
        slots.check_short_hard_bans(
            "AAA-USDT-SWAP",
            minute=_minute(T0 - timedelta(minutes=11)),
            vol_24h=5e6,
            warning_state=None,
            now=T0,
        )
        == "stale_data"
    )
    assert (
        slots.check_short_hard_bans(
            "LOW-USDT-SWAP", minute=fresh, vol_24h=5e5, warning_state=None, now=T0
        )
        == "low_volume"
    )
    assert (
        slots.check_short_hard_bans(
            "AAA-USDT-SWAP",
            minute=fresh,
            vol_24h=5e6,
            warning_state=None,
            has_pump_squeeze=True,
            now=T0,
        )
        == "squeeze_pump"
    )
    for bad_fund in (-0.0005, -0.0012, None):
        assert (
            slots.check_short_hard_bans(
                "AAA-USDT-SWAP",
                minute=_minute(T0 - timedelta(minutes=1), funding=bad_fund),
                vol_24h=5e6,
                warning_state=None,
                now=T0,
            )
            == "negative_funding"
        )
    assert (
        slots.check_short_hard_bans(
            "AAA-USDT-SWAP",
            minute=_minute(T0 - timedelta(minutes=1), funding=-0.0004),
            vol_24h=5e6,
            warning_state=None,
            now=T0,
        )
        is None
    )


def test_t4_banned_from_long_and_uncapped_short_confirmation():
    # T4 coin is banned from LONG candidates even if S1 is active.
    fresh = _minute(T0 - timedelta(minutes=1), price=0.80, funding=0.0003, ls=1.3)
    long_cands, long_banned = slots.build_candidates(
        cycle_types=[
            {
                "symbol": "T4COIN-USDT-SWAP",
                "cycle_id": 1,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=3),
                "start_price": 0.50,
                "metrics": {},
            }
        ],
        active_squeezes=[],
        minutes={"T4COIN-USDT-SWAP": fresh},
        vol_24h_map={"T4COIN-USDT-SWAP": 5e6},
        warnings={},
        active_exits={"T4COIN-USDT-SWAP": "t4_long_crowd"},
        now=T0,
    )
    assert long_cands == []
    assert long_banned[("T4COIN-USDT-SWAP", "long")] == "exit_t4_long_crowd"

    # All 5 T4 candidates confirm with NO 4-short cap after 2 consecutive minutes.
    syms = [f"S{i}-USDT-SWAP" for i in range(1, 6)]
    minutes = {s: _minute(T0 - timedelta(minutes=1), price=0.80) for s in syms}
    vols = {s: 5e6 for s in syms}
    t4s = [
        _t4_event(
            s,
            event_id=200 + i,
            ref_high=1.10,
            first_at=T0 - timedelta(minutes=i),
        )
        for i, s in enumerate(syms, 1)
    ]
    short_cands, _ = slots.build_short_candidates(
        t4_events=t4s, minutes=minutes, vol_24h_map=vols, warnings={}, now=T0
    )
    assert len(short_cands) == 5

    conf1, streaks1 = slots.confirm_candidate_pool({}, [], short_cands, now=T0)
    assert conf1 == []
    assert len(streaks1) == 5

    t1 = T0 + timedelta(minutes=1)
    conf2, _ = slots.confirm_candidate_pool(streaks1, [], short_cands, now=t1)
    assert len(conf2) == 5
    assert [s.slot_index for s in conf2] == [1, 2, 3, 4, 5]
    assert all(s.direction == "short" for s in conf2)
    assert conf2[0].snapshot["ref_high"] == pytest.approx(1.10)
    assert conf2[0].snapshot["stop"] == pytest.approx(0.96)  # 0.80 * 1.20 < 1.10
    assert "direction = 'long'" in rules_registry.SLOT_X2_BY_SOURCE_SQL


def test_t4_newest_first_ordering_long_order_unchanged_and_jev_signal_age_h():
    # 1) Short ordering within same tier: 'both' ahead of feature; newest first_at
    #    first within each group; deterministic symbol asc tie-break on equal first_at.
    syms = [
        "OLD-USDT-SWAP",
        "MID-USDT-SWAP",
        "NEWB-USDT-SWAP",
        "NEWA-USDT-SWAP",
        "BOTH_OLD-USDT-SWAP",
        "BOTH_NEW-USDT-SWAP",
    ]
    minutes = {s: _minute(T0 - timedelta(minutes=1), price=0.88) for s in syms}
    vols = {s: 5e6 for s in syms}
    t4s = [
        _t4_event("OLD-USDT-SWAP", event_id=1, first_at=T0 - timedelta(hours=11)),
        _t4_event("MID-USDT-SWAP", event_id=2, first_at=T0 - timedelta(hours=5)),
        _t4_event("NEWB-USDT-SWAP", event_id=3, first_at=T0 - timedelta(hours=1)),
        _t4_event("NEWA-USDT-SWAP", event_id=4, first_at=T0 - timedelta(hours=1)),
        _t4_event("BOTH_OLD-USDT-SWAP", event_id=5, first_at=T0 - timedelta(hours=9)),
        _t4_event("BOTH_NEW-USDT-SWAP", event_id=6, first_at=T0 - timedelta(hours=2)),
    ]
    t4_scores = {
        "5": {"fire": True, "win_share": 0.7, "mean_net": 0.06, "mean_excess": 0.04},
        "6": {"fire": True, "win_share": 0.7, "mean_net": 0.06, "mean_excess": 0.04},
    }
    ranked_short, _ = slots.build_short_candidates(
        t4_events=t4s,
        minutes=minutes,
        vol_24h_map=vols,
        warnings={},
        t4_case_scores=t4_scores,
        now=T0,
    )
    expected_short_order = [
        "BOTH_NEW-USDT-SWAP",
        "BOTH_OLD-USDT-SWAP",
        "NEWA-USDT-SWAP",
        "NEWB-USDT-SWAP",
        "MID-USDT-SWAP",
        "OLD-USDT-SWAP",
    ]
    assert [c.symbol for c in ranked_short] == expected_short_order
    # _candidate_sort_key and order_pool_candidates match even if input is reversed.
    assert [
        c.symbol for c in sorted(reversed(ranked_short), key=slots._candidate_sort_key)
    ] == expected_short_order
    assert [
        c.symbol for c in slots.order_pool_candidates([], list(reversed(ranked_short)))
    ] == expected_short_order

    by_sym = {c.symbol: c for c in ranked_short}
    assert by_sym["BOTH_NEW-USDT-SWAP"].snapshot["signal_age_h"] == pytest.approx(2.0)
    assert by_sym["OLD-USDT-SWAP"].snapshot["signal_age_h"] == pytest.approx(11.0)

    # 2) Long ordering stays unchanged: rise_so_far asc, then first_at asc.
    long_syms = ["L_LATE-USDT-SWAP", "L_EARLY-USDT-SWAP", "L_HIGH-USDT-SWAP"]
    l_minutes = {
        "L_LATE-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.8),
        "L_EARLY-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.8),
        "L_HIGH-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.40, ls=0.8),
    }
    l_vols = {s: 5e6 for s in long_syms}
    ranked_long, _ = slots.build_candidates(
        cycle_types=[
            {
                "symbol": "L_LATE-USDT-SWAP",
                "cycle_id": 10,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "L_EARLY-USDT-SWAP",
                "cycle_id": 11,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=6),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "L_HIGH-USDT-SWAP",
                "cycle_id": 12,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=8),
                "start_price": 1.0,
                "metrics": {},
            },
        ],
        active_squeezes=[],
        minutes=l_minutes,
        vol_24h_map=l_vols,
        warnings={},
        now=T0,
    )
    assert [c.symbol for c in ranked_long] == [
        "L_EARLY-USDT-SWAP",
        "L_LATE-USDT-SWAP",
        "L_HIGH-USDT-SWAP",
    ]
    assert all("signal_age_h" not in c.snapshot for c in ranked_long)

    # 3) Jev request includes signal_age_h & decay sentence for shorts only (v3 kept).
    confirmed, _ = slots.confirm_candidate_pool(
        {("L_EARLY-USDT-SWAP", "long"): 1, ("OLD-USDT-SWAP", "short"): 1},
        [ranked_long[0]],
        [by_sym["OLD-USDT-SWAP"]],
        now=T0,
    )
    req, _h, lookup = chooser.build_jev_request(
        confirmed, open_positions_count=0, now=T0
    )
    assert req["state"]["schema_version"] == "jev-v3"
    state_by_sym = {s["symbol"]: s for s in req["state"]["slots"]}
    assert "signal_age_h" not in state_by_sym["L_EARLY-USDT-SWAP"]
    assert state_by_sym["OLD-USDT-SWAP"]["signal_age_h"] == pytest.approx(11.0)

    short_pos, _ = lookup["OLD-USDT-SWAP:short"]
    long_pos, _ = lookup["L_EARLY-USDT-SWAP:long"]
    short_instr = req["questions"][f"pnet_{short_pos}"]["instructions"]
    long_instr = req["questions"][f"pnet_{long_pos}"]["instructions"]
    assert "signal_age_h = hours since the T4 signal" in short_instr
    assert "~+4.6% excess at 0h, ~+3.2% at 8h, ~+1.8% at 12h" in short_instr
    assert "signal_age_h" not in long_instr


def test_jev_v3_includes_both_long_and_short_slots_with_fixed_directions():
    long_slot = slots.ActiveSlot(
        event_id=1,
        slot_index=1,
        symbol="LONG1-USDT-SWAP",
        direction="long",
        entered_at=T0,
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.5,
        price_at_enter=1.0,
        current_price=1.02,
    )
    short_slot = slots.ActiveSlot(
        event_id=2,
        slot_index=2,
        symbol="SHORT1-USDT-SWAP",
        direction="short",
        entered_at=T0,
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.07,
        price_at_enter=0.90,
        current_price=0.88,
        snapshot={"ref_high": 0.96, "stop": 0.96},
    )
    req, _input_hash, lookup = chooser.build_jev_request(
        [long_slot, short_slot], open_positions_count=0, now=T0
    )
    assert [(s["symbol"], s["direction"]) for s in req["state"]["slots"]] == [
        ("LONG1-USDT-SWAP", "long"),
        ("SHORT1-USDT-SWAP", "short"),
    ]
    assert list(lookup) == [
        chooser.slot_choice_key("LONG1-USDT-SWAP", "long"),
        chooser.slot_choice_key("SHORT1-USDT-SWAP", "short"),
    ]
    rule2 = chooser.rule_top2_baseline([long_slot, short_slot])
    assert [(p.symbol, p.direction) for p in rule2] == [
        ("LONG1-USDT-SWAP", "long"),
        ("SHORT1-USDT-SWAP", "short"),
    ]
    rand2 = chooser.deterministic_random_top2([long_slot, short_slot], 42)
    assert {(p.symbol, p.direction) for p in rand2} == {
        ("LONG1-USDT-SWAP", "long"),
        ("SHORT1-USDT-SWAP", "short"),
    }
    assert (
        chooser.should_run_chooser(
            slots=[short_slot],
            membership_changed=True,
            last_decided_at=None,
            open_positions_count=0,
            now=T0,
        )
        == "slot_change"
    )


async def test_api_picks_slots_exposes_candidate_pool_from_redis():
    class FakeRedis:
        def __init__(self):
            self.store: dict[str, str] = {}

        async def get(self, key):
            return self.store.get(key)

        async def set(self, key, val, ex=None):
            self.store[key] = val

    class FakeDB:
        async def fetchrow(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            return 0

        async def fetch(self, sql, *args):
            return []

    redis = FakeRedis()
    lg_slot = slots.ActiveSlot(
        event_id=10,
        slot_index=1,
        symbol="LONG1-USDT-SWAP",
        direction="long",
        entered_at=T0,
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.2,
        price_at_enter=1.0,
        current_price=1.05,
        snapshot={},
        source="feature",
    )
    sh_slot = slots.ActiveSlot(
        event_id=11,
        slot_index=2,
        symbol="SHORT1-USDT-SWAP",
        direction="short",
        entered_at=T0,
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.08,
        price_at_enter=0.90,
        current_price=0.85,
        snapshot={"ref_high": 0.98, "stop": 0.98},
        source="both",
    )
    await slots.publish_slots_redis(
        redis, [lg_slot, sh_slot], updated_at=T0, sample_n=14, short_sample_n=3
    )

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
    assert body["total_candidates"] == 2
    assert body["sample_n"] == {"long": 14, "short": 3}
    assert "short_slots" not in body
    assert [s["symbol"] for s in body["slots"]] == [
        "LONG1-USDT-SWAP",
        "SHORT1-USDT-SWAP",
    ]
    assert [s["slot_index"] for s in body["slots"]] == [1, 2]
    lg, sh = body["slots"]
    assert lg["direction"] == "long"
    assert lg["source"] == "feature"
    assert lg["jev_visible"] is True
    assert sh["direction"] == "short"
    assert sh["source"] == "both"
    assert sh["jev_visible"] is True
    assert sh["ref_high"] == pytest.approx(0.98)
    assert sh["stop_price"] == pytest.approx(0.98)
    assert sh["ret_since_entry"] == pytest.approx(1.0 - 0.85 / 0.90)
    assert sh["jev_chosen"] is False
    assert picks_route.SLOTS_CACHE_KEY == "api:picks:slots:v5"
    assert picks_route.SLOTS_CACHE_KEY in redis.store


async def test_runtime_jev_v3_passes_full_unified_pool_and_triggers_on_any_change(
    monkeypatch,
):
    seen_choose_syms: list[list[tuple[str, str]]] = []

    class FakeChooser:
        async def choose(self, slot_list, *, open_positions_count, now):
            seen_choose_syms.append([(s.symbol, s.direction) for s in slot_list])
            return chooser.ChooserResult(
                chooser_kind="jev",
                status="none",
                model_id="jev-latest",
                picks=[],
                request_json={},
                input_hash="h",
            )

    class FakeDB:
        async def fetch(self, sql, *args):
            return []

        async def fetchrow(self, sql, *args):
            # 5m ago (>= 3m churn guard, < 15m periodic) so only slot_change triggers.
            return {"decided_at": datetime.now(UTC) - timedelta(minutes=5)}

    class FakePool:
        def acquire(self):
            class _Ctx:
                async def __aenter__(self_inner):
                    return FakeDB()

                async def __aexit__(self_inner, *exc):
                    return False

            return _Ctx()

    long_slot = slots.ActiveSlot(
        event_id=1,
        slot_index=1,
        symbol="LONG1-USDT-SWAP",
        direction="long",
        entered_at=T0,
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.5,
        price_at_enter=1.0,
        current_price=1.02,
    )
    short_slot = slots.ActiveSlot(
        event_id=2,
        slot_index=2,
        symbol="SHORT1-USDT-SWAP",
        direction="short",
        entered_at=T0,
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.07,
        price_at_enter=0.90,
        current_price=0.88,
        snapshot={"ref_high": 0.96, "stop": 0.96},
    )

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    tick_jev_calls: list[dict] = []

    async def fake_tick_jev(pool, *, decision_id=None, env="demo"):
        tick_jev_calls.append({"decision_id": decision_id, "env": env})

    runtime.demo_trader = SimpleNamespace(tick_jev=fake_tick_jev)

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    async def _noop(val):
        return val

    runtime._job = fake_job
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    short_pick = chooser.ChosenPick(
        symbol="SHORT1-USDT-SWAP", direction="short", key="SHORT1-USDT-SWAP:short"
    )
    monkeypatch.setattr(
        rt, "record_jev_decision", lambda db, **kw: _noop((42, [], [short_pick]))
    )

    async def fake_short_change(db, now, *, state=None):
        return {
            "slots": [long_slot, short_slot],
            "updated_at": now,
            "sample_n": 10,
            "short_sample_n": 2,
            "membership_changed": True,
        }

    monkeypatch.setattr(rt, "run_slots_db_tick", fake_short_change)
    await runtime.pick_slots_tick()
    assert seen_choose_syms == [
        [("LONG1-USDT-SWAP", "long"), ("SHORT1-USDT-SWAP", "short")]
    ]
    assert tick_jev_calls == [
        {"decision_id": 42, "env": "demo"},
        {"decision_id": 42, "env": "live"},
    ]

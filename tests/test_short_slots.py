"""Tests for unified 8-slot pool & T4 short slots (decisions 37 & 38)."""

from __future__ import annotations

import json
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
ALLOWED_EXIT_REASONS = frozenset({"rank_drop", "banned", "ineligible"})
ALLOWED_X2_REASONS = frozenset({"sl", "top_exit", "time", "censored", "pre_deploy"})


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

    # 3) 4h freshness gate: exact 4h passes; 4h + 1s rejected
    ranked_4h, _ = slots.build_short_candidates(
        t4_events=[_t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=4))],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert len(ranked_4h) == 1
    inel: dict[str, str] = {}
    ranked_stale, _ = slots.build_short_candidates(
        t4_events=[
            _t4_event("AAA-USDT-SWAP", first_at=T0 - timedelta(hours=4, seconds=1))
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
        ineligible_details=inel,
    )
    assert ranked_stale == []
    assert inel["AAA-USDT-SWAP"] == "t4_stale_4h"

    # 4) Once-per-event deduplication (by t4_event_id and by (cycle_id, ref_high_at))
    ev = _t4_event("AAA-USDT-SWAP", event_id=777, cycle_id=88)
    inel2: dict[str, str] = {}
    ranked_dup1, _ = slots.build_short_candidates(
        t4_events=[ev],
        used_t4_events=[{"t4_event_id": "777", "cycle_id": None, "ref_high_at": None}],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
        ineligible_details=inel2,
    )
    assert ranked_dup1 == []
    assert inel2["AAA-USDT-SWAP"] == "t4_already_entered"

    ranked_dup2, _ = slots.build_short_candidates(
        t4_events=[{**ev, "event_id": 778}],
        used_t4_events=[
            {
                "t4_event_id": "999",
                "cycle_id": "88",
                "ref_high_at": ev["ref_high_at"].isoformat(),
            }
        ],
        minutes={"AAA-USDT-SWAP": fresh},
        vol_24h_map=vol_ok,
        warnings={},
        now=T0,
    )
    assert ranked_dup2 == []

    # 5) Price >= ref_high rejected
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

    # 6) Hard bans: BTC/ETH, stale minute, low vol, squeeze_pump, funding <= -0.0005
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


def test_separate_pools_t4_banned_from_long_and_short_exit_details_satisfy_check():
    # T4 coin is banned from LONG slots even if S1 is active, while entering SHORT pool.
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

    # Separate 4-slot short pool cap (indices 1..4) and 2-minute confirmation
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

    # Minute 1: builds streaks, no entries yet
    kept1, streaks1, ent1, ex1, ch1 = slots.apply_short_hysteresis(
        [], {}, short_cands, minutes=minutes, vol_24h_map=vols, now=T0
    )
    assert kept1 == [] and ent1 == [] and ex1 == [] and not ch1
    assert len(streaks1) == 4  # capped at MAX_SHORT_SLOTS = 4

    # Minute 2: enters max 4 slots with slot_index 1..4; freezes stop = min(1.10, 0.96)
    t1 = T0 + timedelta(minutes=1)
    m1 = {s: _minute(t1 - timedelta(seconds=10), price=0.80) for s in syms}
    kept2, _, ent2, _, ch2 = slots.apply_short_hysteresis(
        kept1, streaks1, short_cands, minutes=m1, vol_24h_map=vols, now=t1
    )
    assert ch2 is True
    assert len(kept2) == 4 and len(ent2) == 4
    assert [s.slot_index for s in kept2] == [1, 2, 3, 4]
    assert all(s.direction == "short" for s in kept2)
    assert kept2[0].snapshot["ref_high"] == pytest.approx(1.10)
    assert kept2[0].snapshot["stop"] == pytest.approx(0.96)  # 0.80 * 1.20 < 1.10

    # Held short slot stays alive past first_at + 4h even with no fresh candidates
    t_5h = t1 + timedelta(hours=5)
    m_5h = {s: _minute(t_5h - timedelta(seconds=10), price=0.82) for s in syms}
    kept_5h, _, _, exited_5h, _ = slots.apply_short_hysteresis(
        kept2, {}, [], minutes=m_5h, vol_24h_map=vols, now=t_5h
    )
    assert len(kept_5h) == 4
    assert exited_5h == []

    # Test all 4 exit details and verify exit_reason satisfies CHECK constraint:
    # Slot 1: squeeze_pump -> ('banned', 'squeeze_pump')
    # Slot 2: price >= entry*1.20 (< ref_high 1.10) -> ('ineligible', 'stop_20pct')
    # Slot 3: price >= ref_high (1.10) -> ('ineligible', 'new_high')
    # Slot 4: held >= 48h -> ('ineligible', 'time_48h')
    s1, s2, s3, s4 = kept_5h
    s4.entered_at = t_5h - timedelta(hours=48)
    m_exit = {
        s1.symbol: _minute(t_5h, price=0.82),
        s2.symbol: _minute(t_5h, price=0.97),  # >= 0.96 stop, < 1.10 ref_high
        s3.symbol: _minute(t_5h, price=1.12),  # >= 1.10 ref_high
        s4.symbol: _minute(t_5h, price=0.81),
    }
    kept_end, _, _, exited_end, _ = slots.apply_short_hysteresis(
        [s1, s2, s3, s4],
        {},
        [],
        minutes=m_exit,
        vol_24h_map=vols,
        pump_squeeze_syms={s1.symbol},
        now=t_5h,
    )
    assert kept_end == []
    by_sym = {
        sl.symbol: (reason, sl.snapshot["exit_detail"]) for sl, reason in exited_end
    }
    assert by_sym[s1.symbol] == ("banned", "squeeze_pump")
    assert by_sym[s2.symbol] == ("ineligible", "stop_20pct")
    assert by_sym[s3.symbol] == ("ineligible", "new_high")
    assert by_sym[s4.symbol] == ("ineligible", "time_48h")
    for _, reason in exited_end:
        assert reason in ALLOWED_EXIT_REASONS


async def test_fill_slot_x2_splits_long_x2_and_short_e1a_and_journals_never_mix():
    assert "direction = 'long'" in slots.RECENT_UNFILLED_X2_SLOT_SYMS_SQL
    assert "direction = 'long'" in rules_registry.SLOT_X2_BY_SOURCE_SQL

    ebt = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    now = ebt + timedelta(hours=50)
    updates: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            if "UPDATE pick_slot_events" in sql:
                updates.append(args)

        async def fetch(self, sql, *args):
            if "FROM pick_slot_events" in sql:
                return [
                    {
                        "id": 1,
                        "symbol": "LONG1-USDT-SWAP",
                        "direction": "long",
                        "entry_bar_time": ebt,
                        "entry_price": 1.0,
                        "snapshot": {},
                    },
                    {
                        "id": 2,
                        "symbol": "SHORT1-USDT-SWAP",
                        "direction": "short",
                        "entry_bar_time": ebt,
                        "entry_price": 1.0,
                        "snapshot": json.dumps({"ref_high": 1.12, "stop": 1.12}),
                    },
                ]
            if "FROM market_features_1m" in sql:
                sym = args[0]
                if sym == "LONG1-USDT-SWAP":
                    # Long hits -10% SL at minute 30
                    return [
                        {
                            "time": ebt + timedelta(minutes=m),
                            "price_high": 1.01,
                            "price_low": 0.89 if m == 30 else 0.99,
                            "price_close": 0.90 if m == 30 else 1.0,
                            "funding_rate": 0.0001,
                        }
                        for m in range(1, 40)
                    ]
                # Short hits ref_high=1.12 stop at minute 20
                return [
                    {
                        "time": ebt + timedelta(minutes=m),
                        "price_high": 1.13 if m == 20 else 1.02,
                        "price_low": 0.98,
                        "price_close": 1.11 if m == 20 else 0.99,
                        "funding_rate": 0.0004,
                    }
                    for m in range(1, 30)
                ]
            if "FROM feature_hourly" in sql:
                start_h = args[0]
                return [
                    {
                        "symbol": "ALT-USDT-SWAP",
                        "hour": start_h + timedelta(hours=h),
                        "open": 1.0,
                        "high": 1.05,
                        "low": 0.98,
                        "close": 1.04,
                        "funding_avg": 0.0002,
                    }
                    for h in range(48)
                ]
            return []

    filled = await slots.fill_slot_x2_outcomes(FakeDB(), now, limit=5)
    assert filled == 2
    by_id = {u[0]: u for u in updates}

    # Long row: X2 SL -10% -> reason='sl', gross=-0.10, long alt net > 0
    long_u = by_id[1]
    assert long_u[3] == "sl"
    assert long_u[3] in ALLOWED_X2_REASONS
    assert long_u[5] == pytest.approx(-0.10)
    assert long_u[8] > 0  # alt rose +4% -> long baseline positive

    # Short row: E1a stop at ref_high=1.12 -> reason='sl' (CHECK-safe), gross=-0.12
    short_u = by_id[2]
    assert short_u[3] == "sl"
    assert short_u[3] in ALLOWED_X2_REASONS
    assert short_u[4] == "e1a_stop"
    assert short_u[5] == pytest.approx(-0.12)
    assert short_u[7] == pytest.approx(-0.12 - 0.003)
    assert short_u[8] < 0  # alt rose +4% -> short baseline negative

    # Journal summary strictly separates long and short
    summary = slots.summarize_slot_journal_rows(
        [
            {
                "direction": "long",
                "ret_24h": 0.10,
                "alt_ret_24h": 0.02,
                "first_touch": "tp10",
                "censored": False,
                "filled_at": now,
                "x2_exit_reason": "top_exit",
                "x2_net": 0.08,
                "x2_alt_net": 0.01,
                "x2_filled_at": now,
            },
            {
                "direction": "short",
                "ret_24h": -0.20,
                "alt_ret_24h": 0.02,
                "first_touch": "sl5",
                "censored": False,
                "filled_at": now,
                "x2_exit_reason": "sl",
                "x2_net": -0.123,
                "x2_alt_net": -0.04,
                "x2_filled_at": now,
            },
        ]
    )
    assert summary.x2.n == 1
    assert summary.x2.mean_net == pytest.approx(0.08)
    assert summary.legacy_24h.n == 1
    assert summary.legacy_24h.tp10 == 1
    assert summary.legacy_24h.sl5 == 0
    assert summary.short_e1a.n == 1
    assert summary.short_e1a.mean_net == pytest.approx(-0.123)
    assert summary.short_e1a.sl_count == 1
    assert summary.short_e1a.badge == slots.X2_SAMPLE_BADGE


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
        snapshot={"rise_pct": 22.5},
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
    # Short-only slot pool triggers Jev v3 chooser on slot_change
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


def test_api_picks_slots_exposes_unified_pool_with_source_and_no_jev_for_shorts():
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
            if "direction = 'short'" in sql:
                return 3
            if "direction = 'long'" in sql:
                return 14
            return 0

        async def fetch(self, sql, *args):
            if "FROM pick_slot_events" in sql and "exited_at IS NULL" in sql:
                # Simulate pre-merge DB rows colliding on slot_index=1.
                return [
                    {
                        "id": 10,
                        "symbol": "LONG1-USDT-SWAP",
                        "direction": "long",
                        "slot_index": 1,
                        "entered_at": T0,
                        "enter_reason": "s1_slow",
                        "rule_tier": 1,
                        "rule_sources": '["s1_slow"]',
                        "rule_tags": '["S1 慢逼空"]',
                        "strength": 1.2,
                        "snapshot": "{}",
                        "price_at_enter": 1.0,
                    },
                    {
                        "id": 11,
                        "symbol": "SHORT1-USDT-SWAP",
                        "direction": "short",
                        "slot_index": 1,
                        "entered_at": T0,
                        "enter_reason": "t4_long_crowd",
                        "rule_tier": 1,
                        "rule_sources": '["t4_long_crowd"]',
                        "rule_tags": '["T4 多头拥挤回落"]',
                        "strength": 0.08,
                        "snapshot": json.dumps({"ref_high": 0.98, "stop": 0.98}),
                        "price_at_enter": 0.90,
                    },
                ]
            if "FROM market_features_1m" in sql:
                return [
                    {"symbol": "LONG1-USDT-SWAP", "price": 1.05},
                    {"symbol": "SHORT1-USDT-SWAP", "price": 0.85},
                ]
            return []

    redis = FakeRedis()
    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: redis

    client = TestClient(app)
    resp = client.get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["max_slots"] == 8
    assert body["max_short"] == 4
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
    assert lg["sample_n"] == 14
    assert sh["direction"] == "short"
    assert sh["source"] == "feature"
    assert sh["sample_n"] == 3
    assert sh["ref_high"] == pytest.approx(0.98)
    assert sh["stop_price"] == pytest.approx(0.98)
    assert sh["ret_since_entry"] == pytest.approx(1.0 - 0.85 / 0.90)
    assert sh["jev_chosen"] is False
    assert picks_route.SLOTS_CACHE_KEY == "api:picks:slots:v4"
    assert picks_route.SLOTS_CACHE_KEY in redis.store


def _long_cand(
    symbol: str,
    *,
    tier: int = 1,
    rise: float = 0.15,
    first_at: datetime | None = None,
    source: slots.SlotSource = "feature",
) -> slots.SlotCandidate:
    rule_src = "s1_slow" if tier == 1 else "s4_build"
    tag = slots.S1_RULE_TAG if tier == 1 else slots.S4_RULE_TAG
    return slots.SlotCandidate(
        symbol=symbol,
        direction="long",
        rule_tier=tier,
        rule_sources=[rule_src],
        rule_tags=[tag],
        strength=1.0,
        price=1.0,
        vol_24h=5e6,
        rise_so_far=rise,
        first_at=first_at or (T0 - timedelta(hours=1)),
        source=source,
        snapshot={"source": source, "rise_so_far": rise},
    )


def _short_cand(
    symbol: str,
    *,
    first_at: datetime | None = None,
    source: slots.SlotSource = "feature",
) -> slots.SlotCandidate:
    return slots.SlotCandidate(
        symbol=symbol,
        direction="short",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.07,
        price=0.90,
        vol_24h=5e6,
        rise_so_far=0.40,
        first_at=first_at or (T0 - timedelta(minutes=30)),
        source=source,
        snapshot={"source": source, "ref_high": 1.0, "stop": 1.0},
    )


def test_unified_pool_cap_priority_and_no_cross_direction_eviction():
    # 1) Shared 1..8 pool with MAX_SHORT_IN_POOL=4: 5 shorts + 6 longs -> 4+4
    long_syms = [f"L{i}-USDT-SWAP" for i in range(1, 7)]
    short_syms = [f"SH{i}-USDT-SWAP" for i in range(1, 6)]
    all_syms = long_syms + short_syms
    minutes = {s: _minute(T0 - timedelta(seconds=30), price=0.90) for s in all_syms}
    vols = {s: 5e6 for s in all_syms}
    long_cands = [
        _long_cand(s, tier=1, rise=0.10 + 0.02 * i) for i, s in enumerate(long_syms)
    ]
    short_cands = [
        _short_cand(s, first_at=T0 - timedelta(minutes=5 * i))
        for i, s in enumerate(short_syms)
    ]

    kept1, streaks1, ent1, ex1, ch1, lch1 = slots.apply_unified_hysteresis(
        [],
        {},
        long_cands,
        short_cands,
        minutes=minutes,
        vol_24h_map=vols,
        warnings={},
        now=T0,
    )
    assert kept1 == [] and ent1 == [] and ex1 == [] and not ch1 and not lch1
    assert len(streaks1) == 8
    assert sum(1 for (_, d) in streaks1 if d == "short") == slots.MAX_SHORT_IN_POOL
    assert sum(1 for (_, d) in streaks1 if d == "long") == 4

    t1 = T0 + timedelta(minutes=1)
    m1 = {s: _minute(t1 - timedelta(seconds=10), price=0.90) for s in all_syms}
    kept2, _, ent2, _, ch2, lch2 = slots.apply_unified_hysteresis(
        kept1,
        streaks1,
        long_cands,
        short_cands,
        minutes=m1,
        vol_24h_map=vols,
        warnings={},
        now=t1,
    )
    assert ch2 is True and lch2 is True
    assert len(kept2) == 8 and len(ent2) == 8
    assert [s.slot_index for s in kept2] == list(range(1, 9))
    assert sum(1 for s in kept2 if s.direction == "short") == 4
    assert sum(1 for s in kept2 if s.direction == "long") == 4
    assert all(s.source == "feature" for s in kept2)

    # 2) No cross-direction eviction: 4 held shorts stay when 8 Tier-1 longs arrive
    extra_long_syms = [f"XL{i}-USDT-SWAP" for i in range(1, 9)]
    held_shorts = [s for s in kept2 if s.direction == "short"]
    m2 = {
        s: _minute(t1 + timedelta(minutes=1), price=0.88)
        for s in [*all_syms, *extra_long_syms]
    }
    vols2 = {s: 5e6 for s in [*all_syms, *extra_long_syms]}
    extra_longs = [_long_cand(s, tier=1, rise=0.05) for s in extra_long_syms]
    t2 = t1 + timedelta(minutes=2)
    kept_nc, st_nc, _, ex_nc, _, _ = slots.apply_unified_hysteresis(
        held_shorts,
        {},
        extra_longs,
        [],
        minutes=m2,
        vol_24h_map=vols2,
        warnings={},
        now=t2,
    )
    assert ex_nc == []
    assert [s.symbol for s in kept_nc] == [s.symbol for s in held_shorts]
    # Top MAX_SLOTS waiting candidates build streaks even while only 4 slots are free.
    assert len(st_nc) == 8

    # 3) Priority: Tier 1 (S1 long + T4 short) beat Tier 2 (S4 long) for 2 free slots
    held6 = [
        slots.ActiveSlot(
            event_id=i,
            slot_index=i,
            symbol=f"H{i}-USDT-SWAP",
            direction="long",
            entered_at=T0,
            enter_reason="s1_slow",
            rule_tier=1,
            rule_sources=["s1_slow"],
            rule_tags=[slots.S1_RULE_TAG],
            strength=1.0,
            price_at_enter=1.0,
            current_price=1.0,
            snapshot={"source": "feature"},
        )
        for i in range(1, 7)
    ]
    held6_cands = [_long_cand(s.symbol, tier=1) for s in held6]
    s1_new = _long_cand("S1NEW-USDT-SWAP", tier=1, rise=0.20)
    s4_new = _long_cand("S4NEW-USDT-SWAP", tier=2, rise=0.10)
    t4_new = _short_cand("T4NEW-USDT-SWAP")
    p_syms = [s.symbol for s in held6] + [s1_new.symbol, s4_new.symbol, t4_new.symbol]
    pm = {s: _minute(T0 - timedelta(seconds=10), price=0.90) for s in p_syms}
    pv = {s: 5e6 for s in p_syms}
    _, pst1, _, _, _, _ = slots.apply_unified_hysteresis(
        held6,
        {},
        [*held6_cands, s1_new, s4_new],
        [t4_new],
        minutes=pm,
        vol_24h_map=pv,
        warnings={},
        now=T0,
    )
    assert set(pst1.keys()) == {
        ("S1NEW-USDT-SWAP", "long"),
        ("T4NEW-USDT-SWAP", "short"),
        ("S4NEW-USDT-SWAP", "long"),
    }
    pm2 = {s: _minute(t1 - timedelta(seconds=10), price=0.90) for s in p_syms}
    kept_p2, pst2, ent_p2, _, _, _ = slots.apply_unified_hysteresis(
        held6,
        pst1,
        [*held6_cands, s1_new, s4_new],
        [t4_new],
        minutes=pm2,
        vol_24h_map=pv,
        warnings={},
        now=t1,
    )
    assert sorted((s.symbol, s.direction, s.slot_index) for s in ent_p2) == [
        ("S1NEW-USDT-SWAP", "long", 7),
        ("T4NEW-USDT-SWAP", "short", 8),
    ]
    assert pst2 == {("S4NEW-USDT-SWAP", "long"): 2}
    assert len(kept_p2) == 8


async def test_deploy_transition_reindexes_without_fake_events_and_handles_overflow():
    # 1) Pure transition: colliding long #1,#2 + short #1,#2 -> shorts move to #3,#4
    l1 = slots.ActiveSlot(
        event_id=1,
        slot_index=1,
        symbol="L1-USDT-SWAP",
        direction="long",
        entered_at=T0 - timedelta(hours=3),
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.0,
        price_at_enter=1.0,
        current_price=1.0,
    )
    l2 = slots.ActiveSlot(
        event_id=2,
        slot_index=2,
        symbol="L2-USDT-SWAP",
        direction="long",
        entered_at=T0 - timedelta(hours=2),
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.0,
        price_at_enter=1.0,
        current_price=1.0,
    )
    sh1 = slots.ActiveSlot(
        event_id=3,
        slot_index=1,
        symbol="SH1-USDT-SWAP",
        direction="short",
        entered_at=T0 - timedelta(hours=1),
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.08,
        price_at_enter=0.90,
        current_price=0.88,
        snapshot={"ref_high": 1.0, "stop": 1.0},
    )
    sh2 = slots.ActiveSlot(
        event_id=4,
        slot_index=2,
        symbol="SH2-USDT-SWAP",
        direction="short",
        entered_at=T0 - timedelta(minutes=30),
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.06,
        price_at_enter=0.90,
        current_price=0.89,
        snapshot={"ref_high": 1.0, "stop": 1.0},
    )
    norm, reindexed, overflow = slots.reconcile_transition_slots([l1, l2, sh1, sh2])
    assert overflow == []
    assert [(s.symbol, s.slot_index) for s in norm] == [
        ("L1-USDT-SWAP", 1),
        ("L2-USDT-SWAP", 2),
        ("SH1-USDT-SWAP", 3),
        ("SH2-USDT-SWAP", 4),
    ]
    assert [(s.symbol, s.slot_index) for s in reindexed] == [
        ("SH1-USDT-SWAP", 3),
        ("SH2-USDT-SWAP", 4),
    ]

    # 2) Defensive >8 overflow: 6 long + 4 short = 10 active -> keep earliest 8, exit 2
    many = [
        slots.ActiveSlot(
            event_id=i,
            slot_index=((i - 1) % 6) + 1,
            symbol=f"C{i}-USDT-SWAP",
            direction="long" if i <= 6 else "short",
            entered_at=T0 - timedelta(minutes=20 - i),
            enter_reason="s1_slow" if i <= 6 else "t4_long_crowd",
            rule_tier=1,
            rule_sources=["s1_slow" if i <= 6 else "t4_long_crowd"],
            rule_tags=[slots.S1_RULE_TAG if i <= 6 else slots.T4_SHORT_RULE_TAG],
            strength=1.0,
            price_at_enter=1.0,
            current_price=1.0,
            snapshot={"ref_high": 1.1, "stop": 1.1} if i > 6 else {},
        )
        for i in range(1, 11)
    ]
    norm_ov, _, ov_exits = slots.reconcile_transition_slots(many)
    assert len(norm_ov) == 8
    assert sorted(s.slot_index for s in norm_ov) == list(range(1, 9))
    assert len(ov_exits) == 2
    for sl, reason in ov_exits:
        assert reason == "rank_drop"
        assert reason in ALLOWED_EXIT_REASONS
        assert sl.snapshot["exit_detail"] == "pool_merge_overflow"
        assert sl.symbol in {"C9-USDT-SWAP", "C10-USDT-SWAP"}

    # 3) DB tick issues UPDATE_SLOT_INDEX_SQL without writing any exit or enter events
    executed: list[tuple[str, tuple]] = []

    class FakeTransitionDB:
        async def execute(self, sql, *args):
            executed.append((sql, args))

        async def fetchval(self, sql, *args):
            if "INSERT INTO pick_slot_events" in sql:
                executed.append((sql, args))
                return 999
            return 0

        async def fetch(self, sql, *args):
            if "FROM cycle_type_events" in sql and "s1_slow" in sql:
                return [
                    {
                        "symbol": "L1-USDT-SWAP",
                        "cycle_id": 1,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": T0 - timedelta(hours=3),
                        "price_at": 1.0,
                        "ref_high": 1.05,
                        "metrics": "{}",
                        "start_price": 0.8,
                    }
                ]
            if "FROM market_features_1m" in sql:
                return [
                    {
                        "symbol": "L1-USDT-SWAP",
                        "time": T0 - timedelta(seconds=20),
                        "price": 1.02,
                        "ls": 0.85,
                        "tp": 1.1,
                        "funding": -0.001,
                        "oi": 5e6,
                    },
                    {
                        "symbol": "SH1-USDT-SWAP",
                        "time": T0 - timedelta(seconds=20),
                        "price": 0.88,
                        "ls": 1.3,
                        "tp": 0.9,
                        "funding": 0.0002,
                        "oi": 5e6,
                    },
                ]
            if "FROM feature_hourly" in sql:
                return [
                    {"symbol": "L1-USDT-SWAP", "vol_24h": 5e6},
                    {"symbol": "SH1-USDT-SWAP", "vol_24h": 5e6},
                ]
            if "FROM pick_slot_events" in sql and "exited_at IS NULL" in sql:
                return [
                    {
                        "id": 10,
                        "symbol": "L1-USDT-SWAP",
                        "direction": "long",
                        "slot_index": 1,
                        "entered_at": T0 - timedelta(hours=2),
                        "enter_reason": "s1_slow",
                        "rule_tier": 1,
                        "rule_sources": '["s1_slow"]',
                        "rule_tags": '["S1 慢逼空"]',
                        "strength": 1.0,
                        "snapshot": "{}",
                        "price_at_enter": 1.0,
                    },
                    {
                        "id": 11,
                        "symbol": "SH1-USDT-SWAP",
                        "direction": "short",
                        "slot_index": 1,
                        "entered_at": T0 - timedelta(hours=1),
                        "enter_reason": "t4_long_crowd",
                        "rule_tier": 1,
                        "rule_sources": '["t4_long_crowd"]',
                        "rule_tags": '["T4 多头拥挤回落"]',
                        "strength": 0.07,
                        "snapshot": json.dumps({"ref_high": 1.0, "stop": 1.0}),
                        "price_at_enter": 0.90,
                    },
                ]
            return []

    res = await slots.run_slots_db_tick(FakeTransitionDB(), T0, state={})
    assert res["reindexed"] == 1
    assert res["entered"] == 0 and res["exited"] == 0
    assert [(s.symbol, s.slot_index) for s in res["slots"]] == [
        ("L1-USDT-SWAP", 1),
        ("SH1-USDT-SWAP", 2),
    ]
    reindex_calls = [args for sql, args in executed if "SET slot_index = $2" in sql]
    assert reindex_calls == [(11, 2)]
    assert not any("SET exited_at" in sql for sql, _ in executed)
    assert not any("INSERT INTO pick_slot_events" in sql for sql, _ in executed)


async def test_source_tag_redis_v4_and_journal_by_source_never_mixes_directions():
    class FakeRedis:
        def __init__(self):
            self.store: dict[str, str] = {}

        async def set(self, key, val, ex=None):
            self.store[key] = val

    redis = FakeRedis()
    lg = slots.ActiveSlot(
        event_id=1,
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
        snapshot={"source": "case"},
        source="case",
    )
    sh = slots.ActiveSlot(
        event_id=2,
        slot_index=2,
        symbol="SHORT1-USDT-SWAP",
        direction="short",
        entered_at=T0,
        enter_reason="t4_long_crowd",
        rule_tier=1,
        rule_sources=["t4_long_crowd"],
        rule_tags=[slots.T4_SHORT_RULE_TAG],
        strength=0.06,
        price_at_enter=0.90,
        current_price=0.87,
        snapshot={"source": "both", "ref_high": 0.98, "stop": 0.98},
        source="both",
    )
    await slots.publish_slots_redis(
        redis, [sh, lg], updated_at=T0, sample_n=12, short_sample_n=4
    )
    assert slots.PICK_SLOTS_REDIS_KEY == "opportunities:pick_slots:v4"
    payload = json.loads(redis.store[slots.PICK_SLOTS_REDIS_KEY])
    assert payload["max_slots"] == 8
    assert payload["max_short"] == 4
    assert payload["sample_n"] == {"long": 12, "short": 4}
    assert "short_slots" not in payload
    got = [(s["slot_index"], s["direction"], s["source"]) for s in payload["slots"]]
    assert got == [
        (1, "long", "case"),
        (2, "short", "both"),
    ]

    # Journal summary splits strictly by (direction, source) and never mixes directions
    summary = slots.summarize_slot_journal_rows(
        [
            {
                "direction": "long",
                "snapshot": None,  # legacy row defaults to "feature"
                "x2_exit_reason": "top_exit",
                "x2_net": 0.10,
                "x2_alt_net": 0.02,
                "x2_filled_at": T0,
            },
            {
                "direction": "long",
                "snapshot": json.dumps({"source": "case"}),
                "x2_exit_reason": "sl",
                "x2_net": -0.10,
                "x2_alt_net": 0.0,
                "x2_filled_at": T0,
            },
            {
                "direction": "short",
                "snapshot": json.dumps({"source": "both"}),
                "x2_exit_reason": "time",
                "x2_net": 0.06,
                "x2_alt_net": -0.02,
                "x2_filled_at": T0,
            },
        ]
    )
    assert summary.x2.n == 2
    assert summary.short_e1a.n == 1
    assert summary.by_source.long_x2["feature"].n == 1
    assert summary.by_source.long_x2["feature"].mean_net == pytest.approx(0.10)
    assert summary.by_source.long_x2["case"].n == 1
    assert summary.by_source.long_x2["case"].mean_net == pytest.approx(-0.10)
    assert summary.by_source.long_x2["both"].n == 0
    assert summary.by_source.short_e1a["both"].n == 1
    assert summary.by_source.short_e1a["both"].mean_net == pytest.approx(0.06)
    assert summary.by_source.short_e1a["feature"].n == 0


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
            # Recent decision (< 15m ago) so only membership_changed triggers Jev.
            return {"decided_at": datetime.now(UTC) - timedelta(minutes=2)}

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

    # Short-side membership change triggers Jev v3 with full unified pool AND ticks demo
    async def fake_short_change(db, now, *, state=None):
        return {
            "slots": [long_slot, short_slot],
            "updated_at": now,
            "sample_n": 10,
            "short_sample_n": 2,
            "membership_changed": True,
            "long_membership_changed": False,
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

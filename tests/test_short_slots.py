"""Tests for T4 short slots (decision 37): separate 4-slot pool, E1a scoring, Jev."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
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


def test_jev_ignores_short_slots_in_prompt_and_baselines():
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
        snapshot={},
    )
    short_slot = slots.ActiveSlot(
        event_id=2,
        slot_index=1,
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
    # Request payload, rule_top2, and random2 all ignore short_slot
    req, _input_hash, lookup = chooser.build_jev_request(
        [long_slot, short_slot], open_positions_count=0, now=T0
    )
    assert [s["symbol"] for s in req["state"]["slots"]] == ["LONG1-USDT-SWAP"]
    assert list(lookup) == [chooser.slot_choice_key("LONG1-USDT-SWAP")]
    rule2 = chooser.rule_top2_baseline([long_slot, short_slot])
    assert [p.symbol for p in rule2] == ["LONG1-USDT-SWAP"]
    rand2 = chooser.deterministic_random_top2([long_slot, short_slot], 42)
    assert [p.symbol for p in rand2] == ["LONG1-USDT-SWAP"]
    # With ONLY short slots, Jev chooser never triggers
    assert (
        chooser.should_run_chooser(
            slots=[short_slot],
            membership_changed=True,
            last_decided_at=None,
            open_positions_count=0,
            now=T0,
        )
        is None
    )


def test_api_picks_slots_exposes_separate_short_slots_without_jev():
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
            if "FROM pick_slot_events" in sql and "exited_at IS NULL" in sql:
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

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: FakeRedis()

    client = TestClient(app)
    resp = client.get("/api/picks/slots")
    assert resp.status_code == 200
    body = resp.json()
    assert body["max_slots"] == 8
    assert body["max_short_slots"] == 4
    assert [s["symbol"] for s in body["slots"]] == ["LONG1-USDT-SWAP"]
    assert [s["symbol"] for s in body["short_slots"]] == ["SHORT1-USDT-SWAP"]
    sh = body["short_slots"][0]
    assert sh["direction"] == "short"
    assert sh["slot_index"] == 1
    assert sh["ref_high"] == pytest.approx(0.98)
    assert sh["stop_price"] == pytest.approx(0.98)
    assert sh["ret_since_entry"] == pytest.approx(1.0 - 0.85 / 0.90)
    assert sh["jev_chosen"] is False

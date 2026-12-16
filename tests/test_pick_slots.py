"""Tests for 8 live pick slots, Jev chooser, demo-bot Jev path, and Jev key store."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

from backend.api.auth import current_user
from backend.api.routes import jev_settings
from backend.config.ai_key_store import AIConfig, KeyStore
from backend.config.jev_key_store import JevConfig, JevKeyStore, mask_jev_key
from backend.opportunities import chooser as ch
from backend.opportunities import slots as sl
from backend.trading import executor as ex

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
T0 = datetime(2026, 12, 16, 14, 0, 0, tzinfo=timezone.utc)


def _minute(
    stamp: datetime,
    price: float = 10.0,
    *,
    funding: float = 0.0001,
    ls: float = 1.0,
    tp: float = 1.0,
    oi: float = 50000.0,
) -> dict:
    return {
        "time": stamp,
        "price": price,
        "funding": funding,
        "ls": ls,
        "tp": tp,
        "oi": oi,
    }


def _slot(
    idx: int,
    symbol: str,
    direction: str = "long",
    *,
    tier: int = 1,
    strength: float = 1.5,
    entered_at: datetime = T0,
    price: float = 10.0,
) -> sl.ActiveSlot:
    return sl.ActiveSlot(
        event_id=idx,
        slot_index=idx,
        symbol=symbol,
        direction=direction,
        entered_at=entered_at,
        enter_reason="s1_slow",
        rule_tier=tier,
        rule_sources=["s1_slow"],
        rule_tags=["逼空·慢(BICO型)"],
        strength=strength,
        price_at_enter=price,
        current_price=price,
        snapshot={"vol_24h_usd": 5_000_000.0, "funding": -0.001, "ls": 0.8},
    )


def _jev_ok_body(
    slots: list[sl.ActiveSlot],
    best_choice: str,
    probs: dict[str, float],
    tp_map: dict[int, float],
    model: str = "jev-2026-12",
) -> dict:
    answers: dict = {
        "best": {
            "choice": best_choice,
            "confidence": 0.72,
            "probabilities": probs,
        }
    }
    for i in range(1, len(slots) + 1):
        answers[f"tp_{i}"] = {"noul": tp_map.get(i, 0.30)}
    return {"model": model, "answers": answers}


def test_migration_mirrored_verbatim_and_rollback_present():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_pick_slots.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_pick_slots.sql").read_text().strip()
    assert migration in init_db
    assert "DROP TABLE IF EXISTS jev_decisions" in rollback
    assert "DROP TABLE IF EXISTS pick_slot_events" in rollback


def test_hard_bans_cover_all_rules():
    fresh = _minute(T0 - timedelta(minutes=1), price=1.5)
    assert (
        sl.check_hard_bans(
            "BTC-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=9e9,
            warning_state=None,
            has_active_squeeze=False,
            now=T0,
        )
        == "excluded_major"
    )
    assert (
        sl.check_hard_bans(
            "ETH-USDT-SWAP",
            "short",
            minute=fresh,
            vol_24h=9e9,
            warning_state=None,
            has_active_squeeze=False,
            now=T0,
        )
        == "excluded_major"
    )
    stale = _minute(T0 - timedelta(minutes=6), price=1.5)
    assert (
        sl.check_hard_bans(
            "SOL-USDT-SWAP",
            "long",
            minute=stale,
            vol_24h=5e6,
            warning_state=None,
            has_active_squeeze=False,
            now=T0,
        )
        == "stale_data"
    )
    assert (
        sl.check_hard_bans(
            "SOL-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=500_000.0,
            warning_state=None,
            has_active_squeeze=False,
            now=T0,
        )
        == "low_volume"
    )
    avoid_min = _minute(T0 - timedelta(minutes=1), price=1.5, funding=-0.001, ls=1.35)
    assert (
        sl.check_hard_bans(
            "ALT-USDT-SWAP",
            "short",
            minute=avoid_min,
            vol_24h=5e6,
            warning_state="past_top",
            has_active_squeeze=False,
            now=T0,
        )
        == "hint_avoid"
    )
    assert (
        sl.check_hard_bans(
            "ALT-USDT-SWAP",
            "short",
            minute=fresh,
            vol_24h=5e6,
            warning_state=None,
            has_active_squeeze=True,
            now=T0,
        )
        == "active_squeeze"
    )
    assert (
        sl.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state="lit",
            has_active_squeeze=False,
            now=T0,
        )
        == "warning_lit"
    )
    assert (
        sl.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state="past_top",
            has_active_squeeze=False,
            now=T0,
        )
        == "warning_past_top"
    )
    assert (
        sl.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state=None,
            has_active_squeeze=False,
            now=T0,
        )
        is None
    )


def test_build_candidates_ranks_by_tier_and_strength_and_merges_sources():
    m = {
        sym: _minute(T0 - timedelta(minutes=1), price=1.0, funding=0.0001, ls=1.3)
        for sym in (
            "S1-USDT-SWAP",
            "T1-USDT-SWAP",
            "RKT-USDT-SWAP",
            "R1L-USDT-SWAP",
            "BTC-USDT-SWAP",
        )
    }
    vols = {sym: 3_000_000.0 for sym in m}
    ranked, banned = sl.build_candidates(
        r1_picks=[
            {
                "symbol": "S1-USDT-SWAP",
                "direction": "long",
                "rank": 1,
                "score": 0.9,
                "rule_reasons": ["上涨模型第1名"],
            },
            {
                "symbol": "R1L-USDT-SWAP",
                "direction": "long",
                "rank": 2,
                "score": 0.8,
                "rule_reasons": ["上涨模型第2名"],
            },
            {
                "symbol": "BTC-USDT-SWAP",
                "direction": "long",
                "rank": 1,
                "score": 0.99,
                "rule_reasons": [],
            },
        ],
        cycle_types=[
            {
                "symbol": "T1-USDT-SWAP",
                "cycle_id": 10,
                "kind": "top",
                "type": "t1_blowoff",
                "ref_high": 1.25,
                "metrics": {"vol_x": 5.0},
            }
        ],
        active_squeezes=[
            {
                "symbol": "S1-USDT-SWAP",
                "cycle_id": 11,
                "kind": "pump",
                "squeeze_type": "s1_slow",
                "funding_bps_last": -30.0,
                "metrics": {"oi_chg_pct": 80.0},
            }
        ],
        active_rockets=[
            {
                "id": 9,
                "cycle_id": 12,
                "symbol": "RKT-USDT-SWAP",
                "rise_pct": 75.0,
                "hours_up": 2,
            }
        ],
        minutes=m,
        vol_24h_map=vols,
        warnings={},
        now=T0,
    )
    assert banned[("BTC-USDT-SWAP", "long")] == "excluded_major"
    keys = [(c.symbol, c.direction, c.rule_tier) for c in ranked]
    assert keys[0][2] == 1 and keys[1][2] == 1
    assert keys[2] == ("RKT-USDT-SWAP", "short", 2)
    assert keys[3] == ("R1L-USDT-SWAP", "long", 3)
    s1_cand = next(c for c in ranked if c.symbol == "S1-USDT-SWAP")
    assert set(s1_cand.rule_sources) == {"r1_long", "s1_slow"}


def test_hysteresis_entry_dwell_eviction_and_immediate_ban():
    syms = [f"C{i:02d}-USDT-SWAP" for i in range(1, 16)]
    minutes = {s: _minute(T0 - timedelta(minutes=1), price=2.0) for s in syms}
    vols = {s: 5_000_000.0 for s in syms}
    cands = [
        sl.SlotCandidate(
            symbol=s,
            direction="long",
            rule_tier=1,
            rule_sources=["r1_long"],
            rule_tags=["r1"],
            strength=float(20 - i),
            price=2.0,
            vol_24h=5_000_000.0,
        )
        for i, s in enumerate(syms, start=1)
    ]

    # Tick 1: first minute in top 8 -> no entries yet, streaks become 1.
    active, streaks, entered, exited, changed = sl.apply_hysteresis(
        [],
        {},
        cands,
        minutes=minutes,
        vol_24h_map=vols,
        warnings={},
        squeeze_syms=set(),
        now=T0,
    )
    assert active == [] and entered == [] and exited == [] and not changed
    assert streaks[("C01-USDT-SWAP", "long")] == 1

    # Tick 2 (1m later): 2nd consecutive minute -> top 8 enter, capped at 8.
    t1 = T0 + timedelta(minutes=1)
    m1 = {s: _minute(t1 - timedelta(seconds=30), price=2.0) for s in syms}
    active, streaks, entered, exited, changed = sl.apply_hysteresis(
        active,
        streaks,
        cands,
        minutes=m1,
        vol_24h_map=vols,
        warnings={},
        squeeze_syms=set(),
        now=t1,
    )
    assert len(active) == 8 and len(entered) == 8 and changed
    assert [s.slot_index for s in active] == list(range(1, 9))

    # Tick 3 (dwell = 2m < 5m): C01 drops to rank 14, C02 gets hard-banned ("lit").
    # C01 must STAY (dwell < 5m), C02 must be evicted IMMEDIATELY.
    t2 = t1 + timedelta(minutes=2)
    m2 = {s: _minute(t2 - timedelta(seconds=30), price=2.0) for s in syms}
    reordered = [c for c in cands if c.symbol != "C01-USDT-SWAP"] + [cands[0]]
    active, streaks, entered, exited, changed = sl.apply_hysteresis(
        active,
        streaks,
        reordered,
        minutes=m2,
        vol_24h_map=vols,
        warnings={"C02-USDT-SWAP": "lit"},
        squeeze_syms=set(),
        now=t2,
    )
    assert any(s.symbol == "C01-USDT-SWAP" for s in active)
    assert exited == [(exited[0][0], "banned")]
    assert exited[0][0].symbol == "C02-USDT-SWAP"
    assert changed

    # Tick 4 (dwell = 6m >= 5m): C01 at rank 14 (> 12) is now evicted as rank_drop.
    t3 = t1 + timedelta(minutes=6)
    m3 = {s: _minute(t3 - timedelta(seconds=30), price=2.0) for s in syms}
    active, streaks, entered, exited, changed = sl.apply_hysteresis(
        active,
        streaks,
        reordered,
        minutes=m3,
        vol_24h_map=vols,
        warnings={"C02-USDT-SWAP": "lit"},
        squeeze_syms=set(),
        now=t3,
    )
    assert all(s.symbol != "C01-USDT-SWAP" for s in active)
    assert any(s.symbol == "C01-USDT-SWAP" and r == "rank_drop" for s, r in exited)


def test_slot_to_item_sample_badge_threshold():
    slot = _slot(1, "AAA-USDT-SWAP", "long", price=10.0)
    slot.current_price = 10.5
    low = sl.slot_to_item(slot, sample_n=29)
    assert low.badge == sl.SAMPLE_BADGE_TEXT
    assert low.ret_since_entry == pytest.approx(0.05)
    high = sl.slot_to_item(slot, sample_n=30)
    assert high.badge is None


def test_build_jev_request_contains_market_data_only_and_parse_gate():
    s1 = _slot(1, "AAA-USDT-SWAP", "long", tier=1, strength=2.0)
    s2 = _slot(2, "BBB-USDT-SWAP", "short", tier=2, strength=1.2)
    req, h1, lookup = ch.build_jev_request([s1, s2], open_positions_count=0, now=T0)
    req2, h2, _ = ch.build_jev_request([s2, s1], open_positions_count=0, now=T0)
    assert h1 == h2
    dumped = json.dumps(req).lower()
    for forbidden in ("balance", "uid", "api_key", "secret", "passphrase", "equity"):
        assert forbidden not in dumped
    assert req["state"]["schema_version"] == ch.SCHEMA_VERSION
    assert "none" in req["questions"]["best"]["criteria"]

    # tp_1=0.45 passes >= 0.42 gate; tp_2=0.41 fails gate.
    body = _jev_ok_body(
        [s1, s2],
        "AAA-USDT-SWAP:long",
        {"AAA-USDT-SWAP:long": 0.6, "BBB-USDT-SWAP:short": 0.3, "none": 0.1},
        {1: 0.45, 2: 0.41},
    )
    model_id, picks = ch.parse_and_select_jev_picks(body, lookup)
    assert model_id == "jev-2026-12"
    assert len(picks) == 1
    assert picks[0].symbol == "AAA-USDT-SWAP" and picks[0].tp_prob == 0.45

    # best.choice == "none" -> cash regardless of tp probs.
    body_none = _jev_ok_body(
        [s1, s2],
        "none",
        {"AAA-USDT-SWAP:long": 0.2, "BBB-USDT-SWAP:short": 0.1, "none": 0.7},
        {1: 0.60, 2: 0.55},
    )
    _, picks_none = ch.parse_and_select_jev_picks(body_none, lookup)
    assert picks_none == []

    # Unknown choice fails validation.
    bad = _jev_ok_body([s1, s2], "FAKE-USDT-SWAP:long", {"none": 1.0}, {1: 0.5, 2: 0.5})
    with pytest.raises(ValueError):
        ch.parse_and_select_jev_picks(bad, lookup)


@pytest.mark.asyncio
async def test_null_chooser_and_jev_chooser_errors_timeout_and_breaker():
    s1 = _slot(1, "AAA-USDT-SWAP", "long")
    null_res = await ch.NullChooser().choose([s1], open_positions_count=0, now=T0)
    assert null_res.chooser_kind == "null"
    assert null_res.status == "no_key"
    assert null_res.picks == []

    now_sec = [100.0]
    breaker = ch.CircuitBreaker(
        threshold=3, cooldown_seconds=300.0, clock=lambda: now_sec[0]
    )
    cfg = JevConfig(api_key=SecretStr("jev-test-secret-1234"))

    # 1. HTTP 401/422/429/529 fail closed & trip circuit breaker after 3 errors.
    calls = {"n": 0}
    statuses = [401, 429, 529]

    def err_handler(request: httpx.Request) -> httpx.Response:
        code = statuses[calls["n"]]
        calls["n"] += 1
        return httpx.Response(code, json={"error": "denied"})

    chooser = ch.JevChooser(
        config=cfg, breaker=breaker, transport=httpx.MockTransport(err_handler)
    )
    for expected_code in statuses:
        res = await chooser.choose([s1], open_positions_count=0, now=T0)
        assert res.status == "error"
        assert res.error == f"http_{expected_code}"
        assert res.picks == []
    assert breaker.is_open()

    # 4th call while breaker open does NOT hit HTTP.
    res_open = await chooser.choose([s1], open_positions_count=0, now=T0)
    assert res_open.status == "circuit_open"
    assert calls["n"] == 3

    # Advance past 5m cooldown -> succeeds and resets breaker.
    now_sec[0] = 450.0
    assert not breaker.is_open()
    ok_body = _jev_ok_body(
        [s1], "AAA-USDT-SWAP:long", {"AAA-USDT-SWAP:long": 0.7, "none": 0.3}, {1: 0.51}
    )

    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/systemone"
        assert request.headers["Authorization"] == "Bearer jev-test-secret-1234"
        return httpx.Response(200, json=ok_body)

    chooser_ok = ch.JevChooser(
        config=cfg, breaker=breaker, transport=httpx.MockTransport(ok_handler)
    )
    res_ok = await chooser_ok.choose([s1], open_positions_count=0, now=T0)
    assert res_ok.status == "ok"
    assert len(res_ok.picks) == 1
    assert breaker.consecutive_failures == 0

    # Timeout fails closed.
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    chooser_to = ch.JevChooser(
        config=cfg,
        breaker=ch.CircuitBreaker(),
        transport=httpx.MockTransport(timeout_handler),
    )
    res_to = await chooser_to.choose([s1], open_positions_count=0, now=T0)
    assert res_to.status == "error" and res_to.error == "timeout" and res_to.picks == []


def test_cadence_and_baselines_and_causal_outcome_scoring():
    slots = [
        _slot(1, "AAA-USDT-SWAP", "long", tier=1, strength=1.9),
        _slot(2, "BBB-USDT-SWAP", "short", tier=2, strength=1.5),
        _slot(3, "CCC-USDT-SWAP", "long", tier=3, strength=0.9),
    ]
    assert (
        ch.should_run_chooser(
            slots=[],
            membership_changed=True,
            last_decided_at=None,
            open_positions_count=0,
            now=T0,
        )
        is None
    )
    assert (
        ch.should_run_chooser(
            slots=slots,
            membership_changed=True,
            last_decided_at=T0 - timedelta(minutes=1),
            open_positions_count=2,
            now=T0,
        )
        == "slot_change"
    )
    assert (
        ch.should_run_chooser(
            slots=slots,
            membership_changed=False,
            last_decided_at=T0 - timedelta(minutes=15),
            open_positions_count=1,
            now=T0,
        )
        == "periodic"
    )
    assert (
        ch.should_run_chooser(
            slots=slots,
            membership_changed=False,
            last_decided_at=T0 - timedelta(minutes=20),
            open_positions_count=2,
            now=T0,
        )
        is None
    )

    r1 = ch.deterministic_random_top2(slots, decision_id=42)
    r2 = ch.deterministic_random_top2(slots, decision_id=42)
    assert [p.key for p in r1] == [p.key for p in r2]
    assert len(r1) == 2

    top2 = ch.rule_top2_baseline(slots)
    assert [p.symbol for p in top2] == ["AAA-USDT-SWAP", "BBB-USDT-SWAP"]

    # Score causal final-minute path: 1440 bars for 24h coverage (>= 95%), TP10 hit.
    ebt = T0 + timedelta(minutes=1)
    now = ebt + timedelta(hours=49)
    bars = [
        {
            "time": ebt + timedelta(minutes=m),
            "price_close": 11.2 if m >= 60 else 10.1,
            "price_high": 11.2 if m >= 60 else 10.2,
            "price_low": 9.9,
        }
        for m in range(1, 2881)
    ]
    outs, tp10, valid_n, avg_ret, censored = ch.score_pick_group(
        [{"symbol": "AAA-USDT-SWAP", "direction": "long"}],
        ebt,
        {("AAA-USDT-SWAP", ebt): 10.0},
        {"AAA-USDT-SWAP": bars},
        now,
    )
    assert tp10 == 1 and valid_n == 1 and not censored
    assert avg_ret == pytest.approx(0.12)
    assert outs[0]["first_touch"] == "tp10"


@pytest.mark.asyncio
async def test_scoreboard_promotion_gate():
    class FakeDB:
        def __init__(self, row):
            self.row = row

        async def fetchrow(self, _sql):
            return self.row

    sb_pass = await ch.read_jev_scoreboard(
        FakeDB(
            {
                "jev_n": 30,
                "jev_tp10": 13,
                "jev_avg_ret_24h": 0.04,
                "rand_n": 30,
                "rand_tp10": 10,
                "rand_avg_ret_24h": 0.01,
                "rule_n": 30,
                "rule_tp10": 11,
                "rule_avg_ret_24h": 0.02,
            }
        )
    )
    assert sb_pass.gate_passed is True

    sb_small = await ch.read_jev_scoreboard(
        FakeDB(
            {
                "jev_n": 29,
                "jev_tp10": 15,
                "jev_avg_ret_24h": 0.05,
                "rand_n": 29,
                "rand_tp10": 9,
                "rand_avg_ret_24h": 0.01,
                "rule_n": 29,
                "rule_tp10": 10,
                "rule_avg_ret_24h": 0.01,
            }
        )
    )
    assert sb_small.gate_passed is False


@pytest.mark.asyncio
async def test_pick_slots_tick_never_holds_db_lock_during_jev_http(monkeypatch):
    from backend.features import runtime as rt

    events: list[str] = []
    lock_held = {"active": False}

    class FakeDB:
        async def fetchval(self, sql, *args):
            return 0

        async def fetchrow(self, sql, *args):
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(self, slots, *, open_positions_count, now):
            assert not lock_held["active"], "DB lock held during Jev HTTP!"
            events.append("http_choose")
            return ch.ChooserResult(
                chooser_kind="jev",
                status="none",
                model_id="jev-latest",
                picks=[],
                request_json={},
                input_hash="abc",
            )

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = ch.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(tick_jev=lambda *a, **kw: asyncio.sleep(0))

    async def fake_job(name, fn, *, with_connection=False):
        lock_held["active"] = True
        events.append("lock_enter")
        try:
            await fn(FakeDB())
        finally:
            lock_held["active"] = False
            events.append("lock_exit")

    async def fake_run_slots(db, now, *, state=None):
        return {
            "slots": [_slot(1, "AAA-USDT-SWAP", "long")],
            "updated_at": now,
            "sample_n": 10,
            "membership_changed": True,
        }

    async def fake_record(db, **kwargs):
        events.append("record_decision")
        return 77, [], []

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_record)

    await runtime.pick_slots_tick()
    assert events == ["lock_enter", "lock_exit", "http_choose", "record_decision"]


async def _noop(val):
    return val


@pytest.mark.asyncio
async def test_demo_trader_jev_demo_only_max_two_and_cooldown():
    trader = ex.DemoTrader(SimpleNamespace())

    # Strictly ignores env="live".
    called = {"acquire": False}

    class GuardPool:
        def acquire(self):
            called["acquire"] = True
            raise AssertionError("live env must never touch pool")

    await trader.tick_jev(GuardPool(), env="live")
    assert not called["acquire"]

    # Test open_jev_candidates: enforces max 2, 24h cooldown, no swap of existing.
    inserted: list[tuple] = []
    submitted: list[str] = []

    class FakeDB:
        async def fetchrow(self, sql, *args):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 99,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": json.dumps(
                        [
                            {"symbol": "AAA-USDT-SWAP", "direction": "long"},
                            {"symbol": "BBB-USDT-SWAP", "direction": "short"},
                            {"symbol": "CCC-USDT-SWAP", "direction": "long"},
                        ]
                    ),
                }
            return None

        async def fetch(self, sql, *args):
            # 1 open Jev position already held (OLD-USDT-SWAP) -> never swapped,
            # leaving only 1 remaining slot up to max 2.
            if "source = 'jev'" in sql:
                return [{"id": 1, "symbol": "OLD-USDT-SWAP", "side": "long"}]
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "created_at > $3" in sql:
                # AAA is on 24h cooldown; BBB and CCC are not.
                return 1 if args[0] == "AAA-USDT-SWAP" else None
            if "INSERT INTO trade_bot_trades" in sql:
                inserted.append(args)
                return len(inserted) + 10
            return None

        async def execute(self, sql, *args):
            return None

    class FakeClient:
        async def balance(self):
            return {"total_eq": "10000"}

    async def fake_submit(db, client, settings, trade_id, sym, side, cl_ord_id, now):
        submitted.append(f"{sym}:{side}")
        return True

    trader._submit = fake_submit
    settings = {
        "jev_enabled": True,
        "jev_max_positions": 2,
        "daily_loss_pct": Decimal("0.03"),
        "stopped_day": None,
        "pct": Decimal("0.1"),
    }
    await trader.open_jev_candidates(
        FakeDB(), FakeClient(), settings, 99, [], T0, account_uid="demo-1"
    )
    # AAA skipped for cooldown_24h, BBB submitted (fills 2/2), CCC skipped as full.
    assert submitted == ["BBB-USDT-SWAP:short"]
    reasons = {row[1]: row[5] for row in inserted}
    assert reasons["AAA-USDT-SWAP"] == "cooldown_24h"
    assert reasons["BBB-USDT-SWAP"] is None
    assert reasons["CCC-USDT-SWAP"] == "full"


def test_jev_key_store_isolation_and_routes_masking_no_store(tmp_path: Path):
    ai_store = KeyStore(tmp_path)
    ai_store.save(
        AIConfig(
            provider="deepseek",
            api_key=SecretStr("sk-deepseek-secret-0001"),
            base_url="https://api.deepseek.com/v1",
            model="deepseek-v4-pro",
        )
    )
    jev_store = JevKeyStore(ai_store)
    assert jev_store.load() is None

    fake_settings = SimpleNamespace(
        jev_store=lambda: jev_store,
        jev_config=lambda: jev_store.load(),
    )
    app = FastAPI()
    app.state.settings = fake_settings
    app.include_router(jev_settings.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: SimpleNamespace(username="op")

    client = TestClient(app)
    r0 = client.get("/api/settings/jev-config/status")
    assert r0.status_code == 200
    assert r0.headers["cache-control"] == "no-store"
    assert r0.json()["configured"] is False

    secret = "jev-live-key-value-9876"
    r1 = client.post("/api/settings/jev-config", json={"api_key": secret})
    assert r1.status_code == 200
    assert r1.headers["cache-control"] == "no-store"
    body1 = r1.json()
    assert body1["configured"] is True
    assert body1["masked_api_key"] == "••••••••9876"
    assert secret not in r1.text
    assert mask_jev_key(jev_store.load()) == "••••••••9876"

    # DeepSeek config untouched.
    loaded_ai = ai_store.load()
    assert loaded_ai is not None
    assert loaded_ai.provider == "deepseek"
    assert loaded_ai.api_key.get_secret_value() == "sk-deepseek-secret-0001"

    r2 = client.delete("/api/settings/jev-config")
    assert r2.status_code == 204
    assert r2.headers["cache-control"] == "no-store"
    assert jev_store.load() is None
    assert ai_store.load() is not None

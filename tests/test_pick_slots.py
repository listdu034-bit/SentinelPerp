"""Tests for 8 long-entry slots, exit-signal monitor, Jev v2-long, and key store."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

from backend.api.auth import current_user
from backend.api.routes import jev_settings
from backend.config.jev_key_store import JevConfig, JevKeyStore, mask_jev_key
from backend.config.key_store import AIConfig, KeyStore
from backend.opportunities import chooser, exit_signals, picks, slots
from backend.trading import executor

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
T0 = datetime(2026, 12, 16, 14, 0, 0, tzinfo=timezone.utc)


def _minute(
    stamp: datetime,
    price: float = 10.0,
    *,
    funding: float = 0.0001,
    ls: float | None = 1.0,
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
) -> slots.ActiveSlot:
    return slots.ActiveSlot(
        event_id=idx,
        slot_index=idx,
        symbol=symbol,
        direction=direction,
        entered_at=entered_at,
        enter_reason="s1_slow",
        rule_tier=tier,
        rule_sources=["s1_slow"],
        rule_tags=["S1 慢逼空"],
        strength=strength,
        price_at_enter=price,
        current_price=price,
        snapshot={"vol_24h_usd": 5_000_000.0, "funding": -0.001, "ls": 0.8},
    )


def _jev_ok_body(
    slot_list: list[slots.ActiveSlot],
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
    for i in range(1, len(slot_list) + 1):
        answers[f"tp_{i}"] = {"noul": tp_map.get(i, 0.30)}
    return {"model": model, "answers": answers}


def test_migration_mirrored_verbatim_and_rollback_present():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_pick_slots.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_pick_slots.sql").read_text().strip()
    assert migration in init_db
    assert "jev_exit_observations" in migration
    assert "'signal'" in migration
    assert "exit_signal TEXT" in migration
    assert "DROP TABLE IF EXISTS jev_decisions" in rollback
    assert "DROP TABLE IF EXISTS jev_exit_observations" in rollback
    assert "DROP TABLE IF EXISTS pick_slot_events" in rollback


def test_hard_bans_long_only_and_active_exit_signal_entry_ban():
    fresh = _minute(T0 - timedelta(minutes=1), price=1.5)
    assert (
        slots.check_hard_bans(
            "ALT-USDT-SWAP",
            "short",
            minute=fresh,
            vol_24h=5e6,
            warning_state=None,
            now=T0,
        )
        == "long_only"
    )
    assert (
        slots.check_hard_bans(
            "BTC-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=9e9,
            warning_state=None,
            now=T0,
        )
        == "excluded_major"
    )
    # picks.py keeps 5m freshness; slots & exit_signals use 10m SLOT_MINUTE_FRESHNESS.
    assert picks.MINUTE_FRESHNESS == timedelta(minutes=5)
    assert slots.SLOT_MINUTE_FRESHNESS == timedelta(minutes=10)
    assert exit_signals.SLOT_MINUTE_FRESHNESS == timedelta(minutes=10)
    for lag_min in (6, 9, 10):
        delayed = _minute(T0 - timedelta(minutes=lag_min), price=1.5)
        assert (
            slots.check_hard_bans(
                "SOL-USDT-SWAP",
                "long",
                minute=delayed,
                vol_24h=5e6,
                warning_state=None,
                now=T0,
            )
            is None
        )
    stale = _minute(T0 - timedelta(minutes=10, seconds=1), price=1.5)
    assert (
        slots.check_hard_bans(
            "SOL-USDT-SWAP",
            "long",
            minute=stale,
            vol_24h=5e6,
            warning_state=None,
            now=T0,
        )
        == "stale_data"
    )
    assert (
        slots.check_hard_bans(
            "SOL-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=500_000.0,
            warning_state=None,
            now=T0,
        )
        == "low_volume"
    )
    avoid_min = _minute(T0 - timedelta(minutes=1), price=1.5, funding=-0.001, ls=1.35)
    assert (
        slots.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=avoid_min,
            vol_24h=5e6,
            warning_state="past_top",
            now=T0,
        )
        == "hint_avoid"
    )
    assert (
        slots.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state="lit",
            now=T0,
        )
        == "warning_lit"
    )
    assert (
        slots.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state="past_top",
            now=T0,
        )
        == "warning_past_top"
    )
    exit_sigs = (
        "top_watch",
        "t1_blowoff",
        "t2_post_short",
        "t3_broke",
        "t4_long_crowd",
    )
    for sig in exit_sigs:
        assert (
            slots.check_hard_bans(
                "ALT-USDT-SWAP",
                "long",
                minute=fresh,
                vol_24h=5e6,
                warning_state=None,
                active_exit_signal=sig,
                now=T0,
            )
            == f"exit_{sig}"
        )
    assert (
        slots.check_hard_bans(
            "ALT-USDT-SWAP",
            "long",
            minute=fresh,
            vol_24h=5e6,
            warning_state=None,
            active_exit_signal=None,
            now=T0,
        )
        is None
    )


def test_build_candidates_rise_types_only_and_s4_gates():
    syms = (
        "S1SQ-USDT-SWAP",
        "S1EV-USDT-SWAP",
        "S4OK-USDT-SWAP",
        "S4RISE-USDT-SWAP",
        "S4LS-USDT-SWAP",
        "S4NOSTART-USDT-SWAP",
        "S4NOLS-USDT-SWAP",
        "S2-USDT-SWAP",
        "S3-USDT-SWAP",
        "R1L-USDT-SWAP",
        "R1S-USDT-SWAP",
        "T1-USDT-SWAP",
        "T4-USDT-SWAP",
        "BANNED-USDT-SWAP",
        "BTC-USDT-SWAP",
    )
    m = {s: _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.90) for s in syms}
    m["S1SQ-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.35, ls=0.80)
    m["S1EV-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.85)
    m["S4OK-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.49, ls=1.19)
    m["S4RISE-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.50, ls=0.90)
    m["S4LS-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.20, ls=1.20)
    m["S4NOLS-USDT-SWAP"] = _minute(T0 - timedelta(minutes=1), price=1.20, ls=None)
    vols = {s: 3_000_000.0 for s in syms}
    ineligible_details: dict[str, str] = {}
    ranked, banned = slots.build_candidates(
        r1_picks=[
            {
                "symbol": "R1L-USDT-SWAP",
                "direction": "long",
                "rank": 1,
                "score": 0.99,
                "rule_reasons": ["上涨模型第1名", "未过顶"],
            },
            {
                "symbol": "R1S-USDT-SWAP",
                "direction": "short",
                "rank": 1,
                "score": 0.95,
                "rule_reasons": ["已过顶"],
            },
        ],
        cycle_types=[
            {
                "symbol": "S1EV-USDT-SWAP",
                "cycle_id": 10,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {"oi_chg_pct": 65.0, "pump_funding_bps": -18.0},
            },
            {
                "symbol": "S4OK-USDT-SWAP",
                "cycle_id": 11,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": 1.0,
                "metrics": {"oi_chg_pct": 42.0, "pump_funding_bps": -2.0},
            },
            {
                "symbol": "S4RISE-USDT-SWAP",
                "cycle_id": 12,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": 1.0,
                "metrics": {"oi_chg_pct": 40.0},
            },
            {
                "symbol": "S4LS-USDT-SWAP",
                "cycle_id": 13,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": 1.0,
                "metrics": {"oi_chg_pct": 40.0},
            },
            {
                "symbol": "S4NOSTART-USDT-SWAP",
                "cycle_id": 14,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": None,
                "metrics": {"oi_chg_pct": 40.0},
            },
            {
                "symbol": "S4NOLS-USDT-SWAP",
                "cycle_id": 15,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": 1.0,
                "metrics": {"oi_chg_pct": 40.0},
            },
            {
                "symbol": "S2-USDT-SWAP",
                "cycle_id": 16,
                "kind": "rise",
                "type": "s2_rocket",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "S3-USDT-SWAP",
                "cycle_id": 17,
                "kind": "rise",
                "type": "s3_retail_long",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "T1-USDT-SWAP",
                "cycle_id": 18,
                "kind": "top",
                "type": "t1_blowoff",
                "metrics": {},
            },
            {
                "symbol": "T4-USDT-SWAP",
                "cycle_id": 19,
                "kind": "top",
                "type": "t4_long_crowd",
                "metrics": {},
            },
            {
                "symbol": "BTC-USDT-SWAP",
                "cycle_id": 20,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "BANNED-USDT-SWAP",
                "cycle_id": 21,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
        ],
        active_squeezes=[
            {
                "symbol": "S1SQ-USDT-SWAP",
                "cycle_id": 22,
                "kind": "pump",
                "squeeze_type": "s1_slow",
                "first_at": T0 - timedelta(hours=3),
                "start_price": 1.0,
                "funding_bps_last": -30.0,
                "metrics": {"oi_chg_pct": 80.0},
            },
            {
                "symbol": "S2-USDT-SWAP",
                "cycle_id": 16,
                "kind": "pump",
                "squeeze_type": "s2_rocket",
                "funding_bps_last": -25.0,
                "metrics": {},
            },
            {
                "symbol": "S3-USDT-SWAP",
                "cycle_id": 17,
                "kind": "pump",
                "squeeze_type": "s3_retail_long",
                "funding_bps_last": -25.0,
                "metrics": {},
            },
        ],
        minutes=m,
        vol_24h_map=vols,
        warnings={},
        active_exits={"BANNED-USDT-SWAP": "top_watch"},
        now=T0,
        ineligible_details=ineligible_details,
    )
    assert banned[("BTC-USDT-SWAP", "long")] == "excluded_major"
    assert banned[("BANNED-USDT-SWAP", "long")] == "exit_top_watch"
    assert ineligible_details == {
        "S4RISE-USDT-SWAP": "s4_rise_ge_50",
        "S4LS-USDT-SWAP": "s4_ls_ge_1.2",
        "S4NOSTART-USDT-SWAP": "s4_missing_start_price",
        "S4NOLS-USDT-SWAP": "s4_missing_ls",
    }
    keys = [(c.symbol, c.direction, c.rule_tier) for c in ranked]
    assert keys == [
        ("S1EV-USDT-SWAP", "long", 1),
        ("S1SQ-USDT-SWAP", "long", 1),
        ("S4OK-USDT-SWAP", "long", 2),
    ]
    assert ranked[0].rule_tags == ["S1 慢逼空"]
    assert ranked[1].rule_tags == ["S1 慢逼空"]
    assert ranked[1].snapshot["oi_chg_pct"] == pytest.approx(80.0)
    assert ranked[1].snapshot["funding_bps"] == pytest.approx(-30.0)
    assert ranked[1].snapshot["rise_pct"] == pytest.approx(35.0)
    assert ranked[2].rule_tags == ["S4 加仓拉升·未拥挤"]
    assert ranked[2].snapshot["rise_pct"] == pytest.approx(49.0)


def test_candidate_ordering_tier_rise_and_first_at_tiebreak():
    syms = (
        "S1HIGH-USDT-SWAP",
        "S1LOW-USDT-SWAP",
        "S1NOSTART-USDT-SWAP",
        "S4EARLY-USDT-SWAP",
        "S4LATE-USDT-SWAP",
        "S4LOW-USDT-SWAP",
    )
    m = {
        "S1HIGH-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.80, ls=0.8),
        "S1LOW-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.15, ls=0.8),
        "S1NOSTART-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.05, ls=0.8),
        "S4EARLY-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.9),
        "S4LATE-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.20, ls=0.9),
        "S4LOW-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=1.08, ls=0.9),
    }
    vols = {s: 3_000_000.0 for s in syms}
    ranked, _ = slots.build_candidates(
        cycle_types=[
            {
                "symbol": "S1HIGH-USDT-SWAP",
                "cycle_id": 1,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=5),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "S1LOW-USDT-SWAP",
                "cycle_id": 2,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "S1NOSTART-USDT-SWAP",
                "cycle_id": 3,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=6),
                "start_price": None,
                "metrics": {},
            },
            {
                "symbol": "S4LATE-USDT-SWAP",
                "cycle_id": 4,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=2),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "S4EARLY-USDT-SWAP",
                "cycle_id": 5,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=4),
                "start_price": 1.0,
                "metrics": {},
            },
            {
                "symbol": "S4LOW-USDT-SWAP",
                "cycle_id": 6,
                "kind": "rise",
                "type": "s4_build",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.0,
                "metrics": {},
            },
        ],
        active_squeezes=[],
        minutes=m,
        vol_24h_map=vols,
        warnings={},
        now=T0,
    )
    assert [c.symbol for c in ranked] == [
        "S1LOW-USDT-SWAP",
        "S1HIGH-USDT-SWAP",
        "S1NOSTART-USDT-SWAP",
        "S4LOW-USDT-SWAP",
        "S4EARLY-USDT-SWAP",
        "S4LATE-USDT-SWAP",
    ]


def test_hysteresis_confirmation_empty_slots_and_exit_reasons():
    syms = [f"C{i:02d}-USDT-SWAP" for i in range(1, 15)]
    minutes = {s: _minute(T0 - timedelta(minutes=1), price=2.0, ls=0.8) for s in syms}
    vols = {s: 5_000_000.0 for s in syms}
    few_cands = [
        slots.SlotCandidate(
            symbol=s,
            direction="long",
            rule_tier=1 if i == 1 else 2,
            rule_sources=["s1_slow" if i == 1 else "s4_build"],
            rule_tags=[slots.S1_RULE_TAG if i == 1 else slots.S4_RULE_TAG],
            strength=1.0,
            price=2.0,
            vol_24h=5_000_000.0,
            rise_so_far=0.10 * i,
            first_at=T0 - timedelta(hours=2),
        )
        for i, s in enumerate(syms[:3], start=1)
    ]

    # Tick 1: 2-minute entry confirmation prevents immediate entry.
    active, streaks, entered, exited, changed = slots.apply_hysteresis(
        [], {}, few_cands, minutes=minutes, vol_24h_map=vols, warnings={}, now=T0
    )
    assert active == [] and entered == [] and exited == [] and not changed

    # Tick 2: only the 3 qualifying coins enter; slots #4..#8 stay empty.
    t1 = T0 + timedelta(minutes=1)
    m1 = {s: _minute(t1 - timedelta(seconds=30), price=2.0, ls=0.8) for s in syms}
    active, streaks, entered, exited, changed = slots.apply_hysteresis(
        active, streaks, few_cands, minutes=m1, vol_24h_map=vols, warnings={}, now=t1
    )
    assert [s.symbol for s in active] == syms[:3]
    assert [s.slot_index for s in active] == [1, 2, 3]
    assert len(entered) == 3 and changed

    # Tick 3 (10m later): 12 candidates exist and C01 drops to rank 12 — NO rank_drop!
    # C02 loses Tier 2 LS condition -> ineligible (s4_ls_ge_1.2).
    # C03 type cleared -> ineligible (type_cleared).
    t2 = t1 + timedelta(minutes=10)
    m2 = {s: _minute(t2 - timedelta(seconds=30), price=2.0, ls=0.8) for s in syms}
    other_cands = [
        slots.SlotCandidate(
            symbol=s,
            direction="long",
            rule_tier=1,
            rule_sources=["s1_slow"],
            rule_tags=[slots.S1_RULE_TAG],
            strength=1.0,
            price=2.0,
            vol_24h=5_000_000.0,
            rise_so_far=0.05 * i,
            first_at=T0 - timedelta(hours=1),
        )
        for i, s in enumerate(syms[3:], start=1)
    ]
    many_cands = other_cands + [few_cands[0]]
    active, streaks, entered, exited, changed = slots.apply_hysteresis(
        active,
        streaks,
        many_cands,
        minutes=m2,
        vol_24h_map=vols,
        warnings={},
        ineligible_details={"C02-USDT-SWAP": "s4_ls_ge_1.2"},
        now=t2,
    )
    assert [s.symbol for s in active] == ["C01-USDT-SWAP"]
    by_sym = {s.symbol: (reason, s.snapshot.get("exit_detail")) for s, reason in exited}
    assert by_sym == {
        "C02-USDT-SWAP": ("ineligible", "s4_ls_ge_1.2"),
        "C03-USDT-SWAP": ("ineligible", "type_cleared"),
    }

    # Tick 4: C01 triggers an active T1 exit signal -> immediate 'banned' eviction;
    # waiting candidates fill up to MAX_SLOTS (8).
    t3 = t2 + timedelta(minutes=1)
    m3 = {s: _minute(t3 - timedelta(seconds=30), price=2.0, ls=0.8) for s in syms}
    active, streaks, entered, exited, changed = slots.apply_hysteresis(
        active,
        streaks,
        other_cands,
        minutes=m3,
        vol_24h_map=vols,
        warnings={},
        active_exits={"C01-USDT-SWAP": "t1_blowoff"},
        now=t3,
    )
    assert any(
        s.symbol == "C01-USDT-SWAP"
        and r == "banned"
        and s.snapshot.get("exit_detail") == "exit_t1_blowoff"
        for s, r in exited
    )
    assert len(active) == slots.MAX_SLOTS


def test_slot_to_item_sample_badge_threshold():
    slot = _slot(1, "AAA-USDT-SWAP", "long", price=10.0)
    slot.current_price = 10.5
    slot.rule_tags = [
        "S1 慢逼空",
        "持仓 +95%",
        "资金费 -28.0bp",
        "负资金费",
    ]
    slot.snapshot = {
        "rise_pct": 28.4,
        "funding": -0.0028,
        "funding_bps": -28.0,
        "oi_chg_pct": 95.0,
        "ls": 0.84,
        "tp": 1.25,
        "vol_24h_usd": 8_500_000.0,
    }
    low = slots.slot_to_item(slot, sample_n=29)
    assert low.badge == slots.SAMPLE_BADGE_TEXT
    assert low.ret_since_entry == pytest.approx(0.05)
    assert low.rule_tags == ["S1 慢逼空"]
    assert low.rise_pct == pytest.approx(28.4)
    assert low.funding_bps == pytest.approx(-28.0)
    assert low.oi_chg_pct == pytest.approx(95.0)
    assert low.ls == pytest.approx(0.84)
    assert low.tp == pytest.approx(1.25)
    assert low.vol_24h_usd == pytest.approx(8_500_000.0)
    assert slots.slot_to_item(slot, sample_n=30).badge is None

    # Stale Redis SlotItem payloads also strip 负资金费 and legacy numeric chips.
    stale_payload = low.model_dump(mode="json")
    stale_payload["rule_tags"] = [
        "S1 慢逼空",
        "负资金费",
        "持仓 +104%",
        "资金费 -41.0bp",
        "拉升期资金费 −41 bps",
    ]
    cleaned = slots.SlotItem.model_validate(stale_payload)
    assert cleaned.rule_tags == ["S1 慢逼空"]

    # cycle_types s1_slow path also omits numeric tags and preserves snapshot metrics.
    m = {"S1E-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=2.0)}
    vols = {"S1E-USDT-SWAP": 4_000_000.0}
    ct_ranked, _ = slots.build_candidates(
        cycle_types=[
            {
                "symbol": "S1E-USDT-SWAP",
                "cycle_id": 99,
                "kind": "rise",
                "type": "s1_slow",
                "first_at": T0 - timedelta(hours=1),
                "start_price": 1.6,
                "metrics": {"oi_chg_pct": 65.0, "pump_funding_bps": -18.5},
            }
        ],
        active_squeezes=[],
        minutes=m,
        vol_24h_map=vols,
        warnings={},
        now=T0,
    )
    assert len(ct_ranked) == 1
    assert ct_ranked[0].rule_tags == ["S1 慢逼空"]
    assert ct_ranked[0].snapshot["rise_pct"] == pytest.approx(25.0)
    assert ct_ranked[0].snapshot["oi_chg_pct"] == pytest.approx(65.0)
    assert ct_ranked[0].snapshot["funding_bps"] == pytest.approx(-18.5)


def test_jev_v2_long_request_and_parse_gate():
    s1 = _slot(1, "AAA-USDT-SWAP", "long", tier=1, strength=2.0)
    s2 = _slot(2, "BBB-USDT-SWAP", "long", tier=2, strength=1.2)
    req, h1, lookup = chooser.build_jev_request(
        [s1, s2], open_positions_count=0, now=T0
    )
    req2, h2, _ = chooser.build_jev_request([s2, s1], open_positions_count=0, now=T0)
    assert h1 == h2
    assert req["state"]["schema_version"] == "jev-v2-long"
    assert req["state"]["direction"] == "long"
    assert set(req["questions"]["best"]["criteria"]) == {
        "AAA-USDT-SWAP",
        "BBB-USDT-SWAP",
        "none",
    }
    dumped = json.dumps(req).lower()
    for forbidden in ("balance", "uid", "api_key", "secret", "passphrase", "equity"):
        assert forbidden not in dumped

    body = _jev_ok_body(
        [s1, s2],
        "AAA-USDT-SWAP",
        {"AAA-USDT-SWAP": 0.6, "BBB-USDT-SWAP": 0.3, "none": 0.1},
        {1: 0.45, 2: 0.41},
    )
    model_id, picks = chooser.parse_and_select_jev_picks(body, lookup)
    assert model_id == "jev-2026-12"
    assert len(picks) == 1
    assert picks[0].symbol == "AAA-USDT-SWAP"
    assert picks[0].direction == "long"
    assert picks[0].tp_prob == 0.45

    body_none = _jev_ok_body(
        [s1, s2],
        "none",
        {"AAA-USDT-SWAP": 0.2, "BBB-USDT-SWAP": 0.1, "none": 0.7},
        {1: 0.60, 2: 0.55},
    )
    _, picks_none = chooser.parse_and_select_jev_picks(body_none, lookup)
    assert picks_none == []

    bad = _jev_ok_body([s1, s2], "FAKE-USDT-SWAP", {"none": 1.0}, {1: 0.5, 2: 0.5})
    with pytest.raises(ValueError):
        chooser.parse_and_select_jev_picks(bad, lookup)


@pytest.mark.asyncio
async def test_null_chooser_and_jev_chooser_errors_timeout_and_breaker():
    s1 = _slot(1, "AAA-USDT-SWAP", "long")
    null_res = await chooser.NullChooser().choose([s1], open_positions_count=0, now=T0)
    assert null_res.chooser_kind == "null" and null_res.status == "no_key"
    assert null_res.picks == []

    now_sec = [100.0]
    breaker = chooser.CircuitBreaker(
        threshold=3, cooldown_seconds=300.0, clock=lambda: now_sec[0]
    )
    cfg = JevConfig(api_key=SecretStr("jev-test-secret-1234"))

    calls = {"n": 0}
    statuses = [401, 429, 529]

    def err_handler(request: httpx.Request) -> httpx.Response:
        code = statuses[calls["n"]]
        calls["n"] += 1
        return httpx.Response(code, json={"error": "denied"})

    c = chooser.JevChooser(
        config=cfg, breaker=breaker, transport=httpx.MockTransport(err_handler)
    )
    for expected_code in statuses:
        res = await c.choose([s1], open_positions_count=0, now=T0)
        assert res.status == "error" and res.error == f"http_{expected_code}"
        assert res.picks == []
    assert breaker.is_open()

    res_open = await c.choose([s1], open_positions_count=0, now=T0)
    assert res_open.status == "circuit_open" and calls["n"] == 3

    now_sec[0] = 450.0
    ok_body = _jev_ok_body(
        [s1], "AAA-USDT-SWAP", {"AAA-USDT-SWAP": 0.7, "none": 0.3}, {1: 0.51}
    )

    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/systemone"
        assert request.headers["Authorization"] == "Bearer jev-test-secret-1234"
        return httpx.Response(200, json=ok_body)

    c_ok = chooser.JevChooser(
        config=cfg, breaker=breaker, transport=httpx.MockTransport(ok_handler)
    )
    res_ok = await c_ok.choose([s1], open_positions_count=0, now=T0)
    assert res_ok.status == "ok" and len(res_ok.picks) == 1
    assert breaker.consecutive_failures == 0

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    c_to = chooser.JevChooser(
        config=cfg,
        breaker=chooser.CircuitBreaker(),
        transport=httpx.MockTransport(timeout_handler),
    )
    res_to = await c_to.choose([s1], open_positions_count=0, now=T0)
    assert res_to.status == "error" and res_to.error == "timeout" and res_to.picks == []


def test_exit_signal_precedence_and_stale_signal_guard():
    opened = T0
    triggers = [
        exit_signals.ExitTrigger("past_top", opened + timedelta(minutes=5)),
        exit_signals.ExitTrigger("hint_avoid", opened + timedelta(minutes=6)),
        exit_signals.ExitTrigger("t2_post_short", opened + timedelta(minutes=7)),
        exit_signals.ExitTrigger("t3_broke", opened + timedelta(minutes=8)),
        exit_signals.ExitTrigger("t4_long_crowd", opened + timedelta(minutes=9)),
        exit_signals.ExitTrigger("t1_blowoff", opened + timedelta(minutes=10)),
        exit_signals.ExitTrigger("lit", opened + timedelta(minutes=11)),
        exit_signals.ExitTrigger("top_watch", opened + timedelta(minutes=12)),
    ]
    # Verify exact precedence chain by peeling top priority one by one.
    remaining = list(triggers)
    observed: list[str] = []
    while remaining:
        top = exit_signals.pick_highest_priority_exit(remaining, after=opened)
        assert top is not None
        observed.append(top.signal)
        remaining = [t for t in remaining if t.signal != top.signal]
    assert tuple(observed) == exit_signals.EXIT_PRECEDENCE

    # Stale-signal guard: event_at <= opened_at MUST be ignored.
    stale = [
        exit_signals.ExitTrigger("top_watch", opened - timedelta(minutes=2)),
        exit_signals.ExitTrigger("lit", opened),
    ]
    assert exit_signals.pick_highest_priority_exit(stale, after=opened) is None


def test_three_shadow_counterfactuals_causal_exit_bar_and_uncapped():
    ebt = T0 + timedelta(minutes=1)
    # 2880 final bars over (ebt, ebt + 48h]:
    # - Minute 30: price hits +11% (TP10 hit in bracket_only; uncapped keeps running!)
    # - Minute 59 (event_at = ebt + 59m 15s): top_watch fires -> causal exit fills at
    #   exit_bar_time = floor_minute(event_at) + 1m = ebt + 60m final close (+18%!).
    bars = []
    for m in range(1, 2881):
        px = 10.2
        if m == 30:
            px = 11.1
        elif 31 <= m < 60:
            px = 11.5
        elif m == 60:
            px = 11.8
        elif m > 60:
            px = 10.4
        bars.append(
            {
                "time": ebt + timedelta(minutes=m),
                "price_close": px,
                "price_high": px,
                "price_low": px,
            }
        )

    # Case A: signal fires AFTER TP10 -> bracket_only and signal_exit both cap at TP10,
    # while signal_exit_uncapped captures the +18% at exit_bar_time (minus 0.30% fee).
    ev_after_tp = [
        exit_signals.ExitTrigger("top_watch", ebt + timedelta(minutes=59, seconds=15))
    ]
    cf_a = chooser.simulate_long_counterfactuals(10.0, ebt, bars, ev_after_tp)
    assert not cf_a["censored"]
    assert cf_a["bracket_kind"] == "tp"
    assert cf_a["bracket_ret"] == pytest.approx(0.10 - 0.003)
    assert cf_a["signal_kind"] == "tp"
    assert cf_a["uncapped_kind"] == "signal"
    assert cf_a["uncapped_ret"] == pytest.approx(0.18 - 0.003)

    # Case B: signal fires BEFORE TP10 (minute 10.3 -> fills minute 11 close = 10.6)
    bars[10]["price_close"] = 10.6
    bars[10]["price_high"] = 10.6
    ev_before_tp = [
        exit_signals.ExitTrigger("lit", ebt + timedelta(minutes=10, seconds=20))
    ]
    cf_b = chooser.simulate_long_counterfactuals(10.0, ebt, bars, ev_before_tp)
    assert cf_b["signal_kind"] == "signal"
    assert cf_b["exit_signal"] == "lit"
    assert cf_b["exit_bar_time"] == (ebt + timedelta(minutes=11)).isoformat()
    assert cf_b["signal_ret"] == pytest.approx(0.06 - 0.003)
    assert cf_b["bracket_ret"] == pytest.approx(0.10 - 0.003)

    # Case C: stale event_at <= entry_bar_time is ignored (zero look-ahead).
    ev_stale = [exit_signals.ExitTrigger("top_watch", ebt)]
    cf_c = chooser.simulate_long_counterfactuals(10.0, ebt, bars, ev_stale)
    assert cf_c["signal_kind"] == "tp" and cf_c["exit_signal"] is None


@pytest.mark.asyncio
async def test_reconcile_exit_signal_double_close_guard_and_t3_warning():
    trader = executor.DemoTrader(SimpleNamespace())
    opened = T0 - timedelta(minutes=30)
    trade = {
        "id": 501,
        "symbol": "AAA-USDT-SWAP",
        "side": "long",
        "source": "jev",
        "opened_at": opened,
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "exit_signal": None,
        "entry_px": Decimal("10"),
        "cl_ord_id": "spj123",
    }
    pos = [{"inst_id": "AAA-USDT-SWAP", "side": "long", "margin_mode": "isolated"}]

    updates: list[dict] = []
    closed_calls: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            updates.append({"sql": sql, "args": args})

    class FakeClient:
        def __init__(self, *, already_closed: bool = False):
            self.already_closed = already_closed

        async def positions_history(self, symbol):
            if self.already_closed:
                u_ms = int((T0 - timedelta(seconds=10)).timestamp() * 1000)
                return [
                    {
                        "instId": symbol,
                        "direction": "long",
                        "mgnMode": "isolated",
                        "openAvgPx": "10",
                        "closeAvgPx": "11",
                        "realizedPnl": "50",
                        "fee": "-1",
                        "fundingFee": "0",
                        "type": "2",
                        "uTime": str(u_ms),
                    }
                ]
            return []

        async def algo_history(self, symbol):
            return []

        async def order(self, symbol, cl_ord_id):
            return {}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def close_position(self, symbol, side):
            closed_calls.append((symbol, side))

    # 1. T3 platform warning ONLY -> MUST NOT close position.
    warn_only = {
        "AAA-USDT-SWAP": exit_signals.LiveExitState(
            triggers=[], t3_platform_warning=True
        )
    }
    await trader.reconcile(
        FakeDB(), FakeClient(), [trade], pos, T0, exit_signals=warn_only
    )
    assert closed_calls == []

    # 2. Stale exit signal (event_at <= opened_at) -> MUST NOT close position.
    stale_sig = {
        "AAA-USDT-SWAP": exit_signals.LiveExitState(
            triggers=[
                exit_signals.ExitTrigger("top_watch", opened - timedelta(minutes=1))
            ]
        )
    }
    await trader.reconcile(
        FakeDB(), FakeClient(), [trade], pos, T0, exit_signals=stale_sig
    )
    assert closed_calls == []

    # 3. Fresh exit signal + OKX already closed -> double-close guard skips close!
    fresh_sig = {
        "AAA-USDT-SWAP": exit_signals.LiveExitState(
            triggers=[
                exit_signals.ExitTrigger(
                    "t4_long_crowd", opened + timedelta(minutes=10)
                ),
                exit_signals.ExitTrigger("lit", opened + timedelta(minutes=12)),
            ]
        )
    }
    await trader.reconcile(
        FakeDB(),
        FakeClient(already_closed=True),
        [trade],
        pos,
        T0,
        exit_signals=fresh_sig,
    )
    assert closed_calls == []

    # 4. Fresh exit signal + still open -> market close with top-priority 'lit'.
    updates.clear()
    await trader.reconcile(
        FakeDB(),
        FakeClient(already_closed=False),
        [trade],
        pos,
        T0,
        exit_signals=fresh_sig,
    )
    assert closed_calls == [("AAA-USDT-SWAP", "long")]
    assert any("lit" in u["args"] for u in updates)
    closed_reason = executor.exit_reason(
        {**trade, "close_requested_at": T0, "exit_signal": "lit"},
        "1",
        Decimal("10.4"),
    )
    assert closed_reason == "signal"


@pytest.mark.asyncio
async def test_pick_slots_tick_never_holds_db_lock_during_jev_http(monkeypatch):
    from backend.features import runtime as rt

    events: list[str] = []
    lock_held = {"active": False}

    class FakeDB:
        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            return 0

        async def fetchrow(self, sql, *args):
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(self, slot_list, *, open_positions_count, now):
            assert not lock_held["active"], "DB lock held during Jev HTTP!"
            events.append("http_choose")
            return chooser.ChooserResult(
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
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(tick_jev=lambda *a, **kw: asyncio.sleep(0))

    async def fake_job(name, fn, *, with_connection=False):
        lock_held["active"] = True
        events.append("lock_enter")
        try:
            await fn(FakeDB())
        finally:
            lock_held["active"] = False
            events.append("lock_exit")

    async def fake_run_slots(db, now, *, state=None, r1_eligible_payload=None):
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
async def test_demo_trader_jev_demo_only_long_only_max_two_and_cooldown():
    trader = executor.DemoTrader(SimpleNamespace())
    called = {"acquire": False}

    class GuardPool:
        def acquire(self):
            called["acquire"] = True
            raise AssertionError("live env must never touch pool")

    await trader.tick_jev(GuardPool(), env="live")
    assert not called["acquire"]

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
                            {"symbol": "SHORT-USDT-SWAP", "direction": "short"},
                            {"symbol": "BBB-USDT-SWAP", "direction": "long"},
                            {"symbol": "CCC-USDT-SWAP", "direction": "long"},
                        ]
                    ),
                }
            return None

        async def fetch(self, sql, *args):
            if "source = 'jev'" in sql:
                return [{"id": 1, "symbol": "OLD-USDT-SWAP", "side": "long"}]
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "created_at > $3" in sql:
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
    # SHORT ignored (long-only), AAA on cooldown, BBB submitted (fills 2/2), CCC full.
    assert submitted == ["BBB-USDT-SWAP:long"]
    reasons = {row[1]: row[5] for row in inserted}
    assert "SHORT-USDT-SWAP" not in reasons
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
    assert r0.status_code == 200 and r0.headers["cache-control"] == "no-store"
    assert r0.json()["configured"] is False

    secret = "jev-live-key-value-9876"
    r1 = client.post("/api/settings/jev-config", json={"api_key": secret})
    assert r1.status_code == 200 and r1.headers["cache-control"] == "no-store"
    body1 = r1.json()
    assert body1["configured"] is True and body1["masked_api_key"] == "••••••••9876"
    assert secret not in r1.text
    assert mask_jev_key(jev_store.load()) == "••••••••9876"

    loaded_ai = ai_store.load()
    assert loaded_ai is not None and loaded_ai.provider == "deepseek"
    assert loaded_ai.api_key.get_secret_value() == "sk-deepseek-secret-0001"

    r2 = client.delete("/api/settings/jev-config")
    assert r2.status_code == 204 and r2.headers["cache-control"] == "no-store"
    assert jev_store.load() is None and ai_store.load() is not None


@pytest.mark.asyncio
async def test_r1_journal_and_redis_publish_untouched_but_ignored_by_slots():
    up_hour = T0 - timedelta(hours=1)
    up_rows = [{"symbol": "AAA-USDT-SWAP", "rank": 1, "score": 0.91}]
    min_stats = {"AAA-USDT-SWAP": _minute(T0 - timedelta(minutes=1), price=2.0)}

    # Audit continuity: coin_picks r1 selection & Redis eligibility publish still work.
    eligible_longs: list[picks.CandidatePick] = []
    journal_picks = picks.select_r1_picks(
        now=T0,
        up_hour=up_hour,
        up_rows=up_rows,
        minute_stats=min_stats,
        warnings={},
        squeeze_by_sym={},
        ref_highs={},
        recent_picks={("AAA-USDT-SWAP", "long")},
        eligible_longs_out=eligible_longs,
    )
    assert journal_picks == []
    assert [c.symbol for c in eligible_longs] == ["AAA-USDT-SWAP"]

    store: dict[str, tuple[str, int]] = {}

    class FakeRedis:
        async def set(self, key: str, value: str, *, ex: int = 0):
            store[key] = (value, ex)

        async def get(self, key: str):
            entry = store.get(key)
            return entry[0] if entry else None

    redis = FakeRedis()
    payload = picks.build_r1_long_eligible_payload(
        run_id=7, run_at=T0, eligible=eligible_longs
    )
    await picks.publish_r1_long_eligible(redis, payload)
    assert store[picks.R1_LONG_ELIGIBLE_REDIS_KEY][1] == 1500
    loaded = await slots.read_r1_long_eligible_redis(redis)
    assert loaded is not None

    t_fresh = T0 + timedelta(minutes=5)
    r1_fresh = slots.extract_fresh_r1_longs(loaded, t_fresh)
    assert r1_fresh is not None and [r["symbol"] for r in r1_fresh] == ["AAA-USDT-SWAP"]

    # Slots MUST ignore r1_picks even when fresh.
    m_fresh = {"AAA-USDT-SWAP": _minute(t_fresh - timedelta(seconds=30), price=2.0)}
    vols = {"AAA-USDT-SWAP": 5_000_000.0}
    ranked, _ = slots.build_candidates(
        r1_picks=r1_fresh,
        cycle_types=[],
        active_squeezes=[],
        minutes=m_fresh,
        vol_24h_map=vols,
        warnings={},
        now=t_fresh,
    )
    assert ranked == []

    # Boundary on helper kept intact for compatibility.
    assert len(slots.extract_fresh_r1_longs(loaded, T0 + timedelta(minutes=20))) == 1
    assert (
        slots.extract_fresh_r1_longs(loaded, T0 + timedelta(minutes=20, seconds=1))
        == []
    )


@pytest.mark.asyncio
async def test_partial_null_price_minute_falls_back_to_prev_valid_and_logs_exit_detail(
    caplog,
):
    # All live DISTINCT ON queries must exclude partial NULL / non-finite price_close.
    for sql in (
        slots.MINUTE_LIVE_SQL,
        exit_signals.LIVE_MINUTE_AVOID_SQL,
        picks.MINUTE_STATS_SQL,
    ):
        assert "price_close > 0 AND price_close < 'Infinity'" in sql

    now = T0
    # Simulate market_features_1m where newest minute (now - 1m) has price_close=None
    # (partial write), while previous minute (now - 2m) has a valid price_close=2.0.
    raw_minutes = [
        {"symbol": "EDGE-USDT-SWAP", "time": now - timedelta(minutes=1), "price": None},
        {
            "symbol": "EDGE-USDT-SWAP",
            "time": now - timedelta(minutes=2),
            "price": 2.0,
            "funding": -0.001,
            "ls": 0.9,
            "tp": 1.1,
            "oi": 50000.0,
        },
        {
            "symbol": "CFX-USDT-SWAP",
            "time": now - timedelta(minutes=1),
            "price": 0.25,
            "funding": -0.001,
            "ls": 0.9,
            "tp": 1.1,
            "oi": 50000.0,
        },
        {
            "symbol": "LEGACY-USDT-SWAP",
            "time": now - timedelta(minutes=1),
            "price": 1.5,
            "funding": 0.0001,
            "ls": 0.9,
            "tp": 1.0,
            "oi": 50000.0,
        },
    ]

    closed_updates: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            if "SET exited_at = $2" in sql:
                closed_updates.append(args)

        async def fetchval(self, sql, *args):
            return 0

        async def fetchrow(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            if "FROM cycle_type_events cte" in sql:
                return [
                    {
                        "symbol": "EDGE-USDT-SWAP",
                        "cycle_id": 501,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": now - timedelta(hours=2),
                        "price_at": 1.8,
                        "ref_high": 2.0,
                        "metrics": {"oi_chg_pct": 55.0, "pump_funding_bps": -12.0},
                        "start_price": 1.5,
                    },
                    {
                        "symbol": "CFX-USDT-SWAP",
                        "cycle_id": 502,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": now - timedelta(hours=2),
                        "price_at": 0.24,
                        "ref_high": 0.25,
                        "metrics": {"oi_chg_pct": 50.0, "pump_funding_bps": -10.0},
                        "start_price": 0.2,
                    },
                ]
            if "FROM market_features_1m" in sql:
                # Honor the SQL filter price_close > 0 AND price_close < 'Infinity'.
                assert "price_close > 0 AND price_close < 'Infinity'" in sql
                valid = [
                    r for r in raw_minutes if r["price"] is not None and r["price"] > 0
                ]
                latest: dict[str, dict] = {}
                for row in sorted(valid, key=lambda r: r["time"], reverse=True):
                    latest.setdefault(row["symbol"], row)
                return list(latest.values())
            if "FROM feature_hourly" in sql:
                # EDGE/LEGACY have >= $1M vol; CFX drops below $1M (banned low_volume).
                return [
                    {"symbol": "EDGE-USDT-SWAP", "vol_24h": 5_000_000.0},
                    {"symbol": "CFX-USDT-SWAP", "vol_24h": 200_000.0},
                    {"symbol": "LEGACY-USDT-SWAP", "vol_24h": 5_000_000.0},
                ]
            if "FROM pick_slot_events" in sql and "exited_at IS NULL" in sql:
                return [
                    {
                        "id": 101,
                        "symbol": "EDGE-USDT-SWAP",
                        "direction": "long",
                        "slot_index": 1,
                        "entered_at": now - timedelta(minutes=1),
                        "enter_reason": "s1_slow",
                        "rule_tier": 1,
                        "rule_sources": '["s1_slow"]',
                        "rule_tags": '["S1 慢逼空"]',
                        "strength": 1.15,
                        "snapshot": "{}",
                        "price_at_enter": 2.0,
                    },
                    {
                        "id": 102,
                        "symbol": "CFX-USDT-SWAP",
                        "direction": "long",
                        "slot_index": 2,
                        "entered_at": now - timedelta(minutes=1),
                        "enter_reason": "s1_slow",
                        "rule_tier": 1,
                        "rule_sources": '["s1_slow"]',
                        "rule_tags": '["S1 慢逼空"]',
                        "strength": 1.0,
                        "snapshot": "{}",
                        "price_at_enter": 0.25,
                    },
                    {
                        "id": 103,
                        "symbol": "LEGACY-USDT-SWAP",
                        "direction": "long",
                        "slot_index": 3,
                        "entered_at": now - timedelta(minutes=1),
                        "enter_reason": "r1_long",
                        "rule_tier": 2,
                        "rule_sources": '["r1_long"]',
                        "rule_tags": '["上涨模型第1名"]',
                        "strength": 0.9,
                        "snapshot": "{}",
                        "price_at_enter": 1.5,
                    },
                ]
            return []

    r1_payload = {
        "run_id": 9,
        "run_at": (now - timedelta(minutes=2)).isoformat(),
        "candidates": [
            {"symbol": "LEGACY-USDT-SWAP", "direction": "long", "rank": 1, "score": 0.9}
        ],
    }
    with caplog.at_level("INFO", logger=slots.log.name):
        res = await slots.run_slots_db_tick(
            FakeDB(), now, state={}, r1_eligible_payload=r1_payload
        )

    # EDGE uses previous valid minute (now - 2m) and stays in slot #1 (not stale!).
    assert [s.symbol for s in res["slots"]] == ["EDGE-USDT-SWAP"]
    # CFX is evicted with 'banned'/'low_volume'; LEGACY r1_long evicted 'ineligible'.
    assert len(closed_updates) == 2
    by_id = {
        ev_id: (reason, json.loads(detail_json))
        for ev_id, _exited_at, reason, detail_json in closed_updates
    }
    assert by_id[102] == ("banned", {"exit_detail": "low_volume"})
    assert by_id[103] == ("ineligible", {"exit_detail": "type_cleared"})
    assert any(
        "CFX-USDT-SWAP" in rec.message and "low_volume" in rec.message
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_force_custom_plan_executed_in_slots_chooser_and_exit_signals():
    expected_set = "SET LOCAL plan_cache_mode = force_custom_plan"

    class RecordingDB:
        def __init__(self) -> None:
            self.executed: list[str] = []

        async def execute(self, sql, *args):
            self.executed.append(sql)

        async def fetchval(self, sql, *args):
            return 0

        async def fetchrow(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            return []

    db_slots = RecordingDB()
    await slots.run_slots_db_tick(db_slots, T0, state={}, r1_eligible_payload=None)
    assert expected_set in db_slots.executed

    db_chooser = RecordingDB()
    await chooser.fill_jev_decision_outcomes(db_chooser, T0)
    assert expected_set in db_chooser.executed

    db_exit = RecordingDB()
    await exit_signals.evaluate_live_exit_signals(db_exit, ["EDGE-USDT-SWAP"], T0)
    assert expected_set in db_exit.executed


def test_slot_x2_migration_mirror_rollback_and_sql_casts():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    mig = (SCRIPTS / "migrate_slot_x2.sql").read_text().strip()
    rb = (SCRIPTS / "rollback_slot_x2.sql").read_text().strip()
    assert mig in init_db
    assert "x2_exit_signal TEXT" in mig
    assert "'pre_deploy'" in mig
    assert "idx_pick_slot_events_x2_unfilled" in mig
    assert "DROP INDEX IF EXISTS idx_pick_slot_events_x2_unfilled" in rb
    assert "DROP COLUMN IF EXISTS x2_filled_at" in rb
    # Explicit ::timestamptz cast prevents asyncpg interval-parameter inference bug.
    assert "$2::timestamptz - interval '5 minutes'" in slots.X2_MINUTE_PATH_SQL
    assert "interval '49 hours 15 minutes' <= $1" in slots.UNFILLED_SLOT_X2_SQL


def _x2_bar(
    ts: datetime,
    close: float,
    *,
    low: float | None = None,
    high: float | None = None,
    funding: float | None = None,
) -> dict:
    return {
        "time": ts,
        "price_high": high if high is not None else close,
        "price_low": low if low is not None else close,
        "price_close": close,
        "funding_rate": funding,
    }


def test_simulate_long_x2_sl_before_top_exit_same_minute_and_carry_sign():
    entry_bar = datetime(2026, 12, 17, 7, 50, tzinfo=timezone.utc)
    # 08:00 UTC settlement sits inside (fill_at=07:51, exit_at=08:06].
    rows = []
    settle_08 = datetime(2026, 12, 17, 8, 0, tzinfo=timezone.utc)
    for m in range(1, 20):
        ts = entry_bar + timedelta(minutes=m)
        fund = 0.0020 if ts == settle_08 else 0.0
        if m == 15:
            # Same minute as top_exit fill bar (08:05): low touches SL -10% (0.90),
            # close recovers to 1.05. SL MUST win conservatively.
            rows.append(_x2_bar(ts, 1.05, low=0.90, funding=fund))
        else:
            rows.append(_x2_bar(ts, 1.02, low=1.00, funding=fund))

    # Event at 08:04:15 -> floor_minute + 1m = 08:05:00 (minute 15).
    ev_same = exit_signals.ExitTrigger(
        signal="t1_blowoff",
        event_at=datetime(2026, 12, 17, 8, 4, 15, tzinfo=timezone.utc),
    )
    res_sl = slots.simulate_long_x2(1.0, entry_bar, rows, [ev_same])
    assert res_sl["reason"] == "sl"
    assert res_sl["exit_signal"] is None
    assert res_sl["exit_at"] == datetime(2026, 12, 17, 8, 6, tzinfo=timezone.utc)
    assert res_sl["gross"] == pytest.approx(-0.10)
    # Long PAYS positive funding (+0.0020 -> carry = -0.0020).
    assert res_sl["carry"] == pytest.approx(-0.0020)
    assert res_sl["net"] == pytest.approx(-0.10 - 0.003 - 0.0020)


def test_simulate_long_x2_top_exit_timing_negative_funding_and_no_lookahead():
    entry_bar = datetime(2026, 12, 17, 15, 50, tzinfo=timezone.utc)
    # 16:00 UTC settlement has negative funding (-0.0030) -> long RECEIVES +0.0030.
    rows = []
    for m in range(1, 30):
        ts = entry_bar + timedelta(minutes=m)
        fund = (
            -0.0030 if ts == datetime(2026, 12, 17, 16, 0, tzinfo=timezone.utc) else 0.0
        )
        px = 1.18 if m == 15 else 1.04
        rows.append(_x2_bar(ts, px, low=1.00, funding=fund))

    # Look-ahead guard: events <= entry_bar MUST be ignored.
    stale_before = exit_signals.ExitTrigger(
        signal="top_watch", event_at=entry_bar - timedelta(minutes=1)
    )
    stale_equal = exit_signals.ExitTrigger(signal="lit", event_at=entry_bar)
    # Causal event at 16:04:40 -> fills at final close of 16:05:00 (minute 15, px=1.18).
    causal = exit_signals.ExitTrigger(
        signal="t4_long_crowd",
        event_at=datetime(2026, 12, 17, 16, 4, 40, tzinfo=timezone.utc),
    )
    res = slots.simulate_long_x2(
        1.0, entry_bar, rows, [stale_before, stale_equal, causal]
    )
    assert res["reason"] == "top_exit"
    assert res["exit_signal"] == "t4_long_crowd"
    assert res["exit_at"] == datetime(2026, 12, 17, 16, 6, tzinfo=timezone.utc)
    assert res["gross"] == pytest.approx(0.18)
    assert res["carry"] == pytest.approx(0.0030)
    assert res["net"] == pytest.approx(0.18 - 0.003 + 0.0030)


def test_simulate_long_x2_time_exit_no_tp_and_coverage_censoring():
    entry_bar = datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc)
    # Full 48h (2880 minutes): spikes +40% (no TP cap), closes +25% at 48h.
    # Settlements inside (01:01, +48h 01:01]: 6 settlements (08/16/00 x2), each +0.0005.
    rows = []
    for m in range(1, 2881):
        ts = entry_bar + timedelta(minutes=m)
        px = 1.40 if m == 100 else (1.25 if m == 2880 else 1.10)
        fund = 0.0005 if ts.minute == 0 and ts.hour in (0, 8, 16) else None
        rows.append(_x2_bar(ts, px, low=0.95, funding=fund))

    # Event strictly <= entry_bar ignored -> runs to 48h time exit.
    old_ev = exit_signals.ExitTrigger(signal="past_top", event_at=entry_bar)
    res_time = slots.simulate_long_x2(1.0, entry_bar, rows, [old_ev])
    assert res_time["reason"] == "time"
    assert res_time["exit_signal"] is None
    assert res_time["exit_at"] == entry_bar + timedelta(hours=48, minutes=1)
    assert res_time["gross"] == pytest.approx(0.25)
    assert res_time["carry"] == pytest.approx(-6 * 0.0005)
    assert res_time["net"] == pytest.approx(0.25 - 0.003 - 6 * 0.0005)

    # Coverage < 95% (drop 200 of 2880 bars -> 93.1% < 95%) -> censored.
    sparse = [r for i, r in enumerate(rows) if i >= 200]
    res_censored = slots.simulate_long_x2(1.0, entry_bar, sparse, [])
    assert res_censored["reason"] == "censored"
    assert res_censored["net"] is None

    # Missing top_exit fill bar -> censored even if later bars exist.
    ev = exit_signals.ExitTrigger(
        signal="hint_avoid", event_at=entry_bar + timedelta(minutes=10, seconds=5)
    )
    missing_fill = [r for r in rows if r["time"] != entry_bar + timedelta(minutes=11)]
    res_missing = slots.simulate_long_x2(1.0, entry_bar, missing_fill, [ev])
    assert res_missing["reason"] == "censored"
    assert res_missing["net"] is None


def test_compute_long_x2_alt_baseline_and_journal_summary():
    start_hour = datetime(2026, 12, 17, 15, 0, tzinfo=timezone.utc)
    # Alt A: hits -10% SL on hour 2 (3 bars of funding +0.0008 -> long carry -0.0003).
    alt_a = [
        {
            "hour": start_hour + timedelta(hours=h),
            "open": 10.0,
            "high": 10.5,
            "low": 8.9 if h == 2 else 9.8,
            "close": 9.5,
            "funding_avg": 0.0008,
        }
        for h in range(48)
    ]
    # Alt B: holds 48h to +20% (48 bars of funding -0.0008 -> long carry +0.0048).
    alt_b = [
        {
            "hour": start_hour + timedelta(hours=h),
            "open": 10.0,
            "high": 12.2,
            "low": 9.5,
            "close": 12.0 if h == 47 else 10.5,
            "funding_avg": -0.0008,
        }
        for h in range(48)
    ]
    base = slots.compute_long_x2_alt_baseline(
        {"ALTA-USDT-SWAP": alt_a, "ALTB-USDT-SWAP": alt_b}, start_hour
    )
    net_a = -0.10 - 0.003 - (3 * 0.0008 / 8.0)
    net_b = 0.20 - 0.003 - (48 * (-0.0008) / 8.0)
    assert base == pytest.approx((net_a + net_b) / 2.0)

    # Summarize rows: pre_deploy excluded from x2, kept in legacy_24h.
    summary = slots.summarize_slot_journal_rows(
        [
            {
                "ret_24h": 0.08,
                "alt_ret_24h": 0.02,
                "first_touch": "tp10",
                "censored": False,
                "filled_at": T0,
                "x2_exit_reason": "pre_deploy",
                "x2_net": -0.50,
                "x2_alt_net": 0.0,
                "x2_filled_at": T0,
            },
            {
                "ret_24h": 0.05,
                "alt_ret_24h": 0.01,
                "first_touch": "none",
                "censored": False,
                "filled_at": T0,
                "x2_exit_reason": "top_exit",
                "x2_exit_signal": "t1_blowoff",
                "x2_net": 0.12,
                "x2_alt_net": 0.02,
                "x2_filled_at": T0,
            },
            {
                "ret_24h": -0.06,
                "alt_ret_24h": -0.01,
                "first_touch": "sl5",
                "censored": False,
                "filled_at": T0,
                "x2_exit_reason": "sl",
                "x2_exit_signal": None,
                "x2_net": -0.103,
                "x2_alt_net": -0.023,
                "x2_filled_at": T0,
            },
            {
                "ret_24h": None,
                "alt_ret_24h": None,
                "first_touch": None,
                "censored": True,
                "filled_at": T0,
                "x2_exit_reason": "censored",
                "x2_net": None,
                "x2_alt_net": None,
                "x2_filled_at": T0,
            },
            {
                "ret_24h": None,
                "alt_ret_24h": None,
                "first_touch": None,
                "censored": False,
                "filled_at": None,
                "x2_exit_reason": None,
                "x2_net": None,
                "x2_alt_net": None,
                "x2_filled_at": None,
            },
        ]
    )
    assert summary.review_date == "2027-01-25"
    assert summary.x2.n == 2
    assert summary.x2.win_rate == pytest.approx(0.5)
    assert summary.x2.mean_net == pytest.approx((0.12 - 0.103) / 2.0)
    expected_excess = ((0.12 - 0.02) + (-0.103 - (-0.023))) / 2.0
    assert summary.x2.mean_excess == pytest.approx(expected_excess)
    assert summary.x2.top_exit_count == 1
    assert summary.x2.sl_count == 1
    assert summary.x2.time_count == 0
    assert summary.x2.censored == 1
    assert summary.x2.pending == 1
    assert summary.x2.sample_insufficient is True
    assert summary.x2.badge == "样本不足"
    assert summary.x2.baseline_label == "同小时山寨基准（−10%止损/48h，无见顶离场）"
    assert summary.legacy_24h.n == 5
    assert summary.legacy_24h.n_24h == 3
    assert summary.legacy_24h.tp10 == 1
    assert summary.legacy_24h.sl5 == 1
    assert summary.legacy_24h.none == 1
    assert summary.legacy_24h.censored == 1


@pytest.mark.asyncio
async def test_runtime_pick_slots_tick_unions_unfilled_slots_into_obs_syms(monkeypatch):
    from backend.features import runtime as rt

    evaluated_syms: list[list[str]] = []
    recorded_count = {"calls": 0}

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM pick_slot_events" in sql and "x2_filled_at IS NULL" in sql:
                return [
                    {"symbol": "SLOT3-USDT-SWAP"},
                    {"symbol": "SLOT8-USDT-SWAP"},
                ]
            return []

        async def fetchval(self, sql, *args):
            return 0

        async def fetchrow(self, sql, *args):
            return None

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(tick_jev=lambda *a, **kw: asyncio.sleep(0))

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    async def fake_run_slots(db, now, *, state=None, r1_eligible_payload=None):
        return {
            "slots": [],
            "updated_at": now,
            "sample_n": 0,
            "membership_changed": False,
        }

    async def fake_eval_exits(db, syms, now):
        evaluated_syms.append(sorted(syms))
        return {
            "SLOT3-USDT-SWAP": exit_signals.LiveExitState(
                triggers=[exit_signals.ExitTrigger(signal="past_top", event_at=now)]
            )
        }

    async def fake_record_obs(db, states):
        recorded_count["calls"] += 1
        return len(states)

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", fake_eval_exits)
    monkeypatch.setattr(rt, "record_live_exit_observations", fake_record_obs)
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))

    await runtime.pick_slots_tick()
    assert evaluated_syms == [["SLOT3-USDT-SWAP", "SLOT8-USDT-SWAP"]]
    assert recorded_count["calls"] == 1


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_slot_x2_db_pre_deploy_due_time_limit_and_rollback():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "slot_x2_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in (
            "pick_slot_events",
            "jev_exit_observations",
            "top_watch_signals",
            "top_warning_events",
            "cycle_type_events",
            "market_features_1m",
            "feature_hourly",
        ):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING IDENTITY INCLUDING INDEXES)"
            )

        # Strip X2 columns to simulate pre-migration table, insert legacy row,
        # then apply migrate_slot_x2.sql twice (idempotence + pre_deploy marking).
        await conn.execute((SCRIPTS / "rollback_slot_x2.sql").read_text())
        old_entry = datetime(2026, 12, 10, 14, 35, tzinfo=timezone.utc)
        old_id = await conn.fetchval(
            slots.INSERT_SLOT_EVENT_SQL,
            "OLD-USDT-SWAP",
            "long",
            1,
            old_entry - timedelta(minutes=1),
            "r1_long",
            2,
            '["r1_long"]',
            '["上涨模型第1名"]',
            0.9,
            "{}",
            1.0,
            old_entry,
        )
        await conn.execute((SCRIPTS / "migrate_slot_x2.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_slot_x2.sql").read_text())
        old_row = await conn.fetchrow(
            "SELECT x2_exit_reason, x2_filled_at FROM pick_slot_events WHERE id = $1",
            old_id,
        )
        assert old_row["x2_exit_reason"] == "pre_deploy"
        assert old_row["x2_filled_at"] is not None

        # Insert 3 post-deploy rows entering at 14:35 -> due at 14:00 + 49h 15m.
        entry_bar = datetime(2026, 12, 17, 14, 35, tzinfo=timezone.utc)
        post_ids = []
        for idx, sym in enumerate(
            ("A1-USDT-SWAP", "A2-USDT-SWAP", "A3-USDT-SWAP"), start=1
        ):
            eid = await conn.fetchval(
                slots.INSERT_SLOT_EVENT_SQL,
                sym,
                "long",
                idx,
                entry_bar - timedelta(minutes=1),
                "s1_slow",
                1,
                '["s1_slow"]',
                '["S1 慢逼空"]',
                1.2,
                "{}",
                1.0,
                entry_bar,
            )
            await conn.execute(
                "UPDATE pick_slot_events SET entry_price = 1.0 WHERE id = $1", eid
            )
            post_ids.append(eid)

        # obs_syms query returns all 3 unfilled recent slot symbols.
        obs_rows = await conn.fetch(
            slots.RECENT_UNFILLED_X2_SLOT_SYMS_SQL, entry_bar - timedelta(hours=1)
        )
        assert {r["symbol"] for r in obs_rows} == {
            "A1-USDT-SWAP",
            "A2-USDT-SWAP",
            "A3-USDT-SWAP",
        }

        # Before due time (floor_hour 14:00 + 49h 14m): 0 rows filled.
        before_due = datetime(2026, 12, 19, 15, 14, tzinfo=timezone.utc)
        async with conn.transaction():
            assert await slots.fill_slot_x2_outcomes(conn, before_due) == 0

        # Insert a causal exit event at 14:40:10 for A1 (fills at 14:41:00) and
        # final 1m bars for A1/A2/A3 + hourly alt bars.
        for sym in ("A1-USDT-SWAP", "A2-USDT-SWAP", "A3-USDT-SWAP"):
            for m in range(1, 10):
                ts = entry_bar + timedelta(minutes=m)
                low = 0.89 if (sym == "A2-USDT-SWAP" and m == 4) else 0.98
                close = 1.15 if (sym == "A1-USDT-SWAP" and m == 6) else 1.02
                await conn.execute(
                    "INSERT INTO market_features_1m "
                    "(time, symbol, price_high, price_low, price_close, "
                    "funding_rate, funding_status, is_final, "
                    "quality, coverage, age_seconds, source_flags) "
                    "VALUES ($1, $2, $3, $4, $5, 0.0, 'VALID', TRUE, 1, 1, 0, 0)",
                    ts,
                    sym,
                    max(close, 1.05),
                    low,
                    close,
                )
        await conn.execute(
            "INSERT INTO jev_exit_observations (symbol, signal, event_at) "
            "VALUES ($1, 'past_top', $2)",
            "A1-USDT-SWAP",
            entry_bar + timedelta(minutes=5, seconds=10),
        )
        start_h = datetime(2026, 12, 17, 15, 0, tzinfo=timezone.utc)
        for h in range(48):
            await conn.execute(
                "INSERT INTO feature_hourly "
                "(hour, symbol, open, high, low, close, funding_avg, "
                "long_liq_usd, short_liq_usd, funding_minutes, minutes, "
                "final_minutes, trade_minutes, oi_minutes, basis_minutes, "
                "obi_minutes) "
                "VALUES ($1, 'ALT-USDT-SWAP', 10.0, 10.5, 9.8, 10.2, 0.0, "
                "0.0, 0.0, 60, 60, 60, 0, 60, 60, 0)",
                start_h + timedelta(hours=h),
            )

        # At exact due time (15:15 UTC): LIMIT 2 fills A1 & A2, leaving A3 pending.
        at_due = datetime(2026, 12, 19, 15, 15, tzinfo=timezone.utc)
        async with conn.transaction():
            filled_n = await slots.fill_slot_x2_outcomes(conn, at_due)
        assert filled_n == 2

        rows_after = {
            r["symbol"]: dict(r)
            for r in await conn.fetch(
                "SELECT symbol, x2_exit_reason, x2_exit_signal, x2_net, x2_alt_net, "
                "x2_filled_at FROM pick_slot_events"
            )
        }
        assert rows_after["OLD-USDT-SWAP"]["x2_exit_reason"] == "pre_deploy"
        assert rows_after["A1-USDT-SWAP"]["x2_exit_reason"] == "top_exit"
        assert rows_after["A1-USDT-SWAP"]["x2_exit_signal"] == "past_top"
        assert rows_after["A1-USDT-SWAP"]["x2_net"] == pytest.approx(0.15 - 0.003)
        assert rows_after["A1-USDT-SWAP"]["x2_alt_net"] == pytest.approx(0.02 - 0.003)
        assert rows_after["A2-USDT-SWAP"]["x2_exit_reason"] == "sl"
        assert rows_after["A2-USDT-SWAP"]["x2_net"] == pytest.approx(-0.10 - 0.003)
        assert rows_after["A3-USDT-SWAP"]["x2_filled_at"] is None

        # Summary excludes pre_deploy OLD row and reports A3 as pending.
        summary = await slots.read_slot_journal_summary(conn)
        assert summary.x2.n == 2
        assert summary.x2.top_exit_count == 1
        assert summary.x2.sl_count == 1
        assert summary.x2.pending == 1
        assert summary.x2.badge == "样本不足"

        # Rollback + re-migrate cleanly succeeds.
        await conn.execute((SCRIPTS / "rollback_slot_x2.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_slot_x2.sql").read_text())
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()

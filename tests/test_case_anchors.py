"""Tests for causal case anchors, labeling, similarity scoring, slots & API."""

from __future__ import annotations

import asyncio
import copy
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
from backend.library import case_anchors as ca
from backend.opportunities import slots
from scripts import backfill_case_anchors as bca

ROOT = Path(__file__).parents[1]
SCRIPTS = ROOT / "scripts"
HOUR = timedelta(hours=1)
T0 = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)


def _bar(
    hour: datetime,
    *,
    close: float,
    high: float | None = None,
    low: float | None = None,
    open_: float | None = None,
    vol: float = 500_000.0,
    oi_usd: float = 1_000_000.0,
    funding: float = 0.0001,
    ls: float = 1.0,
    sl: float = 10_000.0,
    ll: float = 5_000.0,
    final_minutes: int = 60,
) -> dict:
    return {
        "hour": hour,
        "open": close if open_ is None else open_,
        "high": close if high is None else high,
        "low": close if low is None else low,
        "close": close,
        "volume_usd": vol,
        "oi_usd": oi_usd,
        "funding_avg": funding,
        "funding_minutes": final_minutes,
        "account_ls_last": ls,
        "basis_avg": 0.0,
        "short_liq_usd": sl,
        "long_liq_usd": ll,
        "final_minutes": final_minutes,
    }


def _make_cycle_bars(
    start_at: datetime,
    closes: list[float],
    *,
    highs: list[float] | None = None,
    lows: list[float] | None = None,
    opens: list[float] | None = None,
    pre_hours: int = 120,
    funding: float = 0.0001,
    ls: float = 0.9,
) -> list[dict]:
    bars: list[dict] = []
    for i in range(pre_hours, 0, -1):
        bars.append(
            _bar(
                start_at - i * HOUR,
                close=1.0,
                vol=100_000.0,
                oi_usd=1_000_000.0,
                funding=funding,
                ls=ls,
            )
        )
    for idx, c in enumerate(closes):
        h_val = c if highs is None else highs[idx]
        l_val = c if lows is None else lows[idx]
        o_val = c if opens is None else opens[idx]
        bars.append(
            _bar(
                start_at + idx * HOUR,
                close=c,
                high=h_val,
                low=l_val,
                open_=o_val,
                vol=250_000.0,
                oi_usd=1_000_000.0 * (1.0 + 0.02 * idx),
                funding=funding,
                ls=ls,
            )
        )
    return bars


def _make_pool_anchor(
    idx: int,
    *,
    side: str = "short",
    symbol: str | None = None,
    cycle_id: int | None = None,
    anchor_hour: datetime | None = None,
    matured_at: datetime | None = None,
    features: dict | None = None,
    label_net: float = 0.04,
    label_excess: float = 0.03,
) -> dict:
    ah = anchor_hour or (T0 - timedelta(days=10) + idx * HOUR)
    mat = matured_at if matured_at is not None else (ah + ca.MATURITY_DELAY)
    base_feats = {
        "rise": 0.20 + idx * 0.01,
        "lhrs": 2.0 + idx * 0.02,
        "oi_chg": 0.30 + idx * 0.01,
        "fund_bps": 2.0 + idx * 0.1,
        "ls": 1.1 + idx * 0.01,
        "liq": 0.5 + idx * 0.01,
    }
    if side == "short":
        base_feats["dd"] = -0.06 - idx * 0.001
    if features is not None:
        base_feats = features
    return {
        "id": idx + 1,
        "side": side,
        "symbol": symbol or f"C{idx}-USDT-SWAP",
        "cycle_id": cycle_id if cycle_id is not None else (1000 + idx),
        "anchor_hour": ah,
        "features": base_feats,
        "label_net": label_net,
        "label_excess": label_excess,
        "label_basis": "hourly_backfill",
        "matured_at": mat,
    }


def test_case_anchors_migration_mirror_and_rollback():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    mig = (SCRIPTS / "migrate_case_anchors.sql").read_text().strip()
    rb = (SCRIPTS / "rollback_case_anchors.sql").read_text().strip()
    assert mig in init_db
    assert "SET LOCAL lock_timeout = '2s';" in mig
    assert "CREATE TABLE IF NOT EXISTS case_anchors" in mig
    assert "CREATE TABLE IF NOT EXISTS case_signals" in mig
    assert "idx_case_anchors_long_uniq" in mig
    assert "idx_case_anchors_short_uniq" in mig
    assert "idx_case_anchors_cycle_id" in mig
    assert "idx_case_signals_cycle_id" in mig
    assert "REFERENCES" not in mig
    assert "UNIQUE (query_kind, ref)" in mig
    assert "'hourly_backfill', '1m_live'" in mig
    assert "'anchor', 't4_candidate', 'long_candidate'" in mig
    assert "DROP TABLE IF EXISTS case_signals;" in rb
    assert "DROP TABLE IF EXISTS case_anchors;" in rb


def test_long_anchors_checkpoints_near_high_and_top_exclusion():
    start_at = T0
    # Steady gentle climb (no top signals), then sharp drop at chk24 (< 0.85 * H).
    closes = [1.0 + 0.01 * i for i in range(50)]
    closes[26] = 1.0  # trigger_at = T0 + 2h -> chk24 is index 26, H=1.25 -> 0.80*H
    bars = _make_cycle_bars(start_at, closes)
    cycle = {
        "id": 10,
        "symbol": "AAA-USDT-SWAP",
        "direction": "up",
        "status": "open",
        "start_at": start_at,
        "start_price": 1.0,
        "trigger_at": start_at + 2 * HOUR,
        "end_at": None,
        "end_reason": None,
    }
    specs = ca.detect_cycle_anchors(cycle, bars)
    long_specs = [s for s in specs if s.side == "long"]
    kinds = [s.anchor_kind for s in long_specs]
    assert "chk0" in kinds
    assert "chk6" in kinds
    assert "chk12" in kinds
    assert "chk24" not in kinds  # close < 0.85 * running_high
    assert "chk36" in kinds
    # Excluded symbols & unverified cycles produce zero anchors.
    assert ca.detect_cycle_anchors({**cycle, "symbol": "BTC-USDT-SWAP"}, bars) == []
    assert ca.detect_cycle_anchors({**cycle, "end_reason": "unverified"}, bars) == []


def test_short_anchors_drop95_once_per_ref_high_and_false_tops_kept():
    start_at = T0
    # Rally to H1=2.0 at h=2, drop <= 0.95*2.0=1.90 at h=3 (anchor #1),
    # stay <= 1.90 at h=4 (must NOT duplicate anchor #1),
    # then rally to NEW high H2=2.5 at h=6 (> 0.95*H2),
    # then drop <= 0.95*2.5=2.375 at h=7 (anchor #2; false top #1 is kept!).
    closes = [1.0, 1.5, 2.0, 1.88, 1.85, 2.1, 2.5, 2.35, 2.30]
    bars = _make_cycle_bars(start_at, closes)
    cycle = {
        "id": 22,
        "symbol": "BBB-USDT-SWAP",
        "direction": "up",
        "status": "open",
        "start_at": start_at,
        "start_price": 1.0,
        "trigger_at": start_at + HOUR,
        "end_at": None,
        "end_reason": None,
    }
    specs = ca.detect_cycle_anchors(cycle, bars)
    short_specs = [s for s in specs if s.side == "short"]
    assert len(short_specs) == 2
    assert short_specs[0].anchor_kind == "drop95"
    assert short_specs[0].anchor_hour == start_at + 3 * HOUR
    assert short_specs[0].ref_high == pytest.approx(2.0)
    assert short_specs[0].ref_high_at == start_at + 2 * HOUR
    assert short_specs[1].anchor_hour == start_at + 7 * HOUR
    assert short_specs[1].ref_high == pytest.approx(2.5)
    assert short_specs[1].ref_high_at == start_at + 6 * HOUR


def test_causality_mutating_future_bars_changes_nothing():
    start_at = T0
    closes = [1.0, 1.2, 1.5, 1.40, 1.45, 1.60, 1.70, 1.80]
    bars_a = _make_cycle_bars(start_at, closes)
    bars_b = copy.deepcopy(bars_a)
    cut = start_at + 3 * HOUR
    for b in bars_b:
        if b["hour"] > cut:
            b["close"] = 99.0
            b["high"] = 120.0
            b["low"] = 0.01
            b["oi_usd"] = 9e9
            b["funding_avg"] = -0.05
            b["account_ls_last"] = 9.9
            b["short_liq_usd"] = 1e9

    cycle = {
        "id": 31,
        "symbol": "CAUSAL-USDT-SWAP",
        "direction": "up",
        "status": "open",
        "start_at": start_at,
        "start_price": 1.0,
        "trigger_at": start_at + HOUR,
        "end_at": None,
        "end_reason": None,
    }
    specs_a = ca.detect_cycle_anchors(cycle, bars_a, max_hour=cut)
    specs_b = ca.detect_cycle_anchors(cycle, bars_b, max_hour=cut)
    assert specs_a == specs_b
    assert len(specs_a) >= 1


def test_hourly_backfill_labels_long_x2_and_short_e1a():
    start_at = T0
    anchor_h = T0 + 2 * HOUR
    # Build 55 bars: flat at 1.0 until entry_hour (T0+3h), then steady rise +15%.
    closes = [1.0] * 55
    lows = [0.99] * 55
    highs = [1.01] * 55
    opens = [1.0] * 55
    for i in range(3, 55):
        closes[i] = 1.0 + 0.003 * (i - 2)
        highs[i] = closes[i] * 1.005
        lows[i] = closes[i] * 0.995
        opens[i] = closes[i - 1]
    bars = _make_cycle_bars(
        start_at, closes, highs=highs, lows=lows, opens=opens, funding=0.0008
    )

    # Long X2: no SL hit, holds to 48h time exit (or top_exit if triggered).
    long_res = ca.label_long_hourly_x2(
        bars,
        anchor_hour=anchor_h,
        start_at=start_at,
        start_price=1.0,
        vol_p0=100_000.0,
    )
    assert long_res["entry_price"] == pytest.approx(1.0)
    assert long_res["net"] is not None
    assert long_res["reason"] in ("time", "top_exit")

    # Long X2 SL hit: low drops <= 0.90 immediately.
    sl_bars = copy.deepcopy(bars)
    for b in sl_bars:
        if b["hour"] == anchor_h + HOUR:
            b["low"] = 0.89
    sl_res = ca.label_long_hourly_x2(
        sl_bars,
        anchor_hour=anchor_h,
        start_at=start_at,
        start_price=1.0,
        vol_p0=100_000.0,
    )
    assert sl_res["reason"] == "sl"
    assert sl_res["net"] == pytest.approx(-0.10 - 0.003 - 0.0008 / 8.0)

    # Short E1a: stop = min(ref_high=1.10, entry*1.20=1.20) = 1.10; hit on bar high.
    short_bars = copy.deepcopy(bars)
    for b in short_bars:
        if b["hour"] == anchor_h + 2 * HOUR:
            b["high"] = 1.12
    short_stop = ca.label_short_hourly_e1a(
        short_bars, anchor_hour=anchor_h, ref_high=1.10
    )
    assert short_stop["reason"] == "stop"
    assert short_stop["net"] == pytest.approx(
        1.0 - 1.10 / 1.0 - 0.003 + 2 * 0.0008 / 8.0
    )

    # Short E1a: entry >= ref_high -> skipped_entry_ge_high.
    skipped = ca.label_short_hourly_e1a(bars, anchor_hour=anchor_h, ref_high=0.95)
    assert skipped["reason"] == "skipped_entry_ge_high"
    assert skipped["net"] is None

    # Coverage < 95% -> censored.
    sparse = [b for b in bars if b["hour"] < anchor_h + 40 * HOUR]
    censored_res = ca.label_short_hourly_e1a(sparse, anchor_hour=anchor_h, ref_high=1.2)
    assert censored_res["reason"] == "censored"


def test_score_query_maturity_exclusions_pool_percentiles_and_fire_rule():
    # Build 29 matured anchors + 1 anchor maturing at exactly query_time.
    query_time = T0
    edge_ah = query_time - ca.MATURITY_DELAY  # matures AT query_time
    pool = [_make_pool_anchor(i, side="short") for i in range(29)]
    edge_anchor = _make_pool_anchor(
        29,
        side="short",
        anchor_hour=edge_ah,
        matured_at=edge_ah + ca.MATURITY_DELAY,
    )
    pool.append(edge_anchor)

    q_feats = {
        "rise": 0.35,
        "lhrs": 2.3,
        "oi_chg": 0.45,
        "fund_bps": 3.5,
        "ls": 1.25,
        "liq": 0.65,
        "dd": -0.075,
    }

    # At query_time - 1m (49h 14m), edge_anchor is NOT mature -> 29 cycles -> None.
    assert (
        ca.score_query(
            side="short",
            symbol="QUERY-USDT-SWAP",
            cycle_id=9999,
            query_hour=query_time,
            query_features=q_feats,
            pool_anchors=pool,
            query_time=query_time - timedelta(minutes=1),
        )
        is None
    )

    # At exact query_time (49h 15m), 30 matured cycles -> scores and fires!
    res = ca.score_query(
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=9999,
        query_hour=query_time,
        query_features=q_feats,
        pool_anchors=pool,
        query_time=query_time,
    )
    assert res is not None
    assert res.k == 15
    assert res.pool_cycles == 30
    assert res.fire is True

    # Adding unmatured extreme anchors must NOT affect percentile ranks or distances!
    future_junk = _make_pool_anchor(
        99,
        side="short",
        anchor_hour=query_time - HOUR,
        matured_at=query_time + timedelta(hours=48),
        features={k: 1e9 for k in ca.SHORT_FEATURES},
    )
    res_with_future = ca.score_query(
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=9999,
        query_hour=query_time,
        query_features=q_feats,
        pool_anchors=[*pool, future_junk],
        query_time=query_time,
    )
    assert res_with_future == res

    # Same-cycle & same-symbol (<72h) exclusions + 1 closest neighbour per cycle:
    exact_same_cycle = _make_pool_anchor(
        200, side="short", cycle_id=9999, features=q_feats
    )
    exact_same_sym_71h = _make_pool_anchor(
        201,
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=5001,
        anchor_hour=query_time - timedelta(hours=71),
        matured_at=query_time - HOUR,
        features=q_feats,
    )
    exact_same_sym_72h = _make_pool_anchor(
        202,
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=5002,
        anchor_hour=query_time - timedelta(hours=72),
        matured_at=query_time - HOUR,
        features=q_feats,
    )
    dup_cycle_a = _make_pool_anchor(
        203, side="short", cycle_id=5003, features=q_feats, label_net=0.05
    )
    dup_cycle_b = _make_pool_anchor(
        204, side="short", cycle_id=5003, features=q_feats, label_net=0.05
    )
    res_excl = ca.score_query(
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=9999,
        query_hour=query_time,
        query_features=q_feats,
        pool_anchors=[
            *pool,
            exact_same_cycle,
            exact_same_sym_71h,
            exact_same_sym_72h,
            dup_cycle_a,
            dup_cycle_b,
        ],
        query_time=query_time,
    )
    assert res_excl is not None
    nb_ids = {n["anchor_id"] for n in res_excl.neighbours}
    assert exact_same_cycle["id"] not in nb_ids
    assert exact_same_sym_71h["id"] not in nb_ids
    assert exact_same_sym_72h["id"] in nb_ids
    # At most 1 neighbour from cycle 5003.
    assert not ({dup_cycle_a["id"], dup_cycle_b["id"]} <= nb_ids)

    # Fewer than 4 shared features -> excluded (cannot reach k=15).
    sparse_feats = {"rise": 0.35, "lhrs": 2.3, "oi_chg": 0.45}
    assert (
        ca.score_query(
            side="short",
            symbol="QUERY-USDT-SWAP",
            cycle_id=9999,
            query_hour=query_time,
            query_features=sparse_feats,
            pool_anchors=pool,
            query_time=query_time,
        )
        is None
    )

    # Fire rule boundaries: win < 0.60 or mean_net <= 0.010 or mean_excess <= 0 -> False
    low_net_pool = [
        _make_pool_anchor(i, side="short", label_net=0.010, label_excess=0.02)
        for i in range(30)
    ]
    res_net = ca.score_query(
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=9999,
        query_hour=query_time,
        query_features=q_feats,
        pool_anchors=low_net_pool,
        query_time=query_time,
    )
    assert res_net is not None and res_net.fire is False

    zero_ex_pool = [
        _make_pool_anchor(i, side="short", label_net=0.05, label_excess=0.0)
        for i in range(30)
    ]
    res_ex = ca.score_query(
        side="short",
        symbol="QUERY-USDT-SWAP",
        cycle_id=9999,
        query_hour=query_time,
        query_features=q_feats,
        pool_anchors=zero_ex_pool,
        query_time=query_time,
    )
    assert res_ex is not None and res_ex.fire is False


def test_slots_t4_both_priority_disagree_not_blocked_long_hint_and_no_case_only():
    now = T0
    minutes = {
        sym: {
            "symbol": sym,
            "time": now - timedelta(minutes=1),
            "price": 0.90,
            "ls": 0.95,
            "tp": 1.1,
            "funding": 0.0001,
            "oi": 5e6,
        }
        for sym in (
            "T4FIRE-USDT-SWAP",
            "T4DIS-USDT-SWAP",
            "T4UNSC-USDT-SWAP",
            "S1A-USDT-SWAP",
            "S1B-USDT-SWAP",
            "CASEONLY-USDT-SWAP",
        )
    }
    vols = {sym: 10_000_000.0 for sym in minutes}

    t4_events = [
        {
            "event_id": 101,
            "cycle_id": 1,
            "symbol": "T4DIS-USDT-SWAP",
            "kind": "top",
            "type": "t4_long_crowd",
            "first_at": now - timedelta(minutes=5),  # newer than T4FIRE!
            "ref_high": 1.0,
            "start_price": 0.6,
            "metrics": "{}",
        },
        {
            "event_id": 102,
            "cycle_id": 2,
            "symbol": "T4FIRE-USDT-SWAP",
            "kind": "top",
            "type": "t4_long_crowd",
            "first_at": now - timedelta(minutes=30),  # older, but fire=True!
            "ref_high": 1.0,
            "start_price": 0.6,
            "metrics": "{}",
        },
        {
            "event_id": 103,
            "cycle_id": 3,
            "symbol": "T4UNSC-USDT-SWAP",
            "kind": "top",
            "type": "t4_long_crowd",
            "first_at": now - timedelta(minutes=10),
            "ref_high": 1.0,
            "start_price": 0.6,
            "metrics": "{}",
        },
    ]
    t4_scores = {
        "101": {"fire": False, "win_share": 0.4, "mean_net": -0.01, "mean_excess": 0.0},
        "102": {"fire": True, "win_share": 0.73, "mean_net": 0.04, "mean_excess": 0.03},
    }
    ranked_short, _ = slots.build_short_candidates(
        t4_events=t4_events,
        minutes=minutes,
        vol_24h_map=vols,
        warnings={},
        t4_case_scores=t4_scores,
        now=now,
    )
    # T4FIRE (source='both') MUST rank strictly first even though older than T4DIS!
    # T4DIS (fire=False) is NOT blocked: source='feature' + case_disagree=True.
    # T4UNSC (unscored): source='feature' + case_disagree=False.
    assert [c.symbol for c in ranked_short] == [
        "T4FIRE-USDT-SWAP",
        "T4DIS-USDT-SWAP",
        "T4UNSC-USDT-SWAP",
    ]
    assert ranked_short[0].source == "both"
    assert ranked_short[0].snapshot["case_disagree"] is False
    assert ranked_short[1].source == "feature"
    assert ranked_short[1].snapshot["case_disagree"] is True
    assert ranked_short[2].source == "feature"
    assert ranked_short[2].snapshot["case_disagree"] is False

    # Long candidates: hint chip only, source stays 'feature', priority UNCHANGED!
    # S1A has higher strength (oi_chg=120) than S1B (oi_chg=50); even if S1B has
    # fire=True and S1A has fire=False, S1A MUST remain ahead of S1B!
    cycle_types = [
        {
            "symbol": "S1A-USDT-SWAP",
            "cycle_id": 10,
            "kind": "rise",
            "type": "s1_slow",
            "first_at": now - timedelta(hours=1),
            "start_price": 0.7,
            "metrics": json.dumps({"oi_chg_pct": 120.0, "pump_funding_bps": -30.0}),
        },
        {
            "symbol": "S1B-USDT-SWAP",
            "cycle_id": 11,
            "kind": "rise",
            "type": "s1_slow",
            "first_at": now - timedelta(hours=1),
            "start_price": 0.7,
            "metrics": json.dumps({"oi_chg_pct": 50.0, "pump_funding_bps": -10.0}),
        },
    ]
    long_scores = {
        "10:s1_slow": {"fire": False, "win_share": 0.4, "mean_net": 0.0},
        "11:s1_slow": {"fire": True, "win_share": 0.8, "mean_net": 0.05},
        "99:s1_slow": {"fire": True, "win_share": 0.9, "mean_net": 0.09},
    }
    ranked_long, _ = slots.build_candidates(
        cycle_types=cycle_types,
        active_squeezes=[],
        minutes=minutes,
        vol_24h_map=vols,
        warnings={},
        long_case_scores=long_scores,
        now=now,
    )
    assert [c.symbol for c in ranked_long] == ["S1A-USDT-SWAP", "S1B-USDT-SWAP"]
    assert all(c.source == "feature" for c in ranked_long)
    assert ranked_long[0].snapshot["case_hint"] == "unsupport"
    assert ranked_long[1].snapshot["case_hint"] == "support"
    # Case-only symbol (no feature rule) NEVER enters slots!
    assert "CASEONLY-USDT-SWAP" not in {c.symbol for c in ranked_long + ranked_short}

    # Pool ordering puts 'both' T4 first ahead of feature-only candidates.
    ordered = slots.order_pool_candidates(ranked_long, ranked_short)
    assert ordered[0].symbol == "T4FIRE-USDT-SWAP"
    assert ordered[0].source == "both"

    # SlotItem serialization exposes case_disagree & case_hint cleanly.
    confirmed, _ = slots.confirm_candidate_pool(
        {c.key: 1 for c in ordered},
        ranked_long,
        ranked_short,
        now=now,
    )
    items = {s.symbol: slots.slot_to_item(s, sample_n=5) for s in confirmed}
    assert items["T4FIRE-USDT-SWAP"].source == "both"
    assert items["T4FIRE-USDT-SWAP"].case_disagree is False
    assert items["T4DIS-USDT-SWAP"].source == "feature"
    assert items["T4DIS-USDT-SWAP"].case_disagree is True
    assert items["S1A-USDT-SWAP"].source == "feature"
    assert items["S1A-USDT-SWAP"].case_hint == "unsupport"
    assert items["S1B-USDT-SWAP"].source == "feature"
    assert items["S1B-USDT-SWAP"].case_hint == "support"


@pytest.mark.asyncio
async def test_backfill_dry_run_and_idempotent_apply():
    start_at = T0 - timedelta(days=5)
    closes = [1.0 + 0.01 * i for i in range(60)]
    bars = _make_cycle_bars(start_at, closes)
    cycle = {
        "id": 77,
        "symbol": "BF-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start_at,
        "start_price": 1.0,
        "trigger_at": start_at + HOUR,
        "extreme_at": start_at + 10 * HOUR,
        "extreme_price": 1.5,
        "end_at": start_at + 12 * HOUR,
        "end_reason": "ended",
        "evaluated_at": start_at + 12 * HOUR,
    }

    class FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class FakeBackfillDB:
        def __init__(self) -> None:
            self.inserted_keys: set[tuple] = set()
            self.rows: list[dict] = []

        def transaction(self):
            return FakeTx()

        async def execute(self, sql, *args):
            return "OK"

        async def fetchval(self, sql, *args):
            if "max(hour)" in sql:
                return start_at + 59 * HOUR
            if "INSERT INTO case_anchors" in sql:
                side, sym, cid, kind, ah, _rh, rha = args[:7]
                key = (side, cid, kind if side == "long" else rha)
                if key in self.inserted_keys:
                    return None
                self.inserted_keys.add(key)
                new_id = len(self.rows) + 1
                self.rows.append(
                    {
                        "id": new_id,
                        "side": side,
                        "symbol": sym,
                        "cycle_id": cid,
                        "anchor_hour": ah,
                        "features": json.loads(args[7]),
                        "label_net": args[9],
                        "label_excess": args[11],
                        "label_basis": args[13],
                        "matured_at": args[14],
                    }
                )
                return new_id
            return None

        async def fetch(self, sql, *args):
            if "FROM library_cycles" in sql:
                last_id = args[2]
                return [cycle] if last_id < cycle["id"] else []
            if "WHERE symbol = $1" in sql and "FROM feature_hourly" in sql:
                return [b for b in bars if args[1] <= b["hour"] <= args[2]]
            if "FROM feature_hourly" in sql and "symbol <> ALL" in sql:
                # 25 alt symbols for alt baseline
                out = []
                for idx in range(25):
                    s = f"ALT{idx}-USDT-SWAP"
                    for h_i in range(48):
                        h = args[0] + h_i * HOUR
                        out.append(
                            {
                                "symbol": s,
                                "hour": h,
                                "open": 1.0,
                                "high": 1.01,
                                "low": 0.99,
                                "close": 1.0,
                                "funding_avg": 0.0,
                            }
                        )
                return out
            if "FROM case_anchors" in sql:
                return list(self.rows)
            return []

    db = FakeBackfillDB()
    dry = await bca.backfill_case_anchors(
        db,
        start=start_at - HOUR,
        now=T0,
        apply=False,
        sleep_seconds=0.0,
    )
    assert dry["mode"] == "dry-run"
    assert dry["anchors_found"]["long"] >= 1
    assert dry["anchors_inserted"]["long"] == 0
    assert db.rows == []

    first = await bca.backfill_case_anchors(
        db,
        start=start_at - HOUR,
        now=T0,
        apply=True,
        sleep_seconds=0.0,
    )
    assert first["mode"] == "apply"
    assert first["anchors_inserted"]["long"] == dry["anchors_found"]["long"]

    # Second apply is completely idempotent (0 newly inserted rows).
    second = await bca.backfill_case_anchors(
        db,
        start=start_at - HOUR,
        now=T0,
        apply=True,
        sleep_seconds=0.0,
    )
    assert second["anchors_inserted"] == {"long": 0, "short": 0}


def test_case_signals_summary_splits_basis_and_api_endpoint():
    rows = [
        # Long: 1 fire in 1m_live, 30 fires in hourly_backfill, 2 non-fires.
        {
            "side": "long",
            "query_kind": "anchor",
            "fire": True,
            "label_basis": "1m_live",
            "outcome_net": 0.06,
            "outcome_excess": 0.04,
            "matured_at": T0,
        },
        *[
            {
                "side": "long",
                "query_kind": "anchor",
                "fire": True,
                "label_basis": "hourly_backfill",
                "outcome_net": 0.03 if i % 3 else -0.02,
                "outcome_excess": 0.02,
                "matured_at": T0,
            }
            for i in range(30)
        ],
        {
            "side": "long",
            "query_kind": "long_candidate",
            "fire": False,
            "label_basis": None,
            "outcome_net": None,
            "outcome_excess": None,
            "matured_at": None,
        },
        # Short: 2 fires in 1m_live (t4_candidate), 1 fire in hourly_backfill.
        {
            "side": "short",
            "query_kind": "t4_candidate",
            "fire": True,
            "label_basis": "1m_live",
            "outcome_net": 0.05,
            "outcome_excess": 0.04,
            "matured_at": T0,
        },
        {
            "side": "short",
            "query_kind": "anchor",
            "fire": True,
            "label_basis": "hourly_backfill",
            "outcome_net": 0.02,
            "outcome_excess": 0.01,
            "matured_at": T0,
        },
    ]
    summary = ca.summarize_case_signals_rows(rows)
    assert summary.review_date == "2027-01-25"
    assert summary.long.scored_n == 32
    assert summary.long.fires_n == 31
    assert summary.long.live_1m.matured_fires_n == 1
    assert summary.long.live_1m.sample_insufficient is True
    assert summary.long.live_1m.badge == "样本不足"
    assert summary.long.hourly_backfill.matured_fires_n == 30
    assert summary.long.hourly_backfill.sample_insufficient is False
    assert summary.long.hourly_backfill.badge is None
    assert summary.short.live_1m.matured_fires_n == 1
    assert summary.short.hourly_backfill.matured_fires_n == 1

    # Verify HTTP route GET /api/picks/case-signals with Redis caching.
    class FakeDB:
        async def fetch(self, sql, *args):
            return rows

    class FakeRedis:
        def __init__(self) -> None:
            self.store: dict[str, str] = {}

        async def get(self, key):
            return self.store.get(key)

        async def set(self, key, val, ex=None):
            self.store[key] = val

    app = FastAPI()
    app.include_router(
        picks_route.router, prefix="/api", dependencies=[Depends(current_user)]
    )
    fake_db = FakeDB()
    fake_redis = FakeRedis()
    app.dependency_overrides[get_db] = lambda: fake_db
    app.dependency_overrides[get_redis] = lambda: fake_redis

    with TestClient(app) as client:
        assert client.get("/api/picks/case-signals").status_code == 401
        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        resp = client.get("/api/picks/case-signals")
        assert resp.status_code == 200
        body = resp.json()
        assert body["review_date"] == "2027-01-25"
        assert body["long"]["live_1m"]["matured_fires_n"] == 1
        assert body["long"]["hourly_backfill"]["matured_fires_n"] == 30
        assert body["long"]["hourly_backfill"]["badge"] is None
        assert "api:picks:case_signals:v1" in fake_redis.store
        # Second call hits Redis cache.
        assert client.get("/api/picks/case-signals").json() == body


@pytest.mark.asyncio
async def test_case_anchors_migration_roundtrip_pg():
    url = os.environ.get("TEST_M2_DATABASE_URL")
    if not url:
        pytest.skip("TEST_M2_DATABASE_URL not set")
    conn = await asyncpg.connect(url)
    schema = f"case_anchors_{uuid4().hex[:10]}"
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute((SCRIPTS / "migrate_case_anchors.sql").read_text())

        # Partial unique index for long: (cycle_id, anchor_kind)
        id1 = await conn.fetchval(
            ca.INSERT_CASE_ANCHOR_SQL,
            "long",
            "AAA-USDT-SWAP",
            1,
            "chk0",
            T0,
            1.1,
            T0,
            "{}",
        )
        assert id1 is not None
        dup_long = await conn.fetchval(
            ca.INSERT_CASE_ANCHOR_SQL,
            "long",
            "AAA-USDT-SWAP",
            1,
            "chk0",
            T0 + HOUR,
            1.1,
            T0,
            "{}",
        )
        assert dup_long is None

        # Partial unique index for short: (cycle_id, ref_high_at); new ref_high allowed
        s1 = await conn.fetchval(
            ca.INSERT_CASE_ANCHOR_SQL,
            "short",
            "AAA-USDT-SWAP",
            1,
            "drop95",
            T0 + HOUR,
            1.2,
            T0,
            "{}",
        )
        assert s1 is not None
        dup_short = await conn.fetchval(
            ca.INSERT_CASE_ANCHOR_SQL,
            "short",
            "AAA-USDT-SWAP",
            1,
            "drop95",
            T0 + 2 * HOUR,
            1.2,
            T0,
            "{}",
        )
        assert dup_short is None
        new_high_short = await conn.fetchval(
            ca.INSERT_CASE_ANCHOR_SQL,
            "short",
            "AAA-USDT-SWAP",
            1,
            "drop95",
            T0 + 4 * HOUR,
            1.5,
            T0 + 3 * HOUR,
            "{}",
        )
        assert new_high_short is not None

        # UNIQUE (query_kind, ref) on case_signals
        sig1 = await conn.fetchval(
            ca.INSERT_CASE_SIGNAL_SQL,
            T0,
            T0,
            "short",
            "AAA-USDT-SWAP",
            1,
            "t4_candidate",
            "555",
            15,
            30,
            "[]",
            0.7,
            0.03,
            0.02,
            True,
        )
        assert sig1 is not None
        sig_dup = await conn.fetchval(
            ca.INSERT_CASE_SIGNAL_SQL,
            T0,
            T0,
            "short",
            "AAA-USDT-SWAP",
            1,
            "t4_candidate",
            "555",
            15,
            30,
            "[]",
            0.7,
            0.03,
            0.02,
            True,
        )
        assert sig_dup is None

        await conn.execute((SCRIPTS / "rollback_case_anchors.sql").read_text())
        exists = await conn.fetchval("SELECT to_regclass($1)", f"{schema}.case_anchors")
        assert exists is None
    finally:
        if conn.is_in_transaction():
            await conn.execute("ROLLBACK")
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


@pytest.mark.asyncio
async def test_slot_tick_isolates_case_scoring_error_and_timeout(monkeypatch, caplog):
    now = T0 + timedelta(minutes=15)

    class SavepointTx:
        def __init__(self, parent) -> None:
            self.parent = parent

        async def __aenter__(self):
            self.parent.savepoints_entered += 1
            return self

        async def __aexit__(self, exc_type, exc, tb):
            if exc_type is not None:
                self.parent.savepoints_rolled_back += 1
            return False

    class FakeSlotDB:
        def __init__(self) -> None:
            self.savepoints_entered = 0
            self.savepoints_rolled_back = 0
            self.inserted_slots: list[tuple] = []

        def transaction(self):
            return SavepointTx(self)

        async def execute(self, sql, *args):
            return "OK"

        async def fetchval(self, sql, *args):
            if "INSERT INTO pick_slot_events" in sql:
                self.inserted_slots.append(args)
                return len(self.inserted_slots)
            return 0

        async def fetch(self, sql, *args):
            if "FROM cycle_type_events" in sql and "s1_slow" in sql:
                return [
                    {
                        "symbol": "LONG1-USDT-SWAP",
                        "cycle_id": 10,
                        "kind": "rise",
                        "type": "s1_slow",
                        "first_at": now - timedelta(hours=1),
                        "price_at": 1.0,
                        "ref_high": 1.05,
                        "metrics": json.dumps(
                            {"oi_chg_pct": 80.0, "pump_funding_bps": -20.0}
                        ),
                        "start_price": 0.8,
                    }
                ]
            if "FROM cycle_type_events" in sql and "t4_long_crowd" in sql:
                return [
                    {
                        "event_id": 201,
                        "symbol": "SHRT1-USDT-SWAP",
                        "cycle_id": 20,
                        "kind": "top",
                        "type": "t4_long_crowd",
                        "first_at": now - timedelta(minutes=10),
                        "ref_high": 1.0,
                        "ref_high_at": now - timedelta(hours=2),
                        "start_price": 0.6,
                        "metrics": "{}",
                        "short_exit_reason": None,
                    }
                ]
            if "FROM market_features_1m" in sql:
                return [
                    {
                        "symbol": "LONG1-USDT-SWAP",
                        "time": now - timedelta(seconds=30),
                        "price": 1.02,
                        "ls": 0.85,
                        "tp": 1.1,
                        "funding": -0.001,
                        "oi": 5e6,
                    },
                    {
                        "symbol": "SHRT1-USDT-SWAP",
                        "time": now - timedelta(seconds=30),
                        "price": 0.92,
                        "ls": 1.35,
                        "tp": 0.9,
                        "funding": 0.0002,
                        "oi": 5e6,
                    },
                ]
            if "FROM feature_hourly" in sql:
                return [
                    {"symbol": "LONG1-USDT-SWAP", "vol_24h": 5e6},
                    {"symbol": "SHRT1-USDT-SWAP", "vol_24h": 5e6},
                ]
            return []

    # Case 1: scoring raises -> savepoint rolls back, tick still writes feature slots.
    async def boom(*args, **kwargs):
        raise RuntimeError("case scoring exploded")

    monkeypatch.setattr(slots, "score_slot_candidates", boom)
    db_err = FakeSlotDB()
    state_err: dict = {
        "pending_streaks": {
            ("LONG1-USDT-SWAP", "long"): 1,
            ("SHRT1-USDT-SWAP", "short"): 1,
        }
    }
    with caplog.at_level("ERROR", logger=slots.log.name):
        res_err = await slots.run_slots_db_tick(db_err, now, state=state_err)

    assert db_err.savepoints_entered == 1
    assert db_err.savepoints_rolled_back == 1
    assert res_err["total_candidates"] == 2
    assert db_err.inserted_slots == []
    items_err = [slots.slot_to_item(s, sample_n=0) for s in res_err["slots"]]
    assert all(it.source == "feature" for it in items_err)
    assert all(it.case_disagree is False and it.case_hint is None for it in items_err)
    assert state_err["case_negative_cache"] == {}
    assert any("case scoring failed" in rec.message for rec in caplog.records)

    # Case 2: scoring times out -> savepoint rolls back, tick still returns pool.
    caplog.clear()

    async def hang(*args, **kwargs):
        await asyncio.sleep(5.0)
        return {}, {}

    monkeypatch.setattr(slots, "CASE_SCORE_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(slots, "score_slot_candidates", hang)
    db_to = FakeSlotDB()
    state_to: dict = {
        "pending_streaks": {
            ("LONG1-USDT-SWAP", "long"): 1,
            ("SHRT1-USDT-SWAP", "short"): 1,
        }
    }
    with caplog.at_level("ERROR", logger=slots.log.name):
        res_to = await slots.run_slots_db_tick(db_to, now, state=state_to)

    assert db_to.savepoints_entered == 1
    assert db_to.savepoints_rolled_back == 1
    assert res_to["total_candidates"] == 2
    assert db_to.inserted_slots == []
    items_to = [slots.slot_to_item(s, sample_n=0) for s in res_to["slots"]]
    assert all(it.source == "feature" for it in items_to)
    assert all(it.case_disagree is False and it.case_hint is None for it in items_to)
    assert state_to["case_negative_cache"] == {}
    assert any("case scoring failed" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_negative_cache_skips_requery_within_same_hour_and_expires_next_hour():
    t_tick1 = datetime(2026, 12, 10, 10, 5, tzinfo=timezone.utc)
    t_tick2 = datetime(2026, 12, 10, 10, 6, tzinfo=timezone.utc)
    t_next_hour = datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc)
    start_at = datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc)
    bars = _make_cycle_bars(start_at, [1.0, 1.1, 1.2, 1.3, 1.4, 1.32])

    class CountingDB:
        def __init__(self) -> None:
            self.fetch_sqls: list[str] = []
            self.fetchval_sqls: list[str] = []

        async def execute(self, sql, *args):
            return "OK"

        async def fetchval(self, sql, *args):
            self.fetchval_sqls.append(sql)
            if "max(hour)" in sql:
                return start_at + 4 * HOUR
            return None

        async def fetch(self, sql, *args):
            self.fetch_sqls.append(sql)
            if "FROM library_cycles" in sql:
                return [
                    {
                        "id": 77,
                        "symbol": "NEG-USDT-SWAP",
                        "start_at": start_at,
                        "start_price": 1.0,
                        "trigger_at": start_at + HOUR,
                        "extreme_price": 1.4,
                    }
                ]
            if "FROM feature_hourly" in sql:
                return [b for b in bars if args[1] <= b["hour"] <= args[2]]
            if "FROM case_anchors" in sql:
                # Only 5 cycles (< 30) -> score_query returns None!
                return [_make_pool_anchor(i, side=args[0]) for i in range(5)]
            return []

    t4_inputs = [
        {
            "event_id": 501,
            "cycle_id": 77,
            "first_at": t_tick1 - timedelta(minutes=2),
            "ref_high": 1.4,
        }
    ]
    long_inputs = [{"cycle_id": 77, "rule": "s1_slow"}]
    neg_cache: dict[tuple[str, str], datetime] = {}

    # Tick 1 (10:05): pool < 30 -> returns empty maps, populates negative cache -> 11:00
    db1 = CountingDB()
    t4_res1, long_res1 = await ca.score_slot_candidates(
        db1,
        short_t4_events=t4_inputs,
        long_candidates=long_inputs,
        now=t_tick1,
        negative_cache=neg_cache,
    )
    assert t4_res1 == {} and long_res1 == {}
    assert len(db1.fetch_sqls) > 0
    assert neg_cache == {
        ("t4_candidate", "501"): t_next_hour,
        ("long_candidate", "77:s1_slow"): t_next_hour,
    }

    # Tick 2 (10:06, same hour): zero DB queries executed for cached-None candidates!
    db2 = CountingDB()
    t4_res2, long_res2 = await ca.score_slot_candidates(
        db2,
        short_t4_events=t4_inputs,
        long_candidates=long_inputs,
        now=t_tick2,
        negative_cache=neg_cache,
    )
    assert t4_res2 == {} and long_res2 == {}
    assert db2.fetch_sqls == []
    assert db2.fetchval_sqls == []

    # Tick 3 (11:00, next published hour): entries expire and are re-queried!
    db3 = CountingDB()
    await ca.score_slot_candidates(
        db3,
        short_t4_events=t4_inputs,
        long_candidates=long_inputs,
        now=t_next_hour,
        negative_cache=neg_cache,
    )
    assert len(db3.fetch_sqls) > 0
    assert neg_cache == {
        ("t4_candidate", "501"): t_next_hour + HOUR,
        ("long_candidate", "77:s1_slow"): t_next_hour + HOUR,
    }


@pytest.mark.asyncio
async def test_backfill_apply_parses_json_string_features_from_asyncpg():
    """apply mode parses jsonb features returned as raw JSON str from asyncpg."""
    start_at = T0 - timedelta(days=15)
    # 31 matured anchors returned with features serialized as JSON strings (asyncpg),
    # plus 1 later query anchor after all 31 have matured.
    stored_anchors = []
    for idx in range(31):
        row = _make_pool_anchor(
            idx,
            side="short",
            anchor_hour=start_at + idx * HOUR,
        )
        row["features"] = json.dumps(row["features"])
        stored_anchors.append(row)
    query_anchor = _make_pool_anchor(
        31,
        side="short",
        symbol="QSTR-USDT-SWAP",
        cycle_id=9999,
        anchor_hour=T0,
        matured_at=None,
        label_net=0.0,
        label_excess=0.0,
    )
    query_anchor["features"] = json.dumps(query_anchor["features"])
    query_anchor["label_net"] = None
    query_anchor["label_excess"] = None
    stored_anchors.append(query_anchor)

    class FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class FakeJsonStrDB:
        def __init__(self) -> None:
            self.inserted_signals: list[tuple] = []

        def transaction(self):
            return FakeTx()

        async def execute(self, sql, *args):
            if "INSERT INTO case_signals" in sql:
                self.inserted_signals.append(args)
            return "OK"

        async def fetchval(self, sql, *args):
            if "max(hour)" in sql:
                return T0
            return None

        async def fetch(self, sql, *args):
            if "FROM case_anchors" in sql:
                return list(stored_anchors)
            return []

    db = FakeJsonStrDB()
    summary = await bca.backfill_case_anchors(
        db,
        start=start_at - HOUR,
        now=T0 + HOUR,
        apply=True,
        sleep_seconds=0.0,
    )
    assert summary["signals_scored"]["short"] == 1
    assert summary["signals_fired"]["short"] == 1
    assert len(db.inserted_signals) == 1


async def test_label_anchor_1m_live_passes_entry_price_time_bounds():
    from backend.opportunities.common import ENTRY_PRICES_SQL

    assert "AND time >= $3 AND time <= $4" in ENTRY_PRICES_SQL
    entry_calls: list[tuple] = []

    class FakeDB:
        async def fetch(self, sql, *args):
            if sql == ENTRY_PRICES_SQL:
                entry_calls.append(args)
            return []

        async def execute(self, sql, *args):
            return None

    anchor = {
        "id": 77,
        "symbol": "TEST-USDT-SWAP",
        "side": "long",
        "anchor_hour": T0,
    }
    labeled = await ca._label_anchor_1m_live(
        FakeDB(),
        anchor,
        hourly_cache={},
        long_alt_cache={},
        short_alt_cache={},
    )
    assert labeled is False
    expected_entry = T0 + HOUR
    assert entry_calls == [
        (["TEST-USDT-SWAP"], [expected_entry], expected_entry, expected_entry)
    ]

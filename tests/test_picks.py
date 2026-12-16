"""Unit and real-Postgres tests for coin pick agent (rules r1, outcomes, AI, API)."""

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.routes import desk
from backend.api.routes import picks as picks_route
from backend.opportunities import picks as pk
from backend.opportunities.reference_high import ReferenceHigh

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
T0 = datetime(2026, 12, 16, 14, 5, 20, tzinfo=timezone.utc)


def _minute_stat(
    stamp,
    price=10.0,
    *,
    funding=0.0001,
    ls=1.0,
    tp=1.0,
    oi=10000.0,
):
    return {
        "time": stamp,
        "price": price,
        "funding": funding,
        "ls": ls,
        "tp": tp,
        "oi": oi,
    }


def _warn(state, stamp):
    return {"state": state, "updated_at": stamp, "minute_at": stamp}


def test_migration_mirrored_verbatim_in_init_db():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    for name in ("migrate_coin_picks.sql", "migrate_pick_hypotheses.sql"):
        migration = (SCRIPTS / name).read_text().strip()
        assert migration in init_db


def test_hint_avoid_parity_with_desk():
    cases = [
        ("ALT-USDT-SWAP", True, -0.0010, 1.2),
        ("ALT-USDT-SWAP", True, -0.0009, 1.5),
        ("ALT-USDT-SWAP", True, -0.0020, 1.19),
        ("ALT-USDT-SWAP", False, -0.0020, 1.5),
        ("ALT-USDT-SWAP", True, None, 1.5),
        ("ALT-USDT-SWAP", True, -0.0020, None),
        ("BTC-USDT-SWAP", True, -0.0020, 1.5),
        ("ETH-USDT-SWAP", True, -0.0020, 1.5),
    ]
    for sym, past, funding, ls in cases:
        got = pk.is_hint_avoid(sym, is_past_top=past, funding=funding, ls=ls)
        want = desk.is_hint_avoid(sym, is_past_top=past, funding=funding, ls=ls)
        assert got == want


def test_up_hour_freshness_uses_bar_close():
    # At 14:00:20 UTC, hour=12:00 closed at 13:00 (1h00m20s ago <= 2h) -> FRESH.
    now = datetime(2026, 12, 16, 14, 0, 20, tzinfo=timezone.utc)
    assert pk.up_hour_is_fresh(datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc), now)
    # hour=11:00 closed at 12:00 (2h00m20s ago > 2h) -> STALE.
    assert not pk.up_hour_is_fresh(
        datetime(2026, 12, 16, 11, 0, tzinfo=timezone.utc), now
    )
    # hour=14:00 closes at 15:00 (> now) -> future / not usable.
    assert not pk.up_hour_is_fresh(
        datetime(2026, 12, 16, 14, 0, tzinfo=timezone.utc), now
    )
    assert not pk.up_hour_is_fresh(None, now)


def test_r1_bans_freshness_dedupe_caps_and_zombies():
    now = T0
    fresh_t = now - timedelta(minutes=2)
    stale_t = now - timedelta(minutes=6)
    up_hour = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)

    up_rows = [
        {"symbol": "BTC-USDT-SWAP", "rank": 1, "score": 0.99},
        {"symbol": "ETH-USDT-SWAP", "rank": 2, "score": 0.98},
        {"symbol": "LIT-USDT-SWAP", "rank": 3, "score": 0.95},
        {"symbol": "PAST-USDT-SWAP", "rank": 4, "score": 0.94},
        {"symbol": "AVOID-USDT-SWAP", "rank": 5, "score": 0.93},
        {"symbol": "STALE-USDT-SWAP", "rank": 6, "score": 0.92},
        {"symbol": "DUP-USDT-SWAP", "rank": 7, "score": 0.91},
        {"symbol": "L1-USDT-SWAP", "rank": 8, "score": 0.85},
        {"symbol": "L2-USDT-SWAP", "rank": 9, "score": 0.80},
        {"symbol": "L3-USDT-SWAP", "rank": 10, "score": 0.75},
        # rank 11 must be excluded even if valid.
        {"symbol": "L11-USDT-SWAP", "rank": 11, "score": 0.99},
    ]
    minute_stats = {
        sym: _minute_stat(fresh_t, price=10.0, funding=0.0001, ls=1.0)
        for sym in (
            "BTC-USDT-SWAP",
            "ETH-USDT-SWAP",
            "LIT-USDT-SWAP",
            "PAST-USDT-SWAP",
            "DUP-USDT-SWAP",
            "L1-USDT-SWAP",
            "L2-USDT-SWAP",
            "L3-USDT-SWAP",
            "L11-USDT-SWAP",
            "SQPUMP-USDT-SWAP",
            "SQFALL-USDT-SWAP",
            "NEG-USDT-SWAP",
            "ZOMBIE-USDT-SWAP",
            "STALEW-USDT-SWAP",
            "S1-USDT-SWAP",
            "S2-USDT-SWAP",
            "S3-USDT-SWAP",
            "S4-USDT-SWAP",
            "S5-USDT-SWAP",
            "S6-USDT-SWAP",
        )
    }
    minute_stats["AVOID-USDT-SWAP"] = _minute_stat(
        fresh_t, price=10.0, funding=-0.0012, ls=1.45
    )
    minute_stats["STALE-USDT-SWAP"] = _minute_stat(stale_t, price=10.0)
    minute_stats["NEG-USDT-SWAP"] = _minute_stat(
        fresh_t, price=10.0, funding=-0.0005, ls=0.9
    )

    warnings = {
        "LIT-USDT-SWAP": _warn("lit", fresh_t),
        "PAST-USDT-SWAP": _warn("past_top", fresh_t),
        "AVOID-USDT-SWAP": _warn("past_top", fresh_t),
        "SQPUMP-USDT-SWAP": _warn("past_top", fresh_t),
        "SQFALL-USDT-SWAP": _warn("past_top", fresh_t),
        "NEG-USDT-SWAP": _warn("past_top", fresh_t),
        "ZOMBIE-USDT-SWAP": _warn("past_top", fresh_t),
        "STALEW-USDT-SWAP": _warn("past_top", stale_t),
        "BTC-USDT-SWAP": _warn("past_top", fresh_t),
        "S1-USDT-SWAP": _warn("past_top", fresh_t),
        "S2-USDT-SWAP": _warn("past_top", fresh_t),
        "S3-USDT-SWAP": _warn("past_top", fresh_t),
        "S4-USDT-SWAP": _warn("past_top", fresh_t),
        "S5-USDT-SWAP": _warn("past_top", fresh_t),
        "S6-USDT-SWAP": _warn("past_top", fresh_t),
    }
    squeeze_by_sym = {
        "L1-USDT-SWAP": "pump",  # pump squeeze does NOT ban long
        "SQPUMP-USDT-SWAP": "pump",
        "SQFALL-USDT-SWAP": "fall",
    }
    ref_highs = {
        "PAST-USDT-SWAP": ReferenceHigh(
            "PAST-USDT-SWAP", "cycle", now - timedelta(days=2), 16.0, now - pk.DAY
        ),
        "AVOID-USDT-SWAP": ReferenceHigh(
            "AVOID-USDT-SWAP", "cycle", now - timedelta(days=2), 20.0, now - pk.DAY
        ),
        "SQPUMP-USDT-SWAP": ReferenceHigh(
            "SQPUMP-USDT-SWAP", "cycle", now - timedelta(days=2), 20.0, now - pk.DAY
        ),
        "SQFALL-USDT-SWAP": ReferenceHigh(
            "SQFALL-USDT-SWAP", "cycle", now - timedelta(days=2), 20.0, now - pk.DAY
        ),
        "NEG-USDT-SWAP": ReferenceHigh(
            "NEG-USDT-SWAP", "cycle", now - timedelta(days=2), 20.0, now - pk.DAY
        ),
        # Zombie: low30 fallback with high older than 7 days -> must be excluded!
        "ZOMBIE-USDT-SWAP": ReferenceHigh(
            "ZOMBIE-USDT-SWAP",
            "low30",
            now - timedelta(days=12),
            50.0,
            now - timedelta(days=8),
        ),
        "STALEW-USDT-SWAP": ReferenceHigh(
            "STALEW-USDT-SWAP", "cycle", now - timedelta(days=2), 30.0, now - pk.DAY
        ),
        # S1..S6: drawdowns 60%, 55%, 50%, 45%, 40%, 35% (cap at 5 -> S6 dropped)
        "S1-USDT-SWAP": ReferenceHigh(
            "S1-USDT-SWAP",
            "cycle",
            now - timedelta(days=10),
            25.0,
            now - timedelta(days=9),
        ),
        "S2-USDT-SWAP": ReferenceHigh(
            "S2-USDT-SWAP",
            "low30",
            now - timedelta(days=7),
            22.22,
            now - timedelta(days=6),
        ),
        "S3-USDT-SWAP": ReferenceHigh(
            "S3-USDT-SWAP", "cycle", now - timedelta(days=2), 20.0, now - pk.DAY
        ),
        "S4-USDT-SWAP": ReferenceHigh(
            "S4-USDT-SWAP", "cycle", now - timedelta(days=2), 18.18, now - pk.DAY
        ),
        "S5-USDT-SWAP": ReferenceHigh(
            "S5-USDT-SWAP", "cycle", now - timedelta(days=2), 16.67, now - pk.DAY
        ),
        "S6-USDT-SWAP": ReferenceHigh(
            "S6-USDT-SWAP", "cycle", now - timedelta(days=2), 15.38, now - pk.DAY
        ),
    }

    picks = pk.select_r1_picks(
        now=now,
        up_hour=up_hour,
        up_rows=up_rows,
        minute_stats=minute_stats,
        warnings=warnings,
        squeeze_by_sym=squeeze_by_sym,
        ref_highs=ref_highs,
        recent_picks={("DUP-USDT-SWAP", "long")},
    )
    longs = [p for p in picks if p.direction == "long"]
    shorts = [p for p in picks if p.direction == "short"]

    assert [p.symbol for p in longs] == [
        "L1-USDT-SWAP",
        "L2-USDT-SWAP",
        "L3-USDT-SWAP",
    ]
    assert [p.rank for p in longs] == [1, 2, 3]
    assert "逼空中" in longs[0].rule_reasons
    assert "上涨模型第8名" in longs[0].rule_reasons

    # Max 5 shorts per run; S1..S5 beat PAST (37.5%) and S6 (35%).
    assert [p.symbol for p in shorts] == [
        "S1-USDT-SWAP",
        "S2-USDT-SWAP",
        "S3-USDT-SWAP",
        "S4-USDT-SWAP",
        "S5-USDT-SWAP",
    ]
    assert [p.rank for p in shorts] == [1, 2, 3, 4, 5]
    assert all(
        sym not in {p.symbol for p in shorts}
        for sym in (
            "BTC-USDT-SWAP",
            "AVOID-USDT-SWAP",
            "SQPUMP-USDT-SWAP",
            "SQFALL-USDT-SWAP",
            "NEG-USDT-SWAP",
            "ZOMBIE-USDT-SWAP",
            "STALEW-USDT-SWAP",
        )
    )
    assert "周期回落" in shorts[0].rule_reasons
    assert "7日内高点回落" in shorts[1].rule_reasons
    assert "非拥挤" in shorts[0].rule_reasons


def test_hypothesis_selection_boundaries_snapshots_dedupe_and_caps():
    now = T0
    fresh_t = now - timedelta(minutes=2)
    stale_t = now - timedelta(minutes=6)
    start_t = now - timedelta(days=2)
    high_t = now - pk.HOUR

    # 6 qualifying h1 symbols (H1_1..H1_6) to test cap=5, plus edge-case symbols.
    open_cycles = {
        "BTC-USDT-SWAP": ReferenceHigh(
            "BTC-USDT-SWAP", "cycle", start_t, 100000.0, high_t, cycle_id=1
        ),
        "STALE-USDT-SWAP": ReferenceHigh(
            "STALE-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=2
        ),
        "LOW30-USDT-SWAP": ReferenceHigh(
            "LOW30-USDT-SWAP", "low30", start_t, 10.0, high_t, cycle_id=None
        ),
        "BELOW70-USDT-SWAP": ReferenceHigh(
            "BELOW70-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=3
        ),
        "AT70-USDT-SWAP": ReferenceHigh(
            "AT70-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=4
        ),
        "MIN29-USDT-SWAP": ReferenceHigh(
            "MIN29-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=5
        ),
        "EDGE5-USDT-SWAP": ReferenceHigh(
            "EDGE5-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=6
        ),
        "DUPH1-USDT-SWAP": ReferenceHigh(
            "DUPH1-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=7
        ),
        "H1A-USDT-SWAP": ReferenceHigh(
            "H1A-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=11
        ),
        "H1B-USDT-SWAP": ReferenceHigh(
            "H1B-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=12
        ),
        "H1C-USDT-SWAP": ReferenceHigh(
            "H1C-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=13
        ),
        "H1D-USDT-SWAP": ReferenceHigh(
            "H1D-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=14
        ),
        "H1E-USDT-SWAP": ReferenceHigh(
            "H1E-USDT-SWAP", "cycle", start_t, 10.0, high_t, cycle_id=15
        ),
    }
    minute_stats = {
        sym: _minute_stat(fresh_t, price=9.0, funding=-0.0008, ls=1.0)
        for sym in open_cycles
    }
    minute_stats["STALE-USDT-SWAP"] = _minute_stat(stale_t, price=9.0)
    # 0.70 boundary: 6.99 fails, 7.00 passes.
    minute_stats["BELOW70-USDT-SWAP"] = _minute_stat(fresh_t, price=6.99)
    minute_stats["AT70-USDT-SWAP"] = _minute_stat(
        fresh_t, price=7.0, funding=-0.0015, ls=1.45
    )
    # No r1 bans on hypotheses: H1A is lit, AT70 is past_top + hint_avoid.
    warnings = {
        "H1A-USDT-SWAP": _warn("lit", fresh_t),
        "AT70-USDT-SWAP": _warn("past_top", fresh_t),
    }
    funding_60m = {
        "BTC-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        "STALE-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        "LOW30-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        "BELOW70-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        # 29 valid minutes -> excluded; 30 valid minutes -> included.
        "MIN29-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 29},
        # Exactly -0.0005 -> excluded (strictly < -0.0005).
        "EDGE5-USDT-SWAP": {"funding_60m_avg": -0.0005, "funding_60m_minutes": 60},
        "DUPH1-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        "AT70-USDT-SWAP": {"funding_60m_avg": -0.0020, "funding_60m_minutes": 30},
        "H1A-USDT-SWAP": {"funding_60m_avg": -0.0016, "funding_60m_minutes": 45},
        "H1B-USDT-SWAP": {"funding_60m_avg": -0.0012, "funding_60m_minutes": 50},
        "H1C-USDT-SWAP": {"funding_60m_avg": -0.0009, "funding_60m_minutes": 55},
        "H1D-USDT-SWAP": {"funding_60m_avg": -0.0007, "funding_60m_minutes": 60},
        "H1E-USDT-SWAP": {"funding_60m_avg": -0.00051, "funding_60m_minutes": 60},
    }
    pump_squeeze_bps = {
        "BTC-USDT-SWAP": -20.0,
        "BELOW70-USDT-SWAP": -20.0,
        "DUPH1-USDT-SWAP": -15.0,  # deduped in h1 only, STILL eligible for h2!
        "H1A-USDT-SWAP": -8.2,
        "AT70-USDT-SWAP": -30.0,
    }
    # r1 recent_picks must NOT block h1/h2; h1 recent_picks blocks only h1.
    recent_picks = {
        ("H1A-USDT-SWAP", "long", "r1"),
        ("DUPH1-USDT-SWAP", "long", "h1-funding"),
    }

    got = pk.select_hypothesis_picks(
        now=now,
        minute_stats=minute_stats,
        warnings=warnings,
        open_cycle_highs=open_cycles,
        funding_60m=funding_60m,
        pump_squeeze_bps=pump_squeeze_bps,
        recent_picks=recent_picks,
    )
    h1 = [p for p in got if p.rules_version == pk.TRACK_H1_FUNDING]
    h2 = [p for p in got if p.rules_version == pk.TRACK_H2_SQUEEZE]

    # h1-funding stopped 2026-12-16 (decision 20): never generates new picks.
    assert h1 == []

    # h2-squeeze: ordered by most negative pump_funding_bps; DUPH1 allowed in h2.
    assert [p.symbol for p in h2] == [
        "AT70-USDT-SWAP",
        "DUPH1-USDT-SWAP",
        "H1A-USDT-SWAP",
    ]
    assert [p.rank for p in h2] == [1, 2, 3]
    assert h2[0].snapshot["cycle_id"] == 4
    assert h2[0].snapshot["is_past_top"] is True
    assert h2[0].snapshot["hint_avoid"] is True
    assert h2[2].rule_reasons == ["逼空中", "拉升期资金费 −8 bps"]
    assert h2[2].snapshot["cycle_id"] == 11
    assert h2[2].snapshot["is_lit"] is True
    assert h2[2].snapshot["pump_funding_bps"] == pytest.approx(-8.2)


def test_h3_bico_boundaries_085_ls1_dedupe_and_cap():
    now = T0
    fresh_t = now - timedelta(minutes=2)
    start_t = now - timedelta(days=2)
    high_t = now - pk.HOUR

    syms = (
        "BTC-USDT-SWAP",
        "BELOW85-USDT-SWAP",
        "AT85-USDT-SWAP",
        "LS10-USDT-SWAP",
        "LSNONE-USDT-SWAP",
        "MIN29-USDT-SWAP",
        "DUPH3-USDT-SWAP",
        "B1-USDT-SWAP",
        "B2-USDT-SWAP",
        "B3-USDT-SWAP",
        "B4-USDT-SWAP",
        "B5-USDT-SWAP",
    )
    open_cycles = {
        sym: ReferenceHigh(sym, "cycle", start_t, 10.0, high_t, cycle_id=100 + i)
        for i, sym in enumerate(syms)
    }
    minute_stats = {
        sym: _minute_stat(fresh_t, price=9.2, funding=-0.0010, ls=0.65) for sym in syms
    }
    # 0.85 boundary: 8.49 fails h3-bico, 8.50 passes h3-bico.
    minute_stats["BELOW85-USDT-SWAP"] = _minute_stat(fresh_t, price=8.49, ls=0.65)
    minute_stats["AT85-USDT-SWAP"] = _minute_stat(fresh_t, price=8.50, ls=0.99)
    # LS < 1.0 boundary: 1.0 and None fail; 0.99 passes.
    minute_stats["LS10-USDT-SWAP"] = _minute_stat(fresh_t, price=9.5, ls=1.0)
    minute_stats["LSNONE-USDT-SWAP"] = _minute_stat(fresh_t, price=9.5, ls=None)

    # No r1 bans: lit warning on AT85 must NOT block h3-bico.
    warnings = {"AT85-USDT-SWAP": _warn("lit", fresh_t)}
    funding_60m = {
        "BTC-USDT-SWAP": {"funding_60m_avg": -0.0050, "funding_60m_minutes": 60},
        "BELOW85-USDT-SWAP": {"funding_60m_avg": -0.0020, "funding_60m_minutes": 60},
        "AT85-USDT-SWAP": {"funding_60m_avg": -0.0025, "funding_60m_minutes": 30},
        "LS10-USDT-SWAP": {"funding_60m_avg": -0.0020, "funding_60m_minutes": 60},
        "LSNONE-USDT-SWAP": {"funding_60m_avg": -0.0020, "funding_60m_minutes": 60},
        "MIN29-USDT-SWAP": {"funding_60m_avg": -0.0020, "funding_60m_minutes": 29},
        "DUPH3-USDT-SWAP": {"funding_60m_avg": -0.0030, "funding_60m_minutes": 60},
        "B1-USDT-SWAP": {"funding_60m_avg": -0.0018, "funding_60m_minutes": 60},
        "B2-USDT-SWAP": {"funding_60m_avg": -0.0014, "funding_60m_minutes": 60},
        "B3-USDT-SWAP": {"funding_60m_avg": -0.0010, "funding_60m_minutes": 60},
        "B4-USDT-SWAP": {"funding_60m_avg": -0.0008, "funding_60m_minutes": 60},
        "B5-USDT-SWAP": {"funding_60m_avg": -0.0006, "funding_60m_minutes": 60},
    }
    recent_picks = {
        ("DUPH3-USDT-SWAP", "long", pk.TRACK_H3_BICO),
        ("B1-USDT-SWAP", "long", pk.RULES_VERSION),
        ("B1-USDT-SWAP", "long", pk.TRACK_H1_FUNDING),
    }

    got = pk.select_hypothesis_picks(
        now=now,
        minute_stats=minute_stats,
        warnings=warnings,
        open_cycle_highs=open_cycles,
        funding_60m=funding_60m,
        pump_squeeze_bps={},
        recent_picks=recent_picks,
    )
    h1_syms = {p.symbol for p in got if p.rules_version == pk.TRACK_H1_FUNDING}
    h3 = [p for p in got if p.rules_version == pk.TRACK_H3_BICO]

    # h1-funding stopped; B5 dropped by h3 cap=5.
    assert h1_syms == set()
    assert [p.symbol for p in h3] == [
        "AT85-USDT-SWAP",
        "B1-USDT-SWAP",
        "B2-USDT-SWAP",
        "B3-USDT-SWAP",
        "B4-USDT-SWAP",
    ]
    assert [p.rank for p in h3] == [1, 2, 3, 4, 5]
    assert all(p.direction == "long" for p in h3)
    assert h3[0].rule_reasons == [
        "BICO逼空型",
        "近高点",
        "资金费 −0.25%",
        "散户多空比 0.99",
    ]
    assert h3[0].snapshot["cycle_id"] == 102
    assert h3[0].snapshot["is_lit"] is True
    assert h3[0].snapshot["funding_60m_avg"] == pytest.approx(-0.0025)
    assert h3[0].snapshot["ls"] == pytest.approx(0.99)


def test_outcome_math_signs_both_censored_and_horizons():
    entry_bar = datetime(2026, 12, 14, 0, 1, tzinfo=timezone.utc)
    # 1) Short pick: price falls -12% at 24h (touching tp10 <= 90 at minute 30),
    #    spike on entry_bar itself (time == entry_bar) must NOT trigger sl5!
    short_rows = [
        {
            "time": entry_bar,
            "price_high": 120.0,
            "price_low": 99.0,
            "price_close": 100.0,
        }
    ]
    for i in range(1, 48 * 60 + 1):
        px = 98.0 if i < 30 else (88.0 if i <= 24 * 60 else 92.0)
        hi = 102.0 if i == 10 else px
        lo = 87.0 if i == 30 else px
        short_rows.append(
            {
                "time": entry_bar + i * pk.MINUTE,
                "price_high": hi,
                "price_low": lo,
                "price_close": px,
            }
        )

    # Horizon not reached yet (+30m): all horizons stay None, not censored.
    early = pk.compute_outcomes(
        "short", 100.0, entry_bar, short_rows, entry_bar + timedelta(minutes=30)
    )
    assert early["ret_1h"] is None
    assert early["ret_24h"] is None
    assert early["first_touch"] is None
    assert early["censored"] is False
    assert early["done_48h"] is False

    # Full 48h matured: short returns are positive when price drops; mae <= 0.
    full = pk.compute_outcomes(
        "short", 100.0, entry_bar, short_rows, entry_bar + pk.H48 + pk.FILL_SLACK
    )
    assert full["ret_1h"] == pytest.approx(0.12)
    assert full["ret_4h"] == pytest.approx(0.12)
    assert full["ret_24h"] == pytest.approx(0.12)
    assert full["mfe_24h"] == pytest.approx(0.13)
    assert full["mae_24h"] == pytest.approx(-0.02)
    assert full["first_touch"] == "tp10"
    assert full["censored"] is False
    assert full["done_48h"] is True

    # 2) Same-minute tp10 + sl5 -> "both" (never "tp10").
    both_rows = [
        {
            "time": entry_bar + i * pk.MINUTE,
            "price_high": 112.0 if i == 5 else 100.0,
            "price_low": 94.0 if i == 5 else 100.0,
            "price_close": 100.0,
        }
        for i in range(1, 48 * 60 + 1)
    ]
    both_out = pk.compute_outcomes(
        "long", 100.0, entry_bar, both_rows, entry_bar + pk.H48 + pk.FILL_SLACK
    )
    assert both_out["first_touch"] == "both"
    assert both_out["censored"] is False

    # 3) < 95% coverage -> censored=True, first_touch=None (never silent "none").
    sparse_rows = [
        {
            "time": entry_bar + i * pk.MINUTE,
            "price_high": 101.0,
            "price_low": 99.0,
            "price_close": 100.0,
        }
        for i in range(1, 100)
    ]
    censored_out = pk.compute_outcomes(
        "long", 100.0, entry_bar, sparse_rows, entry_bar + pk.H48 + pk.FILL_SLACK
    )
    assert censored_out["censored"] is True
    assert censored_out["ret_24h"] is None
    assert censored_out["first_touch"] is None

    # 4) Alt baseline survivorship & direction sign check.
    raw_alt, alt_n, alt_missing = pk.compute_alt_baseline(
        {"A": 100.0, "B": 100.0, "C": 100.0},
        {"A": 95.0, "B": 95.0},
        fallback_prices={"C": 95.0},
    )
    assert raw_alt == pytest.approx(-0.05)
    assert alt_n == 3
    assert alt_missing == 1
    # During a -5% alt selloff, short pick falling -5% has excess = +5% - (+5%) = 0%.
    short_alt = -raw_alt
    assert 0.05 - short_alt == pytest.approx(0.0)


async def test_ai_reasons_skipped_failed_and_ok_do_not_block():
    updates = []

    class FakeConn:
        async def execute(self, sql, pid, reason, status):
            updates.append((pid, reason, status))

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    pool = FakePool()
    sample = [
        pk.NewPickRecord(1, "A-USDT-SWAP", "long", 1, 0.8, ["上涨模型第1名"], {}),
        pk.NewPickRecord(2, "B-USDT-SWAP", "short", 1, 0.4, ["已过顶 −40%"], {}),
    ]

    # No key -> skipped.
    no_key = SimpleNamespace(ai_config=lambda: None)
    res_skip = await pk.generate_pick_reasons(pool, no_key, sample)
    assert res_skip == {1: "skipped", 2: "skipped"}

    # Provider fails on one pick, succeeds (>120 chars truncated) on the other.
    updates.clear()
    ds_cfg = SimpleNamespace(provider="deepseek")
    with_key = SimpleNamespace(ai_config=lambda: ds_cfg)

    async def fake_provider(cfg, payload, timeout):
        assert timeout <= pk.AI_CALL_TIMEOUT
        if "A-USDT-SWAP" in payload:
            raise RuntimeError("upstream 503")
        return "测试理由" * 40

    res = await pk.generate_pick_reasons(pool, with_key, sample, provider=fake_provider)
    assert res == {1: "failed", 2: "ok"}
    by_id = {pid: (reason, status) for pid, reason, status in updates}
    assert by_id[1] == (None, "failed")
    assert by_id[2][1] == "ok" and len(by_id[2][0]) == pk.AI_MAX_CHARS


def test_picks_http_routes_auth_422_cache_and_contract(monkeypatch):
    class MemoryCache:
        def __init__(self):
            self.values = {}
            self.ttls = {}

        async def get(self, key):
            return self.values.get(key)

        async def set(self, key, value, ex):
            self.values[key] = value
            self.ttls[key] = ex

    app = FastAPI()
    app.include_router(
        picks_route.router, prefix="/api", dependencies=[Depends(current_user)]
    )
    cache = MemoryCache()
    app.dependency_overrides[get_db] = lambda: None
    app.dependency_overrides[get_redis] = lambda: cache

    sample_pick = pk.Pick(
        id=1,
        symbol="ALT-USDT-SWAP",
        direction="short",
        picked_at=T0,
        rules_version="r1",
        rank=1,
        score=0.38,
        rule_reasons=["已过顶 −38%", "周期回落", "非拥挤"],
        ai_reason="价格回落且资金费未拥挤。",
        ai_status="ok",
        price_at_pick=1.0,
        entry_price=0.99,
        ret_1h=0.02,
        ret_4h=0.04,
        ret_24h=0.08,
        alt_ret_24h=0.03,
        excess_24h=0.05,
        mfe_24h=0.09,
        mae_24h=-0.01,
        first_touch="none",
        censored=False,
    )

    seen_tracks: list[tuple[str, str]] = []

    async def fake_current(db, now, track="r1"):
        seen_tracks.append(("current", track))
        return pk.CurrentPicksResponse(
            generated_at=now,
            rules_version=track,
            last_run_at=T0,
            last_run_status="ok",
            picks=[sample_pick.model_copy(update={"rules_version": track})],
            tracks=list(pk.TRACKS),
            hypothesis_count=3,
        )

    async def fake_history(db, now, days, track="r1"):
        seen_tracks.append(("history", track))
        picked = sample_pick.model_copy(update={"rules_version": track})
        return pk.HistoryPicksResponse(
            days=days,
            summary=pk.HistorySummary(
                all=pk.summarize_picks([picked]),
                long=pk.summarize_picks([]),
                short=pk.summarize_picks([picked]),
            ),
            picks=[picked],
            tracks=list(pk.TRACKS),
        )

    monkeypatch.setattr(picks_route, "read_current_picks", fake_current)
    monkeypatch.setattr(picks_route, "read_history_picks", fake_history)

    with TestClient(app) as client:
        assert client.get("/api/picks/current").status_code == 401
        assert client.get("/api/picks/history").status_code == 401

        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        cur = client.get("/api/picks/current")
        assert cur.status_code == 200
        body = cur.json()
        assert set(body) == {
            "generated_at",
            "rules_version",
            "last_run_at",
            "last_run_status",
            "picks",
            "tracks",
            "hypothesis_count",
        }
        assert body["hypothesis_count"] == 3
        assert [t["rules_version"] for t in body["tracks"]] == [
            "r1",
            "h2-squeeze",
            "h3-bico",
            "h1-funding",
        ]
        assert [t["active"] for t in body["tracks"]] == [True, True, True, False]
        assert body["tracks"][-1]["label"] == "假设 · 负资金费（已停用）"
        assert set(body["picks"][0]) == {
            "id",
            "symbol",
            "direction",
            "picked_at",
            "rules_version",
            "rank",
            "score",
            "rule_reasons",
            "ai_reason",
            "ai_status",
            "price_at_pick",
            "entry_price",
            "ret_1h",
            "ret_4h",
            "ret_24h",
            "alt_ret_24h",
            "excess_24h",
            "mfe_24h",
            "mae_24h",
            "first_touch",
            "censored",
        }
        assert client.get("/api/picks/current").json() == body
        r_h1 = client.get("/api/picks/current", params={"track": "h1-funding"})
        assert r_h1.status_code == 200
        r_h2 = client.get("/api/picks/current", params={"track": "h2-squeeze"})
        assert r_h2.status_code == 200
        r_h3 = client.get("/api/picks/current", params={"track": "h3-bico"})
        assert r_h3.status_code == 200
        assert cache.ttls == {
            "api:picks:current:v3:r1": 30,
            "api:picks:current:v3:h1-funding": 30,
            "api:picks:current:v3:h2-squeeze": 30,
            "api:picks:current:v3:h3-bico": 30,
        }

        for bad_track in ("all", "h4", "r2", ""):
            res_cur = client.get("/api/picks/current", params={"track": bad_track})
            assert res_cur.status_code == 422
            res_hist = client.get("/api/picks/history", params={"track": bad_track})
            assert res_hist.status_code == 422

        for bad_days in (0, 5, 60, "abc"):
            res = client.get("/api/picks/history", params={"days": bad_days})
            assert res.status_code == 422
        for ok_days in (7, 14, 30):
            hist = client.get("/api/picks/history", params={"days": ok_days})
            assert hist.status_code == 200
            hbody = hist.json()
            assert hbody["days"] == ok_days
            assert len(hbody["tracks"]) == 4
            assert set(hbody["summary"]) == {"all", "long", "short"}
            assert set(hbody["summary"]["all"]) == {
                "n",
                "n_24h",
                "hit_rate_24h",
                "avg_ret_24h",
                "avg_excess_24h",
                "tp10",
                "sl5",
                "both",
                "none",
                "censored",
            }
        h_hyp = client.get(
            "/api/picks/history", params={"days": 14, "track": "h3-bico"}
        )
        assert h_hyp.status_code == 200
        assert h_hyp.json()["picks"][0]["rules_version"] == "h3-bico"
        assert ("history", "h3-bico") in seen_tracks


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_picks_db_end_to_end_migration_run_outcomes_and_api():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "coin_picks_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in (
            "market_features_1m",
            "feature_hourly",
            "opportunity_models",
            "opportunity_predictions",
            "top_warning_live",
            "library_cycles",
            "cycle_watch_squeeze",
        ):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING IDENTITY INCLUDING INDEXES)"
            )
        # Migration idempotence + rollback roundtrip (base + hypotheses).
        mig = (SCRIPTS / "migrate_coin_picks.sql").read_text()
        rb = (SCRIPTS / "rollback_coin_picks.sql").read_text()
        mig_hyp = (SCRIPTS / "migrate_pick_hypotheses.sql").read_text()
        rb_hyp = (SCRIPTS / "rollback_pick_hypotheses.sql").read_text()
        await conn.execute(mig)
        await conn.execute(mig)
        await conn.execute(rb)
        await conn.execute(mig)
        await conn.execute(mig_hyp)
        await conn.execute(mig_hyp)
        await conn.execute(rb_hyp)
        await conn.execute(mig_hyp)

        now_utc = datetime.now(timezone.utc).replace(
            minute=20, second=20, microsecond=0
        )
        run_at = now_utc - timedelta(days=3)
        up_hour = run_at.replace(minute=0, second=0) - pk.HOUR
        fresh_min = run_at.replace(second=0) - pk.MINUTE
        entry_bar = pk.floor_minute(run_at) + pk.MINUTE

        await conn.execute(
            """
            INSERT INTO opportunity_models
              (version, kind, label, features, weights, intercept, mean, sd,
               trained_from, trained_until, calibration, metrics, active)
            VALUES ('pick-test-v1', 'up', 'Up', '[]', '[]', 0, '[]', '[]',
                    $1, $1, '{}', '{}', true)
            """,
            up_hour,
        )
        await conn.execute(
            """
            INSERT INTO opportunity_predictions
              (hour, symbol, model_version, kind, rank, score, eligible, already_moving)
            VALUES
              ($1, 'LONG1-USDT-SWAP', 'pick-test-v1', 'up', 1, 0.72, true, false),
              ($1, 'BTC-USDT-SWAP', 'pick-test-v1', 'up', 2, 0.99, true, false)
            """,
            up_hour,
        )
        # Seed open cycles for SHORT1 (high 20 -> -50%), LONG1 (high 10 -> near high,
        # qualifies for r1 + h1-funding + h2-squeeze simultaneously), and H1SHORT29
        # (only 29 valid funding minutes -> must NOT qualify for h1-funding).
        await conn.execute(
            """
            INSERT INTO library_cycles
              (symbol, direction, kind, status, start_at, start_price, trigger_at,
               extreme_at, extreme_price, sources)
            VALUES
              ('SHORT1-USDT-SWAP', 'up', 'fast', 'open', $1, 5.0, $2, $3, 20.0,
               ARRAY['detector']),
              ('LONG1-USDT-SWAP', 'up', 'fast', 'open', $1, 5.0, $2, $3, 10.0,
               ARRAY['detector']),
              ('H1SHORT29-USDT-SWAP', 'up', 'fast', 'open', $1, 5.0, $2, $3, 10.0,
               ARRAY['detector'])
            """,
            up_hour - timedelta(hours=8),
            up_hour - timedelta(hours=6),
            up_hour - timedelta(hours=5),
        )
        await conn.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, open, close, high, low, volume_usd, oi_usd,
               funding_avg, long_liq_usd, short_liq_usd, minutes, final_minutes,
               trade_minutes, oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            VALUES
              ($1, 'SHORT1-USDT-SWAP', 15, 18, 20, 14, 100, 100, 0.0001,
               0, 0, 60, 60, 60, 60, 60, 60, 60),
              ($1, 'LONG1-USDT-SWAP', 8, 9.5, 10, 8, 100, 100, -0.0008,
               0, 0, 60, 60, 60, 60, 60, 60, 60),
              ($1, 'H1SHORT29-USDT-SWAP', 8, 9.5, 10, 8, 100, 100, -0.0008,
               0, 0, 60, 60, 60, 60, 60, 60, 60),
              ($2, 'ZOMBIE1-USDT-SWAP', 4, 5, 5, 4, 100, 100, 0.0001,
               0, 0, 60, 60, 60, 60, 60, 60, 60),
              ($3, 'ZOMBIE1-USDT-SWAP', 18, 19, 25, 17, 100, 100, 0.0001,
               0, 0, 60, 60, 60, 60, 60, 60, 60)
            """,
            up_hour - timedelta(hours=5),
            up_hour - timedelta(days=12),
            up_hour - timedelta(days=10),
        )
        await conn.execute(
            """
            INSERT INTO top_warning_live
              (symbol, state, price, low30, ls, ls_min, tp, tp_max,
               minute_at, updated_at)
            VALUES
              ('SHORT1-USDT-SWAP', 'past_top', 10, 4, 1.0, 0.4, 0.8, 1.5, $1, $1),
              ('AVOID1-USDT-SWAP', 'past_top', 10, 4, 1.5, 0.4, 0.8, 1.5, $1, $1),
              ('SQ1-USDT-SWAP', 'past_top', 10, 4, 1.0, 0.4, 0.8, 1.5, $1, $1),
              ('ZOMBIE1-USDT-SWAP', 'past_top', 10, 4, 1.0, 0.4, 0.8, 1.5, $1, $1)
            """,
            fresh_min,
        )
        await conn.execute(
            """
            INSERT INTO cycle_watch_squeeze
              (cycle_id, kind, symbol, on_at, off_at, funding_bps_on,
               funding_bps_last, updated_at)
            VALUES
              (999, 'fall', 'SQ1-USDT-SWAP', $1, NULL, -12.0, -12.0, $1),
              (998, 'pump', 'LONG1-USDT-SWAP', $1, NULL, -14.0, -14.0, $1)
            """,
            fresh_min,
        )
        await conn.execute(
            """
            INSERT INTO market_features_1m
              (time, symbol, price_open, price_high, price_low, price_close,
               account_ls_ratio, account_ls_status, top_position_ls_ratio,
               top_position_ls_status, funding_rate, funding_status,
               oi_usd, oi_status, coverage, quality, age_seconds,
               source_flags, is_final)
            VALUES
              ($1, 'LONG1-USDT-SWAP', 10, 10.2, 9.9, 10.0,
               0.9, 'VALID', 1.1, 'VALID', -0.0008, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'H1SHORT29-USDT-SWAP', 10, 10.1, 9.9, 10.0,
               0.9, 'VALID', 1.1, 'VALID', -0.0008, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'BTC-USDT-SWAP', 90000, 90100, 89900, 90000,
               0.9, 'VALID', 1.1, 'VALID', 0.0001, 'VALID',
               100000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'SHORT1-USDT-SWAP', 10, 10.1, 9.9, 10.0,
               1.0, 'VALID', 0.8, 'VALID', 0.0001, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'AVOID1-USDT-SWAP', 10, 10.1, 9.9, 10.0,
               1.5, 'VALID', 0.8, 'VALID', -0.0015, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'SQ1-USDT-SWAP', 10, 10.1, 9.9, 10.0,
               1.0, 'VALID', 0.8, 'VALID', 0.0001, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE),
              ($1, 'ZOMBIE1-USDT-SWAP', 10, 10.1, 9.9, 10.0,
               1.0, 'VALID', 0.8, 'VALID', 0.0001, 'VALID',
               1000, 'VALID', 1, 1, 0, 0, FALSE)
            """,
            fresh_min,
        )
        # Seed 29 extra valid funding minutes for LONG1 (total 30 -> qualifies)
        # and 28 extra valid funding minutes for H1SHORT29 (total 29 -> excluded).
        extra_funding_rows = [
            (fresh_min - k * pk.MINUTE, "LONG1-USDT-SWAP", -0.0008)
            for k in range(1, 30)
        ]
        extra_funding_rows.extend(
            (fresh_min - k * pk.MINUTE, "H1SHORT29-USDT-SWAP", -0.0008)
            for k in range(1, 29)
        )
        await conn.executemany(
            """
            INSERT INTO market_features_1m
              (time, symbol, price_open, price_high, price_low, price_close,
               funding_rate, funding_status, coverage, quality, age_seconds,
               source_flags, is_final)
            VALUES ($1, $2, 10, 10.1, 9.9, 10.0, $3, 'VALID', 1, 1, 0, 0, FALSE)
            """,
            extra_funding_rows,
        )

        async with conn.transaction():
            inserted = await pk.run_db_tick(conn, run_at)
        # Returned list for AI contains ONLY r1 picks (hypotheses never call AI).
        assert {(p.symbol, p.direction) for p in inserted} == {
            ("LONG1-USDT-SWAP", "long"),
            ("SHORT1-USDT-SWAP", "short"),
        }
        run_row = await conn.fetchrow(
            "SELECT id, rules_version, n_long, n_short FROM coin_pick_runs ORDER BY id"
        )
        assert run_row["rules_version"] == "r1"
        assert (run_row["n_long"], run_row["n_short"]) == (1, 1)
        all_rows = await conn.fetch(
            "SELECT symbol, direction, rules_version, ai_status FROM coin_picks"
        )
        # h1-funding stopped: NO new h1-funding row generated; h2 and h3 stay active.
        assert {
            (r["symbol"], r["direction"], r["rules_version"], r["ai_status"])
            for r in all_rows
        } == {
            ("LONG1-USDT-SWAP", "long", "r1", "pending"),
            ("SHORT1-USDT-SWAP", "short", "r1", "pending"),
            ("LONG1-USDT-SWAP", "long", "h2-squeeze", "skipped"),
            ("LONG1-USDT-SWAP", "long", "h3-bico", "skipped"),
        }
        # Dedupe: running 15 minutes later creates 0 new picks across all tracks.
        async with conn.transaction():
            again = await pk.run_db_tick(conn, run_at + timedelta(minutes=15))
        assert again == []
        assert await conn.fetchval("SELECT count(*) FROM coin_picks") == 4

        # Seed a pre-existing h1-funding pick (before stop): must keep getting
        # outcome fills, stay readable, and be excluded from hypothesis_count.
        await conn.execute(
            pk.INSERT_PICK_SQL,
            run_row["id"],
            run_at,
            "LONG1-USDT-SWAP",
            "long",
            pk.TRACK_H1_FUNDING,
            1,
            0.0008,
            '["资金费 −0.08%", "周期内未过顶"]',
            "{}",
            10.0,
            entry_bar,
            "skipped",
        )

        # Seed final entry + 48h paths for LONG1 (+12% -> tp10), SHORT1 (-10% -> tp10),
        # ALTPEER (+2% at 24h), and BTC (+50%, must be excluded from alt baseline).
        path_rows = []
        for sym, px0, px24 in (
            ("LONG1-USDT-SWAP", 10.0, 11.2),
            ("SHORT1-USDT-SWAP", 10.0, 9.0),
            ("ALTPEER-USDT-SWAP", 10.0, 10.2),
            ("BTC-USDT-SWAP", 90000.0, 135000.0),
        ):
            path_rows.append((entry_bar, sym, px0, px0, px0, px0))
            for i in range(1, 48 * 60 + 1):
                px = px24 if i >= 60 else px0
                path_rows.append((entry_bar + i * pk.MINUTE, sym, px, px, px, px))
        await conn.executemany(
            """
            INSERT INTO market_features_1m
              (time, symbol, price_open, price_high, price_low, price_close,
               coverage, quality, age_seconds, source_flags, is_final)
            VALUES ($1, $2, $3, $4, $5, $6, 1, 1, 0, 0, TRUE)
            """,
            path_rows,
        )

        # Fill outcomes once 48h + 10m have elapsed.
        fill_now = entry_bar + pk.H48 + pk.FILL_SLACK
        async with conn.transaction():
            await pk._fill_outcomes(conn, fill_now)

        # Verify read_current_picks within 24h and HTTP routes against real DB.
        cur_24h = await pk.read_current_picks(conn, run_at + timedelta(hours=1))
        assert cur_24h.last_run_status == "ok"
        assert len(cur_24h.picks) == 2
        # Excludes stopped h1-funding row; counts only active h2-squeeze + h3-bico.
        assert cur_24h.hypothesis_count == 2
        cur_h1 = await pk.read_current_picks(
            conn, run_at + timedelta(hours=1), pk.TRACK_H1_FUNDING
        )
        assert [p.symbol for p in cur_h1.picks] == ["LONG1-USDT-SWAP"]

        class FakeRedis:
            def __init__(self):
                self.store = {}

            async def get(self, key):
                return self.store.get(key)

            async def set(self, key, value, ex=None):
                self.store[key] = value

        app = FastAPI()
        app.include_router(picks_route.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: conn
        app.dependency_overrides[get_redis] = lambda: FakeRedis()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            cur = await client.get("/api/picks/current")
            assert cur.status_code == 200
            hist = await client.get("/api/picks/history", params={"days": 7})
            assert hist.status_code == 200
            hbody = hist.json()
            hist_h1 = await client.get(
                "/api/picks/history", params={"days": 7, "track": "h1-funding"}
            )
            assert hist_h1.status_code == 200
            h1_body = hist_h1.json()
            hist_h2 = await client.get(
                "/api/picks/history", params={"days": 7, "track": "h2-squeeze"}
            )
            assert hist_h2.status_code == 200
            h2_body = hist_h2.json()
            hist_h3 = await client.get(
                "/api/picks/history", params={"days": 7, "track": "h3-bico"}
            )
            assert hist_h3.status_code == 200
            h3_body = hist_h3.json()
            bad_track = await client.get(
                "/api/picks/history", params={"days": 7, "track": "all"}
            )
            assert bad_track.status_code == 422

        by_sym = {row["symbol"]: row for row in hbody["picks"]}
        # Equal-weight alt 24h long mean across LONG1(+12%), SHORT1(-10%), ALTPEER(+2%)
        # = (+0.12 - 0.10 + 0.02) / 3 = +0.04 / 3 (BTC excluded!).
        raw_alt = (0.12 - 0.10 + 0.02) / 3.0
        assert by_sym["LONG1-USDT-SWAP"]["ret_24h"] == pytest.approx(0.12)
        assert by_sym["LONG1-USDT-SWAP"]["alt_ret_24h"] == pytest.approx(raw_alt)
        assert by_sym["LONG1-USDT-SWAP"]["excess_24h"] == pytest.approx(0.12 - raw_alt)
        assert by_sym["LONG1-USDT-SWAP"]["first_touch"] == "tp10"
        assert by_sym["SHORT1-USDT-SWAP"]["ret_24h"] == pytest.approx(0.10)
        assert by_sym["SHORT1-USDT-SWAP"]["alt_ret_24h"] == pytest.approx(-raw_alt)
        assert by_sym["SHORT1-USDT-SWAP"]["excess_24h"] == pytest.approx(0.10 + raw_alt)
        assert by_sym["SHORT1-USDT-SWAP"]["first_touch"] == "tp10"
        # Track isolation: r1 summary has n=2, never mixed with h1/h2/h3.
        assert hbody["summary"]["all"]["n"] == 2
        assert hbody["summary"]["all"]["n_24h"] == 2
        assert hbody["summary"]["all"]["hit_rate_24h"] == pytest.approx(1.0)
        assert hbody["summary"]["all"]["tp10"] == 2
        # Hypothesis tracks have outcomes graded and isolated summaries.
        assert h1_body["summary"]["all"]["n"] == 1
        assert h1_body["summary"]["short"]["n"] == 0
        assert h1_body["picks"][0]["ai_status"] == "skipped"
        assert h1_body["picks"][0]["ret_24h"] == pytest.approx(0.12)
        assert h1_body["picks"][0]["first_touch"] == "tp10"
        assert h2_body["summary"]["all"]["n"] == 1
        assert h2_body["picks"][0]["ai_status"] == "skipped"
        assert h2_body["picks"][0]["ret_24h"] == pytest.approx(0.12)
        assert h3_body["summary"]["all"]["n"] == 1
        assert h3_body["picks"][0]["ai_status"] == "skipped"
        assert h3_body["picks"][0]["ret_24h"] == pytest.approx(0.12)
        assert "BICO逼空型" in h3_body["picks"][0]["rule_reasons"]
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()

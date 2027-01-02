"""Unit and DB integration tests for Decision 64 (Binance open rebound gate)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.library_cycles import router as library_cycles_router
from backend.binance.features import LIVE_HOURLY_START
from backend.features.hourly import HOUR
from backend.library import (
    case_anchors,
    cycle_matches,
    cycle_review,
    cycles,
    cycles_backfill,
    open_cycles,
)
from backend.opportunities import cycle_watch, reference_high

UTC = timezone.utc
MINUTE = timedelta(minutes=1)


def _bar(
    base: datetime,
    offset_h: int,
    close: float,
    *,
    open_p: float | None = None,
    high: float | None = None,
    low: float | None = None,
) -> dict:
    o = close if open_p is None else open_p
    h = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    return {
        "hour": base + offset_h * HOUR,
        "open": o,
        "high": h,
        "low": lo,
        "close": close,
    }


def _anchor_bar(hour: datetime, close: float, *, high: float | None = None) -> dict:
    return {
        "hour": hour,
        "open": close,
        "high": close if high is None else high,
        "low": close,
        "close": close,
        "volume_usd": 500_000.0,
        "oi_usd": 2_000_000.0,
        "funding_avg": 0.0001,
        "funding_minutes": 60,
        "account_ls_last": 1.0,
        "basis_avg": 0.0,
        "short_liq_usd": 10_000.0,
        "long_liq_usd": 5_000.0,
        "final_minutes": 60,
    }


async def _write_hourly(conn, symbol: str, bars: list[dict]) -> None:
    await conn.executemany(
        "INSERT INTO bn.feature_hourly "
        "(symbol, hour, open, high, low, close, volume_usd, oi_usd, "
        "funding_avg, account_ls_last, basis_avg, "
        "long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes, "
        "oi_minutes, funding_minutes, basis_minutes, obi_minutes) "
        "VALUES ($1, $2, $3, $4, $5, $6, 1000000, 5000000, "
        "0.0001, 1.0, 0.0, "
        "5000, 10000, 60, 60, 60, 60, 60, 60, 0) "
        "ON CONFLICT (symbol, hour) DO UPDATE SET open=EXCLUDED.open, "
        "high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close",
        [(symbol, b["hour"], b["open"], b["high"], b["low"], b["close"]) for b in bars],
    )


async def _write_minute(conn, symbol: str, ts: datetime, price: float) -> None:
    await conn.execute(
        "INSERT INTO bn.market_features_1m "
        "(symbol, time, price_close, price_high, price_low, is_final, "
        "quality, coverage, age_seconds, source_flags) "
        "VALUES ($1, $2, $3, $3, $3, TRUE, 1, 1, 0, 0) "
        "ON CONFLICT (symbol, time) DO UPDATE SET price_close=EXCLUDED.price_close, "
        "price_high=EXCLUDED.price_high, price_low=EXCLUDED.price_low",
        symbol,
        ts,
        price,
    )


@pytest.fixture
async def bn_gate_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    try:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        yield conn, symbols
    finally:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        if symbols:
            await conn.execute(
                "DELETE FROM bn.feature_hourly WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


# ---------------------------------------------------------------------------
# Pure unit tests
# ---------------------------------------------------------------------------


def test_compute_rebound_gate_matches_review_rebound_rule_and_edge_cases():
    """compute_rebound_gate matches _check_rebound_rule on all edge cases."""
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    prior_168 = [
        _bar(t0, h, 0.058 if h == -140 else (0.044 if h == -1 else 0.050))
        for h in range(-168, 0)
    ]

    # 1) Crash rebound (top close 0.0519 <= 0.058) -> prior_hi=0.058, breakout_at=None
    reb_bars = [*prior_168, _bar(t0, 0, 0.040), _bar(t0, 6, 0.0519)]
    prior_hi, brk = cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, reb_bars, recompute_prior=True
    )
    assert prior_hi == pytest.approx(0.058)
    assert brk is None
    tuples = [(b["hour"], b["open"], b["high"], b["low"], b["close"]) for b in reb_bars]
    ok_rev, _, _ = cycle_review._check_rebound_rule(t0, t0 + 6 * HOUR, tuples)
    assert ok_rev is False

    # 2) Strict '>' boundary: exact tie 0.058 does NOT break out; 0.0581 DOES.
    tie_bars = [*prior_168, _bar(t0, 0, 0.040), _bar(t0, 6, 0.058)]
    prior_hi, brk = cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, tie_bars, recompute_prior=True
    )
    assert prior_hi == pytest.approx(0.058)
    assert brk is None

    strict_bars = [*prior_168, _bar(t0, 0, 0.040), _bar(t0, 6, 0.0581)]
    prior_hi, brk = cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, strict_bars, recompute_prior=True
    )
    assert prior_hi == pytest.approx(0.058)
    assert brk == t0 + 6 * HOUR

    # 3) Wick-top parity (Advisor Trap 2): bar after extreme_at (> extreme_at) with
    #    close > prior_hi must NOT trigger breakout until extreme_at reaches it.
    wick_bars = [
        *prior_168,
        _bar(t0, 0, 0.040),
        _bar(t0, 6, 0.050, open_p=0.048, high=0.070, low=0.047),  # extreme_at = h6
        _bar(t0, 10, 0.062, open_p=0.055, high=0.065, low=0.054),  # > h6, high <= 0.07
        _bar(t0, 12, 0.068, open_p=0.062, high=0.075, low=0.061),  # new extreme = h12
    ]
    prior_hi, brk_at_h6 = cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, wick_bars, recompute_prior=True
    )
    assert prior_hi == pytest.approx(0.058)
    assert brk_at_h6 is None
    _, brk_at_h12 = cycles.compute_rebound_gate(
        t0, t0 + 12 * HOUR, wick_bars, prior_high_close=prior_hi, breakout_at=None
    )
    assert brk_at_h12 == t0 + 10 * HOUR

    # 4) New-listing exemption: 71 valid prior bars -> exempt (None, None);
    #    72 valid prior bars -> enforced (0.080, None). Invalid/None bars ignored.
    bars_71 = [
        *(_bar(t0, h, 0.080) for h in range(-71, 0)),
        {"hour": t0 - 80 * HOUR, "close": None},
        {"hour": t0 - 81 * HOUR, "close": float("nan")},
        {"hour": t0 - 82 * HOUR, "close": 0.0},
        _bar(t0, 0, 0.040),
        _bar(t0, 6, 0.0519),
    ]
    assert cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, bars_71, recompute_prior=True
    ) == (None, None)

    bars_72 = [_bar(t0, -72, 0.080), *bars_71]
    p72, b72 = cycles.compute_rebound_gate(
        t0, t0 + 6 * HOUR, bars_72, recompute_prior=True
    )
    assert p72 == pytest.approx(0.080)
    assert b72 is None

    # 5) is_rebound_gated_out helper: Binance-only, OKX always False.
    gated = {"prior_high_close": 0.058, "breakout_at": None}
    passed = {"prior_high_close": 0.058, "breakout_at": t0 + 6 * HOUR}
    exempt = {"prior_high_close": None, "breakout_at": None}
    assert cycles.is_rebound_gated_out(gated, venue="binance") is True
    assert cycles.is_rebound_gated_out(gated, venue="okx") is False
    assert cycles.is_rebound_gated_out(passed, venue="binance") is False
    assert cycles.is_rebound_gated_out(exempt, venue="binance") is False


def test_case_anchors_detect_causal_breakout_gate():
    """Advisor Trap 1: never emit anchors before breakout_at (or when None)."""
    start_at = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    trigger_at = start_at + 2 * HOUR
    breakout_at = start_at + 20 * HOUR

    # Pre-bars + 40 hours: climb through trigger (h2) with a pre-breakout pullback at
    # h8, then break out at h20, hit a new high at h26, and drop95 at h27.
    bars = [_anchor_bar(start_at + h * HOUR, 1.0) for h in range(-120, 0)]
    closes = [1.0 + 0.02 * i for i in range(40)]
    closes[7] = 1.40
    closes[8] = 1.25  # pre-breakout drop95 (<= 0.95 * 1.40) at h8 < breakout_at
    for i in range(9, 20):
        closes[i] = 1.30 + 0.01 * (i - 9)
    for i in range(20, 27):
        closes[i] = 1.50 + 0.05 * (i - 20)  # h26 = 1.80
    closes[27] = 1.65  # post-breakout drop95 (<= 0.95 * 1.80 = 1.71) at h27
    for i in range(28, 40):
        closes[i] = 1.66 + 0.02 * (i - 28)
    for i, c in enumerate(closes):
        bars.append(_anchor_bar(start_at + i * HOUR, c))

    base_cycle = {
        "id": 77,
        "symbol": "TEST-USDT-SWAP",
        "direction": "up",
        "status": "open",
        "start_at": start_at,
        "start_price": 1.0,
        "trigger_at": trigger_at,
        "end_at": None,
        "end_reason": None,
    }

    # 1) Unconfirmed rebound -> zero anchors
    assert (
        case_anchors.detect_cycle_anchors(
            {**base_cycle, "prior_high_close": 1.45, "breakout_at": None}, bars
        )
        == []
    )

    # 2) Breakout at T0+20h -> ZERO anchors emitted in [T0+2h, T0+20h),
    #    anchors at >= T0+20h (chk24 at h26, drop95 at h27) ARE emitted!
    specs = case_anchors.detect_cycle_anchors(
        {**base_cycle, "prior_high_close": 1.45, "breakout_at": breakout_at}, bars
    )
    assert specs
    assert all(s.anchor_hour >= breakout_at for s in specs)
    long_kinds = {s.anchor_kind for s in specs if s.side == "long"}
    assert "chk0" not in long_kinds
    assert "chk6" not in long_kinds
    assert "chk12" not in long_kinds
    assert "chk24" in long_kinds
    short_hours = [s.anchor_hour for s in specs if s.side == "short"]
    assert start_at + 8 * HOUR not in short_hours
    assert start_at + 27 * HOUR in short_hours

    # 3) New listing / OKX (prior_high_close is None) -> emits from trigger_at as before
    specs_exempt = case_anchors.detect_cycle_anchors(
        {**base_cycle, "prior_high_close": None, "breakout_at": None}, bars
    )
    assert any(s.anchor_kind == "chk0" for s in specs_exempt if s.side == "long")
    assert any(
        s.anchor_hour == start_at + 8 * HOUR for s in specs_exempt if s.side == "short"
    )


# ---------------------------------------------------------------------------
# Disposable TimescaleDB integration tests (Binance bn schema)
# ---------------------------------------------------------------------------


async def test_cycles_run_open_rebound_lifecycle_profiles_matches_and_consumers(
    bn_gate_db,
):
    """End-to-end check across cycles.run + all 6 open-cycle consumers on Binance."""
    conn, symbols = bn_gate_db
    s_reb = f"REBLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    s_new = f"NEWLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    s_pump = f"PMPLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    s_pad = f"PADREB-{uuid4().hex[:6]}-USDT-SWAP"
    s_hist = f"HISTCMP-{uuid4().hex[:6]}-USDT-SWAP"
    s_old_reb = f"OLDREB-{uuid4().hex[:6]}-USDT-SWAP"
    s_old_ok = f"OLDOK-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_reb, s_new, s_pump, s_pad, s_hist, s_old_reb, s_old_ok])

    # Anchor t0 to the DB wall clock (>= LIVE_HOURLY_START + 200h) so open
    # cycles s_new/s_pump stay well under 72h old when BINANCE_STATS /
    # bucket_stats evaluate topped_over_72h against SQL now().
    db_now = await conn.fetchval("SELECT now()")
    t0 = max(
        LIVE_HOURLY_START + 200 * HOUR,
        db_now.replace(minute=0, second=0, microsecond=0) - 12 * HOUR,
    )
    prior_720 = [
        _bar(t0, h, 0.058 if h == -140 else (0.044 if h == -1 else 0.050))
        for h in range(-720, 0)
    ]
    prior_168 = prior_720[-168:]
    base_rise = [
        _bar(t0, 0, 0.040),
        _bar(t0, 1, 0.041),
        _bar(t0, 2, 0.043),
        _bar(t0, 3, 0.045),
    ]
    # s_reb has full 30d history so read_reference_highs exercises the low30 fallback.
    await _write_hourly(conn, s_reb, [*prior_720, *base_rise, _bar(t0, 4, 0.0519)])
    await _write_hourly(
        conn,
        s_new,
        [
            *(_bar(t0, h, 0.080) for h in range(-48, -1)),
            _bar(t0, -1, 0.044),
            *base_rise,
            _bar(t0, 4, 0.0519),
        ],
    )
    await _write_hourly(conn, s_pump, [*prior_168, *base_rise, _bar(t0, 4, 0.066)])
    await _write_hourly(conn, s_pad, [_bar(t0, -100, 0.050)])

    # Seed one finalized complete cycle so record_matches has a candidate pool.
    await conn.execute(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down,
            copied_through, snapshot_through,
            prior_high_close, breakout_at, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 1.0, $3,
            $4, 1.5, $5, 1.1,
            $5, 'round_trip', $5,
            0.5, 26.67, 12.0, 12.0,
            $6, $6,
            1.1, $3, ARRAY['detector']
        )
        """,
        s_hist,
        t0 - 120 * HOUR,
        t0 - 116 * HOUR,
        t0 - 108 * HOUR,
        t0 - 96 * HOUR,
        t0 + 24 * HOUR,
    )

    # Seed a completed crash rebound still waiting for 7-day padding
    # (copied_through < win_end): must stay hidden from open_cycles & BINANCE_STATS!
    await conn.execute(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down,
            copied_through, snapshot_through,
            prior_high_close, breakout_at, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 0.040, $3,
            $3, 0.0519, $4, 0.041,
            $4, 'round_trip', $4,
            0.2975, 21.0, 4.0, 2.0,
            $4, $4,
            0.058, NULL, ARRAY['detector']
        )
        """,
        s_pad,
        t0,
        t0 + 4 * HOUR,
        t0 + 6 * HOUR,
    )

    # Phase 1: cycles.run detects s_reb, s_new, s_pump as open cycles on Binance.
    now1 = t0 + 5 * HOUR + 20 * MINUTE
    await cycles.run(conn, now1, venue="binance")

    rows1 = {
        r["symbol"]: dict(r)
        for r in await conn.fetch(
            "SELECT * FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
            [s_reb, s_new, s_pump],
        )
    }
    assert set(rows1) == {s_reb, s_new, s_pump}
    assert rows1[s_reb]["status"] == "open"
    assert rows1[s_reb]["prior_high_close"] == pytest.approx(0.058)
    assert rows1[s_reb]["breakout_at"] is None
    assert rows1[s_new]["status"] == "open"
    assert rows1[s_new]["prior_high_close"] is None
    assert rows1[s_new]["breakout_at"] is None
    assert rows1[s_pump]["status"] == "open"
    assert rows1[s_pump]["prior_high_close"] == pytest.approx(0.058)
    assert rows1[s_pump]["breakout_at"] == t0 + 4 * HOUR

    # Consumer 1: open_cycles.read_open_cycles hides s_reb (open) AND s_pad (padding)
    oc1 = await open_cycles.read_open_cycles(conn, now=now1, venue="binance")
    oc1_syms = {item["symbol"] for item in oc1["cycles"]}
    assert oc1_syms == {s_new, s_pump}

    # Consumer 2: BINANCE_STATS tracking.total excludes s_reb and s_pad.
    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance")
    app.include_router(library_cycles_router)
    app.dependency_overrides[get_db] = lambda: conn
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        stats1 = (await client.get("/library/cycles/stats")).json()
        assert stats1["open"]["total"] == 2

        # Consumer 3: cycles.py skipped open_profile/record_matches for s_reb;
        # matches exist for s_new and s_pump only.
        match_cids = {
            r["cycle_id"]
            for r in await conn.fetch("SELECT cycle_id FROM bn.library_cycle_matches")
        }
        assert rows1[s_reb]["id"] not in match_cids
        assert rows1[s_new]["id"] in match_cids
        assert rows1[s_pump]["id"] in match_cids

        # Defensive check: even if a stale match row exists for s_reb,
        # latest_match + HTTP /{id}/match hide it on Binance.
        await conn.execute(
            "INSERT INTO bn.library_cycle_matches "
            "(cycle_id, hour, rise_pct, fall_pct, type, matches) "
            "VALUES ($1, $2, 29.75, 0, 'other', '[]'::jsonb)",
            rows1[s_reb]["id"],
            t0 + 4 * HOUR,
        )
        assert (
            await cycle_matches.latest_match(conn, rows1[s_reb]["id"], venue="binance")
            is None
        )
        assert (
            await client.get(f"/library/cycles/{rows1[s_reb]['id']}/match")
        ).status_code == 404
        assert (
            await client.get(f"/library/cycles/{rows1[s_pump]['id']}/match")
        ).status_code == 200
        await conn.execute(
            "DELETE FROM bn.library_cycle_matches WHERE cycle_id = $1",
            rows1[s_reb]["id"],
        )

    # Also verify open.topped_over_72h in BOTH BINANCE_STATS and bucket_stats
    # excludes gated open cycles topped > 72h ago (using DB wall-clock now()).
    db_now = await conn.fetchval("SELECT now()")
    old_start = db_now - timedelta(days=10)
    old_top = db_now - timedelta(days=5)
    for sym, prior_hi, brk in (
        (s_old_reb, 0.058, None),
        (s_old_ok, 0.058, old_top),
    ):
        await conn.execute(
            """
            INSERT INTO bn.library_cycles (
                symbol, direction, kind, status,
                start_at, start_price, trigger_at,
                extreme_at, extreme_price, evaluated_at,
                move_pct, prior_high_close, breakout_at, sources
            ) VALUES (
                $1, 'up', 'fast', 'open',
                $2, 0.040, $3,
                $3, 0.060, $3,
                0.50, $4, $5, ARRAY['detector']
            )
            """,
            sym,
            old_start,
            old_top,
            prior_hi,
            brk,
        )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        stats_old = (await client.get("/library/cycles/stats")).json()
        assert stats_old["open"]["topped_over_72h"] == 1
    bstats = await cycle_matches.bucket_stats(conn, 50.0, venue="binance")
    assert bstats["open_topped_over_72h"] == 1
    await conn.execute(
        "DELETE FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
        [s_old_reb, s_old_ok],
    )

    # Consumer 4: cycle_watch._scan_squeeze closes stale squeeze & clears stale
    # cycle_type_events on gated s_reb; _scan_hourly skips s_reb.
    await conn.execute(
        "INSERT INTO bn.cycle_watch_squeeze "
        "(cycle_id, symbol, kind, on_at, funding_bps_on, funding_bps_last, updated_at) "
        "VALUES ($1, $2, 'pump', $3, -5.0, -5.0, $3)",
        rows1[s_reb]["id"],
        s_reb,
        t0 + 4 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.cycle_type_events "
        "(symbol, cycle_id, kind, type, first_at, price_at, "
        "ref_high, ref_high_at, entry_bar_time) "
        "VALUES ($1, $2, 'rise', 's2_rocket', $3, 0.0519, 0.0519, $3, $3)",
        s_reb,
        rows1[s_reb]["id"],
        t0 + 4 * HOUR,
    )
    await cycle_watch._scan_squeeze(conn, now1, t0 + 4 * HOUR, venue="binance")
    assert (
        await conn.fetchval(
            "SELECT off_at FROM bn.cycle_watch_squeeze WHERE cycle_id = $1",
            rows1[s_reb]["id"],
        )
        is not None
    )
    assert (
        await conn.fetchval(
            "SELECT clear_reason FROM bn.cycle_type_events WHERE cycle_id = $1",
            rows1[s_reb]["id"],
        )
        == "cycle_end"
    )
    await cycle_watch._scan_hourly(conn, now1, t0 + 4 * HOUR, venue="binance")
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.cycle_watch_rocket WHERE cycle_id = $1",
            rows1[s_reb]["id"],
        )
        == 0
    )

    # Consumer 5: reference_high excludes s_reb from open_cycle_highs and falls back
    # to low30 in read_reference_highs on Binance.
    open_highs = await reference_high.read_open_cycle_highs(
        conn, now1, [s_reb, s_new, s_pump], timeout=None, venue="binance"
    )
    assert set(open_highs) == {s_new, s_pump}
    ref_highs = await reference_high.read_reference_highs(
        conn, now1, [s_reb, s_pump], timeout=None, venue="binance"
    )
    assert ref_highs[s_pump].source == "cycle"
    assert ref_highs[s_reb].source == "low30"

    # Consumer 6: case_anchors.run_case_anchors_hourly skips s_reb while gated out,
    # emits chk0 for s_pump and s_new.
    await case_anchors.run_case_anchors_hourly(conn, now1, venue="binance")
    anchor_syms = {
        r["symbol"]
        for r in await conn.fetch(
            "SELECT symbol FROM bn.case_anchors WHERE symbol = ANY($1::text[])",
            [s_reb, s_new, s_pump],
        )
    }
    assert s_reb not in anchor_syms
    assert {s_new, s_pump}.issubset(anchor_syms)

    # Phase 2: s_reb breaks out above prior_high_close (0.058) at t0 + 10h ->
    # becomes visible across all open-cycle consumers immediately!
    breakout_bars = [
        *(_bar(t0, h, 0.051) for h in range(5, 10)),
        _bar(t0, 10, 0.062),
    ]
    await _write_hourly(conn, s_reb, breakout_bars)
    await _write_hourly(conn, s_new, [_bar(t0, h, 0.051) for h in range(5, 11)])
    await _write_hourly(conn, s_pump, [_bar(t0, h, 0.064) for h in range(5, 11)])
    await _write_minute(conn, s_reb, t0 + 10 * HOUR + 30 * MINUTE, 0.062)

    now2 = t0 + 11 * HOUR + 20 * MINUTE
    await cycles.run(conn, now2, venue="binance")

    reb_after = await conn.fetchrow(
        "SELECT id, status, prior_high_close, breakout_at "
        "FROM bn.library_cycles WHERE symbol = $1",
        s_reb,
    )
    assert reb_after["status"] == "open"
    assert reb_after["prior_high_close"] == pytest.approx(0.058)
    assert reb_after["breakout_at"] == t0 + 10 * HOUR

    oc2 = await open_cycles.read_open_cycles(conn, now=now2, venue="binance")
    assert {item["symbol"] for item in oc2["cycles"]} == {s_reb, s_new, s_pump}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        stats2 = (await client.get("/library/cycles/stats")).json()
        assert stats2["open"]["total"] == 3
        assert (
            await client.get(f"/library/cycles/{reb_after['id']}/match")
        ).status_code == 200

    open_highs2 = await reference_high.read_open_cycle_highs(
        conn, now2, [s_reb, s_pump], timeout=None, venue="binance"
    )
    assert s_reb in open_highs2
    assert open_highs2[s_reb].source == "cycle"


async def test_backfill_rebound_gate_and_replace_populate_binance_cycles(bn_gate_db):
    """--replace and --backfill-rebound-gate populate prior_high_close & breakout_at."""
    conn, symbols = bn_gate_db
    s_reb = f"BFREB-{uuid4().hex[:6]}-USDT-SWAP"
    s_pump = f"BFPMP-{uuid4().hex[:6]}-USDT-SWAP"
    s_new = f"BFNEW-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_reb, s_pump, s_new])

    t0 = LIVE_HOURLY_START + 200 * HOUR
    prior_168 = [
        _bar(t0, h, 0.058 if h == -140 else (0.044 if h == -1 else 0.050))
        for h in range(-168, 0)
    ]
    rise = [
        _bar(t0, 0, 0.040),
        _bar(t0, 1, 0.041),
        _bar(t0, 2, 0.043),
        _bar(t0, 3, 0.045),
    ]
    await _write_hourly(conn, s_reb, [*prior_168, *rise, _bar(t0, 4, 0.0519)])
    await _write_hourly(conn, s_pump, [*prior_168, *rise, _bar(t0, 4, 0.066)])
    await _write_hourly(
        conn,
        s_new,
        [
            *(_bar(t0, h, 0.080) for h in range(-48, -1)),
            _bar(t0, -1, 0.044),
            *rise,
            _bar(t0, 4, 0.0519),
        ],
    )

    now = t0 + 5 * HOUR + 5 * MINUTE
    # 1) Full Binance --replace populates rebound gate columns on rebuilt open cycles.
    bf = await cycles_backfill.backfill(
        conn,
        now,
        apply=True,
        venue="binance",
        replace=True,
        start=t0 - 168 * HOUR,
    )
    assert bf["total"] == 3
    by_sym = {
        r["symbol"]: dict(r)
        for r in await conn.fetch(
            "SELECT symbol, status, prior_high_close, breakout_at "
            "FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
            [s_reb, s_pump, s_new],
        )
    }
    assert by_sym[s_reb]["prior_high_close"] == pytest.approx(0.058)
    assert by_sym[s_reb]["breakout_at"] is None
    assert by_sym[s_pump]["prior_high_close"] == pytest.approx(0.058)
    assert by_sym[s_pump]["breakout_at"] == t0 + 4 * HOUR
    assert by_sym[s_new]["prior_high_close"] is None
    assert by_sym[s_new]["breakout_at"] is None

    # 2) Simulate pre-migration NULL rows, then run one-off backfill dry-run + apply.
    await conn.execute(
        "UPDATE bn.library_cycles SET prior_high_close = NULL, breakout_at = NULL"
    )
    dry = await cycles_backfill.backfill_rebound_gate(
        conn, apply=False, venue="binance"
    )
    assert dry["mode"] == "dry-run"
    assert dry["total"] == 3
    assert dry["updated"] == 2  # s_reb + s_pump (s_new stays NULL/NULL)
    assert dry["open_total"] == 3
    assert dry["open_gated_out"] == 1
    assert dry["open_passed"] == 1
    assert dry["open_new_listing_exempt"] == 1
    assert (
        await conn.fetchval(
            "SELECT prior_high_close FROM bn.library_cycles WHERE symbol = $1", s_reb
        )
        is None
    )

    applied = await cycles_backfill.backfill_rebound_gate(
        conn, apply=True, venue="binance"
    )
    assert applied["mode"] == "apply"
    assert applied["updated"] == 2

    # Idempotent second run updates 0 rows.
    second = await cycles_backfill.backfill_rebound_gate(
        conn, apply=True, venue="binance"
    )
    assert second["updated"] == 0

    after = {
        r["symbol"]: dict(r)
        for r in await conn.fetch(
            "SELECT symbol, prior_high_close, breakout_at "
            "FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
            [s_reb, s_pump, s_new],
        )
    }
    assert after[s_reb]["prior_high_close"] == pytest.approx(0.058)
    assert after[s_reb]["breakout_at"] is None
    assert after[s_pump]["prior_high_close"] == pytest.approx(0.058)
    assert after[s_pump]["breakout_at"] == t0 + 4 * HOUR
    assert after[s_new]["prior_high_close"] is None
    assert after[s_new]["breakout_at"] is None

    # 3) CLI argument parsing for --backfill-rebound-gate
    parsed = cycles_backfill.arguments(
        ["--venue", "binance", "--backfill-rebound-gate"]
    )
    assert parsed.backfill_rebound_gate is True
    assert parsed.apply is False
    assert parsed.replace is False
    with pytest.raises(SystemExit):
        cycles_backfill.arguments(["--venue", "okx", "--backfill-rebound-gate"])

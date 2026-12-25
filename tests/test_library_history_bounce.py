"""Tests for Binance history cycles (Part A) and read-only bounce study (Part B)."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from backend.binance.features import LIVE_HOURLY_START, is_pre_live_cycle
from backend.features.hourly import HOUR
from backend.library import cycles as cycles_mod
from backend.library import cycles_backfill
from backend.library.cycle_detector import (
    BRIEF_CRASH_MAX_HOURS,
    DAY,
    ROUND_TRIP_TAIL,
    Cycle,
    detect,
)
from backend.library.cycles import CASE_MIN_WINDOW, case_window, coverage
from backend.library.cycles_backfill import BINANCE_DEFAULT_START, backfill
from backend.library.open_cycles import read_open_cycles
from scripts import backfill_case_anchors, backfill_fall_labels, backfill_st_labels
from scripts.study_bounce_cycles import (
    CANDIDATE_RULES,
    StudyCycle,
    build_init_hourly_series,
    evaluate_rule,
    format_markdown_report,
    load_from_db,
    run_init_case,
)

UTC = timezone.utc


def _bar(start: datetime, offset_hours: int, close: float, *, high=None, low=None):
    return {
        "hour": start + offset_hours * HOUR,
        "close": close,
        "high": close if high is None else high,
        "low": close if low is None else low,
    }


def _pump_bars(start: datetime, base: float = 100.0, *, tail_hours: int = 0):
    bars = [
        *(_bar(start, i, base) for i in range(25)),
        _bar(start, 25, base * 1.3),
        _bar(start, 30, base * 1.5),
        _bar(start, 31, base),
    ]
    if tail_hours > 0:
        bars.extend(_bar(start, 31 + h, base) for h in range(1, tail_hours + 1))
    return bars


# ---------------------------------------------------------------------------
# Part A — Pure unit tests (CLI args & pre-live helper)
# ---------------------------------------------------------------------------


def test_cycles_backfill_arguments_venue_and_replace(capsys):
    okx_args = cycles_backfill.arguments([])
    assert okx_args.venue == "okx"
    assert okx_args.replace is False
    assert okx_args.start_dt is None

    bn_args = cycles_backfill.arguments(["--venue", "binance"])
    assert bn_args.venue == "binance"
    assert bn_args.replace is True
    assert bn_args.start_dt == BINANCE_DEFAULT_START

    bn_no_replace = cycles_backfill.arguments(["--venue", "binance", "--no-replace"])
    assert bn_no_replace.replace is False

    bn_custom_start = cycles_backfill.arguments(
        ["--venue", "binance", "--start", "2026-11-10T00:00:00Z"]
    )
    assert bn_custom_start.start_dt == datetime(2026, 11, 10, 0, 0, tzinfo=UTC)

    bn_syms = cycles_backfill.arguments(
        [
            "--venue",
            "binance",
            "--symbols",
            "SKYAI-USDT-SWAP, AKE-USDT-SWAP,SKYAI-USDT-SWAP",
        ]
    )
    assert bn_syms.venue == "binance"
    assert bn_syms.replace is False
    assert bn_syms.symbol_list == ["SKYAI-USDT-SWAP", "AKE-USDT-SWAP"]

    with pytest.raises(SystemExit):
        cycles_backfill.arguments(["--venue", "okx", "--symbols", "A-USDT-SWAP"])
    with pytest.raises(SystemExit):
        cycles_backfill.arguments(
            ["--venue", "binance", "--replace", "--symbols", "A-USDT-SWAP"]
        )

    with pytest.raises(SystemExit):
        cycles_backfill.arguments(["--venue", "okx", "--replace"])

    with pytest.raises(SystemExit):
        cycles_backfill.arguments(["--help"])
    help_text = " ".join(capsys.readouterr().out.split())
    assert "M2_SCHEDULER_ENABLED=false" in help_text
    assert "Pause the api scheduler" in help_text


def test_is_pre_live_cycle_boundary():
    assert is_pre_live_cycle(LIVE_HOURLY_START - HOUR, venue="binance") is True
    assert is_pre_live_cycle(LIVE_HOURLY_START, venue="binance") is False
    assert is_pre_live_cycle(LIVE_HOURLY_START - HOUR, venue="okx") is False


def test_case_window_padding_rules():
    t0 = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    earliest_far = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)

    # 3-day cycle -> 2d before + 2d after (= 7d total)
    ws, we = case_window(t0, t0 + 3 * DAY, earliest=earliest_far)
    assert ws == t0 - 2 * DAY
    assert we == t0 + 5 * DAY
    assert we - ws == CASE_MIN_WINDOW

    # 10-day cycle -> no padding
    ws, we = case_window(t0, t0 + 10 * DAY, earliest=earliest_far)
    assert ws == t0
    assert we == t0 + 10 * DAY

    # Exact 7-day cycle -> no padding
    ws, we = case_window(t0, t0 + 7 * DAY, earliest=earliest_far)
    assert ws == t0
    assert we == t0 + 7 * DAY

    # Odd hours (25h duration -> 143h missing -> 71h before + 72h after)
    ws, we = case_window(t0, t0 + 25 * HOUR, earliest=earliest_far)
    assert ws == t0 - 71 * HOUR
    assert we == t0 + 25 * HOUR + 72 * HOUR
    assert we - ws == CASE_MIN_WINDOW

    # Zero duration -> 84h before + 84h after (= 7d total)
    ws, we = case_window(t0, t0, earliest=earliest_far)
    assert ws == t0 - 84 * HOUR
    assert we == t0 + 84 * HOUR
    assert we - ws == CASE_MIN_WINDOW

    # Pre-history shortfall shifted to pad_after:
    # earliest=11-05, start=11-06, end=11-07 (24h -> 72h before + 72h after)
    # raw start=11-03 (< 11-05, shortfall 48h) -> win_start=11-05, win_end=11-12
    pre_start = datetime(2026, 11, 6, 0, 0, tzinfo=UTC)
    pre_end = datetime(2026, 11, 7, 0, 0, tzinfo=UTC)
    ws, we = case_window(pre_start, pre_end, earliest=earliest_far)
    assert ws == earliest_far
    assert we == earliest_far + CASE_MIN_WINDOW

    # New listing starting at earliest -> full 7d padded after
    ws, we = case_window(earliest_far, earliest_far + 6 * HOUR, earliest=earliest_far)
    assert ws == earliest_far
    assert we == earliest_far + CASE_MIN_WINDOW


def test_coverage_binance_vs_okx_unchanged():
    t0 = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    earliest = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    short_complete = {
        "status": "complete",
        "start_at": t0,
        "extreme_at": t0 + 6 * HOUR,
        "end_at": t0 + 24 * HOUR,
    }
    through = t0 + 10 * DAY

    # OKX: unchanged [start_at - 1d, end_at, min(end_at, extreme_at + 48h)]
    okx_start, okx_end, okx_snap = coverage(
        short_complete, through, venue="okx", earliest=earliest
    )
    assert okx_start == t0 - DAY
    assert okx_end == t0 + 24 * HOUR
    assert okx_snap == t0 + 24 * HOUR

    # Binance complete: padded 72h before + 72h after, NOT capped at extreme_at + 48h
    bn_start, bn_end, bn_snap = coverage(
        short_complete, through, venue="binance", earliest=earliest
    )
    assert bn_start == t0 - 3 * DAY
    assert bn_end == t0 + 4 * DAY
    assert bn_snap == t0 + 4 * DAY  # > extreme_at + 48h (t0 + 54h)!

    # Binance while through < win_end: capped at through
    early_through = t0 + 48 * HOUR
    _, partial_end, partial_snap = coverage(
        short_complete, early_through, venue="binance", earliest=earliest
    )
    assert partial_end == early_through
    assert partial_snap == early_through

    # Binance open cycle: keeps start_at - 1d and 48h snapshot tail
    open_cycle = {
        "status": "open",
        "start_at": t0,
        "extreme_at": t0 + 6 * HOUR,
        "end_at": None,
    }
    o_start, o_end, o_snap = coverage(
        open_cycle, through, venue="binance", earliest=earliest
    )
    assert o_start == t0 - DAY
    assert o_end == through
    assert o_snap == t0 + 54 * HOUR

    # Long (10d) Binance complete cycle: keeps start_at - 1d prefix, no extra tail
    long_complete = {
        "status": "complete",
        "start_at": t0,
        "extreme_at": t0 + 2 * DAY,
        "end_at": t0 + 10 * DAY,
    }
    l_start, l_end, l_snap = coverage(
        long_complete, t0 + 15 * DAY, venue="binance", earliest=earliest
    )
    assert l_start == t0 - DAY
    assert l_end == t0 + 10 * DAY
    assert l_snap == t0 + 10 * DAY


# ---------------------------------------------------------------------------
# Part B — Pure unit tests (bounce study rules, INIT trace, read-only SQL)
# ---------------------------------------------------------------------------


def test_study_bounce_init_canonical_case():
    summary = run_init_case()
    detected = summary["detected_cycles"]
    assert len(detected) == 2

    first, bounce = detected
    assert first["status"] == "complete"
    assert first["end_reason"] == "round_trip"
    assert first["start_price"] == pytest.approx(0.177, abs=1e-6)
    assert first["extreme_price"] == pytest.approx(0.364, abs=1e-6)
    assert first["end_at"] == "2026-12-21T17:00:00+00:00"

    assert bounce["status"] == "complete"
    assert bounce["end_reason"] == "round_trip"
    assert bounce["start_price"] == pytest.approx(0.16011, abs=1e-5)
    assert bounce["extreme_price"] == pytest.approx(0.24958, abs=1e-5)
    assert bounce["end_at"] == "2026-12-22T04:00:00+00:00"

    assert len(summary["rule_verdicts"]) == len(CANDIDATE_RULES)
    for verdict in summary["rule_verdicts"]:
        assert verdict["kept_cycles"] == 1
        assert verdict["removed"] == 1
        assert verdict["bounce_removed"] is True
        assert verdict["kept_falling_72h"] == 1
        assert verdict["broke_prev_top_72h"] == 0

    report = format_markdown_report(
        venue="binance", start=None, end=None, results=[], init_summary=summary
    )
    assert "INIT Canonical Case" in report
    assert "R3_below_start_7d" in report


def test_study_bounce_rule_differences():
    """Verify each candidate rule family behaves distinctly on edge cases."""
    t0 = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    rules = {rule.name: rule for rule in CANDIDATE_RULES}

    # Coin A: settled higher-low continuation rally starting 30h after prev.end_at
    # above prev.start_price and breaking prev.extreme_price within 24h.
    a_prev = StudyCycle(
        id=1,
        symbol="COIN-A",
        status="complete",
        start_at=t0,
        start_price=1.0,
        trigger_at=t0 + 4 * HOUR,
        extreme_at=t0 + 12 * HOUR,
        extreme_price=2.0,
        low_at=t0 + 24 * HOUR,
        low_price=1.4,
        end_at=t0 + 24 * HOUR,
        end_reason="settled",
    )
    a_next = StudyCycle(
        id=2,
        symbol="COIN-A",
        status="complete",
        start_at=t0 + 48 * HOUR,
        start_price=1.45,
        trigger_at=t0 + 54 * HOUR,  # 30h after prev.end_at
        extreme_at=t0 + 70 * HOUR,
        extreme_price=2.6,  # breaks prev top 2.0
        low_at=t0 + 90 * HOUR,
        low_price=1.8,
        end_at=t0 + 90 * HOUR,
        end_reason="settled",
    )
    a_bars = [
        {
            "hour": t0 + h * HOUR,
            "high": 2.6 if h == 70 else 1.8,
            "low": 1.45 if h <= 54 else 1.6,
            "close": 2.5 if h == 70 else 1.7,
        }
        for h in range(24, 140)
    ]

    # Coin B: round_trip followed by 5-day cascading dump making fresh lows every day,
    # then dead-cat bounce 4h after a fresh low below prev.start_price -> dumps further.
    b_prev = StudyCycle(
        id=3,
        symbol="COIN-B",
        status="complete",
        start_at=t0,
        start_price=1.0,
        trigger_at=t0 + 2 * HOUR,
        extreme_at=t0 + 10 * HOUR,
        extreme_price=1.8,
        low_at=t0 + 20 * HOUR,
        low_price=0.95,
        end_at=t0 + 20 * HOUR,
        end_reason="round_trip",
    )
    b_bounce = StudyCycle(
        id=4,
        symbol="COIN-B",
        status="complete",
        start_at=t0 + 136 * HOUR,
        start_price=0.60,
        trigger_at=t0 + 140 * HOUR,  # 120h (5d) after prev.end_at, 4h after fresh low
        extreme_at=t0 + 142 * HOUR,
        extreme_price=0.78,
        low_at=t0 + 150 * HOUR,
        low_price=0.45,
        end_at=t0 + 150 * HOUR,
        end_reason="round_trip",
    )
    b_bars = []
    for h in range(20, 220):
        if h <= 136:
            px = max(0.60, 0.95 - (h - 20) * 0.003)
        elif h <= 142:
            px = 0.78
        else:
            px = 0.45
        b_bars.append({"hour": t0 + h * HOUR, "high": px, "low": px, "close": px})

    # Coin C: round_trip that bounces 6h after a fresh low ABOVE prev.start_price,
    # then collapses below bounce start.
    c_prev = StudyCycle(
        id=5,
        symbol="COIN-C",
        status="complete",
        start_at=t0,
        start_price=1.0,
        trigger_at=t0 + 2 * HOUR,
        extreme_at=t0 + 10 * HOUR,
        extreme_price=2.0,
        low_at=t0 + 20 * HOUR,
        low_price=1.0,
        end_at=t0 + 20 * HOUR,
        end_reason="round_trip",
    )
    c_bounce = StudyCycle(
        id=6,
        symbol="COIN-C",
        status="complete",
        start_at=t0 + 22 * HOUR,
        start_price=1.02,  # slightly ABOVE prev.start_price
        trigger_at=t0 + 26 * HOUR,  # 6h after prev.end_at
        extreme_at=t0 + 28 * HOUR,
        extreme_price=1.30,
        low_at=t0 + 36 * HOUR,
        low_price=0.80,
        end_at=t0 + 36 * HOUR,
        end_reason="round_trip",
    )
    c_bars = [
        {
            "hour": t0 + h * HOUR,
            "high": 1.30 if h == 28 else 1.05,
            "low": 1.00 if h == 20 else (0.80 if h >= 36 else 1.02),
            "close": 1.30 if h == 28 else (0.80 if h >= 36 else 1.02),
        }
        for h in range(20, 110)
    ]

    cycles_by_symbol = {
        "COIN-A": [a_prev, a_next],
        "COIN-B": [b_prev, b_bounce],
        "COIN-C": [c_prev, c_bounce],
    }
    bars_by_symbol = {"COIN-A": a_bars, "COIN-B": b_bars, "COIN-C": c_bars}
    data_end = t0 + 220 * HOUR

    # R1_cooldown_48h removes Coin A (false positive) and Coin C, misses Coin B (5d)
    r1_48 = evaluate_rule(
        rules["R1_cooldown_48h"], cycles_by_symbol, bars_by_symbol, data_end=data_end
    )
    assert {e["symbol"] for e in r1_48["examples"]} == {"COIN-A", "COIN-C"}
    assert r1_48["broke_prev_top_72h"] == 1
    assert r1_48["kept_falling_72h"] == 1

    # R2_base_24h keeps Coin A, removes Coin B (4h after low) & Coin C (6h after low)
    r2_24 = evaluate_rule(
        rules["R2_base_24h"], cycles_by_symbol, bars_by_symbol, data_end=data_end
    )
    assert {e["symbol"] for e in r2_24["examples"]} == {"COIN-B", "COIN-C"}
    assert r2_24["broke_prev_top_72h"] == 0
    assert r2_24["kept_falling_72h"] == 2

    # R3_below_start_7d keeps Coin A & Coin C, removes Coin B (< prev start within 7d)
    r3_7d = evaluate_rule(
        rules["R3_below_start_7d"], cycles_by_symbol, bars_by_symbol, data_end=data_end
    )
    assert {e["symbol"] for e in r3_7d["examples"]} == {"COIN-B"}
    assert r3_7d["broke_prev_top_72h"] == 0
    assert r3_7d["kept_falling_72h"] == 1

    # R4_rt_base24h_or_below7d keeps Coin A, catches both Coin B and Coin C
    r4 = evaluate_rule(
        rules["R4_rt_base24h_or_below7d"],
        cycles_by_symbol,
        bars_by_symbol,
        data_end=data_end,
    )
    assert {e["symbol"] for e in r4["examples"]} == {"COIN-B", "COIN-C"}
    assert r4["broke_prev_top_72h"] == 0
    assert r4["kept_falling_72h"] == 2


async def test_study_bounce_readonly_transaction_and_timeout():
    calls = []
    start = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    end = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)

    @asynccontextmanager
    async def transaction(*, readonly=False):
        calls.append(("tx", readonly))
        yield

    async def execute(sql, *args):
        calls.append(("exec", sql))

    async def fetch(sql, *args):
        calls.append(("fetch", sql, args))
        return []

    async def fetchval(sql, *args):
        calls.append(("fetchval", sql, args))
        return end

    fake_db = SimpleNamespace(
        transaction=transaction, execute=execute, fetch=fetch, fetchval=fetchval
    )
    cycles_map, bars_map, latest = await load_from_db(
        fake_db, start=start, end=end, statement_timeout="15s"
    )
    assert cycles_map == {}
    assert bars_map == {}
    assert latest == end
    assert calls[0] == ("tx", True)
    assert calls[1] == ("exec", "SET LOCAL statement_timeout = '15s'")
    assert calls[2][0] == "fetch"
    assert calls[2][2] == (start, end)


# ---------------------------------------------------------------------------
# Part A & B — Disposable TimescaleDB integration tests (public + bn isolation)
# ---------------------------------------------------------------------------


async def _write_hourly(conn, schema: str, symbol: str, bars: list[dict]):
    await conn.executemany(
        f"INSERT INTO {schema}.feature_hourly "
        "(symbol, hour, open, high, low, close, volume_usd, oi_usd, "
        "long_liq_usd, short_liq_usd, minutes, final_minutes, trade_minutes, "
        "oi_minutes, funding_minutes, basis_minutes, obi_minutes) "
        "VALUES ($1, $2, $3, $4, $5, $6, 1000000, 5000000, "
        "0, 0, 60, 60, 0, 60, 0, 0, 0) "
        "ON CONFLICT (symbol, hour) DO UPDATE SET open=EXCLUDED.open, "
        "high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close",
        [
            (
                symbol,
                row["hour"],
                row["close"],
                row["high"],
                row["low"],
                row["close"],
            )
            for row in bars
        ],
    )


@pytest.fixture
async def bn_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    okx_symbol = f"OKXCANARY-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols: list[str] = []
    try:
        # Ensure clean bn cycle tables before test
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        yield conn, okx_symbol, bn_symbols
    finally:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        if bn_symbols:
            await conn.execute(
                "DELETE FROM bn.feature_hourly WHERE symbol = ANY($1::text[])",
                bn_symbols,
            )
        await conn.execute("SET search_path TO public")
        await conn.execute(
            "DELETE FROM public.case_anchors WHERE symbol = $1", okx_symbol
        )
        await conn.execute(
            "DELETE FROM public.library_cycles WHERE symbol = $1", okx_symbol
        )
        await conn.execute(
            "DELETE FROM public.feature_hourly WHERE symbol = $1", okx_symbol
        )
        await conn.close()


async def test_binance_live_run_keeps_pre_live_cycles_without_labels(bn_db):
    import httpx
    from fastapi import FastAPI

    from backend.api.dependencies import get_db
    from backend.api.routes.library_cycles import router

    conn, _, bn_symbols = bn_db
    pre_sym = f"PRELIVE-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.append(pre_sym)

    # Pre-live cycle triggered on 2026-12-19 (before LIVE_HOURLY_START 12-21 09:00 UTC)
    pre_start = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    await _write_hourly(conn, "bn", pre_sym, _pump_bars(pre_start, tail_hours=48))

    await conn.execute("SET search_path TO bn, public")
    # Tick 1 at +32h opens the cycle (still in 48h dump tail); tick 2 at +80h closes it
    await cycles_mod.run(
        conn, pre_start + 32 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    mid_row = await conn.fetchrow(
        "SELECT status FROM bn.library_cycles WHERE symbol = $1", pre_sym
    )
    assert mid_row is not None and mid_row["status"] == "open"

    run_now = pre_start + 80 * HOUR + 16 * timedelta(minutes=1)
    await cycles_mod.run(conn, run_now, venue="binance")

    rows = await conn.fetch(
        "SELECT * FROM bn.library_cycles WHERE symbol = $1", pre_sym
    )
    assert len(rows) == 1
    row = rows[0]
    assert row["status"] == "complete"
    assert row["trigger_at"] < LIVE_HOURLY_START
    assert row["start_at"] < LIVE_HOURLY_START
    # Pre-live gating: S/T/F labels stay NULL and no AI analysis job is queued
    assert row["fall_type"] is None
    assert row["rise_type"] is None
    assert row["top_type"] is None
    assert row["st_type_basis"] is None
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            row["id"],
        )
        == 0
    )

    # While copied_through < win_end (earliest=pre_start -> win_end=pre_start+7d),
    # it stays in open tab (with padding_until) and out of completed list/detail.
    win_start, win_end = case_window(row["start_at"], row["end_at"], earliest=pre_start)
    assert win_start == pre_start
    assert win_end == pre_start + CASE_MIN_WINDOW
    assert row["copied_through"] < win_end

    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance")
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: conn

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/library/cycles", params={"symbol": pre_sym})).json()[
            "cycles"
        ] == []
        assert (await client.get(f"/library/cycles/{row['id']}")).status_code == 404

    open_before = await read_open_cycles(conn, run_now, venue="binance")
    matching_open = [c for c in open_before["cycles"] if c["symbol"] == pre_sym]
    assert len(matching_open) == 1
    assert matching_open[0]["padding_until"] == win_end.isoformat()

    # Once a later hourly tick advances copied_through >= win_end, it stays hidden
    # from 已完成 until AI cycle_review approves it (keep/adjust), then appears with
    # window_start/window_end, type_insufficient=True, and still 0 AI analyses.
    await cycles_mod.run(conn, win_end + 16 * timedelta(minutes=1), venue="binance")
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            row["id"],
        )
        == 0
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/library/cycles", params={"symbol": pre_sym})).json()[
            "cycles"
        ] == []
        assert (await client.get(f"/library/cycles/{row['id']}")).status_code == 404

        await conn.execute(
            "INSERT INTO bn.library_cycle_reviews "
            "(cycle_id, symbol, trigger_at, verdict, error, model, "
            "prompt_version, applied) VALUES "
            "($1, $2, $3, 'keep', 'none', 'claude-opus-5-5', 'cycle-review-v4', TRUE)",
            row["id"],
            pre_sym,
            row["trigger_at"],
        )

        listed = await client.get("/library/cycles", params={"symbol": pre_sym})
        assert listed.status_code == 200
        items = listed.json()["cycles"]
        assert len(items) == 1
        assert items[0]["type_insufficient"] is True
        assert items[0]["type"] is None
        assert items[0]["rise_type"] is None
        assert items[0]["top_type"] is None
        assert items[0]["fall_type"] is None

        detail = await client.get(f"/library/cycles/{row['id']}")
        assert detail.status_code == 200
        body = detail.json()
        assert body["type_insufficient"] is True
        assert body["type"] is None
        assert body["fall_type"] is None
        assert body["window_start"] == win_start.isoformat()
        assert body["window_end"] == win_end.isoformat()


async def test_binance_backfill_dry_run_and_replace_isolates_public_schema(bn_db):
    conn, okx_symbol, bn_symbols = bn_db
    pre_sym = f"BNPRE-{uuid4().hex[:6]}-USDT-SWAP"
    live_sym = f"BNLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    stale_sym = f"INITSTALE-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.extend([pre_sym, live_sym])

    # 1. Seed OKX canary row in public.library_cycles + public.case_anchors
    await conn.execute("SET search_path TO public")
    okx_start = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    okx_id = await conn.fetchval(
        """
        INSERT INTO public.library_cycles
            (symbol, direction, kind, status, start_at, start_price,
             trigger_at, extreme_at, extreme_price, low_at, low_price,
             end_at, end_reason, evaluated_at, move_pct, fall_pct,
             hours_up, hours_down, sources)
        VALUES
            ($1, 'up', 'fast', 'complete', $2, 1.0,
             $3, $4, 1.5, $5, 1.0,
             $5, 'round_trip', $5, 0.5, 33.3,
             5, 2, ARRAY['detector'])
        RETURNING id
        """,
        okx_symbol,
        okx_start,
        okx_start + HOUR,
        okx_start + 5 * HOUR,
        okx_start + 7 * HOUR,
    )
    await conn.execute(
        """
        INSERT INTO public.case_anchors
            (side, symbol, cycle_id, anchor_kind, anchor_hour, entry_price)
        VALUES ('long', $2, $1, 'chk0', $3, 1.5)
        """,
        okx_id,
        okx_symbol,
        okx_start + 5 * HOUR,
    )

    # 2. Guard: replace=True is rejected on okx, and binance fails on public search_path
    with pytest.raises(ValueError, match="binance"):
        await backfill(
            conn, datetime(2026, 12, 23, 0, 0, tzinfo=UTC), venue="okx", replace=True
        )
    with pytest.raises(RuntimeError, match="search_path"):
        await backfill(
            conn,
            datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
            venue="binance",
            replace=True,
            start=BINANCE_DEFAULT_START,
        )

    # 3. Seed stale wrong INIT-like cycle + anchor in bn.*
    await conn.execute("SET search_path TO bn, public")
    stale_start = datetime(2026, 12, 21, 17, 0, tzinfo=UTC)
    stale_id = await conn.fetchval(
        """
        INSERT INTO bn.library_cycles
            (symbol, direction, kind, status, start_at, start_price,
             trigger_at, extreme_at, extreme_price, low_at, low_price,
             end_at, end_reason, evaluated_at, move_pct, fall_pct,
             hours_up, hours_down, sources)
        VALUES
            ($1, 'up', 'fast', 'complete', $2, 0.16011,
             $3, $4, 0.24958, $5, 0.15,
             $5, 'round_trip', $5, 0.5588, 39.9,
             4, 7, ARRAY['detector'])
        RETURNING id
        """,
        stale_sym,
        stale_start,
        stale_start + 2 * HOUR,
        stale_start + 4 * HOUR,
        stale_start + 11 * HOUR,
    )
    await conn.execute(
        """
        INSERT INTO bn.case_anchors
            (side, symbol, cycle_id, anchor_kind, anchor_hour, entry_price)
        VALUES ('long', $2, $1, 'chk0', $3, 0.24958)
        """,
        stale_id,
        stale_sym,
        stale_start + 4 * HOUR,
    )

    # 4. Write Binance hourly history: one pre-live (11-12) and one live (12-21 10:00+)
    pre_start = datetime(2026, 11, 12, 0, 0, tzinfo=UTC)
    live_start = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
    await _write_hourly(conn, "bn", pre_sym, _pump_bars(pre_start, tail_hours=48))
    await _write_hourly(conn, "bn", live_sym, _pump_bars(live_start, tail_hours=48))

    # At +40h live_sym is still inside its 7-day padding window -> 0 analysis jobs yet
    early_dry = await backfill(
        conn,
        live_start + 40 * HOUR,
        apply=False,
        venue="binance",
        replace=True,
        start=BINANCE_DEFAULT_START,
    )
    assert early_dry["analysis_estimate"]["maximum_new_jobs"] == 0

    # At +8d both cycles have passed their 7-day window -> live_sym gets 1 analysis job
    now = live_start + 8 * DAY

    # 5. Dry-run prints plan and modifies nothing
    dry = await backfill(
        conn,
        now,
        apply=False,
        venue="binance",
        replace=True,
        start=BINANCE_DEFAULT_START,
    )
    assert dry["mode"] == "dry-run"
    assert dry["venue"] == "binance"
    assert dry["replace"] is True
    assert dry["existing_cycles"] == 1
    assert dry["total"] == 2
    assert dry["pre_live_count"] == 1
    assert dry["live_count"] == 1
    # Binance narrative analyses wait until AI cycle_review approves the cycle
    assert dry["analysis_estimate"]["maximum_new_jobs"] == 0
    assert {item["symbol"] for item in dry["preview"]} == {pre_sym, live_sym}
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycles WHERE symbol = $1", stale_sym
        )
        == 1
    )

    # 6. Apply replaces bn.* cleanly and NEVER touches public.*
    applied = await backfill(
        conn,
        now,
        apply=True,
        venue="binance",
        replace=True,
        start=BINANCE_DEFAULT_START,
    )
    assert applied["mode"] == "apply"
    assert applied["replaced_deleted"]["library_cycles"] == 1
    assert applied["replaced_deleted"]["case_anchors"] == 1
    assert applied["total"] == 2

    bn_rows = await conn.fetch(
        "SELECT id, symbol, start_at, fall_type, rise_type, top_type, st_type_basis "
        "FROM bn.library_cycles ORDER BY start_at"
    )
    assert [r["symbol"] for r in bn_rows] == [pre_sym, live_sym]
    assert bn_rows[0]["start_at"] < LIVE_HOURLY_START
    assert bn_rows[0]["fall_type"] is None
    assert bn_rows[0]["rise_type"] is None
    assert bn_rows[0]["top_type"] is None
    assert bn_rows[0]["st_type_basis"] is None

    # Neither pre-live nor unreviewed live Binance cycle has a pending AI analysis yet
    analysis_cycle_ids = [
        r["cycle_id"]
        for r in await conn.fetch(
            "SELECT cycle_id FROM bn.library_cycle_analyses ORDER BY cycle_id"
        )
    ]
    assert analysis_cycle_ids == []

    # Stale INIT bounce and anchor are gone from bn.*
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycles WHERE symbol = $1", stale_sym
        )
        == 0
    )
    assert await conn.fetchval("SELECT count(*) FROM bn.case_anchors") == 0

    # public.* OKX canary rows are 100% untouched!
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM public.library_cycles WHERE id = $1 AND symbol = $2",
            okx_id,
            okx_symbol,
        )
        == 1
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM public.case_anchors WHERE cycle_id = $1", okx_id
        )
        == 1
    )


async def test_binance_label_and_anchor_backfills_skip_pre_live(bn_db):
    conn, _, bn_symbols = bn_db
    pre_sym = f"LBLPRE-{uuid4().hex[:6]}-USDT-SWAP"
    live_sym = f"LBLLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.extend([pre_sym, live_sym])

    pre_start = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    live_start = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
    await _write_hourly(conn, "bn", pre_sym, _pump_bars(pre_start, tail_hours=48))
    await _write_hourly(conn, "bn", live_sym, _pump_bars(live_start, tail_hours=48))

    await conn.execute("SET search_path TO bn, public")
    await backfill(
        conn,
        live_start + 4 * DAY,
        apply=True,
        venue="binance",
        replace=True,
        start=BINANCE_DEFAULT_START,
    )
    # Reset labels so backfill scripts actually visit both rows
    await conn.execute(
        "UPDATE bn.library_cycles SET fall_type=NULL, fall_type_basis=NULL, "
        "fall_metrics=NULL, rise_type=NULL, top_type=NULL, st_type_basis=NULL"
    )

    fall_res = await backfill_fall_labels.backfill_fall_labels(
        conn, apply=True, recompute=True, sleep_seconds=0, venue="binance"
    )
    assert fall_res["skipped_pre_live"] == 1
    assert fall_res["classified"] == 1
    assert fall_res["updated"] == 1

    st_res = await backfill_st_labels.backfill_st_labels(
        conn, apply=True, recompute=True, sleep_seconds=0, venue="binance"
    )
    assert st_res["skipped_pre_live"] == 1
    assert st_res["classified"] == 1
    assert st_res["updated"] == 1

    anchor_res = await backfill_case_anchors.backfill_case_anchors(
        conn,
        start=BINANCE_DEFAULT_START,
        now=live_start + 4 * DAY,
        apply=True,
        skip_signals=True,
        sleep_seconds=0,
        venue="binance",
    )
    assert anchor_res["skipped_pre_live"] == 1
    assert anchor_res["cycles_scanned"] == 2

    pre_row = await conn.fetchrow(
        "SELECT fall_type, rise_type, top_type, st_type_basis "
        "FROM bn.library_cycles WHERE symbol = $1",
        pre_sym,
    )
    assert pre_row["fall_type"] is None
    assert pre_row["rise_type"] is None
    assert pre_row["top_type"] is None
    assert pre_row["st_type_basis"] is None


async def test_study_bounce_load_from_db_integration(bn_db):
    conn, _, bn_symbols = bn_db
    init_bars = build_init_hourly_series()
    bn_symbols.append("INIT-USDT-SWAP")
    await _write_hourly(conn, "bn", "INIT-USDT-SWAP", init_bars)

    await conn.execute("SET search_path TO bn, public")
    await backfill(
        conn,
        init_bars[-1]["hour"] + HOUR,
        apply=True,
        venue="binance",
        replace=True,
        start=datetime(2026, 12, 17, 0, 0, tzinfo=UTC),
    )

    cycles_map, bars_map, latest = await load_from_db(
        conn,
        start=datetime(2026, 12, 17, 0, 0, tzinfo=UTC),
        end=datetime(2026, 12, 26, 0, 0, tzinfo=UTC),
        statement_timeout="15s",
    )
    # Under the Binance 48h dump-tail rule, INIT collapses to ONE complete cycle
    # (absorbing the 0.160 -> 0.250 bounce) ending at low 0.108 on 12-22 06:00 UTC.
    assert "INIT-USDT-SWAP" in cycles_map
    assert len(cycles_map["INIT-USDT-SWAP"]) == 1
    init_cycle = cycles_map["INIT-USDT-SWAP"][0]
    assert init_cycle.status == "complete"
    assert init_cycle.end_reason == "round_trip"
    assert init_cycle.end_at == datetime(2026, 12, 22, 6, 0, tzinfo=UTC)
    assert init_cycle.low_price == pytest.approx(0.108, abs=1e-6)
    assert len(bars_map["INIT-USDT-SWAP"]) > 100
    res = evaluate_rule(CANDIDATE_RULES[0], cycles_map, bars_map, data_end=latest)
    assert res["removed"] == 0


async def test_binance_7d_case_window_lifecycle_api_and_open_cycles(bn_db):
    """End-to-end DB test of 7d padding: tail minute copy past +48h, COMPLETE gate,
    open-tab padding_until, stats open.total parity, and detail window/SERIES range.
    """
    import httpx
    from fastapi import FastAPI

    from backend.api.dependencies import get_db
    from backend.api.routes.library_cycles import router

    conn, _, bn_symbols = bn_db
    sym = f"WIN7D-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.append(sym)

    # Earliest history 5 days before start -> symmetric 7d padding (30h -> 69h + 69h)
    earliest = datetime(2026, 12, 16, 0, 0, tzinfo=UTC)
    live_start = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
    pre_flat = [
        _bar(earliest, h, 100.0)
        for h in range(int((live_start - earliest).total_seconds() // 3600))
    ]
    pump_bars = _pump_bars(live_start)
    # Padded trailing hourly bars extending past win_end (+5 days after end_at)
    end_at = live_start + 31 * HOUR
    tail_bars = [_bar(end_at, h, 100.0) for h in range(1, 120)]
    await _write_hourly(conn, "bn", sym, pre_flat + pump_bars + tail_bars)

    # Also write a live minute row >48h after extreme_at (inside padded tail) to prove
    # snapshot_end is NOT capped at extreme_at + 48h on Binance.
    late_minute = live_start + 30 * HOUR + 60 * HOUR  # extreme_at + 60h
    await conn.execute(
        """
        INSERT INTO bn.market_features_1m
            (symbol, time, price_close, is_final, quality, coverage,
             age_seconds, source_flags)
        VALUES ($1, $2, 100.0, TRUE, 1, 1, 0, 0)
        ON CONFLICT (symbol, time) DO NOTHING
        """,
        sym,
        late_minute,
    )

    try:
        await conn.execute("SET search_path TO bn, public")
        # 1) Initial tick opens the cycle inside the 48h scan window; still in dump tail
        t_open_tick = end_at + HOUR + 16 * timedelta(minutes=1)
        await cycles_mod.run(conn, t_open_tick, venue="binance")
        mid_open = await conn.fetchrow(
            "SELECT status FROM bn.library_cycles WHERE symbol = $1", sym
        )
        assert mid_open is not None and mid_open["status"] == "open"

        # 1b) Tick after 48h dump tail: complete in DB, still copied_through < win_end
        t_end_tick = end_at + 49 * HOUR + 16 * timedelta(minutes=1)
        await cycles_mod.run(conn, t_end_tick, venue="binance")
        row = await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE symbol = $1", sym
        )
        assert row is not None and row["status"] == "complete"
        win_start, win_end = case_window(
            row["start_at"], row["end_at"], earliest=earliest
        )
        assert win_end - win_start == CASE_MIN_WINDOW
        assert win_start == row["start_at"] - 69 * HOUR
        assert win_end == row["end_at"] + 69 * HOUR
        assert row["copied_through"] < win_end
        # AI analysis NOT queued while still padding
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
                row["id"],
            )
            == 0
        )

        app = FastAPI()
        app.state.settings = SimpleNamespace(venue="binance")
        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: conn

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/library/cycles")).json()["total"] == 0
            stats_mid = (await client.get("/library/cycles/stats")).json()
            assert stats_mid["total"] == 0
            assert stats_mid["open"]["total"] == 1
            assert (await client.get(f"/library/cycles/{row['id']}")).status_code == 404

        open_mid = await read_open_cycles(conn, t_end_tick, venue="binance")
        assert open_mid["total"] == 1
        assert open_mid["cycles"][0]["symbol"] == sym
        assert open_mid["cycles"][0]["padding_until"] == win_end.isoformat()

        # 2) Tick past win_end: tail query picks up cycle, copies late_minute (>48h),
        # advances copied_through == win_end, queues AI analysis, publishes to 已完成.
        t_done = win_end + 16 * timedelta(minutes=1)
        await cycles_mod.run(conn, t_done, venue="binance")
        row_done = await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE id = $1", row["id"]
        )
        assert row_done["copied_through"] == win_end
        assert row_done["snapshot_through"] == win_end
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM bn.library_cycle_minutes "
                "WHERE cycle_id = $1 AND time = $2",
                row["id"],
                late_minute,
            )
            == 1
        )
        # Binance narrative analysis stays gated until cycle_review approves the cycle
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
                row["id"],
            )
            == 0
        )

        open_after = await read_open_cycles(conn, t_done, venue="binance")
        assert open_after["total"] == 0

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            # Still hidden from 已完成 until reviewed with applied keep/adjust
            assert (await client.get("/library/cycles")).json()["total"] == 0
            stats_unrev = (await client.get("/library/cycles/stats")).json()
            assert stats_unrev["total"] == 0
            assert stats_unrev["open"]["total"] == 0
            assert (await client.get(f"/library/cycles/{row['id']}")).status_code == 404

            await conn.execute(
                "INSERT INTO bn.library_cycle_reviews "
                "(cycle_id, symbol, trigger_at, verdict, error, model, "
                "prompt_version, applied) VALUES "
                "($1, $2, $3, 'keep', 'none', 'claude-opus-5-5', "
                "'cycle-review-v4', TRUE)",
                row["id"],
                sym,
                row["trigger_at"],
            )

            listed = (await client.get("/library/cycles")).json()
            assert listed["total"] == 1
            assert listed["cycles"][0]["id"] == row["id"]
            stats_done = (await client.get("/library/cycles/stats")).json()
            assert stats_done["total"] == 1
            assert stats_done["open"]["total"] == 0

            detail = (await client.get(f"/library/cycles/{row['id']}")).json()
            assert detail["window_start"] == win_start.isoformat()
            assert detail["window_end"] == win_end.isoformat()
            hourly_ts = [bar["hour"] for bar in detail["hourly"]]
            assert min(hourly_ts) <= win_start.isoformat()
            assert max(hourly_ts) >= win_end.isoformat()
    finally:
        await conn.execute("DELETE FROM bn.market_features_1m WHERE symbol = $1", sym)


# ---------------------------------------------------------------------------
# Decision 62 — Dump-tail + split rule unit & DB integration tests
# ---------------------------------------------------------------------------


def _init_dump_tail_series(start: datetime) -> list[dict]:
    """INIT-like series: 0.227 -> 0.364 -> dump -> +56% bounce -> 0.108 -> 0.222."""
    bars = [_bar(start, i, 0.230, high=0.233, low=0.227) for i in range(25)]
    # Pump 0.227 -> 0.364 (hours 25..36)
    bars.append(_bar(start, 25, 0.280, high=0.285, low=0.235))  # >= 1.2 * 0.227
    bars.append(_bar(start, 30, 0.360, high=0.364, low=0.340))
    # Dump below start 0.227 -> low 0.160 at hour 40
    bars.append(_bar(start, 38, 0.240, high=0.260, low=0.235))
    bars.append(_bar(start, 40, 0.165, high=0.185, low=0.160))
    # Bounce +56% to 0.250 at hour 44 (still < 0.364 -> absorbed)
    bars.append(_bar(start, 42, 0.205, high=0.215, low=0.170))
    bars.append(_bar(start, 44, 0.242, high=0.250, low=0.220))
    # New dump low 0.108 at hour 52
    bars.append(_bar(start, 48, 0.155, high=0.175, low=0.150))
    bars.append(_bar(start, 52, 0.112, high=0.130, low=0.108))
    # Rally to 0.222 at hour 64 (still < 0.364 -> absorbed)
    bars.append(_bar(start, 60, 0.180, high=0.190, low=0.140))
    bars.append(_bar(start, 64, 0.215, high=0.222, low=0.178))
    # Sideways without new low through hour 100 (low_at 52 + 48h = hour 100)
    for h in range(65, 102):
        bars.append(_bar(start, h, 0.160, high=0.170, low=0.145))
    return bars


def test_dump_tail_init_absorbs_bounce_and_sub_top_rally():
    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    bars = _init_dump_tail_series(t0)

    # At hour 99 (47h after low_at=52): still ONE open cycle
    before_close = list(
        detect(
            "INIT-USDT-SWAP",
            [b for b in bars if b["hour"] <= t0 + 99 * HOUR],
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(before_close) == 1
    assert before_close[0].status == "open"
    assert before_close[0].low_at == t0 + 52 * HOUR
    assert before_close[0].low_price == pytest.approx(0.108)

    # At hour 100 (48h after low_at=52): completes as ONE cycle with end_at=low_at
    after_close = list(
        detect(
            "INIT-USDT-SWAP",
            bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(after_close) == 1
    cyc = after_close[0]
    assert cyc.status == "complete"
    assert cyc.end_reason == "round_trip"
    assert cyc.extreme_price == pytest.approx(0.364)
    assert cyc.low_at == t0 + 52 * HOUR
    assert cyc.end_at == t0 + 52 * HOUR
    assert cyc.low_price == pytest.approx(0.108)
    assert cyc.evaluated_at == t0 + 100 * HOUR


def test_dump_tail_split_on_new_high_creates_second_cycle_with_current_base():
    t0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    # 620h baseline at 1.0 so base30 is populated and changes between cycle 1 and split
    bars = [_bar(t0, i, 1.0) for i in range(620)]
    # Cycle 1: triggers at 620, tops at 624 (1.8), then 7 closes <= 1.0 (628..634, > 6h)
    bars.append(_bar(t0, 620, 1.30, high=1.35, low=1.05))
    bars.append(_bar(t0, 624, 1.75, high=1.80, low=1.50))
    bars.append(_bar(t0, 628, 0.90, high=1.10, low=0.80))  # rt_reached, low=0.80
    for h in range(629, 635):
        bars.append(_bar(t0, h, 0.95, high=1.00, low=0.88))
    # Stays elevated a few hours to shift rolling base, then breaks above 1.80 at 646
    for h in range(635, 646):
        bars.append(_bar(t0, h, 1.50, high=1.60, low=1.40))
    bars.append(_bar(t0, 646, 2.05, high=2.10, low=1.65))  # split bar (> 1.80)
    bars.append(_bar(t0, 647, 2.20, high=2.30, low=2.00))

    cycles = list(
        detect(
            "SPLIT-USDT-SWAP",
            bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(cycles) == 2
    old, new = cycles
    assert old.status == "complete"
    assert old.end_reason == "round_trip"
    assert old.end_at == t0 + 628 * HOUR
    assert old.low_price == pytest.approx(0.80)
    assert old.evaluated_at == t0 + 646 * HOUR

    assert new.status == "open"
    assert new.start_at == old.low_at
    assert new.start_price == pytest.approx(0.80)
    assert new.trigger_at == t0 + 646 * HOUR
    assert new.extreme_at == t0 + 647 * HOUR
    assert new.extreme_price == pytest.approx(2.30)
    assert new.base30 is not None and old.base30 is not None
    assert new.base30 > old.base30  # split Cycle received current base, not prev.base30


def test_dump_tail_stale_after_30d_of_lower_lows():
    t0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    bars = [_bar(t0, i, 100.0) for i in range(25)]
    bars.append(_bar(t0, 25, 130.0))
    bars.append(_bar(t0, 30, 150.0))
    # Enter rt_reached at hour 35, then make a slightly lower low every 30h for 31 days
    low_px = 95.0
    for step in range(26):  # 26 * 30h = 780h > 30 days (720h)
        low_px -= 1.0
        bars.append(_bar(t0, 35 + step * 30, low_px))

    cycles = list(
        detect(
            "BLEED-USDT-SWAP",
            bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(cycles) == 1
    assert cycles[0].status == "complete"
    assert cycles[0].end_reason == "round_trip"
    assert cycles[0].end_at == cycles[0].low_at
    assert cycles[0].evaluated_at is not None
    assert cycles[0].evaluated_at - cycles[0].extreme_at >= 30 * DAY


def test_dump_tail_hourly_resume_rebuilds_rt_reached_from_bars():
    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    bars = _init_dump_tail_series(t0)

    # Full single pass reference
    [single] = detect(
        "INIT-USDT-SWAP",
        bars,
        use_base_trigger=False,
        rt_tail=ROUND_TRIP_TAIL,
        split_on_new_high=True,
    )

    # Incremental pass through hour 64 (rt_reached happened at hour 40, >24h earlier)
    first_half = [b for b in bars if b["hour"] <= t0 + 64 * HOUR]
    [open_mid] = detect(
        "INIT-USDT-SWAP",
        first_half,
        use_base_trigger=False,
        rt_tail=ROUND_TRIP_TAIL,
        split_on_new_high=True,
    )
    assert open_mid.status == "open"

    # Reconstruct Cycle purely from persisted DB columns (no rt_reached attribute)
    restored = Cycle(
        symbol=open_mid.symbol,
        direction=open_mid.direction,
        start_at=open_mid.start_at,
        start_price=open_mid.start_price,
        trigger_at=open_mid.trigger_at,
        extreme_at=open_mid.extreme_at,
        extreme_price=open_mid.extreme_price,
        base30=open_mid.base30,
        end_at=open_mid.end_at,
        end_reason=open_mid.end_reason,
        evaluated_at=open_mid.evaluated_at,
        id=99,
        low_at=open_mid.low_at,
        low_price=open_mid.low_price,
    )
    # Resume with start AFTER hour 40 (simulating cycles.run's 48h scan window)
    [resumed] = detect(
        "INIT-USDT-SWAP",
        bars,
        start=t0 + 65 * HOUR,
        existing=[restored],
        use_base_trigger=False,
        rt_tail=ROUND_TRIP_TAIL,
        split_on_new_high=True,
    )
    assert resumed.status == single.status == "complete"
    assert resumed.end_reason == single.end_reason == "round_trip"
    assert resumed.start_at == single.start_at
    assert resumed.extreme_at == single.extreme_at
    assert resumed.low_at == single.low_at
    assert resumed.low_price == pytest.approx(single.low_price)
    assert resumed.end_at == single.end_at
    assert resumed.evaluated_at == single.evaluated_at


def test_okx_rt_tail_none_keeps_immediate_round_trip_end():
    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    bars = _pump_bars(t0)  # hits start_price=100 at hour 31
    [cyc] = detect("OKX-USDT-SWAP", bars, rt_tail=None, split_on_new_high=False)
    assert cyc.status == "complete"
    assert cyc.end_reason == "round_trip"
    assert cyc.end_at == t0 + 31 * HOUR
    assert cyc.evaluated_at == t0 + 31 * HOUR


async def test_binance_dump_tail_and_split_through_cycles_run(bn_db):
    """DB integration: incremental cycles.run() handles dump-tail resume & split."""
    conn, _, bn_symbols = bn_db
    init_sym = f"INITRUN-{uuid4().hex[:6]}-USDT-SWAP"
    split_sym = f"SPLITRUN-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.extend([init_sym, split_sym])

    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    init_bars = _init_dump_tail_series(t0)
    await _write_hourly(conn, "bn", init_sym, init_bars)

    # Split coin: pump 1.0 -> 1.8, 7 closes <= 1.0 (hours 35..41), new high at 45
    split_bars = [_bar(t0, i, 1.0) for i in range(25)]
    split_bars.append(_bar(t0, 25, 1.30, high=1.35, low=1.05))
    split_bars.append(_bar(t0, 30, 1.75, high=1.80, low=1.50))
    split_bars.append(_bar(t0, 35, 0.90, high=1.10, low=0.80))
    for h in range(36, 42):
        split_bars.append(_bar(t0, h, 0.95, high=1.00, low=0.85))
    split_bars.append(_bar(t0, 43, 1.40, high=1.50, low=1.30))
    split_bars.append(_bar(t0, 45, 2.05, high=2.10, low=1.60))
    await _write_hourly(conn, "bn", split_sym, split_bars)

    await conn.execute("SET search_path TO bn, public")

    # Tick 1 (hour 41): both coins open and in dump tail (rt_reached=True, below=7)
    await cycles_mod.run(
        conn, t0 + 42 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    init_1 = await conn.fetch(
        "SELECT status, low_price FROM bn.library_cycles WHERE symbol = $1", init_sym
    )
    assert len(init_1) == 1 and init_1[0]["status"] == "open"
    split_1 = await conn.fetch(
        "SELECT status, low_price FROM bn.library_cycles WHERE symbol = $1", split_sym
    )
    assert len(split_1) == 1 and split_1[0]["status"] == "open"

    # Tick 2 (hour 65): split_sym splits into complete + new open; init_sym stays open
    await cycles_mod.run(
        conn, t0 + 65 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    split_2 = await conn.fetch(
        "SELECT status, start_at, start_price, trigger_at, extreme_price, end_at "
        "FROM bn.library_cycles WHERE symbol = $1 ORDER BY trigger_at",
        split_sym,
    )
    assert len(split_2) == 2
    assert split_2[0]["status"] == "complete"
    assert split_2[0]["end_at"] == t0 + 35 * HOUR
    assert split_2[1]["status"] == "open"
    assert split_2[1]["start_at"] == t0 + 35 * HOUR
    assert split_2[1]["start_price"] == pytest.approx(0.80)
    assert split_2[1]["trigger_at"] == t0 + 45 * HOUR
    assert split_2[1]["extreme_price"] == pytest.approx(2.10)

    init_2 = await conn.fetch(
        "SELECT status, low_price FROM bn.library_cycles WHERE symbol = $1", init_sym
    )
    assert len(init_2) == 1 and init_2[0]["status"] == "open"
    assert init_2[0]["low_price"] == pytest.approx(0.108)

    # Tick 3 (hour 101): init_sym finishes 48h dump tail -> ONE complete cycle
    await cycles_mod.run(
        conn, t0 + 101 * HOUR + 16 * timedelta(minutes=1), venue="binance"
    )
    init_3 = await conn.fetch(
        "SELECT status, end_reason, end_at, low_at, low_price "
        "FROM bn.library_cycles WHERE symbol = $1",
        init_sym,
    )
    assert len(init_3) == 1
    assert init_3[0]["status"] == "complete"
    assert init_3[0]["end_reason"] == "round_trip"
    assert init_3[0]["end_at"] == t0 + 52 * HOUR
    assert init_3[0]["low_at"] == t0 + 52 * HOUR
    assert init_3[0]["low_price"] == pytest.approx(0.108)


# ---------------------------------------------------------------------------
# Decision 78 — Brief crash no-split + targeted re-detection
# ---------------------------------------------------------------------------


def _crash_rebound_series(
    t0: datetime,
    *,
    below_hours: int,
    new_high: bool = True,
    rebound_gap_hours: int = 18,
    base: float = 0.048,
    top1: float = 0.1216,
    crash_low: float = 0.042,
    top2: float = 0.1414,
) -> list[dict]:
    """Build hourly series: base -> top1 -> `below_hours` closes <= base -> rebound."""
    bars = [_bar(t0, h, base) for h in range(25)]
    bars.append(_bar(t0, 25, base * 1.30, high=base * 1.35, low=base * 1.05))
    bars.append(_bar(t0, 30, top1 * 0.96, high=top1, low=top1 * 0.90))
    # Crash below start_price for `below_hours` consecutive hourly closes
    crash_start = 35
    for k in range(below_hours):
        h = crash_start + k
        lo = crash_low if k == 0 else base * 0.94
        bars.append(_bar(t0, h, base * 0.96, high=base * 0.99, low=lo))
    after_crash = crash_start + below_hours
    if new_high:
        # Rebound above start_price then make a new high within 48h of low_at
        for k in range(rebound_gap_hours):
            bars.append(
                _bar(
                    t0,
                    after_crash + k,
                    base * 1.55,
                    high=base * 1.65,
                    low=base * 1.40,
                )
            )
        hi_h = after_crash + rebound_gap_hours
        bars.append(_bar(t0, hi_h, top2 * 0.96, high=top2, low=base * 1.60))
        bars.append(_bar(t0, hi_h + 1, base * 1.58, high=base * 1.65, low=base * 1.50))
    else:
        # No new high for > 48h after crash_low -> must still close as round_trip
        for k in range(55):
            bars.append(
                _bar(
                    t0,
                    after_crash + k,
                    base * 1.40,
                    high=base * 1.50,
                    low=base * 1.30,
                )
            )
    return bars


def test_brief_crash_skyai_and_boundary_do_not_split_and_no_high_still_ends():
    assert BRIEF_CRASH_MAX_HOURS == 6
    t0 = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    # 1) SKYAI-like: 1 hourly close <= start, rebound to new high 18h later -> ONE cycle
    skyai_bars = _crash_rebound_series(
        t0, below_hours=1, new_high=True, rebound_gap_hours=18
    )
    skyai_cycles = list(
        detect(
            "SKYAI-USDT-SWAP",
            skyai_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(skyai_cycles) == 1
    cyc = skyai_cycles[0]
    assert cyc.status == "open"
    assert cyc.end_at is None
    assert cyc.extreme_price == pytest.approx(0.1414)
    assert cyc.below_count == 0
    assert cyc.low_price == pytest.approx(0.048 * 1.50)

    # 2) Exact boundary: 6 closes <= start -> still ONE cycle (<= BRIEF_CRASH_MAX_HOURS)
    six_bars = _crash_rebound_series(
        t0, below_hours=6, new_high=True, rebound_gap_hours=6
    )
    six_cycles = list(
        detect(
            "SIX-USDT-SWAP",
            six_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(six_cycles) == 1
    assert six_cycles[0].status == "open"
    assert six_cycles[0].extreme_price == pytest.approx(0.1414)

    # 3) 1..6 closes <= start with NO new high for 48h -> still round_trip end
    no_high_bars = _crash_rebound_series(t0, below_hours=2, new_high=False)
    no_high_cycles = list(
        detect(
            "NOHI-USDT-SWAP",
            no_high_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(no_high_cycles) == 1
    assert no_high_cycles[0].status == "complete"
    assert no_high_cycles[0].end_reason == "round_trip"
    assert no_high_cycles[0].end_at == t0 + 35 * HOUR


def test_real_round_trip_play_and_seven_hours_split_and_incremental_equals_oneshot():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)

    # 1) Exact threshold + 1 (7 closes <= start) -> splits on new high
    seven_bars = _crash_rebound_series(
        t0, below_hours=7, new_high=True, rebound_gap_hours=6
    )
    seven_cycles = list(
        detect(
            "SEVEN-USDT-SWAP",
            seven_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(seven_cycles) == 2
    assert seven_cycles[0].status == "complete"
    assert seven_cycles[0].end_reason == "round_trip"
    assert seven_cycles[1].status == "open"
    assert seven_cycles[1].extreme_price == pytest.approx(0.1414)

    # 2) PLAY-like: 39 closes <= start -> splits on new high (need new low near end
    #    so the new high lands within 48h of low_at while below_count == 39)
    play_bars = [_bar(t0, h, 1.0) for h in range(25)]
    play_bars.append(_bar(t0, 25, 1.30, high=1.35, low=1.05))
    play_bars.append(_bar(t0, 30, 1.75, high=1.80, low=1.50))
    for k in range(39):
        # Gradually drifts lower so low_at stays fresh within 48h tail
        lo = 0.90 - k * 0.005
        play_bars.append(_bar(t0, 35 + k, 0.95, high=0.99, low=lo))
    play_bars.append(_bar(t0, 76, 1.50, high=1.60, low=1.30))
    play_bars.append(_bar(t0, 78, 2.05, high=2.10, low=1.70))
    play_cycles = list(
        detect(
            "PLAY-USDT-SWAP",
            play_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    assert len(play_cycles) == 2
    assert play_cycles[0].status == "complete"
    assert play_cycles[0].end_reason == "round_trip"
    assert play_cycles[1].status == "open"
    assert play_cycles[1].extreme_price == pytest.approx(2.10)

    # 3) Incremental replay (reconstructing Cycle purely from DB columns without
    #    below_count) matches one-shot detect() for BOTH brief crash and real split!
    for sym, bars, cut_hour in (
        (
            "SKYAI-USDT-SWAP",
            _crash_rebound_series(t0, below_hours=2, rebound_gap_hours=10),
            40,
        ),
        ("SEVEN-USDT-SWAP", seven_bars, 44),
        ("PLAY-USDT-SWAP", play_bars, 75),
    ):
        oneshot = list(
            detect(
                sym,
                bars,
                use_base_trigger=False,
                rt_tail=ROUND_TRIP_TAIL,
                split_on_new_high=True,
            )
        )
        prefix = [b for b in bars if b["hour"] <= t0 + cut_hour * HOUR]
        [mid] = detect(
            sym,
            prefix,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
        assert mid.status == "open"
        # Reconstruct from persisted DB columns only (below_count defaults to 0)
        restored = Cycle(
            symbol=mid.symbol,
            direction=mid.direction,
            start_at=mid.start_at,
            start_price=mid.start_price,
            trigger_at=mid.trigger_at,
            extreme_at=mid.extreme_at,
            extreme_price=mid.extreme_price,
            base30=mid.base30,
            end_at=mid.end_at,
            end_reason=mid.end_reason,
            evaluated_at=mid.evaluated_at,
            id=42,
            low_at=mid.low_at,
            low_price=mid.low_price,
        )
        resumed = list(
            detect(
                sym,
                bars,
                start=t0 + (cut_hour + 1) * HOUR,
                existing=[restored],
                use_base_trigger=False,
                rt_tail=ROUND_TRIP_TAIL,
                split_on_new_high=True,
            )
        )
        assert len(resumed) == len(oneshot)
        for a, b in zip(resumed, oneshot, strict=True):
            assert (
                a.status,
                a.start_at,
                a.trigger_at,
                a.extreme_at,
                a.end_at,
                a.end_reason,
            ) == (
                b.status,
                b.start_at,
                b.trigger_at,
                b.extreme_at,
                b.end_at,
                b.end_reason,
            )
            assert a.extreme_price == pytest.approx(b.extreme_price)


def test_full_replay_fixture_only_brief_crash_symbols_change():
    """Full detect() across mixed fixture: only <=6h brief-crash coins change."""
    t0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    brief_specs = {"AKE": 1, "BTW": 1, "SKYAI": 1, "IDOL": 2}
    long_specs = {"NORM": 0, "PLAY": 39, "LONG9": 9, "LONG23": 23}

    def _build_series(below_h: int) -> list[dict]:
        if below_h == 0:
            return _pump_bars(t0, base=1.0, tail_hours=55)
        bars = [_bar(t0, h, 1.0) for h in range(25)]
        bars.append(_bar(t0, 25, 1.30, high=1.35, low=1.05))
        bars.append(_bar(t0, 30, 1.75, high=1.80, low=1.50))
        for k in range(below_h):
            lo = 0.90 - k * 0.002
            bars.append(_bar(t0, 35 + k, 0.95, high=0.99, low=lo))
        bars.append(_bar(t0, 35 + below_h + 2, 1.50, high=1.60, low=1.30))
        bars.append(_bar(t0, 35 + below_h + 4, 2.05, high=2.10, low=1.70))
        return bars

    for sym, bh in brief_specs.items():
        cycles = list(
            detect(
                f"{sym}-USDT-SWAP",
                _build_series(bh),
                use_base_trigger=False,
                rt_tail=ROUND_TRIP_TAIL,
                split_on_new_high=True,
            )
        )
        # Brief crash: stays merged into 1 cycle (previously split into 2)
        assert len(cycles) == 1, f"{sym} should merge brief crash ({bh}h)"
        assert cycles[0].extreme_price == pytest.approx(2.10)

    for sym, bh in long_specs.items():
        cycles = list(
            detect(
                f"{sym}-USDT-SWAP",
                _build_series(bh),
                use_base_trigger=False,
                rt_tail=ROUND_TRIP_TAIL,
                split_on_new_high=True,
            )
        )
        if bh == 0:
            assert len(cycles) == 1 and cycles[0].status == "complete"
        else:
            # Real round-trip (>6h): still splits into 2 cycles identically
            assert len(cycles) == 2, f"{sym} ({bh}h) must still split"
            assert cycles[0].status == "complete"
            assert cycles[1].status == "open"


async def test_targeted_redetect_symbols_supersedes_and_hides_from_readers(bn_db):
    """Part B: --symbols dry-run & --apply supersede changed rows, keep identical."""
    from backend.library import case_anchors, cycle_review
    from backend.opportunities import cycle_watch

    conn, _, bn_symbols = bn_db
    skyai = f"SKYAI-{uuid4().hex[:6]}-USDT-SWAP"
    done_brief = f"AKE-{uuid4().hex[:6]}-USDT-SWAP"
    keep_sym = f"KEEP-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.extend([skyai, done_brief, keep_sym])

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now = t0 + 260 * HOUR

    # 1) SKYAI-like: 1h brief crash then new high -> 1 open cycle under new detector
    skyai_bars = _crash_rebound_series(
        t0, below_hours=1, new_high=True, rebound_gap_hours=18
    )
    await _write_hourly(conn, "bn", skyai, skyai_bars)

    # 2) Completed brief-crash coin: 1h brief crash, new high, then full round trip
    done_bars = _crash_rebound_series(
        t0, below_hours=1, new_high=True, rebound_gap_hours=10
    )
    last_h = int((done_bars[-1]["hour"] - t0) / HOUR)
    for k in range(1, 60):
        done_bars.append(_bar(t0, last_h + k, 0.044, high=0.047, low=0.041))
    await _write_hourly(conn, "bn", done_brief, done_bars)

    # 3) Unchanged normal completed coin
    keep_bars = _pump_bars(t0, base=1.0, tail_hours=60)
    await _write_hourly(conn, "bn", keep_sym, keep_bars)

    # Write a few 1m rows so minute snapshots succeed
    for sym in (skyai, done_brief, keep_sym):
        await conn.execute(
            """
            INSERT INTO bn.market_features_1m
                (symbol, time, price_close, is_final, quality, coverage,
                 age_seconds, source_flags)
            VALUES ($1, $2, 1.0, TRUE, 1, 1, 0, 0)
            ON CONFLICT (symbol, time) DO NOTHING
            """,
            sym,
            t0 + 30 * HOUR,
        )

    await conn.execute("SET search_path TO bn, public")

    # Seed old DB state BEFORE brief-crash fix:
    # - SKYAI had 2 rows: old complete #1 (with applied adjust review + open user
    #   feedback + pending analysis) + old open #2 (with active squeeze, pending
    #   rocket, active type event).
    sky_old_1 = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 0.048, $3, $4, 0.1216, $5, 0.042,
            $5, 'round_trip', $6,
            1.533, 65.46, 30, 5, ARRAY['detector']
        ) RETURNING *
        """,
        skyai,
        t0,
        t0 + 25 * HOUR,
        t0 + 30 * HOUR,
        t0 + 35 * HOUR,
        t0 + 54 * HOUR,
    )
    sky_old_2 = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at,
            move_pct, hours_up, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 0.042, $3, $3, 0.1414, $4,
            2.366, 19, ARRAY['detector']
        ) RETURNING *
        """,
        skyai,
        t0 + 35 * HOUR,
        t0 + 54 * HOUR,
        t0 + 55 * HOUR,
    )
    # Seed applied review, open user feedback, pending analysis, and watch rows
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) "
        "VALUES ($1, $2, $3, 'adjust', 'end', 'claude-opus-5-5', "
        "'cycle-review-v6', TRUE)",
        sky_old_1["id"],
        skyai,
        sky_old_1["trigger_at"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '跌完又反弹了')",
        sky_old_1["id"],
        skyai,
        sky_old_1["trigger_at"],
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_analyses (cycle_id, status) "
        "VALUES ($1, 'pending')",
        sky_old_1["id"],
    )
    await conn.execute(
        "INSERT INTO bn.cycle_watch_squeeze "
        "(cycle_id, kind, symbol, on_at, funding_bps_on, funding_bps_last, "
        "updated_at) "
        "VALUES ($1, 'pump', $2, $3, -5.0, -5.0, $3)",
        sky_old_2["id"],
        skyai,
        t0 + 54 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.cycle_watch_rocket "
        "(cycle_id, symbol, anchor_at, start_at, start_price, running_high, "
        "high_hour, rise_pct, hours_up, base30, status, created_at) "
        "VALUES ($1, $2, $3, $4, 0.042, 0.1414, $3, 236.6, 19, 0.045, "
        "'pending', $3)",
        sky_old_2["id"],
        skyai,
        t0 + 54 * HOUR,
        t0 + 35 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.cycle_type_events "
        "(symbol, cycle_id, kind, type, first_at, price_at, ref_high, ref_high_at, "
        "entry_bar_time) VALUES ($1, $2, 'rise', 's1_slow', $3, 0.12, 0.1414, $3, $3)",
        skyai,
        sky_old_2["id"],
        t0 + 54 * HOUR,
    )

    # Seed old completed brief-crash row with a prior applied review on same trigger_at
    done_old = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 0.048, $3, $4, 0.1216, $5, 0.042,
            $5, 'round_trip', $6,
            1.533, 65.46, 30, 5, ARRAY['detector']
        ) RETURNING *
        """,
        done_brief,
        t0,
        t0 + 25 * HOUR,
        t0 + 30 * HOUR,
        t0 + 35 * HOUR,
        t0 + 46 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) "
        "VALUES ($1, $2, $3, 'reject', 'bounce', 'claude-opus-5-5', "
        "'cycle-review-v6', TRUE)",
        done_old["id"],
        done_brief,
        done_old["trigger_at"],
    )

    # Seed unchanged symbol with exact detector bounds + applied review + feedback
    [keep_det] = list(
        detect(
            keep_sym,
            keep_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    keep_saved = await cycles_mod.save(conn, keep_det, venue="binance")
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, model, "
        "prompt_version, applied) "
        "VALUES ($1, $2, $3, 'keep', 'none', 'claude-opus-5-5', "
        "'cycle-review-v6', TRUE)",
        keep_saved["id"],
        keep_sym,
        keep_saved["trigger_at"],
    )

    # 1) Dry-run prints old vs new per symbol and writes NOTHING
    dry = await cycles_backfill.redetect_symbols(
        conn, now, [skyai, done_brief, keep_sym], apply=False, venue="binance"
    )
    assert dry["mode"] == "dry-run"
    assert dry["totals"] == {
        "kept": 1,
        "superseded": 3,
        "inserted": 2,
        "changed_symbols": 2,
    }
    by_sym = {entry["symbol"]: entry for entry in dry["per_symbol"]}
    assert by_sym[keep_sym]["changed"] is False
    assert len(by_sym[keep_sym]["kept"]) == 1
    assert by_sym[skyai]["changed"] is True
    assert len(by_sym[skyai]["old_to_supersede"]) == 2
    assert len(by_sym[skyai]["new_to_insert"]) == 1
    assert by_sym[skyai]["new_to_insert"][0]["status"] == "open"
    assert by_sym[skyai]["new_to_insert"][0]["extreme_price"] == pytest.approx(0.1414)
    # Still untouched in DB
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycles WHERE status = 'superseded'"
        )
        == 0
    )

    # 2) Apply targeted re-detection
    applied = await cycles_backfill.redetect_symbols(
        conn, now, [skyai, done_brief, keep_sym], apply=True, venue="binance"
    )
    assert applied["mode"] == "apply"
    assert applied["counts_by_status"]["superseded"] == 3
    assert applied["totals"]["kept"] == 1
    assert applied["totals"]["superseded"] == 3
    assert applied["totals"]["inserted"] == 2

    # Unchanged symbol kept exact row id and applied review!
    keep_after = await conn.fetchrow(
        "SELECT id, status, sources FROM bn.library_cycles WHERE symbol = $1",
        keep_sym,
    )
    assert keep_after["id"] == keep_saved["id"]
    assert keep_after["status"] == "complete"
    assert (
        await conn.fetchval(
            "SELECT applied FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            keep_saved["id"],
        )
        is True
    )

    # Old SKYAI rows superseded (not deleted), sources stripped, end_at non-null,
    # applied review -> applied=FALSE, pending analysis cancelled, watch events
    # closed/cancelled, open user feedback resolved with resolved_review_id NULL.
    old1_after = await conn.fetchrow(
        "SELECT status, sources, end_at FROM bn.library_cycles WHERE id = $1",
        sky_old_1["id"],
    )
    old2_after = await conn.fetchrow(
        "SELECT status, sources, end_at FROM bn.library_cycles WHERE id = $1",
        sky_old_2["id"],
    )
    assert old1_after["status"] == "superseded"
    assert "superseded_detector" in old1_after["sources"]
    assert "detector" not in old1_after["sources"]
    assert old2_after["status"] == "superseded"
    assert old2_after["end_at"] is not None
    assert "superseded_detector" in old2_after["sources"]
    assert (
        await conn.fetchval(
            "SELECT applied FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            sky_old_1["id"],
        )
        is False
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            sky_old_1["id"],
        )
        == 0
    )
    assert (
        await conn.fetchval(
            "SELECT off_at IS NOT NULL FROM bn.cycle_watch_squeeze WHERE cycle_id = $1",
            sky_old_2["id"],
        )
        is True
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.cycle_watch_rocket WHERE cycle_id = $1",
            sky_old_2["id"],
        )
        == 0
    )
    assert (
        await conn.fetchval(
            "SELECT cleared_at IS NOT NULL FROM bn.cycle_type_events "
            "WHERE cycle_id = $1",
            sky_old_2["id"],
        )
        is True
    )
    fb_after = await conn.fetchrow(
        "SELECT resolved_at, resolved_review_id, resolution_note "
        "FROM bn.library_cycle_feedback WHERE cycle_id = $1",
        sky_old_1["id"],
    )
    assert fb_after["resolved_at"] is not None
    assert fb_after["resolved_review_id"] is None
    assert "re-detection" in (fb_after["resolution_note"] or "")

    # New SKYAI open cycle exists on the same trigger_at with no unique collision
    sky_new = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE symbol = $1 AND status <> 'superseded'",
        skyai,
    )
    assert sky_new["id"] not in (sky_old_1["id"], sky_old_2["id"])
    assert sky_new["status"] == "open"
    assert sky_new["extreme_price"] == pytest.approx(0.1414)
    assert "detector" in sky_new["sources"]

    # New completed brief-crash cycle did NOT get old rejected review reapplied and
    # IS eligible for Claude review!
    done_new = await conn.fetchrow(
        "SELECT * FROM bn.library_cycles WHERE symbol = $1 AND status <> 'superseded'",
        done_brief,
    )
    assert done_new["status"] == "complete"
    assert done_new["id"] != done_old["id"]
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            done_new["id"],
        )
        == 0
    )
    eligible = await conn.fetch(
        cycle_review.ELIGIBLE_CYCLES_SQL,
        now - cycle_review.FINAL_DELAY,
        now - cycle_review.ERROR_RETRY_COOLDOWN,
        [],
        now,
        20,
    )
    assert done_new["id"] in {r["id"] for r in eligible}
    assert done_old["id"] not in {r["id"] for r in eligible}
    assert sky_old_1["id"] not in {r["id"] for r in eligible}

    # Readers ignore 'superseded' rows
    nbs = await conn.fetch(
        cycle_review.NEIGHBOURS_SQL,
        skyai,
        sky_new["id"],
        t0 - 10 * DAY,
        now,
    )
    assert nbs == []

    open_payload = await read_open_cycles(conn, now=now, venue="binance")
    open_ids = {c["id"] for c in open_payload["cycles"]}
    assert sky_old_1["id"] not in open_ids
    assert sky_old_2["id"] not in open_ids

    rockets = await conn.fetch(
        cycle_watch.BINANCE_ROCKET_CANDIDATES_SQL,
        ["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
        t0 - DAY,
    )
    rocket_ids = {r["id"] for r in rockets}
    assert sky_old_1["id"] not in rocket_ids
    assert sky_old_2["id"] not in rocket_ids
    assert done_old["id"] not in rocket_ids

    anchors = await conn.fetch(
        case_anchors.BINANCE_HOURLY_ACTIVE_CYCLES_SQL,
        ["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
        now,
        t0 - DAY,
    )
    anchor_ids = {r["id"] for r in anchors}
    assert sky_old_1["id"] not in anchor_ids
    assert sky_old_2["id"] not in anchor_ids
    assert done_old["id"] not in anchor_ids


def test_stored_detector_key_uses_earliest_applied_old_bounds_and_adjust_chain():
    """Round 2 unit: raw detector identity recovers pre-adjust old_bounds."""
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    raw_bounds = {
        "status": "complete",
        "start_at": t0.isoformat(),
        "extreme_at": (t0 + 12 * HOUR).isoformat(),
        "end_at": (t0 + 24 * HOUR).isoformat(),
    }
    adj1_bounds = {
        "status": "complete",
        "start_at": (t0 - 6 * HOUR).isoformat(),
        "extreme_at": (t0 + 12 * HOUR).isoformat(),
        "end_at": (t0 + 30 * HOUR).isoformat(),
    }
    row = {
        "id": 91,
        "trigger_at": t0 + 4 * HOUR,
        "start_at": t0 - 6 * HOUR,
        "extreme_at": t0 + 12 * HOUR,
        "end_at": t0 + 30 * HOUR,
    }
    # No applied reviews -> uses current stored bounds
    assert cycles_backfill._stored_detector_key(row, []) == (
        t0 + 4 * HOUR,
        t0 - 6 * HOUR,
        t0 + 12 * HOUR,
        t0 + 30 * HOUR,
    )
    # Single applied adjust review -> uses its old_bounds
    rev_single = {
        "id": 10,
        "verdict": "adjust",
        "applied": True,
        "old_bounds": raw_bounds,
        "new_bounds": adj1_bounds,
    }
    assert cycles_backfill._stored_detector_key(row, [rev_single]) == (
        t0 + 4 * HOUR,
        t0,
        t0 + 12 * HOUR,
        t0 + 24 * HOUR,
    )
    # Two applied reviews -> uses EARLIEST applied review's old_bounds
    rev_later = {
        "id": 20,
        "verdict": "adjust",
        "applied": True,
        "old_bounds": adj1_bounds,
        "new_bounds": adj1_bounds,
    }
    assert cycles_backfill._stored_detector_key(row, [rev_later, rev_single]) == (
        t0 + 4 * HOUR,
        t0,
        t0 + 12 * HOUR,
        t0 + 24 * HOUR,
    )
    # Re-review chain (adjust applied=False -> reject applied=True) walks back to raw
    rev_chain = [
        {
            "id": 10,
            "verdict": "adjust",
            "applied": False,
            "old_bounds": raw_bounds,
            "new_bounds": adj1_bounds,
        },
        {
            "id": 20,
            "verdict": "reject",
            "applied": True,
            "old_bounds": adj1_bounds,
            "new_bounds": None,
        },
    ]
    assert cycles_backfill._stored_detector_key(row, rev_chain) == (
        t0 + 4 * HOUR,
        t0,
        t0 + 12 * HOUR,
        t0 + 24 * HOUR,
    )


async def test_redetect_keeps_adjusted_and_rejected_unchanged_cycles(bn_db):
    """Round 2 DB: adjusted/rejected rows with unchanged detector bounds are kept."""
    import json

    conn, _, bn_symbols = bn_db
    adj_sym = f"ADJKEEP-{uuid4().hex[:6]}-USDT-SWAP"
    rej_sym = f"REJKEEP-{uuid4().hex[:6]}-USDT-SWAP"
    sky_sym = f"SKYCHG-{uuid4().hex[:6]}-USDT-SWAP"
    bn_symbols.extend([adj_sym, rej_sym, sky_sym])

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    now = t0 + 260 * HOUR

    adj_bars = _pump_bars(t0, base=1.0, tail_hours=60)
    rej_bars = _pump_bars(t0, base=1.0, tail_hours=60)
    sky_bars = _crash_rebound_series(
        t0, below_hours=1, new_high=True, rebound_gap_hours=18
    )
    await _write_hourly(conn, "bn", adj_sym, adj_bars)
    await _write_hourly(conn, "bn", rej_sym, rej_bars)
    await _write_hourly(conn, "bn", sky_sym, sky_bars)
    await conn.execute(
        """
        INSERT INTO bn.market_features_1m
            (symbol, time, price_close, is_final, quality, coverage,
             age_seconds, source_flags)
        VALUES ($1, $2, 1.0, TRUE, 1, 1, 0, 0)
        ON CONFLICT (symbol, time) DO NOTHING
        """,
        sky_sym,
        t0 + 30 * HOUR,
    )
    await conn.execute("SET search_path TO bn, public")

    # 1) Adjusted cycle whose raw detector cycle is UNCHANGED:
    #    store adjusted bounds on library_cycles, raw bounds in applied old_bounds
    [adj_det] = list(
        detect(
            adj_sym,
            adj_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    adj_saved = await cycles_mod.save(conn, adj_det, venue="binance")
    adj_raw_old = {
        "status": "complete",
        "start_at": adj_det.start_at.isoformat(),
        "start_price": adj_det.start_price,
        "extreme_at": adj_det.extreme_at.isoformat(),
        "extreme_price": adj_det.extreme_price,
        "end_at": adj_det.end_at.isoformat(),
    }
    moved_start = adj_det.start_at - 4 * HOUR
    moved_end = adj_det.end_at + 6 * HOUR
    await conn.execute(
        "UPDATE bn.library_cycles SET start_at = $2, end_at = $3, low_at = $3 "
        "WHERE id = $1",
        adj_saved["id"],
        moved_start,
        moved_end,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, old_bounds, new_bounds, "
        "model, prompt_version, applied) "
        "VALUES ($1, $2, $3, 'adjust', 'start', $4::jsonb, $5::jsonb, "
        "'claude-opus-5-5', 'cycle-review-v6', TRUE)",
        adj_saved["id"],
        adj_sym,
        adj_det.trigger_at,
        json.dumps(adj_raw_old),
        json.dumps(
            {
                **adj_raw_old,
                "start_at": moved_start.isoformat(),
                "end_at": moved_end.isoformat(),
            }
        ),
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_feedback "
        "(cycle_id, symbol, trigger_at, source, label, note, resolved_at) "
        "VALUES ($1, $2, $3, 'user', 'wrong', '起点再往前一点', $4)",
        adj_saved["id"],
        adj_sym,
        adj_det.trigger_at,
        now,
    )

    # 2) Rejected cycle (previously adjusted then rejected) whose raw detector cycle
    #    is UNCHANGED -> must stay rejected and keep its id & reviews!
    [rej_det] = list(
        detect(
            rej_sym,
            rej_bars,
            use_base_trigger=False,
            rt_tail=ROUND_TRIP_TAIL,
            split_on_new_high=True,
        )
    )
    rej_saved = await cycles_mod.save(conn, rej_det, venue="binance")
    rej_raw_old = {
        "status": "complete",
        "start_at": rej_det.start_at.isoformat(),
        "extreme_at": rej_det.extreme_at.isoformat(),
        "end_at": rej_det.end_at.isoformat(),
    }
    rej_adj_bounds = {
        "status": "complete",
        "start_at": (rej_det.start_at - 2 * HOUR).isoformat(),
        "extreme_at": rej_det.extreme_at.isoformat(),
        "end_at": rej_det.end_at.isoformat(),
    }
    await conn.execute(
        "UPDATE bn.library_cycles SET status = 'rejected', start_at = $2 WHERE id = $1",
        rej_saved["id"],
        rej_det.start_at - 2 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, old_bounds, new_bounds, "
        "model, prompt_version, applied) "
        "VALUES ($1, $2, $3, 'adjust', 'start', $4::jsonb, $5::jsonb, "
        "'claude-opus-5-5', 'cycle-review-v5', FALSE)",
        rej_saved["id"],
        rej_sym,
        rej_det.trigger_at,
        json.dumps(rej_raw_old),
        json.dumps(rej_adj_bounds),
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, old_bounds, "
        "model, prompt_version, applied) "
        "VALUES ($1, $2, $3, 'reject', 'bounce', $4::jsonb, "
        "'claude-opus-5-5', 'cycle-review-v6', TRUE)",
        rej_saved["id"],
        rej_sym,
        rej_det.trigger_at,
        json.dumps(rej_adj_bounds),
    )

    # 3) SKYAI-like brief crash (previously adjusted) whose raw detector cycle CHANGED
    #    -> old 2 rows MUST still be superseded and replaced by 1 open row!
    sky_old_1 = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 0.048, $3, $4, 0.1216, $5, 0.042,
            $5, 'round_trip', $6,
            1.533, 65.46, 30, 5, ARRAY['detector']
        ) RETURNING *
        """,
        sky_sym,
        t0 - 2 * HOUR,
        t0 + 25 * HOUR,
        t0 + 30 * HOUR,
        t0 + 35 * HOUR,
        t0 + 54 * HOUR,
    )
    sky_old_2 = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at,
            move_pct, hours_up, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 0.042, $3, $3, 0.1414, $4,
            2.366, 19, ARRAY['detector']
        ) RETURNING *
        """,
        sky_sym,
        t0 + 35 * HOUR,
        t0 + 54 * HOUR,
        t0 + 55 * HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reviews "
        "(cycle_id, symbol, trigger_at, verdict, error, old_bounds, "
        "model, prompt_version, applied) "
        "VALUES ($1, $2, $3, 'adjust', 'start', $4::jsonb, "
        "'claude-opus-5-5', 'cycle-review-v6', TRUE)",
        sky_old_1["id"],
        sky_sym,
        sky_old_1["trigger_at"],
        json.dumps(
            {
                "status": "complete",
                "start_at": t0.isoformat(),
                "extreme_at": (t0 + 30 * HOUR).isoformat(),
                "end_at": (t0 + 35 * HOUR).isoformat(),
            }
        ),
    )

    # Dry-run: keeps both adjusted and rejected rows; only SKYAI changes!
    dry = await cycles_backfill.redetect_symbols(
        conn, now, [adj_sym, rej_sym, sky_sym], apply=False, venue="binance"
    )
    assert dry["totals"] == {
        "kept": 2,
        "superseded": 2,
        "inserted": 1,
        "changed_symbols": 1,
    }
    by_sym = {entry["symbol"]: entry for entry in dry["per_symbol"]}
    assert by_sym[adj_sym]["changed"] is False
    assert by_sym[rej_sym]["changed"] is False
    assert by_sym[sky_sym]["changed"] is True

    # Apply: adjusted row keeps its id, adjusted bounds, review & feedback;
    # rejected row stays rejected; SKYAI old rows superseded & replaced by 1 open.
    applied = await cycles_backfill.redetect_symbols(
        conn, now, [adj_sym, rej_sym, sky_sym], apply=True, venue="binance"
    )
    assert applied["totals"] == {
        "kept": 2,
        "superseded": 2,
        "inserted": 1,
        "changed_symbols": 1,
    }

    adj_after = await conn.fetchrow(
        "SELECT id, status, start_at, end_at FROM bn.library_cycles WHERE id = $1",
        adj_saved["id"],
    )
    assert adj_after["status"] == "complete"
    assert adj_after["start_at"] == moved_start
    assert adj_after["end_at"] == moved_end
    assert (
        await conn.fetchval(
            "SELECT applied FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            adj_saved["id"],
        )
        is True
    )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_feedback WHERE cycle_id = $1",
            adj_saved["id"],
        )
        == 1
    )

    rej_after = await conn.fetchrow(
        "SELECT id, status FROM bn.library_cycles WHERE id = $1",
        rej_saved["id"],
    )
    assert rej_after["status"] == "rejected"
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews "
            "WHERE cycle_id = $1 AND applied IS TRUE",
            rej_saved["id"],
        )
        == 1
    )

    sky_sup = await conn.fetchval(
        "SELECT count(*) FROM bn.library_cycles "
        "WHERE id = ANY($1::bigint[]) AND status = 'superseded'",
        [sky_old_1["id"], sky_old_2["id"]],
    )
    assert sky_sup == 2
    sky_live = await conn.fetch(
        "SELECT id, status, extreme_price FROM bn.library_cycles "
        "WHERE symbol = $1 AND status <> 'superseded'",
        sky_sym,
    )
    assert len(sky_live) == 1
    assert sky_live[0]["status"] == "open"
    assert sky_live[0]["extreme_price"] == pytest.approx(0.1414)

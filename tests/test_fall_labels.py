"""Tests for fall-phase shape labels (F1..F5), S/T selection, backfill, and API."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.library_cycles import router
from backend.features.hourly import HOUR
from backend.library.cycles import finish_snapshot
from backend.library.fall_labels import (
    FALL_TIMEOUT_SQL,
    FORCE_CUSTOM_PLAN_SQL,
    classify_fall,
    compute_and_store_fall_label,
    select_cycle_s_t,
)
from scripts.backfill_fall_labels import backfill_fall_labels

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
T0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
EXPECTED_METRIC_KEYS = {
    "bounces_ge8",
    "squeeze_bounces",
    "max_bounce_pct",
    "leg1_depth_pct",
    "leg1_hours",
    "fall_funding_bps",
    "oi_chg_pct",
    "short_carry_pct",
}


def make_bar(
    offset_hours: int,
    *,
    low: float,
    high: float | None = None,
    close: float | None = None,
    oi_usd: float | None = 10000.0,
    funding_avg: float | None = 0.0001,
    funding_minutes: int = 60,
    account_ls_last: float | None = 1.2,
    long_liq_usd: float = 100.0,
    short_liq_usd: float = 50.0,
) -> dict:
    c = low if close is None else close
    h = max(c, low) if high is None else high
    return {
        "hour": T0 + offset_hours * HOUR,
        "high": h,
        "low": low,
        "close": c,
        "oi_usd": oi_usd,
        "funding_avg": funding_avg,
        "funding_minutes": funding_minutes,
        "account_ls_last": account_ls_last,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
    }


def make_candle_only_bar(
    offset_hours: int,
    *,
    low: float,
    high: float | None = None,
    close: float | None = None,
) -> dict:
    """Mimics feature_hourly candle-only rows where liq cols are 0.0 NOT NULL."""
    return make_bar(
        offset_hours,
        low=low,
        high=high,
        close=close,
        oi_usd=None,
        funding_avg=None,
        funding_minutes=0,
        account_ls_last=None,
        long_liq_usd=0.0,
        short_liq_usd=0.0,
    )


def test_classify_f1_waterfall_and_coin_oi_metrics():
    bars = [
        make_bar(0, low=95, high=105, close=100, oi_usd=100_000),
        make_bar(1, low=88, high=94, close=89, funding_avg=0.0002),
        make_bar(2, low=78, high=88, close=80, funding_avg=0.0004),
        make_bar(3, low=65, high=77, close=65, oi_usd=78_000, funding_avg=0.0002),
    ]
    res = classify_fall(
        bars,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 3 * HOUR,
        low_price=65.0,
    )
    assert res is not None
    assert res.fall_type == "f1_waterfall"
    assert res.fall_type_basis == "full"
    assert set(res.fall_metrics) == EXPECTED_METRIC_KEYS
    assert res.fall_metrics["bounces_ge8"] == 0
    assert res.fall_metrics["squeeze_bounces"] == 0
    assert res.fall_metrics["max_bounce_pct"] is None
    assert res.fall_metrics["leg1_depth_pct"] == pytest.approx(35.0)
    assert res.fall_metrics["leg1_hours"] == 3.0
    # Coin OI: top = 100000/100 = 1000, low = 78000/65 = 1200 -> +20% (not USD -22%!)
    assert res.fall_metrics["oi_chg_pct"] == pytest.approx(20.0)
    # Weighted funding avg = (2 + 4 + 2) / 3 = 2.67 bps
    assert res.fall_metrics["fall_funding_bps"] == pytest.approx(2.67)
    # Short carry = (0.0002 + 0.0004 + 0.0002) / 8 * 100 = +0.01%
    assert res.fall_metrics["short_carry_pct"] == pytest.approx(0.01)


def test_classify_f2_stairstep_by_duration_and_by_nonsqueeze_bounce():
    # Case A: >= 25% depth and > 24h without bounces -> F2
    bars_slow = [make_bar(0, low=98, high=100, close=100)] + [
        make_bar(h, low=100.0 - h, high=100.5 - h, close=100.0 - h)
        for h in range(1, 31)
    ]
    res_slow = classify_fall(
        bars_slow,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 30 * HOUR,
        low_price=70.0,
    )
    assert res_slow is not None
    assert res_slow.fall_type == "f2_stairstep"

    # Case B: >= 30% depth and <= 24h, WITH an 11% non-squeeze bounce -> F2 (not F1)
    bars_bounce = [
        make_bar(0, low=98, high=100, close=100),
        make_bar(1, low=80, high=90, close=82, account_ls_last=1.2),
        make_bar(
            2,
            low=82,
            high=89,
            close=88,
            short_liq_usd=10,
            long_liq_usd=500,
            funding_avg=0.0002,
            account_ls_last=1.3,
        ),
        make_bar(3, low=65, high=84, close=66),
    ]
    res_bounce = classify_fall(
        bars_bounce,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 3 * HOUR,
        low_price=65.0,
    )
    assert res_bounce is not None
    assert res_bounce.fall_type == "f2_stairstep"
    assert res_bounce.fall_metrics["bounces_ge8"] == 1
    assert res_bounce.fall_metrics["squeeze_bounces"] == 0
    assert res_bounce.fall_metrics["max_bounce_pct"] == pytest.approx(11.25)
    assert res_bounce.fall_metrics["leg1_hours"] == 1.0


def test_classify_f3_squeeze_bounce_and_precedence_over_f1_f2():
    # Deep fast drop (<=24h, >=30%) that ALSO has a >=15% squeeze bounce -> F3 wins.
    bars = [
        make_bar(0, low=98, high=100, close=100),
        make_bar(1, low=75, high=90, close=76, account_ls_last=1.5),
        make_bar(
            2,
            low=77,
            high=88,
            close=87,
            short_liq_usd=5000,
            long_liq_usd=400,
            funding_avg=-0.0008,  # -8 bps < -5 bps
            account_ls_last=1.4,
        ),
        make_bar(3, low=60, high=85, close=61),
    ]
    res = classify_fall(
        bars,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 3 * HOUR,
        low_price=60.0,
    )
    assert res is not None
    assert res.fall_type == "f3_squeeze_bounce"
    assert res.fall_type_basis == "full"
    assert res.fall_metrics["bounces_ge8"] == 1
    assert res.fall_metrics["squeeze_bounces"] == 1
    assert res.fall_metrics["max_bounce_pct"] == pytest.approx(17.33)


def test_classify_f4_sideways_and_f5_other():
    # F4: depth < 25% and hrs >= 48
    bars_f4 = [make_bar(0, low=98, high=100, close=100)] + [
        make_bar(h, low=100.0 - 0.35 * h, high=100.2 - 0.35 * h, close=100.0 - 0.35 * h)
        for h in range(1, 51)
    ]
    res_f4 = classify_fall(
        bars_f4,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 50 * HOUR,
        low_price=82.5,
    )
    assert res_f4 is not None
    assert res_f4.fall_type == "f4_sideways"

    # F5: depth < 25% and hrs < 48 (fast shallow pullback)
    bars_f5 = [
        make_bar(0, low=98, high=100, close=100),
        make_bar(1, low=90, high=95, close=91),
        make_bar(2, low=82, high=89, close=83),
    ]
    res_f5 = classify_fall(
        bars_f5,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 2 * HOUR,
        low_price=82.0,
    )
    assert res_f5 is not None
    assert res_f5.fall_type == "f5_other"


def test_bounce_window_strictly_trough_to_peak_excludes_subsequent_drop():
    # Regression for Advisor must-fix 2:
    # 1) Bounce peak at h=2 has long_liq > short_liq and positive funding (NOT squeeze).
    #    Drop bars at h=3..4 before breaking trough at h=5 have huge short_liq + -10 bps
    #    funding. Because squeeze is evaluated strictly on (trough_h, b_high_h], this
    #    MUST NOT be classified as F3!
    bars_not_squeeze = [
        make_bar(0, low=98, high=100, close=100),
        make_bar(1, low=70, high=95, close=71, account_ls_last=1.3),
        make_bar(
            2,
            low=72,
            high=84,  # +20% bounce peak
            close=83,
            short_liq_usd=100,
            long_liq_usd=1500,
            funding_avg=0.0003,
            account_ls_last=1.4,
        ),
        make_bar(
            3,
            low=75,
            high=80,  # post-peak drop bar (must be excluded from bounce window)
            close=76,
            short_liq_usd=50_000,
            long_liq_usd=10,
            funding_avg=-0.0012,
            account_ls_last=0.8,
        ),
        make_bar(
            4,
            low=71,
            high=76,  # still above trough 70, post-peak
            close=72,
            short_liq_usd=50_000,
            long_liq_usd=10,
            funding_avg=-0.0012,
            account_ls_last=0.7,
        ),
        make_bar(5, low=60, high=71, close=61),
    ]
    res1 = classify_fall(
        bars_not_squeeze,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 5 * HOUR,
        low_price=60.0,
    )
    assert res1 is not None
    assert res1.fall_type == "f2_stairstep"
    assert res1.fall_metrics["squeeze_bounces"] == 0

    # 2) Inverse: true squeeze during (trough_h, b_high_h], then massive long_liq on
    #    post-peak drop bars -> MUST STILL be classified as F3!
    bars_true_squeeze = [
        make_bar(0, low=98, high=100, close=100),
        make_bar(1, low=70, high=95, close=71, account_ls_last=1.5),
        make_bar(
            2,
            low=72,
            high=84,  # +20% bounce peak
            close=83,
            short_liq_usd=4000,
            long_liq_usd=300,
            funding_avg=0.0001,
            account_ls_last=1.2,  # LS dropped vs trough 1.5
        ),
        make_bar(
            3,
            low=74,
            high=80,  # post-peak drop with massive long liqs & LS rising back
            close=75,
            short_liq_usd=0,
            long_liq_usd=90_000,
            funding_avg=0.0010,
            account_ls_last=1.9,
        ),
        make_bar(4, low=60, high=74, close=61),
    ]
    res2 = classify_fall(
        bars_true_squeeze,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 4 * HOUR,
        low_price=60.0,
    )
    assert res2 is not None
    assert res2.fall_type == "f3_squeeze_bounce"
    assert res2.fall_metrics["squeeze_bounces"] == 1


def test_dynamic_price_only_fallback_skips_f3():
    # Only 1 of 4 fall bars (25% < 50%) has feature data -> price_only.
    # Even though bar 2 has a >=15% bounce with squeeze data, F3 must be skipped.
    bars = [
        make_candle_only_bar(0, low=98, high=100, close=100),
        make_candle_only_bar(1, low=70, high=92, close=71),
        make_bar(
            2,
            low=72,
            high=84,  # +20% bounce
            close=83,
            short_liq_usd=9000,
            long_liq_usd=100,
            funding_avg=-0.0010,
            account_ls_last=0.9,
        ),
        make_candle_only_bar(3, low=68, high=80, close=69),
        make_candle_only_bar(4, low=60, high=68, close=61),
    ]
    res = classify_fall(
        bars,
        extreme_at=T0,
        extreme_price=100.0,
        low_at=T0 + 4 * HOUR,
        low_price=60.0,
    )
    assert res is not None
    assert res.fall_type_basis == "price_only"
    assert res.fall_type == "f2_stairstep"
    assert res.fall_metrics["squeeze_bounces"] is None
    assert res.fall_metrics["bounces_ge8"] == 1


def test_skip_when_low_at_missing_or_not_after_extreme_at():
    bars = [make_bar(0, low=98, high=100, close=100)]
    assert (
        classify_fall(
            bars, extreme_at=T0, extreme_price=100.0, low_at=None, low_price=70.0
        )
        is None
    )
    assert (
        classify_fall(
            bars, extreme_at=T0, extreme_price=100.0, low_at=T0, low_price=70.0
        )
        is None
    )
    assert (
        classify_fall(
            bars,
            extreme_at=T0,
            extreme_price=100.0,
            low_at=T0 - HOUR,
            low_price=70.0,
        )
        is None
    )
    assert (
        classify_fall(
            [],
            extreme_at=T0,
            extreme_price=100.0,
            low_at=T0 + 3 * HOUR,
            low_price=70.0,
        )
        is None
    )


def test_select_cycle_s_t_deterministic_priority_and_tiebreakers():
    t_early = T0 - 5 * HOUR
    t_exact = T0
    t_future = T0 + 2 * HOUR
    events = [
        # Rise candidates: s2_rocket beats s1_slow even if s1_slow is newer
        {"id": 10, "kind": "rise", "type": "s4_build", "first_at": T0 - 4 * HOUR},
        {"id": 11, "kind": "rise", "type": "s1_slow", "first_at": T0 - 2 * HOUR},
        {"id": 12, "kind": "rise", "type": "s2_rocket", "first_at": T0 - 6 * HOUR},
        # Top candidates:
        # 1) ref_high_at > extreme_at must be ignored
        {
            "id": 20,
            "kind": "top",
            "type": "t1_blowoff",
            "ref_high_at": t_future,
            "first_at": t_future,
            "clear_reason": "cycle_end",
        },
        # 2) earlier ref_high_at has T1, exact ref_high_at has T3 broke -> exact wins!
        {
            "id": 21,
            "kind": "top",
            "type": "t1_blowoff",
            "ref_high_at": t_early,
            "first_at": t_early + HOUR,
            "clear_reason": "new_high",
        },
        {
            "id": 22,
            "kind": "top",
            "type": "t4_long_crowd",
            "ref_high_at": t_exact,
            "first_at": t_exact + HOUR,
            "clear_reason": "cycle_end",
        },
        {
            "id": 23,
            "kind": "top",
            "type": "t3_platform",
            "ref_high_at": t_exact,
            "first_at": t_exact + timedelta(minutes=30),
            "clear_reason": "broke",
        },
    ]
    rise, top, reason = select_cycle_s_t(events, extreme_at=t_exact)
    assert rise == "s2_rocket"
    assert top == "t3_platform"
    assert reason == "broke"

    # Without exact match, latest ref_high_at <= extreme_at wins
    rise2, top2, reason2 = select_cycle_s_t(
        [e for e in events if e.get("ref_high_at") != t_exact],
        extreme_at=t_exact,
    )
    assert rise2 == "s2_rocket"
    assert top2 == "t1_blowoff"
    assert reason2 == "new_high"


async def test_compute_and_store_fall_label_sets_timeout_and_skips_when_already_set():
    executed: list[tuple[str, tuple]] = []

    class FakeDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql, *args):
            executed.append((sql, args))
            return "30s"

        async def execute(self, sql, *args):
            executed.append((sql, args))
            return "UPDATE 1"

        async def fetch(self, sql, *args):
            executed.append((sql, args))
            return [
                make_bar(0, low=98, high=100, close=100),
                make_bar(1, low=80, high=90, close=82),
                make_bar(2, low=65, high=78, close=66),
            ]

    db = FakeDB()
    # Skip open cycles and already-labeled cycles
    assert (
        await compute_and_store_fall_label(
            db, {"id": 1, "symbol": "AAA-USDT-SWAP", "status": "open"}
        )
        is None
    )
    assert (
        await compute_and_store_fall_label(
            db,
            {
                "id": 1,
                "symbol": "AAA-USDT-SWAP",
                "status": "complete",
                "fall_type": "f1_waterfall",
            },
        )
        is None
    )
    assert executed == []

    res = await compute_and_store_fall_label(
        db,
        {
            "id": 7,
            "symbol": "AAA-USDT-SWAP",
            "status": "complete",
            "fall_type": None,
            "extreme_at": T0,
            "extreme_price": 100.0,
            "low_at": T0 + 2 * HOUR,
            "low_price": 65.0,
        },
    )
    assert res is not None
    assert res.fall_type == "f1_waterfall"
    sqls = [sql for sql, _ in executed]
    assert FALL_TIMEOUT_SQL in sqls
    assert FORCE_CUSTOM_PLAN_SQL in sqls
    assert any("set_config('statement_timeout'" in sql for sql in sqls)


def test_migration_mirrored_verbatim_in_init_db():
    migration = (SCRIPTS / "migrate_fall_labels.sql").read_text()
    rollback = (SCRIPTS / "rollback_fall_labels.sql").read_text()
    init_db = (SCRIPTS / "init_db.sql").read_text()
    assert migration.strip() in init_db
    assert "lock_timeout = '2s'" in migration
    assert "DROP COLUMN IF EXISTS fall_type" in rollback
    assert "DROP COLUMN IF EXISTS fall_type_basis" in rollback
    assert "DROP COLUMN IF EXISTS fall_metrics" in rollback


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "fall_labels_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("market_features_1m", "feature_hourly"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING INDEXES)"
            )
        for name in (
            "migrate_case_library.sql",
            "migrate_case_analysis.sql",
            "migrate_cycle_library.sql",
            "migrate_complete_cycles.sql",
            "migrate_cycle_matches.sql",
            "migrate_cycle_type_events.sql",
            "migrate_fall_labels.sql",
            "migrate_st_labels.sql",
        ):
            await conn.execute((SCRIPTS / name).read_text())
        yield conn
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def _insert_hourly(db, symbol: str, bars: list[dict]):
    await db.executemany(
        """INSERT INTO feature_hourly
           (symbol, hour, open, high, low, close, volume_usd, oi_usd,
            funding_avg, account_ls_last, long_liq_usd, short_liq_usd,
            minutes, final_minutes, trade_minutes, oi_minutes,
            funding_minutes, basis_minutes, obi_minutes)
           VALUES ($1,$2,$3,$4,$5,$6,10000,$7,$8,$9,$10,$11,
                   60,60,60,60,$12,0,0)""",
        [
            (
                symbol,
                b["hour"],
                b["close"],
                b["high"],
                b["low"],
                b["close"],
                b["oi_usd"],
                b["funding_avg"],
                b["account_ls_last"],
                b["long_liq_usd"],
                b["short_liq_usd"],
                b["funding_minutes"],
            )
            for b in bars
        ],
    )


async def test_finish_snapshot_backfill_and_api_stf_integration(db):
    sym_a = "FALLA-USDT-SWAP"
    sym_b = "FALLB-USDT-SWAP"
    # sym_a: F1 waterfall (full) — computed by finish_snapshot
    bars_a = [
        make_bar(0, low=98, high=100, close=100, oi_usd=100_000),
        make_bar(1, low=82, high=94, close=84, oi_usd=90_000, funding_avg=0.0002),
        make_bar(2, low=65, high=80, close=66, oi_usd=79_200, funding_avg=0.0002),
    ]
    # sym_b: F2 stairstep (price_only) — left NULL initially, filled by backfill script
    bars_b = [
        make_candle_only_bar(0, low=98, high=100, close=100),
        make_candle_only_bar(1, low=75, high=90, close=76),
        make_candle_only_bar(2, low=76, high=85, close=84),  # +13.3% bounce
        make_candle_only_bar(3, low=62, high=80, close=63),
    ]
    await _insert_hourly(db, sym_a, bars_a)
    await _insert_hourly(db, sym_b, bars_b)

    row_a = await db.fetchrow(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, sources)
           VALUES ($1, 'up', 'multi', 'complete', $2, 60, $2, $3, 100, $4, 65,
                   $4, 'round_trip', 0.667, 35, 10, 2, ARRAY['detector'])
           RETURNING *""",
        sym_a,
        T0 - 10 * HOUR,
        T0,
        T0 + 2 * HOUR,
    )
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, sources)
           VALUES ($1, 'up', 'multi', 'complete', $2, 60, $2, $3, 100, $4, 62,
                   $4, 'round_trip', 0.667, 38, 10, 3, ARRAY['detector'])""",
        sym_b,
        T0 - 10 * HOUR,
        T0,
        T0 + 3 * HOUR,
    )

    # finish_snapshot populates fall_type on sym_a when NULL
    await finish_snapshot(db, row_a, T0 + 10 * HOUR)
    stored_a = await db.fetchrow(
        "SELECT fall_type, fall_type_basis, fall_metrics FROM library_cycles "
        "WHERE id=$1",
        row_a["id"],
    )
    assert stored_a["fall_type"] == "f1_waterfall"
    assert stored_a["fall_type_basis"] == "full"
    assert set(json.loads(stored_a["fall_metrics"])) == EXPECTED_METRIC_KEYS

    # Backfill dry-run classifies sym_b without writing
    dry = await backfill_fall_labels(db, apply=False, sleep_seconds=0)
    assert dry["scanned"] == 1
    assert dry["updated"] == 0
    assert dry["by_fall_type"]["f2_stairstep"] == 1
    assert dry["by_basis"]["price_only"] == 1

    # Backfill apply writes sym_b; second apply is idempotent (0 scanned)
    applied = await backfill_fall_labels(db, apply=True, sleep_seconds=0)
    assert applied["updated"] == 1
    second = await backfill_fall_labels(db, apply=True, sleep_seconds=0)
    assert second["scanned"] == 0
    assert second["updated"] == 0

    # Seed cycle_type_events for sym_a with multi-event S & T
    await db.executemany(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at, ref_high,
            ref_high_at, entry_bar_time, clear_reason)
           VALUES ($1,$2,$3,$4,$5,100,100,$6,$5,$7)""",
        [
            (sym_a, row_a["id"], "rise", "s4_build", T0 - 4 * HOUR, T0, "cycle_end"),
            (sym_a, row_a["id"], "rise", "s1_slow", T0 - 3 * HOUR, T0, "cycle_end"),
            (
                sym_a,
                row_a["id"],
                "top",
                "t1_blowoff",
                T0 - 2 * HOUR,
                T0 - 2 * HOUR,
                "new_high",
            ),
            (
                sym_a,
                row_a["id"],
                "top",
                "t3_platform",
                T0 + HOUR,
                T0,
                "broke",
            ),
            (
                sym_a,
                row_a["id"],
                "top",
                "t4_long_crowd",
                T0 + HOUR,
                T0,
                "cycle_end",
            ),
        ],
    )

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        all_resp = (await client.get("/api/library/cycles")).json()
        assert all_resp["total"] == 2
        by_sym = {item["symbol"]: item for item in all_resp["cycles"]}
        assert by_sym[sym_a]["fall_type"] == "f1_waterfall"
        assert by_sym[sym_a]["fall_type_basis"] == "full"
        assert by_sym[sym_a]["rise_type"] == "s1_slow"
        assert by_sym[sym_a]["top_type"] == "t3_platform"
        assert by_sym[sym_a]["top_clear_reason"] == "broke"
        assert isinstance(by_sym[sym_a]["fall_metrics"], dict)

        assert by_sym[sym_b]["fall_type"] == "f2_stairstep"
        assert by_sym[sym_b]["fall_type_basis"] == "price_only"
        assert by_sym[sym_b]["rise_type"] is None
        assert by_sym[sym_b]["top_type"] is None

        resp = await client.get(
            "/api/library/cycles",
            params={"fall_type": "f2_stairstep"},
        )
        filtered = resp.json()
        assert filtered["total"] == 1
        assert filtered["cycles"][0]["symbol"] == sym_b

        detail = (await client.get(f"/api/library/cycles/{row_a['id']}")).json()
        assert detail["fall_type"] == "f1_waterfall"
        assert detail["rise_type"] == "s1_slow"
        assert detail["top_type"] == "t3_platform"
        assert detail["top_clear_reason"] == "broke"
        assert set(detail["fall_metrics"]) == EXPECTED_METRIC_KEYS

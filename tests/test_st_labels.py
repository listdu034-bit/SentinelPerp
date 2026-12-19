"""Tests for hindsight S/T labels, rules registry, backfill, filters, and API."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db, get_redis
from backend.api.routes.library_cycles import router
from backend.features.hourly import HOUR
from backend.library.cycles import finish_snapshot
from backend.library.rules_registry import (
    FALL_RULES,
    FORWARD_BADGE,
    HINDSIGHT_BADGE,
    LIBRARY_RULES_CACHE_KEY,
    LIBRARY_RULES_CACHE_TTL,
    RISE_RULES,
    RULES_BANNER,
    TOP_RULES,
    summarize_slot_x2_by_source,
)
from backend.library.st_labels import (
    FORCE_CUSTOM_PLAN_SQL,
    ST_HOURLY_SQL,
    ST_TIMEOUT_SQL,
    classify_st,
    compute_and_store_st_labels,
)
from scripts.backfill_st_labels import backfill_st_labels

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
T_START = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)


def _bar(
    hour: datetime,
    *,
    high: float = 100.0,
    low: float = 95.0,
    close: float = 98.0,
    volume_usd: float = 10_000.0,
    oi_usd: float | None = 100_000.0,
    funding_avg: float | None = 0.0001,
    funding_minutes: int = 60,
    account_ls_last: float | None = 1.1,
    long_liq_usd: float = 100.0,
    short_liq_usd: float = 100.0,
) -> dict:
    return {
        "hour": hour,
        "high": high,
        "low": low,
        "close": close,
        "volume_usd": volume_usd,
        "oi_usd": oi_usd,
        "funding_avg": funding_avg,
        "funding_minutes": funding_minutes,
        "account_ls_last": account_ls_last,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
    }


def _p0_bars(
    start_at: datetime,
    *,
    count: int = 120,
    volume_usd: float = 10_000.0,
    ls_last: float | None = 1.15,
) -> list[dict]:
    return [
        _bar(
            start_at - (count - idx) * HOUR,
            volume_usd=volume_usd,
            account_ls_last=ls_last,
        )
        for idx in range(count)
    ]


def _default_after_bars(
    top_at: datetime,
    *,
    top_price: float = 200.0,
    a1_low: float = 194.0,
    a2_low: float = 194.0,
    oi_coin_a12: float = 1200.0,
    oi_coin_a2: float = 800.0,
    funding_avg: float = 0.0001,
    long_liq_usd: float = 100.0,
    short_liq_usd: float = 100.0,
) -> list[dict]:
    bars: list[dict] = []
    for h in range(1, 25):
        close = a1_low if h < 7 else a2_low
        oi_coin = oi_coin_a12 if h < 13 else oi_coin_a2
        bars.append(
            _bar(
                top_at + h * HOUR,
                high=top_price * 0.98,
                low=close,
                close=close,
                oi_usd=oi_coin * close,
                funding_avg=funding_avg,
                funding_minutes=60,
                account_ls_last=1.1,
                long_liq_usd=long_liq_usd,
                short_liq_usd=short_liq_usd,
            )
        )
    return bars


def test_classify_st_all_rise_types_and_precedence():
    # S1 slow squeeze (> 6h, funding_sq, ls_min < 1.0 via P0 ls_start, coin OI >= +30%,
    # short_liq > long_liq)
    top_at = T_START + 10 * HOUR
    bars_s1 = [
        *_p0_bars(T_START, ls_last=0.85),
        _bar(
            T_START,
            close=100.0,
            high=105.0,
            low=99.0,
            oi_usd=100_000.0,  # 1000 coins
            funding_avg=-0.0008,
            account_ls_last=1.05,
            short_liq_usd=5000.0,
            long_liq_usd=500.0,
        ),
        _bar(
            top_at,
            close=180.0,
            high=185.0,
            low=175.0,
            oi_usd=270_000.0,  # 1500 coins -> +50% coin OI
            funding_avg=-0.0007,
            account_ls_last=1.02,
            short_liq_usd=8000.0,
            long_liq_usd=500.0,
        ),
        *_default_after_bars(top_at, top_price=185.0, a1_low=180.0, a2_low=180.0),
    ]
    res_s1 = classify_st(
        bars_s1,
        symbol="S1-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=185.0,
    )
    assert res_s1 is not None
    assert res_s1.st_type_basis == "full"
    assert res_s1.rise_type == "s1_slow"

    # S2 rocket (<= 6h, rise >= 30%, short_liq > long_liq, coin OI < +15%, funding_sq)
    # Also verify S2 takes precedence over S3 when ls_min >= 1.0 and funding_sq is True.
    top_s2 = T_START + 4 * HOUR
    bars_s2 = [
        *_p0_bars(T_START, ls_last=1.2),
        _bar(
            T_START,
            close=100.0,
            oi_usd=100_000.0,  # 1000 coins
            funding_avg=-0.0009,
            account_ls_last=1.25,
            short_liq_usd=9000.0,
            long_liq_usd=1000.0,
        ),
        _bar(
            top_s2,
            close=150.0,
            high=150.0,
            low=145.0,
            oi_usd=157_500.0,  # 1050 coins -> +5% coin OI (USD OI +57.5%!)
            funding_avg=-0.0008,
            account_ls_last=1.1,
            short_liq_usd=6000.0,
            long_liq_usd=500.0,
        ),
        *_default_after_bars(top_s2, top_price=150.0, a1_low=146.0, a2_low=146.0),
    ]
    res_s2 = classify_st(
        bars_s2,
        symbol="S2-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_s2,
        extreme_price=150.0,
    )
    assert res_s2 is not None
    assert res_s2.rise_type == "s2_rocket"

    # S3 retail_long (funding_sq, ls_min >= 1.0, hours_up > 6 so not rocket)
    bars_s3 = [
        *_p0_bars(T_START, ls_last=1.3),
        _bar(
            T_START,
            close=100.0,
            oi_usd=100_000.0,
            funding_avg=-0.0009,
            account_ls_last=1.2,
            short_liq_usd=100.0,
            long_liq_usd=100.0,
        ),
        _bar(
            top_at,
            close=150.0,
            high=150.0,
            low=145.0,
            oi_usd=150_000.0,
            funding_avg=-0.0007,
            account_ls_last=1.4,
            short_liq_usd=100.0,
            long_liq_usd=100.0,
        ),
        *_default_after_bars(top_at, top_price=150.0, a1_low=146.0, a2_low=146.0),
    ]
    res_s3 = classify_st(
        bars_s3,
        symbol="S3-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=150.0,
    )
    assert res_s3 is not None
    assert res_s3.rise_type == "s3_retail_long"

    # S4 build (not funding_sq, hours_up > 6, coin OI >= +15%)
    bars_s4 = [
        *_p0_bars(T_START, ls_last=1.1),
        _bar(T_START, close=100.0, oi_usd=100_000.0, funding_avg=0.0001),
        _bar(
            top_at,
            close=140.0,
            high=140.0,
            low=135.0,
            oi_usd=175_000.0,  # 1250 coins -> +25% coin OI
            funding_avg=0.0001,
        ),
        *_default_after_bars(top_at, top_price=140.0, a1_low=136.0, a2_low=136.0),
    ]
    res_s4 = classify_st(
        bars_s4,
        symbol="S4-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=140.0,
    )
    assert res_s4 is not None
    assert res_s4.rise_type == "s4_build"

    # S5 other (full basis, none of S1-S4)
    bars_s5 = [
        *_p0_bars(T_START, ls_last=1.1),
        _bar(T_START, close=100.0, oi_usd=100_000.0, funding_avg=0.0001),
        _bar(
            top_at,
            close=140.0,
            high=140.0,
            low=135.0,
            oi_usd=140_000.0,  # 1000 coins -> 0% coin OI
            funding_avg=0.0001,
        ),
        *_default_after_bars(top_at, top_price=140.0, a1_low=136.0, a2_low=136.0),
    ]
    res_s5 = classify_st(
        bars_s5,
        symbol="S5-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=140.0,
    )
    assert res_s5 is not None
    assert res_s5.st_type_basis == "full"
    assert res_s5.rise_type == "s5_other"


def test_classify_st_top_types_precedence_and_decision_24_fixes():
    top_at = T_START + 10 * HOUR
    p0 = _p0_bars(T_START, volume_usd=10_000.0, ls_last=1.1)
    start_bar = _bar(T_START, close=100.0, oi_usd=100_000.0, funding_avg=0.0001)

    # T1 blowoff (climax + wick) beats T2 even when post_short also holds.
    t1_bars = [
        *p0,
        start_bar,
        _bar(
            top_at,
            high=200.0,
            low=175.0,
            close=178.0,  # <= 0.90 * 200
            volume_usd=35_000.0,  # >= 3x P0
            oi_usd=178_000.0,  # 1000 coins
            funding_avg=0.0001,
            short_liq_usd=5000.0,
            long_liq_usd=1000.0,
        ),
        *_default_after_bars(
            top_at,
            top_price=200.0,
            a1_low=160.0,
            a2_low=150.0,
            oi_coin_a2=980.0,
            funding_avg=-0.0009,
        ),
    ]
    res_t1 = classify_st(
        t1_bars,
        symbol="T1-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert res_t1 is not None
    assert res_t1.top_type == "t1_blowoff"

    # Decision 24 Fix 1 (T2): requires min_low(A1+A2) < 0.85 * H.
    t_plain = _bar(
        top_at,
        high=200.0,
        low=190.0,
        close=195.0,
        volume_usd=15_000.0,
        oi_usd=195_000.0,  # 1000 coins
        funding_avg=0.0001,
        account_ls_last=1.0,
    )
    t2_pass = classify_st(
        [
            *p0,
            start_bar,
            t_plain,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=175.0,
                a2_low=168.0,  # < 0.85 * 200 = 170
                oi_coin_a2=950.0,  # -5% >= -10%
                funding_avg=-0.0008,
            ),
        ],
        symbol="T2P-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t2_pass is not None
    assert t2_pass.top_type == "t2_post_short"

    t2_blocked_by_low = classify_st(
        [
            *p0,
            start_bar,
            t_plain,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=175.0,
                a2_low=172.0,  # >= 0.85 * 200 -> NOT T2!
                oi_coin_a12=1200.0,
                oi_coin_a2=950.0,
                funding_avg=-0.0008,
            ),
        ],
        symbol="T2B-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t2_blocked_by_low is not None
    assert t2_blocked_by_low.top_type == "t5_other"

    # Decision 24 Fix 2 (T3): requires not climax AND coin oi_chg(T -> A12) <= +10%.
    t3_pass = classify_st(
        [
            *p0,
            start_bar,
            t_plain,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=185.0,
                a2_low=184.0,  # >= 0.90 * 200 = 180
                oi_coin_a12=1050.0,  # +5% <= +10%
            ),
        ],
        symbol="T3P-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t3_pass is not None
    assert t3_pass.top_type == "t3_platform"

    t3_blocked_by_oi = classify_st(
        [
            *p0,
            start_bar,
            t_plain,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=185.0,
                a2_low=184.0,
                oi_coin_a12=1150.0,  # +15% > +10% -> NOT T3!
            ),
        ],
        symbol="T3OI-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t3_blocked_by_oi is not None
    assert t3_blocked_by_oi.top_type == "t5_other"

    t_climax_no_wick = _bar(
        top_at,
        high=200.0,
        low=190.0,
        close=195.0,  # no wick (> 0.90 * H)
        volume_usd=35_000.0,  # climax
        oi_usd=195_000.0,
        funding_avg=0.0001,
        account_ls_last=1.0,
        short_liq_usd=5000.0,
        long_liq_usd=1000.0,
    )
    t3_blocked_by_climax = classify_st(
        [
            *p0,
            start_bar,
            t_climax_no_wick,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=185.0,
                a2_low=184.0,
                oi_coin_a12=1020.0,
            ),
        ],
        symbol="T3CL-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t3_blocked_by_climax is not None
    assert t3_blocked_by_climax.top_type == "t5_other"

    # Decision 24 Fix 3 (T4): strict long_liq > short_liq AND min_low <= 0.95 * H.
    t_crowd = _bar(
        top_at,
        high=200.0,
        low=190.0,
        close=196.0,
        volume_usd=15_000.0,
        oi_usd=196_000.0,
        funding_avg=0.0002,
        account_ls_last=1.35,
    )
    t4_pass = classify_st(
        [
            *p0,
            start_bar,
            t_crowd,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=186.0,
                a2_low=176.0,  # <= 0.95 * 200 and breaks T3 floor < 180
                oi_coin_a12=1200.0,
                long_liq_usd=500.0,
                short_liq_usd=100.0,
            ),
        ],
        symbol="T4P-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t4_pass is not None
    assert t4_pass.top_type == "t4_long_crowd"

    # Equal liquidations (0 == 0 or 500 == 500) must NOT match T4!
    t4_equal_liq = classify_st(
        [
            *p0,
            start_bar,
            t_crowd,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=186.0,
                a2_low=176.0,
                oi_coin_a12=1200.0,
                long_liq_usd=500.0,
                short_liq_usd=500.0,
            ),
        ],
        symbol="T4EQ-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t4_equal_liq is not None
    assert t4_equal_liq.top_type == "t5_other"

    # Low stays > 0.95 * H -> NOT T4!
    t4_no_pullback = classify_st(
        [
            *p0,
            start_bar,
            t_crowd,
            *_default_after_bars(
                top_at,
                top_price=200.0,
                a1_low=194.0,
                a2_low=193.0,  # > 190
                oi_coin_a12=1200.0,
                long_liq_usd=500.0,
                short_liq_usd=100.0,
            ),
        ],
        symbol="T4NP-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=200.0,
    )
    assert t4_no_pullback is not None
    assert t4_no_pullback.top_type == "t5_other"


def test_classify_st_insufficient_and_excluded_majors():
    top_at = T_START + 8 * HOUR

    # BTC/ETH excluded -> None
    for major in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
        assert (
            classify_st(
                _p0_bars(T_START),
                symbol=major,
                start_at=T_START,
                start_price=100.0,
                extreme_at=top_at,
                extreme_price=150.0,
            )
            is None
        )

    # P0 < 100 bars -> insufficient (NEVER S5/T5!)
    short_p0 = [
        *_p0_bars(T_START, count=99),
        _bar(T_START, close=100.0),
        _bar(top_at, close=150.0, high=150.0),
    ]
    res_p0 = classify_st(
        short_p0,
        symbol="SHORTP0-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=150.0,
    )
    assert res_p0 is not None
    assert res_p0.st_type_basis == "insufficient"
    assert res_p0.rise_type is None
    assert res_p0.top_type is None

    # Low feature coverage (< 50%) on rise -> insufficient
    candle_only_rise = [
        *_p0_bars(T_START, count=110),
        _bar(
            T_START,
            close=100.0,
            funding_avg=None,
            funding_minutes=0,
            account_ls_last=None,
            long_liq_usd=0.0,
            short_liq_usd=0.0,
        ),
        _bar(
            T_START + 4 * HOUR,
            close=120.0,
            funding_avg=None,
            funding_minutes=0,
            account_ls_last=None,
            long_liq_usd=0.0,
            short_liq_usd=0.0,
        ),
        _bar(top_at, close=150.0, high=150.0, funding_minutes=60),
    ]
    res_cov = classify_st(
        candle_only_rise,
        symbol="LOWCOV-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=150.0,
    )
    assert res_cov is not None
    assert res_cov.st_type_basis == "insufficient"
    assert res_cov.rise_type is None
    assert res_cov.top_type is None

    # Rise funding minutes < 30 -> insufficient
    low_fmin = [
        *_p0_bars(T_START, count=110),
        _bar(T_START, close=100.0, funding_minutes=10),
        _bar(top_at, close=150.0, high=150.0, funding_minutes=10),
    ]
    res_fmin = classify_st(
        low_fmin,
        symbol="LOWFMIN-USDT-SWAP",
        start_at=T_START,
        start_price=100.0,
        extreme_at=top_at,
        extreme_price=150.0,
    )
    assert res_fmin is not None
    assert res_fmin.st_type_basis == "insufficient"
    assert res_fmin.rise_type is None
    assert res_fmin.top_type is None


def test_zero_live_leakage_and_unified_registry_names():
    live_files = (
        "backend/opportunities/cycle_watch.py",
        "backend/opportunities/slots.py",
        "backend/opportunities/exit_signals.py",
        "backend/opportunities/chooser.py",
        "backend/opportunities/common.py",
        "backend/api/routes/desk.py",
    )
    for rel in live_files:
        text = (ROOT / rel).read_text()
        assert "st_labels" not in text, f"live file {rel} must not import st_labels"
        assert "st_type_basis" not in text, f"live file {rel} read st_type_basis"
        assert "library_cycles.rise_type" not in text
        assert "library_cycles.top_type" not in text

    assert [r["label"] for r in RISE_RULES] == [
        "S1 慢逼空",
        "S2 火箭拉升",
        "S3 负费率·散户偏多",
        "S4 加仓拉升",
        "S5 普通上涨",
    ]
    assert [r["label"] for r in TOP_RULES] == [
        "T1 爆空尖顶",
        "T2 顶后空头拥挤",
        "T3 平台派发",
        "T4 多头拥挤回落",
        "T5 其他/混合见顶",
    ]
    assert len(FALL_RULES) == 5
    expected_banner = (
        "规则处于前瞻验证期，候选池由 Jev 择优选单（≤2 笔），实盘自动交易未开启"
    )
    assert RULES_BANNER == expected_banner
    assert HINDSIGHT_BADGE == "事后归类 · 仅看结构，非下单依据"
    assert FORWARD_BADGE == "前瞻实测 · 2026-12-16 起"

    by_key = {r["key"]: r for r in TOP_RULES}
    assert by_key["t1_blowoff"]["forward_note"] == "做空回测未通过（仅作多单离场）"
    assert by_key["t3_platform"]["forward_note"] == "做空回测未通过（仅作多单离场）"


def test_summarize_slot_x2_by_source_excludes_pre_deploy():
    rows = [
        {
            "rule_sources": '["s1_slow"]',
            "x2_exit_reason": "pre_deploy",
            "x2_net": 0.99,
            "x2_alt_net": 0.0,
            "x2_filled_at": T_START,
        },
        {
            "rule_sources": ["s1_slow"],
            "x2_exit_reason": "top_exit",
            "x2_net": 0.08,
            "x2_alt_net": 0.02,
            "x2_filled_at": T_START,
        },
        {
            "rule_sources": ["s4_build"],
            "x2_exit_reason": "sl",
            "x2_net": -0.103,
            "x2_alt_net": -0.02,
            "x2_filled_at": T_START,
        },
        {
            "rule_sources": ["s4_build"],
            "x2_exit_reason": None,
            "x2_net": None,
            "x2_alt_net": None,
            "x2_filled_at": None,
        },
    ]
    summary = summarize_slot_x2_by_source(rows)
    assert summary["s1_slow"]["n"] == 1
    assert summary["s1_slow"]["win_rate"] == pytest.approx(1.0)
    assert summary["s1_slow"]["mean_net"] == pytest.approx(0.08)
    assert summary["s1_slow"]["mean_excess"] == pytest.approx(0.06)
    assert summary["s1_slow"]["sample_insufficient"] is True

    assert summary["s4_build"]["n"] == 1
    assert summary["s4_build"]["pending"] == 1
    assert summary["s4_build"]["win_rate"] == pytest.approx(0.0)
    assert summary["s4_build"]["mean_net"] == pytest.approx(-0.103)


def test_migration_mirrored_verbatim_rollback_and_sql_casts():
    migration = (SCRIPTS / "migrate_st_labels.sql").read_text()
    rollback = (SCRIPTS / "rollback_st_labels.sql").read_text()
    init_db = (SCRIPTS / "init_db.sql").read_text()
    assert migration.strip() in init_db
    assert "lock_timeout = '2s'" in migration
    assert "st_type_basis" in migration
    assert "DROP COLUMN IF EXISTS rise_type" in rollback
    assert "DROP COLUMN IF EXISTS top_type" in rollback
    assert "DROP COLUMN IF EXISTS st_type_basis" in rollback
    assert "$2::timestamptz - interval '7 days'" in ST_HOURLY_SQL
    assert "$3::timestamptz + interval '25 hours'" in ST_HOURLY_SQL


async def test_compute_and_store_st_labels_sets_timeout_and_custom_plan():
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
                *_p0_bars(T_START, count=110),
                _bar(T_START, close=100.0, oi_usd=100_000.0, funding_avg=0.0001),
                _bar(
                    T_START + 8 * HOUR,
                    close=140.0,
                    high=140.0,
                    oi_usd=175_000.0,
                    funding_avg=0.0001,
                ),
            ]

    res = await compute_and_store_st_labels(
        FakeDB(),
        {
            "id": 7,
            "symbol": "FAKE-USDT-SWAP",
            "status": "complete",
            "st_type_basis": None,
            "start_at": T_START,
            "start_price": 100.0,
            "extreme_at": T_START + 8 * HOUR,
            "extreme_price": 140.0,
        },
    )
    assert res is not None
    assert res.st_type_basis == "full"
    assert res.rise_type == "s4_build"
    sqls = [sql for sql, _ in executed]
    assert ST_TIMEOUT_SQL in sqls
    assert FORCE_CUSTOM_PLAN_SQL in sqls
    assert any("set_config('statement_timeout'" in sql for sql in sqls)


async def test_rules_route_order_and_redis_60s_cache(monkeypatch):
    paths = [route.path for route in router.routes]
    assert paths.index("/library/cycles/rules") < paths.index(
        "/library/cycles/{cycle_id}"
    )

    calls = 0
    sample_payload = {"banner": RULES_BANNER, "sections": []}

    async def fake_read_rules(_db):
        nonlocal calls
        calls += 1
        return sample_payload

    monkeypatch.setattr(
        "backend.api.routes.library_cycles.read_library_rules", fake_read_rules
    )

    store: dict[str, tuple[str, int]] = {}

    class FakeRedis:
        async def get(self, key):
            item = store.get(key)
            return item[0] if item else None

        async def set(self, key, val, ex=None):
            store[key] = (val, ex)

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    app.dependency_overrides[get_redis] = lambda: FakeRedis()

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r1 = await client.get("/api/library/cycles/rules")
        assert r1.status_code == 200
        assert r1.json() == sample_payload
        assert calls == 1
        assert store[LIBRARY_RULES_CACHE_KEY][1] == LIBRARY_RULES_CACHE_TTL

        r2 = await client.get("/api/library/cycles/rules")
        assert r2.status_code == 200
        assert r2.json() == sample_payload
        assert calls == 1


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "st_labels_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in (
            "market_features_1m",
            "feature_hourly",
            "pick_slot_events",
            "cycle_watch_rocket",
        ):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING IDENTITY INCLUDING INDEXES)"
            )
        for name in (
            "migrate_case_library.sql",
            "migrate_case_analysis.sql",
            "migrate_cycle_library.sql",
            "migrate_complete_cycles.sql",
            "migrate_cycle_matches.sql",
            "migrate_cycle_type_events.sql",
            "migrate_paper_short.sql",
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
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,
                   60,60,60,60,$13,0,0)""",
        [
            (
                symbol,
                b["hour"],
                b["close"],
                b["high"],
                b["low"],
                b["close"],
                b["volume_usd"],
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


async def test_finish_snapshot_backfill_rules_api_filters_and_rollback(db):
    top_at = T_START + 10 * HOUR
    low_at = top_at + 26 * HOUR
    sym_live = "STLIVE-USDT-SWAP"
    sym_hist = "STHIST-USDT-SWAP"
    sym_insuff = "STINS-USDT-SWAP"

    # sym_live: S1 + T1 in hindsight, computed by finish_snapshot; also has live event
    bars_live = [
        *_p0_bars(T_START, count=110, volume_usd=10_000.0, ls_last=0.85),
        _bar(
            T_START,
            close=100.0,
            high=102.0,
            low=99.0,
            oi_usd=100_000.0,
            funding_avg=-0.0008,
            account_ls_last=0.95,
            short_liq_usd=5000.0,
            long_liq_usd=500.0,
        ),
        _bar(
            top_at,
            close=178.0,
            high=200.0,
            low=175.0,
            volume_usd=35_000.0,
            oi_usd=267_000.0,  # 1500 coins -> +50%
            funding_avg=-0.0007,
            account_ls_last=0.98,
            short_liq_usd=8000.0,
            long_liq_usd=500.0,
        ),
        *_default_after_bars(top_at, top_price=200.0, a1_low=150.0, a2_low=120.0),
    ]
    # sym_hist: S4 + T4 in hindsight, filled via backfill_st_labels (no live events)
    bars_hist = [
        *_p0_bars(T_START, count=110, volume_usd=10_000.0, ls_last=1.1),
        _bar(T_START, close=100.0, oi_usd=100_000.0, funding_avg=0.0001),
        _bar(
            top_at,
            close=196.0,
            high=200.0,
            low=190.0,
            volume_usd=15_000.0,
            oi_usd=245_000.0,  # 1250 coins -> +25%
            funding_avg=0.0002,
            account_ls_last=1.35,
        ),
        *_default_after_bars(
            top_at,
            top_price=200.0,
            a1_low=185.0,
            a2_low=175.0,
            oi_coin_a12=1500.0,
            long_liq_usd=600.0,
            short_liq_usd=100.0,
        ),
    ]
    await _insert_hourly(db, sym_live, bars_live)
    await _insert_hourly(db, sym_hist, bars_hist)
    await _insert_hourly(db, sym_insuff, [_bar(top_at, close=150.0, high=150.0)])

    row_live = await db.fetchrow(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, fall_type, sources)
           VALUES ($1,'up','multi','complete',$2,100,$2,$3,200,$4,120,$4,
                   'round_trip',1.0,40,10,26,'f1_waterfall',ARRAY['detector'])
           RETURNING *""",
        sym_live,
        T_START,
        top_at,
        low_at,
    )
    row_hist = await db.fetchrow(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, fall_type, sources)
           VALUES ($1,'up','multi','complete',$2,100,$2,$3,200,$4,140,$4,
                   'settled',1.0,30,10,26,'f2_stairstep',ARRAY['detector'])
           RETURNING *""",
        sym_hist,
        T_START,
        top_at,
        low_at,
    )
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, sources)
           VALUES ($1,'up','multi','complete',$2,100,$2,$3,150,$4,100,$4,
                   'round_trip',0.5,33,10,26,ARRAY['detector'])""",
        sym_insuff,
        T_START,
        top_at,
        low_at,
    )
    # BTC major should be skipped by backfill and excluded from rules denominators.
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price, end_at, end_reason,
            move_pct, fall_pct, hours_up, hours_down, fall_type, sources)
           VALUES ('BTC-USDT-SWAP','up','multi','complete',$1,100,$1,$2,200,$3,140,
                   $3,'round_trip',1.0,30,10,26,'f1_waterfall',ARRAY['detector'])""",
        T_START,
        top_at,
        low_at,
    )

    # finish_snapshot populates hindsight S/T on row_live
    await finish_snapshot(db, row_live, low_at + 4 * HOUR)
    stored_live = await db.fetchrow(
        "SELECT rise_type, top_type, st_type_basis FROM library_cycles WHERE id=$1",
        row_live["id"],
    )
    assert stored_live["rise_type"] == "s1_slow"
    assert stored_live["top_type"] == "t1_blowoff"
    assert stored_live["st_type_basis"] == "full"

    # Backfill dry-run touches nothing; apply fills row_hist and sym_insuff
    dry = await backfill_st_labels(db, apply=False, sleep_seconds=0.0)
    assert dry["mode"] == "dry-run"
    assert dry["updated"] == 0
    assert dry["by_rise_type"]["s4_build"] == 1
    assert dry["by_top_type"]["t4_long_crowd"] == 1
    assert dry["by_basis"]["insufficient"] == 1

    applied = await backfill_st_labels(db, apply=True, sleep_seconds=0.0)
    assert applied["updated"] == 2
    again = await backfill_st_labels(db, apply=True, sleep_seconds=0.0)
    assert again["scanned"] == 0

    # Insert live events on row_live (S2 + T3 broke) to verify live-first precedence
    # plus forward tallies (cycle_type_events, pick_slot_events X2, rocket)
    await db.execute(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at, ref_high, ref_high_at,
            entry_bar_time, clear_reason, ret_24h, ret_72h, new_high_72h,
            censored, filled_at)
           VALUES ($1,$2,'rise','s2_rocket',$3,180,200,$4,$3,'cycle_end',
                   -0.05,-0.10,false,false,$5),
                  ($1,$2,'top','t3_platform',$3,180,200,$4,$3,'broke',
                   -0.04,-0.08,false,false,$5),
                  ($1,$2,'top','t4_long_crowd',$3,190,200,$4,$3,'cycle_end',
                   -0.06,-0.12,false,false,$5)""",
        sym_live,
        row_live["id"],
        top_at,
        top_at,
        low_at,
    )
    await db.execute(
        """UPDATE cycle_type_events
           SET short_filled_at = $1, short_exit_reason = 'time',
               short_net = 0.07, short_alt_net = 0.01, short_censored = false
           WHERE type = 't4_long_crowd'""",
        low_at,
    )
    await db.execute(
        """INSERT INTO pick_slot_events
           (symbol, direction, slot_index, entered_at, enter_reason, rule_tier,
            rule_sources, rule_tags, strength, snapshot, price_at_enter,
            entry_bar_time, x2_exit_reason, x2_net, x2_alt_net, x2_filled_at)
           VALUES ($1,'long',1,$2,'s1_slow',1,'["s1_slow"]'::jsonb,
                   '["S1 慢逼空"]'::jsonb,1.2,'{}'::jsonb,100,$2,
                   'top_exit',0.09,0.02,$3)""",
        sym_live,
        T_START,
        low_at,
    )
    now_utc = datetime.now(timezone.utc)
    await db.execute(
        """INSERT INTO cycle_watch_rocket
           (cycle_id, symbol, anchor_at, start_at, start_price, running_high,
            high_hour, rise_pct, hours_up, base30, blocked, status,
            x1_ret, x2_ret, rand_x1_ret, rand_x2_ret, scored_at)
           VALUES ($1,$2,$3,$4,100,160,$4,60,2,100,false,'scored',
                   0.12,0.08,0.01,0.01,$3)""",
        row_live["id"],
        sym_live,
        now_utc - timedelta(days=1),
        now_utc - timedelta(days=1, hours=3),
    )

    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_redis] = lambda: None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1. GET /api/library/cycles/rules
        rules_resp = await client.get("/api/library/cycles/rules")
        assert rules_resp.status_code == 200
        rules_data = rules_resp.json()
        assert rules_data["banner"] == RULES_BANNER
        assert rules_data["denominators"]["st_full"] == 2
        assert rules_data["denominators"]["st_insufficient"] == 1
        assert rules_data["denominators"]["fall_labeled"] == 2
        assert rules_data["denominators"]["excludes_majors"] is True

        sec_by_id = {s["id"]: s for s in rules_data["sections"]}
        assert list(sec_by_id) == ["rise", "top", "fall"]

        s1_card = next(r for r in sec_by_id["rise"]["rules"] if r["key"] == "s1_slow")
        assert s1_card["hindsight"]["n"] == 1
        assert s1_card["hindsight"]["share_pct"] == pytest.approx(50.0)
        assert s1_card["forward"]["slot_x2"]["n"] == 1
        assert s1_card["forward"]["slot_x2"]["mean_net"] == pytest.approx(0.09)
        assert s1_card["forward"]["sample_insufficient"] is True

        s2_card = next(r for r in sec_by_id["rise"]["rules"] if r["key"] == "s2_rocket")
        assert s2_card["forward"]["rocket"]["scored"] == 1
        assert s2_card["forward"]["rocket"]["mean_x1"] == pytest.approx(0.12)

        t4_card = next(
            r for r in sec_by_id["top"]["rules"] if r["key"] == "t4_long_crowd"
        )
        assert t4_card["hindsight"]["n"] == 1
        assert t4_card["forward"]["paper_short"][0]["n"] == 1
        assert t4_card["forward"]["paper_short"][0]["mean_net"] == pytest.approx(0.07)

        # 2. List filters (uniform hindsight denominator)
        by_s4 = (
            await client.get("/api/library/cycles", params={"rise_type": "s4_build"})
        ).json()
        assert by_s4["total"] == 1
        assert by_s4["cycles"][0]["symbol"] == sym_hist
        assert by_s4["cycles"][0]["rise_type_source"] == "hindsight"

        by_t1 = (
            await client.get("/api/library/cycles", params={"top_type": "t1_blowoff"})
        ).json()
        assert by_t1["total"] == 1
        assert by_t1["cycles"][0]["symbol"] == sym_live

        # 3. Detail: live-first on row_live, hindsight fallback on row_hist
        det_live = (await client.get(f"/api/library/cycles/{row_live['id']}")).json()
        assert det_live["rise_type"] == "s2_rocket"
        assert det_live["rise_type_source"] == "live"
        assert det_live["top_type"] == "t3_platform"
        assert det_live["top_type_source"] == "live"
        assert det_live["top_clear_reason"] == "broke"
        assert det_live["hindsight_rise_type"] == "s1_slow"
        assert det_live["hindsight_top_type"] == "t1_blowoff"

        det_hist = (await client.get(f"/api/library/cycles/{row_hist['id']}")).json()
        assert det_hist["rise_type"] == "s4_build"
        assert det_hist["rise_type_source"] == "hindsight"
        assert det_hist["top_type"] == "t4_long_crowd"
        assert det_hist["top_type_source"] == "hindsight"
        assert det_hist["top_clear_reason"] is None

    # 4. Rollback + re-migrate idempotence
    await db.execute((SCRIPTS / "rollback_st_labels.sql").read_text())
    await db.execute((SCRIPTS / "migrate_st_labels.sql").read_text())
    await db.execute((SCRIPTS / "migrate_st_labels.sql").read_text())

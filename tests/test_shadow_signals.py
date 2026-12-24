"""Unit and DB integration tests for S7 shadow signals (docs 75 + 76 + Signal C)."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import numpy as np
import pandas as pd
import pytest

from backend.config.settings import Settings
from backend.features.runtime import M2Runtime
from backend.opportunities import shadow_signals as ss

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
BAR15 = timedelta(minutes=15)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


# ---------------------------------------------------------------------------
# Pure unit tests (including direct pandas parity against research definitions)
# ---------------------------------------------------------------------------


def test_research_feature_parity_against_pandas():
    """Verify accL_q, p30, r7d, oi24, rng24, dv7 match cascade/ctx/squeeze2 pandas."""
    rng = np.random.default_rng(75)
    n_bars = 25 * 96  # 25 days of 15-min bars (> 20d min_periods for p30)
    idx = pd.date_range("2026-11-01 00:00:00+00:00", periods=n_bars, freq="15min")

    # Deterministic price path with a late breakout + ties in account_ls_ratio
    steps = rng.normal(0.0002, 0.008, size=n_bars)
    close = 100.0 * np.exp(np.cumsum(steps))
    close[-1] = float(np.max(close) * 1.02)
    high = close * (1.0 + np.abs(rng.normal(0.0, 0.005, size=n_bars)))
    low = close * (1.0 - np.abs(rng.normal(0.0, 0.005, size=n_bars)))
    oic = 10_000.0 * np.exp(np.cumsum(rng.normal(0.0, 0.004, size=n_bars)))
    # Quantize acc to introduce realistic ties
    acc = np.round(rng.uniform(0.6, 2.0, size=n_bars), 2)
    vol = rng.uniform(20_000.0, 40_000.0, size=n_bars)

    df = pd.DataFrame(
        {"c": close, "h": high, "l": low, "oic": oic, "acc": acc, "vol": vol},
        index=idx,
    )

    # Research pandas definitions:
    # - accL_q: cascade.py:16 / squeeze2.py:37
    pd_acc_q = df["acc"].rolling("7D", min_periods=200).rank(pct=True)
    # - p30: ctx.py:7,9
    pd_mn30 = df["c"].rolling(2880, min_periods=1920).min()
    pd_mx30 = df["c"].rolling(2880, min_periods=1920).max()
    pd_p30 = (df["c"] - pd_mn30) / (pd_mx30 - pd_mn30)
    # - r7d: ctx_check.py:6
    pd_r7d = df["c"] / df["c"].shift(672) - 1.0
    # - oi24: cascade.py:39 / squeeze2.py:23
    pd_oi24 = df["oic"] / df["oic"].shift(96) - 1.0
    # - rng24: cascade.py:17 / squeeze2.py:26 (on 15m bars = 96 bars)
    pd_rng24 = (df["h"].rolling(96).max() - df["l"].rolling(96).min()) / df["c"]
    # - dv7: cascade.py:18 / squeeze2.py:27 (median of trailing 7d 24h volume sums)
    pd_dv24 = df["vol"].rolling(96).sum()
    pd_dv7 = pd_dv24.rolling(672, min_periods=288).median()

    # Check multiple evaluation indices (early warm-up + mature tail)
    for pos in (100, 700, 1950, n_bars - 1):
        # accL_q over (tb - 7D, tb] = 672 bars
        win_acc = df["acc"].iloc[max(0, pos - 671) : pos + 1].tolist()
        got_acc_q = ss.compute_acc_rank_pct(win_acc, float(df["acc"].iloc[pos]))
        exp_acc_q = pd_acc_q.iloc[pos]
        if pd.isna(exp_acc_q):
            assert got_acc_q is None
        else:
            assert got_acc_q == pytest.approx(float(exp_acc_q), abs=1e-12)

        # p30 over trailing 2880 bars
        win_c = df["c"].iloc[max(0, pos - 2879) : pos + 1]
        got_p30 = ss.compute_p30(
            float(df["c"].iloc[pos]),
            float(win_c.min()),
            float(win_c.max()),
            len(win_c),
        )
        exp_p30 = pd_p30.iloc[pos]
        if pd.isna(exp_p30):
            assert got_p30 is None
        else:
            assert got_p30 == pytest.approx(float(exp_p30), abs=1e-12)

        # r7d
        c_7d = float(df["c"].iloc[pos - 672]) if pos >= 672 else None
        got_r7d = ss.compute_r7d(float(df["c"].iloc[pos]), c_7d)
        exp_r7d = pd_r7d.iloc[pos]
        if pd.isna(exp_r7d):
            assert got_r7d is None
        else:
            assert got_r7d == pytest.approx(float(exp_r7d), abs=1e-12)

        # oi24
        oic_24h = float(df["oic"].iloc[pos - 96]) if pos >= 96 else None
        got_oi24 = ss.compute_oi24(float(df["oic"].iloc[pos]), oic_24h)
        exp_oi24 = pd_oi24.iloc[pos]
        if pd.isna(exp_oi24):
            assert got_oi24 is None
        else:
            assert got_oi24 == pytest.approx(float(exp_oi24), abs=1e-12)

        # rng24
        if pos >= 95:
            win_h = df["h"].iloc[pos - 95 : pos + 1]
            win_l = df["l"].iloc[pos - 95 : pos + 1]
            got_rng24 = ss.compute_rng24(
                float(win_h.max()),
                float(win_l.min()),
                float(df["c"].iloc[pos]),
                96 * 15,
            )
            assert got_rng24 == pytest.approx(float(pd_rng24.iloc[pos]), abs=1e-12)

        # dv7
        if pos >= 767:
            vols_mins = [(float(v), 15) for v in df["vol"].iloc[pos - 767 : pos + 1]]
            got_dv7 = ss.compute_dv7_from_bars15(vols_mins)
            assert got_dv7 == pytest.approx(float(pd_dv7.iloc[pos]), rel=1e-12)


def test_signal_a_edges_and_classification():
    # First minute only
    assert ss.detect_signal_a_edges(0.029, 0.030) == [1]
    assert ss.detect_signal_a_edges(0.030, 0.045) == []  # already >= +3% at t-1
    assert ss.detect_signal_a_edges(-0.025, -0.031) == [-1]
    assert ss.detect_signal_a_edges(-0.031, -0.050) == []
    assert ss.detect_signal_a_edges(None, 0.035) == [1]
    assert ss.detect_signal_a_edges(0.01, None) == []

    # State classification at s = t - 15m
    assert ss.classify_signal_a_group(-0.51, 0.20, 0.031) == "short_keg"
    assert ss.classify_signal_a_group(-0.50, 0.20, 0.031) == "normal"  # strict < -0.5
    assert ss.classify_signal_a_group(-0.60, 0.21, 0.05) == "normal"
    assert ss.classify_signal_a_group(-0.60, 0.15, 0.03) == "normal"  # strict > 0.03
    assert ss.classify_signal_a_group(0.50, 0.85, 0.051) == "long_keg"
    assert ss.classify_signal_a_group(0.49, 0.90, 0.10) == "normal"
    assert ss.classify_signal_a_group(None, 0.10, 0.10) == "normal"


def test_signal_b_classification():
    # Crowded short at high + big 7d pump
    assert ss.classify_signal_b_group(0.85, 0.31, 0.20, -0.01) == "crowded"
    # Control: high + big 7d pump, neither crowded short nor crowded long
    assert ss.classify_signal_b_group(0.90, 0.45, 0.50, 0.05) == "control"
    assert ss.classify_signal_b_group(0.90, 0.45, 0.20, 0.0) == "control"  # frh not < 0
    assert (
        ss.classify_signal_b_group(0.90, 0.45, 0.85, 0.125) == "control"
    )  # frh not > 0.125
    # Crowded long excluded from both crowded and control
    assert ss.classify_signal_b_group(0.92, 0.50, 0.80, 0.126) is None
    # Below position or 7d pump threshold
    assert ss.classify_signal_b_group(0.849, 0.50, 0.10, -1.0) is None
    assert ss.classify_signal_b_group(0.95, 0.30, 0.10, -1.0) is None


def test_signal_c_edge_and_outcome():
    # r24h calculation & first-crossing >= +10% edge detection
    assert ss.compute_r24h(110.0, 100.0) == pytest.approx(0.10)
    assert ss.compute_r24h(110.0, 0.0) is None
    assert ss.compute_r24h(None, 100.0) is None
    assert ss.detect_signal_c_edge(0.099, 0.10) is True
    assert ss.detect_signal_c_edge(0.10, 0.14) is False  # already >= +10% at t-15m
    assert ss.detect_signal_c_edge(None, 0.12) is True
    assert ss.detect_signal_c_edge(0.05, 0.095) is False
    assert ss.detect_signal_c_edge(0.05, None) is False

    # 72h outcome: 24/48/72h returns + carry + max_rise_72h + max_dd_72h + 48h flags
    t = datetime(2026, 12, 20, 7, 50, tzinfo=UTC)
    entry_t = t + 2 * MINUTE  # 07:52; settlements at 08:00, 16:00, 00:00
    rows = []
    for k in range(4325):
        c, h, lo = 100.0, 100.5, 99.5
        if k == 30:
            c, h, lo = 115.0, 118.0, 100.0  # +18% before -10% in 48h
        elif k == 1439:
            c, h, lo = 108.0, 108.5, 107.5
        elif k == 2000:
            c, h, lo = 90.0, 92.0, 88.0  # -12% inside 48h -> dn10_48h=True
        elif k == 2879:
            c, h, lo = 95.0, 95.5, 94.5
        elif k == 3500:
            c, h, lo = 122.0, 125.0, 120.0  # new 72h high (+25%)
        elif k == 4000:
            c, h, lo = 84.0, 85.0, 82.0  # new 72h low (-18%)
        elif k == 4319:
            c, h, lo = 105.0, 105.5, 104.5
        rows.append(
            {
                "time": entry_t + k * MINUTE,
                "price_open": 100.0 if k == 0 else c,
                "price_high": h,
                "price_low": lo,
                "price_close": c,
                "funding_rate": -0.002,
                "funding_status": "VALID",
                "funding_interval_hours": 8,
            }
        )

    res = ss.compute_signal_c_outcome(t, rows)
    assert res is not None
    assert res["entry_price"] == 100.0
    assert res["p24h"] == pytest.approx(0.08)
    assert res["p48h"] == pytest.approx(-0.05)
    assert res["p72h"] == pytest.approx(0.05)
    assert res["carry24h"] == pytest.approx(0.006)
    assert res["carry48h"] == pytest.approx(0.012)
    assert res["carry72h"] == pytest.approx(0.018)
    assert res["tot24h"] == pytest.approx(0.08 + 0.006)
    assert res["tot48h"] == pytest.approx(-0.05 + 0.012)
    assert res["tot72h"] == pytest.approx(0.05 + 0.018)
    assert res["max_rise_72h"] == pytest.approx(0.25)
    assert res["max_dd_72h"] == pytest.approx(-0.18)
    assert res["outcome_meta"]["peak_to_trough_dd_72h"] == pytest.approx(
        82.0 / 125.0 - 1.0
    )
    assert res["dn10_48h"] is True
    assert res["missed_up10_48h"] is True


def test_status_gating_and_ffill_limits():
    t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    rows = [
        {
            "time": t0,
            "price_close": 100.0,
            "price_high": 101.0,
            "price_low": 99.0,
            "oi_usd": 500_000.0,
            "oi_status": "VALID",
            "account_ls_ratio": 0.9,
            "account_ls_status": "VALID",
            "funding_rate": -0.0004,
            "funding_status": "VALID",
            "funding_interval_hours": 4,
        },
        # Minute 1: invalid statuses must be ignored (and ffilled from minute 0)
        {
            "time": t0 + MINUTE,
            "price_close": 102.0,
            "price_high": None,
            "price_low": None,
            "oi_usd": 999_999.0,
            "oi_status": "STALE",
            "account_ls_ratio": 9.9,
            "account_ls_status": "MISSING",
            "funding_rate": 0.09,
            "funding_status": "INVALID",
            "funding_interval_hours": 4,
        },
    ]
    _, series = ss.extract_1m_grid(rows, t0, t0 + 12 * MINUTE)
    # Price ffills up to 5 mins past minute 1 (valid through index 6, None at index 7)
    assert series["c"][0] == 100.0
    assert series["c"][1] == 102.0
    assert series["h"][1] == 102.0  # fallback to c
    assert series["c"][6] == 102.0
    assert series["c"][7] is None
    # oic = 500_000 / 100 = 5000, ffills up to 10 mins (valid idx 10, None idx 11).
    assert series["oic"][0] == pytest.approx(5000.0)
    assert series["oic"][1] == pytest.approx(5000.0)
    assert series["oic"][10] == pytest.approx(5000.0)
    assert series["oic"][11] is None
    # acc ffills up to 10 mins from minute 0
    assert series["acc"][1] == pytest.approx(0.9)
    assert series["acc"][10] == pytest.approx(0.9)
    assert series["acc"][11] is None
    # frh = -0.0004 / 4 * 1e4 = -1.0 bps/h, ffills through index 12 (limit 600)
    assert series["frh"][0] == pytest.approx(-1.0)
    assert series["frh"][12] == pytest.approx(-1.0)


def test_signal_a_outcome_tp_sl_tie_and_carry_sign():
    t = datetime(2026, 12, 20, 7, 50, tzinfo=UTC)
    entry_t = t + 2 * MINUTE  # 07:52 -> settlement at 08:00 UTC (+8m) and 16:00 (+488m)

    def _make_bars(overrides: dict[int, dict]) -> list[dict]:
        out = []
        for k in range(1445):
            bar = {
                "time": entry_t + k * MINUTE,
                "price_open": 100.0,
                "price_high": 101.0,
                "price_low": 99.0,
                "price_close": 100.0,
                "funding_rate": -0.005,  # -50 bps per settlement
                "funding_status": "VALID",
                "funding_interval_hours": 8,
            }
            if k in overrides:
                bar.update(overrides[k])
            out.append(bar)
        return out

    # 1) Same-minute tie at k=10 (high=+11%, low=-6%): SL-first; 1 settlement at k=8.
    rows_tie = _make_bars(
        {
            0: {"price_open": 100.0},
            10: {"price_high": 111.0, "price_low": 94.0, "price_close": 100.0},
        }
    )
    res_tie = ss.compute_signal_a_outcome(t, 1, rows_tie)
    assert res_tie is not None
    assert res_tie["entry_price"] == 100.0
    assert res_tie["follow10"] is False
    assert res_tie["ret"] == pytest.approx(-0.05)
    assert res_tie["exit_minutes"] == 10
    # Long receives -(-0.005) = +0.005 at 08:00 ONLY (not 16:00!)
    assert res_tie["carry"] == pytest.approx(0.005)
    assert res_tie["net"] == pytest.approx(-0.05 + 0.005 - 0.003)
    assert res_tie["outcome_meta"]["settlements"] == 1

    # 2) Clean TP10 at k=5 (before 08:00 settlement at k=8) -> 0 settlements, carry=0.
    rows_fast_tp = _make_bars({5: {"price_high": 110.5, "price_low": 99.0}})
    res_tp = ss.compute_signal_a_outcome(t, 1, rows_fast_tp)
    assert res_tp is not None
    assert res_tp["follow10"] is True
    assert res_tp["follow5_4h"] is True
    assert res_tp["exit_minutes"] == 5
    assert res_tp["ret"] == pytest.approx(0.10)
    assert res_tp["carry"] == pytest.approx(0.0)
    assert res_tp["net"] == pytest.approx(0.10 - 0.003)

    # 3) Down push (side = -1): hits -10% at k=20 (after 08:00 settlement at k=8)
    #    Short PAYS negative funding: carry = -(-1) * (-0.005) = -0.005
    rows_dn = _make_bars({20: {"price_high": 101.0, "price_low": 89.5}})
    res_dn = ss.compute_signal_a_outcome(t, -1, rows_dn)
    assert res_dn is not None
    assert res_dn["follow10"] is True
    assert res_dn["ret"] == pytest.approx(0.10)
    assert res_dn["carry"] == pytest.approx(-0.005)
    assert res_dn["net"] == pytest.approx(0.10 - 0.005 - 0.003)


def test_signal_b_outcome_returns_carry_missed_upside_and_shadow_exits():
    t = datetime(2026, 12, 20, 7, 50, tzinfo=UTC)
    entry_t = t + 2 * MINUTE  # 07:52; settlements at 08:00, 16:00, 00:00, ...

    # Path:
    # - k=0..9: flat at 100
    # - k=10: spikes to high=112 (missed_up10 = True before any -10% drop!)
    # - k=20: dips to low=102.5 (~-8.48% from peak 112 -> hits 8% trail at 103.04,
    #         but NOT 15% trail at 112*0.85=95.20!)
    # - k=1439 (24h): close=92
    # - k=2000 (33h): low=85 (triggers dn10_48h AND 15% trail at 112*0.85=95.20)
    # - k=2879 (48h): close=86
    # - k=4319 (72h): close=80
    rows = []
    for k in range(4325):
        c = 100.0
        h = 100.5
        lo = 99.5
        if k == 10:
            c, h, lo = 111.0, 112.0, 100.0
        elif k == 20:
            c, h, lo = 103.0, 104.0, 102.5
        elif k == 1439:
            c, h, lo = 92.0, 93.0, 91.5
        elif k == 2000:
            c, h, lo = 86.0, 87.0, 85.0
        elif k == 2879:
            c, h, lo = 86.0, 87.0, 85.5
        elif k == 4319:
            c, h, lo = 80.0, 81.0, 79.5
        rows.append(
            {
                "time": entry_t + k * MINUTE,
                "price_open": 100.0 if k == 0 else c,
                "price_high": h,
                "price_low": lo,
                "price_close": c,
                "funding_rate": -0.002,  # long receives +0.002 per 8h settlement
                "funding_status": "VALID",
                "funding_interval_hours": 8,
            }
        )

    res = ss.compute_signal_b_outcome(t, rows)
    assert res is not None
    assert res["entry_price"] == 100.0
    assert res["p24h"] == pytest.approx(-0.08)
    assert res["p48h"] == pytest.approx(-0.14)
    assert res["p72h"] == pytest.approx(-0.20)
    # 3 settlements in 24h, 6 in 48h, 9 in 72h -> +0.006 / +0.012 / +0.018
    assert res["carry24h"] == pytest.approx(0.006)
    assert res["carry48h"] == pytest.approx(0.012)
    assert res["carry72h"] == pytest.approx(0.018)
    assert res["tot48h"] == pytest.approx(-0.14 + 0.012)
    assert res["dn10_48h"] is True
    assert res["missed_up10_48h"] is True
    # Shadow exits: (a) exit now=0; (b) 8% trail hit at k=20 (1 settlement at k=8).
    assert res["exit_now_tot"] == 0.0
    assert res["exit_trail8_tot"] == pytest.approx(112.0 * 0.92 / 100.0 - 1.0 + 0.002)
    # (c) 15% trail exited at k=1439 (lo=91.5 <= 112*0.85=95.20 -> 3 settlements:
    #     D0 08:00, 16:00; D1 00:00)
    assert res["exit_trail15_tot"] == pytest.approx(
        112.0 * 0.85 / 100.0 - 1.0 + 3 * 0.002
    )
    assert res["exit_trail8_tot"] > res["exit_trail15_tot"]


async def test_feature_flag_default_binance_only():
    bn_settings = Settings(_env_file=None, venue="binance")
    assert bn_settings.shadow_signals_enabled is True
    okx_settings = Settings(_env_file=None, venue="okx")

    rt_bn = M2Runtime(None, None, bn_settings)
    rt_okx = M2Runtime(None, None, okx_settings)
    try:
        rt_bn.start()
        rt_okx.start()
        assert "shadow_signals" in {j.id for j in rt_bn.scheduler.get_jobs()}
        assert "shadow_signals" not in {j.id for j in rt_okx.scheduler.get_jobs()}
    finally:
        await rt_bn.close()
        await rt_okx.close()


# ---------------------------------------------------------------------------
# DB integration tests (bn, public): universe, seed+append, A & B, dedupe,
# idempotency, outcome pass, and EXPLAIN plans
# ---------------------------------------------------------------------------


@pytest.fixture
async def shadow_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    try:
        await conn.execute("SET search_path TO bn, public")
        yield conn, symbols
    finally:
        await conn.execute("SET search_path TO bn, public")
        if symbols:
            await conn.execute(
                "DELETE FROM bn.shadow_signal_events WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM bn.shadow_bars15 WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM public.collection_modes WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


async def _insert_bn_symbol(
    conn,
    symbol: str,
    *,
    ratio_tier: str = "fast",
    funding_interval_hours: int = 8,
    now: datetime,
) -> None:
    bn_sym = symbol.replace("-USDT-SWAP", "USDT")
    await conn.execute(
        """
        INSERT INTO public.bn_symbols (
            symbol, binance_symbol, display_name, status, exchange_status,
            first_seen_at, last_seen_at, funding_interval_hours,
            ratio_tier, tier_since, updated_at
        ) VALUES (
            $1, $2, $1, 'active', 'TRADING',
            $3, $3, $4, $5, $3, $3
        )
        ON CONFLICT (symbol) DO UPDATE
        SET status = 'active',
            funding_interval_hours = EXCLUDED.funding_interval_hours,
            ratio_tier = EXCLUDED.ratio_tier
        """,
        symbol,
        bn_sym,
        now,
        funding_interval_hours,
        ratio_tier,
    )


async def test_db_shadow_signals_end_to_end_and_explain(shadow_db):
    conn, symbols = shadow_db
    tag = uuid4().hex[:6].upper()
    s_keg = f"SKEG{tag}-USDT-SWAP"
    s_top = f"STOP{tag}-USDT-SWAP"
    s_rise = f"SRIS{tag}-USDT-SWAP"
    s_co = f"SCON{tag}-USDT-SWAP"
    symbols.extend([s_keg, s_top, s_rise, s_co])

    mark = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    tb_now = mark - BAR15

    # BTC & ETH excluded by base; HYPE included (amendment); s_co excluded by mode.
    existing_fixed = {
        r["symbol"]
        for r in await conn.fetch(
            "SELECT symbol FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
            ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "HYPE-USDT-SWAP"],
        )
    }
    for fixed_sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP", "HYPE-USDT-SWAP"):
        await _insert_bn_symbol(conn, fixed_sym, now=mark)
        if fixed_sym not in existing_fixed:
            symbols.append(fixed_sym)
    await _insert_bn_symbol(
        conn, s_co, ratio_tier="fast", funding_interval_hours=8, now=mark
    )
    await _insert_bn_symbol(
        conn, s_keg, ratio_tier="fast", funding_interval_hours=4, now=mark
    )
    await _insert_bn_symbol(
        conn, s_top, ratio_tier="slow", funding_interval_hours=8, now=mark
    )
    await _insert_bn_symbol(
        conn, s_rise, ratio_tier="fast", funding_interval_hours=4, now=mark
    )
    await conn.execute(
        "INSERT INTO public.collection_modes (symbol, mode, valid_from) "
        "VALUES ($1, 'candles_only', $2)",
        s_co,
        mark - 40 * DAY,
    )

    # 1) Universe excludes ONLY BTC, ETH, and candles_only (HYPE is included)
    universe = await ss.load_active_universe(conn, mark)
    assert "BTC-USDT-SWAP" not in universe
    assert "ETH-USDT-SWAP" not in universe
    assert "HYPE-USDT-SWAP" in universe
    assert s_co not in universe
    assert s_keg in universe and universe[s_keg]["ratio_tier"] == "fast"
    assert s_top in universe and universe[s_top]["ratio_tier"] == "slow"
    assert s_rise in universe and universe[s_rise]["ratio_tier"] == "fast"

    # 2) Seed 22 days of 15-min bars in shadow_bars15 up to tb_now - 15m (leaving
    #    the last 15-min bar to be appended from bn.market_features_1m by sync_bars15).
    bar_rows: list[tuple] = []
    total_bars = 22 * 96 - 1  # up to tb_now - 15m
    start_tb = tb_now - (total_bars) * BAR15
    for i in range(total_bars):
        tb = start_tb + i * BAR15
        # s_keg: flat ~100, dv24 = 96 * 25_000 = $2.4M (>= $1M, < $5M),
        # acc ramps linearly 1.0..1.99 over 7d, then drops low at end; oic grows > +5%
        acc_k = 1.0 + (i % 100) * 0.01
        oic_k = 1000.0 if tb <= tb_now - 24 * HOUR else 1080.0
        bar_rows.append(
            (s_keg, tb, 100.0, 102.0, 98.0, 25_000.0, acc_k, -1.2, oic_k, 15)
        )
        # s_top: 7d ago at 100, climbs to 145 (r7d=+45%, p30=1.0, r24h~+5.4%<10%),
        # dv24=$6.24M (>=$5M), acc drops low at tail, frh = -0.3 (< 0).
        days_ago = (tb_now - tb).total_seconds() / 86400.0
        if days_ago >= 7.0:
            c_t = 100.0
        else:
            c_t = 100.0 + 45.0 * (1.0 - days_ago / 7.0)
        acc_t = 1.0 + (i % 100) * 0.01
        bar_rows.append(
            (s_top, tb, c_t, c_t * 1.02, c_t * 0.98, 65_000.0, acc_t, -0.3, 2000.0, 15)
        )
        # s_rise: low-liquidity coin (dv24 = 96 * 5_000 = $480k < $1M -> proves $1M
        # gate dropped, liq_1m=False, liq_5m=False). Flat at 100, then 109 at
        # tb_now - 15m (r24h_prev = +9% < +10%), crossing +11% at tb_now -> Signal C!
        # Also has short_keg state (frh=-1.25, acc_q<=0.20, oi24=+10%) -> a_state=True.
        c_r = 109.0 if i == total_bars - 1 else 100.0
        oic_r = 1000.0 if tb <= tb_now - 24 * HOUR else 1080.0
        bar_rows.append(
            (s_rise, tb, c_r, c_r * 1.01, c_r * 0.99, 5_000.0, acc_k, -1.25, oic_r, 15)
        )

    await conn.executemany(
        """
        INSERT INTO bn.shadow_bars15 (
            symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        bar_rows,
    )

    # 3) Insert final 1m rows over [mark - 45m, mark) in bn.market_features_1m:
    #    - s_keg: steady 100.0 until 11:55, where price jumps to 104.0 (+4% r15)
    #      and stays 104.5 at 11:56 (must trigger ONLY at 11:55, NOT 11:56!).
    #      At s = 11:40: frh=-1.25 bps/h, acc=0.85 (acc_q<=0.20),
    #      oic = 1100 vs 1000 (+10% > +3%) -> short_keg!
    #    - s_top: closes at 146.0 in [11:45, 12:00), acc=0.60 (acc_q<=0.20),
    #      frh = -0.3 (< 0), p30 = 1.0, r7d = +46% -> Signal B crowded!
    #    - s_rise: 109.0 in [11:30, 11:45) and 111.0 in [11:45, 12:00) (r15=+1.83%<3%
    #      so no Signal A; r7d=+11%<30% so no Signal B; r24h crosses +9%->+11% -> C!).
    m1_rows: list[tuple] = []
    m_start = mark - timedelta(minutes=45)
    for k in range(45):
        ts = m_start + k * MINUTE
        # s_keg
        if ts < mark - 5 * MINUTE:
            c_k = 100.0
        elif ts == mark - 5 * MINUTE:
            c_k = 104.0
        else:
            c_k = 104.5
        m1_rows.append(
            (
                ts,
                s_keg,
                c_k,
                c_k * 1.002,
                c_k * 0.998,
                c_k,
                2000.0,
                "VALID",
                1100.0 * c_k,
                "VALID",
                0.85,
                "VALID",
                -0.0005,  # -0.0005 / 4 * 1e4 = -1.25 bps/h
                "VALID",
                4,
                500.0,
                100.0,
                "OBSERVED",
                0.15,
                "VALID",
                50_000.0,
                40_000.0,
                "VALID",
            )
        )
        # s_top (no +3% 15m push; smooth at 146.0 so only Signal B fires)
        c_t = 146.0
        m1_rows.append(
            (
                ts,
                s_top,
                c_t,
                c_t * 1.001,
                c_t * 0.999,
                c_t,
                4500.0,
                "VALID",
                2000.0 * c_t,
                "VALID",
                0.60,
                "VALID",
                -0.00024,  # -0.00024 / 8 * 1e4 = -0.30 bps/h
                "VALID",
                8,
                0.0,
                200.0,
                "OBSERVED",
                -0.12,
                "VALID",
                60_000.0,
                70_000.0,
                "VALID",
            )
        )
        # s_rise (low-liq rising coin crossing +10% 24h at mark)
        if ts < mark - 30 * MINUTE:
            c_r = 100.0
        elif ts < mark - 15 * MINUTE:
            c_r = 109.0
        else:
            c_r = 111.0
        m1_rows.append(
            (
                ts,
                s_rise,
                c_r,
                c_r * 1.001,
                c_r * 0.999,
                c_r,
                300.0,
                "VALID",
                1100.0 * c_r,
                "VALID",
                0.85,
                "VALID",
                -0.0005,
                "VALID",
                4,
                250.0,
                50.0,
                "OBSERVED",
                0.08,
                "VALID",
                10_000.0,
                12_000.0,
                "VALID",
            )
        )

    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, trade_status,
            oi_usd, oi_status,
            account_ls_ratio, account_ls_status,
            funding_rate, funding_status, funding_interval_hours,
            short_liq_usd, long_liq_usd, liq_status,
            obi_10bps, obi_10bps_status,
            bid_depth_10bps_usd, ask_depth_10bps_usd, book_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8,
            $9, $10,
            $11, $12,
            $13, $14, $15,
            $16, $17, $18,
            $19, $20,
            $21, $22, $23,
            1.0, 1.0, 0, 0, TRUE
        )
        """,
        m1_rows,
    )

    # 4) Run first tick -> appends tb_now to shadow_bars15, logs 1 A + 1 B + 1 C
    res1 = await ss.run_shadow_signals_tick(conn, now=mark + 2 * MINUTE)
    assert res1["bars15_chunks"] == 1
    assert res1["signal_a_inserted"] == 1
    assert res1["signal_b_inserted"] == 1
    assert res1["signal_c_inserted"] == 1

    # Verify tb_now was appended to shadow_bars15 for all 3 active coins
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.shadow_bars15 "
            "WHERE symbol = ANY($1::text[]) AND tb = $2",
            [s_keg, s_top, s_rise],
            tb_now,
        )
        == 3
    )

    ev_a = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'A'",
        s_keg,
    )
    assert ev_a is not None
    assert ev_a["signal_group"] == "short_keg"
    assert ev_a["side"] == 1
    assert ev_a["t"] == mark - 5 * MINUTE  # first minute 11:55 only, not 11:56
    assert ev_a["liq_1m"] is True
    assert ev_a["liq_5m"] is False
    assert ev_a["a_state"] is True
    assert ev_a["b_state"] is False
    assert ev_a["r15"] == pytest.approx(0.04)
    snap_a = json.loads(ev_a["snapshot"])
    assert snap_a["at_t"]["short_liq_usd"] == pytest.approx(15 * 500.0)
    assert snap_a["at_t"]["long_liq_usd"] == pytest.approx(15 * 100.0)
    assert snap_a["at_t"]["funding_interval_hours"] == 4
    assert snap_a["at_t"]["ratio_tier"] == "fast"
    assert snap_a["live_state"]["top_warning"] is None

    ev_b = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'B'",
        s_top,
    )
    assert ev_b is not None
    assert ev_b["signal_group"] == "crowded"
    assert ev_b["t"] == mark
    assert ev_b["liq_1m"] is True
    assert ev_b["liq_5m"] is True  # $6M >= $5M
    assert ev_b["a_state"] is False
    assert ev_b["b_state"] is True
    assert ev_b["p30"] == pytest.approx(1.0)
    assert ev_b["r7d"] == pytest.approx(0.46)
    assert ev_b["acc_q"] <= 0.20
    assert ev_b["frh"] == pytest.approx(-0.30)

    ev_c = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'C'",
        s_rise,
    )
    assert ev_c is not None
    assert ev_c["signal_group"] == "rising"
    assert ev_c["side"] == 1
    assert ev_c["t"] == mark
    assert ev_c["liq_1m"] is False  # < $1M logged with liq_1m=False
    assert ev_c["liq_5m"] is False
    assert ev_c["r24h"] == pytest.approx(0.11)
    assert ev_c["a_state"] is True
    assert ev_c["b_state"] is False
    snap_c = json.loads(ev_c["snapshot"])
    assert snap_c["at_t"]["short_liq_usd"] == pytest.approx(15 * 250.0)
    assert snap_c["at_t"]["ratio_tier"] == "fast"
    assert snap_c["live_state"]["top_warning"] is None

    # 5) Idempotent rerun at the same timestamp inserts nothing new
    res2 = await ss.run_shadow_signals_tick(conn, now=mark + 2 * MINUTE)
    assert res2["bars15_chunks"] == 0
    assert res2["signal_a_inserted"] == 0
    assert res2["signal_b_inserted"] == 0
    assert res2["signal_c_inserted"] == 0

    # 5b) 24h dedupe: another +4% jump on s_keg and continued +13% 24h rise on s_rise
    #     15m later are both suppressed.
    mark2 = mark + BAR15
    dedupe_m1 = []
    for k in range(15):
        ts = mark + k * MINUTE
        c_k = 104.5 if k < 10 else 109.0  # +4.3% over 104.5 at k=10
        dedupe_m1.append(
            (
                ts,
                s_keg,
                c_k,
                c_k * 1.001,
                c_k * 0.999,
                c_k,
                2000.0,
                "VALID",
                1120.0 * c_k,
                "VALID",
                0.80,
                "VALID",
                -0.0005,
                "VALID",
                4,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                50_000.0,
                40_000.0,
                "VALID",
            )
        )
        c_r = 113.0  # still >= +10% 24h rise -> neither new edge nor past 24h dedupe
        dedupe_m1.append(
            (
                ts,
                s_rise,
                c_r,
                c_r * 1.001,
                c_r * 0.999,
                c_r,
                300.0,
                "VALID",
                1120.0 * c_r,
                "VALID",
                0.85,
                "VALID",
                -0.0005,
                "VALID",
                4,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                10_000.0,
                12_000.0,
                "VALID",
            )
        )
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, trade_status,
            oi_usd, oi_status,
            account_ls_ratio, account_ls_status,
            funding_rate, funding_status, funding_interval_hours,
            short_liq_usd, long_liq_usd, liq_status,
            obi_10bps, obi_10bps_status,
            bid_depth_10bps_usd, ask_depth_10bps_usd, book_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8,
            $9, $10,
            $11, $12,
            $13, $14, $15,
            $16, $17, $18,
            $19, $20,
            $21, $22, $23,
            1.0, 1.0, 0, 0, TRUE
        )
        """,
        dedupe_m1,
    )
    res_dedupe = await ss.run_shadow_signals_tick(conn, now=mark2 + 2 * MINUTE)
    assert res_dedupe["bars15_chunks"] == 1
    assert res_dedupe["signal_a_inserted"] == 0
    assert res_dedupe["signal_b_inserted"] == 0
    assert res_dedupe["signal_c_inserted"] == 0

    # 6) Outcome pass for Signal A once t + 24h + 2m of final 1m rows exist
    entry_a_t = ev_a["t"] + 2 * MINUTE  # 11:57
    out_rows = []
    for k in range(1445):
        ts = entry_a_t + k * MINUTE
        if ts < mark2:
            continue
        # Hit +10% TP at k=25 (12:22, crosses 12:00 UTC 4h funding settlement!)
        h_v = 115.5 if k == 25 else 104.5
        out_rows.append(
            (
                ts,
                s_keg,
                104.0,
                h_v,
                103.5,
                104.5,
                2000.0,
                "VALID",
                1100.0 * 104.5,
                "VALID",
                0.85,
                "VALID",
                -0.0005,
                "VALID",
                4,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                50_000.0,
                40_000.0,
                "VALID",
            )
        )
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, trade_status,
            oi_usd, oi_status,
            account_ls_ratio, account_ls_status,
            funding_rate, funding_status, funding_interval_hours,
            short_liq_usd, long_liq_usd, liq_status,
            obi_10bps, obi_10bps_status,
            bid_depth_10bps_usd, ask_depth_10bps_usd, book_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8,
            $9, $10,
            $11, $12,
            $13, $14, $15,
            $16, $17, $18,
            $19, $20,
            $21, $22, $23,
            1.0, 1.0, 0, 0, TRUE
        )
        ON CONFLICT (time, symbol) DO NOTHING
        """,
        out_rows,
    )
    filled = await ss.run_outcomes_pass(
        conn, entry_a_t + 1442 * MINUTE, now=entry_a_t + 1445 * MINUTE
    )
    assert filled == 1
    ev_a_done = await conn.fetchrow(
        "SELECT entry_price, follow10, ret, carry, net, outcome_done_at "
        "FROM bn.shadow_signal_events WHERE id = $1",
        ev_a["id"],
    )
    assert ev_a_done["outcome_done_at"] is not None
    assert ev_a_done["follow10"] is True
    assert ev_a_done["ret"] == pytest.approx(0.10)
    assert ev_a_done["carry"] == pytest.approx(0.0005)
    assert ev_a_done["net"] == pytest.approx(0.10 + 0.0005 - 0.003)

    # 6b) Outcome pass for Signal C once t + 72h + 2m of final 1m rows exist
    #     ev_c["t"] = mark (12:00) -> entry_c_t = 12:02 (already has price_open=113.0
    #     from dedupe_m1 above!). Let's verify exact 72h returns & max rise/dd!
    entry_c_t = ev_c["t"] + 2 * MINUTE  # 12:02
    entry_c_px = 113.0
    c_out_rows = []
    for k in range(4325):
        ts = entry_c_t + k * MINUTE
        if ts < mark2:
            continue
        c_v, h_v, l_v = entry_c_px, entry_c_px * 1.001, entry_c_px * 0.999
        if k == 60:
            # +15% before -10% inside 48h -> missed_up10_48h=True
            c_v, h_v, l_v = entry_c_px * 1.12, entry_c_px * 1.15, entry_c_px
        elif k == 1439:
            c_v, h_v, l_v = entry_c_px * 1.05, entry_c_px * 1.06, entry_c_px * 1.04
        elif k == 2000:
            # -12% inside 48h -> dn10_48h=True
            c_v, h_v, l_v = entry_c_px * 0.90, entry_c_px * 0.91, entry_c_px * 0.88
        elif k == 2879:
            c_v, h_v, l_v = entry_c_px * 0.96, entry_c_px * 0.97, entry_c_px * 0.95
        elif k == 4319:
            c_v, h_v, l_v = entry_c_px * 1.08, entry_c_px * 1.09, entry_c_px * 1.07
        c_out_rows.append(
            (
                ts,
                s_rise,
                c_v,
                h_v,
                l_v,
                c_v,
                300.0,
                "VALID",
                1100.0 * c_v,
                "VALID",
                0.85,
                "VALID",
                -0.0005,
                "VALID",
                4,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                10_000.0,
                12_000.0,
                "VALID",
            )
        )
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, trade_status,
            oi_usd, oi_status,
            account_ls_ratio, account_ls_status,
            funding_rate, funding_status, funding_interval_hours,
            short_liq_usd, long_liq_usd, liq_status,
            obi_10bps, obi_10bps_status,
            bid_depth_10bps_usd, ask_depth_10bps_usd, book_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8,
            $9, $10,
            $11, $12,
            $13, $14, $15,
            $16, $17, $18,
            $19, $20,
            $21, $22, $23,
            1.0, 1.0, 0, 0, TRUE
        )
        ON CONFLICT (time, symbol) DO NOTHING
        """,
        c_out_rows,
    )
    filled_c = await ss.run_outcomes_pass(
        conn, entry_c_t + 4322 * MINUTE, now=entry_c_t + 4325 * MINUTE
    )
    assert filled_c == 1
    ev_c_done = await conn.fetchrow(
        "SELECT entry_price, p24h, p48h, p72h, carry72h, tot72h, "
        "max_rise_72h, max_dd_72h, dn10_48h, missed_up10_48h, outcome_done_at "
        "FROM bn.shadow_signal_events WHERE id = $1",
        ev_c["id"],
    )
    assert ev_c_done["outcome_done_at"] is not None
    assert ev_c_done["entry_price"] == pytest.approx(entry_c_px)
    assert ev_c_done["p24h"] == pytest.approx(0.05)
    assert ev_c_done["p48h"] == pytest.approx(-0.04)
    assert ev_c_done["p72h"] == pytest.approx(0.08)
    # 4h interval over 72h -> 18 settlements (16:00, 20:00, ... 12:00) * 0.0005 = 0.009
    assert ev_c_done["carry72h"] == pytest.approx(18 * 0.0005)
    assert ev_c_done["tot72h"] == pytest.approx(0.08 + 18 * 0.0005)
    assert ev_c_done["max_rise_72h"] == pytest.approx(0.15)
    assert ev_c_done["max_dd_72h"] == pytest.approx(-0.12)
    assert ev_c_done["dn10_48h"] is True
    assert ev_c_done["missed_up10_48h"] is True

    # 7) EXPLAIN confirms indexed scans on shadow_bars15, market_features_1m,
    #    and partial index on shadow_signal_events.
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL enable_seqscan = off")
        p_state = "\n".join(
            r[0]
            for r in await conn.fetch(
                f"EXPLAIN {ss.STATE_METRICS_SQL}", [s_keg, s_top], tb_now
            )
        )
        p_recent = "\n".join(
            r[0]
            for r in await conn.fetch(
                f"EXPLAIN {ss.RECENT_1M_SQL}", [s_keg], m_start, mark
            )
        )
        p_pending = "\n".join(
            r[0]
            for r in await conn.fetch(
                f"EXPLAIN {ss.PENDING_OUTCOMES_SQL}", mark + 4 * DAY, 50
            )
        )
    assert "Index Scan" in p_state or "Index Only Scan" in p_state
    assert "Index Scan" in p_recent or "Index Only Scan" in p_recent
    assert "idx_shadow_signal_events_pending_outcome" in p_pending


async def test_db_sync_bars15_seed_and_incremental_append(shadow_db):
    """Empty shadow_bars15 seeds day-by-day; subsequent ticks append incrementally."""
    conn, symbols = shadow_db
    sym = f"SEED{uuid4().hex[:6].upper()}-USDT-SWAP"
    symbols.append(sym)
    await conn.execute("DELETE FROM bn.shadow_bars15")

    mark = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    rows = []
    # 15 mins on day 1 (mark - 30h) and 15 mins on day 2 (mark - 15m)
    for base in (mark - 30 * HOUR, mark - BAR15):
        for m in range(15):
            rows.append((base + m * MINUTE, sym, 10.0, 10.5, 9.5, 10.2, 1000.0))
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol, price_open, price_high, price_low, price_close,
            volume_usd, trade_status, coverage, quality, age_seconds,
            source_flags, is_final
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, 'VALID', 1.0, 1.0, 0, 0, TRUE
        )
        """,
        rows,
    )

    seeded_chunks = await ss.sync_bars15(conn, [sym], mark, seed_days=2)
    assert seeded_chunks == 2
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.shadow_bars15 WHERE symbol = $1", sym
        )
        == 2
    )

    # Second call at same mark is a no-op
    assert await ss.sync_bars15(conn, [sym], mark, seed_days=2) == 0

    # Add next 15m bar and append incrementally (only 1 chunk!)
    next_rows = [
        (mark + m * MINUTE, sym, 10.2, 11.0, 10.0, 10.8, 1500.0) for m in range(15)
    ]
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol, price_open, price_high, price_low, price_close,
            volume_usd, trade_status, coverage, quality, age_seconds,
            source_flags, is_final
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, 'VALID', 1.0, 1.0, 0, 0, TRUE
        )
        """,
        next_rows,
    )
    appended_chunks = await ss.sync_bars15(conn, [sym], mark + BAR15, seed_days=2)
    assert appended_chunks == 1
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.shadow_bars15 WHERE symbol = $1", sym
        )
        == 3
    )

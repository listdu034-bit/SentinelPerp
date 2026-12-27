"""Unit and DB integration tests for formal R1/R2 long rules (docs 75 + 76)."""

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
from backend.library import open_cycles, rules_registry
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


def test_paired_long_trade_exits_and_signal_a_horizon72():
    t = datetime(2026, 12, 20, 7, 50, tzinfo=UTC)
    entry_t = t + 2 * MINUTE  # 07:52; settlements at 08:00 (+8m), 16:00, 00:00

    def _bars(overrides: dict[int, dict], n_mins: int = 4325) -> list[dict]:
        out = []
        for k in range(n_mins):
            bar = {
                "time": entry_t + k * MINUTE,
                "price_open": 100.0,
                "price_high": 100.5,
                "price_low": 99.5,
                "price_close": 100.0,
                "funding_rate": -0.002,  # long receives +0.002 per 8h settlement
                "funding_status": "VALID",
                "funding_interval_hours": 8,
            }
            if k in overrides:
                bar.update(overrides[k])
            out.append(bar)
        return out

    # 1) R2 exit before 15% trail or 72h: R2 fires at t + 12m (08:02) ->
    #    exits at open(08:03) (k=11), crosses 08:00 settlement (+0.002 carry).
    r2_rows = _bars({11: {"price_open": 112.0, "price_close": 111.0}}, n_mins=60)
    res_r2 = ss.compute_paired_long_trade(
        t,
        r2_rows,
        r2_times=[t + 12 * MINUTE],
        latest_final=entry_t + 30 * MINUTE,
    )
    assert res_r2 is not None and res_r2["done"] is True
    assert res_r2["paired_exit_reason"] == "r2_exit"
    assert res_r2["paired_exit_at"] == entry_t + 11 * MINUTE
    assert res_r2["paired_exit_price"] == pytest.approx(112.0)
    assert res_r2["paired_hold_minutes"] == 11
    assert res_r2["paired_ret"] == pytest.approx(0.12)
    assert res_r2["paired_carry"] == pytest.approx(0.002)
    assert res_r2["paired_net"] == pytest.approx(0.12 + 0.002 - 0.003)

    # 2) 15% trailing stop fires BEFORE R2: peak 120 at k=5 -> holds >102 on k=6..9
    #    (crosses 08:00 settlement at k=8) -> stops at 102.0 on k=10.
    trail_overrides: dict[int, dict] = {
        5: {"price_high": 120.0, "price_low": 115.0, "price_close": 118.0},
        10: {"price_low": 101.0, "price_close": 101.5},
    }
    for k in range(6, 10):
        trail_overrides[k] = {
            "price_high": 118.0,
            "price_low": 115.0,
            "price_close": 116.0,
        }
    trail_rows = _bars(trail_overrides, n_mins=60)
    res_trail = ss.compute_paired_long_trade(
        t,
        trail_rows,
        r2_times=[t + 30 * MINUTE],
        latest_final=entry_t + 40 * MINUTE,
    )
    assert res_trail is not None and res_trail["done"] is True
    assert res_trail["paired_exit_reason"] == "trail15"
    assert res_trail["paired_exit_price"] == pytest.approx(102.0)
    assert res_trail["paired_hold_minutes"] == 10
    assert res_trail["paired_carry"] == pytest.approx(0.002)
    assert res_trail["paired_net"] == pytest.approx(0.02 + 0.002 - 0.003)

    # 3) Still open (< 72h, no R2 / trail15 hit)
    res_open = ss.compute_paired_long_trade(
        t,
        _bars({}, n_mins=60),
        r2_times=[],
        latest_final=entry_t + 50 * MINUTE,
    )
    assert res_open == {"done": False, "paired_entry_price": 100.0}

    # 4) 72h timeout (9 settlements * 0.002 = +0.018 carry)
    to_rows = _bars(
        {2879: {"price_close": 106.0}, 4319: {"price_close": 109.0}}, n_mins=4325
    )
    res_to = ss.compute_paired_long_trade(
        t,
        to_rows,
        r2_times=[],
        latest_final=entry_t + 4322 * MINUTE,
    )
    assert res_to is not None and res_to["done"] is True
    assert res_to["paired_exit_reason"] == "timeout_72h"
    assert res_to["paired_hold_minutes"] == 4320
    assert res_to["paired_ret"] == pytest.approx(0.09)
    assert res_to["paired_carry"] == pytest.approx(9 * 0.002)
    assert res_to["paired_net"] == pytest.approx(0.09 + 9 * 0.002 - 0.003)

    # 5) Signal A 48h/72h horizon helper
    h72 = ss.compute_signal_a_horizon72(t, 1, to_rows)
    assert h72 is not None
    assert h72["p48h"] == pytest.approx(0.06)
    assert h72["p72h"] == pytest.approx(0.09)
    assert h72["carry48h"] == pytest.approx(6 * 0.002)
    assert h72["tot72h"] == pytest.approx(0.09 + 9 * 0.002)

    # 6) Stop-by-user exit at latest finished 1m close (same ret/carry/net math)
    stop_rows = _bars({20: {"price_close": 108.0}}, n_mins=21)
    res_stop = ss.compute_paired_stop_exit(
        t,
        100.0,
        stop_rows,
        latest_final=entry_t + 20 * MINUTE,
    )
    assert res_stop is not None and res_stop["done"] is True
    assert res_stop["paired_exit_reason"] == "stopped_by_user"
    assert res_stop["paired_exit_at"] == entry_t + 20 * MINUTE
    assert res_stop["paired_exit_price"] == pytest.approx(108.0)
    assert res_stop["paired_hold_minutes"] == 20
    assert res_stop["paired_ret"] == pytest.approx(0.08)
    assert res_stop["paired_carry"] == pytest.approx(0.002)
    assert res_stop["paired_net"] == pytest.approx(0.08 + 0.002 - 0.003)

    # Brief gap at latest_final falls back within FFILL_PRICE_MINS; empty returns None
    res_ff = ss.compute_paired_stop_exit(
        t,
        100.0,
        stop_rows,
        latest_final=entry_t + 22 * MINUTE,
    )
    assert res_ff is not None
    assert res_ff["paired_exit_at"] == entry_t + 20 * MINUTE
    assert res_ff["paired_exit_price"] == pytest.approx(108.0)
    assert (
        ss.compute_paired_stop_exit(t, 100.0, [], latest_final=entry_t + 20 * MINUTE)
        is None
    )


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


async def test_feature_flag_default_binance_only(monkeypatch):
    bn_settings = Settings(_env_file=None, venue="binance")
    assert bn_settings.shadow_signals_enabled is True
    assert bn_settings.shadow_r1_paper_enabled is False
    okx_settings = Settings(_env_file=None, venue="okx")

    monkeypatch.setenv("SHADOW_R1_PAPER_ENABLED", "true")
    bn_on = Settings(_env_file=None, venue="binance")
    assert bn_on.shadow_r1_paper_enabled is True
    monkeypatch.delenv("SHADOW_R1_PAPER_ENABLED")

    seen_flags: list[bool] = []

    async def _fake_tick(_pool, *, r1_paper_enabled: bool = False):
        seen_flags.append(r1_paper_enabled)
        return {}

    monkeypatch.setattr("backend.features.runtime.run_shadow_signals_tick", _fake_tick)

    rt_bn = M2Runtime(None, None, bn_settings)
    rt_bn_on = M2Runtime(None, None, bn_on)
    rt_okx = M2Runtime(None, None, okx_settings)
    try:
        rt_bn.start()
        rt_okx.start()
        assert "shadow_signals" in {j.id for j in rt_bn.scheduler.get_jobs()}
        assert "shadow_signals" not in {j.id for j in rt_okx.scheduler.get_jobs()}
        await rt_bn.shadow_signals_tick()
        await rt_bn_on.shadow_signals_tick()
        assert seen_flags == [False, True]
    finally:
        await rt_bn.close()
        await rt_bn_on.close()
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
        ss.clear_state_cache()
        await conn.execute("SET search_path TO bn, public")
        yield conn, symbols
    finally:
        ss.clear_state_cache()
        await conn.execute("SET search_path TO bn, public")
        if symbols:
            await conn.execute(
                "DELETE FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM bn.shadow_r3_cooldown WHERE symbol = ANY($1::text[])",
                symbols,
            )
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
    s_norm = f"SNRM{tag}-USDT-SWAP"
    s_co = f"SCON{tag}-USDT-SWAP"
    symbols.extend([s_keg, s_top, s_norm, s_co])

    mark = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    tb_now = mark - BAR15

    # BTC & ETH excluded by base; HYPE included (amendment 1); s_co excluded by mode.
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
        conn, s_norm, ratio_tier="fast", funding_interval_hours=8, now=mark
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
    assert s_norm in universe

    # 2) Seed 22 days of 15-min bars in shadow_bars15 up to tb_now - 15m (leaving
    #    the last 15-min bar to be appended from bn.market_features_1m by sync_bars15).
    bar_rows: list[tuple] = []
    total_bars = 22 * 96 - 1
    start_tb = tb_now - total_bars * BAR15
    for i in range(total_bars):
        tb = start_tb + i * BAR15
        acc_k = 1.0 + (i % 100) * 0.01
        # s_keg: dv24 = $2.4M (liq_1m=True, liq_5m=False), crowded-short keg
        oic_k = 1000.0 if tb <= tb_now - 24 * HOUR else 1080.0
        bar_rows.append(
            (s_keg, tb, 100.0, 102.0, 98.0, 25_000.0, acc_k, -1.2, oic_k, 15)
        )
        # s_top: ramps 100 -> 129 over 7d (r7d <= 29% until 11:52 breakout to 131.5!),
        # dv24 = $6.24M (liq_1m=True, liq_5m=True), crowded short
        days_ago = (tb_now - tb).total_seconds() / 86400.0
        c_t = 100.0 if days_ago >= 7.0 else 100.0 + 29.0 * (1.0 - days_ago / 7.0)
        bar_rows.append(
            (s_top, tb, c_t, c_t * 1.01, c_t * 0.99, 65_000.0, acc_k, -0.3, 2000.0, 15)
        )
        # s_norm: low-liquidity ($480k < $1M -> liq_1m=False, liq_5m=False) normal push
        # control (never displayed as a rule, proves $1M gate is dropped)
        bar_rows.append(
            (s_norm, tb, 100.0, 101.0, 99.0, 5_000.0, acc_k, 0.1, 1000.0, 15)
        )

    await conn.executemany(
        """
        INSERT INTO bn.shadow_bars15 (
            symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        bar_rows,
    )

    # 3) Final 1m rows over [mark - 45m, mark):
    #    - s_keg: jumps 100 -> 104 (+4% r15) at 11:55 -> R1 (short_keg) at 11:55
    #    - s_norm: jumps 100 -> 104 (+4% r15) at 11:54 -> normal control (liq_1m=False)
    #    - s_top: 129.0 until 11:51 (r7d=29%<=30%), 131.5 at 11:52 (r15=+1.9%<3%,
    #      r7d=+31.5%>30%, p30=1.0>=0.85) -> real-time R2 (crowded) at exact 11:52!
    m1_rows: list[tuple] = []
    m_start = mark - timedelta(minutes=45)
    for k in range(45):
        ts = m_start + k * MINUTE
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
                -0.0005,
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
        c_t = 129.0 if ts < mark - 8 * MINUTE else 131.5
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
                -0.00024,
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
        if ts < mark - 6 * MINUTE:
            c_n = 100.0
        elif ts == mark - 6 * MINUTE:
            c_n = 104.0
        else:
            c_n = 104.5
        m1_rows.append(
            (
                ts,
                s_norm,
                c_n,
                c_n * 1.001,
                c_n * 0.999,
                c_n,
                300.0,
                "VALID",
                1000.0 * c_n,
                "VALID",
                1.50,
                "VALID",
                0.00008,
                "VALID",
                8,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                10_000.0,
                10_000.0,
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

    # 4) Run real-time tick (flag on -> old paper-trade behaviour)
    res1 = await ss.run_shadow_signals_tick(
        conn, now=mark + 2 * MINUTE, r1_paper_enabled=True
    )
    assert res1["bars15_chunks"] == 1
    assert res1["state_cache_hit"] is False
    assert res1["signal_a_inserted"] == 2
    assert res1["signal_b_inserted"] == 1
    assert res1["paired_closed"] == 0

    ev_a = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'A'",
        s_keg,
    )
    assert ev_a is not None
    assert ev_a["signal_group"] == "short_keg"
    assert ev_a["side"] == 1
    assert ev_a["t"] == mark - 5 * MINUTE  # 11:55
    assert ev_a["liq_1m"] is True
    assert ev_a["liq_5m"] is False
    assert ev_a["paired_entry_price"] == pytest.approx(104.5)
    assert ev_a["paired_done_at"] is None
    snap_a = json.loads(ev_a["snapshot"])
    assert snap_a["at_t"]["short_liq_usd"] == pytest.approx(15 * 500.0)
    assert snap_a["at_t"]["funding_interval_hours"] == 4
    assert snap_a["at_t"]["ratio_tier"] == "fast"

    ev_norm = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'A'",
        s_norm,
    )
    assert ev_norm is not None
    assert ev_norm["signal_group"] == "normal"
    assert ev_norm["liq_1m"] is False  # < $1M logged with liq_1m=False
    assert ev_norm["liq_5m"] is False

    ev_b = await conn.fetchrow(
        "SELECT * FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'B'",
        s_top,
    )
    assert ev_b is not None
    assert ev_b["signal_group"] == "crowded"
    assert ev_b["t"] == mark - 8 * MINUTE  # real-time exact minute 11:52!
    assert ev_b["liq_1m"] is True
    assert ev_b["liq_5m"] is True
    assert ev_b["p30"] == pytest.approx(1.0)
    assert ev_b["r7d"] == pytest.approx(0.315)
    assert ev_b["acc_q"] <= 0.20
    assert ev_b["frh"] == pytest.approx(-0.30)

    # 5) Idempotent rerun at the same timestamp hits per-mark cache & inserts nothing
    res2 = await ss.run_shadow_signals_tick(
        conn, now=mark + 2 * MINUTE, r1_paper_enabled=True
    )
    assert res2["bars15_chunks"] == 0
    assert res2["state_cache_hit"] is True
    assert res2["signal_a_inserted"] == 0
    assert res2["signal_b_inserted"] == 0

    # 5b) 24h dedupe: another +4% jump on s_keg & continued R2 on s_top suppressed
    mark2 = mark + BAR15
    dedupe_m1 = []
    for k in range(15):
        ts = mark + k * MINUTE
        c_k = 104.5 if k < 10 else 109.0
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
        dedupe_m1.append(
            (
                ts,
                s_top,
                132.0,
                132.2,
                131.8,
                132.0,
                4500.0,
                "VALID",
                2000.0 * 132.0,
                "VALID",
                0.60,
                "VALID",
                -0.00024,
                "VALID",
                8,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                60_000.0,
                70_000.0,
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
    res_dedupe = await ss.run_shadow_signals_tick(
        conn, now=mark2 + 2 * MINUTE, r1_paper_enabled=True
    )
    assert res_dedupe["bars15_chunks"] == 1
    assert res_dedupe["signal_a_inserted"] == 0
    assert res_dedupe["signal_b_inserted"] == 0

    # 6) Paired paper-long exit via R2 + Signal A 24h outcome pass
    entry_a_t = ev_a["t"] + 2 * MINUTE  # 11:57 (price_open = 104.5)
    r2_exit_trigger_t = entry_a_t + 23 * MINUTE  # 12:20 -> exits at open(12:21) (k=24)
    await conn.execute(
        ss.INSERT_EVENT_SQL,
        "B",
        "crowded",
        1,
        s_keg,
        r2_exit_trigger_t,
        114.95,
        2_400_000.0,
        True,
        False,
        0.15,
        -0.5,
        0.8,
        0.1,
        0.1,
        None,
        0.95,
        0.4,
        json.dumps({"at_t": {"funding_interval_hours": 4}}),
    )

    out_rows = []
    for k in range(1445):
        ts = entry_a_t + k * MINUTE
        if ts < mark2:
            continue
        if k == 24:
            # open(12:21) = 114.95 (+10% over 104.5) -> R2 exit for paired trade!
            o_v, h_v, l_v, c_v = 114.95, 115.0, 114.0, 114.95
        elif k == 25:
            o_v, h_v, l_v, c_v = 104.5, 115.5, 103.5, 104.5
        else:
            o_v, h_v, l_v, c_v = 104.5, 105.0, 103.5, 104.5
        out_rows.append(
            (
                ts,
                s_keg,
                o_v,
                h_v,
                l_v,
                c_v,
                2000.0,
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
                50_000.0,
                40_000.0,
                "VALID",
            )
        )
    # Also give s_norm a 24h close so normal control has a non-null p24h vs R1.
    norm_24h_t = ev_norm["t"] + 2 * MINUTE + 1439 * MINUTE
    out_rows.append(
        (
            norm_24h_t,
            s_norm,
            105.0,
            105.5,
            104.5,
            105.0,
            300.0,
            "VALID",
            1000.0 * 105.0,
            "VALID",
            1.50,
            "VALID",
            0.00008,
            "VALID",
            8,
            0.0,
            0.0,
            "NONE_OBSERVED",
            0.0,
            "VALID",
            10_000.0,
            10_000.0,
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
    assert filled == 2
    paired_closed = await ss.run_paired_trades_pass(
        conn,
        entry_a_t + 1442 * MINUTE,
        now=entry_a_t + 1445 * MINUTE,
        r1_paper_enabled=True,
    )
    assert paired_closed == 1

    ev_a_done = await conn.fetchrow(
        "SELECT entry_price, follow10, ret, carry, net, outcome_done_at, "
        "paired_exit_reason, paired_exit_at, paired_hold_minutes, "
        "paired_ret, paired_carry, paired_net, paired_done_at "
        "FROM bn.shadow_signal_events WHERE id = $1",
        ev_a["id"],
    )
    assert ev_a_done["outcome_done_at"] is not None
    assert ev_a_done["follow10"] is True
    assert ev_a_done["ret"] == pytest.approx(0.10)
    assert ev_a_done["carry"] == pytest.approx(0.0005)
    assert ev_a_done["net"] == pytest.approx(0.10 + 0.0005 - 0.003)
    assert ev_a_done["paired_done_at"] is not None
    assert ev_a_done["paired_exit_reason"] == "r2_exit"
    assert ev_a_done["paired_exit_at"] == entry_a_t + 24 * MINUTE
    assert ev_a_done["paired_hold_minutes"] == 24
    assert ev_a_done["paired_ret"] == pytest.approx(0.10)
    assert ev_a_done["paired_carry"] == pytest.approx(0.0005)
    assert ev_a_done["paired_net"] == pytest.approx(0.10 + 0.0005 - 0.003)

    # 6b) Library rules read model returns R1, R2, R3 (no old S/T/F or shadow copy)
    rules_payload = await rules_registry.read_library_rules(
        conn, now=entry_a_t + 1445 * MINUTE, venue="binance"
    )
    assert "sections" not in rules_payload
    assert "banner" not in rules_payload
    assert "shadow" not in json.dumps(rules_payload).lower()
    assert [r["code"] for r in rules_payload["rules"]] == ["R1", "R2", "R3"]
    r1_card, r2_card, r3_card = rules_payload["rules"]
    assert r3_card["key"] == "r3_premium_flip"
    assert r3_card["min_n"] == 40
    assert r1_card["forward_badge"] == "前瞻实测 · 2026-12-24 起"
    assert r1_card["sample_insufficient"] is True
    assert r1_card["sample_badge"] == "样本不足"
    assert r1_card["triggers"]["count"] >= 1
    assert r1_card["horizon_vs_control"]["h24"]["n"] >= 1
    assert r1_card["horizon_vs_control"]["h24"]["control_n"] >= 1
    assert r1_card["horizon_vs_control"]["h24"]["diff"] is not None
    assert r1_card["paired_trade"]["n"] >= 1
    assert r1_card["paired_trade"]["exit_reasons"]["r2_exit"] >= 1
    r1_recent_syms = [item["symbol"] for item in r1_card["recent_triggers"]]
    assert s_keg in r1_recent_syms
    assert s_norm not in r1_recent_syms  # control rows NEVER shown as rules!
    assert r2_card["triggers"]["count"] >= 2
    assert r2_card["sample_insufficient"] is True

    # 6c) Open-cycles read model attaches active R1/R2 badges (last 24h) on listed cards
    await conn.executemany(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status, start_at, start_price,
            trigger_at, extreme_at, extreme_price, low_at, low_price, sources
        ) VALUES (
            $1, 'up', 'multi', 'open', $2, 100.0,
            $3, $3, 130.0, $2, 100.0, ARRAY['detector']
        )
        """,
        [
            (s_keg, mark - 4 * HOUR, mark - HOUR),
            (s_top, mark - 4 * HOUR, mark - HOUR),
            (s_norm, mark - 4 * HOUR, mark - HOUR),
        ],
    )
    oc = await open_cycles.read_open_cycles(conn, now=mark + 2 * HOUR, venue="binance")
    by_sym = {c["symbol"]: c for c in oc["cycles"]}
    assert {b["label"] for b in by_sym[s_keg]["long_rule_signals"]} == {
        "空头点火 · 做多进场",
        "杀空结束 · 做多离场",
    }
    assert [b["label"] for b in by_sym[s_top]["long_rule_signals"]] == [
        "杀空结束 · 做多离场"
    ]
    assert by_sym[s_norm]["long_rule_signals"] == []

    # 7) EXPLAIN confirms indexed scans on shadow_bars15, market_features_1m,
    #    and partial indexes on shadow_signal_events.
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
        p_paired = "\n".join(
            r[0]
            for r in await conn.fetch(
                f"EXPLAIN {ss.PENDING_PAIRED_SQL}", mark + 4 * DAY, 50
            )
        )
    assert "Index Scan" in p_state or "Index Only Scan" in p_state
    assert "shadow_bars15_pkey" in p_state
    assert "array_agg" not in ss.STATE_METRICS_SQL.lower()
    assert "Index Scan" in p_recent or "Index Only Scan" in p_recent
    assert "idx_shadow_signal_events_pending_outcome" in p_pending
    assert "idx_shadow_signal_events_pending_paired" in p_paired


LEGACY_STATE_METRICS_SQL = """
WITH win30 AS (
    SELECT symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
    FROM shadow_bars15
    WHERE symbol = ANY($1::text[])
      AND tb > $2::timestamptz - INTERVAL '30 days'
      AND tb <= $2::timestamptz
),
cur AS (
    SELECT
        symbol,
        (array_agg(c ORDER BY tb DESC)
            FILTER (
                WHERE c IS NOT NULL
                  AND tb >= $2::timestamptz - INTERVAL '15 minutes'
            ))[1] AS c_cur,
        (array_agg(acc ORDER BY tb DESC)
            FILTER (
                WHERE acc IS NOT NULL
                  AND tb >= $2::timestamptz - INTERVAL '15 minutes'
            ))[1] AS acc_cur,
        (array_agg(oic ORDER BY tb DESC)
            FILTER (
                WHERE oic IS NOT NULL
                  AND tb >= $2::timestamptz - INTERVAL '15 minutes'
            ))[1] AS oic_cur,
        (array_agg(frh ORDER BY tb DESC)
            FILTER (
                WHERE frh IS NOT NULL
                  AND tb >= $2::timestamptz - INTERVAL '600 minutes'
            ))[1] AS frh_cur,
        min(c) AS min30,
        max(c) AS max30,
        count(c)::int AS cnt30,
        (array_agg(c ORDER BY tb DESC)
            FILTER (
                WHERE c IS NOT NULL
                  AND tb = $2::timestamptz - INTERVAL '7 days'
            ))[1] AS c_7d,
        (array_agg(oic ORDER BY tb DESC)
            FILTER (
                WHERE oic IS NOT NULL
                  AND tb BETWEEN $2::timestamptz - INTERVAL '24 hours 15 minutes'
                             AND $2::timestamptz - INTERVAL '24 hours'
            ))[1] AS oic_24h,
        max(h) FILTER (WHERE tb > $2::timestamptz - INTERVAL '24 hours') AS hi24,
        min(l) FILTER (WHERE tb > $2::timestamptz - INTERVAL '24 hours') AS lo24,
        coalesce(
            sum(valid_mins) FILTER (WHERE tb > $2::timestamptz - INTERVAL '24 hours'),
            0
        )::int AS mins24
    FROM win30
    GROUP BY symbol
),
acc_rank AS (
    SELECT
        w.symbol,
        count(*) FILTER (WHERE w.acc IS NOT NULL)::int AS acc_cnt,
        count(*) FILTER (WHERE w.acc < cur.acc_cur)::int AS acc_less,
        count(*) FILTER (WHERE w.acc = cur.acc_cur)::int AS acc_eq
    FROM win30 w
    JOIN cur ON cur.symbol = w.symbol
    WHERE w.tb > $2::timestamptz - INTERVAL '7 days'
    GROUP BY w.symbol
),
dv_series AS (
    SELECT
        symbol,
        tb,
        sum(vol_usd) OVER (
            PARTITION BY symbol
            ORDER BY tb
            RANGE BETWEEN INTERVAL '23 hours 45 minutes' PRECEDING AND CURRENT ROW
        ) AS dv24,
        sum(valid_mins) OVER (
            PARTITION BY symbol
            ORDER BY tb
            RANGE BETWEEN INTERVAL '23 hours 45 minutes' PRECEDING AND CURRENT ROW
        ) AS dv24_mins
    FROM win30
    WHERE tb > $2::timestamptz - INTERVAL '8 days'
),
dv7_agg AS (
    SELECT
        symbol,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY dv24)
            FILTER (WHERE dv24_mins >= 1200) AS dv7_usd,
        count(*) FILTER (WHERE dv24_mins >= 1200)::int AS dv7_cnt
    FROM dv_series
    WHERE tb > $2::timestamptz - INTERVAL '7 days'
    GROUP BY symbol
)
SELECT
    cur.symbol,
    cur.c_cur,
    cur.acc_cur,
    cur.oic_cur,
    cur.frh_cur,
    cur.min30,
    cur.max30,
    cur.cnt30,
    cur.c_7d,
    cur.oic_24h,
    cur.hi24,
    cur.lo24,
    cur.mins24,
    ar.acc_cnt,
    ar.acc_less,
    ar.acc_eq,
    d7.dv7_usd,
    d7.dv7_cnt
FROM cur
LEFT JOIN acc_rank ar ON ar.symbol = cur.symbol
LEFT JOIN dv7_agg d7 ON d7.symbol = cur.symbol
"""


def _iter_plan_nodes(node: dict):
    yield node
    for child in node.get("Plans", ()):
        yield from _iter_plan_nodes(child)


async def test_db_state_metrics_sql_parity_plan_and_per_mark_cache(shadow_db):
    """Optimized STATE_METRICS_SQL matches legacy SQL, avoids sorts, caches per mark."""
    conn, symbols = shadow_db
    tag = uuid4().hex[:6].upper()
    s_full = f"SFUL{tag}-USDT-SWAP"
    s_gap = f"SGAP{tag}-USDT-SWAP"
    s_empty = f"SEMP{tag}-USDT-SWAP"
    symbols.extend([s_full, s_gap, s_empty])

    mark = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    tb_now = mark - BAR15
    total_bars = 30 * 96
    start_tb = tb_now - (total_bars - 1) * BAR15

    bar_rows: list[tuple] = []
    for i in range(total_bars):
        tb = start_tb + i * BAR15
        # s_full: complete 30d with acc ties, varying vol_usd, and <15 valid_mins gaps
        c_f = 100.0 + (i % 40) * 0.5
        acc_f = 0.8 + (i % 15) * 0.05
        vol_f = 15_000.0 + (i % 96) * 250.0
        vmins_f = 10 if i % 25 == 0 else 15
        frh_f = -0.6 + (i % 7) * 0.1
        oic_f = 1000.0 + i * 0.2
        bar_rows.append(
            (
                s_full,
                tb,
                c_f,
                c_f * 1.02,
                c_f * 0.98,
                vol_f,
                acc_f,
                frh_f,
                oic_f,
                vmins_f,
            )
        )

        # s_gap: missing tb_now bar (tests b0/b1 fallback to tb_now - 15m),
        # frh only present >= 5h ago (within 600m), oic only present at tb_now - 24h15m.
        if tb == tb_now:
            continue
        c_g = 50.0 + (i % 20) * 0.25
        acc_g = 1.2 if i % 3 == 0 else 1.5
        frh_g = -0.9 if tb <= tb_now - 5 * HOUR else None
        oic_g = None if tb == tb_now - 24 * HOUR else 500.0 + (i % 10)
        bar_rows.append(
            (s_gap, tb, c_g, c_g * 1.01, c_g * 0.99, 8_000.0, acc_g, frh_g, oic_g, 15)
        )

    await conn.executemany(
        """
        INSERT INTO bn.shadow_bars15 (
            symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        bar_rows,
    )

    test_syms = [s_full, s_gap, s_empty]
    old_rows = {
        r["symbol"]: dict(r)
        for r in await conn.fetch(LEGACY_STATE_METRICS_SQL, test_syms, tb_now)
    }
    new_rows = {
        r["symbol"]: dict(r)
        for r in await conn.fetch(ss.STATE_METRICS_SQL, test_syms, tb_now)
    }

    assert set(new_rows) == {s_full, s_gap}
    assert set(new_rows) == set(old_rows)
    for sym in (s_full, s_gap):
        for col, exp in old_rows[sym].items():
            got = new_rows[sym][col]
            if isinstance(exp, float):
                assert got == pytest.approx(exp, rel=1e-12, abs=1e-12), (sym, col)
            else:
                assert got == exp, (sym, col)

    # Plan verification: NO array_agg in SQL, uses shadow_bars15_pkey, and WindowAgg
    # streams directly from PK order with NO Sort child node.
    assert "array_agg" not in ss.STATE_METRICS_SQL.lower()
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL enable_seqscan = off")
        plan_json = json.loads(
            await conn.fetchval(
                f"EXPLAIN (FORMAT JSON) {ss.STATE_METRICS_SQL}", test_syms, tb_now
            )
        )
    root = plan_json[0]["Plan"]
    nodes = list(_iter_plan_nodes(root))
    assert any(n.get("Index Name") == "shadow_bars15_pkey" for n in nodes)
    window_nodes = [n for n in nodes if n.get("Node Type") == "WindowAgg"]
    assert window_nodes, "expected WindowAgg for 8d dv24 running sums"
    for wn in window_nodes:
        child_types = [c.get("Node Type") for c in wn.get("Plans", ())]
        assert "Sort" not in child_types, f"WindowAgg must not Sort: {child_types}"

    # Per-(mark, symbol) cache:
    # - empty candidates -> 0 DB queries
    # - 1st call for [s_full] -> queries [s_full]
    # - 2nd call for [s_full] at same mark -> 0 DB queries (cache hit)
    # - 3rd call for [s_full, s_gap] at same mark -> queries ONLY [s_gap]!
    # - subsequent marks prune cache to _STATE_CACHE_MAX_MARKS
    ss.clear_state_cache()
    state_calls: list[list[str]] = []

    class CountingConn:
        def transaction(self, **kwargs):
            return conn.transaction(**kwargs)

        async def execute(self, *args, **kwargs):
            return await conn.execute(*args, **kwargs)

        async def fetch(self, sql, *args, **kwargs):
            if sql == ss.STATE_METRICS_SQL:
                state_calls.append(list(args[0]))
            return await conn.fetch(sql, *args, **kwargs)

    wrapped = CountingConn()
    st_empty, hit_empty = await ss._load_state_by_sym(wrapped, [], mark, tb_now)
    assert st_empty == {}
    assert hit_empty is True
    assert state_calls == []

    st1, hit1 = await ss._load_state_by_sym(wrapped, [s_full], mark, tb_now)
    assert hit1 is False
    assert state_calls == [[s_full]]
    st2, hit2 = await ss._load_state_by_sym(wrapped, [s_full], mark, tb_now)
    assert hit2 is True
    assert state_calls == [[s_full]]
    assert st2 == st1

    # Adding s_gap at same mark queries ONLY [s_gap], reusing cached s_full!
    st3, hit3 = await ss._load_state_by_sym(wrapped, [s_full, s_gap], mark, tb_now)
    assert hit3 is False
    assert state_calls == [[s_full], [s_gap]]
    assert set(st3) == {s_full, s_gap}

    # C_7D_SQL uses an index scan (shadow_bars15_pkey or idx_shadow_bars15_tb)
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL enable_seqscan = off")
        p_c7d = "\n".join(
            r[0] for r in await conn.fetch(f"EXPLAIN {ss.C_7D_SQL}", test_syms, tb_now)
        )
    assert "shadow_bars15_pkey" in p_c7d or "idx_shadow_bars15_tb" in p_c7d

    # Next marks refresh and prune cache to _STATE_CACHE_MAX_MARKS
    _, hit4 = await ss._load_state_by_sym(
        wrapped, [s_full], mark + BAR15, tb_now + BAR15
    )
    assert hit4 is False
    _, hit5 = await ss._load_state_by_sym(
        wrapped, [s_full], mark + 2 * BAR15, tb_now + 2 * BAR15
    )
    assert hit5 is False
    assert len(ss._STATE_CACHE) == ss._STATE_CACHE_MAX_MARKS
    assert mark not in ss._STATE_CACHE


async def test_db_prefilter_candidates_matches_full_scan_exactly(
    shadow_db, monkeypatch
):
    """Prefiltering moving/rising coins skips flat coins & yields identical events."""
    conn, symbols = shadow_db
    tag = uuid4().hex[:6].upper()
    s_r1 = f"PR1{tag}-USDT-SWAP"
    s_dn = f"PDN{tag}-USDT-SWAP"
    s_r2 = f"PR2{tag}-USDT-SWAP"
    s_r2_ctrl = f"PC2{tag}-USDT-SWAP"
    s_flat = f"PFL{tag}-USDT-SWAP"
    all_syms = [s_r1, s_dn, s_r2, s_r2_ctrl, s_flat]
    symbols.extend(all_syms)

    mark = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    tb_now = mark - BAR15
    for sym in all_syms:
        await _insert_bn_symbol(conn, sym, now=mark)

    # Seed 22d of shadow_bars15 up to tb_now - 15m for all 5 symbols
    total_bars = 22 * 96 - 1
    start_tb = tb_now - total_bars * BAR15
    bar_rows: list[tuple] = []
    for i in range(total_bars):
        tb = start_tb + i * BAR15
        acc = 1.0 + (i % 100) * 0.01
        oic_r1 = 1000.0 if tb <= tb_now - 24 * HOUR else 1080.0
        days_ago = (tb_now - tb).total_seconds() / 86400.0
        c_ramp = 100.0 if days_ago >= 7.0 else 100.0 + 29.0 * (1.0 - days_ago / 7.0)
        bar_rows.append((s_r1, tb, 100.0, 101.0, 99.0, 20_000.0, acc, -1.2, oic_r1, 15))
        bar_rows.append((s_dn, tb, 100.0, 101.0, 99.0, 20_000.0, acc, 0.1, 1000.0, 15))
        bar_rows.append(
            (
                s_r2,
                tb,
                c_ramp,
                c_ramp * 1.01,
                c_ramp * 0.99,
                20_000.0,
                acc,
                -0.3,
                1000.0,
                15,
            )
        )
        bar_rows.append(
            (
                s_r2_ctrl,
                tb,
                c_ramp,
                c_ramp * 1.01,
                c_ramp * 0.99,
                20_000.0,
                acc,
                0.05,
                1000.0,
                15,
            )
        )
        bar_rows.append(
            (s_flat, tb, 100.0, 101.0, 99.0, 20_000.0, acc, 0.0, 1000.0, 15)
        )
    await conn.executemany(
        """
        INSERT INTO bn.shadow_bars15 (
            symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        bar_rows,
    )

    # 45m of final 1m rows [mark - 45m, mark):
    # - s_r1: +4% jump at 11:55 -> R1 (short_keg, side=+1)
    # - s_dn: -4% drop at 11:53 -> down push control (normal, side=-1)
    # - s_r2: crosses +31.5% 7d at 11:52, crowded short -> R2 (crowded)
    # - s_r2_ctrl: crosses +32% 7d at 11:52, neutral acc/frh -> Signal B (control)
    # - s_flat: +1% drift (100 -> 101), NOT a candidate!
    m1_rows: list[tuple] = []
    m_start = mark - timedelta(minutes=45)
    for k in range(45):
        ts = m_start + k * MINUTE
        c_r1 = 100.0 if ts < mark - 5 * MINUTE else 104.0
        c_dn = 100.0 if ts < mark - 7 * MINUTE else 96.0
        c_r2 = 129.0 if ts < mark - 8 * MINUTE else 131.5
        c_c2 = 129.0 if ts < mark - 8 * MINUTE else 132.0
        c_fl = 100.5 if ts < mark - 5 * MINUTE else 101.0
        for sym, px, oic, acc_v, fr in (
            (s_r1, c_r1, 1100.0, 0.85, -0.0005),
            (s_dn, c_dn, 1000.0, 1.50, 0.00008),
            (s_r2, c_r2, 1000.0, 0.60, -0.00024),
            (s_r2_ctrl, c_c2, 1000.0, 1.40, 0.00004),
            (s_flat, c_fl, 1000.0, 0.85, -0.0005),
        ):
            m1_rows.append(
                (
                    ts,
                    sym,
                    px,
                    px * 1.001,
                    px * 0.999,
                    px,
                    1500.0,
                    "VALID",
                    oic * px,
                    "VALID",
                    acc_v,
                    "VALID",
                    fr,
                    "VALID",
                    4 if sym == s_r1 else 8,
                    0.0,
                    0.0,
                    "NONE_OBSERVED",
                    0.0,
                    "VALID",
                    20_000.0,
                    20_000.0,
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

    state_sql_syms: list[list[str]] = []

    class SpyConn:
        def transaction(self, **kwargs):
            return conn.transaction(**kwargs)

        async def execute(self, *args, **kwargs):
            return await conn.execute(*args, **kwargs)

        async def fetchval(self, *args, **kwargs):
            return await conn.fetchval(*args, **kwargs)

        async def fetchrow(self, *args, **kwargs):
            return await conn.fetchrow(*args, **kwargs)

        async def fetch(self, sql, *args, **kwargs):
            if sql == ss.STATE_METRICS_SQL:
                state_sql_syms.append(sorted(args[0]))
            return await conn.fetch(sql, *args, **kwargs)

    spy = SpyConn()

    # 1) Prefiltered tick: STATE_METRICS_SQL runs ONLY for the 4 moving/rising coins!
    ss.clear_state_cache()
    res_pre = await ss.run_shadow_signals_tick(spy, now=mark + 2 * MINUTE)
    assert res_pre["state_candidates"] == 4
    assert state_sql_syms == [sorted([s_r1, s_dn, s_r2, s_r2_ctrl])]
    assert s_flat not in state_sql_syms[0]
    assert res_pre["signal_a_inserted"] == 2
    assert res_pre["signal_b_inserted"] == 2

    prefiltered_events = {
        (r["signal"], r["signal_group"], r["side"], r["symbol"], r["t"])
        for r in await conn.fetch(
            "SELECT signal, signal_group, side, symbol, t "
            "FROM bn.shadow_signal_events WHERE symbol = ANY($1::text[])",
            all_syms,
        )
    }
    assert prefiltered_events == {
        ("A", "short_keg", 1, s_r1, mark - 5 * MINUTE),
        ("A", "normal", -1, s_dn, mark - 7 * MINUTE),
        ("B", "crowded", 1, s_r2, mark - 8 * MINUTE),
        ("B", "control", 1, s_r2_ctrl, mark - 8 * MINUTE),
    }

    # 2) Full-scan equivalence: forcing all 5 symbols (incl. s_flat) through
    #    STATE_METRICS_SQL produces the EXACT same set of events.
    await conn.execute(
        "DELETE FROM bn.shadow_signal_events WHERE symbol = ANY($1::text[])", all_syms
    )
    ss.clear_state_cache()
    state_sql_syms.clear()
    monkeypatch.setattr(ss, "find_candidate_symbols", lambda *_a, **_kw: all_syms)
    res_full = await ss.run_shadow_signals_tick(spy, now=mark + 2 * MINUTE)
    assert res_full["state_candidates"] == 5
    assert state_sql_syms == [sorted(all_syms)]
    full_events = {
        (r["signal"], r["signal_group"], r["side"], r["symbol"], r["t"])
        for r in await conn.fetch(
            "SELECT signal, signal_group, side, symbol, t "
            "FROM bn.shadow_signal_events WHERE symbol = ANY($1::text[])",
            all_syms,
        )
    }
    assert full_events == prefiltered_events

    # 3) Zero-candidate tick (all coins flat) performs ZERO STATE_METRICS_SQL queries!
    ss.clear_state_cache()
    state_sql_syms.clear()
    monkeypatch.setattr(ss, "find_candidate_symbols", lambda *_a, **_kw: [])
    res_zero = await ss.run_shadow_signals_tick(spy, now=mark + 2 * MINUTE)
    assert res_zero["state_candidates"] == 0
    assert res_zero["state_cache_hit"] is True
    assert state_sql_syms == []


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


async def test_db_r1_paper_stopped_by_user_and_outcomes_untouched(shadow_db):
    """Flag off: no new R1 paper trades; open trades close once as stopped_by_user."""
    conn, symbols = shadow_db
    tag = uuid4().hex[:6].upper()
    s_open = f"STOPOPEN{tag}-USDT-SWAP"
    s_new = f"STOPNEW{tag}-USDT-SWAP"
    symbols.extend([s_open, s_new])

    # mark = 08:15 UTC; latest_final = 08:14 UTC; 08:00 UTC is an 8h funding settlement.
    mark = datetime(2026, 12, 22, 8, 15, tzinfo=UTC)
    tb_now = mark - BAR15  # 08:00
    latest_final = mark - MINUTE  # 08:14

    for sym in (s_open, s_new):
        await _insert_bn_symbol(conn, sym, now=mark)

    # Seed 8 days of 15-min history for s_new so it qualifies as R1 short_keg.
    bars_seed = []
    for i in range(1, 8 * 96 + 1):
        tb = tb_now - i * BAR15
        acc = 1.0 + (i % 600) * 0.002
        oic = 1000.0 if i >= 96 else 1100.0
        bars_seed.append(
            (s_new, tb, 100.0, 102.0, 98.0, 25_000.0, acc, -0.8, oic, 15),
        )
    bars_seed.append(
        (s_new, tb_now - BAR15, 100.0, 101.0, 99.0, 25_000.0, 0.85, -1.0, 1100.0, 15)
    )
    await conn.executemany(
        """
        INSERT INTO bn.shadow_bars15 (
            symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (symbol, tb) DO UPDATE
        SET c = EXCLUDED.c, acc = EXCLUDED.acc, frh = EXCLUDED.frh,
            oic = EXCLUDED.oic, valid_mins = EXCLUDED.valid_mins
        """,
        bars_seed,
    )

    # Existing open R1 paper trade on s_open: triggered at 07:45 -> entry_t = 07:47.
    open_ev_t = mark - 30 * MINUTE  # 07:45
    open_entry_t = open_ev_t + 2 * MINUTE  # 07:47
    open_ev_id = await conn.fetchval(
        ss.INSERT_EVENT_SQL,
        "A",
        "short_keg",
        1,
        s_open,
        open_ev_t,
        99.5,
        2_000_000.0,
        True,
        False,
        0.10,
        -1.0,
        0.85,
        0.10,
        0.10,
        0.04,
        0.50,
        0.10,
        json.dumps({"at_t": {"funding_interval_hours": 8}}),
    )
    await conn.execute(ss.UPDATE_PAIRED_ENTRY_SQL, open_ev_id, 100.0)

    # Seed finalized 1m bars from 07:30 through 08:14 for both symbols.
    m1_rows = []
    start_1m = mark - 45 * MINUTE  # 07:30
    for k in range(45):
        ts = start_1m + k * MINUTE
        # s_open holds at 107 until finished 08:14 close = 108.0; funding = -0.002
        c_open = 108.0 if ts == latest_final else 107.0
        m1_rows.append(
            (
                ts,
                s_open,
                c_open,
                c_open + 0.5,
                c_open - 0.5,
                c_open,
                1500.0,
                "VALID",
                1000.0 * c_open,
                "VALID",
                1.0,
                "VALID",
                -0.002,
                "VALID",
                8,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                50_000.0,
                50_000.0,
                "VALID",
            )
        )
        # s_new jumps +4.5% at 08:10 (mark - 5m), triggering a brand-new R1 event
        c_new = 100.0 if ts < mark - 5 * MINUTE else 104.5
        m1_rows.append(
            (
                ts,
                s_new,
                c_new,
                c_new * 1.001,
                c_new * 0.999,
                c_new,
                2000.0,
                "VALID",
                1100.0 * c_new,
                "VALID",
                0.85,
                "VALID",
                -0.0008,
                "VALID",
                8,
                0.0,
                0.0,
                "NONE_OBSERVED",
                0.0,
                "VALID",
                50_000.0,
                50_000.0,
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

    # 1) Default tick (r1_paper_enabled=False): detects new R1, closes open paper trade
    tick_now = mark + 2 * MINUTE
    res1 = await ss.run_shadow_signals_tick(conn, now=tick_now)
    assert res1["signal_a_inserted"] == 1
    assert res1["paired_closed"] == 1

    # Open trade closed once at latest_final (08:14) with stopped_by_user + 08:00 carry
    closed_row = await conn.fetchrow(
        "SELECT paired_entry_price, paired_exit_at, paired_exit_price, "
        "paired_exit_reason, paired_hold_minutes, paired_ret, paired_carry, "
        "paired_net, paired_done_at "
        "FROM bn.shadow_signal_events WHERE id = $1",
        open_ev_id,
    )
    assert closed_row is not None
    assert closed_row["paired_entry_price"] == pytest.approx(100.0)
    assert closed_row["paired_exit_at"] == latest_final
    assert closed_row["paired_exit_price"] == pytest.approx(108.0)
    assert closed_row["paired_exit_reason"] == "stopped_by_user"
    assert closed_row["paired_hold_minutes"] == int(
        (latest_final - open_entry_t).total_seconds() // 60
    )
    assert closed_row["paired_ret"] == pytest.approx(0.08)
    assert closed_row["paired_carry"] == pytest.approx(0.002)
    assert closed_row["paired_net"] == pytest.approx(0.08 + 0.002 - 0.003)
    assert closed_row["paired_done_at"] is not None

    # New R1 event has NO paper trade opened (all paired_* columns remain NULL)
    new_row = await conn.fetchrow(
        "SELECT id, t, paired_entry_price, paired_exit_at, paired_exit_price, "
        "paired_exit_reason, paired_hold_minutes, paired_ret, paired_carry, "
        "paired_net, paired_done_at "
        "FROM bn.shadow_signal_events WHERE symbol = $1 AND signal = 'A'",
        s_new,
    )
    assert new_row is not None
    for col in (
        "paired_entry_price",
        "paired_exit_at",
        "paired_exit_price",
        "paired_exit_reason",
        "paired_hold_minutes",
        "paired_ret",
        "paired_carry",
        "paired_net",
        "paired_done_at",
    ):
        assert new_row[col] is None, f"expected {col} to be NULL when flag is off"

    # 2) Second tick (flag off): idempotent, does not re-close or open paper trades
    res2 = await ss.run_shadow_signals_tick(conn, now=tick_now)
    assert res2["paired_closed"] == 0
    done_at_after = await conn.fetchval(
        "SELECT paired_done_at FROM bn.shadow_signal_events WHERE id = $1", open_ev_id
    )
    assert done_at_after == closed_row["paired_done_at"]

    # 3) 24h outcome pass STILL runs unchanged for the new R1 event
    new_entry_t = new_row["t"] + 2 * MINUTE
    out_24h_t = new_entry_t + 1439 * MINUTE
    await conn.execute(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol, price_open, price_high, price_low, price_close,
            volume_usd, trade_status, funding_rate, funding_status,
            funding_interval_hours, coverage, quality, age_seconds,
            source_flags, is_final
        ) VALUES (
            $1, $2, 115.0, 116.0, 114.0, 115.0,
            1000.0, 'VALID', -0.0008, 'VALID',
            8, 1.0, 1.0, 0, 0, TRUE
        )
        """,
        out_24h_t,
        s_new,
    )
    filled = await ss.run_outcomes_pass(
        conn, new_entry_t + 1442 * MINUTE, now=new_entry_t + 1445 * MINUTE
    )
    assert filled >= 1
    out_row = await conn.fetchrow(
        "SELECT outcome_done_at, p24h, paired_entry_price, paired_done_at "
        "FROM bn.shadow_signal_events WHERE id = $1",
        new_row["id"],
    )
    assert out_row["outcome_done_at"] is not None
    assert out_row["p24h"] == pytest.approx(115.0 / 104.5 - 1.0)
    assert out_row["paired_entry_price"] is None
    assert out_row["paired_done_at"] is None

    # 4) EXPLAIN sanity on bounded PENDING_OPEN_PAIRED_SQL
    plan = await conn.fetchval(
        f"EXPLAIN (FORMAT JSON) {ss.PENDING_OPEN_PAIRED_SQL}",
        latest_final,
        ss.DEFAULT_OUTCOME_BATCH,
    )
    assert plan is not None


def test_r3_premium_flip_detector_boundaries_and_cooldown():
    """Unit tests on synthetic 15m bars for every frozen R3 boundary & cooldown."""
    t0 = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)

    def _make_bars(
        n: int,
        *,
        low_idx: int = 10,
        low_px: float = 100.0,
        low_acc: float = 2.0,
        low_oic: float = 1000.0,
        trig_idx: int = 14,
        trig_close: float = 110.0,
        trig_acc: float = 1.70,
        trig_oic: float = 1030.0,
        trig_fr: float | None = 0.0001,
        trig_basis: float | None = 5.0,
        vol_per_bar: float = 30_000.0,
    ) -> list[dict]:
        rows = []
        for idx in range(n):
            row = {
                "tb": t0 + idx * BAR15,
                "l": 105.0,
                "c": 106.0,
                "acc": 2.0,
                "oic": 1000.0,
                "fr": 0.0001,
                "frh": 0.125,
                "basis": 5.0,
                "vol_usd": vol_per_bar,
            }
            if idx == low_idx:
                row["l"] = low_px
                row["c"] = low_px + 1.0
                row["acc"] = low_acc
                row["oic"] = low_oic
            if idx == trig_idx:
                row["c"] = trig_close
                row["acc"] = trig_acc
                row["oic"] = trig_oic
                row["fr"] = trig_fr
                row["basis"] = trig_basis
            rows.append(row)
        return rows

    # 1) Exact threshold pass: i-j == 4, up == +10%, accch == -15%, oich == +3%,
    #    fr > 0, basis > 0.
    base = _make_bars(15, vol_per_bar=200_000.0)
    trig, cd = ss.evaluate_r3_premium_flip_bar(base, target_tb=t0 + 14 * BAR15)
    assert trig is not None
    assert cd == t0 + 14 * BAR15
    assert trig["t"] == t0 + 15 * BAR15
    assert trig["low_time"] == t0 + 10 * BAR15
    assert trig["low_price"] == pytest.approx(100.0)
    assert trig["close"] == pytest.approx(110.0)
    assert trig["up"] == pytest.approx(0.10)
    assert trig["accch"] == pytest.approx(-0.15)
    assert trig["oich"] == pytest.approx(0.03)
    assert trig["funding"] == pytest.approx(0.0001)
    assert trig["basis"] == pytest.approx(5.0)

    # 2) i - j < 4 (low only 3 bars before) -> no trigger AND no cooldown latch
    too_close = _make_bars(15, low_idx=11, trig_idx=14)
    trig_close, cd_close = ss.evaluate_r3_premium_flip_bar(
        too_close, target_tb=t0 + 14 * BAR15
    )
    assert trig_close is None and cd_close is None

    # 3) up < 0.10 -> no trigger AND no cooldown latch
    low_up = _make_bars(15, trig_close=109.9)
    trig_up, cd_up = ss.evaluate_r3_premium_flip_bar(low_up, target_tb=t0 + 14 * BAR15)
    assert trig_up is None and cd_up is None

    # 4) accch > -0.15 -> no trigger, BUT cooldown latches on up/low breakout!
    bad_acc = _make_bars(15, trig_acc=1.71)  # -14.5%
    trig_acc, cd_acc = ss.evaluate_r3_premium_flip_bar(
        bad_acc, target_tb=t0 + 14 * BAR15
    )
    assert trig_acc is None
    assert cd_acc == t0 + 14 * BAR15

    # 5) oich < +0.03 -> no trigger, cooldown latches
    bad_oi = _make_bars(15, trig_oic=1029.0)  # +2.9%
    trig_oi, cd_oi = ss.evaluate_r3_premium_flip_bar(bad_oi, target_tb=t0 + 14 * BAR15)
    assert trig_oi is None
    assert cd_oi == t0 + 14 * BAR15

    # 6) funding <= 0 or NULL -> no trigger
    for bad_fr in (0.0, -0.0001, None):
        r, c = ss.evaluate_r3_premium_flip_bar(
            _make_bars(15, trig_fr=bad_fr), target_tb=t0 + 14 * BAR15
        )
        assert r is None and c == t0 + 14 * BAR15

    # 7) NULL basis or basis <= 0 -> no trigger
    for bad_bas in (None, 0.0, -2.5):
        r, c = ss.evaluate_r3_premium_flip_bar(
            _make_bars(15, trig_basis=bad_bas), target_tb=t0 + 14 * BAR15
        )
        assert r is None and c == t0 + 14 * BAR15

    # 8) acc & oic forward-fill <= 4 bars works; 5-bar gap blocks trigger
    ff_ok = _make_bars(16, low_idx=10, trig_idx=15)
    ff_ok[11]["acc"] = 1.65
    ff_ok[11]["oic"] = 1040.0
    for k in (12, 13, 14, 15):
        ff_ok[k]["acc"] = None
        ff_ok[k]["oic"] = None
    trig_ff4, _ = ss.evaluate_r3_premium_flip_bar(ff_ok, target_tb=t0 + 15 * BAR15)
    assert trig_ff4 is not None

    ff_5gap = _make_bars(17, low_idx=10, trig_idx=16)
    ff_5gap[11]["acc"] = 1.65
    ff_5gap[11]["oic"] = 1040.0
    for k in (12, 13, 14, 15, 16):
        ff_5gap[k]["acc"] = None
        ff_5gap[k]["oic"] = None
    trig_ff5, _ = ss.evaluate_r3_premium_flip_bar(ff_5gap, target_tb=t0 + 16 * BAR15)
    assert trig_ff5 is None

    # 9) Cooldown in multi-bar series:
    #    - bar 14 passes up/low ONLY (fails accch) -> latches cooldown for 96 bars!
    #    - bar 15 passes EVERYTHING, but is only +1 bar after bar 14 -> SUPPRESSED!
    #    - bar 110 (= 14 + 96) passes everything -> TRIGGERS with vol24/version_a!
    series = []
    for idx in range(115):
        row = {
            "tb": t0 + idx * BAR15,
            "l": 105.0,
            "c": 106.0,
            "acc": 2.0,
            "oic": 1000.0,
            "fr": 0.0001,
            "frh": 0.125,
            "basis": 5.0,
            "vol_usd": 30_000.0,  # 96 * 30k = 2.88M >= $2M -> version_a = True
        }
        if idx == 10:
            row["l"] = 100.0
        elif idx == 14:
            # Passes up >= 10% (latches cooldown), fails accch (2.0 -> 1.95 = -2.5%)
            row["c"] = 111.0
            row["acc"] = 1.95
            row["oic"] = 1050.0
        elif idx == 15:
            # Would pass every condition, but suppressed by bar 14 cooldown!
            row["c"] = 112.0
            row["acc"] = 1.60
            row["oic"] = 1060.0
        elif idx == 105:
            row["l"] = 100.0
        elif idx == 110:
            # 110 - 14 == 96 -> cooldown expired, triggers!
            row["c"] = 112.0
            row["acc"] = 1.60
            row["oic"] = 1060.0
        series.append(row)

    found_a = ss.scan_r3_premium_flip_series(series)
    assert len(found_a) == 1
    assert found_a[0]["bar_tb"] == t0 + 110 * BAR15
    assert found_a[0]["vol24"] == pytest.approx(96 * 30_000.0)
    assert found_a[0]["version_a"] is True

    # Same series with low volume (< $2M) STILL triggers (no volume filter), version_a=F
    low_vol_series = [{**r, "vol_usd": 5_000.0} for r in series]
    found_b = ss.scan_r3_premium_flip_series(low_vol_series)
    assert len(found_b) == 1
    assert found_b[0]["vol24"] == pytest.approx(96 * 5_000.0)
    assert found_b[0]["version_a"] is False


async def test_db_r3_premium_flip_end_to_end_rules_and_btc_excluded(shadow_db):
    """Real DB: R3 fires on altcoins (A & B), skips BTC & NULL basis, shows in rules."""
    conn, symbols = shadow_db
    tag = uuid4().hex[:6].upper()
    s_a = f"R3VA{tag}-USDT-SWAP"
    s_b = f"R3VB{tag}-USDT-SWAP"
    s_null = f"R3NB{tag}-USDT-SWAP"
    symbols.extend([s_a, s_b, s_null])

    mark = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    tb_now = mark - BAR15  # 05:45

    existing_btc = await conn.fetchval(
        "SELECT 1 FROM public.bn_symbols WHERE symbol = 'BTC-USDT-SWAP'"
    )
    if not existing_btc:
        symbols.append("BTC-USDT-SWAP")
    for sym in ("BTC-USDT-SWAP", s_a, s_b, s_null):
        await _insert_bn_symbol(conn, sym, now=mark)

    # Seed 96 prior 15m bars (up to tb_now - 15m); low at tb_now - 6*15m
    bars_seed = []
    low_offset = 6
    for sym, vol_bar in (
        ("BTC-USDT-SWAP", 500_000.0),
        (s_a, 30_000.0),  # 96 * 30k = 2.88M >= $2M -> version_a=True
        (s_b, 5_000.0),  # 96 * 5k  = 480k  <  $2M -> version_a=False
        (s_null, 30_000.0),
    ):
        for back in range(1, 96):
            tb = tb_now - back * BAR15
            lv = 100.0 if back == low_offset else 105.0
            cv = 101.0 if back == low_offset else 106.0
            bars_seed.append(
                (
                    sym,
                    tb,
                    cv,
                    cv + 1.0,
                    lv,
                    vol_bar,
                    2.0,
                    0.125,
                    1000.0,
                    0.0001,
                    5.0,
                    15,
                )
            )
    try:
        await conn.executemany(
            """
            INSERT INTO bn.shadow_bars15 (
                symbol, tb, c, h, l, vol_usd, acc, frh, oic, fr, basis, valid_mins
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            ON CONFLICT (symbol, tb) DO UPDATE
            SET c = EXCLUDED.c, l = EXCLUDED.l, vol_usd = EXCLUDED.vol_usd,
                acc = EXCLUDED.acc, oic = EXCLUDED.oic, fr = EXCLUDED.fr,
                basis = EXCLUDED.basis
            """,
            bars_seed,
        )

        # Seed finalized 1m bars for the finishing 15m bar [tb_now, mark) = [05:45, 06:00)
        m1_rows = []
        for sym, vol_min, basis_val, basis_st in (
            ("BTC-USDT-SWAP", 35_000.0, 6.0, "VALID"),
            (s_a, 2_000.0, 6.5, "VALID"),
            (s_b, 300.0, 4.0, "VALID"),
            (s_null, 2_000.0, None, "MISSING"),
        ):
            for m in range(15):
                ts = tb_now + m * MINUTE
                c_val = 112.0  # +12% above low=100 at tb_now - 6*15m
                m1_rows.append(
                    (
                        ts,
                        sym,
                        c_val,
                        c_val + 0.5,
                        c_val - 0.5,
                        c_val,
                        vol_min,
                        "VALID",
                        1050.0 * c_val,  # oic = 1050 (+5% >= +3%)
                        "VALID",
                        1.60,  # acc = 1.60 (-20% <= -15%)
                        "VALID",
                        0.00015,  # fr > 0
                        "VALID",
                        8,
                        basis_val,
                        basis_st,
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
                basis_mark_index_bps, basis_status,
                coverage, quality, age_seconds, source_flags, is_final
            ) VALUES (
                $1, $2,
                $3, $4, $5, $6,
                $7, $8,
                $9, $10,
                $11, $12,
                $13, $14, $15,
                $16, $17,
                1.0, 1.0, 0, 0, TRUE
            )
            """,
            m1_rows,
        )

        res = await ss.run_shadow_signals_tick(conn, now=mark + 2 * MINUTE)
        assert res["bars15_chunks"] == 1
        assert res["signal_c_inserted"] == 2

        rows = await conn.fetch(
            "SELECT symbol, signal, signal_group, side, t, price_c, "
            "paired_entry_price, paired_done_at, snapshot "
            "FROM bn.shadow_signal_events "
            "WHERE symbol = ANY($1::text[]) AND signal = 'C' "
            "ORDER BY symbol",
            ["BTC-USDT-SWAP", s_a, s_b, s_null],
        )
        by_sym = {str(r["symbol"]): r for r in rows}
        assert set(by_sym) == {s_a, s_b}
        assert "BTC-USDT-SWAP" not in by_sym
        assert s_null not in by_sym

        for sym, expected_va in ((s_a, True), (s_b, False)):
            ev = by_sym[sym]
            assert ev["signal_group"] == "premium_flip"
            assert ev["side"] == 1
            assert ev["t"] == mark
            assert ev["price_c"] == pytest.approx(112.0)
            assert ev["paired_entry_price"] is None
            assert ev["paired_done_at"] is None
            snap = json.loads(ev["snapshot"])
            assert snap["version_a"] is expected_va
            assert snap["up"] == pytest.approx(0.12)
            assert snap["accch"] == pytest.approx(-0.20)
            assert snap["oich"] == pytest.approx(0.05)
            assert snap["funding"] == pytest.approx(0.00015)
            assert snap["basis"] > 0.0
            assert snap["low_price"] == pytest.approx(100.0)
            assert snap["close"] == pytest.approx(112.0)
            assert snap["low_time"] == (tb_now - low_offset * BAR15).isoformat()
            assert (snap["vol24"] >= 2_000_000.0) is expected_va

        # s_null still latched cooldown on up/low breakout despite NULL basis!
        cd_null = await conn.fetchval(
            "SELECT last_breakout_tb FROM bn.shadow_r3_cooldown WHERE symbol = $1",
            s_null,
        )
        assert cd_null == tb_now

        # Idempotent rerun inserts 0 duplicates
        res2 = await ss.run_shadow_signals_tick(conn, now=mark + 2 * MINUTE)
        assert res2["signal_c_inserted"] == 0

        # Rules registry surfaces R3 alongside R1 & R2 with counts & recent triggers
        payload = await rules_registry.read_library_rules(
            conn, now=mark + 2 * MINUTE, venue="binance"
        )
        assert [r["code"] for r in payload["rules"]] == ["R1", "R2", "R3"]
        r3 = payload["rules"][2]
        assert r3["key"] == "r3_premium_flip"
        assert r3["label"] == "R3 上涨中散户转空+新空单（溢价）"
        assert r3["note"] == "离场：动态离场设计中，暂只记录"
        assert r3["min_n"] == 40
        assert r3["review_date"] == "2027-02-10"
        assert r3["triggers"]["count"] >= 2
        assert r3["version_counts"]["a"] >= 1
        assert r3["version_counts"]["b"] >= 1
        recent_syms = {item["symbol"] for item in r3["recent_triggers"]}
        assert {s_a, s_b}.issubset(recent_syms)

        # EXPLAIN sanity on bounded R3 queries
        for sql, params in (
            (ss.R3_WINDOW_BARS15_SQL, ([s_a, s_b], tb_now - 27 * BAR15, tb_now)),
            (ss.R3_COOLDOWN_LOAD_SQL, ([s_a, s_b], tb_now - 96 * BAR15)),
            (ss.R3_VOL24_SQL, ([s_a, s_b], tb_now)),
        ):
            plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *params)
            assert plan is not None
    finally:
        await conn.execute(
            "DELETE FROM bn.shadow_bars15 WHERE symbol = 'BTC-USDT-SWAP' "
            "AND tb >= $1 AND tb <= $2",
            tb_now - 96 * BAR15,
            tb_now,
        )
        await conn.execute(
            "DELETE FROM bn.market_features_1m WHERE symbol = 'BTC-USDT-SWAP' "
            "AND time >= $1 AND time < $2",
            tb_now,
            mark,
        )

"""Unit & DB integration tests for 5m program-written cycle reports (doc 91)."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import pytest

from backend.library import cycle_program_report as cpr

UTC = timezone.utc
M5 = timedelta(minutes=5)
HOUR = timedelta(hours=1)


def _bar(
    ts: datetime,
    *,
    symbol: str = "TEST-USDT-SWAP",
    o: float = 1.0,
    h: float | None = None,
    low: float | None = None,
    c: float = 1.0,
    vol: float = 100_000.0,
    delta: float = 0.0,
    trades: int = 200,
    oi: float = 10_000_000.0,
    fr: float = 0.00005,
    fr_iv: int = 4,
    basis_avg: float = 0.0,
    basis_min: float | None = None,
    basis_max: float | None = None,
    acc: float = 1.2,
    tacc: float = 1.2,
    tpos: float = 1.2,
    liq_status: str = "NOT_COLLECTED",
    lliq: float | None = None,
    sliq: float | None = None,
    liq_max: float | None = None,
    book_status: str = "NOT_COLLECTED",
    ask10: float | None = None,
    bid10: float | None = None,
    ask10_min: float | None = None,
    bid10_min: float | None = None,
    ask_t10: float | None = None,
    bid_t10: float | None = None,
    obi10: float | None = None,
    obi: float | None = None,
    spd_avg: float | None = None,
    spd_max: float | None = None,
    ask_ex: int = 0,
    bid_ex: int = 0,
    spot_status: str = "NO_SPOT_PAIR",
    svol: float | None = None,
    sbuy: float | None = None,
    sdelta: float | None = None,
    sprem: float | None = None,
) -> dict:
    hi = max(o, c) if h is None else max(h, o, c)
    lo = min(o, c) if low is None else min(low, o, c)
    buy = max(0.0, (vol + delta) / 2.0)
    sell = max(0.0, vol - buy)
    return {
        "symbol": symbol,
        "time": ts,
        "open": o,
        "high": hi,
        "low": lo,
        "close": c,
        "volume": vol / c if c > 0 else 0.0,
        "volume_usd": vol,
        "buy_volume_usd": buy,
        "sell_volume_usd": sell,
        "delta_usd": delta,
        "trade_count": trades,
        "avg_trade_size_usd": (vol / trades) if trades > 0 else None,
        "oi": oi,
        "oi_usd": oi * c,
        "oi_status": "VALID",
        "funding_rate": fr,
        "funding_interval_hours": fr_iv,
        "funding_status": "VALID",
        "basis_mark_index_bps_avg": basis_avg,
        "basis_mark_index_bps_last": basis_avg,
        "basis_mark_index_bps_min": basis_avg if basis_min is None else basis_min,
        "basis_mark_index_bps_max": basis_avg if basis_max is None else basis_max,
        "mark_close": c,
        "index_close": c,
        "basis_status": "VALID",
        "account_ls_ratio": acc,
        "account_ls_status": "VALID",
        "top_account_ls_ratio": tacc,
        "top_account_ls_status": "VALID",
        "top_position_ls_ratio": tpos,
        "top_position_ls_status": "VALID",
        "liq_status": liq_status,
        "long_liq_usd": lliq,
        "short_liq_usd": sliq,
        "liq_count": (
            1 if (lliq or sliq) else (0 if liq_status != "NOT_COLLECTED" else None)
        ),
        "long_liq_count": 1 if lliq else 0 if liq_status != "NOT_COLLECTED" else None,
        "short_liq_count": 1 if sliq else 0 if liq_status != "NOT_COLLECTED" else None,
        "liq_max_single_usd": liq_max,
        "book_status": book_status,
        "bid_depth_10bps_usd_avg": bid10,
        "ask_depth_10bps_usd_avg": ask10,
        "bid_depth_10bps_usd_min": bid10_min if bid10_min is not None else bid10,
        "ask_depth_10bps_usd_min": ask10_min if ask10_min is not None else ask10,
        "bid_depth_10_avg": bid_t10,
        "ask_depth_10_avg": ask_t10,
        "obi_10bps_avg": obi10,
        "obi_avg": obi,
        "spread_bps_avg": spd_avg,
        "spread_bps_max": spd_max,
        "bid_exhausted_minutes": bid_ex,
        "ask_exhausted_minutes": ask_ex,
        "spot_status": spot_status,
        "spot_volume_usd": svol,
        "spot_taker_buy_usd": sbuy,
        "spot_delta_usd": sdelta,
        "spot_trades": 50 if spot_status == "VALID" else None,
        "spot_share": (
            svol / (svol + vol)
            if spot_status == "VALID" and svol is not None and (svol + vol) > 0
            else None
        ),
        "spot_premium": sprem,
    }


def _make_leg_stats(**overrides) -> dict:
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    base = {
        "t0": t0,
        "t1": t0 + HOUR,
        "p0": 1.0,
        "p1": 1.1,
        "pct": 10.0,
        "n": 12,
        "hours": 1.0,
        "hi": 1.1,
        "hi_t": t0 + timedelta(minutes=55),
        "lo": 1.0,
        "lo_t": t0,
        "vol": 10_000_000.0,
        "buy_vol": 5_000_000.0,
        "sell_vol": 5_000_000.0,
        "delta": 0.0,
        "dr": 0.0,
        "vshare": 15.0,
        "vx": 2.0,
        "trades": 10_000,
        "ats": 1000.0,
        "atsx": 1.0,
        "oi0": 100_000_000.0,
        "oi1": 100_000_000.0,
        "doi": 0.0,
        "oi_max": 100_000_000.0,
        "oi_max_t": t0,
        "oi_min": 100_000_000.0,
        "oi_min_t": t0,
        "fr0": 0.005,
        "fr1": 0.005,
        "fr_min": 0.005,
        "fr_max": 0.005,
        "ih0": 4,
        "ih1": 4,
        "bavg": 0.0,
        "bmin": 0.0,
        "bmax": 0.0,
        "acc0": 1.2,
        "acc1": 1.2,
        "tacc0": 1.2,
        "tacc1": 1.2,
        "tpos0": 1.2,
        "tpos1": 1.2,
        "liq_ok": 0.0,
        "lliq": 0.0,
        "sliq": 0.0,
        "liq_count": None,
        "liq_max_single": None,
        "liq_peak_t": None,
        "book_ok": 0.0,
        "ask_med": None,
        "bid_med": None,
        "ask_min": None,
        "bid_min": None,
        "ask_t10_med": None,
        "bid_t10_med": None,
        "obi10": None,
        "obi": None,
        "spd_avg": None,
        "spd_max": None,
        "ask_ex": 0,
        "bid_ex": 0,
        "spot_ok": 0.0,
        "svol": 0.0,
        "sbuy": 0.0,
        "sdelta": 0.0,
        "sdr": None,
        "share": None,
        "prem0": None,
        "prem1": None,
        "prem_min": None,
        "prem_max": None,
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# 1. Rule engine unit tests (all 8 advisor bug fixes + 6 mechanisms)
# ---------------------------------------------------------------------------


def test_rule_branches_up_and_down_oi_delta_and_borderline_band():
    """Cover up/down x OI (clear/borderline/flat/down) x delta sign branches."""
    # Up + OI >= +2% + delta >= +1% -> active_chase_buy
    b, s, n, tags, q = cpr.judge_leg(
        _make_leg_stats(pct=12.0, doi=5.0, delta=300_000.0, dr=3.0),
        has_spot_pair=False,
    )
    assert "active_chase_buy" in tags and any("新开多单主动追买" in x for x in b)
    assert not s and not q

    # Up + borderline OI (+1.4%) + delta >= +1% -> 小幅加仓 (no hard cliff at 2%)
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=6.0, doi=1.4, delta=200_000.0, dr=2.0),
        has_spot_pair=False,
    )
    assert "active_chase_buy" in tags and any("小幅加仓" in x for x in b)

    # Up + OI >= +2% + delta <= -1% -> shorts_into_rise
    _, s, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=10.0, doi=6.0, delta=-200_000.0, dr=-2.0),
        has_spot_pair=False,
    )
    assert "shorts_into_rise" in tags and any("顶着涨势开空" in x for x in s)

    # Up + OI >= +2% + flat delta -> two_way_build, NO self-contradictory flat line
    _, _, n, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=8.0, doi=15.0, delta=20_000.0, dr=0.2),
        has_spot_pair=False,
    )
    assert "two_way_build" in tags
    assert not any("持仓均无明显变化" in x for x in n)

    # Up + OI <= -2% + negative delta (advisor Bug #4) -> NEVER claim 空头主动买回!
    b, _, n, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=5.0, doi=-10.0, delta=-30_000.0, dr=-0.3),
        has_spot_pair=False,
    )
    assert "short_covering" not in tags
    assert "passive_bid_unwind" in tags
    assert any("不能归因于空头主动买回" in x for x in n)
    assert not any("空头主动买回" in x for x in b)

    # Up + OI <= -2% + dr >= +0.5% -> short_covering
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=8.0, doi=-8.0, delta=150_000.0, dr=1.5),
        has_spot_pair=False,
    )
    assert "short_covering" in tags and any("空头主动买回平仓" in x for x in b)

    # Down + OI >= +2% + delta <= -1% + neg funding -> short_attack with confirmation
    _, s, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-12.0, doi=6.0, delta=-300_000.0, dr=-3.0, fr1=-0.03, bavg=-25.0
        ),
        has_spot_pair=False,
    )
    assert "short_attack" in tags
    assert any("新开空单主动打压" in x and "负费率/负基差印证" in x for x in s)

    # Down + OI >= +2% + delta >= +1% -> dip_buyers_trapped
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=-10.0, doi=5.0, delta=250_000.0, dr=2.5),
        has_spot_pair=False,
    )
    assert "dip_buyers_trapped" in tags and any("逆势开多抄底" in x for x in b)

    # Down + OI <= -2% + delta <= -0.5% + funding reverting -> voluntary_unwind
    _, s, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-15.0,
            doi=-9.0,
            delta=-200_000.0,
            dr=-2.0,
            fr0=0.05,
            fr1=0.008,
            ih1=4,
        ),
        has_spot_pair=False,
    )
    assert "voluntary_unwind" in tags
    assert any("多头主动卖出离场" in x and "费率向中性回落" in x for x in s)

    # Distribution absorption: flat/down (<= +1%) + perp buying + OI flat (>= -1%)
    _, s, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=0.2, doi=0.1, delta=300_000.0, dr=3.0),
        has_spot_pair=False,
    )
    assert "distribution_absorption" in tags and any("派发吸收" in x for x in s)


def test_liquidation_three_tiers_and_exact_status_enums():
    """Liquidation 3 tiers (<0.2%, 0.2-1%, >=1%) and exact status enum masking."""
    # <0.2% -> no squeeze callout
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=8.0, doi=-5.0, delta=100_000.0, dr=1.0, liq_ok=1.0, sliq=10_000.0
        ),
        has_spot_pair=False,
    )
    assert "short_squeeze" not in tags

    # 0.2%..1% (0.4%) -> qualified lower-bound participation (NOT short_squeeze)
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=8.0, doi=-5.0, delta=100_000.0, dr=1.0, liq_ok=1.0, sliq=40_000.0
        ),
        has_spot_pair=False,
    )
    assert "short_liq_participation" in tags
    assert "short_squeeze" not in tags
    assert any("空单强平参与" in x and "未达 1%" in x and "下限" in x for x in b)
    assert not any("空单被强平推升" in x for x in b)

    # >=1% (1.5%) -> significant liquidation shock
    b, _, _, tags, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=8.0, doi=-5.0, delta=100_000.0, dr=1.0, liq_ok=1.0, sliq=150_000.0
        ),
        has_spot_pair=False,
    )
    assert "short_squeeze" in tags
    assert any("空单被强平推升" in x and "显著强平冲击" in x and "下限" in x for x in b)

    # Down-leg mirror: 0.2%..<1% -> long_liq_participation; >=1% -> long_liquidation
    _, s_part_dn, _, tags_dn_part, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-8.0, doi=-5.0, delta=-100_000.0, dr=-1.0, liq_ok=1.0, lliq=40_000.0
        ),
        has_spot_pair=False,
    )
    assert "long_liq_participation" in tags_dn_part
    assert "long_liquidation" not in tags_dn_part
    assert any("多单强平参与" in x and "未达 1%" in x for x in s_part_dn)
    assert not any("多单被强平砸下" in x for x in s_part_dn)

    _, s_shock_dn, _, tags_dn_shock, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-8.0, doi=-5.0, delta=-100_000.0, dr=-1.0, liq_ok=1.0, lliq=150_000.0
        ),
        has_spot_pair=False,
    )
    assert "long_liquidation" in tags_dn_shock
    assert any("多单被强平砸下" in x and "显著强平冲击" in x for x in s_shock_dn)

    # Exact status masks: book MISSING != VALID; liq OBSERVED/NONE_OBSERVED == ok
    t0 = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    norm = cpr.normalize_5m_rows(
        [
            _bar(
                t0,
                liq_status="OBSERVED",
                sliq=1000.0,
                book_status="MISSING",
                ask10=5000.0,
                spot_status="PENDING",
            ),
            _bar(
                t0 + M5,
                liq_status="NONE_OBSERVED",
                book_status="VALID",
                ask10=6000.0,
                spot_status="VALID",
                svol=1000.0,
                sdelta=200.0,
            ),
            _bar(
                t0 + 2 * M5,
                liq_status="NOT_COLLECTED",
                book_status="NOT_COLLECTED",
                spot_status="NO_SPOT_PAIR",
            ),
        ]
    )
    assert [r["liq_ok"] for r in norm] == [True, True, False]
    assert [r["book_ok"] for r in norm] == [False, True, False]
    assert [r["spot_ok"] for r in norm] == [False, True, False]
    assert norm[0]["ask_depth_10bps_usd_avg"] is None  # MISSING masked to None


def test_spot_main_minor_none_opposite_and_premium_dislocation():
    """Spot-led vs minor vs NO_SPOT_PAIR, opposite flow, and >=3% premium."""
    # Spot main (>=10% share, sdr >= 2%) on up leg with flat perp delta -> spot_led
    b, _, _, tags, q = cpr.judge_leg(
        _make_leg_stats(
            pct=12.0,
            doi=0.5,
            delta=10_000.0,
            dr=0.1,
            spot_ok=1.0,
            svol=4_000_000.0,
            sdelta=400_000.0,
            sdr=10.0,
            share=28.6,
        ),
        has_spot_pair=True,
    )
    assert "spot_led" in tags and any("主要由币安现货推升" in x for x in b)
    assert not q

    # Spot minor (<10% share) -> NOT spot_led, routes to question
    _, _, n, tags, q = cpr.judge_leg(
        _make_leg_stats(
            pct=12.0,
            doi=0.5,
            delta=-10_000.0,
            dr=-0.1,
            spot_ok=1.0,
            svol=300_000.0,
            sdelta=50_000.0,
            sdr=16.7,
            share=3.0,
        ),
        has_spot_pair=True,
    )
    assert "external_or_passive_led" in tags
    assert any("币安现货仅占成交 3%" in x for x in n)
    assert q

    # NO_SPOT_PAIR -> exact wording "币安无现货交易对（未覆盖站外现货）"
    _, _, n, tags, _ = cpr.judge_leg(
        _make_leg_stats(pct=12.0, doi=0.5, delta=-10_000.0, dr=-0.1, spot_ok=0.0),
        has_spot_pair=False,
    )
    assert "external_or_passive_led" in tags
    assert any("币安无现货交易对（未覆盖站外现货）" in x for x in n)

    # Opposite flow + INIT-style -28% premium dislocation
    _, _, n, _, q = cpr.judge_leg(
        _make_leg_stats(
            pct=-15.0,
            doi=4.0,
            delta=300_000.0,
            dr=3.0,
            spot_ok=1.0,
            svol=3_000_000.0,
            sdelta=-450_000.0,
            sdr=-15.0,
            share=23.0,
            prem0=-12.0,
            prem1=-28.0,
            prem_min=-31.5,
            prem_max=-10.0,
        ),
        has_spot_pair=True,
    )
    assert any("方向相反" in x for x in n)
    assert any("折价最深 -31.5%" in x for x in n)
    assert len(q) >= 2


def test_ratios_oi_conditioned_and_never_mislabeled_small_accounts():
    """Advisor Bugs #2 & #3: accurate 3-ratio labels, OI-drop overclaim guard."""
    # OI up + acc up + tacc down + tpos up -> small vs large + within-whale skew
    _, _, n_up, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=8.0,
            doi=5.0,
            delta=200_000.0,
            dr=2.0,
            acc0=1.0,
            acc1=1.15,
            tacc0=1.2,
            tacc1=1.05,
            tpos0=1.1,
            tpos1=1.30,
        ),
        has_spot_pair=False,
    )
    joined_up = " ".join(n_up)
    assert "小账户" not in joined_up
    assert "全市场账户多空比" in joined_up and "大户账户多空比" in joined_up
    assert "非大户账户" in joined_up
    assert "少数重仓大户与多数大户方向分歧" in joined_up

    # OI down (-10%) + ratios rising -> anti-oi_drop_overclaim wording
    _, _, n_dn, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-8.0,
            doi=-10.0,
            delta=-200_000.0,
            dr=-2.0,
            acc0=1.0,
            acc1=1.20,
            tacc0=1.0,
            tacc1=1.25,
            tpos0=1.0,
            tpos1=1.15,
        ),
        has_spot_pair=False,
    )
    joined_dn = " ".join(n_dn)
    assert "不能判定为新多头进场" in joined_dn
    assert "加多" not in joined_dn


def test_funding_sign_direction_interval_switch_and_init_narrow_cap_guard():
    """Advisor Bug #1 + Fix 3: cap/floor clamps & intra-leg funding extremes."""
    t_mid = datetime(2026, 12, 20, 6, 0, tzinfo=UTC)
    # Negative funding narrowing (-0.0794% -> -0.0333%) -> NEVER say 多单拥挤!
    ft_nar = cpr.describe_funding(
        {
            "fr0": -0.0794,
            "fr1": -0.0333,
            "fr_min": -0.08,
            "fr_max": -0.03,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert ft_nar is not None
    assert "负费率收窄" in ft_nar and "空头付费压力缓解" in ft_nar
    assert "多单" not in ft_nar and "多头" not in ft_nar

    # Wide floor clamp (-2.0%): suppress crowding change, say 被交易所上下限压住
    ft_pin = cpr.describe_funding(
        {"fr0": -0.5, "fr1": -2.0, "fr_min": -2.0, "fr_max": -0.5, "ih0": 4, "ih1": 1},
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert ft_pin is not None
    assert "被交易所上下限压住" in ft_pin
    assert "不能据此判断拥挤变化" in ft_pin
    assert "负费率收窄" not in ft_pin
    assert "4h→1h" in ft_pin

    # INIT L13 narrowed floor clamp (-0.0050% with deep discount, >= narrow_since):
    narrow_at = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    ft_init_clamp = cpr.describe_funding(
        {
            "t1": narrow_at + timedelta(hours=1),
            "fr0": -1.7681,
            "fr1": -0.0050,
            "fr_min": -1.7681,
            "fr_max": -0.0050,
            "ih0": 1,
            "ih1": 4,
            "bavg": -818.0,
            "prem1": -51.3,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_at,
    )
    assert ft_init_clamp is not None
    assert "被交易所上下限压住" in ft_init_clamp
    assert "不能据此判断拥挤变化" in ft_init_clamp
    assert "压力缓解" not in ft_init_clamp and "负费率收窄" not in ft_init_clamp

    # INIT L7 intra-leg trough (-3.3974%) deeper than both endpoints (-1.46 -> -1.23)
    ft_l7 = cpr.describe_funding(
        {
            "fr0": -1.4652,
            "fr1": -1.2340,
            "fr_min": -3.3974,
            "fr_min_t": t_mid,
            "fr_max": -1.20,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert ft_l7 is not None
    assert "压力缓解" not in ft_l7
    assert "-3.3974%" in ft_l7 and "最低探至" in ft_l7

    # Calm neutral +0.0050% on narrowed cap coin must NOT trigger false cap clamp!
    ft_neutral = cpr.describe_funding(
        {
            "t1": narrow_at + timedelta(hours=2),
            "fr0": 0.005,
            "fr1": 0.005,
            "fr_min": -0.0071,
            "fr_max": 0.005,
            "ih0": 4,
            "ih1": 4,
            "bavg": -3.0,
            "prem1": -0.1,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_at,
    )
    assert ft_neutral is not None
    assert "被交易所上下限压住" not in ft_neutral
    assert "-0.0071%" in ft_neutral  # intra-leg trough still reported


def test_narrow_cap_time_scoped_init_series():
    """Fix round 2: narrowed cap applies ONLY on [narrow_since, inf) from bn_funding."""
    # Exact INIT public.bn_funding settled series (rates stored as decimals)
    settlements = [
        {"time": datetime(2026, 12, 19, 4, 0, tzinfo=UTC), "funding_rate": -0.000122},
        {"time": datetime(2026, 12, 19, 8, 0, tzinfo=UTC), "funding_rate": -0.000053},
        {"time": datetime(2026, 12, 22, 4, 0, tzinfo=UTC), "funding_rate": -0.0199177},
        {"time": datetime(2026, 12, 22, 8, 0, tzinfo=UTC), "funding_rate": -0.0200000},
        {"time": datetime(2026, 12, 22, 9, 0, tzinfo=UTC), "funding_rate": -0.0185313},
        {"time": datetime(2026, 12, 22, 10, 0, tzinfo=UTC), "funding_rate": -0.0110568},
        {"time": datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "funding_rate": -0.0000500},
        {"time": datetime(2026, 12, 22, 16, 0, tzinfo=UTC), "funding_rate": -0.0000500},
    ]
    narrow_since, observed = cpr.resolve_narrow_cap_since(
        settlements, cap_pct=0.005, floor_pct=-0.005
    )
    assert narrow_since == datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    assert observed is True

    # Pre-narrow INIT L6 (12-19 04:40-05:45 BJ -> 12-18 20:40-21:45 UTC): NOT a clamp
    ft_pre_l6 = cpr.describe_funding(
        {
            "t1": datetime(2026, 12, 19, 5, 45, tzinfo=UTC),
            "fr0": -0.0122,
            "fr1": -0.0053,
            "fr_min": -0.0122,
            "fr_max": -0.0053,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_since,
    )
    assert ft_pre_l6 is not None
    assert "被交易所上下限压住" not in ft_pre_l6
    assert "负费率收窄" in ft_pre_l6

    # Outside [narrow_since, inf), even exact -0.0050% must NOT trigger floor shortcut
    ft_pre_exact = cpr.describe_funding(
        {
            "t1": datetime(2026, 12, 19, 6, 0, tzinfo=UTC),
            "fr0": -0.0122,
            "fr1": -0.0050,
            "fr_min": -0.0122,
            "fr_max": -0.0050,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_since,
    )
    assert ft_pre_exact is not None
    assert "被交易所上下限压住" not in ft_pre_exact

    # When narrow_since is None (no proof of narrowing), -0.0050% must NOT trigger clamp
    ft_no_since = cpr.describe_funding(
        {
            "t1": datetime(2026, 12, 22, 14, 0, tzinfo=UTC),
            "fr0": -0.0122,
            "fr1": -0.0050,
            "fr_min": -0.0122,
            "fr_max": -0.0050,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=None,
    )
    assert ft_no_since is not None
    assert "被交易所上下限压住" not in ft_no_since

    # Post-narrow (>= 12-22 12:00 UTC) ending at -0.0050%: MUST be called a clamp
    ft_post = cpr.describe_funding(
        {
            "t1": datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "fr0": -1.1057,
            "fr1": -0.0050,
            "fr_min": -1.1057,
            "fr_max": -0.0050,
            "ih0": 1,
            "ih1": 4,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_since,
    )
    assert ft_post is not None
    assert "被交易所上下限压住（-0.0050%）" in ft_post
    assert "负费率收窄" not in ft_post

    # Full report check: pre-narrow -0.0053% not clamped, post-narrow -0.0050% clamped,
    # and 固定事件 prints 资金费上下限自 12-22 20:00 起被收窄至 ±0.0050% once.
    start = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)
    bars: list[dict] = []
    for i in range(-12, 0):
        bars.append(_bar(start + i * M5, o=1.0, c=1.0, vol=100_000.0, fr=-0.000122))
    # Rise 06:00 -> 10:00 UTC (48 bars): 1.0 -> 1.60, funding -0.0122% -> -0.0053%
    px = 1.0
    for i in range(48):
        nxt = 1.0 + (i + 1) * (0.60 / 48.0)
        fr_val = -0.000122 + (i + 1) * ((0.000122 - 0.000053) / 48.0)
        bars.append(
            _bar(
                start + i * M5,
                o=px,
                c=nxt,
                vol=500_000.0,
                delta=40_000.0,
                oi=10_000_000.0 + (i + 1) * 50_000.0,
                fr=fr_val,
                fr_iv=4,
            )
        )
        px = nxt
    # Fall 10:00 -> 14:00 UTC (48 bars): 1.60 -> 1.05, crosses 12:00 UTC narrow_since
    for j in range(48):
        idx = 48 + j
        ts = start + idx * M5
        nxt = max(1.05, 1.60 - (j + 1) * (0.55 / 48.0))
        fr_val = -0.0110568 if ts < narrow_since else -0.0000500
        ih_val = 1 if ts < narrow_since else 4
        bars.append(
            _bar(
                ts,
                o=px,
                c=nxt,
                vol=500_000.0,
                delta=-40_000.0,
                oi=12_400_000.0 - (j + 1) * 30_000.0,
                fr=fr_val,
                fr_iv=ih_val,
            )
        )
        px = nxt

    cycle = {
        "id": 516,
        "symbol": "INIT-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "end_at": start + 84 * M5,
        "rise_pct": 60.0,
        "fall_pct": 34.4,
        "hours_up": 4.0,
        "hours_down": 4.0,
    }
    meta = {
        "symbol": "INIT-USDT-SWAP",
        "funding_cap": 0.00005,
        "funding_floor": -0.00005,
        "funding_interval_hours": 4,
    }
    res = cpr.generate_program_report(
        cycle, bars, symbol_meta=meta, funding_settlements=settlements
    )
    md = res["report_md"]
    expected_ev = "资金费上下限自 12-22 20:00 起被收窄至 ±0.0050%"
    assert md.count(expected_ev) == 1
    pre_legs = [lg for lg in res["legs"] if lg["t1"] < narrow_since]
    post_legs = [lg for lg in res["legs"] if lg["t1"] >= narrow_since]
    assert pre_legs and post_legs
    pre_notes = " ".join(" ".join(lg["N"]) for lg in pre_legs)
    post_notes = " ".join(" ".join(lg["N"]) for lg in post_legs)
    assert "被交易所上下限压住" not in pre_notes
    assert "被交易所上下限压住（-0.0050%）" in post_notes


def test_wide_cap_uses_observed_extreme_and_fallback_says_cankaozhi():
    """Fix round 3: observed wide extreme >= 1.8%, fallback says 参考值, cap >= fr."""
    # 1) INIT-like: bn_funding settled at -2.00000% -> wide cap is ±2.00%, not ±1.80%
    settlements_2pct = [
        {"time": datetime(2026, 12, 22, 4, 0, tzinfo=UTC), "funding_rate": -0.0199177},
        {"time": datetime(2026, 12, 22, 8, 0, tzinfo=UTC), "funding_rate": -0.0200000},
        {"time": datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "funding_rate": -0.0000500},
    ]
    eff_cap, eff_flr, is_narrow, is_fb = cpr.resolve_wide_cap_floor(
        cap_pct=0.005, floor_pct=-0.005, funding_settlements=settlements_2pct
    )
    assert eff_cap == pytest.approx(2.0)
    assert eff_flr == pytest.approx(-2.0)
    assert is_narrow is True and is_fb is False

    # Full report: pre-narrow leg ending at -2.0000% prints (-2.00%), never (-1.80%)
    start = datetime(2026, 12, 22, 4, 0, tzinfo=UTC)
    bars_2pct: list[dict] = []
    for i in range(-12, 0):
        bars_2pct.append(_bar(start + i * M5, o=1.0, c=1.0, vol=100_000.0, fr=-0.001))
    px = 1.0
    for i in range(48):  # 04:00 -> 08:00 UTC rise, ending at -2.0000% floor
        nxt = 1.0 + (i + 1) * (0.60 / 48.0)
        fr_v = -0.015 if i < 36 else -0.0200000
        bars_2pct.append(
            _bar(start + i * M5, o=px, c=nxt, vol=500_000.0, fr=fr_v, fr_iv=1)
        )
        px = nxt
    for j in range(48):  # 08:00 -> 12:00 UTC fall
        nxt = max(1.05, 1.60 - (j + 1) * (0.55 / 48.0))
        bars_2pct.append(
            _bar(start + (48 + j) * M5, o=px, c=nxt, vol=500_000.0, fr=-0.005, fr_iv=1)
        )
        px = nxt
    cycle = {
        "id": 516,
        "symbol": "INIT-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "end_at": start + 84 * M5,
        "rise_pct": 60.0,
        "fall_pct": 34.4,
        "hours_up": 4.0,
        "hours_down": 4.0,
    }
    meta_narrow = {
        "symbol": "INIT-USDT-SWAP",
        "funding_cap": 0.00005,
        "funding_floor": -0.00005,
        "funding_interval_hours": 4,
    }
    res_2pct = cpr.generate_program_report(
        cycle, bars_2pct, symbol_meta=meta_narrow, funding_settlements=settlements_2pct
    )
    md_2pct = res_2pct["report_md"]
    assert "资金费被交易所上下限压住（-2.00%）" in md_2pct
    assert "贴近极端上下限（±2.00%，" in md_2pct
    assert "1.80%" not in md_2pct

    # 2) True fallback: nothing >= 1.80% observed (max 1.70%) -> explicitly say 参考值
    settlements_fb = [
        {"time": datetime(2026, 12, 22, 8, 0, tzinfo=UTC), "funding_rate": -0.0170},
        {"time": datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "funding_rate": -0.00005},
    ]
    eff_c2, eff_f2, is_n2, is_fb2 = cpr.resolve_wide_cap_floor(
        cap_pct=0.005, floor_pct=-0.005, funding_settlements=settlements_fb
    )
    assert eff_c2 == pytest.approx(1.8)
    assert eff_f2 == pytest.approx(-1.8)
    assert is_n2 is True and is_fb2 is True

    bars_fb = [
        {**b, "funding_rate": -0.0170 if b["funding_rate"] <= -0.015 else -0.005}
        for b in bars_2pct
    ]
    res_fb = cpr.generate_program_report(
        cycle, bars_fb, symbol_meta=meta_narrow, funding_settlements=settlements_fb
    )
    md_fb = res_fb["report_md"]
    assert "资金费被交易所上下限压住（参考值 -1.80%）" in md_fb
    assert "贴近极端上下限（参考值 ±1.80%，" in md_fb

    # 3) Same-line invariant: cap printed is never smaller in magnitude than funding
    ft_2 = cpr.describe_funding(
        {"fr0": -1.5, "fr1": -2.0, "fr_min": -2.0, "fr_max": -1.5, "ih0": 1, "ih1": 1},
        cap_pct=0.005,
        floor_pct=-0.005,
    )
    assert ft_2 is not None
    assert "（-2.00%）" in ft_2 and "1.80%" not in ft_2 and "参考值" not in ft_2

    ft_20049 = cpr.describe_funding(
        {
            "fr0": -1.5,
            "fr1": -2.0049,
            "fr_min": -2.0049,
            "fr_max": -1.5,
            "ih0": 1,
            "ih1": 1,
        },
        cap_pct=0.005,
        floor_pct=-0.005,
    )
    assert ft_20049 is not None
    assert "（-2.0049%）" in ft_20049

    ft_intra = cpr.describe_funding(
        {
            "fr0": -1.4652,
            "fr1": -1.2340,
            "fr_min": -3.3974,
            "fr_max": -1.20,
            "ih0": 4,
            "ih1": 4,
        },
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert ft_intra is not None
    assert "段内预测资金费最低 -3.3974%（结算下限 -2.00%）" in ft_intra
    assert "1.80%" not in ft_intra


def test_settled_cap_2pct_preserved_over_5m_predicted_3_3974():
    """Fix round 5 #2: settled -2.00% cap beats 5m predicted -3.3974% spike."""
    settlements = [
        {"time": datetime(2026, 12, 22, 4, 0, tzinfo=UTC), "funding_rate": -0.0199177},
        {"time": datetime(2026, 12, 22, 8, 0, tzinfo=UTC), "funding_rate": -0.0200000},
        {"time": datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "funding_rate": -0.0000500},
    ]
    start = datetime(2026, 12, 22, 2, 0, tzinfo=UTC)
    bars: list[dict] = []
    for i in range(-12, 0):
        bars.append(_bar(start + i * M5, o=1.0, c=1.0, vol=100_000.0, fr=-0.001))
    px = 1.0
    # 02:00 -> 06:00 UTC rise (48 bars): hits -3.3974% 5m predicted spike mid-leg
    for i in range(48):
        nxt = 1.0 + (i + 1) * (0.60 / 48.0)
        fr_v = -0.033974 if i == 12 else -0.005
        bars.append(_bar(start + i * M5, o=px, c=nxt, vol=500_000.0, fr=fr_v, fr_iv=1))
        px = nxt
    # 06:00 -> 10:00 UTC fall (48 bars): ends sitting right on settled -2.0000% floor
    for j in range(48):
        nxt = max(1.05, 1.60 - (j + 1) * (0.55 / 48.0))
        fr_v = -0.015 if j < 30 else -0.0200000
        bars.append(
            _bar(start + (48 + j) * M5, o=px, c=nxt, vol=500_000.0, fr=fr_v, fr_iv=1)
        )
        px = nxt

    eff_cap, eff_flr, is_narrow, is_fb = cpr.resolve_wide_cap_floor(
        cap_pct=0.005,
        floor_pct=-0.005,
        funding_settlements=settlements,
        rows_5m=bars,
    )
    assert eff_cap == pytest.approx(2.0)
    assert eff_flr == pytest.approx(-2.0)
    assert is_narrow is True and is_fb is False

    cycle = {
        "id": 516,
        "symbol": "INIT-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "end_at": start + 84 * M5,
        "rise_pct": 60.0,
        "fall_pct": 34.4,
        "hours_up": 4.0,
        "hours_down": 4.0,
    }
    meta = {
        "symbol": "INIT-USDT-SWAP",
        "funding_cap": 0.00005,
        "funding_floor": -0.00005,
        "funding_interval_hours": 4,
    }
    res = cpr.generate_program_report(
        cycle, bars, symbol_meta=meta, funding_settlements=settlements
    )
    md = res["report_md"]
    assert "结算上下限 ±2.00%" in md
    assert "预测资金费最低 -3.3974%" in md
    assert "±3.3974%" not in md
    assert "资金费被交易所上下限压住（-2.00%）" in md


def test_leg_cap_pruning_keeps_major_swings_relaxes_to_10_and_splits_resolv_l10():
    """Fix round 6: soft caps never merge >=th swings; INIT +22.7% rally stays own."""
    # Part A: exact INIT-like fall — +22.7% 31h counter-rally (0.2836 -> 0.3480)
    # followed by 7+ swings >30% (total >10 fall legs) plus tiny <th flat splits.
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    px = 0.158
    oi = 65_000_000.0
    idx = 0

    def _append_seg(
        n_bars: int,
        p_end: float,
        oi_end: float,
        *,
        delta_per_bar: float = 0.0,
        fr_start: float = -0.001,
        fr_end: float = -0.001,
    ) -> None:
        nonlocal px, oi, idx
        p_start, oi_start = px, oi
        for k in range(n_bars):
            frac = (k + 1) / float(n_bars)
            nxt = p_start + (p_end - p_start) * frac
            oi_v = oi_start + (oi_end - oi_start) * frac
            fr_v = fr_start + (fr_end - fr_start) * frac
            bars.append(
                _bar(
                    t0 + idx * M5,
                    o=px,
                    c=nxt,
                    vol=500_000.0,
                    delta=delta_per_bar,
                    oi=oi_v,
                    fr=fr_v,
                )
            )
            px, oi = nxt, oi_v
            idx += 1

    _append_seg(24, 0.364, 106_000_000.0, delta_per_bar=20_000.0)  # peak=0.364
    _append_seg(12, 0.244, 103_000_000.0, delta_per_bar=-15_000.0)  # -33% crash
    _append_seg(18, 0.284, 75_000_000.0, fr_start=-0.008, fr_end=0.00005)  # +16.4%
    # Tiny <th flat noise (must be pruned to approach cap)
    _append_seg(18, 0.277, 76_000_000.0, fr_start=-0.0005, fr_end=0.00005)
    _append_seg(13, 0.284, 75_500_000.0, fr_start=0.00005, fr_end=0.00005)
    # 31h +22.7% counter-rally (0.284 -> 0.348) with net buy + OI up -> own leg!
    _append_seg(120, 0.348, 95_000_000.0, delta_per_bar=35_000.0)
    # Followed by 7 swings >30% (total >10 fall legs -> soft cap exceeded!)
    _append_seg(24, 0.160, 74_000_000.0, delta_per_bar=-30_000.0)  # -54% crash
    _append_seg(24, 0.250, 66_000_000.0, delta_per_bar=25_000.0)  # +56% squeeze
    _append_seg(12, 0.163, 70_000_000.0, delta_per_bar=-35_000.0)  # -35% crash
    _append_seg(24, 0.226, 63_000_000.0, delta_per_bar=20_000.0)  # +39% bounce
    _append_seg(24, 0.155, 72_000_000.0, delta_per_bar=-40_000.0)  # -31% crash
    _append_seg(12, 0.195, 65_000_000.0, delta_per_bar=20_000.0)  # +26% bounce
    _append_seg(18, 0.108, 88_000_000.0, delta_per_bar=-45_000.0)  # -45% crash
    _append_seg(14, 0.200, 75_000_000.0, delta_per_bar=35_000.0)  # +85% squeeze
    _append_seg(18, 0.113, 83_000_000.0, delta_per_bar=-20_000.0)  # -43% dump

    cycle = {
        "id": 516,
        "symbol": "INIT-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": t0,
        "end_at": t0 + (idx - 12) * M5,
        "rise_pct": 130.0,
        "fall_pct": 70.0,
        "hours_up": 2.0,
        "hours_down": 30.0,
    }
    res = cpr.generate_program_report(cycle, bars)
    md = res["report_md"]
    assert "分段上限放宽" not in md
    assert "本周期波动极大" not in md  # 13 legs < 20 threshold
    fall_legs = [lg for lg in res["legs"] if lg["t0"] >= t0 + 24 * M5]
    assert len(fall_legs) > 10  # soft cap keeps all >=th swings regardless of count

    # +22.7% counter-rally (0.284 -> 0.348) is its own positive leg (NOT 抄底!)
    rally_legs = [lg for lg in fall_legs if lg["p1"] >= 0.34 and lg["pct"] >= 20.0]
    assert rally_legs
    assert "逆势开多抄底" not in " ".join(rally_legs[0]["B"] + rally_legs[0]["N"])
    # Subsequent -54% crash & +56% squeeze stay separate
    assert any(
        lg["p0"] >= 0.34 and lg["p1"] <= 0.17 and lg["pct"] <= -50.0 for lg in fall_legs
    )
    assert any(
        lg["p0"] <= 0.17 and lg["p1"] >= 0.24 and lg["pct"] >= 50.0 for lg in fall_legs
    )

    # Part B: RESOLV L10 (+18.6% rally then 20-min -19.2% crash) stays split
    t1 = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    bars_r: list[dict] = []
    px_r = 1.0
    oi_r = 300_000_000.0
    idx_r = 0

    def _add_r(n_bars: int, p_end: float, oi_end: float, d_bar: float = 0.0) -> None:
        nonlocal px_r, oi_r, idx_r
        p0, o0 = px_r, oi_r
        for k in range(n_bars):
            frac = (k + 1) / float(n_bars)
            nxt = p0 + (p_end - p0) * frac
            ov = o0 + (oi_end - o0) * frac
            bars_r.append(
                _bar(t1 + idx_r * M5, o=px_r, c=nxt, vol=400_000.0, delta=d_bar, oi=ov)
            )
            px_r, oi_r = nxt, ov
            idx_r += 1

    _add_r(24, 1.40, 440_000_000.0, 20_000.0)  # peak=1.40
    _add_r(24, 1.11, 370_000_000.0, -10_000.0)  # L7: -20.7%
    _add_r(96, 0.95, 330_000_000.0, -15_000.0)  # L8: -14.4%, OI unwind
    _add_r(96, 0.80, 380_000_000.0, -15_000.0)  # L9: -15.8%, OI buildup
    _add_r(12, 0.773, 378_000_000.0, -2_000.0)  # tiny pre-dip (-3.4%)
    _add_r(24, 0.917, 420_000_000.0, 30_000.0)  # L10a: +18.6% rally
    _add_r(4, 0.741, 415_000_000.0, -25_000.0)  # L10b: 20m -19.2% crash
    _add_r(36, 0.806, 358_000_000.0, 10_000.0)  # L11: +8.8%, OI -14%
    _add_r(120, 0.833, 405_000_000.0, -5_000.0)  # L12: flat +13% OI
    _add_r(120, 0.808, 330_000_000.0, 5_000.0)  # L13: flat -18% OI
    _add_r(120, 0.766, 375_000_000.0, -10_000.0)  # L14: flat +14% OI

    cy_r = {
        "id": 525,
        "symbol": "RESOLV-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": t1,
        "end_at": t1 + (idx_r - 12) * M5,
        "rise_pct": 40.0,
        "fall_pct": 47.0,
        "hours_up": 2.0,
        "hours_down": 54.0,
    }
    res_r = cpr.generate_program_report(cy_r, bars_r)
    f_r = [lg for lg in res_r["legs"] if lg["t0"] >= t1 + 24 * M5]
    # The +18.6% rally peak (0.917) and 20m -19.2% crash (0.741) remain separate legs
    assert any(lg["p1"] >= 0.90 and lg["pct"] >= 12.0 for lg in f_r)
    assert any(
        lg["p0"] >= 0.90 and lg["p1"] <= 0.76 and lg["pct"] <= -15.0 for lg in f_r
    )


def test_narrow_cap_mid_interval_5m_switch_init_l15():
    """Fix round 4 #1: 5m predicted funding detects mid-interval cap narrowing."""
    # Settled rates at 10:00 UTC (18:00 BJ) and 12:00 UTC (20:00 BJ),
    # while 5m predicted funding flips to -0.0050% at 10:15 UTC (18:15 BJ).
    settlements = [
        {"time": datetime(2026, 12, 22, 10, 0, tzinfo=UTC), "funding_rate": -0.0110568},
        {"time": datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "funding_rate": -0.0000500},
    ]
    start = datetime(2026, 12, 22, 5, 0, tzinfo=UTC)
    switch_t = datetime(2026, 12, 22, 10, 15, tzinfo=UTC)  # 18:15 BJ
    bars: list[dict] = []
    for i in range(-12, 0):
        bars.append(_bar(start + i * M5, o=1.0, c=1.0, vol=100_000.0, fr=-0.015))
    px = 1.0
    # 05:00 -> 09:00 UTC rise (48 bars): 1.0 -> 1.60
    for i in range(48):
        nxt = 1.0 + (i + 1) * (0.60 / 48.0)
        bars.append(
            _bar(start + i * M5, o=px, c=nxt, vol=500_000.0, fr=-0.015, fr_iv=1)
        )
        px = nxt
    # 09:00 -> 11:00 UTC fall (24 bars, 17:00-19:00 BJ): crosses 18:15 BJ switch!
    for j in range(24):
        ts = start + (48 + j) * M5
        nxt = max(1.05, 1.60 - (j + 1) * (0.55 / 24.0))
        fr_v = -0.017681 if ts < switch_t else -0.0000500
        bars.append(_bar(ts, o=px, c=nxt, vol=500_000.0, fr=fr_v, fr_iv=1))
        px = nxt
    # 11:00 -> 12:05 UTC post-end bars (still -0.0050%)
    for j in range(13):
        ts = start + (72 + j) * M5
        bars.append(_bar(ts, o=px, c=px, vol=100_000.0, fr=-0.0000500, fr_iv=4))

    ns, obs = cpr.resolve_narrow_cap_since(
        settlements, cap_pct=0.005, floor_pct=-0.005, rows_5m=bars
    )
    assert ns == switch_t and obs is True

    cycle = {
        "id": 516,
        "symbol": "INIT-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "end_at": start + 60 * M5,  # +1h = 11:00 UTC (19:00 BJ), before 20:00 settled
        "rise_pct": 60.0,
        "fall_pct": 34.4,
        "hours_up": 4.0,
        "hours_down": 2.0,
    }
    meta = {
        "symbol": "INIT-USDT-SWAP",
        "funding_cap": 0.00005,
        "funding_floor": -0.00005,
        "funding_interval_hours": 4,
    }
    res = cpr.generate_program_report(
        cycle, bars, symbol_meta=meta, funding_settlements=settlements
    )
    md = res["report_md"]
    assert "资金费上下限自 12-22 18:15 起被收窄至 ±0.0050%" in md
    fall_legs = [lg for lg in res["legs"] if lg["t1"] >= switch_t]
    assert fall_legs
    fall_notes = " ".join(" ".join(lg["N"]) for lg in fall_legs)
    assert "被交易所上下限压住（-0.0050%）" in fall_notes
    assert "负费率收窄" not in fall_notes and "压力缓解" not in fall_notes


def test_fall_threshold_capped_15pct_and_wide_range_never_hengpan():
    """Fix round 4 #2 & #3: th_fall<=15%, no 横盘 on wide range, both hi & lo shown."""
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    # 2h rise: 1.0 -> 2.0
    px = 1.0
    for i in range(24):
        nxt = 1.0 + (i + 1) * (1.0 / 24.0)
        bars.append(_bar(t0 + i * M5, o=px, c=nxt, vol=500_000.0))
        px = nxt
    # Wild fall with 10 alternating >=22% swings + a deep -41%/+31% swing
    waypoints = [
        1.55,
        1.92,
        1.48,
        1.85,
        1.42,
        1.78,
        1.05,  # -41% crash low
        1.38,  # +31% bounce
        1.08,
        1.34,
        1.04,
        1.28,
        0.95,
    ]
    idx = 24
    for wp in waypoints:
        p_start = px
        for k in range(6):
            nxt = p_start + (wp - p_start) * ((k + 1) / 6.0)
            bars.append(_bar(t0 + idx * M5, o=px, c=nxt, vol=400_000.0))
            px = nxt
            idx += 1

    cy = cpr.normalize_5m_rows(bars)
    seg = cpr.segment_cycle_5m(cy, rise_frac=1.0, fall_frac=0.85)
    assert seg["th_rise"] <= 0.12
    assert seg["th_fall"] <= 0.15
    assert seg["cap_exceeded"] is True
    piv = seg["pivots"]
    peak_pos = piv.index(seg["peak_idx"])
    # Soft cap: none of the 13 >=22% swings are merged away
    assert (len(piv) - 1 - peak_pos) == 13

    # Wide intra-leg range (>15% or >2*th) must NEVER be labeled 横盘
    lbl_init_l12 = cpr._name_leg(
        {"pct": -1.5, "hi": 0.25, "lo": 0.163},
        12,
        peak_idx=5,
        th_rise=0.08,
        th_fall=0.12,
    )
    assert "横盘" not in lbl_init_l12 and lbl_init_l12 == "跌段宽幅震荡"

    lbl_2x_th = cpr._name_leg(
        {"pct": 1.0, "hi": 1.14, "lo": 1.00},
        2,
        peak_idx=5,
        th_rise=0.06,
        th_fall=0.08,
    )
    assert "横盘" not in lbl_2x_th and lbl_2x_th == "涨段宽幅震荡"

    lbl_true_flat = cpr._name_leg(
        {"pct": 1.0, "hi": 1.05, "lo": 1.00},
        2,
        peak_idx=5,
        th_rise=0.06,
        th_fall=0.08,
    )
    assert lbl_true_flat == "涨段横盘"

    # Item #3: intra-leg range > 1.5 * |move| prints BOTH 段内最高 and 段内最低
    b2: list[dict] = []
    for i in range(12):  # 1h rise 1.0 -> 1.80 (peak at bar 11)
        p0 = 1.0 + i * (0.80 / 12.0)
        p1 = 1.0 + (i + 1) * (0.80 / 12.0)
        b2.append(_bar(t0 + i * M5, o=p0, c=p1, vol=500_000.0))
    # 2h fall 1.80 -> 1.74 (-3.3%) with intra-leg 1.79 / 1.67 (range 7.2% > 1.5*3.3%,
    # both < th_f=9% zigzag split & < div_th=4.5% endpoint divergence!)
    for j in range(24):
        p0 = 1.78 - j * (0.04 / 24.0)
        p1 = 1.78 - (j + 1) * (0.04 / 24.0)
        hi_v = 1.79 if j == 6 else None
        lo_v = 1.67 if j == 16 else None
        b2.append(_bar(t0 + (12 + j) * M5, o=p0, h=hi_v, low=lo_v, c=p1, vol=400_000.0))
    c2 = {
        "id": 525,
        "symbol": "RESOLV-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": t0,
        "end_at": t0 + 24 * M5,
        "rise_pct": 80.0,
        "fall_pct": 50.0,
        "hours_up": 1.0,
        "hours_down": 2.0,
    }
    res2 = cpr.generate_program_report(c2, b2)
    md2 = res2["report_md"]
    assert "段内最高 1.79" in md2 and "段内最低 1.67" in md2


def test_oi_reversal_regime_split_at_turning_bar():
    """Fix round 4 #4: >=10% OI reversal splits at turning bar so OI doesn't cancel."""
    t0 = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    # 2h rise: 1.0 -> 1.50, OI -> 407.4M
    px = 1.0
    for i in range(24):
        nxt = 1.0 + (i + 1) * (0.50 / 24.0)
        oi_v = 300_000_000.0 + (i + 1) * (107_400_000.0 / 24.0)
        bars.append(_bar(t0 + i * M5, o=px, c=nxt, vol=500_000.0, oi=oi_v))
        px = nxt
    # 16h fall leg (192 bars): gentle price drift 1.50 -> 1.44 while OI drops -10%
    # (407.4M -> 366.8M at bar 95) then rallies +10.1% (-> 403.7M, net OI -0.9%!)
    turn_rel = 95
    for j in range(192):
        nxt = 1.50 - (j + 1) * (0.06 / 192.0)
        if j <= turn_rel:
            oi_v = 407_400_000.0 - (j / turn_rel) * 40_600_000.0
        else:
            frac = (j - turn_rel) / (191 - turn_rel)
            oi_v = 366_800_000.0 + frac * 36_900_000.0
        bars.append(_bar(t0 + (24 + j) * M5, o=px, c=nxt, vol=400_000.0, oi=oi_v))
        px = nxt

    cy = cpr.normalize_5m_rows(bars)
    seg = cpr.segment_cycle_5m(cy, rise_frac=0.50, fall_frac=0.04)
    expected_cut = 23 + turn_rel  # peak=23, fall starts at 24..215
    assert any(abs(cut - expected_cut) <= 2 for cut in seg["mega_cuts"])


def test_funding_intraleg_sign_flip_and_high_vol_absorption():
    """Fix round 4 #5 & #6: intra-leg funding sign flip + high-vol absorption."""
    # #5 INIT L11: -0.3659% -> -0.6143% but spiked to +0.2685% at 12-22 02:00 BJ
    ft_flip = cpr.describe_funding(
        {
            "fr0": -0.3659,
            "fr1": -0.6143,
            "fr_min": -0.6143,
            "fr_max": 0.2685,
            "fr_max_t": datetime(2026, 12, 21, 18, 0, tzinfo=UTC),
            "ih0": 1,
            "ih1": 1,
        },
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert ft_flip is not None
    assert "资金费段内由正转负" in ft_flip
    assert "最高 +0.2685% 于 12-22 02:00" in ft_flip
    assert "负费率加深" not in ft_flip
    assert "段内资金费最高触及" not in ft_flip

    # #6 RESOLV L4: 1364x vol + +468.4k net buy (dr +0.76%)
    # With book_ok == 0 -> softened wording (no 被挂单吸收 assertion)
    _, _, n_abs_nobook, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-0.7,
            doi=0.3,
            delta=468_400.0,
            dr=0.76,
            vol=61_280_000.0,
            vx=1364.1,
            book_ok=0.0,
        ),
        has_spot_pair=False,
    )
    txt_abs_nb = " ".join(n_abs_nobook)
    assert (
        "放量但价格未突破：主动买盘未能推高价格（无盘口数据，无法确认挂单吸收）"
        in txt_abs_nb
    )
    assert "买盘被挂单吸收" not in txt_abs_nb
    assert "主动买卖与持仓均无明显变化" not in txt_abs_nb

    # With book_ok > 0 -> orderbook absorption wording allowed
    _, _, n_abs, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-0.7,
            doi=0.3,
            delta=468_400.0,
            dr=0.76,
            vol=61_280_000.0,
            vx=1364.1,
            book_ok=1.0,
        ),
        has_spot_pair=False,
    )
    txt_abs = " ".join(n_abs)
    assert "放量但价格未突破：买盘被挂单吸收" in txt_abs
    assert "主动买卖与持仓均无明显变化" not in txt_abs

    # Negative-dr high-vol absorption: book_ok == 0 vs book_ok > 0
    _, _, n_abs_dn_nb, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-0.4,
            doi=0.2,
            delta=-300_000.0,
            dr=-0.6,
            vol=50_000_000.0,
            vx=25.0,
            book_ok=0.0,
        ),
        has_spot_pair=False,
    )
    txt_abs_dn_nb = " ".join(n_abs_dn_nb)
    assert (
        "放量但价格未跌破：主动卖盘未能压低价格（无盘口数据，无法确认挂单吸收）"
        in txt_abs_dn_nb
    )
    assert "卖盘被挂单吸收" not in txt_abs_dn_nb

    _, _, n_abs_dn, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-0.4,
            doi=0.2,
            delta=-300_000.0,
            dr=-0.6,
            vol=50_000_000.0,
            vx=25.0,
            book_ok=1.0,
        ),
        has_spot_pair=False,
    )
    assert "放量但价格未跌破：卖盘被挂单吸收" in " ".join(n_abs_dn)
    assert "主动买卖与持仓均无明显变化" not in " ".join(n_abs_dn)

    # Low-volume flat leg keeps standard flat wording
    _, _, n_flat, _, _ = cpr.judge_leg(
        _make_leg_stats(pct=0.2, doi=0.2, delta=5_000.0, dr=0.6, vx=5.0),
        has_spot_pair=False,
    )
    assert "主动买卖与持仓均无明显变化" in " ".join(n_flat)


def test_absorption_move_gate_basis_10bp_spot_decouple_clamped_and_liq_0_5pct():
    """Fix round 7 #1, #2, #3: absorption gate, basis/clamp rules, >=0.5% liq."""
    # #1 INIT L15 (-32.1% 主跌, vx=30x, dr=-0.8%, doi=-0.5%) must NOT say 价格未跌破
    _, _, n_l15, _, _ = cpr.judge_leg(
        {
            **_make_leg_stats(
                pct=-32.1, doi=-0.5, delta=-400_000.0, dr=-0.8, vol=50_000_000.0
            ),
            "vx": 30.0,
            "name": "主跌",
        },
        has_spot_pair=False,
    )
    txt_l15 = " ".join(n_l15)
    assert "放量但价格未跌破" not in txt_l15 and "被挂单吸收" not in txt_l15

    # Wide-range leg (name contains 宽幅震荡) still allows absorption wording with book
    _, _, n_rng, _, _ = cpr.judge_leg(
        {
            **_make_leg_stats(
                pct=-5.5,
                doi=0.2,
                delta=400_000.0,
                dr=0.8,
                vol=50_000_000.0,
                book_ok=1.0,
            ),
            "vx": 50.0,
            "name": "跌段宽幅震荡",
        },
        has_spot_pair=False,
    )
    assert "放量但价格未突破：买盘被挂单吸收" in " ".join(n_rng)

    # #2 INIT L33: clamp-pinned -0.0050% + bavg=+2bp + two-sided +136/-115bp + -51% spot
    narrow_at = datetime(2026, 12, 22, 10, 15, tzinfo=UTC)
    _, s_l33, n_l33, _, _ = cpr.judge_leg(
        {
            **_make_leg_stats(
                pct=-28.7,
                doi=11.2,
                delta=-2_000_000.0,
                dr=-2.0,
                vol=100_000_000.0,
                bavg=2.0,
                bmin=-115.0,
                bmax=136.0,
                fr0=-0.0050,
                fr1=-0.0050,
                spot_ok=1.0,
                prem0=-50.0,
                prem1=-51.3,
                prem_min=-51.3,
                prem_max=-45.0,
            ),
            "t1": narrow_at + timedelta(hours=1),
        },
        has_spot_pair=True,
        cap_pct=0.005,
        floor_pct=-0.005,
        narrow_since=narrow_at,
    )
    all_l33 = " ".join(s_l33 + n_l33)
    assert "负费率/负基差印证空头主导" not in all_l33
    assert "合约买盘明显领先现货指数" not in all_l33
    assert "基差两向剧烈摆动（最高 +136bp / 最低 -115bp，段均 +2bp）" in all_l33

    # #2 INIT L21: bavg=+138bp with spot discount -30.3% <= -10% -> 指数与币安现货脱节
    _, _, n_l21, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-17.1,
            doi=-3.0,
            delta=-500_000.0,
            dr=-1.5,
            bavg=138.0,
            bmin=-20.0,
            bmax=200.0,
            spot_ok=1.0,
            prem0=-25.0,
            prem1=-30.3,
            prem_min=-30.3,
            prem_max=-15.0,
        ),
        has_spot_pair=True,
    )
    txt_l21 = " ".join(n_l21)
    assert "指数与币安现货脱节" in txt_l21
    assert "合约买盘明显领先现货指数" not in txt_l21

    # #3 INIT L29: short_liq 266k = 0.64% of 41.5M vol (<1% -> short_liq_participation)
    b_l29, _, _, tags_l29, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=57.1,
            doi=-0.5,
            delta=300_000.0,
            dr=0.7,
            vol=41_500_000.0,
            liq_ok=1.0,
            sliq=266_000.0,
            lliq=10_000.0,
        ),
        has_spot_pair=False,
    )
    assert "short_liq_participation" in tags_l29
    assert "short_squeeze" not in tags_l29
    assert any("空单强平参与" in x and "0.64%" in x for x in b_l29)
    assert not any("空单被强平推升" in x for x in b_l29)


def test_group_consecutive_ai_questions_and_20_leg_banner_threshold():
    """Fix round 7 #4 & #5: consecutive question ranges + >=20 legs banner gate."""
    q_spot = "合约相对币安现货价差显著偏离且未被拉平，套利受阻原因？"
    q_push = "上涨但合约未见主动追买，且非币安现货主力，推力在哪？"
    t_m = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    legs = []
    for i in range(1, 34):
        qs = []
        if i == 3:
            qs.append(q_push)
        if i >= 12:
            qs.append(q_spot)
        if i == 17:
            qs.append(q_push)
        legs.append(
            {
                "id": f"L{i}",
                "Q": qs,
                "hours": 30.8 if i == 17 else 2.0,
                "oi_max_t": t_m,
                "oi_min_t": t_m,
                "fr_min": -0.05,
                "fr_max": 0.05,
            }
        )
    grouped = cpr._group_leg_questions(legs)
    assert f"L12–L33（共 22 段）：{q_spot}" in grouped
    assert f"L3：{q_push}" in grouped
    assert f"L17：{q_push}" in grouped
    assert any(g.startswith("L17：长段 30.8 小时") for g in grouped)
    assert sum(1 for g in grouped if q_spot in g) == 1

    # #5: 20+ legs triggers 本周期波动极大，共 N 段 once (16 legs does NOT)
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    px = 1.0
    idx = 0
    for _ in range(24):
        nxt = px + 1.0 / 24.0
        bars.append(_bar(t0 + idx * M5, o=px, c=nxt, vol=500_000.0))
        px = nxt
        idx += 1
    # 20 alternating >=25% fall swings -> 21 total legs (>=20)
    wps = [1.45, 1.90] * 10
    for wp in wps:
        p0 = px
        for k in range(6):
            nxt = p0 + (wp - p0) * ((k + 1) / 6.0)
            bars.append(_bar(t0 + idx * M5, o=px, c=nxt, vol=400_000.0))
            px = nxt
            idx += 1
    cy = {
        "id": 999,
        "symbol": "WILD-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": t0,
        "end_at": t0 + (idx - 12) * M5,
        "rise_pct": 100.0,
        "fall_pct": 50.0,
        "hours_up": 2.0,
        "hours_down": 10.0,
    }
    res21 = cpr.generate_program_report(cy, bars)
    assert len(res21["legs"]) >= 20
    assert res21["report_md"].count(f"本周期波动极大，共 {len(res21['legs'])} 段") == 1


def test_flat_leg_labels_use_phase_hengpan():
    """Fix round 2: |leg move| < th/2 of phase -> 涨段横盘 / 跌段横盘."""
    th_r, th_f = 0.06, 0.05  # half thresholds: 3.0% rise, 2.5% fall
    peak = 10

    def lbl(pct: float, b_idx: int) -> str:
        return cpr._name_leg(
            {"pct": pct}, b_idx, peak_idx=peak, th_rise=th_r, th_fall=th_f
        )

    # RIVER / RESOLV flat legs in rise phase (|pct| < 3.0%)
    assert lbl(1.3, 2) == "涨段横盘"
    assert lbl(0.8, 5) == "涨段横盘"
    assert lbl(-0.7, 4) == "涨段横盘"

    # Flat legs in fall phase (|pct| < 2.5%)
    assert lbl(-0.2, 14) == "跌段横盘"
    assert lbl(1.0, 12) == "跌段横盘"

    # At or above th/2 -> directional labels preserved
    assert lbl(3.0, 2) == "上涨"
    assert lbl(12.5, 2) == "主升"
    assert lbl(-3.1, 4) == "回调"
    assert lbl(5.0, peak) == "冲顶"
    assert lbl(2.5, 12) == "反弹"
    assert lbl(-2.5, 14) == "下跌"
    assert lbl(-10.5, 14) == "主跌"

    # End-to-end regime split producing a flat rise leg (+1.0%) -> labeled 涨段横盘
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    px = 1.0
    # 12h flat OI-drop drift (+1.0%) then 6h +60% blowoff (regime split at 144)
    for i in range(216):
        if i < 144:
            nxt = 1.0 + (i + 1) * (0.01 / 144.0)
            oi_v = 10_000_000.0 - (i + 1) * (1_500_000.0 / 144.0)  # -15% OI
        else:
            j = i - 144
            nxt = 1.01 + (j + 1) * (0.59 / 72.0)  # -> 1.60
            oi_v = 8_500_000.0 + (j + 1) * (3_000_000.0 / 72.0)  # +35% OI
        bars.append(_bar(t0 + i * M5, o=px, c=nxt, vol=500_000.0, oi=oi_v))
        px = nxt
    # 6h fall: 1.60 -> 1.10
    for j in range(72):
        nxt = max(1.10, 1.60 - (j + 1) * (0.50 / 72.0))
        bars.append(
            _bar(t0 + (216 + j) * M5, o=px, c=nxt, vol=400_000.0, oi=10_000_000.0)
        )
        px = nxt

    cycle = {
        "id": 515,
        "symbol": "RIVER-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": t0,
        "end_at": t0 + 276 * M5,
        "rise_pct": 60.0,
        "fall_pct": 31.2,
        "hours_up": 18.0,
        "hours_down": 6.0,
    }
    res = cpr.generate_program_report(cycle, bars)
    assert any(lg["name"] == "涨段横盘" for lg in res["legs"])
    assert "涨段横盘" in res["report_md"]


def test_basis_wording_follows_bavg_sign_and_short_attack_missing_confirmation():
    """Fix 2: opposite-sign basis wick prints 单根最深 only; short_attack warns."""
    # RESOLV L1 / RIVER L6 pattern: bavg > 0 (+9bp), single wick -64bp
    _, _, n_pos_wick, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=10.0, doi=3.0, delta=200_000.0, dr=2.0, bavg=9.0, bmin=-64.0, bmax=20.0
        ),
        has_spot_pair=False,
    )
    txt_pos = " ".join(n_pos_wick)
    assert "单根最深 -64bp" in txt_pos
    assert "合约被卖得明显低于现货指数" not in txt_pos

    # Same-sign negative bavg (-20bp) with -85bp -> directional discount claim allowed
    _, _, n_neg, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-10.0,
            doi=-5.0,
            delta=-200_000.0,
            dr=-2.0,
            bavg=-20.0,
            bmin=-85.0,
            bmax=5.0,
        ),
        has_spot_pair=False,
    )
    assert any("合约被卖得明显低于现货指数" in x for x in n_neg)

    # RIVER L13 pattern: short_attack with positive bavg (+12bp) AND positive funding
    _, s_atk, _, tags_atk, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-3.0,
            doi=2.9,
            delta=-1_090_000.0,
            dr=-4.9,
            bavg=12.0,
            bmin=-5.0,
            bmax=56.0,
            fr0=0.0244,
            fr1=0.0099,
        ),
        has_spot_pair=False,
    )
    assert "short_attack" in tags_atk
    assert any("缺少负费率/负基差印证" in x for x in s_atk)


def test_partial_liq_and_book_coverage_shows_subwindow_with_start_time():
    """Fix 4: 0 < ok < 1 emits covered sub-window stats with 仅覆盖 HH:MM 起."""
    t_cov = datetime(2026, 12, 21, 8, 45, tzinfo=UTC)  # 16:45 BJ
    _, s_part, n_part, tags_part, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-13.7,
            doi=-10.6,
            delta=-2_050_000.0,
            dr=-3.5,
            vol=59_500_000.0,
            liq_ok=0.77,
            liq_first_t=t_cov,
            liq_covered_vol=20_000_000.0,
            lliq=309_300.0,
            sliq=10_000.0,
            book_ok=0.55,
            book_first_t=t_cov + timedelta(minutes=50),
            bid_med=8_300.0,
            ask_med=9_900.0,
            bid_min=3_000.0,
            ask_min=4_000.0,
        ),
        has_spot_pair=False,
    )
    joined_s = " ".join(s_part)
    joined_n = " ".join(n_part)
    assert "long_liquidation" in tags_part
    assert "仅覆盖 12-21 16:45 起" in joined_s
    assert "1.55%" in joined_s  # 309.3k / 20M covered vol (not diluted by 59.5M!)
    assert "本段缺爆仓数据" not in joined_n
    assert "仅覆盖 12-21 17:35 起" in joined_n


def test_library_percentiles_all_9_metrics_including_microstructure():
    """Fix 1: 和特征库比 ranks all 5 microstructure + 4 price/duration metrics."""
    cycle = {
        "id": 525,
        "rise_pct": 61.6,
        "fall_pct": 45.9,
        "hours_up": 17.0,
        "hours_down": 118.0,
    }
    cohort = [
        {
            "id": 1,
            "rise_pct": 30.0,
            "fall_pct": 20.0,
            "hours_up": 10.0,
            "hours_down": 50.0,
            "oi_coin_pre": 10.0,
            "peak_oi_coin": 12.0,  # 1.2x
            "acc_start": 1.0,
            "min_acc": 0.80,  # 80%
            "min_tpos": 1.20,
            "vol_7d_mean": 100.0,
            "peak_vol": 400.0,  # 4x
            "max_fr_pct": 0.01,
        },
        {
            "id": 2,
            "rise_pct": 90.0,
            "fall_pct": 60.0,
            "hours_up": 40.0,
            "hours_down": 200.0,
            "oi_coin_pre": 10.0,
            "peak_oi_coin": 30.0,  # 3.0x
            "acc_start": 1.0,
            "min_acc": 0.30,  # 30%
            "min_tpos": 0.70,
            "vol_7d_mean": 100.0,
            "peak_vol": 2000.0,  # 20x
            "max_fr_pct": 0.10,
        },
    ]
    micro = {
        "peak_oi_coin_vs_pre_start": 1.82,
        "min_account_ls_vs_start": 0.45,
        "min_top_position_ls": 0.997,
        "peak_volume_vs_prior_7d_mean": 6.6,
        "max_funding_pct": 0.05,
    }
    res = cpr.compute_library_percentiles(cycle, cohort, cycle_micro=micro)
    m = res["metrics"]
    assert res["reviewed_count"] == 2
    for key in (
        "rise_pct",
        "fall_pct",
        "hours_up",
        "hours_down",
        "peak_oi_coin_vs_pre_start",
        "min_account_ls_vs_start",
        "min_top_position_ls",
        "peak_volume_vs_prior_7d_mean",
        "max_funding_pct",
    ):
        assert m[key]["percentile"] == pytest.approx(50.0)
        assert m[key]["text"] is not None
    assert "峰值小时成交" in m["peak_volume_vs_prior_7d_mean"]["text"]
    assert "45%" in m["min_account_ls_vs_start"]["text"]


def test_regime_split_6h_river_blowoff_and_init_chop_crash_respecting_caps():
    """Fix 6: >=6h legs split on >=1h OI>=10% or price>=th turns while keeping caps."""
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []

    # RIVER L5 pattern: 22h rise (264 bars): 17h OI-drift down -> 5h +25% OI blowoff
    px = 1.0
    for i in range(264):
        if i < 204:
            nxt = 1.0 + i * (0.12 / 204.0)  # gentle drift +12%
            oi_v = 10_500_000.0 - i * (700_000.0 / 204.0)  # 10.5M -> 9.8M
        else:
            j = i - 204
            nxt = 1.12 + (j + 1) * (0.38 / 60.0)  # blowoff -> 1.50
            oi_v = 9_800_000.0 + (j + 1) * (2_400_000.0 / 60.0)  # 9.8M -> 12.2M (+24%)
        bars.append(_bar(t0 + i * M5, o=px, c=nxt, vol=500_000.0, oi=oi_v))
        px = nxt

    # INIT L11 pattern: 9h fall (108 bars): 6h chop/unwind -> 3h +38% OI crash
    for j in range(108):
        idx = 264 + j
        if j < 72:
            nxt = 1.50 - j * (0.10 / 72.0)  # chop 1.50 -> 1.40
            oi_v = 12_200_000.0 - j * (1_200_000.0 / 72.0)  # 12.2M -> 11.0M
        else:
            k = j - 72
            nxt = max(0.75, 1.40 - (k + 1) * (0.65 / 36.0))  # crash 1.40 -> 0.75
            oi_v = 11_000_000.0 + (k + 1) * (4_200_000.0 / 36.0)  # +38% OI surge
        bars.append(_bar(t0 + idx * M5, o=px, c=nxt, vol=700_000.0, oi=oi_v))
        px = nxt

    cy = cpr.normalize_5m_rows(bars)
    seg = cpr.segment_cycle_5m(cy, rise_frac=0.50, fall_frac=0.50)
    piv = seg["pivots"]
    peak_idx = seg["peak_idx"]
    assert peak_idx == 263 and peak_idx in piv

    # Both the 22h rise blowoff (~bar 204) AND the 9h fall crash (~bar 336) were split!
    assert any(180 <= cut <= 220 for cut in seg["mega_cuts"])
    assert any(320 <= cut <= 350 for cut in seg["mega_cuts"])

    # Leg caps strictly respected and half-open slices sum to exact 100% volume
    peak_pos = piv.index(peak_idx)
    assert peak_pos <= cpr.MAX_RISE_LEGS
    assert (len(piv) - 1 - peak_pos) <= cpr.MAX_FALL_LEGS
    leg_vol = sum(
        sum(r["volume_usd"] for r in cy[(0 if k == 0 else piv[k] + 1) : piv[k + 1] + 1])
        for k in range(len(piv) - 1)
    )
    assert leg_vol == pytest.approx(sum(r["volume_usd"] for r in cy))


def test_intraleg_price_extremes_and_30m_launch_ats_jump():
    """Fix 5 & Fix 7: intra-leg price hi/lo >= th/2 & 30-min ats >= 2x baseline."""
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    rows: list[dict] = []
    # Pre-start 24h baseline: ats = 100k / 500 = $200
    for i in range(-24 * 12, 0):
        rows.append(_bar(start + i * M5, o=1.0, c=1.0, vol=100_000.0, trades=500))
    # 2h rise (24 bars): first 30 min (6 bars) has whale ats = 400k / 500 = $800 (4x!),
    # remaining 1.5h has retail ats = 100k / 1000 = $100 (dilutes whole-leg ats < 2x!)
    px = 1.0
    for i in range(24):
        nxt = 1.0 + (i + 1) * (0.55 / 24.0)
        vol = 400_000.0 if i < 6 else 100_000.0
        trades = 500 if i < 6 else 1000
        rows.append(
            _bar(
                start + i * M5,
                o=px,
                h=nxt,
                low=px,
                c=nxt,
                vol=vol,
                delta=20_000.0,
                trades=trades,
                oi=10_000_000.0 + (i + 1) * 50_000.0,
            )
        )
        px = nxt
    # 1h fall (12 bars): 1.55 -> 1.50 with bar 30 intra-leg dip to 1.455
    # (post-dip high 1.521/1.455-1 = +4.5% < th_f=5%, so it stays inside L2 and
    # diverges 3.0% >= th_f/2=2.5% below endpoint 1.50 -> prints 段内最低!)
    for j in range(12):
        idx = 24 + j
        nxt = 1.55 - (j + 1) * (0.05 / 12.0)
        lo = 1.455 if j == 6 else min(px, nxt)
        rows.append(
            _bar(
                start + idx * M5,
                o=px,
                h=max(px, nxt),
                low=lo,
                c=nxt,
                vol=100_000.0,
                delta=-5_000.0,
                trades=1000,
                oi=11_200_000.0,
            )
        )
        px = nxt
    cycle = {
        "id": 702,
        "symbol": "ATS-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 23 * M5,
        "extreme_price": 1.55,
        "end_at": start + 2 * HOUR,
        "rise_pct": 55.0,
        "fall_pct": 10.0,
        "hours_up": 2.0,
        "hours_down": 1.0,
    }
    res = cpr.generate_program_report(cycle, rows)
    md = res["report_md"]
    assert "30 分钟窗口单笔均额最高冲至" in md
    assert "大单（均额" in md
    assert "段内最低" in md


def test_book_thinning_positive_pct_exhausted_and_no_unverified_book_claim():
    """Book thinning uses positive '少 50%', flags thin_book_spike, checks book_ok."""
    _, _, n_bk, tags_bk, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=10.0,
            doi=3.0,
            delta=200_000.0,
            dr=2.0,
            book_ok=1.0,
            ask_med=50_000.0,
            ask_min=10_000.0,
            bid_med=120_000.0,
            ask_t10_med=80_000.0,
            bid_t10_med=180_000.0,
            obi10=0.35,
            spd_max=28.0,
            ask_ex=4,
            bmin=-85.0,
            bmax=5.0,
            bavg=-22.0,
            ats=2500.0,
            atsx=3.2,
        ),
        has_spot_pair=False,
        book_baseline=(100_000.0, 100_000.0, 48),
    )
    joined = " ".join(n_bk)
    assert "少 50%" in joined and "少 -50%" not in joined
    assert "thin_book_spike" in tags_bk
    assert "10bp 深度被吃光" in joined
    assert "前 10 档" in joined
    assert "-85bp" in joined
    assert "大单主导" in joined

    # Key 5m bar without book_ok must NOT claim "卖盘被抽空"
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    kbars = cpr.select_key_5m_bars(
        cpr.normalize_5m_rows(
            [
                _bar(
                    t0,
                    o=1.0,
                    c=1.12,
                    vol=500_000.0,
                    delta=-10_000.0,
                    book_status="NOT_COLLECTED",
                )
            ]
        ),
        base_vol_5m=100_000.0,
    )
    assert "卖盘被抽空" not in kbars[0]["label"]
    assert "被动/外部推升" in kbars[0]["label"]


# ---------------------------------------------------------------------------
# 2. Segmentation unit tests (advisor §3)
# ---------------------------------------------------------------------------


def test_segmentation_peak_boundary_half_open_no_double_count_and_mega_split():
    """Verify exact peak boundary, zero double-counting, micro-merge, mega-split."""
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []

    # 30 bars rise: 1.0 -> 1.80 (with a 12% pullback mid-rise, plus a 1-bar micro-blip)
    px = 1.0
    for i in range(30):
        if i < 12:
            nxt = 1.0 + (i + 1) * 0.04  # -> 1.48
        elif i < 16:
            nxt = 1.48 - (i - 11) * 0.05  # pullback -> 1.28 (-13.5%)
        elif i == 20:
            nxt = px * 0.94  # tiny 1-bar micro pullback
        else:
            nxt = 1.28 + (i - 15) * 0.037  # -> ~1.80
        hi = 1.85 if i == 29 else max(px, nxt)
        bars.append(
            _bar(
                t0 + i * M5,
                o=px,
                h=hi,
                low=min(px, nxt),
                c=nxt,
                vol=1_000_000.0,
                delta=50_000.0,
                oi=10_000_000.0 + i * 200_000.0,
                liq_status="OBSERVED",
                sliq=2_000.0,
                lliq=1_000.0,
            )
        )
        px = nxt

    # 340 bars slow bleed (>28h mega-leg) with an interior OI V-turn (+25% swing!)
    for j in range(340):
        idx = 30 + j
        nxt = max(0.95, px - 0.0024)
        # OI drops 16M -> 12M through bar 150, then rises 12M -> 15M through bar 339
        if j < 150:
            oi_val = 16_000_000.0 - j * (4_000_000.0 / 150.0)
        else:
            oi_val = 12_000_000.0 + (j - 150) * (3_000_000.0 / 190.0)
        bars.append(
            _bar(
                t0 + idx * M5,
                o=px,
                h=max(px, nxt),
                low=min(px, nxt),
                c=nxt,
                vol=200_000.0,
                delta=-10_000.0,
                oi=oi_val,
                liq_status="OBSERVED",
                sliq=500.0,
                lliq=1_500.0,
            )
        )
        px = nxt

    cy = cpr.normalize_5m_rows(bars)
    seg = cpr.segment_cycle_5m(cy, rise_frac=0.85, fall_frac=0.48)
    piv = seg["pivots"]
    peak_idx = seg["peak_idx"]
    assert peak_idx == 29
    assert peak_idx in piv  # peak bar is always an exact boundary
    assert seg["mega_cuts"]  # >24h bleed leg split on interior OI V-turn!

    # Half-open slices sum to EXACT 100% cycle volume/delta/liq with zero overlap
    total_vol = sum(r["volume_usd"] for r in cy)
    total_delta = sum(r["delta_usd"] for r in cy)
    total_lliq = sum(r["long_liq_usd"] for r in cy)
    leg_bars_count = 0
    leg_vol = 0.0
    leg_delta = 0.0
    leg_lliq = 0.0
    prev_p1 = None
    for k in range(len(piv) - 1):
        a, b = piv[k], piv[k + 1]
        sl = cy[(0 if k == 0 else a + 1) : b + 1]
        leg_bars_count += len(sl)
        leg_vol += sum(r["volume_usd"] for r in sl)
        leg_delta += sum(r["delta_usd"] for r in sl)
        leg_lliq += sum(r["long_liq_usd"] for r in sl)
        p0 = cpr._pivot_price(cy, a, peak_idx=peak_idx, mega_cuts=seg["mega_cuts"])
        p1 = cpr._pivot_price(cy, b, peak_idx=peak_idx, mega_cuts=seg["mega_cuts"])
        if prev_p1 is not None:
            assert p0 == pytest.approx(prev_p1)  # continuous leg prices!
        prev_p1 = p1

    assert leg_bars_count == len(cy)
    assert leg_vol == pytest.approx(total_vol)
    assert leg_delta == pytest.approx(total_delta)
    assert leg_lliq == pytest.approx(total_lliq)


def test_segmentation_leg_caps_and_micro_leg_merge():
    """Oscillating 5m series respects rise <= 7 / fall <= 8 caps & merges blips."""
    t0 = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    bars: list[dict] = []
    # 20 sawtooth swings up -> peak at bar 120, then 20 sawtooth swings down
    px = 1.0
    for i in range(121):
        nxt = px * (1.07 if i % 4 in (0, 1) else 0.94)
        bars.append(_bar(t0 + i * M5, o=px, c=nxt, vol=500_000.0))
        px = nxt
    peak_px = max(r["high"] for r in bars) * 1.15
    bars[-1]["high"] = peak_px
    bars[-1]["close"] = peak_px
    px = peak_px
    for j in range(1, 121):
        nxt = max(0.2, px * (0.92 if j % 4 in (0, 1) else 1.06))
        bars.append(_bar(t0 + (120 + j) * M5, o=px, c=nxt, vol=500_000.0))
        px = nxt

    cy = cpr.normalize_5m_rows(bars)
    seg = cpr.segment_cycle_5m(cy, rise_frac=1.5, fall_frac=0.6)
    piv = seg["pivots"]
    peak_pos = piv.index(seg["peak_idx"])
    assert peak_pos <= cpr.MAX_RISE_LEGS
    assert (len(piv) - 1 - peak_pos) <= cpr.MAX_FALL_LEGS


# ---------------------------------------------------------------------------
# 3. Top check, full report sections, compact ai_input & code_lint
# ---------------------------------------------------------------------------


def _build_synthetic_cycle_fixture(
    *,
    low_vol_top: bool = True,
    with_spot: bool = True,
    with_liq_book: bool = True,
    rise_delta_per_bar: float = 50_000.0,
) -> dict:
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    rows: list[dict] = []

    # 36 hours pre-start (gives both pre7 baseline & pre24)
    for i in range(-36 * 12, 0):
        rows.append(
            _bar(
                start + i * M5,
                o=1.0,
                c=1.0,
                vol=100_000.0,
                delta=0.0,
                oi=10_000_000.0,
                fr=0.00005,
                acc=1.0,
                tacc=1.0,
                tpos=1.0,
                liq_status="NONE_OBSERVED" if with_liq_book else "NOT_COLLECTED",
                book_status="VALID" if with_liq_book else "NOT_COLLECTED",
                ask10=100_000.0 if with_liq_book else None,
                bid10=100_000.0 if with_liq_book else None,
                spot_status="VALID" if with_spot else "NO_SPOT_PAIR",
                svol=30_000.0 if with_spot else None,
                sdelta=1_000.0 if with_spot else None,
                sprem=0.001 if with_spot else None,
            )
        )

    # 8 hours rise (96 bars): peak 2h volume at hours 2..4, top at bar 95 (hour 7:55)
    px = 1.0
    for i in range(96):
        nxt = 1.0 + (i + 1) * (0.60 / 96.0)
        if 24 <= i < 48:
            vol = 4_000_000.0
        elif i >= 72:
            vol = 1_000_000.0 if low_vol_top else 4_500_000.0
        else:
            vol = 1_500_000.0
        rows.append(
            _bar(
                start + i * M5,
                o=px,
                h=nxt if i < 95 else 1.65,
                low=px,
                c=nxt,
                vol=vol,
                delta=rise_delta_per_bar,
                oi=10_000_000.0 + (i + 1) * 50_000.0,
                fr=0.00035 if i >= 80 else 0.0001,
                acc=1.25 if i >= 80 else 1.1,
                tacc=1.15,
                tpos=1.20,
                liq_status="OBSERVED" if with_liq_book else "NOT_COLLECTED",
                lliq=1_000.0 if with_liq_book else None,
                sliq=2_000.0 if with_liq_book else None,
                liq_max=1_500.0 if with_liq_book else None,
                book_status="VALID" if with_liq_book else "NOT_COLLECTED",
                ask10=90_000.0 if with_liq_book else None,
                bid10=110_000.0 if with_liq_book else None,
                spot_status="VALID" if with_spot else "NO_SPOT_PAIR",
                svol=vol * 0.25 if with_spot else None,
                sdelta=vol * 0.02 if with_spot else None,
                sprem=0.002 if with_spot else None,
            )
        )
        px = nxt

    # 6 hours fall (72 bars): huge post-peak bar at i=96 to verify peak-anchored top2h!
    for j in range(72):
        idx = 96 + j
        nxt = max(1.05, 1.60 - (j + 1) * (0.55 / 72.0))
        vol = 9_000_000.0 if j < 6 else 800_000.0
        rows.append(
            _bar(
                start + idx * M5,
                o=px,
                h=px,
                low=nxt,
                c=nxt,
                vol=vol,
                delta=-60_000.0,
                oi=14_800_000.0 - (j + 1) * 40_000.0,
                fr=0.00005,
                acc=1.05,
                tacc=1.05,
                tpos=1.10,
                liq_status="OBSERVED" if with_liq_book else "NOT_COLLECTED",
                lliq=5_000.0 if with_liq_book else None,
                sliq=500.0 if with_liq_book else None,
                liq_max=3_000.0 if with_liq_book else None,
                book_status="VALID" if with_liq_book else "NOT_COLLECTED",
                ask10=100_000.0 if with_liq_book else None,
                bid10=60_000.0 if with_liq_book else None,
                spot_status="VALID" if with_spot else "NO_SPOT_PAIR",
                svol=vol * 0.2 if with_spot else None,
                sdelta=-vol * 0.01 if with_spot else None,
                sprem=-0.001 if with_spot else None,
            )
        )
        px = nxt

    # 3 hours post-cycle (36 bars)
    for j in range(36):
        idx = 168 + j
        rows.append(
            _bar(
                start + idx * M5,
                o=px,
                c=px,
                vol=150_000.0,
                delta=-5_000.0,
                oi=11_900_000.0,
                fr=0.00005,
                spot_status="VALID" if with_spot else "NO_SPOT_PAIR",
                svol=30_000.0 if with_spot else None,
                sdelta=0.0 if with_spot else None,
                sprem=0.0 if with_spot else None,
            )
        )

    cycle = {
        "id": 701,
        "symbol": "TEST-USDT-SWAP",
        "direction": "up",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 95 * M5,
        "extreme_price": 1.65,
        "end_at": start + 156 * M5,  # +1h = bar 168
        "rise_pct": 65.0,
        "fall_pct": 36.4,
        "hours_up": 8.0,
        "hours_down": 6.0,
    }
    meta = {
        "symbol": "TEST-USDT-SWAP",
        "onboard_at": start - timedelta(days=3),  # <7d new coin!
        "funding_cap": 0.02,
        "funding_floor": -0.02,
        "funding_interval_hours": 4,
    }
    library = [
        {
            "id": 1,
            "rise_pct": 30.0,
            "fall_pct": 20.0,
            "hours_up": 4.0,
            "hours_down": 12.0,
        },
        {
            "id": 2,
            "rise_pct": 90.0,
            "fall_pct": 50.0,
            "hours_up": 20.0,
            "hours_down": 30.0,
        },
    ]
    return cpr.generate_program_report(
        cycle, rows, symbol_meta=meta, library_rows=library
    )


def test_full_report_sections_peak_anchored_top2h_and_compact_ai_input():
    """All required sections exist, post-peak surge skips top2h, ai_input compact."""
    res = _build_synthetic_cycle_fixture(low_vol_top=True, with_spot=True)
    md = res["report_md"]
    ai_in = res["ai_input"]

    for heading in (
        "## 数据缺口",
        "## 固定事件",
        "## 一句话",
        "## 和特征库比",
        "## 起涨前 24 小时",
        "## 逐段走势",
        "## 每一段谁在买谁在卖",
        "## 关键 5 分钟",
        "## 见顶前后",
        "## 周期结束后到现在",
        "## 交给 AI 的疑点",
    ):
        assert heading in md, f"missing heading: {heading}"

    assert "新币，上线不足 7 天" in md
    # Exact peak-anchored 2h volume ratio = 24M / 96M = 0.25 (<0.5 -> 缩量新高),
    # unaffected by the 9M/bar post-peak dump right after bar 95!
    assert res["top_check"]["ratio"] == pytest.approx(0.25)
    assert res["top_check"]["is_low_vol_high"] is True
    assert "属于缩量新高" in md
    assert "见顶前 3 小时" in md and "见顶后 3 小时" in md
    assert res["top_check"]["long_crowding_exhaustion"] is True
    assert "多头拥挤衰竭" in md

    # Compact ai_input (Fix 8): <= 12 KB, no report_md or B/S/N prose duplication
    assert "report_md" not in ai_in
    raw_bytes = json.dumps(ai_in, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    assert len(raw_bytes) <= 12_000
    assert ai_in["legs"] and "oi_max_t" in ai_in["legs"][0]
    assert "liq_peak_t" in ai_in["legs"][0]
    assert "B" not in ai_in["legs"][0]
    assert "S" not in ai_in["legs"][0]
    assert "N" not in ai_in["legs"][0]


def test_code_lint_numbers_timestamps_banned_words_and_tag_rules():
    """code_lint verifies timestamps, numbers, banned phrases, and tag rules."""
    # Case 1: valid AI output passes cleanly
    res = _build_synthetic_cycle_fixture(
        low_vol_top=False, with_spot=True, with_liq_book=True
    )
    peak_bj = res["top_check"]["peak_time_bj"]
    rise_ov = res["overview"]["rise"]
    valid_ai = {
        "audit_flags": [],
        "synthesis": (
            f"在 {peak_bj} 见顶至 {cpr.fmt_price(rise_ov['p1'])}，"
            f"上涨期持仓 {rise_ov['doi']:+.1f}%，不算缩量新高。"
        ),
        "hypotheses": ["推测外部资金与币安现货共同推动了本轮上涨。"],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["long_profit_take"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    assert cpr.code_lint(res, valid_ai) == []

    # Case 2: invented number & invented timestamp caught
    bad_num = {
        **valid_ai,
        "synthesis": f"在 11-11 11:11 价格暴涨至 987.65，在 {peak_bj} 见顶。",
    }
    f_bad = cpr.code_lint(res, bad_num)
    assert any(f["category"] == "timestamp_mismatch" for f in f_bad)
    assert any(f["category"] == "number_mismatch" for f in f_bad)

    # Case 3: banned words, length > 250, and false "缩量新高" when ratio >= 0.5
    bad_prefix = "资金费到达最低档，小账户追涨，后面还会被逼空，属于缩量新高。"
    bad_words = {**valid_ai, "synthesis": bad_prefix + "测" * 240}
    f_bw = cpr.code_lint(res, bad_words)
    cats = {f["category"] for f in f_bw}
    assert {
        "funding_floor_trap",
        "ratio_mislabel",
        "forward_prediction",
        "volume_contradiction",
        "length",
    } <= cats

    # Case 4: delta <= 0 blocks active_chase_buy; no liq/book blocks squeeze/thin_book
    res_neg = _build_synthetic_cycle_fixture(
        low_vol_top=False,
        with_spot=False,
        with_liq_book=False,
        rise_delta_per_bar=-40_000.0,
    )
    bad_tags = {
        **valid_ai,
        "synthesis": f"在 {res_neg['top_check']['peak_time_bj']} 见顶。",
        "tags": {
            "rise_driver": ["active_chase_buy", "thin_book_spike"],
            "top_signal": ["short_capitulation"],
            "fall_driver": ["long_liq_cascade"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    f_tags = cpr.code_lint(res_neg, bad_tags)
    tag_details = " ".join(
        f["detail"] for f in f_tags if f["category"] == "tags_mismatch"
    )
    assert "active_chase_buy" in tag_details
    assert "thin_book_spike" in tag_details
    assert "short_capitulation" in tag_details
    assert "long_liq_cascade" in tag_details


# ---------------------------------------------------------------------------
# 4. End-to-end TimescaleDB integration test (read-only CLI + DB loader)
# ---------------------------------------------------------------------------


async def test_db_program_report_end_to_end_readonly_and_cli(tmp_path):
    """End-to-end TimescaleDB test: seed 5m + cycle + review + symbol meta, run CLI."""
    dsn = os.getenv("TEST_M2_DATABASE_URL") or os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires disposable TimescaleDB")

    conn = await asyncpg.connect(dsn)
    sym = f"PGM{uuid4().hex[:5].upper()}-USDT-SWAP"
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = start + 8 * HOUR
    cycle_id: int | None = None
    try:
        await conn.execute("SET search_path TO bn, public")
        # Seed symbol meta
        await conn.execute(
            """
            INSERT INTO public.bn_symbols (
                symbol, binance_symbol, display_name, status, exchange_status,
                onboard_at, first_seen_at, last_seen_at, funding_interval_hours,
                funding_interval_changed_at, funding_cap, funding_floor,
                ratio_tier, tier_since, updated_at
            ) VALUES (
                $1, $2, 'PGM', 'active', 'TRADING',
                $3, $3, $4, 4, $5, 0.02, -0.02, 'fast', $3, $4
            ) ON CONFLICT (symbol) DO NOTHING
            """,
            sym,
            sym.replace("-USDT-SWAP", "USDT"),
            start - timedelta(days=30),
            end + 2 * HOUR,
            start + 2 * HOUR,
        )

        # Seed complete reviewed cycle
        row = await conn.fetchrow(
            """
            INSERT INTO bn.library_cycles (
                symbol, direction, kind, status,
                start_at, start_price, trigger_at,
                extreme_at, extreme_price, low_at, low_price,
                end_at, end_reason, evaluated_at,
                move_pct, fall_pct, hours_up, hours_down,
                copied_through, snapshot_through, sources
            ) VALUES (
                $1, 'up', 'fast', 'complete',
                $2, 1.0, $3,
                $4, 1.5, $5, 1.05,
                $5, 'round_trip', $6,
                0.5, 30.0, 4.0, 4.0,
                $6, $6, ARRAY['detector']
            ) RETURNING id, trigger_at
            """,
            sym,
            start,
            start + HOUR,
            start + 4 * HOUR,
            end,
            end + 2 * HOUR,
        )
        cycle_id = int(row["id"])
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reviews (
                cycle_id, symbol, trigger_at, verdict, error, reason,
                model, prompt_version, raw, applied
            ) VALUES (
                $1, $2, $3, 'keep', 'none', 'ok',
                'claude-opus-5-5', 'v7', '{}'::jsonb, TRUE
            )
            """,
            cycle_id,
            sym,
            row["trigger_at"],
        )

        # Seed bn.market_features_5m over [start - 26h, end + 2h]
        # (pre-24h + 4h rise + 4h fall + 2h post)
        f5_params = []
        px = 1.0
        for i in range(-26 * 12, 10 * 12):
            ts = start + i * M5
            if i < 0:
                nxt, vol, delta, oi = 1.0, 100_000.0, 0.0, 10_000_000.0
            elif i < 48:
                nxt = 1.0 + (i + 1) * (0.5 / 48.0)
                vol, delta = 1_000_000.0, 40_000.0
                oi = 10_000_000.0 + (i + 1) * 50_000.0
            elif i < 96:
                nxt = max(1.05, 1.5 - (i - 47) * (0.45 / 48.0))
                vol, delta = 700_000.0, -35_000.0
                oi = 12_400_000.0 - (i - 47) * 30_000.0
            else:
                nxt, vol, delta, oi = 1.05, 120_000.0, -2_000.0, 10_960_000.0
            hi = max(px, nxt)
            lo = min(px, nxt)
            buy = (vol + delta) / 2.0
            sell = vol - buy
            f5_params.append(
                (
                    sym,
                    ts,
                    px,
                    hi,
                    lo,
                    nxt,
                    vol / nxt,
                    vol,
                    buy,
                    sell,
                    delta,
                    500,
                    vol / 500.0,
                    "VALID",
                    oi,
                    oi * nxt,
                    "VALID",
                    0.0001,
                    4,
                    "VALID",
                    5.0,
                    5.0,
                    2.0,
                    8.0,
                    "VALID",
                    1.2,
                    "VALID",
                    1.3,
                    "VALID",
                    1.25,
                    "VALID",
                    1_000.0,
                    2_000.0,
                    3,
                    1,
                    2,
                    1_500.0,
                    "OBSERVED",
                    90_000.0,
                    100_000.0,
                    70_000.0,
                    80_000.0,
                    150_000.0,
                    160_000.0,
                    0.05,
                    0.04,
                    2.0,
                    5.0,
                    0,
                    0,
                    "VALID",
                    "VALID",
                    vol * 0.25,
                    vol * 0.14,
                    vol * 0.03,
                    120,
                    0.2,
                    0.001,
                    5,
                    True,
                )
            )
            px = nxt

        await conn.executemany(
            """
            INSERT INTO bn.market_features_5m (
                symbol, time, open, high, low, close, volume, volume_usd,
                buy_volume_usd, sell_volume_usd, delta_usd, trade_count,
                avg_trade_size_usd, trade_status, oi, oi_usd, oi_status,
                funding_rate, funding_interval_hours, funding_status,
                basis_mark_index_bps_avg, basis_mark_index_bps_last,
                basis_mark_index_bps_min, basis_mark_index_bps_max, basis_status,
                account_ls_ratio, account_ls_status,
                top_position_ls_ratio, top_position_ls_status,
                top_account_ls_ratio, top_account_ls_status,
                long_liq_usd, short_liq_usd, liq_count, long_liq_count,
                short_liq_count, liq_max_single_usd, liq_status,
                bid_depth_10bps_usd_avg, ask_depth_10bps_usd_avg,
                bid_depth_10bps_usd_min, ask_depth_10bps_usd_min,
                bid_depth_10_avg, ask_depth_10_avg,
                obi_10bps_avg, obi_avg, spread_bps_avg, spread_bps_max,
                bid_exhausted_minutes, ask_exhausted_minutes, book_status,
                spot_status, spot_volume_usd, spot_taker_buy_usd,
                spot_delta_usd, spot_trades, spot_share, spot_premium,
                minutes_final, ratios_complete
            ) VALUES (
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
                $18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,
                $32,$33,$34,$35,$36,$37,$38,$39,$40,$41,$42,$43,$44,$45,$46,
                $47,$48,$49,$50,$51,$52,$53,$54,$55,$56,$57,$58,$59,$60
            )
            """,
            f5_params,
        )

        # Seed bn.feature_hourly so microstructure cohort percentiles run end-to-end
        fh_params = []
        for h_off in range(-24, 9):
            hr = start + h_off * HOUR
            vol_h = 1_200_000.0 if h_off < 0 else 10_000_000.0
            oic_h = 10_000_000.0 if h_off < 0 else 12_400_000.0
            px_h = 1.0 if h_off < 0 else 1.25
            fh_params.append(
                (
                    sym,
                    hr,
                    px_h,
                    px_h,
                    px_h,
                    px_h,
                    vol_h,
                    0.0,
                    oic_h * px_h,
                    0.0001,
                    0.0001,
                    1.2 if h_off < 0 else 0.9,
                    1.3 if h_off < 0 else 1.0,
                )
            )
        await conn.executemany(
            """
            INSERT INTO bn.feature_hourly (
                symbol, hour, open, high, low, close, volume_usd, delta_usd,
                oi_usd, funding_avg, funding_last, account_ls_last,
                top_position_ls_last, minutes, final_minutes, trade_minutes,
                oi_minutes, funding_minutes, basis_minutes, obi_minutes
            ) VALUES (
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
                60,60,60,60,60,60,60
            ) ON CONFLICT (symbol, hour) DO NOTHING
            """,
            fh_params,
        )

        # Run CLI strictly read-only against DB and inspect generated files
        rc = await cpr.main(
            [
                "--cycle-ids",
                str(cycle_id),
                "--out-dir",
                str(tmp_path),
                "--dsn",
                dsn,
            ]
        )
        assert rc == 0

        md_path = tmp_path / f"report_{cycle_id}.md"
        json_path = tmp_path / f"ai_input_{cycle_id}.json"
        assert md_path.exists() and json_path.exists()
        assert json_path.stat().st_size <= 12_000

        md_text = md_path.read_text(encoding="utf-8")
        ai_obj = json.loads(json_path.read_text(encoding="utf-8"))
        assert f"周期 {cycle_id}" in md_text
        assert "## 逐段走势" in md_text
        assert "## 见顶前后" in md_text
        assert "## 周期结束后到现在" in md_text
        assert "峰值小时成交" in md_text
        assert "峰值持仓(币)倍数" in md_text
        assert ai_obj["cycle_id"] == cycle_id
        assert ai_obj["symbol"] == sym
        assert len(ai_obj["legs"]) >= 2
        assert "report_md" not in ai_obj

        # Also verify read-only public.bn_funding query for narrowed-cap symbols
        await conn.execute(
            """
            UPDATE public.bn_symbols
            SET funding_cap = 0.00005, funding_floor = -0.00005
            WHERE symbol = $1
            """,
            sym,
        )
        await conn.execute(
            """
            UPDATE bn.market_features_5m
            SET funding_rate = -0.00005
            WHERE symbol = $1 AND time >= $2
            """,
            sym,
            start + 6 * HOUR,
        )
        await conn.executemany(
            """
            INSERT INTO public.bn_funding (
                time, symbol, funding_rate, mark_price, rate_type, receipt_timestamp
            ) VALUES ($1, $2, $3, 1.2, 'Regular', $1)
            ON CONFLICT (time, symbol, rate_type) DO NOTHING
            """,
            [
                (start + 2 * HOUR, sym, -0.015),
                (start + 6 * HOUR, sym, -0.00005),
            ],
        )
        narrow_res = await cpr.build_program_report_from_db(
            conn, cycle_id, now=end + 2 * HOUR
        )
        expected_bj = cpr.fmt_bj(start + 6 * HOUR)
        expected_ev = f"资金费上下限自 {expected_bj} 起被收窄至 ±0.0050%"
        assert expected_ev in narrow_res["report_md"]
    finally:
        await conn.execute("SET search_path TO bn, public")
        if cycle_id is not None:
            await conn.execute(
                "DELETE FROM bn.library_cycle_reviews WHERE cycle_id = $1",
                cycle_id,
            )
            await conn.execute(
                "DELETE FROM bn.library_cycles WHERE id = $1",
                cycle_id,
            )
        await conn.execute(
            "DELETE FROM public.bn_funding WHERE symbol = $1",
            sym,
        )
        await conn.execute(
            "DELETE FROM bn.feature_hourly WHERE symbol = $1",
            sym,
        )
        await conn.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = $1",
            sym,
        )
        await conn.execute("DELETE FROM public.bn_symbols WHERE symbol = $1", sym)
        await conn.close()


def test_code_lint_handles_timestamps_directly_adjacent_to_cjk():
    """Timestamps adjacent to CJK ('12-17 21:10先') must not trigger false flags."""
    report_md = (
        "# RIVER 周期 515 · 程序版报告\n"
        "- L1 上涨 12-17 21:10–12-18 09:05，涨幅 +88.5%，成交 12.3M，持仓 +15.0%\n"
        "- L5 主升 12-18 09:05–12-18 14:20，最高价 1.85\n"
    )
    ai_ok = {
        "audit_flags": [],
        "synthesis": (
            "12-17 21:10先于L1起涨，至09:05冲顶至1.85，"
            "在L5放量12.3M并伴随持仓+15.0%扩张。"
        ),
        "hypotheses": ["于12-17 21:10启动前可能存在站外现货买盘，至12-18 14:20结束。"],
        "tags": {
            "rise_driver": ["leveraged_long_build"],
            "top_signal": ["long_profit_take"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "retail_contrarian",
        },
    }
    faults_ok = cpr.code_lint(report_md, ai_ok)
    assert faults_ok == []

    # Fabricated timestamp adjacent to CJK must still be caught as timestamp_mismatch
    ai_bad_ts = dict(ai_ok)
    ai_bad_ts["synthesis"] = "12-17 21:15先起涨，成交12.3M。"
    faults_bad_ts = cpr.code_lint(report_md, ai_bad_ts)
    assert any(f["category"] == "timestamp_mismatch" for f in faults_bad_ts)

    # Fabricated number adjacent to CJK must still be caught as number_mismatch
    ai_bad_num = dict(ai_ok)
    ai_bad_num["synthesis"] = "12-17 21:10先起涨，成交99.9M。"
    faults_bad_num = cpr.code_lint(report_md, ai_bad_num)
    assert any(f["category"] == "number_mismatch" for f in faults_bad_num)


def test_a1_displayed_precision_for_low_vol_high_and_liq_1pct():
    """A1: 0.4989 rounds to 0.50 -> not low_vol_high; 0.996% -> 1.00% shock tier."""
    # Liquidation 0.996% rounds to 1.00% -> must use shock tier, never "未达 1%"
    tier = cpr.describe_liq_tier(99_600.0, 10_000_000.0)
    assert tier is not None
    assert "显著强平冲击" in tier
    assert "未达 1%" not in tier

    # Top-2h ratio 0.4989 rounds to 0.50 -> is_low_vol_high must be False
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    rows = []
    # 24 bars (2h) of peak vol = 4610k/24, then 24 bars of top vol = 2300k/24
    # exact ratio = 2300 / 4610 = 0.498915 -> rounds to 0.50
    for i in range(48):
        ts = start + i * M5
        v = (4_610_000.0 / 24.0) if i < 24 else (2_300_000.0 / 24.0)
        px = 1.0 + i * 0.01
        rows.append(_bar(ts, o=px, c=px + 0.01, h=px + 0.01, vol=v, delta=v * 0.05))
    cy_norm = cpr.normalize_5m_rows(rows)
    tc = cpr.compute_top_check(
        cy_norm,
        [],
        cy_norm,
        peak_idx=47,
        total_cycle_vol=sum(float(r["volume_usd"] or 0.0) for r in cy_norm),
        base_vol_5m=100_000.0,
        base_ats=500.0,
        has_spot_pair=False,
        cap_pct=2.0,
        floor_pct=-2.0,
    )
    assert tc["ratio"] == 0.50
    assert tc["is_low_vol_high"] is False


def test_a2_missing_perp_data_renders_not_collected_never_zero_or_100pct():
    """A2 (Cycle 544 ZEC): missing perp prints 未采集/无法判断, never 0/+0/100%."""
    start = datetime(2026, 12, 21, 6, 0, tzinfo=UTC)
    end = start + 8 * HOUR
    rows = []
    px = 1.0
    for i in range(-24 * 12, 9 * 12):
        ts = start + i * M5
        if i < 0:
            nxt = 1.0
        elif i < 48:
            nxt = 1.0 + (i + 1) * (0.5 / 48.0)
        else:
            nxt = max(1.1, 1.5 - (i - 47) * (0.4 / 48.0))
        # Perp stops at start + 2h (i == 24); spot keeps running
        has_perp = i < 24
        row = _bar(
            ts,
            symbol="ZEC-USDT-SWAP",
            o=px,
            c=nxt,
            vol=200_000.0 if has_perp else 0.0,
            delta=20_000.0 if has_perp else 0.0,
            oi=10_000_000.0 if has_perp else 0.0,
            spot_status="VALID",
            svol=150_000.0,
            sbuy=90_000.0,
            sdelta=30_000.0,
            sprem=0.002,
        )
        if not has_perp:
            row["trade_status"] = "NOT_COLLECTED"
            row["volume_usd"] = None
            row["buy_volume_usd"] = None
            row["sell_volume_usd"] = None
            row["delta_usd"] = None
            row["trade_count"] = None
            row["oi"] = None
            row["oi_usd"] = None
            row["oi_status"] = "NOT_COLLECTED"
        else:
            row["trade_status"] = "VALID"
        rows.append(row)
        px = nxt

    cycle = {
        "id": 544,
        "symbol": "ZEC-USDT-SWAP",
        "direction": "up",
        "kind": "fast",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 4 * HOUR,
        "extreme_price": 1.5,
        "low_at": end,
        "low_price": 1.1,
        "end_at": end,
        "move_pct": 0.5,
        "rise_pct": 50.0,
        "fall_pct": 26.7,
        "hours_up": 4.0,
        "hours_down": 4.0,
    }
    res = cpr.generate_program_report(cycle, rows, now=end + HOUR)
    md = res["report_md"]
    assert "合约成交/衍生品仅覆盖" in md
    assert "无法判断是否缩量新高" in md
    assert "不算缩量新高" not in md
    assert "现货占成交 100%" not in md
    assert "（100%）" not in md
    assert "未采集" in md
    assert res["top_check"]["ratio"] is None
    assert res["top_check"]["is_low_vol_high"] is None
    # Fall overview has perp_ok == 0 -> vol and delta are None, never 0.0
    assert res["overview"]["fall"]["perp_ok"] == 0.0
    assert res["overview"]["fall"]["vol"] is None
    assert res["overview"]["fall"]["delta"] is None
    assert res["overview"]["fall"]["share"] is None


def test_a3_long_leg_acc_extremes_peak_1h_vol_top_5m_vol_and_liq_peak_time():
    """A3: >=24h leg prints acc min/max + peak 1h vol; top-vol 5m bar & >=10k liq ts."""
    start = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    end = start + 34 * HOUR
    rows = []
    # Pre-24h baseline
    for i in range(-12 * 12, 0):
        rows.append(_bar(start + i * M5, o=1.0, c=1.0, vol=50_000.0))
    # 30h rise leg with mild per-bar ret except 1 huge-volume flat bar at +10h
    # plus acc dip to 0.72 at +12h, plus 25k liq bar at +15h
    px = 1.0
    for i in range(34 * 12):
        ts = start + i * M5
        if i < 30 * 12:
            nxt = 1.0 + (i + 1) * (0.4 / (30 * 12))
            vol = 100_000.0
            acc = 1.2
            lliq, sliq = 0.0, 0.0
            if i == 10 * 12:
                vol = 20_000_000.0  # Huge volume, tiny return -> must enter key_bars!
                nxt = px * 1.0005
            if i == 12 * 12:
                acc = 0.72  # >15% dip below 1.2 endpoints
            if i == 15 * 12:
                sliq = 25_000.0  # >=10k liq -> peak 5m timestamp printed
        else:
            nxt = max(1.1, 1.4 - (i - 30 * 12 + 1) * (0.3 / (4 * 12)))
            vol = 120_000.0
            acc = 1.1
            lliq, sliq = 0.0, 0.0
        rows.append(
            _bar(
                ts,
                o=px,
                c=nxt,
                vol=vol,
                delta=vol * 0.05,
                oi=10_000_000.0,
                acc=acc,
                liq_status="OBSERVED",
                lliq=lliq,
                sliq=sliq,
                liq_max=sliq if sliq > 0 else None,
            )
        )
        px = nxt

    cycle = {
        "id": 990,
        "symbol": "A3T-USDT-SWAP",
        "direction": "up",
        "kind": "slow",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 30 * HOUR,
        "extreme_price": 1.4,
        "low_at": end,
        "low_price": 1.1,
        "end_at": end,
        "move_pct": 0.4,
        "rise_pct": 40.0,
        "fall_pct": 21.4,
        "hours_up": 30.0,
        "hours_down": 4.0,
    }
    res = cpr.generate_program_report(cycle, rows, now=end + HOUR)
    md = res["report_md"]
    assert "段内全市场账户多空比最低 0.72" in md
    assert "段内峰值小时成交" in md
    assert f"峰值 5m 在 {cpr.fmt_bj(start + 15 * HOUR)}" in md
    # Highest-volume 5m bar at +10h must appear in key_bars despite tiny |ret|
    kb_times = {kb["time_bj"] for kb in res["key_bars"]}
    assert cpr.fmt_bj(start + 10 * HOUR) in kb_times
    assert any("周期最大 5m 成交" in kb["label"] for kb in res["key_bars"])


def test_eval2_a1_a2_a3_lib_min_ratio_times_pre24_extremes_and_12h_threshold():
    """Eval2 A1 (lib acc/tpos min+time), A2 (pre24 hi/lo/oi_min/vol1h), A3 (>=12h)."""
    start = datetime(2026, 12, 11, 0, 0, tzinfo=UTC)
    end = start + 20 * HOUR
    rows = []
    # Pre-24h window with distinct hi, lo, oi_max, oi_min, and peak 1h volume
    for i in range(-24 * 12, 0):
        ts = start + i * M5
        o_px, c_px, h_px, l_px = 1.0, 1.0, 1.0, 1.0
        vol, oi = 80_000.0, 10_000_000.0
        if i == -18 * 12:
            h_px = 1.12  # pre24 price high
        if i == -14 * 12:
            l_px = 0.91  # pre24 price low
        if i == -12 * 12:
            oi = 11_500_000.0  # pre24 OI max
        if i == -8 * 12:
            oi = 8_500_000.0  # pre24 OI min
        if -6 * 12 <= i < -5 * 12:
            vol = 900_000.0  # pre24 peak hourly vol (10.8M/h)
        rows.append(
            _bar(ts, o=o_px, h=h_px, low=l_px, c=c_px, vol=vol, oi=oi, acc=0.97)
        )

    # 16h rise (produces a ~13h main leg: >= 12h, < 24h -> tests A3 12h threshold!)
    # plus 4h fall leg; acc hits 0.816 at start + 5h, tpos hits 0.785 at start + 7h
    px = 1.0
    for i in range(20 * 12):
        ts = start + i * M5
        if i < 16 * 12:
            nxt = 1.0 + (i + 1) * (0.3 / (16 * 12))
            vol = 100_000.0
            if 3 * 12 <= i < 4 * 12:
                vol = 500_000.0
            acc = 0.816 if i == 5 * 12 else 0.95
            tpos = 0.785 if i == 7 * 12 else 1.10
        else:
            nxt = max(1.05, 1.3 - (i - 16 * 12 + 1) * (0.25 / (4 * 12)))
            vol = 110_000.0
            acc, tpos = 0.96, 1.08
        rows.append(_bar(ts, o=px, c=nxt, vol=vol, oi=10_000_000.0, acc=acc, tpos=tpos))
        px = nxt

    cycle = {
        "id": 438,
        "symbol": "ACC-USDT-SWAP",
        "direction": "up",
        "kind": "fast",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 16 * HOUR,
        "extreme_price": 1.3,
        "low_at": end,
        "low_price": 1.05,
        "end_at": end,
        "move_pct": 0.3,
        "rise_pct": 30.0,
        "fall_pct": 19.2,
        "hours_up": 16.0,
        "hours_down": 4.0,
    }
    lib_rows = [
        {
            "rise_pct": 40.0,
            "fall_pct": 25.0,
            "hours_up": 10.0,
            "hours_down": 10.0,
            "peak_oi_coin_vs_pre_start": 1.5,
            "min_account_ls_vs_start": 0.75,
            "min_top_position_ls": 0.90,
            "peak_volume_vs_prior_7d_mean": 10.0,
            "max_funding_pct": 0.05,
        },
        {
            "rise_pct": 20.0,
            "fall_pct": 15.0,
            "hours_up": 20.0,
            "hours_down": 5.0,
            "peak_oi_coin_vs_pre_start": 2.0,
            "min_account_ls_vs_start": 0.95,
            "min_top_position_ls": 1.20,
            "peak_volume_vs_prior_7d_mean": 30.0,
            "max_funding_pct": 0.01,
        },
    ]
    res = cpr.generate_program_report(cycle, rows, library_rows=lib_rows, now=end)
    md = res["report_md"]

    # A1: cycle-wide min account_ls value + BJ time & min top_position_ls BJ time
    acc_t_bj = cpr.fmt_bj(start + 5 * HOUR)
    tpos_t_bj = cpr.fmt_bj(start + 7 * HOUR)
    assert f"最低账户多空比 0.816（{acc_t_bj}，为起点 84%" in md
    assert f"最低大户持仓比 0.785（{tpos_t_bj}，" in md

    # A2: pre24 summary prints hi/lo + times, oi_max & oi_min times, peak 1h vol + time
    assert f"最高 1.12（{cpr.fmt_bj(start - 18 * HOUR)}）" in md
    assert f"最低 0.91（{cpr.fmt_bj(start - 14 * HOUR)}）" in md
    assert f"最高在 {cpr.fmt_bj(start - 12 * HOUR)}" in md
    assert f"最低在 {cpr.fmt_bj(start - 8 * HOUR)}" in md
    assert f"峰值小时成交 10.80M（{cpr.fmt_bj(start - 6 * HOUR)}）" in md

    # A3-optional: 14h rise leg (>= 12h, < 24h) prints peak 1h vol & acc extremes
    assert f"段内峰值小时成交 6.00M（{cpr.fmt_bj(start + 3 * HOUR)}）" in md
    assert f"段内全市场账户多空比最低 0.82（{acc_t_bj}）" in md


def test_code_lint_parity_live_vs_persisted_lint_ctx():
    """DB-persisted {report_md, ai_input, lint_ctx} matches live code_lint 100%."""
    start = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    end = start + 10 * HOUR
    rows = []
    px = 1.0
    for i in range(-12, 10 * 12):
        ts = start + i * M5
        if i < 0:
            nxt = 1.0
            delta = 0.0
        elif i < 5 * 12:
            nxt = 1.0 + (i + 1) * (0.4 / (5 * 12))
            # Negative delta during rise to trigger active_chase_buy lint guard
            delta = -50_000.0
        else:
            nxt = max(1.05, 1.4 - (i - 5 * 12 + 1) * (0.35 / (5 * 12)))
            delta = -60_000.0
        rows.append(
            _bar(
                ts,
                o=px,
                c=nxt,
                vol=250_000.0,
                delta=delta,
                oi=10_000_000.0 + max(0, i) * 10_000.0,
                fr=0.00005,
                liq_status="NOT_COLLECTED",
                book_status="NOT_COLLECTED",
            )
        )
        px = nxt

    cycle = {
        "id": 910,
        "symbol": "PARITY-USDT-SWAP",
        "direction": "up",
        "kind": "fast",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 5 * HOUR,
        "extreme_price": 1.4,
        "low_at": end,
        "low_price": 1.05,
        "end_at": end,
        "move_pct": 0.4,
        "rise_pct": 40.0,
        "fall_pct": 25.0,
        "hours_up": 5.0,
        "hours_down": 5.0,
    }
    live = cpr.generate_program_report(cycle, rows, library_rows=[], now=end)
    lint_ctx = cpr.extract_lint_ctx(live)
    persisted = json.loads(
        json.dumps(
            {
                "report_md": live["report_md"],
                "ai_input": live["ai_input"],
                "lint_ctx": lint_ctx,
            },
            ensure_ascii=False,
        )
    )

    valid_out = {
        "audit_flags": [],
        "synthesis": "价格拉升后回落，上涨期合约主动净买为负，整体缺乏盘口与爆仓记录。",
        "hypotheses": ["可能由外部现货或挂单驱动，合约成交无法单独证实。"],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    assert cpr.code_lint(live, valid_out) == []
    assert cpr.code_lint(persisted, valid_out) == []

    # Deliberately invalid tags across all lint_ctx-dependent hard rules
    invalid_cases = [
        {"rise_driver": ["active_chase_buy"]},
        {"rise_driver": ["short_squeeze"]},
        {"rise_driver": ["thin_book_spike"]},
        {"top_signal": ["short_capitulation"]},
        {"top_signal": ["long_crowding_exhaustion"]},
        {"fall_driver": ["long_liq_cascade"]},
    ]
    for override in invalid_cases:
        bad = json.loads(json.dumps(valid_out))
        bad["tags"].update(override)
        live_faults = cpr.code_lint(live, bad)
        persisted_faults = cpr.code_lint(persisted, bad)
        assert live_faults, f"expected fault for {override}"
        assert persisted_faults == live_faults

    prompt = cpr.build_program_ai_prompt(
        live["ai_input"],
        live["report_md"],
        prior_faults=cpr.code_lint(persisted, bad),
        user_feedback_note="请更明确说明无盘口数据",
    )
    assert "## 程序版 5 分钟周期报告" in prompt
    assert "## 结构化摘要" in prompt
    assert "## 用户反馈" in prompt
    assert "请更明确说明无盘口数据" in prompt
    assert "## 上次自动核对未通过项" in prompt


def test_canary_fix1_system_prompt_rules_and_liq_hard_lint_gate():
    """Canary fix 1: system prompt encodes the 4 advisor rules; lint keeps 1% gate."""
    sys_p = cpr.PROGRAM_AI_SYSTEM_PROMPT
    assert cpr.PROGRAM_REPORT_PROMPT_VERSION == "program-v1"
    assert cpr.PROGRAM_REPORT_REV == "program-v1.2"
    # Rule 1: abrupt_dump boundary
    assert "abrupt_dump" in sys_p and "≥15%" in sys_p and "long_profit_take" in sys_p
    # Rule 2: crowd_pattern anchored on rise period
    assert "crowd_pattern 以上涨期（起涨→见顶）为主判断" in sys_p
    # Rule 3: whole-phase overview scope + driver weighting
    assert "overview" in sys_p and "L1" in sys_p and "见顶后 3 小时" in sys_p
    assert "leveraged_long_build" in sys_p and ">+30%" in sys_p
    assert "squeeze_bounce_bleed" in sys_p
    # Rule 4: audit_flags noise suppression
    assert "overclaim_on_missing_data" in sys_p
    assert "shorts_into_rise" in sys_p and "external_or_passive_led" in sys_p
    assert "交给 AI 的疑点" in sys_p

    # Hard code_lint gate still rejects short_squeeze / long_liq_cascade at 0.6% (< 1%)
    persisted_06 = {
        "report_md": "# TEST\n",
        "ai_input": {},
        "lint_ctx": {
            "overview": {
                "rise": {
                    "delta": 100_000.0,
                    "vol": 10_000_000.0,
                    "liq_ok": 1.0,
                    "book_ok": 1.0,
                    "sliq": 60_000.0,
                    "fr_max": 0.01,
                    "ih1": 8,
                },
                "fall": {
                    "vol": 10_000_000.0,
                    "liq_ok": 1.0,
                    "lliq": 60_000.0,
                },
            },
            "top_check": {"ratio": 0.6, "fr_top_max": 0.01, "pre_3h": None},
            "legs": [],
        },
    }
    bad_liq = {
        "audit_flags": [],
        "synthesis": "拉升后回落。",
        "hypotheses": [],
        "tags": {
            "rise_driver": ["short_squeeze"],
            "top_signal": [],
            "fall_driver": ["long_liq_cascade"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    faults = cpr.code_lint(persisted_06, bad_liq)
    locs = {f["location"] for f in faults}
    assert "tags.rise_driver" in locs
    assert "tags.fall_driver" in locs


def test_backfill1_fixes_prompt_absorption_funding_and_liq_gates():
    """Backfill batch 1 fixes 1-4 + program-v1.2 revision bump."""
    # Fix 1: Prompt crowd_pattern boundary rule
    sys_p = cpr.PROGRAM_AI_SYSTEM_PROMPT
    assert cpr.PROGRAM_REPORT_REV == "program-v1.2"
    assert "位于 1 的两侧" in sys_p
    assert "同在 > 1 同侧偏多" in sys_p
    assert ">= 25%" in sys_p and "跌破 1.0" in sys_p

    # Fix 2: distribution_absorption bounds, no co-fire, and book_ok < 0.3 wording
    # 2a) Deep drop (-6.0%, 529 L1) must NOT trigger distribution_absorption
    _, s_deep, _, tags_deep, _ = cpr.judge_leg(
        _make_leg_stats(pct=-6.0, doi=0.0, delta=13_700.0, dr=3.5, book_ok=0.0),
        has_spot_pair=False,
    )
    assert "distribution_absorption" not in tags_deep
    assert not any("派发吸收" in x for x in s_deep)

    no_book_abs = "被动卖盘在高位吸收买盘（派发吸收，本段无盘口数据）"
    # 2b) Boundary -1.5% fires; -1.6% does not
    _, s_edge_in, _, tags_edge_in, _ = cpr.judge_leg(
        _make_leg_stats(pct=-1.5, doi=0.0, delta=50_000.0, dr=2.0, book_ok=0.29),
        has_spot_pair=False,
    )
    assert "distribution_absorption" in tags_edge_in
    assert any(no_book_abs in x for x in s_edge_in)
    _, _, _, tags_edge_out, _ = cpr.judge_leg(
        _make_leg_stats(pct=-1.6, doi=0.0, delta=50_000.0, dr=2.0, book_ok=1.0),
        has_spot_pair=False,
    )
    assert "distribution_absorption" not in tags_edge_out

    # 2c) No co-fire with active_chase_buy (533 L14) or turnover_buy (511 L3)
    b_chase, s_chase, _, tags_chase, _ = cpr.judge_leg(
        _make_leg_stats(pct=0.5, doi=5.0, delta=100_000.0, dr=3.0, book_ok=0.0),
        has_spot_pair=False,
    )
    assert "distribution_absorption" in tags_chase
    assert "active_chase_buy" not in tags_chase
    assert "two_way_build" not in tags_chase
    assert not any("主动追买" in x for x in b_chase)
    assert any(no_book_abs in x for x in s_chase)
    assert not any("卖方挂单" in x for x in s_chase)

    b_turn, s_turn, _, tags_turn, _ = cpr.judge_leg(
        _make_leg_stats(pct=0.4, doi=0.2, delta=100_000.0, dr=3.0, book_ok=0.5),
        has_spot_pair=False,
    )
    assert "distribution_absorption" in tags_turn
    assert "turnover_buy" not in tags_turn
    assert not any("换手上涨" in x for x in b_turn)
    assert any("卖方挂单在高位持续吸收买盘（派发吸收）" in x for x in s_turn)

    # Normal rise (> +1.0%) still fires active_chase_buy, not distribution_absorption
    _, _, _, tags_up, _ = cpr.judge_leg(
        _make_leg_stats(pct=2.0, doi=5.0, delta=100_000.0, dr=3.0, book_ok=1.0),
        has_spot_pair=False,
    )
    assert "active_chase_buy" in tags_up
    assert "distribution_absorption" not in tags_up

    # Fix 3: describe_funding neutral-convergence direction (503 FIL L12 + mirrors)
    ft_below = cpr.describe_funding(
        {"fr0": 0.0081, "fr1": 0.0019, "ih1": 8}, cap_pct=2.0, floor_pct=-2.0
    )
    assert ft_below is not None
    assert "多头付费减少，降至中性 0.0100% 以下" in ft_below
    assert "向中性 0.0100% 靠拢" not in ft_below

    ft_above = cpr.describe_funding(
        {"fr0": 0.0300, "fr1": 0.0100, "ih1": 8}, cap_pct=2.0, floor_pct=-2.0
    )
    assert ft_above is not None
    assert "多头付费减少，向中性 0.0100% 靠拢" in ft_above

    ft_neg_nar = cpr.describe_funding(
        {"fr0": -0.0500, "fr1": -0.0100, "ih1": 8}, cap_pct=2.0, floor_pct=-2.0
    )
    assert ft_neg_nar is not None
    assert "负费率收窄" in ft_neg_nar and "向中性" not in ft_neg_nar

    _, s_unw_below, _, _, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-5.0, doi=-5.0, delta=-100_000.0, dr=-2.0, fr0=0.008, fr1=0.002, ih1=8
        ),
        has_spot_pair=False,
    )
    assert not any("费率向中性回落" in x for x in s_unw_below)

    # Fix 4: long_liquidation / short_squeeze full-tier gates
    # 4a) Partial coverage < 0.5 and lliq/leg_vol < 1% (510 ONE L11) -> participation
    t_cov = datetime(2026, 12, 21, 8, 45, tzinfo=UTC)
    _, s_510, _, tags_510, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-15.0,
            doi=-5.0,
            delta=-200_000.0,
            dr=-2.0,
            vol=4_040_000.0,
            liq_ok=0.11,
            liq_first_t=t_cov,
            liq_covered_vol=468_000.0,
            lliq=5_800.0,
            sliq=100.0,
        ),
        has_spot_pair=False,
    )
    assert "long_liq_participation" in tags_510
    assert "long_liquidation" not in tags_510
    assert not any("显著强平冲击" in x for x in s_510)

    # 4b) Partial coverage < 0.5 BUT lliq/leg_vol >= 1% -> keeps long_liquidation
    _, _, _, tags_cov_ok, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-5.0,
            doi=-5.0,
            delta=-100_000.0,
            dr=-2.0,
            vol=500_000.0,
            liq_ok=0.3,
            liq_first_t=t_cov,
            liq_covered_vol=150_000.0,
            lliq=6_000.0,
            sliq=100.0,
        ),
        has_spot_pair=False,
    )
    assert "long_liquidation" in tags_cov_ok

    # 4c) Tiny notional < $5000 (510 L14) -> downgraded to participation
    _, s_tiny, _, tags_tiny, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-5.0,
            doi=-5.0,
            delta=-20_000.0,
            dr=-2.0,
            vol=85_000.0,
            liq_ok=1.0,
            lliq=948.0,
            sliq=10.0,
        ),
        has_spot_pair=False,
    )
    assert "long_liq_participation" in tags_tiny
    assert "long_liquidation" not in tags_tiny
    assert not any("显著强平冲击" in x for x in s_tiny)

    # 4d) Flat drop pct > -1% (495 L15: -0.3%) -> downgraded to participation
    _, _, _, tags_flat_dn, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=-0.3,
            doi=-5.0,
            delta=-20_000.0,
            dr=-2.0,
            vol=343_000.0,
            liq_ok=1.0,
            lliq=5_900.0,
            sliq=100.0,
        ),
        has_spot_pair=False,
    )
    assert "long_liq_participation" in tags_flat_dn
    assert "long_liquidation" not in tags_flat_dn

    # 4e) Mirror for short_squeeze: fails pct < +1% / notional < 5k / partial cov
    for kw in (
        {"pct": 0.5, "vol": 300_000.0, "liq_ok": 1.0, "sliq": 6_000.0},
        {"pct": 5.0, "vol": 85_000.0, "liq_ok": 1.0, "sliq": 2_000.0},
        {
            "pct": 5.0,
            "vol": 2_000_000.0,
            "liq_ok": 0.2,
            "liq_first_t": t_cov,
            "liq_covered_vol": 400_000.0,
            "sliq": 6_000.0,
        },
    ):
        b_sq, _, _, tags_sq, _ = cpr.judge_leg(
            _make_leg_stats(doi=-5.0, delta=50_000.0, dr=2.0, lliq=100.0, **kw),
            has_spot_pair=False,
        )
        assert "short_liq_participation" in tags_sq
        assert "short_squeeze" not in tags_sq
        assert not any("显著强平冲击" in x for x in b_sq)

    b_sq_ok, _, _, tags_sq_ok, _ = cpr.judge_leg(
        _make_leg_stats(
            pct=2.0,
            doi=-5.0,
            delta=50_000.0,
            dr=2.0,
            vol=500_000.0,
            liq_ok=0.6,
            sliq=10_000.0,
            lliq=100.0,
        ),
        has_spot_pair=False,
    )
    assert "short_squeeze" in tags_sq_ok
    assert any("显著强平冲击" in x for x in b_sq_ok)


def test_code_lint_allowlist_digit_boundaries():
    """Allowlist regex must enforce digit/dot boundaries on both sides."""
    base_report = {
        "report_md": "# TEST\n- 11-11 21:20 见顶 0.5518，随后回落。\n",
        "ai_input": {},
        "lint_ctx": {
            "overview": {
                "rise": {
                    "delta": 100_000.0,
                    "vol": 10_000_000.0,
                    "liq_ok": 1.0,
                    "book_ok": 1.0,
                    "sliq": 0.0,
                    "fr_max": 0.005,
                    "ih1": 4,
                },
                "fall": {"vol": 10_000_000.0, "liq_ok": 1.0, "lliq": 0.0},
            },
            "top_check": {"ratio": 0.6, "fr_top_max": 0.005, "pre_3h": None},
            "legs": [],
        },
    }

    def _out(synth: str) -> dict:
        return {
            "audit_flags": [],
            "synthesis": synth,
            "hypotheses": [],
            "tags": {
                "rise_driver": ["spot_or_external_led"],
                "top_signal": [],
                "fall_driver": ["voluntary_unwind"],
                "crowd_pattern": "broad_consensus_long",
            },
        }

    # Cycle 63 regression: 0.5518 in report must NOT be partially stripped by 0.5 -> 518
    assert cpr.code_lint(base_report, _out("11-11 21:20 见顶 0.5518。")) == []

    # Standalone allowlist tokens remain permitted without appearing in report_md
    allowed_text = (
        "L1 第 2 段 5 分钟 2 小时 3 小时 6 小时 24 小时 7 天 "
        "5bps 10bps 25bps 前10档 0.005% 0.01% 比值 0.5 门槛 1% 1.1倍。"
    )
    assert cpr.code_lint(base_report, _out(allowed_text)) == []

    # Larger numbers containing allowlist substrings must NOT be partially stripped
    for bad_phrase, expected_tok in (
        ("涨幅 11%。", "11%"),
        ("放量 11.1倍。", "11.1倍"),
        ("费率 10.01%。", "10.01%"),
        ("价差 1.5bps。", "1.5bps"),
        ("深度 110档。", "110"),
        ("持续 15分钟。", "15"),
        ("持续 12小时。", "12"),
        ("持续 17天。", "17"),
        ("区间 10.5 见顶。", "10.5"),
    ):
        faults = cpr.code_lint(base_report, _out(bad_phrase))
        assert len(faults) == 1, f"expected 1 fault for {bad_phrase!r}, got {faults}"
        assert faults[0]["category"] == "number_mismatch"
        assert expected_tok in faults[0]["detail"]

    # 0.5 must not strip from unit-attached tokens like 0.5bps when 0.5 not in report
    other_report = {**base_report, "report_md": "# TEST\n- 11-11 21:20 见顶 2.3456。\n"}
    faults_05bps = cpr.code_lint(other_report, _out("价差 0.5bps。"))
    assert len(faults_05bps) == 1
    assert faults_05bps[0]["category"] == "number_mismatch"
    assert "0.5bps" in faults_05bps[0]["detail"]

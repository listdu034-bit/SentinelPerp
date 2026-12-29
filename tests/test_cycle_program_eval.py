"""Unit & DB integration tests for program-report full validation (doc 91)."""

from __future__ import annotations

import copy
import json
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import pytest

from backend.library import cycle_program_eval as cpe
from backend.library import cycle_program_report as cpr
from tests.test_cycle_program_report import _bar

UTC = timezone.utc
M5 = timedelta(minutes=5)
HOUR = timedelta(hours=1)


def _build_synthetic_cycle_report(
    *,
    cycle_id: int = 901,
    symbol: str = "EVAL-USDT-SWAP",
    start: datetime = datetime(2026, 12, 22, 0, 0, tzinfo=UTC),
    with_spot: bool = True,
    with_book: bool = True,
    with_liq: bool = True,
) -> dict:
    """Build a realistic clean program report via generate_program_report."""
    end = start + 8 * HOUR
    rows = []
    px = 1.0
    for i in range(-26 * 12, 10 * 12):
        ts = start + i * M5
        if i < 0:
            nxt, vol, delta, oi = 1.0, 100_000.0, 0.0, 10_000_000.0
            acc, tpos = 1.2, 1.2
        elif i < 48:
            nxt = 1.0 + (i + 1) * (0.5 / 48.0)
            vol, delta = 1_000_000.0, 40_000.0
            oi = 10_000_000.0 + (i + 1) * 50_000.0
            acc = 1.2 - (i + 1) * (0.3 / 48.0)
            tpos = 1.2 + (i + 1) * (0.3 / 48.0)
        elif i < 96:
            nxt = max(1.05, 1.5 - (i - 47) * (0.45 / 48.0))
            vol, delta = 700_000.0, -35_000.0
            oi = 12_400_000.0 - (i - 47) * 30_000.0
            acc, tpos = 0.95, 1.35
        else:
            nxt, vol, delta, oi = 1.05, 120_000.0, -2_000.0, 10_960_000.0
            acc, tpos = 0.95, 1.35

        rows.append(
            _bar(
                ts,
                symbol=symbol,
                o=px,
                c=nxt,
                vol=vol,
                delta=delta,
                oi=oi,
                fr=0.0001,
                basis_avg=5.0,
                acc=acc,
                tacc=acc,
                tpos=tpos,
                liq_status="OBSERVED" if with_liq else "NOT_COLLECTED",
                lliq=1_000.0 if with_liq else None,
                sliq=2_000.0 if with_liq else None,
                liq_max=1_500.0 if with_liq else None,
                book_status="VALID" if with_book else "NOT_COLLECTED",
                ask10=100_000.0 if with_book else None,
                bid10=90_000.0 if with_book else None,
                ask_t10=160_000.0 if with_book else None,
                bid_t10=150_000.0 if with_book else None,
                obi10=0.05 if with_book else None,
                obi=0.04 if with_book else None,
                spd_avg=2.0 if with_book else None,
                spd_max=5.0 if with_book else None,
                spot_status="VALID" if with_spot else "NO_SPOT_PAIR",
                svol=vol * 0.25 if with_spot else None,
                sbuy=vol * 0.14 if with_spot else None,
                sdelta=vol * 0.03 if with_spot else None,
                sprem=0.001 if with_spot else None,
            )
        )
        px = nxt

    cycle = {
        "id": cycle_id,
        "symbol": symbol,
        "direction": "up",
        "kind": "fast",
        "status": "complete",
        "start_at": start,
        "start_price": 1.0,
        "extreme_at": start + 4 * HOUR,
        "extreme_price": 1.5,
        "low_at": end,
        "low_price": 1.05,
        "end_at": end,
        "move_pct": 0.5,
        "rise_pct": 50.0,
        "fall_pct": 30.0,
        "hours_up": 4.0,
        "hours_down": 4.0,
    }
    return cpr.generate_program_report(
        cycle,
        rows,
        symbol_meta={
            "symbol": symbol,
            "onboard_at": start - timedelta(days=30),
            "funding_cap": 0.02,
            "funding_floor": -0.02,
            "funding_interval_hours": 4,
        },
        now=end + 2 * HOUR,
    )


# ---------------------------------------------------------------------------
# 1. Metric 1: self-consistency checker (0 faults clean + all 9 fault rules)
# ---------------------------------------------------------------------------


def test_metric1_clean_reports_have_zero_faults():
    """Clean reports (full data and no-spot/no-book/no-liq) pass with 0 faults."""
    clean_full = _build_synthetic_cycle_report(
        with_spot=True, with_book=True, with_liq=True
    )
    assert cpe.check_program_self_consistency(clean_full) == []

    clean_sparse = _build_synthetic_cycle_report(
        with_spot=False, with_book=False, with_liq=False
    )
    assert cpe.check_program_self_consistency(clean_sparse) == []


def test_metric1_detects_all_nine_self_consistency_faults():
    """Every required Metric 1 contradiction rule flags injected faults."""
    base = _build_synthetic_cycle_report(
        with_spot=False, with_book=False, with_liq=False
    )
    assert len(base["legs"]) >= 2

    # 1) Overlapping and gapped leg times
    r_overlap = copy.deepcopy(base)
    r_overlap["legs"][1]["t0"] = r_overlap["legs"][0]["t1"] - M5
    f1a = cpe.check_program_self_consistency(r_overlap)
    f1a_overlap = [
        f for f in f1a if f["rule"] == "leg_time_continuity" and "重叠" in f["detail"]
    ]
    assert f1a_overlap

    r_gap = copy.deepcopy(base)
    r_gap["legs"][1]["t0"] = r_gap["legs"][0]["t1"] + M5
    f1b = cpe.check_program_self_consistency(r_gap)
    f1b_gap = [
        f for f in f1b if f["rule"] == "leg_time_continuity" and "缺口" in f["detail"]
    ]
    assert f1b_gap

    # 2) Bull crowding / long paying more with negative funding
    r_crowding = copy.deepcopy(base)
    r_crowding["legs"][0]["fr1"] = -0.05
    r_crowding["legs"][0]["N"].append("资金费上升（多头付费增加，多单更拥挤）")
    f2 = cpe.check_program_self_consistency(r_crowding)
    assert any(f["rule"] == "bull_crowding_neg_funding" for f in f2)

    # 3) Orderbook claims without book data
    r_book = copy.deepcopy(base)
    r_book["legs"][0]["book_ok"] = 0.0
    r_book["legs"][0]["N"].append("上方卖盘被抽空，出现明显撤单")
    f3 = cpe.check_program_self_consistency(r_book)
    assert any(f["rule"] == "book_claim_without_data" for f in f3)

    # 4) Whale adding long / new long while OI falls (but negation is allowed)
    r_oi = copy.deepcopy(base)
    r_oi["legs"][0]["doi"] = -6.0
    r_oi["legs"][0]["B"] = []
    r_oi["legs"][0]["N"] = ["全市场账户多空比变化：不能判定为新多头进场"]
    assert not any(
        f["rule"] == "whale_long_on_oi_fall"
        for f in cpe.check_program_self_consistency(r_oi)
    )
    r_oi["legs"][0]["N"].append("大户按户数加多，新多进场")
    f4 = cpe.check_program_self_consistency(r_oi)
    assert any(f["rule"] == "whale_long_on_oi_fall" for f in f4)

    # 5) 缩量新高 mismatch vs top-2h ratio
    r_lvh = copy.deepcopy(base)
    r_lvh["top_check"]["ratio"] = 0.82
    r_lvh["top_check"]["is_low_vol_high"] = True
    r_lvh["report_md"] = r_lvh["report_md"].replace("不算缩量新高", "属于缩量新高")
    f5 = cpe.check_program_self_consistency(r_lvh)
    assert len([f for f in f5 if f["rule"] == "low_vol_high_mismatch"]) >= 2

    # 6) Basis directional claims vs bavg sign/size
    r_basis = copy.deepcopy(base)
    r_basis["legs"][0]["bavg"] = 4.0
    r_basis["legs"][0]["N"].append("合约买盘明显领先现货指数")
    r_basis["legs"][1]["bavg"] = -3.0
    r_basis["legs"][1]["N"].append("合约被卖得明显低于现货指数")
    f6 = cpe.check_program_self_consistency(r_basis)
    assert len([f for f in f6 if f["rule"] == "basis_direction_mismatch"]) == 2

    # 7) Cap clamp claimed outside valid cap window
    r_clamp = copy.deepcopy(base)
    r_clamp["meta"]["narrow_cap_clamp"] = True
    r_clamp["meta"]["cap_pct"] = 0.005
    r_clamp["meta"]["floor_pct"] = -0.005
    r_clamp["meta"]["narrow_since"] = r_clamp["legs"][0]["t1"] + HOUR
    r_clamp["legs"][0]["fr1"] = -0.005
    r_clamp["legs"][0]["N"].append("资金费被交易所上下限压住（-0.0050%）")
    f7 = cpe.check_program_self_consistency(r_clamp)
    assert any(f["rule"] == "cap_clamp_outside_window" for f in f7)

    # 8) "横盘" with |move| >= th/2
    r_flat = copy.deepcopy(base)
    r_flat["legs"][0]["name"] = "涨段横盘"
    r_flat["legs"][0]["phase_th"] = 0.08
    r_flat["legs"][0]["pct"] = 4.5
    f8 = cpe.check_program_self_consistency(r_flat)
    assert any(f["rule"] == "flat_label_large_move" for f in f8)

    # 9) Number printed for NOT_COLLECTED / MISSING fields
    r_miss = copy.deepcopy(base)
    r_miss["ai_input"]["legs"][0]["lliq_k"] = 12.3
    r_miss["ai_input"]["legs"][0]["ask10_k"] = 50.0
    r_miss["ai_input"]["legs"][0]["svol_m"] = 3.2
    f9 = cpe.check_program_self_consistency(r_miss)
    assert len([f for f in f9 if f["rule"] == "missing_field_number_printed"]) >= 3


# ---------------------------------------------------------------------------
# 2. Metric 2: infer_program_tags, stratified comparison & 30-sample draw
# ---------------------------------------------------------------------------


def test_infer_program_tags_respects_code_lint_and_branches():
    """infer_program_tags produces valid vocabulary tags compatible with code_lint."""
    rep = _build_synthetic_cycle_report(with_spot=True, with_book=True, with_liq=True)
    inferred = cpe.infer_program_tags(rep)
    tags = inferred["tags"]
    assert set(tags["rise_driver"]) <= cpr.RISE_DRIVER_TAGS
    assert set(tags["top_signal"]) <= cpr.TOP_SIGNAL_TAGS
    assert set(tags["fall_driver"]) <= cpr.FALL_DRIVER_TAGS
    assert tags["crowd_pattern"] in cpr.CROWD_PATTERN_TAGS
    assert 1 <= len(tags["rise_driver"]) <= 2
    assert 1 <= len(tags["top_signal"]) <= 2
    assert 1 <= len(tags["fall_driver"]) <= 2
    assert tags["crowd_pattern"] == "whale_retail_diverge"
    assert "leveraged_long_build" in tags["rise_driver"]
    assert "voluntary_unwind" in tags["fall_driver"]

    # Must pass code_lint tag validation with 0 tag faults
    ai_stub = {
        "audit_flags": [],
        "synthesis": "起涨 50.0%，随后回落。",
        "hypotheses": ["成交与持仓同步扩张。"],
        "tags": tags,
    }
    lint_faults = cpr.code_lint(rep, ai_stub)
    assert not any(f["category"] == "tags_mismatch" for f in lint_faults)

    # Negative rise delta must never emit active_chase_buy -> spot_or_external_led
    rep_neg = copy.deepcopy(rep)
    rep_neg["overview"]["rise"]["delta"] = -500_000.0
    rep_neg["overview"]["rise"]["dr"] = -2.0
    rep_neg["overview"]["rise"]["doi"] = 0.0
    rep_neg["overview"]["rise"]["liq_ok"] = 0.0
    rep_neg["overview"]["rise"]["book_ok"] = 0.0
    for leg in rep_neg["legs"]:
        leg["doi"] = 0.0
        leg["tags"] = ["external_or_passive_led"]
    tags_neg = cpe.infer_program_tags(rep_neg)["tags"]
    assert "active_chase_buy" not in tags_neg["rise_driver"]
    assert "spot_or_external_led" in tags_neg["rise_driver"]

    # Missing ratio -> data_insufficient
    rep_no_ratio = copy.deepcopy(rep)
    rep_no_ratio["overview"]["rise"]["acc0"] = None
    assert (
        cpe.infer_program_tags(rep_no_ratio)["tags"]["crowd_pattern"]
        == "data_insufficient"
    )


def test_metric2_stratified_agreement_and_seeded_30_disagreements():
    """Stratified exact/overlap/disjoint rates and fixed-seed 30-item sampling."""
    records = []
    for cid in range(1, 41):
        has_spot = cid % 2 == 0
        post_1221 = cid > 20
        prog = {
            "tags": {
                "rise_driver": ["leveraged_long_build", "active_chase_buy"],
                "top_signal": ["long_profit_take"],
                "fall_driver": ["voluntary_unwind"],
                "crowd_pattern": "whale_retail_diverge",
            },
            "low_vol_high": cid % 4 == 0,
        }
        if cid <= 5:
            # Exact match on all fields
            vol_s = "属于缩量新高。" if prog["low_vol_high"] else "不算缩量新高。"
            v4 = {
                "tags": copy.deepcopy(prog["tags"]),
                "volume": vol_s,
            }
        else:
            # Overlap on rise_driver, disjoint on fall_driver
            v4 = {
                "tags": {
                    "rise_driver": ["leveraged_long_build", "spot_or_external_led"],
                    "top_signal": ["long_profit_take"],
                    "fall_driver": ["short_attack"],
                    "crowd_pattern": "retail_contrarian",
                },
                "volume": "不算缩量新高。",
            }
        cmp_res = cpe.compare_cycle_tags(prog, v4)
        records.append(
            {
                "cycle_id": cid,
                "symbol": f"C{cid}-USDT-SWAP",
                "start_at_bj": "12-22 08:00" if post_1221 else "12-19 08:00",
                "has_spot": has_spot,
                "post_1221": post_1221,
                **cmp_res,
            }
        )

    agg1 = cpe.aggregate_tag_agreement(records, seed=42, sample_size=30)
    agg2 = cpe.aggregate_tag_agreement(records, seed=42, sample_size=30)
    assert agg1["total_disagreement_cycles"] == 35
    assert len(agg1["sampled_disagreements"]) == 30
    assert [x["cycle_id"] for x in agg1["sampled_disagreements"]] == [
        x["cycle_id"] for x in agg2["sampled_disagreements"]
    ]
    all_rise = agg1["strata"]["all"]["fields"]["rise_driver"]
    assert all_rise["exact"] == 5
    assert all_rise["overlap"] == 40  # exact + partial overlap
    assert all_rise["disjoint"] == 0
    all_fall = agg1["strata"]["all"]["fields"]["fall_driver"]
    assert all_fall["exact"] == 5
    assert all_fall["disjoint"] == 35
    assert agg1["strata"]["has_spot"]["cycles"] == 20
    assert agg1["strata"]["no_spot_pair"]["cycles"] == 20
    assert agg1["strata"]["before_2026_12_21"]["cycles"] == 20
    assert agg1["strata"]["on_or_after_2026_12_21"]["cycles"] == 20


# ---------------------------------------------------------------------------
# 2b. Eval1 review B1-B5 regression tests (91/147/158/432/449/458/544/558)
# ---------------------------------------------------------------------------


def test_b1_b5_tagger_fixes_for_reviewed_eval1_cycles():
    """Cover every B1-B5 bug from eval1/review.md across exact cycle patterns."""
    base = _build_synthetic_cycle_report(with_spot=True, with_book=True, with_liq=True)

    # B1 (Cycle 544 ZEC): missing perp OI/vol -> empty drivers & data_insufficient
    r544 = copy.deepcopy(base)
    r544["overview"]["rise"]["perp_ok"] = 0.0
    r544["overview"]["rise"]["vol"] = None
    r544["overview"]["rise"]["oi1"] = None
    r544["overview"]["fall"]["perp_ok"] = 0.0
    r544["overview"]["fall"]["vol"] = None
    r544["overview"]["fall"]["oi1"] = None
    r544["top_check"]["ratio"] = None
    r544["top_check"]["is_low_vol_high"] = None
    t544 = cpe.infer_program_tags(r544)
    assert t544["tags"] == {
        "rise_driver": [],
        "top_signal": [],
        "fall_driver": [],
        "crowd_pattern": "data_insufficient",
    }
    assert t544["low_vol_high"] is None

    # B2 (Cycles 91/558 AKE): negative net rise OI + short-covering push legs
    # must NOT emit leveraged_long_build, and SHOULD emit short_squeeze (pre-12-21)
    r558 = copy.deepcopy(base)
    r558["overview"]["rise"]["doi"] = -18.4
    r558["overview"]["rise"]["delta"] = 800_000.0
    r558["overview"]["rise"]["dr"] = 2.0
    r558["overview"]["rise"]["liq_ok"] = 0.0
    r558["legs"][0]["doi"] = -14.3
    r558["legs"][0]["dr"] = 2.5
    r558["legs"][0]["pct"] = 25.0
    r558["legs"][0]["tags"] = ["short_covering"]
    r558["top_check"]["fr_top_max"] = 0.005
    r558["top_check"]["pre_3h"]["fr_max"] = 0.005
    r558["top_check"]["pre_3h"]["fr1"] = 0.005
    r558["top_check"]["is_low_vol_high"] = True
    r558["top_check"]["ratio"] = 0.35
    t558 = cpe.infer_program_tags(r558)["tags"]
    assert "leveraged_long_build" not in t558["rise_driver"]
    assert "short_squeeze" in t558["rise_driver"]
    # B4: neutral 0.005% funding must NOT trigger long_crowding_exhaustion
    assert "long_crowding_exhaustion" not in t558["top_signal"]

    # B3 (Cycles 147 RAVE / 158 AIGENSYN): post_3h OI UP (+5.5%) must NOT emit
    # long_profit_take even if a later fall leg unwinds
    r147 = copy.deepcopy(base)
    r147["top_check"]["post_3h"]["doi"] = 5.5
    r147["top_check"]["post_3h"]["pct"] = -6.0
    r147["top_check"]["post_3h"]["dr"] = -2.0
    r147["top_check"]["post_3h"]["tags"] = ["short_attack"]
    r147["top_check"]["pre_3h"]["tags"] = []
    r147["top_check"]["pre_3h"]["dr"] = 0.2
    r147["top_check"]["fr_top_max"] = 0.01
    r147["top_check"]["pre_3h"]["fr_max"] = 0.01
    r147["top_check"]["pre_3h"]["fr1"] = 0.01
    t147 = cpe.infer_program_tags(r147)["tags"]
    assert "long_profit_take" not in t147["top_signal"]

    # B4 (Cycle 449 PHAROS): high top funding (0.1787%) triggers
    # long_crowding_exhaustion even when is_low_vol_high is False
    r449 = copy.deepcopy(base)
    r449["top_check"]["ratio"] = 0.95
    r449["top_check"]["is_low_vol_high"] = False
    r449["top_check"]["fr_top_max"] = 0.1787
    r449["top_check"]["pre_3h"]["fr_max"] = 0.1787
    r449["top_check"]["pre_3h"]["fr1"] = 0.1671
    t449 = cpe.infer_program_tags(r449)["tags"]
    assert "long_crowding_exhaustion" in t449["top_signal"]

    # B5 (Cycle 432 ALLO): strong Binance spot (>2x perp) emits
    # spot_or_external_led alongside leveraged_long_build (not evicted by cap)
    r432 = copy.deepcopy(base)
    r432["overview"]["rise"]["doi"] = 44.6
    r432["overview"]["rise"]["delta"] = 696_800.0
    r432["overview"]["rise"]["dr"] = 2.5
    r432["overview"]["rise"]["spot_ok"] = 1.0
    r432["overview"]["rise"]["share"] = 20.0
    r432["overview"]["rise"]["sdelta"] = 1_460_000.0
    t432 = cpe.infer_program_tags(r432)["tags"]
    assert "leveraged_long_build" in t432["rise_driver"]
    assert "spot_or_external_led" in t432["rise_driver"]

    # B2+B3+B5 (Cycle 458 MON): negative net rise OI (-10.3%), spot-led top,
    # flat post_3h OI (+0.0%) -> spot_or_external_led, NO leveraged_long_build,
    # NO long_profit_take
    r458 = copy.deepcopy(base)
    r458["overview"]["rise"]["doi"] = -10.3
    r458["overview"]["rise"]["delta"] = 10_000.0
    r458["overview"]["rise"]["dr"] = 0.0
    r458["overview"]["rise"]["spot_ok"] = 1.0
    r458["overview"]["rise"]["share"] = 18.0
    r458["overview"]["rise"]["sdelta"] = 388_800.0
    r458["overview"]["rise"]["liq_ok"] = 0.0
    r458["legs"][0]["doi"] = 6.0  # early leg OI up, net rise OI still -10.3%
    r458["legs"][0]["tags"] = ["spot_led"]
    r458["top_check"]["pre_3h"]["tags"] = ["spot_led"]
    r458["top_check"]["pre_3h"]["dr"] = 0.0
    r458["top_check"]["post_3h"]["doi"] = 0.0
    r458["top_check"]["post_3h"]["pct"] = -4.0
    r458["top_check"]["post_3h"]["dr"] = -0.2
    r458["top_check"]["post_3h"]["tags"] = []
    t458 = cpe.infer_program_tags(r458)["tags"]
    assert "leveraged_long_build" not in t458["rise_driver"]
    assert "spot_or_external_led" in t458["rise_driver"]
    assert "long_profit_take" not in t458["top_signal"]


# ---------------------------------------------------------------------------
# 3. Metric 3: Key-event recall (C1-C4: window, dedup, +/-90m, typing, negation)
# ---------------------------------------------------------------------------


def test_metric3_c1_c2_c3_c4_window_dedup_90m_typing_and_negation():
    """C1 in-window vs raw + C2 boundary dedup + C3 +/-90m + C4 typing & negation."""
    # Start Dec 31 14:00 UTC (= 12-31 22:00 BJ); peak +4h (01-01 02:00 BJ);
    # end +8h (01-01 06:00 BJ); program covers [12-30 22:00, 01-01 07:00] BJ
    start = datetime(2026, 12, 31, 14, 0, tzinfo=UTC)
    end = start + 8 * HOUR
    rep = _build_synthetic_cycle_report(start=start)

    v4_report = {
        "phases": [
            {
                # C1: pre-window boundary (start - 48h -> outside [start-24h, end])
                "id": "P0",
                "start_bj": "12-29 22:00",
                "end_bj": "12-31 21:59",
                "evidence": [],
            },
            {
                # C2: P0.end_bj (21:59) + P1.start_bj (22:00) collapse into ONE
                # boundary; P1.end_bj (01:59) + P2.start_bj (02:00) collapse into ONE
                "id": "P1",
                "start_bj": "12-31 22:00",
                "end_bj": "01-01 01:59",
                "evidence": [
                    # C3: 75m offset from 02:00 BJ -> recalled under +/-90m!
                    {
                        "ref": "P1.oi.max",
                        "value": "max 12.4M@01-01 00:45",
                    },
                    # C4: local-clause typing inside combined 价格与成交 string
                    {
                        "ref": "P1.price_volume",
                        "value": "vol max 12.0M@01-01 02:00, lo 1.00@12-31 22:10",
                    },
                    # C4: acc min inside 持仓与多空比 must be ratio_extreme, not oi
                    {
                        "ref": "P1.oi_ratios",
                        "value": "oi 12M, acc min 0.90@01-01 01:30",
                    },
                ],
            },
            {
                "id": "P2",
                "start_bj": "01-01 02:00",
                "end_bj": "01-01 06:00",
                "evidence": [
                    # C1: post-window miss (> cycle_end + 1h -> out_of_window)
                    {
                        "ref": "P2.liq.max_long",
                        "value": "max l 500k@01-01 12:30",
                    }
                ],
            },
        ]
    }
    res = cpe.evaluate_key_event_recall(
        rep, v4_report, cycle_start_at=start, cycle_end_at=end
    )
    # In-window boundaries: 12-31 22:00, 01-01 02:00, 01-01 06:00 (3, deduped!)
    # In-window non-boundary: oi_extreme (00:45, 75m), volume_peak (02:00),
    # price_extreme (22:10), ratio_extreme (01:30) = 4
    assert res["phase_boundary"] == {
        "total": 3,
        "recalled": 3,
        "missed": 0,
        "recall_rate": 1.0,
        "recall_pct": 100.0,
    }
    assert res["non_boundary"] == {
        "total": 4,
        "recalled": 4,
        "missed": 0,
        "recall_rate": 1.0,
        "recall_pct": 100.0,
    }
    assert res["by_type"]["volume_peak"]["total"] == 1
    assert res["by_type"]["price_extreme"]["total"] == 1
    assert res["by_type"]["ratio_extreme"]["total"] == 1
    assert res["by_type"]["oi_extreme"]["total"] == 1
    assert res["total_events"] == 7
    assert res["recalled_events"] == 7
    assert res["missed_events"] == []
    # Out-of-window counts: 12-29 22:00 (pre) + 01-01 12:30 (post)
    assert res["out_of_window"]["total_events"] == 2
    assert res["out_of_window"]["pre_window_missed"] == 1
    assert res["out_of_window"]["post_window_missed"] == 1
    # Raw total = 9 (7 in-window + 2 out-of-window)
    assert res["raw"]["total_events"] == 9
    assert res["raw"]["recalled_events"] == 7

    agg = cpe.aggregate_key_event_recall([res])
    assert agg["gate_pass"] is True  # 100% in-window >= 95%
    assert agg["raw"]["missed_count"] == 2

    # C4: v4 low_vol_high negation parsing (Cycle 544 ZEC)
    v544_txt = {"volume": "数据缺失，判断不了是缩量新高还是放量冲顶。"}
    assert cpe.extract_v4_low_vol_high(v544_txt) is None
    assert cpe.extract_v4_low_vol_high({"volume": "无法判断是否缩量新高。"}) is None
    assert cpe.extract_v4_low_vol_high({"volume": "比值 0.85，不算缩量新高。"}) is False
    assert cpe.extract_v4_low_vol_high({"volume": "比值 0.35，属缩量新高。"}) is True


def test_eval2_b1_tagger_fixes_for_91_265_394_477_and_558():
    """Eval2 B1: 91/558 profit_take, 265 short_squeeze, 477 passive top, 394 scope."""
    base = _build_synthetic_cycle_report(
        with_spot=False, with_book=False, with_liq=False
    )

    # B1a (Cycle 91 AKE): post_3h OI -5.7% with POSITIVE dr +0.6% (passive_ask_unwind)
    # and L23 short_attack (+1.5% OI) must NOT emit long_profit_take
    r91 = copy.deepcopy(base)
    r91["top_check"]["post_3h"]["doi"] = -5.7
    r91["top_check"]["post_3h"]["pct"] = -10.0
    r91["top_check"]["post_3h"]["dr"] = 0.6
    r91["top_check"]["post_3h"]["tags"] = ["passive_ask_unwind"]
    r91["legs"][-1]["doi"] = 1.5
    r91["legs"][-1]["dr"] = -2.0
    r91["legs"][-1]["tags"] = ["short_attack"]
    t91 = cpe.infer_program_tags(r91)["tags"]
    assert "long_profit_take" not in t91["top_signal"]

    # B1a (Cycle 558 AKE): post_3h passive_ask_unwind (dr +0.5%), BUT immediate <=3h
    # post-top fall leg L18 (0.8h, -22.5%, OI -5.4%, dr -2.5%, voluntary_unwind)
    # STILL legitimately fires long_profit_take + abrupt_dump
    r558 = copy.deepcopy(r91)
    r558["legs"][-1]["hours"] = 0.8
    r558["legs"][-1]["pct"] = -22.5
    r558["legs"][-1]["doi"] = -5.4
    r558["legs"][-1]["dr"] = -2.5
    r558["legs"][-1]["tags"] = ["voluntary_unwind"]
    t558 = cpe.infer_program_tags(r558)["tags"]
    assert "long_profit_take" in t558["top_signal"]
    assert "abrupt_dump" in t558["top_signal"]

    # B1b (Cycle 265 ZEC): net rise OI -0.1%, L1 +1.9% OI, tiny -1.5%/-1.9% dips
    # must NOT emit short_squeeze
    r265 = copy.deepcopy(base)
    r265["overview"]["rise"]["doi"] = -0.1
    r265["overview"]["rise"]["delta"] = 500_000.0
    r265["overview"]["rise"]["dr"] = 1.5
    r265["overview"]["rise"]["liq_ok"] = 0.0
    r265["legs"][0]["doi"] = -1.9
    r265["legs"][0]["dr"] = 1.2
    r265["legs"][0]["pct"] = 8.0
    r265["legs"][0]["tags"] = ["short_covering"]
    t265 = cpe.infer_program_tags(r265)["tags"]
    assert "short_squeeze" not in t265["rise_driver"]

    # B1c (Cycle 477 BANK): rise OI +84%, overall rise dr +0.1% (<0.5%), early leg
    # had active_chase_buy, but pre_3h (-1.1%) & peak leg are external_or_passive_led
    # -> emit spot_or_external_led alongside leveraged_long_build, NOT active_chase_buy
    r477 = copy.deepcopy(base)
    r477["overview"]["rise"]["doi"] = 84.0
    r477["overview"]["rise"]["delta"] = 80_000.0
    r477["overview"]["rise"]["dr"] = 0.1
    r477["overview"]["rise"]["liq_ok"] = 0.0
    early_leg = copy.deepcopy(r477["legs"][0])
    early_leg["id"] = "L1"
    early_leg["name"] = "上涨"
    early_leg["tags"] = ["active_chase_buy"]
    peak_leg = copy.deepcopy(r477["legs"][0])
    peak_leg["id"] = "L2"
    peak_leg["name"] = "冲顶"
    peak_leg["dr"] = -0.8
    peak_leg["tags"] = ["external_or_passive_led"]
    fall_leg = copy.deepcopy(r477["legs"][-1])
    fall_leg["id"] = "L3"
    r477["legs"] = [early_leg, peak_leg, fall_leg]
    r477["top_check"]["pre_3h"]["dr"] = -1.1
    r477["top_check"]["pre_3h"]["tags"] = ["external_or_passive_led"]
    t477 = cpe.infer_program_tags(r477)["tags"]
    assert "leveraged_long_build" in t477["rise_driver"]
    assert "spot_or_external_led" in t477["rise_driver"]
    assert "active_chase_buy" not in t477["rise_driver"]

    # B1d (Cycle 394 ARC): distribution_absorption on non-top or >12h distant legs
    # must NOT leak into top_signal when pre_3h/post_3h have no absorption
    r394 = copy.deepcopy(base)
    r394["top_check"]["pre_3h"]["dr"] = 0.2
    r394["top_check"]["pre_3h"]["tags"] = []
    r394["top_check"]["post_3h"]["dr"] = -18.7
    r394["top_check"]["post_3h"]["doi"] = -2.6
    r394["top_check"]["post_3h"]["pct"] = -6.8
    r394["top_check"]["post_3h"]["tags"] = ["voluntary_unwind"]
    r394["legs"][0]["hours"] = 48.0
    r394["legs"][0]["tags"] = ["distribution_absorption"]
    r394["legs"][-1]["hours"] = 41.0
    r394["legs"][-1]["tags"] = ["distribution_absorption"]
    t394 = cpe.infer_program_tags(r394)["tags"]
    assert "long_profit_take" in t394["top_signal"]
    assert "distribution_absorption" not in t394["top_signal"]


def test_eval2_b2_event_classifier_specific_metrics_before_generic_price():
    """Eval2 B2: oi/持仓, acc/tpos/多空比, fr/费率 beat generic 高点/低点/max/min."""
    # Mis-typed in eval2: ref has oi_coin / acc / funding while value has 低点/最低/max
    assert (
        cpe._classify_evidence_event(
            "P9.oi_coin.min", "低点 51.59M@11-15 15:00", local_prefix="低点 51.59M"
        )
        == "oi_extreme"
    )
    assert (
        cpe._classify_evidence_event(
            "P12.持仓", "最高 5050.19M@11-12 21:00", local_prefix="最高 5050.19M"
        )
        == "oi_extreme"
    )
    assert (
        cpe._classify_evidence_event(
            "P5.acc_min", "最低 0.816@12-11 00:00", local_prefix="最低 0.816"
        )
        == "ratio_extreme"
    )
    assert (
        cpe._classify_evidence_event(
            "P10.多空比", "低点 0.668@11-25 08:00", local_prefix="低点 0.668"
        )
        == "ratio_extreme"
    )
    assert (
        cpe._classify_evidence_event(
            "P14.other",
            "资金费最低 -0.1747%@12-23 10:00",
            local_prefix="资金费最低 -0.1747%",
        )
        == "funding_extreme"
    )
    assert (
        cpe._classify_evidence_event(
            "P1.fr_max", "高点 0.0934%@12-19 13:00", local_prefix="高点 0.0934%"
        )
        == "funding_extreme"
    )
    # Composite price_volume still splits vol max -> volume_peak and lo -> price_extreme
    assert (
        cpe._classify_evidence_event(
            "P1.price_volume",
            "vol max 12.0M@01-01 02:00, lo 1.00@12-31 22:10",
            local_prefix="vol max 12.0M",
        )
        == "volume_peak"
    )
    assert (
        cpe._classify_evidence_event(
            "P1.price_volume",
            "vol max 12.0M@01-01 02:00, lo 1.00@12-31 22:10",
            local_prefix="lo 1.00",
        )
        == "price_extreme"
    )


# ---------------------------------------------------------------------------
# 4. Real-TimescaleDB read-only CLI integration test
# ---------------------------------------------------------------------------


async def test_db_program_eval_readonly_cli_end_to_end(tmp_path):
    """Seed complete cycle + passed v4 report + 5m features, run CLI read-only."""
    dsn = os.getenv("TEST_M2_DATABASE_URL") or os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires disposable TimescaleDB")

    conn = await asyncpg.connect(dsn)
    sym = f"EVL{uuid4().hex[:5].upper()}-USDT-SWAP"
    start = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    end = start + 8 * HOUR
    cycle_id: int | None = None
    try:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute(
            """
            INSERT INTO public.bn_symbols (
                symbol, binance_symbol, display_name, status, exchange_status,
                onboard_at, first_seen_at, last_seen_at, funding_interval_hours,
                funding_cap, funding_floor, ratio_tier, tier_since, updated_at
            ) VALUES (
                $1, $2, 'EVL', 'active', 'TRADING',
                $3, $3, $4, 4, 0.02, -0.02, 'fast', $3, $4
            ) ON CONFLICT (symbol) DO NOTHING
            """,
            sym,
            sym.replace("-USDT-SWAP", "USDT"),
            start - timedelta(days=30),
            end + 2 * HOUR,
        )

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

        v4_report = {
            "one_liner": "test v4 report",
            "volume": "冲顶比值 1.0，不算缩量新高。",
            "phases": [
                {
                    "id": "P1",
                    "start_bj": cpr.fmt_bj(start),
                    "end_bj": cpr.fmt_bj(start + 4 * HOUR),
                    "evidence": [
                        {
                            "ref": "P1.oi.max",
                            "value": f"max 12.4M@{cpr.fmt_bj(start + 4 * HOUR)}",
                        }
                    ],
                },
                {
                    "id": "P2",
                    "start_bj": cpr.fmt_bj(start + 4 * HOUR),
                    "end_bj": cpr.fmt_bj(end),
                    "evidence": [
                        {
                            "ref": "P2.price.low",
                            "value": f"lo 1.05@{cpr.fmt_bj(end)}",
                        }
                    ],
                },
            ],
            "tags": {
                "rise_driver": ["leveraged_long_build", "active_chase_buy"],
                "top_signal": ["long_profit_take"],
                "fall_driver": ["voluntary_unwind"],
                "crowd_pattern": "whale_retail_diverge",
            },
        }
        v4_pack = {
            "summary": {
                "start_to_top": {"top_vs_peak_vol_2h_ratio": 1.0},
            }
        }
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reports (
                cycle_id, version, status, mode, pack, report,
                last_cycle_status, updated_at
            ) VALUES (
                $1, 1, 'passed', 'full', $2::jsonb, $3::jsonb,
                'complete', $4
            )
            """,
            cycle_id,
            json.dumps(v4_pack),
            json.dumps(v4_report),
            end + HOUR,
        )

        f5_params = []
        px = 1.0
        for i in range(-26 * 12, 10 * 12):
            ts = start + i * M5
            if i < 0:
                nxt, vol, delta, oi = 1.0, 100_000.0, 0.0, 10_000_000.0
                acc, tpos = 1.2, 1.2
            elif i < 48:
                nxt = 1.0 + (i + 1) * (0.5 / 48.0)
                vol, delta = 1_000_000.0, 40_000.0
                oi = 10_000_000.0 + (i + 1) * 50_000.0
                acc = 1.2 - (i + 1) * (0.3 / 48.0)
                tpos = 1.2 + (i + 1) * (0.3 / 48.0)
            elif i < 96:
                nxt = max(1.05, 1.5 - (i - 47) * (0.45 / 48.0))
                vol, delta = 700_000.0, -35_000.0
                oi = 12_400_000.0 - (i - 47) * 30_000.0
                acc, tpos = 0.95, 1.35
            else:
                nxt, vol, delta, oi = 1.05, 120_000.0, -2_000.0, 10_960_000.0
                acc, tpos = 0.95, 1.35
            hi, lo = max(px, nxt), min(px, nxt)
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
                    acc,
                    "VALID",
                    tpos,
                    "VALID",
                    acc,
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

        rc = await cpe.main(
            [
                "--cycle-ids",
                str(cycle_id),
                "--out-dir",
                str(tmp_path),
                "--sleep",
                "0",
                "--dsn",
                dsn,
            ]
        )
        assert rc == 0

        assert (tmp_path / f"report_{cycle_id}.md").exists()
        assert (tmp_path / f"ai_input_{cycle_id}.json").exists()
        sum_json = tmp_path / "summary.json"
        sum_md = tmp_path / "summary.md"
        assert sum_json.exists() and sum_md.exists()

        summary = json.loads(sum_json.read_text(encoding="utf-8"))
        assert summary["cycles_targeted"] == 1
        assert summary["cycles_succeeded"] == 1
        assert summary["cycles_with_v4"] == 1
        assert summary["error_count"] == 0
        assert summary["metric1_self_consistency"]["gate_pass"] is True
        assert summary["metric1_self_consistency"]["fault_count"] == 0
        assert summary["metric3_key_event_recall"]["gate_pass"] is True
        assert summary["metric3_key_event_recall"]["recall_pct"] == 100.0

        md_txt = sum_md.read_text(encoding="utf-8")
        assert "指标 1：自洽性检查" in md_txt
        assert "指标 2：标签与缩量新高一致性" in md_txt
        assert "指标 3：关键事件召回" in md_txt
    finally:
        await conn.execute("SET search_path TO bn, public")
        if cycle_id is not None:
            await conn.execute(
                "DELETE FROM bn.library_cycle_reports WHERE cycle_id = $1",
                cycle_id,
            )
            await conn.execute(
                "DELETE FROM bn.library_cycle_reviews WHERE cycle_id = $1",
                cycle_id,
            )
            await conn.execute(
                "DELETE FROM bn.library_cycles WHERE id = $1",
                cycle_id,
            )
        await conn.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = $1",
            sym,
        )
        await conn.execute("DELETE FROM public.bn_symbols WHERE symbol = $1", sym)
        await conn.close()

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
# 3. Metric 3: Key-event recall (+/-60 min, Dec->Jan year rollover, typing)
# ---------------------------------------------------------------------------


def test_metric3_key_event_recall_tolerance_year_wrap_and_typing():
    """Recall checks phase boundaries + @MM-DD HH:MM evidence within +/-60 min."""
    # Start Dec 31 20:00 UTC (= Jan 01 04:00 BJ); test cross-year boundary too
    start = datetime(2026, 12, 31, 14, 0, tzinfo=UTC)  # 12-31 22:00 BJ
    rep = _build_synthetic_cycle_report(start=start)
    # Peak is start + 4h = 2026-12-31 18:00 UTC = 2027-01-01 02:00 BJ
    # End is start + 8h = 2026-12-31 22:00 UTC = 2027-01-01 06:00 BJ
    v4_report = {
        "phases": [
            {
                "id": "P1",
                "start_bj": "12-31 22:00",
                "end_bj": "01-01 01:59",
                "evidence": [
                    {
                        "ref": "P1.oi.max",
                        "value": "max 12.4M@01-01 02:05",
                    },
                    {
                        "ref": "P1.funding.max",
                        "value": "max 0.01%@01-01 01:30",
                    },
                    {
                        "ref": "P1.volume_max",
                        "value": "max 12.0M@01-01 02:00",
                    },
                ],
            },
            {
                "id": "P2",
                "start_bj": "01-01 02:00",
                "end_bj": "01-01 06:00",
                "evidence": [
                    # Deliberately 3 hours after cycle end -> outside +/-60 min -> miss
                    {
                        "ref": "P2.liq.max_long",
                        "value": "max l 500k@01-01 09:30",
                    }
                ],
            },
        ]
    }
    res = cpe.evaluate_key_event_recall(rep, v4_report, cycle_start_at=start)
    # 4 phase boundaries (22:00, 01:59, 02:00, 06:00) + 4 evidence events = 8
    assert res["total_events"] == 8
    assert res["recalled_events"] == 7
    assert len(res["missed_events"]) == 1
    miss = res["missed_events"][0]
    assert miss["event_type"] == "liq_peak"
    assert miss["event_time_bj"] == "01-01 09:30"
    assert miss["nearest_diff_min"] > 60.0
    assert res["by_type"]["phase_boundary"] == {"total": 4, "recalled": 4}
    assert res["by_type"]["oi_extreme"] == {"total": 1, "recalled": 1}
    assert res["by_type"]["funding_extreme"] == {"total": 1, "recalled": 1}
    assert res["by_type"]["volume_peak"] == {"total": 1, "recalled": 1}

    agg = cpe.aggregate_key_event_recall([res])
    assert agg["total_events"] == 8
    assert agg["recalled_events"] == 7
    assert agg["gate_pass"] is False  # 87.5% < 95%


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

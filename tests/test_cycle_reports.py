"""Unit and DB integration tests for deep per-cycle reports (decision 79)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db, get_redis
from backend.api.routes.library_cycles import router as library_cycles_router
from backend.binance.features import LIVE_HOURLY_START
from backend.config.settings import Settings
from backend.features.hourly import HOUR
from backend.library import cycles_backfill
from backend.library.cycle_report_pack import (
    PACK_FACTS,
    build_cycle_report_pack,
    build_cycle_report_pack_from_rows,
    format_pack_for_prompt,
)
from backend.library.cycle_reports import (
    AUDITOR_SYSTEM_PROMPT,
    PHASE_FAMILY_KEYS,
    PROGRAM_AI_TASK_TYPE,
    PROGRAM_HIDDEN_NOTICE,
    PROGRAM_REPORT_PROMPT_VERSION,
    RECENT_PROGRAM_BACKLOG_COUNT_SQL,
    REPORT_AUDITOR_JSON_SCHEMA,
    REPORT_PROMPT_VERSION,
    REPORT_WRITER_JSON_SCHEMA,
    WRITER_SYSTEM_PROMPT,
    _append_program_generation,
    _cycle_bounds_dict,
    apply_report_responses,
    build_api_report_payload,
    build_auditor_prompt,
    build_writer_prompt,
    diagnose_unexported_cycles,
    export_report_tasks,
    lint_report,
    parse_cycle_ids,
    release_report_claims,
    relint_program_reports,
    render_report_markdown,
    submit_report_feedback,
)
from backend.library.cycle_reports import arguments as report_cli_arguments
from backend.library.cycle_review import (
    _apply_bounds_and_recompute,
    _cycle_bounds_changed,
    _invalidate_cycle_report_on_bounds_change,
)
from scripts.restore_v4_report import restore_v4_reports

UTC = timezone.utc
REPO_ROOT = Path(__file__).resolve().parent.parent
OPS_DIR = REPO_ROOT / "ops" / "claude_cycle_review"
HELPER_PATH = OPS_DIR / "claude_cycle_review_helper.py"
BACKFILL_PATH = OPS_DIR / "advisor_backfill.py"
SCRIPT_PATH = OPS_DIR / "claude_cycle_review.sh"
SERVICE_PATH = OPS_DIR / "claude-cycle-review.service"


def _load_helper_module():
    spec = importlib.util.spec_from_file_location("claude_review_helper", HELPER_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["claude_review_helper"] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_raw_row(
    hour: datetime,
    *,
    close: float,
    open_p: float | None = None,
    high: float | None = None,
    low: float | None = None,
    volume_usd: float = 1_000_000.0,
    delta_usd: float = 100_000.0,
    oi_coin: float | None = 10_000_000.0,
    funding_rate: float | None = 0.00005,
    funding_interval_hours: int | None = 4,
    account_ls: float | None = 1.20,
    top_position_ls: float | None = 1.15,
    top_account_ls: float | None = None,
    long_liq_usd: float | None = 5_000.0,
    short_liq_usd: float | None = 10_000.0,
    liq_minutes: int = 60,
    bid_depth_10bps_usd: float | None = 120_000.0,
    ask_depth_10bps_usd: float | None = 130_000.0,
    avg_trade_size_usd: float | None = 250.0,
    basis_bps: float | None = 5.0,
    minutes: int = 60,
) -> dict:
    o = close if open_p is None else open_p
    h = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    return {
        "hour": hour,
        "open": o,
        "high": h,
        "low": lo,
        "close": close,
        "volume_usd": volume_usd,
        "delta_usd": delta_usd,
        "oi_coin": oi_coin,
        "funding_rate": funding_rate,
        "funding_interval_hours": funding_interval_hours,
        "account_ls": account_ls,
        "top_position_ls": top_position_ls,
        "top_account_ls": top_account_ls,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
        "liq_minutes": liq_minutes,
        "bid_depth_10bps_usd": bid_depth_10bps_usd,
        "ask_depth_10bps_usd": ask_depth_10bps_usd,
        "avg_trade_size_usd": avg_trade_size_usd,
        "basis_bps": basis_bps,
        "minutes": minutes,
    }


def _valid_report_for_pack(pack: dict) -> dict:
    """Construct a schema-valid report referencing only numbers in pack."""
    s2t = pack["aggregates"]["start_to_top"]
    t2l = pack["aggregates"]["top_to_latest"]
    cur = pack["aggregates"]["current_state"]
    phases_out = []
    for ph in pack["phases"]:
        px = ph["price"]
        oi = ph["oi_coin"]
        oi_end = oi["end"]
        oi_str = f"{oi_end}{oi['unit']}" if oi_end is not None else "无"
        has_liq = pack.get("mode") != "light" and ph.get("short_liq_k") is not None
        has_book = pack.get("mode") != "light" and any(
            ph.get(k) is not None
            for k in (
                "bid_depth_10bps_k",
                "ask_depth_10bps_k",
                "obi_10bps_avg",
                "bid_depth_10_k",
                "ask_depth_10_k",
                "obi_avg",
                "spread_bps_avg",
            )
        )
        family_signals = {
            "price_path": f"{ph['start_bj']} 价格从 {px['start']} 走到 {px['end']}",
            "volume_trades": f"{ph['start_bj']} 成交额 {ph['volume_m']}M",
            "taker_cvd": f"{ph['start_bj']} 主动净买 {ph['delta_m']}M",
            "oi": f"{ph['start_bj']} 持仓至 {oi_str}",
            "funding": "无明显信号",
            "basis_mark_index": "无明显信号",
            "ratios_3": "无明显信号",
            "liquidations": "无明显信号" if has_liq else "未采集",
            "orderbook": "无明显信号" if has_book else "未采集",
        }
        phases_out.append(
            {
                "id": ph["id"],
                "start_bj": ph["start_bj"],
                "end_bj": ph["end_bj"],
                "title": "阶段推进",
                "narrative": (
                    f"价格从 {px['start']} 走到 {px['end']}，"
                    f"成交 {ph['volume_m']}M，持仓至 {oi_str}。"
                ),
                "who_buys": "主动买盘承接",
                "who_sells": "获利盘逢高兑现",
                "family_signals": family_signals,
                "evidence": [
                    {"ref": f"{ph['id']}.price.end", "value": str(px["end"])},
                    {"ref": f"{ph['id']}.volume_m", "value": f"{ph['volume_m']}M"},
                ],
            }
        )

    dq = set(pack.get("data_quality") or ())
    gap_bits = ["无现货和新闻数据"]
    if "no_liq" in dq or any(x.startswith("no_liq_before:") for x in dq):
        gap_bits.append("部分或全部时段无爆仓数据")
    if "no_book" in dq or any(x.startswith("no_book_before:") for x in dq):
        gap_bits.append("部分或全部时段无盘口深度数据")
    if "no_tacc" in dq:
        gap_bits.append("缺少大户账户多空比（top_account_ls）")
    if "hourly_only" in dq:
        gap_bits.append("仅小时线数据（无 1 分钟特征）")

    vol_parts: list[str] = []
    if s2t.get("pre_rise_vol_2h_m") is not None:
        vol_parts.append(f"起涨前24h内2h成交中位 {s2t['pre_rise_vol_2h_m']}M")
    if s2t.get("peak_vol_2h_m") is not None:
        x_note = (
            f"（为起涨前 {s2t['pre_to_peak_vol_x']}x）"
            if s2t.get("pre_to_peak_vol_x") is not None
            else ""
        )
        vol_parts.append(
            f"主升2h峰值 {s2t['peak_vol_2h_m']}M"
            f"（截止 {s2t['peak_vol_2h_at_bj']}）{x_note}"
        )
    if s2t.get("top_push_vol_2h_m") is not None:
        ratio = s2t.get("top_vs_peak_vol_2h_ratio")
        tag_s = ""
        if ratio is not None and float(ratio) < 0.5:
            tag_s = "，属缩量新高"
        elif ratio is not None and float(ratio) > 1.0:
            tag_s = "，属放量冲顶"
        vol_parts.append(
            f"冲顶2h成交 {s2t['top_push_vol_2h_m']}M（占峰值比 {ratio}{tag_s}）"
        )
    if t2l.get("fall_vol_2h_median_m") is not None:
        vol_parts.append(
            f"下跌期2h成交中位 {t2l['fall_vol_2h_median_m']}M"
            f"（占峰值比 {t2l.get('fall_vs_peak_vol_ratio')}）"
        )
    vol_para = (
        "；".join(vol_parts) + "。"
        if vol_parts
        else f"起涨成交 {s2t['vol_sum_m']}M，回落成交 {t2l['vol_sum_m']}M。"
    )

    return {
        "one_liner": (
            f"价格从 {s2t['price_start']} 涨至 {s2t['price_top']}，"
            f"随后回落至 {t2l['price_end']}，当前价 {cur['price']}。"
        ),
        "volume": vol_para,
        "phases": phases_out,
        "anomalies": [
            {
                "metric": "峰值持仓(币)",
                "summary": (
                    f"起涨至见顶成交 {s2t['vol_sum_m']}M，"
                    f"持仓(币)到达 {s2t['oi_coin_top']}{pack['oi_coin_unit']}。"
                ),
            }
        ],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "hypotheses": ["推测可能存在外部资金集中推动，但仅靠合约数据无法证实。"],
        "watch": [f"盯紧当前价 {cur['price']} 附近成交与持仓(币)变化。"],
        "data_gaps_note": "；".join(gap_bits) + "。",
    }


# ---------------------------------------------------------------------------
# Pure unit tests: deterministic pack builder
# ---------------------------------------------------------------------------


def test_pack_contiguous_phases_oi_coin_math_and_oi_flip_split():
    """Verify 100% hour coverage, oi_coin (not oi_usd), and SKYAI 9a/9b flip split."""
    t0 = LIVE_HOURLY_START + 24 * HOUR
    # Build 26 hours: pre(4h) -> rise(6h) -> dump with OI flip(12h) -> tail(4h)
    rows: list[dict] = []
    # Pre-start h-4..h-1: flat price 1.0, oi_coin 100M
    for h in range(-4, 0):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.0,
                volume_usd=2_000_000.0,
                delta_usd=0.0,
                oi_coin=100_000_000.0,
                long_liq_usd=1_000.0,
                short_liq_usd=1_000.0,
            )
        )
    # Rise h0..h5: price 1.0 -> 2.0 (doubles!), oi_usd rises 100M -> 160M (+60% USD),
    # BUT oi_coin DROPS 100M -> 80M (-20% in coin terms!).
    for idx in range(6):
        px = 1.0 + (idx + 1) * (1.0 / 6.0)
        oic = 100_000_000.0 - (idx + 1) * (20_000_000.0 / 6.0)
        rows.append(
            _make_raw_row(
                t0 + idx * HOUR,
                close=px,
                high=px * 1.01,
                low=px * 0.99,
                volume_usd=10_000_000.0,
                delta_usd=2_000_000.0,
                oi_coin=oic,
                short_liq_usd=50_000.0,
                long_liq_usd=5_000.0,
                account_ls=1.20 - idx * 0.08,
                top_position_ls=1.10 + idx * 0.03,
            )
        )
    # Fall h6..h17 (12h smooth drop 2.0 -> 1.1):
    # First 6h (h6..h11): oi_coin drops 80M -> 56M (-30%, unwind)
    # Next 6h (h12..h17): oi_coin rises 56M -> 78M (+39%, new shorts enter)
    for idx in range(12):
        h = 6 + idx
        px = 2.0 - (idx + 1) * (0.9 / 12.0)
        if idx < 6:
            oic = 80_000_000.0 - (idx + 1) * 4_000_000.0
            delta = -1_500_000.0
        else:
            oic = 56_000_000.0 + (idx - 5) * 3_666_667.0
            delta = -2_500_000.0
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=px,
                volume_usd=8_000_000.0,
                delta_usd=delta,
                oi_coin=oic,
                long_liq_usd=40_000.0,
                short_liq_usd=2_000.0,
            )
        )
    # Tail h18..h21: flat 1.1
    for h in range(18, 22):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.1,
                volume_usd=3_000_000.0,
                delta_usd=100_000.0,
                oi_coin=78_000_000.0,
            )
        )

    cycle = {
        "id": 561,
        "symbol": "SKYAI-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 5 * HOUR,
        "extreme_price": 2.02,
        "end_at": t0 + 17 * HOUR,
    }
    cohort = [
        {
            "id": 1,
            "oi_coin_pre": 50_000_000.0,
            "peak_oi_coin": 75_000_000.0,
            "acc_start": 1.3,
            "min_acc": 0.9,
            "min_tpos": 0.95,
            "vol_7d_mean": 1_000_000.0,
            "peak_vol": 6_000_000.0,
            "max_fr_pct": 0.02,
        },
        {
            "id": 2,
            "oi_coin_pre": 50_000_000.0,
            "peak_oi_coin": 120_000_000.0,
            "acc_start": 1.3,
            "min_acc": 0.7,
            "min_tpos": 0.85,
            "vol_7d_mean": 1_000_000.0,
            "peak_vol": 15_000_000.0,
            "max_fr_pct": 0.05,
        },
    ]

    pack = build_cycle_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[1_500_000.0, 2_000_000.0, 2_500_000.0],
        library_cohort=cohort,
        has_1m=True,
        funding_interval_hours=4,
        now=t0 + 22 * HOUR,
    )

    assert pack["mode"] == "full"
    assert pack["timezone"] == "Asia/Shanghai"
    assert "full_1m" in pack["data_quality"]
    assert "no_tacc" in pack["data_quality"]
    assert pack["facts"] == list(PACK_FACTS)
    # top_account_ls was all NULL -> omitted from phases and hourly rows
    assert all("top_account_ls" not in p for p in pack["phases"])
    assert all("tacc" not in h for h in pack["hourly"])

    # Contiguous 100% coverage of all 26 hours with zero gaps/overlaps
    phases = pack["phases"]
    assert sum(p["hours"] for p in phases) == len(rows)
    assert phases[0]["start_utc"] == rows[0]["hour"].isoformat()
    assert phases[-1]["end_utc"] == rows[-1]["hour"].isoformat()
    for prev_p, next_p in zip(phases, phases[1:], strict=False):
        prev_end = datetime.fromisoformat(prev_p["end_utc"])
        next_start = datetime.fromisoformat(next_p["start_utc"])
        assert next_start - prev_end == HOUR

    # Exact sums match fixture totals
    total_vol = sum(r["volume_usd"] for r in rows) / 1e6
    assert sum(p["volume_m"] for p in phases) == pytest.approx(total_vol, abs=0.05)

    # Start-to-top OI is in COIN terms (-20%), NOT USD terms (+60%)!
    s2t = pack["aggregates"]["start_to_top"]
    assert s2t["oi_coin_chg_pct"] == pytest.approx(-20.0, abs=0.2)

    # Fall segment (h6..h17) MUST split at the Δoi_coin sign flip into >= 2 sub-phases:
    # first negative Δoi_coin (unwind), then positive Δoi_coin (new shorts)
    fall_phases = [
        p
        for p in phases
        if datetime.fromisoformat(p["start_utc"]) >= t0 + 6 * HOUR
        and datetime.fromisoformat(p["end_utc"]) <= t0 + 17 * HOUR
    ]
    assert len(fall_phases) >= 2
    assert any((p["oi_coin"]["chg_pct"] or 0.0) < -10.0 for p in fall_phases)
    assert any((p["oi_coin"]["chg_pct"] or 0.0) > 10.0 for p in fall_phases)

    # Library comparison populated
    lc = pack["library_comparison"]
    assert lc["reviewed_count"] == 2
    assert lc["peak_volume_vs_prior_7d_mean"]["cohort_n"] == 2

    # Prompt formatting renders cleanly in Beijing time
    prompt_txt = format_pack_for_prompt(pack)
    assert "SKYAI" in prompt_txt
    assert "北京时间" in prompt_txt
    assert "0.005%/4h" in prompt_txt


def test_pack_light_mode_pre_live_and_hourly_only_flags():
    """Pre-2026-12-21 / missing liq+book sets mode='light' and omits liq/book fields."""
    t0 = LIVE_HOURLY_START - 72 * HOUR
    rows = [
        _make_raw_row(
            t0 + h * HOUR,
            close=10.0 + (h if h <= 4 else max(0, 8 - h)),
            oi_coin=500_000.0 + h * 10_000.0,
            long_liq_usd=None,
            short_liq_usd=None,
            liq_minutes=0,
            bid_depth_10bps_usd=None,
            ask_depth_10bps_usd=None,
            avg_trade_size_usd=None,
        )
        for h in range(-2, 10)
    ]
    cycle = {
        "id": 99,
        "symbol": "OLD-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 10.0,
        "extreme_at": t0 + 4 * HOUR,
        "extreme_price": 14.0,
        "end_at": t0 + 8 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        has_1m=False,
        funding_interval_hours=8,
        now=t0 + 10 * HOUR,
    )
    assert pack["mode"] == "light"
    assert "hourly_only" in pack["data_quality"]
    assert "no_liq" in pack["data_quality"]
    assert "no_book" in pack["data_quality"]
    assert "no_tacc" in pack["data_quality"]
    for ph in pack["phases"]:
        assert "long_liq_k" not in ph
        assert "bid_depth_10bps_k" not in ph
    for hr in pack["hourly"]:
        assert "lliq_k" not in hr
        assert "bid10_k" not in hr


# ---------------------------------------------------------------------------
# Pure unit tests: code lint & markdown renderer
# ---------------------------------------------------------------------------


def test_lint_report_valid_and_all_failure_modes():
    """lint_report passes valid pack-grounded reports and catches every fault class."""
    t0 = LIVE_HOURLY_START + 24 * HOUR
    rows = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 if h < 0 else (1.5 if h == 2 else 1.2),
            volume_usd=5_000_000.0,
            delta_usd=500_000.0,
            oi_coin=20_000_000.0,
            short_liq_usd=120_000.0,
            long_liq_usd=30_000.0,
        )
        for h in range(-2, 6)
    ]
    cycle = {
        "id": 10,
        "symbol": "ALPHA-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 2 * HOUR,
        "extreme_price": 1.5,
        "end_at": t0 + 4 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle, rows, prior_7d_vols=[1_000_000.0], library_cohort=[], now=t0 + 6 * HOUR
    )

    valid = _valid_report_for_pack(pack)
    assert lint_report(pack, valid) == []

    # Unit conversion tolerance: 120k == 12万
    unit_ok = json.loads(json.dumps(valid))
    unit_ok["phases"][0]["narrative"] += " 空头爆仓约 12万。"
    assert lint_report(pack, unit_ok) == []

    # 1) Hallucinated number not in pack -> number_mismatch
    bad_num = json.loads(json.dumps(valid))
    bad_num["one_liner"] += " 持仓暴增至 987.65M。"
    faults = lint_report(pack, bad_num)
    assert any(f["category"] == "number_mismatch" for f in faults)

    # 2) Skipped / altered phase boundary -> number_mismatch on phases
    bad_phase = json.loads(json.dumps(valid))
    bad_phase["phases"] = bad_phase["phases"][:-1]
    assert any(
        f["location"] == "phases" and f["category"] == "number_mismatch"
        for f in lint_report(pack, bad_phase)
    )

    # 3) Invalid tag outside fixed vocabulary
    bad_tag = json.loads(json.dumps(valid))
    bad_tag["tags"]["rise_driver"] = ["magic_pump"]
    assert any(f["location"] == "tags.rise_driver" for f in lint_report(pack, bad_tag))

    # 4) Missing data_quality disclosure (no_tacc not mentioned)
    bad_gap = json.loads(json.dumps(valid))
    bad_gap["data_gaps_note"] = "无现货数据。"
    assert any(f["location"] == "data_gaps_note" for f in lint_report(pack, bad_gap))

    # 5) Forbidden phrases (funding floor, forward prediction, leverage trap)
    bad_phrase = json.loads(json.dumps(valid))
    bad_phrase["one_liner"] += " 资金费率降到最低档，后面还会被逼空，大户用杠杆做多。"
    phrase_cats = {f["category"] for f in lint_report(pack, bad_phrase)}
    assert "funding_floor_trap" in phrase_cats
    assert "forward_prediction" in phrase_cats
    assert "ratio_leverage_trap" in phrase_cats

    # 6) Light mode rejects fabricated liq/book numbers
    light_pack = json.loads(json.dumps(pack))
    light_pack["mode"] = "light"
    light_pack["data_quality"] = ["no_liq", "no_book", "no_tacc"]
    bad_light = _valid_report_for_pack(light_pack)
    bad_light["phases"][0]["narrative"] += " 空爆 120k。"
    assert any(
        f["category"] == "liq_overclaim" for f in lint_report(light_pack, bad_light)
    )

    # Markdown renderer includes phase table and flagged warning banner
    md_flagged = render_report_markdown(
        pack,
        valid,
        audit_status="flagged",
        audit_faults=[
            {
                "category": "oi_drop_overclaim",
                "location": "P2",
                "detail": "未配对 delta",
            }
        ],
    )
    assert "| 阶段 | 时间 | 价格 | 持仓（币） | 谁在买、谁在卖 |" in md_flagged
    assert "未通过自动复核" in md_flagged
    assert "主动追买" in md_flagged


def test_parse_cycle_ids_and_helper_schema_parity(tmp_path):
    """Verify CLI cycle-id parser, helper JSON schema parity, and model routing."""
    assert parse_cycle_ids("561, 418, 561") == [561, 418]
    assert parse_cycle_ids(None) is None
    with pytest.raises(ValueError):
        parse_cycle_ids("0")

    helper = _load_helper_module()
    assert helper.REPORT_WRITER_JSON_SCHEMA == REPORT_WRITER_JSON_SCHEMA
    assert helper.REPORT_AUDITOR_JSON_SCHEMA == REPORT_AUDITOR_JSON_SCHEMA
    assert helper.DEFAULT_AUDITOR_MODEL == "claude-sonnet-5-5"

    # Fake claude CLI records --model and --json-schema per task_type
    fake_cli = tmp_path / "fake_claude.py"
    fake_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "args = sys.argv[1:]\n"
        "model = args[args.index('--model') + 1]\n"
        "schema = json.loads(args[args.index('--json-schema') + 1])\n"
        "req_fields = schema.get('required', [])\n"
        "out = {'seen_model': model, 'required': req_fields}\n"
        "print(json.dumps({'structured_output': out}))\n",
        encoding="utf-8",
    )
    fake_cli.chmod(0o755)

    async def _run_both():
        ev = asyncio.Event()
        w_res, w_lim = await helper.run_one(
            {
                "task_type": "report_write",
                "cycle_id": 561,
                "system_prompt": "sys",
                "user_prompt": "usr",
            },
            claude_bin=str(fake_cli),
            model="claude-opus-5-5",
            auditor_model="claude-sonnet-5-5",
            timeout=10.0,
            limit_hit=ev,
        )
        a_res, a_lim = await helper.run_one(
            {
                "task_type": "report_audit",
                "cycle_id": 561,
                "system_prompt": "sys",
                "user_prompt": "usr",
            },
            claude_bin=str(fake_cli),
            model="claude-opus-5-5",
            auditor_model="claude-sonnet-5-5",
            timeout=10.0,
            limit_hit=ev,
        )
        assert not w_lim and not a_lim
        return w_res, a_res

    w_res, a_res = asyncio.run(_run_both())
    assert w_res["task_type"] == "report_write"
    assert w_res["response"]["seen_model"] == "claude-opus-5-5"
    assert "one_liner" in w_res["response"]["required"]
    assert a_res["task_type"] == "report_audit"
    assert a_res["response"]["seen_model"] == "claude-sonnet-5-5"
    assert a_res["response"]["required"] == ["verdict", "faults", "summary"]

    # Check host wrapper & systemd service wire report config
    svc_txt = SERVICE_PATH.read_text(encoding="utf-8")
    sh_txt = SCRIPT_PATH.read_text(encoding="utf-8")
    assert "REPORT_BATCH=" in svc_txt
    assert "REPORT_WRITER_MODEL=" in svc_txt
    assert "REPORT_AUDITOR_MODEL=" in svc_txt
    assert "--report-export" in sh_txt
    assert "--pending-only" in sh_txt
    assert "REPORT_WORK_DONE" in sh_txt


def test_per_phase_liq_book_availability_cross_live_and_per_phase_lint():
    """Item 1: cross-12-21 cycle stays mode='full' with per-phase liq/book & lint."""
    # Starts 6h before LIVE_HOURLY_START and runs 10h past it (SKYAI pattern)
    t0 = LIVE_HOURLY_START - 6 * HOUR
    rows: list[dict] = []
    for h in range(-2, 16):
        ts = t0 + h * HOUR
        has_live = ts >= LIVE_HOURLY_START
        px = 1.0 if h < 0 else (1.0 + 0.1 * h if h <= 6 else 1.6 - 0.04 * (h - 6))
        rows.append(
            _make_raw_row(
                ts,
                close=px,
                volume_usd=2_000_000.0,
                delta_usd=200_000.0 if h <= 6 else -150_000.0,
                oi_coin=10_000_000.0 + h * 100_000.0,
                long_liq_usd=10_000.0 if has_live else None,
                short_liq_usd=40_000.0 if has_live else None,
                liq_minutes=60 if has_live else 0,
                bid_depth_10bps_usd=120_000.0 if has_live else None,
                ask_depth_10bps_usd=130_000.0 if has_live else None,
            )
        )
    cycle = {
        "id": 561,
        "symbol": "SKYAI-USDT-SWAP",
        "status": "open",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 6 * HOUR,
        "extreme_price": 1.6,
        "end_at": None,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle, rows, prior_7d_vols=[1_000_000.0], library_cohort=[], now=t0 + 16 * HOUR
    )

    assert pack["mode"] == "full"
    dq = pack["data_quality"]
    assert "no_liq" not in dq
    assert "no_book" not in dq
    assert any(x.startswith("no_liq_before:") for x in dq)
    assert any(x.startswith("no_book_before:") for x in dq)

    early_p = pack["phases"][0]
    late_p = pack["phases"][-1]
    assert early_p["short_liq_k"] is None
    assert early_p["bid_depth_10bps_k"] is None
    assert late_p["short_liq_k"] is not None and late_p["short_liq_k"] > 0
    assert late_p["short_liq_vol_pct"] == pytest.approx(2.0, abs=0.05)
    assert late_p["bid_depth_10bps_k"] == pytest.approx(120.0, abs=0.2)

    valid = _valid_report_for_pack(pack)
    assert lint_report(pack, valid) == []

    # Citing liq/book numbers in early no-liq/no-book phase fails lint
    bad_early_liq = json.loads(json.dumps(valid))
    bad_early_liq["phases"][0]["narrative"] += f" 空爆 {late_p['short_liq_k']}k。"
    assert any(
        f["category"] == "liq_overclaim" and f["location"].startswith(early_p["id"])
        for f in lint_report(pack, bad_early_liq)
    )

    bad_early_book = json.loads(json.dumps(valid))
    bad_early_book["phases"][0]["narrative"] += " 盘口买方深度 120k。"
    assert any(
        f["category"] == "liq_overclaim" and f["location"].startswith(early_p["id"])
        for f in lint_report(pack, bad_early_book)
    )

    # Citing exact liq/book numbers in the late covered phase passes lint
    ok_late = json.loads(json.dumps(valid))
    ok_late["phases"][-1]["narrative"] += (
        f" 空爆 {late_p['short_liq_k']}k，盘口买方深度 120k。"
    )
    assert lint_report(pack, ok_late) == []


def test_meta_talk_lint_and_v2_prompts_and_auditor_schema():
    """Items 2 & 6 & 7 + v4: prompt v4, family_signals schema, meta-talk lint."""
    assert REPORT_PROMPT_VERSION == "cycle-report-v4"
    aud_cats = REPORT_AUDITOR_JSON_SCHEMA["properties"]["faults"]["items"][
        "properties"
    ]["category"]["enum"]
    assert "tags_mismatch" in aud_cats
    assert "volume" in aud_cats
    assert "family_signals" in aud_cats
    assert "volume" in REPORT_WRITER_JSON_SCHEMA["required"]
    phase_item = REPORT_WRITER_JSON_SCHEMA["properties"]["phases"]["items"]
    assert "family_signals" in phase_item["required"]
    assert set(phase_item["properties"]["family_signals"]["required"]) == set(
        PHASE_FAMILY_KEYS
    )
    assert "tags_mismatch" in AUDITOR_SYSTEM_PROMPT
    assert "top_price" in AUDITOR_SYSTEM_PROMPT
    assert "family_signals" in WRITER_SYSTEM_PROMPT
    assert "family_signals" in AUDITOR_SYSTEM_PROMPT
    assert "缩量新高" in WRITER_SYSTEM_PROMPT
    assert "放量冲顶" in WRITER_SYSTEM_PROMPT
    assert "缩量新高" in AUDITOR_SYSTEM_PROMPT
    assert "上次复核" in WRITER_SYSTEM_PROMPT

    t0 = LIVE_HOURLY_START + 24 * HOUR
    rows = [
        _make_raw_row(t0 + h * HOUR, close=1.0 + 0.1 * max(0, h)) for h in range(-2, 6)
    ]
    cycle = {
        "id": 77,
        "symbol": "META-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 3 * HOUR,
        "extreme_price": 1.3,
        "end_at": t0 + 5 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle, rows, prior_7d_vols=[1_000_000.0], library_cohort=[], now=t0 + 6 * HOUR
    )
    valid = _valid_report_for_pack(pack)
    assert lint_report(pack, valid) == []

    for field_loc, needle, sentence in (
        ("data_gaps_note", "上次复核", "上次复核指出缺少盘口数据。"),
        ("one_liner", "上次审核", "根据上次审核修改后的结论。"),
        ("hypotheses", "复核发现", "复核发现外部资金推动。"),
    ):
        bad = json.loads(json.dumps(valid))
        if field_loc == "hypotheses":
            bad["hypotheses"] = [sentence]
        else:
            bad[field_loc] = str(bad[field_loc]) + " " + sentence
        faults = lint_report(pack, bad)
        assert any(
            needle in f["detail"] and f["location"].startswith(field_loc)
            for f in faults
        )


def test_tag_code_lint_light_and_full_all_rules():
    """Item 3: tag code lint (3a no-liq, 3b no-book, 3c delta/fr, 3d >=1% liq)."""
    t0 = LIVE_HOURLY_START + 24 * HOUR
    # Case A: light mode (no liq, no book), negative delta, funding <= 0.005%
    rows_light = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 if h < 0 else (1.5 if h == 2 else 1.1),
            volume_usd=5_000_000.0,
            delta_usd=-200_000.0,
            funding_rate=0.00005 if h == 2 else -0.0002,
            long_liq_usd=None,
            short_liq_usd=None,
            liq_minutes=0,
            bid_depth_10bps_usd=None,
            ask_depth_10bps_usd=None,
        )
        for h in range(-2, 6)
    ]
    cyc = {
        "id": 477,
        "symbol": "BANK-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 2 * HOUR,
        "extreme_price": 1.5,
        "end_at": t0 + 4 * HOUR,
    }
    pack_light = build_cycle_report_pack_from_rows(
        cyc,
        rows_light,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        now=t0 + 6 * HOUR,
    )
    assert pack_light["mode"] == "light"
    rep_light = _valid_report_for_pack(pack_light)
    # Valid non-contradictory tags pass
    rep_light["tags"] = {
        "rise_driver": ["spot_or_external_led"],
        "top_signal": ["abrupt_dump"],
        "fall_driver": ["voluntary_unwind"],
        "crowd_pattern": "broad_consensus_long",
    }
    assert lint_report(pack_light, rep_light) == []

    # 3a + 3b + 3c violations in light mode
    for field, bad_tags in (
        ("rise_driver", ["short_squeeze", "hybrid_buy_squeeze"]),
        ("rise_driver", ["thin_book_spike"]),
        ("rise_driver", ["active_chase_buy"]),
        ("top_signal", ["short_capitulation", "long_crowding_exhaustion"]),
        ("fall_driver", ["long_liq_cascade", "squeeze_bounce_bleed"]),
    ):
        bad = json.loads(json.dumps(rep_light))
        bad["tags"][field] = bad_tags
        faults = lint_report(pack_light, bad)
        tag_faults = [
            f
            for f in faults
            if f["category"] == "tags_mismatch" and f["location"] == f"tags.{field}"
        ]
        assert len(tag_faults) == len(bad_tags)

    # Case B (3d): full mode with tiny liq (<1% vol, 555 VELVET pattern) vs >=1%
    rows_tiny = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 if h < 0 else (1.5 if h == 2 else 1.1),
            volume_usd=5_000_000.0,
            delta_usd=400_000.0 if h <= 2 else -300_000.0,
            funding_rate=0.0008,
            short_liq_usd=10_000.0,  # 0.20% of 5M volume (< 1%)
            long_liq_usd=12_000.0,  # 0.24% of 5M volume (< 1%)
        )
        for h in range(-2, 6)
    ]
    pack_tiny = build_cycle_report_pack_from_rows(
        cyc,
        rows_tiny,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        now=t0 + 6 * HOUR,
    )
    tiny_s2t = pack_tiny["aggregates"]["start_to_top"]
    assert tiny_s2t["short_liq_vol_pct"] == pytest.approx(0.2, abs=0.02)
    rep_tiny = _valid_report_for_pack(pack_tiny)
    rep_tiny["tags"] = {
        "rise_driver": ["short_squeeze"],
        "top_signal": ["short_capitulation"],
        "fall_driver": ["long_liq_cascade"],
        "crowd_pattern": "broad_consensus_long",
    }
    tiny_faults = [
        f for f in lint_report(pack_tiny, rep_tiny) if f["category"] == "tags_mismatch"
    ]
    assert {f["location"] for f in tiny_faults} == {
        "tags.rise_driver",
        "tags.top_signal",
        "tags.fall_driver",
    }

    # With liq >= 1% of volume (e.g. 80k / 5M = 1.6%), all 3 tags are allowed!
    rows_big = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 if h < 0 else (1.5 if h == 2 else 1.1),
            volume_usd=5_000_000.0,
            delta_usd=400_000.0 if h <= 2 else -300_000.0,
            funding_rate=0.0008,
            short_liq_usd=80_000.0,  # 1.6% of 5M volume (>= 1%)
            long_liq_usd=90_000.0,  # 1.8% of 5M volume (>= 1%)
        )
        for h in range(-2, 6)
    ]
    pack_big = build_cycle_report_pack_from_rows(
        cyc,
        rows_big,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        now=t0 + 6 * HOUR,
    )
    rep_big = _valid_report_for_pack(pack_big)
    rep_big["tags"] = {
        "rise_driver": ["short_squeeze"],
        "top_signal": ["short_capitulation"],
        "fall_driver": ["long_liq_cascade"],
        "crowd_pattern": "broad_consensus_long",
    }
    assert lint_report(pack_big, rep_big) == []


def test_pack_end_at_bounds_tie_ranking_plain_labels_and_high_gt_top():
    """Items 4, 5a, 5b & 6: end_at bound, midpoint ties, plain labels, hi > top."""
    t0 = LIVE_HOURLY_START + 24 * HOUR
    # Cycle is h0..h4 with negative funding (-0.02%), plus a wick high 1.8 > top 1.5;
    # post-end tail h5..h10 has funding +0.005% which MUST NOT leak into cycle metrics!
    rows = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 if h < 0 else (1.5 if h == 2 else 1.1),
            high=1.8 if h == 3 else None,
            funding_rate=-0.0002 if h <= 4 else 0.00005,
            account_ls=1.0 if h < 0 else (0.2146 if h == 2 else 0.8),
        )
        for h in range(-2, 11)
    ]
    cyc = {
        "id": 232,
        "symbol": "RE-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 2 * HOUR,
        "extreme_price": 1.5,
        "end_at": t0 + 4 * HOUR,
    }
    # Cohort with 65 exact 0.005% ties, 113 higher, 14 lower (n=192)
    cohort = [
        *[
            {
                "id": i,
                "oi_coin_pre": 10.0,
                "peak_oi_coin": 15.0,
                "acc_start": 1.0,
                "min_acc": 0.72,
                "min_tpos": 1.0,
                "vol_7d_mean": 1.0,
                "peak_vol": 4.0,
                "max_fr_pct": 0.02,
            }
            for i in range(113)
        ],
        *[{"id": 200 + i, "max_fr_pct": 0.005} for i in range(65)],
        *[{"id": 300 + i, "max_fr_pct": -0.01} for i in range(14)],
    ]
    pack = build_cycle_report_pack_from_rows(
        cyc,
        rows,
        prior_7d_vols=[1_000_000.0],
        library_cohort=cohort,
        now=t0 + 12 * HOUR,
    )

    # 5a: Post-end +0.005% did NOT leak into cycle max_funding_pct (-0.02%)
    assert pack["library_comparison"]["max_funding_pct"]["value"] == pytest.approx(
        -0.02, abs=1e-4
    )
    # 6: Hourly high 1.8 > recorded top_price 1.5 is surfaced in window & prompt
    assert pack["window"]["cycle_high_exceeds_top"] is True
    assert pack["window"]["cycle_max_high"] == pytest.approx(1.8)
    prompt_txt = format_pack_for_prompt(pack)
    assert "高于记录的见顶价" in prompt_txt

    # 4: Plain Chinese labels (not "最低账户多空比/起点 0.2146")
    acc_lbl = pack["library_comparison"]["min_account_ls_vs_start"]["plain_label"]
    assert "最低账户多空比只有起点的 21%" in acc_lbl
    assert "最低账户多空比只有起点的 21%" in prompt_txt
    assert "最低账户多空比/起点" not in prompt_txt

    # 5b: Tie-safe midpoint rank: 0.004999999999 and 0.005 get identical rank!
    from backend.library.cycle_report_pack import _rank_metric

    cohort_fr = [r["max_fr_pct"] for r in cohort]
    r_drift = _rank_metric(0.004999999999999, cohort_fr, higher_is_more_extreme=True)
    r_exact = _rank_metric(0.005, cohort_fr, higher_is_more_extreme=True)
    assert r_drift == r_exact
    assert r_exact["more_extreme_count"] == 113
    # midpoint = (14 + 0.5 * 65) / 192 * 100 = 24.21875 -> 24.2
    assert r_exact["percentile"] == pytest.approx(24.2, abs=0.1)


# ---------------------------------------------------------------------------
# Disposable TimescaleDB integration tests
# ---------------------------------------------------------------------------


@pytest.fixture
async def rep_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    try:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reports_v4_archive")
        await conn.execute("DELETE FROM bn.library_cycle_reports")
        await conn.execute("DELETE FROM bn.library_cycle_feedback")
        await conn.execute("DELETE FROM bn.library_cycle_reviews")
        await cycles_backfill._clear_binance_tables(conn)
        yield conn, symbols
    finally:
        await conn.execute("SET search_path TO bn, public")
        await conn.execute("DELETE FROM bn.library_cycle_reports_v4_archive")
        await conn.execute("DELETE FROM bn.library_cycle_reports")
        await conn.execute("DELETE FROM bn.library_cycle_feedback")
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
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


async def _write_1m_hours(
    conn,
    symbol: str,
    start: datetime,
    hours: range,
    *,
    base_price: float = 1.0,
    with_liq_book: bool = True,
) -> None:
    rows = []
    for h in hours:
        mult = 1.0 + (0.12 * h if 0 <= h <= 5 else (0.6 - 0.05 * max(0, h - 5)))
        px = max(0.5, base_price * mult)
        oic = 10_000_000.0 + (500_000.0 * h if 0 <= h <= 5 else 2_000_000.0)
        ts = start + h * HOUR
        rows.append(
            (
                ts,
                symbol,
                px,
                px * 1.01,
                px * 0.99,
                px,
                2_000_000.0,
                1_200_000.0,
                800_000.0,
                400_000.0,
                oic * px,
                0.00005,
                4,
                1.1,
                1.2,
                None,
                10_000.0 if with_liq_book else None,
                25_000.0 if with_liq_book else None,
                "OBSERVED" if with_liq_book else "NOT_COLLECTED",
                120_000.0 if with_liq_book else None,
                130_000.0 if with_liq_book else None,
                300.0,
                6.0,
            )
        )
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol, price_open, price_high, price_low, price_close,
            volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
            oi_usd, funding_rate, funding_interval_hours,
            account_ls_ratio, top_position_ls_ratio, top_account_ls_ratio,
            long_liq_usd, short_liq_usd, liq_status,
            bid_depth_10bps_usd, ask_depth_10bps_usd,
            avg_trade_size_usd, basis_mark_index_bps,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13,
            $14, $15, $16,
            $17, $18, $19,
            $20, $21,
            $22, $23,
            1.0, 1.0, 0, 0, TRUE
        ) ON CONFLICT (time, symbol) DO NOTHING
        """,
        rows,
    )


async def _write_hourly_rows(
    conn, symbol: str, start: datetime, hours: range, *, base_price: float = 1.0
) -> None:
    rows = []
    for h in hours:
        px = max(0.5, base_price * (1.0 + (0.12 * h if 0 <= h <= 5 else 0.1)))
        rows.append(
            (
                symbol,
                start + h * HOUR,
                px,
                px * 1.01,
                px * 0.99,
                px,
                1_500_000.0,
                100_000.0,
                10_000_000.0 * px,
                0.00005,
                1.1,
                1.2,
            )
        )
    await conn.executemany(
        """
        INSERT INTO bn.feature_hourly (
            symbol, hour, open, high, low, close,
            volume_usd, delta_usd, oi_usd, funding_avg,
            account_ls_last, top_position_ls_last,
            long_liq_usd, short_liq_usd,
            minutes, final_minutes, trade_minutes,
            oi_minutes, funding_minutes, basis_minutes, obi_minutes
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12,
            0, 0,
            60, 60, 60,
            60, 60, 60, 0
        ) ON CONFLICT (symbol, hour) DO NOTHING
        """,
        rows,
    )


async def _insert_reviewed_cycle(
    conn,
    symbol: str,
    *,
    start_at: datetime,
    extreme_at: datetime | None = None,
    end_at: datetime | None = None,
    extreme_price: float = 1.6,
    low_price: float = 1.05,
    reviewed: bool = True,
) -> dict:
    ext = extreme_at or (start_at + 5 * HOUR)
    end = end_at or (start_at + 12 * HOUR)
    row = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down,
            copied_through, snapshot_through,
            sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 1.0, $3,
            $4, $5, $6, $7,
            $6, 'round_trip', $8,
            $9, $10, 5.0, 7.0,
            $11, $11,
            ARRAY['detector']
        ) RETURNING *
        """,
        symbol,
        start_at,
        start_at + 2 * HOUR,
        ext,
        extreme_price,
        end,
        low_price,
        end + 48 * HOUR,
        extreme_price - 1.0,
        100.0 * (1.0 - low_price / extreme_price),
        end + 200 * HOUR,
    )
    if reviewed:
        await conn.execute(
            "INSERT INTO bn.library_cycle_reviews "
            "(cycle_id, symbol, trigger_at, verdict, error, reason, model, "
            "prompt_version, raw, applied) VALUES "
            "($1, $2, $3, 'keep', 'none', 'ok', 'claude-opus-5-5', 'v7', "
            "'{}'::jsonb, TRUE)",
            row["id"],
            symbol,
            row["trigger_at"],
        )
    return dict(row)


async def test_db_pack_1m_and_hourly_fallback_plus_happy_and_flagged_loops(rep_db):
    """DB test: 1m pack, fallback, write->audit->passed, rewrite->flagged, API."""
    conn, symbols = rep_db
    s_full = f"RPFULL-{uuid4().hex[:6]}-USDT-SWAP"
    s_flag = f"RPFLAG-{uuid4().hex[:6]}-USDT-SWAP"
    s_old = f"RPOLD-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_full, s_flag, s_old])

    t_live = LIVE_HOURLY_START + 24 * HOUR
    t_old = LIVE_HOURLY_START - 96 * HOUR
    now = t_live + 240 * HOUR

    await _write_1m_hours(conn, s_full, t_live, range(-6, 16))
    await _write_hourly_rows(conn, s_full, t_live, range(-48, 16))
    await _write_1m_hours(conn, s_flag, t_live, range(-6, 16))
    await _write_hourly_rows(conn, s_flag, t_live, range(-48, 16))
    # Old cycle has ONLY feature_hourly (no 1m rows) -> tests hourly_only + light mode
    await _write_hourly_rows(conn, s_old, t_old, range(-12, 16))

    c_full = await _insert_reviewed_cycle(conn, s_full, start_at=t_live)
    c_flag = await _insert_reviewed_cycle(conn, s_flag, start_at=t_live)
    c_old = await _insert_reviewed_cycle(conn, s_old, start_at=t_old)

    # Legacy analysis row proves deep reports NEVER touch library_cycle_analyses
    await conn.execute(
        "INSERT INTO bn.library_cycle_analyses (cycle_id, status, text) "
        "VALUES ($1, 'completed', '旧版分析保留')",
        c_full["id"],
    )

    # 1) Direct pack build on 1m vs hourly fallback
    pack_full = await build_cycle_report_pack(conn, c_full, now=now)
    assert pack_full["mode"] == "full"
    assert "full_1m" in pack_full["data_quality"]
    assert pack_full["library_comparison"]["reviewed_count"] == 3

    pack_old = await build_cycle_report_pack(conn, c_old, now=now)
    assert pack_old["mode"] == "light"
    assert "hourly_only" in pack_old["data_quality"]

    # 2) backlog_enabled=False blocks auto backlog, allows targeted cycle_ids
    assert await export_report_tasks(conn, 5, backlog_enabled=False, now=now) == []
    targeted = await export_report_tasks(
        conn, 2, cycle_ids=[c_full["id"], c_flag["id"]], backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in targeted] == [c_flag["id"], c_full["id"]]
    assert all(t["task_type"] == "report_write" for t in targeted)

    # 3) Happy path for c_full: write (lint pass -> written) -> audit (pass -> passed)
    full_row_pack = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_full["id"],
        )
    )
    valid_full = _valid_report_for_pack(full_row_pack)
    res_w = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_full["id"],
                "task_type": "report_write",
                "response": valid_full,
            }
        ],
        now=now,
    )
    assert res_w["written"] == 1
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_full["id"],
        )
        == "written"
    )

    audit_tasks = await export_report_tasks(
        conn, 2, cycle_ids=[c_full["id"]], stage="auto", only_incomplete=True, now=now
    )
    assert len(audit_tasks) == 1
    assert audit_tasks[0]["task_type"] == "report_audit"

    res_a = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_full["id"],
                "task_type": "report_audit",
                "response": {
                    "verdict": "pass",
                    "faults": [],
                    "summary": "全部核实通过",
                },
            }
        ],
        now=now,
    )
    assert res_a["passed"] == 1
    # --pending-only skips already-passed c_full
    assert (
        await export_report_tasks(
            conn,
            2,
            cycle_ids=[c_full["id"]],
            only_incomplete=True,
            backlog_enabled=False,
            now=now,
        )
        == []
    )
    # library_cycle_analyses untouched!
    assert (
        await conn.fetchval(
            "SELECT text FROM bn.library_cycle_analyses WHERE cycle_id = $1",
            c_full["id"],
        )
        == "旧版分析保留"
    )

    # 4) Rewrite loop -> flagged on c_flag:
    #    Attempt 1 fails code lint -> requeues pending with rewrite_count=1
    flag_row_pack = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_flag["id"],
        )
    )
    bad_flag = _valid_report_for_pack(flag_row_pack)
    bad_flag["one_liner"] += " 资金费率到了最低档，持仓达到 9999.9M。"
    r1 = await apply_report_responses(
        conn,
        [{"cycle_id": c_flag["id"], "task_type": "report_write", "response": bad_flag}],
        now=now,
    )
    assert r1["requeued_rewrite"] == 1
    row_after_r1 = await conn.fetchrow(
        "SELECT status, rewrite_count FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        c_flag["id"],
    )
    assert row_after_r1["status"] == "pending"
    assert row_after_r1["rewrite_count"] == 1

    # Re-export includes prior_faults even with backlog_enabled=False
    rw_tasks = await export_report_tasks(conn, 2, backlog_enabled=False, now=now)
    assert [t["cycle_id"] for t in rw_tasks] == [c_flag["id"]]
    assert "上次复核发现的问题" in rw_tasks[0]["user_prompt"]

    # Rewrite passes lint -> written -> auditor fails -> flagged (max 1 rewrite!)
    ok_flag = _valid_report_for_pack(flag_row_pack)
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c_flag["id"],
                    "task_type": "report_write",
                    "response": ok_flag,
                }
            ],
            now=now,
        )
    )["written"] == 1

    aud_flag = await export_report_tasks(conn, 2, backlog_enabled=False, now=now)
    assert len(aud_flag) == 1 and aud_flag[0]["task_type"] == "report_audit"

    r_flagged = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_flag["id"],
                "task_type": "report_audit",
                "response": {
                    "verdict": "fail",
                    "faults": [
                        {
                            "category": "oi_drop_overclaim",
                            "location": "P2",
                            "detail": "持仓下降未结合 delta 判断方向",
                        }
                    ],
                    "summary": "存在过度推论",
                },
            }
        ],
        now=now,
    )
    assert r_flagged["flagged"] == 1
    flag_row = await conn.fetchrow(
        "SELECT status, markdown FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_flag["id"],
    )
    assert flag_row["status"] == "flagged"
    assert "未通过自动复核" in flag_row["markdown"]

    # 5) FastAPI GET /library/cycles/{id} & POST /library/cycles/{id}/report-feedback
    app_bn = FastAPI()
    app_bn.state.settings = SimpleNamespace(venue="binance")
    app_bn.include_router(library_cycles_router)
    app_bn.dependency_overrides[get_db] = lambda: conn
    app_bn.dependency_overrides[get_redis] = lambda: None

    app_okx = FastAPI()
    app_okx.state.settings = SimpleNamespace(venue="okx")
    app_okx.include_router(library_cycles_router)
    app_okx.dependency_overrides[get_db] = lambda: conn
    app_okx.dependency_overrides[get_redis] = lambda: None

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_okx), base_url="http://test"
    ) as okx_cli:
        okx_res = await okx_cli.post(
            f"/library/cycles/{c_full['id']}/report-feedback", json={}
        )
        assert okx_res.status_code == 404

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_bn), base_url="http://test"
    ) as cli:
        g_full = await cli.get(f"/library/cycles/{c_full['id']}")
        assert g_full.status_code == 200
        d_full = g_full.json()
        assert d_full["deep_report"]["status"] == "passed"
        assert d_full["deep_report"]["feedback_pending"] is False
        assert len(d_full["deep_report"]["phases"]) == len(full_row_pack["phases"])
        assert d_full["analysis_text"] == "旧版分析保留"

        g_flag = await cli.get(f"/library/cycles/{c_flag['id']}")
        assert g_flag.status_code == 200
        assert g_flag.json()["deep_report"]["status"] == "flagged"
        assert len(g_flag.json()["deep_report"]["audit_faults"]) == 1

        # Cycle without a report returns deep_report=None
        g_old = await cli.get(f"/library/cycles/{c_old['id']}")
        assert g_old.status_code == 200
        assert g_old.json()["deep_report"] is None
        assert (
            await cli.post(f"/library/cycles/{c_old['id']}/report-feedback", json={})
        ).status_code == 404

        # Note > 300 chars -> 422
        assert (
            await cli.post(
                f"/library/cycles/{c_full['id']}/report-feedback",
                json={"note": "错" * 301},
            )
        ).status_code == 422

        # Submit valid feedback on c_full -> requeues pending, keeps report visible
        fb_res = await cli.post(
            f"/library/cycles/{c_full['id']}/report-feedback",
            json={"note": "第二段卖方判断太笼统，请补充主动净卖数据"},
        )
        assert fb_res.status_code == 200
        assert fb_res.json()["status"] == "pending"

        g_after_fb = await cli.get(f"/library/cycles/{c_full['id']}")
        assert g_after_fb.json()["deep_report"] is not None
        assert g_after_fb.json()["deep_report"]["feedback_pending"] is True

    # Feedback rewrite exports automatically even with backlog_enabled=False
    fb_now = max(now, datetime.now(timezone.utc) + timedelta(seconds=1))
    fb_tasks = await export_report_tasks(conn, 2, backlog_enabled=False, now=fb_now)
    assert [t["cycle_id"] for t in fb_tasks] == [c_full["id"]]
    assert "用户反馈（权威纠偏" in fb_tasks[0]["user_prompt"]
    assert "第二段卖方判断太笼统" in fb_tasks[0]["user_prompt"]

    # Complete write + audit pass -> resolves user_feedback
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c_full["id"],
                    "task_type": "report_write",
                    "response": valid_full,
                }
            ],
            now=fb_now + timedelta(minutes=1),
        )
    )["written"] == 1
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c_full["id"],
                    "task_type": "report_audit",
                    "response": {"verdict": "pass", "faults": [], "summary": "已落实"},
                }
            ],
            now=fb_now + timedelta(minutes=2),
        )
    )["passed"] == 1
    fb_stored = json.loads(
        await conn.fetchval(
            "SELECT user_feedback::text FROM bn.library_cycle_reports "
            "WHERE cycle_id = $1",
            c_full["id"],
        )
    )
    assert fb_stored["resolved_at"] is not None


async def test_db_complete_only_open_excluded_stale_open_reset_and_cap(rep_db):
    """Complete-only eligibility, stale open-era row reset, API 404, and daily cap."""
    conn, symbols = rep_db
    s_live = f"RPLIVE-{uuid4().hex[:6]}-USDT-SWAP"
    s_pre = f"RPPRE-{uuid4().hex[:6]}-USDT-SWAP"
    s_open = f"RPOPEN-{uuid4().hex[:6]}-USDT-SWAP"
    s_was_open = f"RPWOPN-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_live, s_pre, s_open, s_was_open])

    t_live = LIVE_HOURLY_START + 48 * HOUR
    t_pre = LIVE_HOURLY_START - 48 * HOUR
    now = t_live + 20 * HOUR

    for sym, t0 in (
        (s_live, t_live),
        (s_pre, t_pre),
        (s_open, t_live),
        (s_was_open, t_live),
    ):
        await _write_hourly_rows(conn, sym, t0, range(-6, 16))

    c_live = await _insert_reviewed_cycle(conn, s_live, start_at=t_live)
    c_pre = await _insert_reviewed_cycle(conn, s_pre, start_at=t_pre)
    c_was_open = await _insert_reviewed_cycle(conn, s_was_open, start_at=t_live)

    # Open cycle (rebound-gate passing) MUST NOT be eligible for reports
    c_open_id = await conn.fetchval(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, evaluated_at,
            move_pct, prior_high_close, breakout_at, sources
        ) VALUES (
            $1, 'up', 'fast', 'open',
            $2, 1.0, $3,
            $4, 1.6, $4,
            0.6, NULL, NULL, ARRAY['detector']
        ) RETURNING id
        """,
        s_open,
        t_live,
        t_live + 2 * HOUR,
        t_live + 5 * HOUR,
    )

    # Seed an existing report row on the open cycle (status='written') to confirm
    # neither audit export nor report-feedback accepts open cycles
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report,
            last_cycle_status, updated_at
        ) VALUES (
            $1, 1, 'written', 'light', '{"phases":[]}'::jsonb,
            '{"one_liner":"old"}'::jsonb, 'open', $2
        )
        """,
        c_open_id,
        now - HOUR,
    )

    # Seed a stale open-era passed row on c_was_open (now complete + reviewed):
    # row is kept in place (not deleted) and must count as missing for fresh write.
    stale_open_pack = {"stale_open_marker": True, "phases": [{"id": "P1"}]}
    stale_audit = {
        "stage": "code_lint",
        "verdict": "fail",
        "faults": [{"category": "other", "location": "P1", "detail": "旧开仓故障"}],
    }
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, audit,
            rewrite_count, attempts, last_cycle_status, next_at, updated_at
        ) VALUES (
            $1, 1, 'passed', 'light', $2::jsonb, $3::jsonb,
            1, 2, 'open', $4, $5
        )
        """,
        c_was_open["id"],
        json.dumps(stale_open_pack),
        json.dumps(stale_audit),
        now + 48 * HOUR,
        now - 2 * HOUR,
    )

    # 1) Open cycle refused by audit export, automatic backlog, AND targeted --cycle-ids
    assert await export_report_tasks(conn, 10, stage="audit", now=now) == []
    assert (
        await export_report_tasks(
            conn, 5, cycle_ids=[c_open_id], backlog_enabled=True, now=now
        )
        == []
    )

    # API POST /report-feedback returns 404 for non-complete cycle even with report row
    app_bn = FastAPI()
    app_bn.state.settings = SimpleNamespace(venue="binance")
    app_bn.include_router(library_cycles_router)
    app_bn.dependency_overrides[get_db] = lambda: conn
    app_bn.dependency_overrides[get_redis] = lambda: None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_bn), base_url="http://test"
    ) as cli:
        fb_open = await cli.post(
            f"/library/cycles/{c_open_id}/report-feedback",
            json={"note": "不应允许给进行中周期反馈"},
        )
        assert fb_open.status_code == 404

    # 2) Automatic backlog exports complete reviewed cycles (post-live before pre-live)
    #    including c_was_open (stale open row counts as missing), not c_open_id
    exported = await export_report_tasks(conn, 10, backlog_enabled=True, now=now)
    exported_ids = [t["cycle_id"] for t in exported]
    assert c_open_id not in exported_ids
    assert c_live["id"] in exported_ids
    assert c_was_open["id"] in exported_ids
    assert c_pre["id"] in exported_ids
    assert exported_ids.index(c_live["id"]) < exported_ids.index(c_pre["id"])

    # Verify c_was_open got a FRESH pack (not stale_open_pack), rewrite_count=0,
    # attempts=0, last_cycle_status='complete', version=2, and no stale faults!
    was_open_task = next(t for t in exported if t["cycle_id"] == c_was_open["id"])
    assert was_open_task["rewrite_count"] == 0
    assert "旧开仓故障" not in was_open_task["user_prompt"]
    refreshed_row = await conn.fetchrow(
        "SELECT version, rewrite_count, attempts, last_cycle_status, pack::text "
        "FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_was_open["id"],
    )
    assert refreshed_row["version"] == 2
    assert refreshed_row["rewrite_count"] == 0
    assert refreshed_row["attempts"] == 0
    assert refreshed_row["last_cycle_status"] == "complete"
    assert "stale_open_marker" not in refreshed_row["pack"]

    # 3) Daily backlog cap setting: default 0 = unlimited; cap > 0 still limits
    assert Settings().report_backlog_daily_cap == 0
    # Mark c_live passed (counts toward recent_24h) and reset c_pre to missing
    await conn.execute(
        "UPDATE bn.library_cycle_reports "
        "SET status = 'passed', claimed_until = NULL, created_at = $2 "
        "WHERE cycle_id = ANY($1::bigint[])",
        [c_live["id"], c_was_open["id"]],
        now + 2 * HOUR,
    )
    await conn.execute(
        "DELETE FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_pre["id"],
    )
    # cap=1 blocks automatic backlog when recent_24h >= 1
    assert (
        await export_report_tasks(
            conn, 5, backlog_enabled=True, daily_cap=1, now=now + 4 * HOUR
        )
        == []
    )
    # Targeted cycle_ids STILL bypasses daily_cap=1
    bypass = await export_report_tasks(
        conn,
        5,
        cycle_ids=[c_pre["id"]],
        backlog_enabled=True,
        daily_cap=1,
        now=now + 4 * HOUR,
    )
    assert [t["cycle_id"] for t in bypass] == [c_pre["id"]]

    # Reset c_pre to missing and verify cap=0 is unlimited
    await conn.execute(
        "DELETE FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_pre["id"],
    )
    unlimited = await export_report_tasks(
        conn, 5, backlog_enabled=True, daily_cap=0, now=now + 4 * HOUR
    )
    assert [t["cycle_id"] for t in unlimited] == [c_pre["id"]]


async def test_db_rewrite_reuses_stored_pack_and_feedback_rebuilds(rep_db):
    """Item 2 & 3 DB: rewrite reuses stored pack; tag lint triggers 1 rewrite."""
    conn, symbols = rep_db
    sym = f"RPRW-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)
    t0 = LIVE_HOURLY_START + 24 * HOUR
    now = t0 + 10 * HOUR

    await _write_1m_hours(conn, sym, t0, range(-4, 10), with_liq_book=False)
    await _write_hourly_rows(conn, sym, t0, range(-24, 10))
    cyc = await _insert_reviewed_cycle(conn, sym, start_at=t0)
    cyc_id = cyc["id"]

    # Initial export builds pack through h9
    t1 = await export_report_tasks(
        conn, 2, cycle_ids=[cyc_id], backlog_enabled=False, now=now
    )
    assert len(t1) == 1
    orig_pack = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            cyc_id,
        )
    )
    assert orig_pack["mode"] == "light"

    # Writer emits forbidden liq tag in light mode -> code lint triggers 1 rewrite
    bad_rep = _valid_report_for_pack(orig_pack)
    bad_rep["tags"]["rise_driver"] = ["short_squeeze"]
    res_bad = await apply_report_responses(
        conn,
        [{"cycle_id": cyc_id, "task_type": "report_write", "response": bad_rep}],
        now=now,
    )
    assert res_bad["requeued_rewrite"] == 1

    # Add 4 brand-new live hours to DB AFTER initial export!
    await _write_1m_hours(conn, sym, t0, range(10, 14), with_liq_book=True)
    # Rewrite export MUST reuse orig_pack verbatim (NOT rebuild with new hours!)
    t_rw = await export_report_tasks(conn, 2, backlog_enabled=False, now=now + 4 * HOUR)
    assert [t["cycle_id"] for t in t_rw] == [cyc_id]
    pack_during_rw = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            cyc_id,
        )
    )
    assert pack_during_rw == orig_pack

    # Complete rewrite & pass audit, then submit user feedback -> fresh run rebuilds!
    ok_rep = _valid_report_for_pack(orig_pack)
    ok_rep["tags"] = {
        "rise_driver": ["leveraged_long_build"],
        "top_signal": ["abrupt_dump"],
        "fall_driver": ["voluntary_unwind"],
        "crowd_pattern": "broad_consensus_long",
    }
    assert (
        await apply_report_responses(
            conn,
            [{"cycle_id": cyc_id, "task_type": "report_write", "response": ok_rep}],
            now=now + 4 * HOUR,
        )
    )["written"] == 1
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": cyc_id,
                    "task_type": "report_audit",
                    "response": {"verdict": "pass", "faults": [], "summary": "ok"},
                }
            ],
            now=now + 4 * HOUR,
        )
    )["passed"] == 1

    fb_msg = "补充最新 4 小时走势"
    await submit_report_feedback(conn, cyc_id, fb_msg, now=now + 5 * HOUR)
    t_fb = await export_report_tasks(conn, 2, backlog_enabled=False, now=now + 5 * HOUR)
    assert [t["cycle_id"] for t in t_fb] == [cyc_id]
    rebuilt_pack = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            cyc_id,
        )
    )
    assert rebuilt_pack["window"]["hours"] > orig_pack["window"]["hours"]
    assert rebuilt_pack["mode"] == "full"


async def test_db_limit_tempfail_never_burns_attempts_in_reports_and_reviews(rep_db):
    """Limit/tempfail responses leave rows pending with attempts unchanged."""
    from backend.library import cycle_review

    conn, symbols = rep_db
    sym = f"RPLIM-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)
    t0 = LIVE_HOURLY_START + 24 * HOUR
    now = t0 + 240 * HOUR

    await _write_1m_hours(conn, sym, t0, range(-4, 16))
    await _write_hourly_rows(conn, sym, t0, range(-24, 16))
    cyc = await _insert_reviewed_cycle(conn, sym, start_at=t0)
    cyc_id = cyc["id"]

    # 1) cycle_reports: seed attempts=2 (one away from MAX_REPORT_ATTEMPTS=3)
    exported = await export_report_tasks(
        conn, 2, cycle_ids=[cyc_id], backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in exported] == [cyc_id]
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET attempts = 2 WHERE cycle_id = $1",
        cyc_id,
    )

    exact_msg = "claude_error(rc=1): You've hit your 5-hour limit · resets 12pm (UTC)"
    res_lim = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": cyc_id,
                "task_type": "report_write",
                "error": exact_msg,
            }
        ],
        now=now,
    )
    assert res_lim["tempfail"] == 1
    assert res_lim["failed"] == 0
    row1 = await conn.fetchrow(
        "SELECT status, attempts, claimed_until FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        cyc_id,
    )
    assert row1["status"] == "pending"
    assert row1["attempts"] == 2
    assert row1["claimed_until"] is None

    # Explicit tempfail/rate_limited flag on audit stage restores 'written' untouched
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET status = 'written', "
        "claimed_until = $2, attempts = 2 WHERE cycle_id = $1",
        cyc_id,
        now + timedelta(minutes=15),
    )
    res_aud_lim = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": cyc_id,
                "task_type": "report_audit",
                "rate_limited": True,
                "error": "rate_limited",
            }
        ],
        now=now,
    )
    assert res_aud_lim["tempfail"] == 1
    assert res_aud_lim["failed"] == 0
    row2 = await conn.fetchrow(
        "SELECT status, attempts, claimed_until FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        cyc_id,
    )
    assert row2["status"] == "written"
    assert row2["attempts"] == 2
    assert row2["claimed_until"] is None

    # 2) cycle_review: tempfail/limit leaves claim attempts unchanged & writes 0 errors
    c_rev = await _insert_reviewed_cycle(
        conn, sym, start_at=t0 + 48 * HOUR, reviewed=False
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_review_claims "
        "(cycle_id, claimed_until, attempts, stage, state) "
        "VALUES ($1, $2, 1, 'initial', '{}'::jsonb)",
        c_rev["id"],
        now + timedelta(minutes=15),
    )
    rev_res = await cycle_review.apply_exported_responses(
        conn,
        [{"cycle_id": c_rev["id"], "error": exact_msg}],
        now=now,
    )
    assert rev_res["tempfail"] == 1
    assert rev_res["applied"] == 0
    assert rev_res["verdicts"] == {}
    cl = await conn.fetchrow(
        "SELECT attempts, claimed_until FROM bn.library_cycle_review_claims "
        "WHERE cycle_id = $1",
        c_rev["id"],
    )
    assert cl["attempts"] == 1
    assert cl["claimed_until"] is None
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reviews WHERE cycle_id = $1",
            c_rev["id"],
        )
        == 0
    )


def test_advisor_backfill_pure_pass_wait_fresh_outputs_and_safety(
    tmp_path, monkeypatch
):
    """Pure function tests for ops/claude_cycle_review/advisor_backfill.py."""
    for env_key in (
        "AGENT",
        "ADVISOR_AGENT",
        "PANE",
        "SHARD",
        "NSHARD",
        "ADVISOR_MODEL",
    ):
        monkeypatch.delenv(env_key, raising=False)
    spec = importlib.util.spec_from_file_location("advisor_backfill_mod", BACKFILL_PATH)
    assert spec is not None and spec.loader is not None
    bf = importlib.util.module_from_spec(spec)
    sys.modules["advisor_backfill_mod"] = bf
    spec.loader.exec_module(bf)

    # Unique run tags across PIDs / timestamps / agents
    assert bf.make_run_tag(now=1700000000.0, pid=101) != bf.make_run_tag(
        now=1700000000.0, pid=102
    )
    tag_adv = bf.make_run_tag(now=1700000000.0, pid=101, agent="advisor")
    tag_w2 = bf.make_run_tag(now=1700000000.0, pid=101, agent="writer2")
    assert tag_adv != tag_w2
    assert "advisor" in tag_adv and "writer2" in tag_w2

    # Per-agent model label, sharding, submit command, and CLI parsing
    assert bf.default_advisor_model("advisor") == "gemini (advisor agy)"
    assert bf.default_advisor_model("writer2") == "gemini (writer2 agy)"
    assert bf.build_submit_cmd("w4:p2") == [
        "herdr",
        "pane",
        "send-keys",
        "w4:p2",
        "alt+m",
    ]
    sample_ids = [10, 11, 12, 13, 14, 15, 16]
    assert bf.filter_shard_ids(sample_ids, 0, 1) == sample_ids
    s0 = bf.filter_shard_ids(sample_ids, 0, 3)
    s1 = bf.filter_shard_ids(sample_ids, 1, 3)
    s2 = bf.filter_shard_ids(sample_ids, 2, 3)
    assert s0 == [12, 15] and s1 == [10, 13, 16] and s2 == [11, 14]
    assert sorted(s0 + s1 + s2) == sample_ids
    with pytest.raises(ValueError):
        bf.filter_shard_ids(sample_ids, 3, 3)
    with pytest.raises(ValueError):
        bf.filter_shard_ids(sample_ids, 0, 0)

    a_def = bf.arguments([])
    assert a_def.advisor_agent == "advisor"
    assert a_def.pane == "w4:p1"
    assert a_def.shard == 0 and a_def.nshard == 1
    assert a_def.advisor_model == "gemini (advisor agy)"
    assert a_def.submit_delay == 4.0

    a_w2 = bf.arguments(
        ["--agent", "writer2", "--pane", "w4:p2", "--shard", "1", "--nshard", "3"]
    )
    assert a_w2.advisor_agent == "writer2"
    assert a_w2.pane == "w4:p2"
    assert a_w2.shard == 1 and a_w2.nshard == 3
    assert a_w2.advisor_model == "gemini (writer2 agy)"

    a_custom = bf.arguments(["--agent", "writer3", "--advisor-model", "custom-model"])
    assert a_custom.advisor_model == "custom-model"
    with pytest.raises(SystemExit):
        bf.arguments(["--shard", "2", "--nshard", "2"])

    assert bf.chunk_batches([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]
    assert bf.should_continue_pass([10], pass_num=1, max_passes=3) is True
    assert bf.should_continue_pass([10], pass_num=3, max_passes=3) is True
    assert bf.should_continue_pass([10], pass_num=4, max_passes=3) is False
    assert bf.should_continue_pass([], pass_num=1, max_passes=3) is False

    # Advisor status parsing (JSON & text)
    assert bf.parse_advisor_status('{"agent_status": "working"}') == "working"
    assert bf.parse_advisor_status('{"agent_status": "blocked"}') == "blocked"
    assert bf.parse_advisor_status("agent_status: idle\n") == "idle"
    assert bf.parse_advisor_status("") == "unknown"

    # Wait state machine: idle >= 30s after all fresh files; blocked > 120s aborts
    exp = {10, 20}
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids={10, 20},
            agent_status="working",
            idle_seconds=60.0,
            blocked_seconds=0.0,
        )
        == "wait"
    )
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids={10, 20},
            agent_status="idle",
            idle_seconds=20.0,
            blocked_seconds=0.0,
        )
        == "wait"
    )
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids={10, 20},
            agent_status="idle",
            idle_seconds=30.0,
            blocked_seconds=0.0,
        )
        == "done"
    )
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids={10},
            agent_status="idle",
            idle_seconds=60.0,
            blocked_seconds=0.0,
        )
        == "wait"
    )
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids=set(),
            agent_status="blocked",
            idle_seconds=0.0,
            blocked_seconds=120.0,
        )
        == "wait"
    )
    assert (
        bf.evaluate_wait_state(
            expected_ids=exp,
            fresh_ids=set(),
            agent_status="blocked",
            idle_seconds=0.0,
            blocked_seconds=121.0,
        )
        == "blocked_abort"
    )

    # Freshness (mtime > prompt_mtime) & JSON validation
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    prompt_t = 1_700_000_100.0
    stale_f = out_dir / "1.json"
    stale_f.write_text('{"one_liner": "old"}', encoding="utf-8")
    os.utime(stale_f, (prompt_t - 5.0, prompt_t - 5.0))

    good_f = out_dir / "2.json"
    good_f.write_text('```json\n{"one_liner": "fresh"}\n```', encoding="utf-8")
    os.utime(good_f, (prompt_t + 5.0, prompt_t + 5.0))

    bad_json_f = out_dir / "3.json"
    bad_json_f.write_text("{not valid json", encoding="utf-8")
    os.utime(bad_json_f, (prompt_t + 5.0, prompt_t + 5.0))

    list_json_f = out_dir / "4.json"
    list_json_f.write_text("[1, 2, 3]", encoding="utf-8")
    os.utime(list_json_f, (prompt_t + 5.0, prompt_t + 5.0))

    assert bf.list_fresh_json_ids(out_dir, {1, 2, 3, 4, 5}, prompt_t) == {2, 3, 4}
    valid, bad, reasons = bf.collect_fresh_outputs(out_dir, [1, 2, 3, 4, 5], prompt_t)
    assert valid == {2: {"one_liner": "fresh"}}
    assert bad == [1, 3, 4, 5]
    assert reasons[1] == "stale_mtime"
    assert reasons[3].startswith("invalid_json")
    assert reasons[4] == "non_object_json"
    assert reasons[5] == "missing"

    # Prompt explicitly names files, forbids shell/folder listing, & mentions 9 families
    prompt = bf.build_advisor_prompt(["/in/2.json"], "/out")
    assert "/in/2.json" in prompt
    assert "do NOT run any shell" in prompt
    assert "family_signals" in prompt
    for fk in PHASE_FAMILY_KEYS:
        assert fk in prompt

    # Optional --prompt-version filters older reports for v4 rewrites
    assert bf.build_backlog_sql(None) == bf.BACKLOG_SQL
    v4_sql = bf.build_backlog_sql("cycle-report-v4")
    assert "coalesce(r.prompt_version, '') = 'cycle-report-v4'" in v4_sql
    a_pv = bf.arguments(["--prompt-version", "cycle-report-v4"])
    assert a_pv.prompt_version == "cycle-report-v4"
    assert bf.arguments([]).prompt_version is None

    # collect_fresh_outputs accepts full v4 JSON with 9-key family_signals
    v4_f = out_dir / "9.json"
    v4_payload = {
        "one_liner": "test",
        "volume": "test",
        "phases": [
            {
                "id": "P1",
                "family_signals": {k: "无明显信号" for k in PHASE_FAMILY_KEYS},
            }
        ],
    }
    v4_f.write_text(json.dumps(v4_payload, ensure_ascii=False), encoding="utf-8")
    os.utime(v4_f, (prompt_t + 10.0, prompt_t + 10.0))
    v4_valid, v4_bad, _ = bf.collect_fresh_outputs(out_dir, [9], prompt_t)
    assert v4_bad == [] and v4_valid[9]["phases"][0]["family_signals"] == {
        k: "无明显信号" for k in PHASE_FAMILY_KEYS
    }

    # Static safety checks: only alt+m submit key (never auto-answer dialogs),
    # release-claims wired, and .cycle_reports git-excluded
    bf_src = BACKFILL_PATH.read_text(encoding="utf-8")
    sh_src = SCRIPT_PATH.read_text(encoding="utf-8")
    gi_src = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert bf_src.count("send-keys") == 1
    assert '["herdr", "pane", "send-keys", target, "alt+m"]' in bf_src
    assert "--release-claims" in bf_src
    assert "--release-claims" in sh_src
    assert "ACTIVE_REPORT_IDS" in sh_src
    assert "/.cycle_reports/" in gi_src


async def test_db_release_report_claims_and_unexported_diagnostics(rep_db):
    """CLI --release-claims releases claims & diagnostics explain skipped IDs."""
    args = report_cli_arguments(["--release-claims", "--cycle-ids", "561,562"])
    assert args.release_claims is True
    assert parse_cycle_ids(args.cycle_ids) == [561, 562]

    conn, symbols = rep_db
    syms = [f"RPRL{i}-{uuid4().hex[:5]}-USDT-SWAP" for i in range(6)]
    symbols.extend(syms)
    t0 = LIVE_HOURLY_START + 24 * HOUR
    now = t0 + 100 * HOUR

    for s in syms:
        await _write_hourly_rows(conn, s, t0, range(-6, 16))

    c1 = await _insert_reviewed_cycle(conn, syms[0], start_at=t0)
    c2 = await _insert_reviewed_cycle(conn, syms[1], start_at=t0)
    c_done = await _insert_reviewed_cycle(conn, syms[2], start_at=t0)
    c_fail = await _insert_reviewed_cycle(conn, syms[3], start_at=t0)
    c_future = await _insert_reviewed_cycle(conn, syms[4], start_at=t0)
    c_unrev = await _insert_reviewed_cycle(conn, syms[5], start_at=t0, reviewed=False)

    # Export c1 and c2 -> both are status='running' with claimed_until set
    exp = await export_report_tasks(
        conn, 2, cycle_ids=[c1["id"], c2["id"]], backlog_enabled=False, now=now
    )
    assert {t["cycle_id"] for t in exp} == {c1["id"], c2["id"]}
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET attempts = 2, rewrite_count = 1 "
        "WHERE cycle_id = $1",
        c1["id"],
    )

    # Release only c1 -> returns to 'pending' with attempts & rewrite_count untouched!
    rel = await release_report_claims(conn, [c1["id"]], now=now)
    assert rel == {"released": 1, "cycle_ids": [c1["id"]]}
    r1 = await conn.fetchrow(
        "SELECT status, attempts, rewrite_count, claimed_until "
        "FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c1["id"],
    )
    assert r1["status"] == "pending"
    assert r1["attempts"] == 2
    assert r1["rewrite_count"] == 1
    assert r1["claimed_until"] is None
    # c2 remains claimed & running
    r2 = await conn.fetchrow(
        "SELECT status, claimed_until FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        c2["id"],
    )
    assert r2["status"] == "running" and r2["claimed_until"] is not None

    # Re-exporting c1 succeeds immediately now that its claim was released
    re_exp = await export_report_tasks(
        conn, 2, cycle_ids=[c1["id"]], backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in re_exp] == [c1["id"]]

    # Releasing an audit-claimed 'written' row clears claimed_until, keeps 'written'
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET status = 'written', "
        "claimed_until = $2, attempts = 1 WHERE cycle_id = $1",
        c1["id"],
        now + timedelta(minutes=20),
    )
    rel_aud = await release_report_claims(conn, [c1["id"]], now=now)
    assert rel_aud == {"released": 1, "cycle_ids": [c1["id"]]}
    r1_aud = await conn.fetchrow(
        "SELECT status, attempts, claimed_until FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        c1["id"],
    )
    assert r1_aud["status"] == "written"
    assert r1_aud["attempts"] == 1
    assert r1_aud["claimed_until"] is None

    # Seed states for diagnose_unexported_cycles
    await conn.execute(
        "INSERT INTO bn.library_cycle_reports "
        "(cycle_id, status, mode, last_cycle_status, next_at) "
        "VALUES ($1, 'passed', 'light', 'complete', $2)",
        c_done["id"],
        now - HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reports "
        "(cycle_id, status, mode, attempts, last_cycle_status, next_at) "
        "VALUES ($1, 'failed', 'light', 3, 'complete', $2)",
        c_fail["id"],
        now - HOUR,
    )
    await conn.execute(
        "INSERT INTO bn.library_cycle_reports "
        "(cycle_id, status, mode, last_cycle_status, next_at) "
        "VALUES ($1, 'pending', 'light', 'complete', $2)",
        c_future["id"],
        now + 2 * HOUR,
    )

    diag = await diagnose_unexported_cycles(
        conn,
        [
            c2["id"],
            c_done["id"],
            c_fail["id"],
            c_future["id"],
            c_unrev["id"],
            999999,
        ],
        only_incomplete=True,
        now=now,
    )
    by_id = {d["cycle_id"]: d["reason"] for d in diag}
    assert by_id[c2["id"]].startswith("claimed(")
    assert by_id[c_done["id"]].startswith("already_done(")
    assert by_id[c_fail["id"]].startswith("attempts_exhausted(")
    assert by_id[c_future["id"]].startswith("next_at_future(")
    assert by_id[c_unrev["id"]] == "unreviewed"
    assert by_id[999999] == "not_found"


def test_report_volume_2h_pack_lint_prompts_and_old_report_compat():
    """Doc 87 A2: equal-width 2h volume pack figures, lint/auditor rules, old compat."""
    # Start at 2026-12-22 00:00 UTC (= 08:00 BJ); top at +7h; end at +11h.
    t0 = LIVE_HOURLY_START + 48 * HOUR
    rows: list[dict] = []

    # Hours -30..-25 (outside 24h before start) have huge noise volume that MUST NOT
    # contaminate pre_rise_vol_2h_m (strictly 24h before start!).
    for h in range(-30, -24):
        rows.append(_make_raw_row(t0 + h * HOUR, close=1.0, volume_usd=500_000_000.0))

    # 24h before start (-24..-1): uniform $2M/h -> every 2h window = $4.0M -> median 4.0
    for h in range(-24, 0):
        rows.append(_make_raw_row(t0 + h * HOUR, close=1.0, volume_usd=2_000_000.0))

    # Rise 0..7 (8 hourly bars):
    #   h0=10M, h1=20M, h2=40M, h3=49M (peak 2h = 89.0M at h3=03:59 UTC / 11:59 BJ)
    #   h4=15M, h5=12M, h6=14M, h7=14M (top_push 2h = 28.0M -> ratio 28/89 = 0.31)
    rise_vols = [10e6, 20e6, 40e6, 49e6, 15e6, 12e6, 14e6, 14e6]
    for h, v in enumerate(rise_vols):
        px = 1.0 + (h + 1) * 0.15
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=px,
                high=px * 1.01,
                low=px * 0.99,
                volume_usd=v,
            )
        )

    # Fall 8..11 (4 hourly bars): 10M, 10M, 6M, 6M -> equal-width 2h windows:
    #   [20M, 16M, 12M] -> median = 16.0M -> fall/peak = round(16/89, 2) = 0.18
    for idx, v in enumerate([10e6, 10e6, 6e6, 6e6], start=8):
        px = 2.2 - (idx - 7) * 0.2
        rows.append(_make_raw_row(t0 + idx * HOUR, close=px, volume_usd=v))

    cycle = {
        "id": 525,
        "symbol": "RESOLV-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 7 * HOUR,
        "extreme_price": 2.2,
        "end_at": t0 + 11 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle, rows, prior_7d_vols=[2_000_000.0], library_cohort=[], now=t0 + 12 * HOUR
    )

    s2t = pack["aggregates"]["start_to_top"]
    t2l = pack["aggregates"]["top_to_latest"]
    assert s2t["pre_rise_vol_2h_m"] == pytest.approx(4.0)
    assert s2t["peak_vol_2h_m"] == pytest.approx(89.0)
    assert s2t["peak_vol_2h_at_bj"] == (
        (t0 + 3 * HOUR).astimezone(timezone(timedelta(hours=8))).strftime("%m-%d %H:59")
    )
    assert s2t["pre_to_peak_vol_x"] == pytest.approx(round(89.0 / 4.0, 1))
    assert s2t["top_push_vol_2h_m"] == pytest.approx(28.0)
    assert s2t["top_vs_peak_vol_2h_ratio"] == pytest.approx(0.31)
    assert t2l["fall_vol_2h_median_m"] == pytest.approx(16.0)
    assert t2l["fall_vs_peak_vol_ratio"] == pytest.approx(0.18)

    # Prompt includes verbatim 2h volume figures
    prompt_txt = format_pack_for_prompt(pack)
    for token in ("89.0M", "28.0M", "0.31", "4.0M", "22.2x", "16.0M", "0.18"):
        assert token in prompt_txt

    # Equal-width guard: missing hour before top yields top_push_vol_2h_m = None
    gapped_rows = [r for r in rows if r["hour"] != t0 + 6 * HOUR]
    gapped_pack = build_cycle_report_pack_from_rows(
        cycle,
        gapped_rows,
        prior_7d_vols=[2_000_000.0],
        library_cohort=[],
        now=t0 + 12 * HOUR,
    )
    assert gapped_pack["aggregates"]["start_to_top"]["top_push_vol_2h_m"] is None
    assert gapped_pack["aggregates"]["start_to_top"]["top_vs_peak_vol_2h_ratio"] is None

    # Valid report passes lint & renders ## 成交额 in markdown
    valid = _valid_report_for_pack(pack)
    assert "缩量新高" in valid["volume"]
    assert lint_report(pack, valid) == []
    md = render_report_markdown(pack, valid)
    assert "## 成交额" in md and "缩量新高" in md

    # Lint catches missing/empty volume and ratio wording mismatches
    no_vol = dict(valid)
    no_vol.pop("volume")
    assert any(
        f["category"] == "volume" and f["location"] == "volume"
        for f in lint_report(pack, no_vol)
    )

    empty_vol = {**valid, "volume": "   "}
    assert any(
        f["category"] == "volume" and f["location"] == "volume"
        for f in lint_report(pack, empty_vol)
    )

    missing_shrink = {
        **valid,
        "volume": (
            "起涨前2h中位 4.0M，主升峰值 89.0M，冲顶 28.0M（比值 0.31），"
            "下跌期中位 16.0M。"
        ),
    }
    assert any(
        f["category"] == "volume" and "缩量新高" in f["detail"]
        for f in lint_report(pack, missing_shrink)
    )

    wrong_expand = {
        **valid,
        "volume": valid["volume"] + " 属于放量冲顶。",
    }
    assert any(
        f["category"] == "volume" and "放量冲顶" in f["detail"]
        for f in lint_report(pack, wrong_expand)
    )

    # Synthetic ratio >= 0.5 forbids 缩量新高; ratio > 1 requires 放量冲顶
    pack_gt1 = json.loads(json.dumps(pack))
    pack_gt1["aggregates"]["start_to_top"]["top_vs_peak_vol_2h_ratio"] = 1.25
    bad_gt1_shrink = {
        **valid,
        "volume": "主升峰值 89.0M，冲顶比值 1.25，属于缩量新高。",
    }
    faults_gt1 = lint_report(pack_gt1, bad_gt1_shrink)
    vol_details_gt1 = [f["detail"] for f in faults_gt1 if f["category"] == "volume"]
    assert any("缩量新高" in d for d in vol_details_gt1)
    assert any("放量冲顶" in d for d in vol_details_gt1)
    ok_gt1 = {
        **valid,
        "volume": (
            "起涨前2h中位 4.0M，主升峰值 89.0M，冲顶比值 1.25，属放量冲顶，"
            "下跌期中位 16.0M。"
        ),
    }
    assert lint_report(pack_gt1, ok_gt1) == []

    # Old report JSON without `volume` remains readable in API payload & markdown
    old_report = dict(valid)
    old_report.pop("volume")
    api_old = build_api_report_payload(
        {
            "version": 1,
            "status": "passed",
            "mode": "full",
            "updated_at": t0 + 12 * HOUR,
            "pack": pack,
            "report": old_report,
            "audit": {"verdict": "pass", "faults": [], "summary": "ok"},
            "markdown": render_report_markdown(pack, old_report),
        }
    )
    assert api_old is not None
    assert api_old["volume"] is None
    assert "## 成交额" not in api_old["markdown"]

    api_new = build_api_report_payload(
        {
            "version": 1,
            "status": "passed",
            "mode": "full",
            "updated_at": t0 + 12 * HOUR,
            "pack": pack,
            "report": valid,
            "audit": {"verdict": "pass", "faults": [], "summary": "ok"},
            "markdown": md,
        }
    )
    assert api_new is not None
    assert api_new["volume"] == valid["volume"]


def test_pack_v2_1_all_9_families_coverage_banner_structural_events_and_null_vs_zero():
    """Pack v2.1 carries all 9 families per hour/phase, coverage banner, & NULL vs 0."""
    # Window crosses UTC midnight (08:00 BJ) so cum_delta continuity is verified!
    t0 = datetime(2026, 12, 23, 22, 0, tzinfo=UTC)  # 12-24 06:00 BJ
    rows: list[dict] = []
    for h in range(-2, 6):
        ts = t0 + h * HOUR
        px = 2.0 + 0.2 * max(0, h)
        # h < 0: NOT_COLLECTED for liq & book; h == 0: NONE_OBSERVED liq + VALID book;
        # h >= 1: OBSERVED liq (side counts) + VALID book; tacc always NULL (100% NC)
        is_nc = h < 0
        is_none_obs = h == 0
        row = {
            "hour": ts,
            "open": px - 0.05,
            "high": px + 0.15,
            "low": px - 0.10,
            "close": px,
            "high_minute": ts + timedelta(minutes=23),
            "low_minute": ts + timedelta(minutes=47),
            "volume_usd": 4_000_000.0,
            "volume_coin": 2_000_000.0,
            "trade_count": 8_000,
            "buy_volume_usd": 2_500_000.0,
            "sell_volume_usd": 1_500_000.0,
            "delta_usd": 1_000_000.0,
            "avg_trade_size_usd": 500.0,
            "oi_coin": 10_000_000.0 + h * 1_000_000.0,
            "funding_rate": 0.02 if h == 3 else 0.0001,
            "funding_interval_hours": 8 if h < 2 else 4,
            "account_ls_start": 1.30,
            "account_ls": 1.20,
            "top_position_ls_start": 1.40,
            "top_position_ls": 1.50,
            "top_account_ls_start": None,
            "top_account_ls": None,
            "long_liq_usd": None if is_nc else (0.0 if is_none_obs else 20_000.0),
            "short_liq_usd": None if is_nc else (0.0 if is_none_obs else 60_000.0),
            "liq_count": None if is_nc else (0 if is_none_obs else 5),
            "long_liq_count": None if is_nc else (0 if is_none_obs else 2),
            "short_liq_count": None if is_nc else (0 if is_none_obs else 3),
            "liq_minutes": 0 if is_nc else 60,
            "bid_depth_10bps_usd": None if is_nc else 100_000.0,
            "ask_depth_10bps_usd": None if is_nc else 90_000.0,
            "bid_depth_10bps_usd_min": None if is_nc else 55_000.0,
            "ask_depth_10bps_usd_min": None if is_nc else 48_000.0,
            "obi_10bps_avg": None if is_nc else 0.12,
            "bid_depth_10_avg": None if is_nc else 180_000.0,
            "ask_depth_10_avg": None if is_nc else 160_000.0,
            "obi_avg": None if is_nc else 0.08,
            "spread_bps_avg": None if is_nc else 1.8,
            "spread_bps_max": None if is_nc else 7.4,
            "basis_bps": 12.0,
            "basis_bps_min": -3.5,
            "basis_bps_max": 28.0,
            "mark_close": px + 0.002,
            "index_close": px,
            "minutes": 60,
        }
        rows.append(row)

    cycle = {
        "id": 888,
        "symbol": "ALLFAM-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 2.0,
        "extreme_at": t0 + 3 * HOUR,
        "extreme_price": 2.6,
        "end_at": t0 + 5 * HOUR,
    }
    sym_meta = {
        "funding_interval_hours": 4,
        "funding_interval_changed_at": t0 + 2 * HOUR,
        "funding_cap": 0.02,
        "funding_floor": -0.02,
        "onboard_at": t0 - timedelta(days=5),
    }
    pack = build_cycle_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        funding_interval_hours=4,
        symbol_meta=sym_meta,
        now=t0 + 6 * HOUR,
    )

    assert pack["pack_version"] == "2.1"
    # 1) Coverage banner: 100%-NOT_COLLECTED (tacc_s, tacc) dropped; partial kept
    cov = pack["coverage"]
    assert "tacc" in cov["dropped_columns"]
    assert "tacc_s" in cov["dropped_columns"]
    assert "lliq_k" in cov["kept_columns"]
    assert "bid10_min_k" in cov["kept_columns"]
    assert "bid_t10_k" in cov["kept_columns"]
    assert "cum_delta_m" in cov["kept_columns"]
    assert cov["families"]["liquidations"]["status"] == "partial"
    assert cov["families"]["orderbook"]["status"] == "partial"

    # 2) Hourly rows: NULL vs 0 & continuous cum_delta across 08:00 BJ midnight
    h_nc = pack["hourly"][0]  # h=-2 (NOT_COLLECTED for liq/book)
    assert h_nc["lliq_k"] is None and h_nc["liq_n"] is None
    assert h_nc["bid10_k"] is None and h_nc["spd_max"] is None
    assert h_nc["hi_m"] is not None and h_nc["lo_m"] is not None
    assert h_nc["amp_pct"] is not None and h_nc["vol_coin"] is not None
    assert h_nc["trades"] == 8000 and h_nc["bs_ratio"] == pytest.approx(1.67)
    assert h_nc["acc_s"] == pytest.approx(1.3) and h_nc["acc"] == pytest.approx(1.2)
    assert h_nc["tpos_s"] == pytest.approx(1.4) and h_nc["tpos"] == pytest.approx(1.5)
    assert h_nc["basis_min"] == pytest.approx(-3.5)
    assert h_nc["basis_max"] == pytest.approx(28.0)

    h_none = pack["hourly"][2]  # h=0 (NONE_OBSERVED -> 0, NOT None!)
    assert h_none["lliq_k"] == 0.0 and h_none["sliq_k"] == 0.0
    assert h_none["liq_n"] == 0 and h_none["lliq_n"] == 0 and h_none["sliq_n"] == 0
    assert h_none["liq_int_pct"] == 0.0
    assert h_none["bid10_min_k"] == pytest.approx(55.0)
    assert h_none["bid_t10_k"] == pytest.approx(180.0)
    assert h_none["spd_max"] == pytest.approx(7.4)

    h_obs = pack["hourly"][3]  # h=1 (OBSERVED)
    assert h_obs["lliq_k"] == pytest.approx(20.0)
    assert h_obs["sliq_k"] == pytest.approx(60.0)
    assert h_obs["liq_n"] == 5 and h_obs["lliq_n"] == 2 and h_obs["sliq_n"] == 3
    assert h_obs["liq_int_pct"] == pytest.approx(2.0)
    assert h_obs["liq_imb"] == pytest.approx(0.5)

    # Continuous cum_delta_m across UTC 00:00 (08:00 BJ) = monotonic +1M/h (1..8M)
    cum_deltas = [hr["cum_delta_m"] for hr in pack["hourly"]]
    assert cum_deltas == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]

    # 3) Structural events: onboard_at, interval switch 8h->4h, cap hit at h=3
    sev = pack["structural_events"]
    assert sev["days_since_onboard"] == pytest.approx(5.0)
    assert sev["funding_interval_changed_in_window"] is True
    assert len(sev["funding_interval_transitions"]) == 1
    assert sev["funding_interval_transitions"][0]["from_h"] == 8
    assert sev["funding_interval_transitions"][0]["to_h"] == 4
    assert sev["funding_cap_pct"] == pytest.approx(2.0)
    assert len(sev["funding_cap_hits"]) == 1

    # 4) Prompt text includes ALL 9 families, coverage banner, structural events & '-'
    prompt = format_pack_for_prompt(pack)
    assert "## 结构事件" in prompt
    assert "## 数据覆盖横幅" in prompt
    assert "tacc" in prompt
    assert "## 逐小时明细" in prompt
    for fk in PHASE_FAMILY_KEYS:
        assert fk in prompt
    assert "8h→4h" in prompt
    assert "触及费率上限" in prompt
    # NOT_COLLECTED hour renders '-' in CSV (never 0)
    csv_lines = prompt.split("## 逐小时明细")[1].strip().splitlines()
    # header + rows after split on title line
    assert len(csv_lines) == 1 + len(rows) + 1
    assert ",-,-," in csv_lines[2]  # first data row (h=-2) has '-' for liq/book


def test_lint_family_signals_all_9_keys_number_check_and_rewrite_compat():
    """lint_report enforces all 9 family_signals keys, number check, & old compat."""
    t0 = LIVE_HOURLY_START + 24 * HOUR
    rows = [
        _make_raw_row(
            t0 + h * HOUR,
            close=1.0 + 0.1 * max(0, h),
            volume_usd=5_000_000.0,
            delta_usd=500_000.0,
            oi_coin=20_000_000.0,
        )
        for h in range(-2, 6)
    ]
    cycle = {
        "id": 889,
        "symbol": "FAMSIG-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 3 * HOUR,
        "extreme_price": 1.3,
        "end_at": t0 + 5 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle, rows, prior_7d_vols=[1_000_000.0], library_cohort=[], now=t0 + 6 * HOUR
    )
    valid = _valid_report_for_pack(pack)
    # Top-10 / 10bps phrasing inside family_signals passes structural regex cleanly
    valid["phases"][0]["family_signals"]["orderbook"] = (
        f"{pack['phases'][0]['start_bj']} 10bps 买深 120k，前10档盘口稳定"
    )
    assert lint_report(pack, valid) == []

    # 1) Missing entire family_signals object -> fault
    no_fs = json.loads(json.dumps(valid))
    no_fs["phases"][0].pop("family_signals")
    assert any(
        f["category"] == "family_signals" and f["location"] == "P1.family_signals"
        for f in lint_report(pack, no_fs)
    )

    # 2) Missing one of the 9 keys -> fault on that exact key
    missing_key = json.loads(json.dumps(valid))
    missing_key["phases"][0]["family_signals"].pop("orderbook")
    assert any(
        f["category"] == "family_signals"
        and f["location"] == "P1.family_signals.orderbook"
        for f in lint_report(pack, missing_key)
    )

    # 3) Empty whitespace string -> fault
    empty_key = json.loads(json.dumps(valid))
    empty_key["phases"][0]["family_signals"]["funding"] = "   "
    assert any(
        f["category"] == "family_signals"
        and f["location"] == "P1.family_signals.funding"
        for f in lint_report(pack, empty_key)
    )

    # 4) Unknown extra key -> fault
    extra_key = json.loads(json.dumps(valid))
    extra_key["phases"][0]["family_signals"]["mystery"] = "无明显信号"
    assert any(
        f["category"] == "family_signals" and "mystery" in f["detail"]
        for f in lint_report(pack, extra_key)
    )

    # 5) Existing number check catches fabricated numbers inside family_signals
    bad_num = json.loads(json.dumps(valid))
    bad_num["phases"][0]["family_signals"]["oi"] = (
        f"{pack['phases'][0]['start_bj']} 持仓暴增 777.88M"
    )
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "P1.family_signals.oi"
        for f in lint_report(pack, bad_num)
    )

    # 6) Old pre-v4 stored report without family_signals still renders cleanly
    old_rep = json.loads(json.dumps(valid))
    for ph in old_rep["phases"]:
        ph.pop("family_signals", None)
    api_old = build_api_report_payload(
        {
            "version": 1,
            "status": "passed",
            "mode": "full",
            "updated_at": t0 + 6 * HOUR,
            "pack": pack,
            "report": old_rep,
            "audit": {"verdict": "pass", "faults": [], "summary": "ok"},
            "markdown": render_report_markdown(pack, old_rep),
        }
    )
    assert api_old is not None
    assert api_old["phases"][0]["family_signals"] == {}


async def test_db_hourly_1m_agg_sql_all_families_null_vs_zero_and_raw_liq_sides(rep_db):
    """Real DB: HOURLY_1M_AGG_SQL + raw bn_liquidations sides + bn_symbols + rewrite."""
    conn, symbols = rep_db
    sym = f"V21{uuid4().hex[:5].upper()}-USDT-SWAP"
    symbols.append(sym)
    # Use recent timestamp inside 7-day retention window of public.bn_liquidations
    now_utc = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    t0 = now_utc - 6 * HOUR

    await conn.execute(
        "INSERT INTO public.bn_symbols "
        "(symbol, binance_symbol, display_name, status, exchange_status, "
        "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
        "funding_interval_changed_at, funding_cap, funding_floor, "
        "ratio_tier, tier_since, updated_at) VALUES "
        "($1, $2, 'V21', 'active', 'TRADING', $3, $3, $4, 4, $5, 0.02, -0.02, "
        "'fast', $3, $4) ON CONFLICT (symbol) DO NOTHING",
        sym,
        sym.replace("-USDT-SWAP", "USDT"),
        t0 - timedelta(days=10),
        now_utc,
        t0 + HOUR,
    )

    try:
        # Hour 0 (t0): NOT_COLLECTED for liq & book & top_account
        await conn.execute(
            """
            INSERT INTO bn.market_features_1m (
                time, symbol, price_open, price_high, price_low, price_close,
                volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                trade_count, trade_status, oi_usd, oi_status,
                funding_rate, funding_interval_hours, funding_status,
                basis_mark_index_bps, mark_close, index_close, basis_status,
                account_ls_ratio, account_ls_status,
                top_position_ls_ratio, top_position_ls_status,
                top_account_ls_status,
                liq_status, book_status, obi_10bps_status,
                coverage, quality, age_seconds, source_flags, is_final
            ) VALUES (
                $1, $2, 1.0, 1.05, 0.98, 1.02,
                500000.0, 500000.0, 300000.0, 200000.0, 100000.0,
                1000, 'VALID', 10200000.0, 'VALID',
                0.0001, 8, 'VALID',
                5.0, 1.021, 1.02, 'VALID',
                1.2, 'VALID', 1.3, 'VALID', 'NOT_COLLECTED',
                'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                1.0, 1.0, 0, 0, TRUE
            )
            """,
            t0,
            sym,
        )

        # Hour 1 (t0 + 1h): 2 minutes with NONE_OBSERVED liq, VALID book/top10/ratios
        for idx, (m_off, hi, lo, basis, bid10, spd, acc, tpos, tacc) in enumerate(
            [
                (10, 1.25, 1.05, -2.0, 80_000.0, 1.5, 1.15, 1.40, 1.25),
                (40, 1.18, 1.01, 14.0, 45_000.0, 6.5, 1.05, 1.55, 1.35),
            ]
        ):
            await conn.execute(
                """
                INSERT INTO bn.market_features_1m (
                    time, symbol, price_open, price_high, price_low, price_close,
                    volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                    trade_count, trade_status, oi_usd, oi_status,
                    funding_rate, funding_interval_hours, funding_status,
                    basis_mark_index_bps, mark_close, index_close, basis_status,
                    account_ls_ratio, account_ls_status,
                    top_position_ls_ratio, top_position_ls_status,
                    top_account_ls_ratio, top_account_ls_status,
                    long_liq_usd, short_liq_usd, liq_count, liq_status,
                    bid_depth_10, ask_depth_10, obi,
                    bid_depth_10bps_usd, ask_depth_10bps_usd,
                    obi_10bps, obi_10bps_status, spread_bps, book_status,
                    coverage, quality, age_seconds, source_flags, is_final
                ) VALUES (
                    $1, $2, 1.02, $3, $4, 1.15,
                    400000.0, 460000.0, 260000.0, 200000.0, 60000.0,
                    920, 'VALID', 13800000.0, 'VALID',
                    0.02, 4, 'VALID',
                    $5, 1.152, 1.150, 'VALID',
                    $6, 'VALID', $7, 'VALID', $8, 'VALID',
                    0.0, 0.0, 0, 'NONE_OBSERVED',
                    150000.0, 140000.0, 0.035,
                    $9, 70000.0, 0.10, 'VALID', $10, 'VALID',
                    1.0, 1.0, 0, 31, TRUE
                )
                """,
                t0 + HOUR + timedelta(minutes=m_off),
                sym,
                hi,
                lo,
                basis,
                acc,
                tpos,
                tacc,
                bid10,
                spd,
            )

        # Hour 2 (t0 + 2h): OBSERVED liq + raw bn_liquidations (2 long, 1 short)
        h2 = t0 + 2 * HOUR
        await conn.execute(
            """
            INSERT INTO bn.market_features_1m (
                time, symbol, price_open, price_high, price_low, price_close,
                volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                trade_count, trade_status, oi_usd, oi_status,
                funding_rate, funding_interval_hours, funding_status,
                basis_mark_index_bps, mark_close, index_close, basis_status,
                account_ls_ratio, account_ls_status,
                top_position_ls_ratio, top_position_ls_status,
                top_account_ls_ratio, top_account_ls_status,
                long_liq_usd, short_liq_usd, liq_count, liq_status,
                bid_depth_10, ask_depth_10, obi,
                bid_depth_10bps_usd, ask_depth_10bps_usd,
                obi_10bps, obi_10bps_status, spread_bps, book_status,
                coverage, quality, age_seconds, source_flags, is_final
            ) VALUES (
                $1, $2, 1.15, 1.30, 1.10, 1.25,
                800000.0, 1000000.0, 600000.0, 400000.0, 200000.0,
                2000, 'VALID', 15000000.0, 'VALID',
                0.0005, 4, 'VALID',
                8.0, 1.251, 1.250, 'VALID',
                1.0, 'VALID', 1.6, 'VALID', 1.4, 'VALID',
                30000.0, 50000.0, 3, 'OBSERVED',
                160000.0, 150000.0, 0.03,
                90000.0, 85000.0, 0.05, 'VALID', 2.0, 'VALID',
                1.0, 1.0, 0, 31, TRUE
            )
            """,
            h2 + timedelta(minutes=5),
            sym,
        )
        await conn.execute(
            """
            INSERT INTO public.bn_liquidations
                (time, symbol, side, quantity, price, receipt_timestamp)
            VALUES
                ($1, $4, 'sell', 10000, 1.2, $1),
                ($2, $4, 'sell', 15000, 1.2, $2),
                ($3, $4, 'buy', 40000, 1.25, $3)
            """,
            h2 + timedelta(minutes=5, seconds=10),
            h2 + timedelta(minutes=5, seconds=20),
            h2 + timedelta(minutes=5, seconds=30),
            sym,
        )

        cycle = {
            "id": 9901,
            "symbol": sym,
            "status": "complete",
            "start_at": t0,
            "start_price": 1.0,
            "extreme_at": h2,
            "extreme_price": 1.30,
            "end_at": h2,
        }
        pack = await build_cycle_report_pack(conn, cycle, now=now_utc)
        assert len(pack["hourly"]) == 3

        hr0, hr1, hr2 = pack["hourly"]
        # hr0: NOT_COLLECTED -> None (never 0)
        assert hr0["lliq_k"] is None and hr0["liq_n"] is None
        assert hr0["bid10_k"] is None and hr0["bid_t10_k"] is None
        # hr1: NONE_OBSERVED -> 0; hi @ +10m, lo @ +40m; ratios start/end
        assert hr1["lliq_k"] == 0.0 and hr1["liq_n"] == 0
        assert hr1["lliq_n"] == 0 and hr1["sliq_n"] == 0
        assert hr1["hi_m"].endswith(":10") and hr1["lo_m"].endswith(":40")
        assert hr1["basis_min"] == pytest.approx(-2.0)
        assert hr1["basis_max"] == pytest.approx(14.0)
        assert hr1["acc_s"] == pytest.approx(1.15) and hr1["acc"] == pytest.approx(1.05)
        assert hr1["tpos_s"] == pytest.approx(1.4)
        assert hr1["tpos"] == pytest.approx(1.55)
        assert hr1["tacc_s"] == pytest.approx(1.25)
        assert hr1["tacc"] == pytest.approx(1.35)
        assert hr1["bid10_min_k"] == pytest.approx(45.0)
        assert hr1["spd_max"] == pytest.approx(6.5)
        assert hr1["bid_t10_k"] == pytest.approx(150.0)
        # hr2: raw bn_liquidations side counts (sell=long=2, buy=short=1)
        assert hr2["liq_n"] == 3 and hr2["lliq_n"] == 2 and hr2["sliq_n"] == 1
        assert hr2["liq_int_pct"] == pytest.approx(8.0)
        assert hr2["liq_imb"] == pytest.approx(0.25)
        # Structural events from bn_symbols
        sev = pack["structural_events"]
        assert sev["funding_interval_changed_in_window"] is True
        assert len(sev["funding_cap_hits"]) == 1
        assert sev["days_since_onboard"] == pytest.approx(10.0)

        # Existing rewrite loop triggers when family_signals is incomplete
        cyc_row = await _insert_reviewed_cycle(
            conn,
            sym,
            start_at=t0,
            extreme_at=h2,
            end_at=h2,
            extreme_price=1.30,
            low_price=1.10,
        )
        cid = cyc_row["id"]
        tasks = await export_report_tasks(
            conn, 1, cycle_ids=[cid], stage="write", now=now_utc
        )
        assert len(tasks) == 1
        # Re-build valid report directly from the exported stored pack, then drop 1 key
        stored_pack = json.loads(
            await conn.fetchval(
                "SELECT pack::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
                cid,
            )
        )
        incomplete = _valid_report_for_pack(stored_pack)
        incomplete["phases"][0]["family_signals"].pop("orderbook")
        res = await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": cid,
                    "task_type": "report_write",
                    "model": "test-writer",
                    "prompt_version": REPORT_PROMPT_VERSION,
                    "response": incomplete,
                }
            ],
            now=now_utc + timedelta(seconds=10),
        )
        assert res["requeued_rewrite"] == 1
    finally:
        await conn.execute("DELETE FROM public.bn_liquidations WHERE symbol = $1", sym)
        await conn.execute("DELETE FROM public.bn_symbols WHERE symbol = $1", sym)


def test_patch_mode_prompts_schema_lint_markdown_api_and_advisor_backfill():
    """Unit tests: patch prompts, patch_notes schema/lint/render/API, backfill flag."""
    # 1) CLI flags & schema parity
    cli_args = report_cli_arguments(["--report-export", "5", "--patch"])
    assert cli_args.patch is True
    assert "patch_notes" in REPORT_WRITER_JSON_SCHEMA["required"]
    pn_item = REPORT_WRITER_JSON_SCHEMA["properties"]["patch_notes"]["items"]
    assert pn_item["required"] == ["location", "old", "new", "reason"]
    aud_cats = REPORT_AUDITOR_JSON_SCHEMA["properties"]["faults"]["items"][
        "properties"
    ]["category"]["enum"]
    assert "patch_notes" in aud_cats
    assert "patch_notes" in AUDITOR_SYSTEM_PROMPT

    helper = _load_helper_module()
    assert helper.REPORT_WRITER_JSON_SCHEMA == REPORT_WRITER_JSON_SCHEMA
    assert helper.REPORT_AUDITOR_JSON_SCHEMA == REPORT_AUDITOR_JSON_SCHEMA

    # 2) Build synthetic pack + old report and verify writer/auditor patch prompts
    t0 = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    rows = [
        _make_raw_row(t0 + i * HOUR, open_p=1.0 + i * 0.08, close=1.08 + i * 0.08)
        for i in range(6)
    ]
    cycle = {
        "id": 7701,
        "symbol": "PATCHU-USDT-SWAP",
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "extreme_at": t0 + 3 * HOUR,
        "extreme_price": 1.32,
        "end_at": t0 + 5 * HOUR,
    }
    pack = build_cycle_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[1_000_000.0],
        library_cohort=[],
        has_1m=True,
        now=t0 + 6 * HOUR,
    )
    old_report = _valid_report_for_pack(pack)
    old_report["one_liner"] = "旧版报告一句话总结：主升段几乎无爆仓。"
    for ph in old_report["phases"]:
        ph.pop("family_signals", None)

    w_prompt = build_writer_prompt(pack, old_report=old_report)
    assert "## 原报告（在此基础上修补）" in w_prompt
    assert old_report["one_liner"] in w_prompt
    assert "patch_notes" in w_prompt
    assert "family_signals" in w_prompt

    patched = _valid_report_for_pack(pack)
    p0_start = pack["phases"][0]["start_bj"]
    vol_m = pack["hourly"][0]["vol_m"]
    patched["patch_notes"] = [
        {
            "location": "P1.volume_trades",
            "old": "原报告误写该小时成交额为 777.77M",
            "new": f"{p0_start} 成交额为 {vol_m}M",
            "reason": "v2.1 小时表核实，原值 777.77M 与数据包不符",
        }
    ]
    a_prompt = build_auditor_prompt(pack, patched, old_report=old_report)
    assert "## 原报告（修补前，仅用于对照核查）" in a_prompt
    assert old_report["one_liner"] in a_prompt
    assert "patch_notes" in a_prompt

    # 3) Lint checks on patch_notes (old wrong numbers allowed; new numbers checked!)
    assert lint_report(pack, patched, is_patch=True) == []

    empty_pn = {**patched, "patch_notes": []}
    assert lint_report(pack, empty_pn, is_patch=True) == []

    missing_pn = {k: v for k, v in patched.items() if k != "patch_notes"}
    assert lint_report(pack, missing_pn, is_patch=False) == []
    assert any(
        f["category"] == "patch_notes" and f["location"] == "patch_notes"
        for f in lint_report(pack, missing_pn, is_patch=True)
    )

    bad_new_num = json.loads(json.dumps(patched))
    bad_new_num["patch_notes"][0]["new"] = f"{p0_start} 成交额飙升至 543.21M"
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "patch_notes[0].new"
        for f in lint_report(pack, bad_new_num, is_patch=True)
    )

    bad_empty = json.loads(json.dumps(patched))
    bad_empty["patch_notes"][0]["reason"] = "  "
    assert any(
        f["category"] == "patch_notes" and f["location"] == "patch_notes[0].reason"
        for f in lint_report(pack, bad_empty, is_patch=True)
    )

    bad_extra = json.loads(json.dumps(patched))
    bad_extra["patch_notes"][0]["extra"] = "x"
    assert any(
        f["category"] == "patch_notes" and "extra" in f["detail"]
        for f in lint_report(pack, bad_extra, is_patch=True)
    )

    # 4) Markdown & API payload include patch_notes when present
    md_patched = render_report_markdown(pack, patched)
    assert "## 修补记录" in md_patched
    assert "P1.volume_trades" in md_patched
    md_empty = render_report_markdown(pack, empty_pn)
    assert "## 修补记录" not in md_empty

    api_patched = build_api_report_payload(
        {
            "version": 2,
            "status": "passed",
            "mode": "full",
            "updated_at": t0 + 6 * HOUR,
            "pack": pack,
            "report": patched,
            "audit": {"verdict": "pass", "faults": [], "summary": "ok"},
            "markdown": md_patched,
        }
    )
    assert api_patched is not None
    assert api_patched["patch_notes"] == patched["patch_notes"]

    api_old = build_api_report_payload(
        {
            "version": 1,
            "status": "passed",
            "mode": "full",
            "updated_at": t0 + 6 * HOUR,
            "pack": pack,
            "report": old_report,
            "audit": {"verdict": "pass", "faults": [], "summary": "ok"},
            "markdown": "",
        }
    )
    assert api_old is not None
    assert api_old["patch_notes"] == []

    # 5) advisor_backfill.py --patch flag & SQL/cmd/prompt passthrough
    spec = importlib.util.spec_from_file_location("advisor_backfill_p", BACKFILL_PATH)
    assert spec is not None and spec.loader is not None
    bf = importlib.util.module_from_spec(spec)
    sys.modules["advisor_backfill_p"] = bf
    spec.loader.exec_module(bf)

    assert bf.DEFAULT_PATCH_PROMPT_VERSION == REPORT_PROMPT_VERSION
    bf_args = bf.arguments(["--patch"])
    assert bf_args.patch is True
    bf_default = bf.arguments([])
    assert bf_default.patch is False

    cmd_patch = bf.build_export_cmd(
        ["python", "-m", "backend.library.cycle_reports"],
        [101, 102],
        pending_only=False,
        patch=True,
    )
    assert "--patch" in cmd_patch
    assert "--pending-only" not in cmd_patch
    cmd_plain = bf.build_export_cmd(
        ["python", "-m", "backend.library.cycle_reports"],
        [101],
        pending_only=True,
        patch=False,
    )
    assert "--patch" not in cmd_plain
    assert "--pending-only" in cmd_plain

    patch_sql = bf.build_backlog_sql(patch=True)
    assert "r.status IN ('passed', 'flagged')" in patch_sql
    assert f"coalesce(r.prompt_version, '') <> '{REPORT_PROMPT_VERSION}'" in patch_sql
    assert "patch_state" in patch_sql

    adv_prompt = bf.build_advisor_prompt(["/tmp/101.json"], "/tmp/out", patch=True)
    assert "Report-patching task" in adv_prompt
    assert "patch_notes" in adv_prompt


async def test_db_patch_mode_non_destructive_lifecycle_and_release_restores_status(
    rep_db,
):
    """DB: --patch keeps old report untouched until pass; release restores status."""
    conn, symbols = rep_db
    syms = [f"PTCH{i}{uuid4().hex[:5].upper()}-USDT-SWAP" for i in range(4)]
    symbols.extend(syms)
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    t0 = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)

    cycles = []
    for sym in syms:
        await _write_1m_hours(conn, sym, t0, range(-2, 12), with_liq_book=True)
        cyc = await _insert_reviewed_cycle(
            conn, sym, start_at=t0, extreme_at=t0 + 5 * HOUR, end_at=t0 + 10 * HOUR
        )
        cycles.append(cyc)
    c_pass, c_fail, c_v4, c_rel = cycles

    # Seed old v2 passed on c_pass, v2 flagged on c_fail, v4 passed on c_v4,
    # and v2 passed on c_rel (to test release_report_claims in normal & patch modes)
    old_pack = await build_cycle_report_pack(conn, c_pass, now=now)
    old_rep_pass = _valid_report_for_pack(old_pack)
    old_rep_pass["one_liner"] = "旧版已通过报告，修补完成前必须持续可见。"
    for ph in old_rep_pass["phases"]:
        ph.pop("family_signals", None)

    old_rep_fail = _valid_report_for_pack(old_pack)
    old_rep_fail["one_liner"] = "旧版已告警报告，修补失败时必须原样保留。"
    for ph in old_rep_fail["phases"]:
        ph.pop("family_signals", None)

    old_audit_pass = {
        "stage": "claude_auditor",
        "verdict": "pass",
        "faults": [],
        "summary": "v2 ok",
    }
    old_audit_fail = {
        "stage": "claude_auditor",
        "verdict": "fail",
        "faults": [{"category": "other", "location": "P1", "detail": "v2 old fault"}],
        "summary": "v2 flagged",
    }

    v4_rep = _valid_report_for_pack(old_pack)
    for cyc, status, pv, rep, aud, md in (
        (
            c_pass,
            "passed",
            "cycle-report-v2",
            old_rep_pass,
            old_audit_pass,
            "# old pass",
        ),
        (
            c_fail,
            "flagged",
            "cycle-report-v2",
            old_rep_fail,
            old_audit_fail,
            "# old fail",
        ),
        (c_v4, "passed", REPORT_PROMPT_VERSION, v4_rep, old_audit_pass, "# v4"),
        (
            c_rel,
            "passed",
            "cycle-report-v2",
            old_rep_pass,
            old_audit_pass,
            "# old rel",
        ),
    ):
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reports (
                cycle_id, version, status, mode, pack, report, markdown, audit,
                writer_model, auditor_model, prompt_version, last_cycle_status,
                next_at, created_at, updated_at
            ) VALUES (
                $1, 1, $2, 'full', $3::jsonb, $4::jsonb, $5, $6::jsonb,
                'old-writer', 'old-auditor', $7, 'complete', $8, $8, $8
            )
            """,
            cyc["id"],
            status,
            json.dumps(old_pack),
            json.dumps(rep, ensure_ascii=False),
            md,
            json.dumps(aud, ensure_ascii=False),
            pv,
            now - HOUR,
        )

    # 1) Normal targeted export on c_rel -> status='running' with prior_status
    #    Then release_report_claims MUST restore status='passed' (not 'pending'!)
    norm_tasks = await export_report_tasks(
        conn, 1, cycle_ids=[c_rel["id"]], patch=False, now=now
    )
    assert [t["cycle_id"] for t in norm_tasks] == [c_rel["id"]]
    r_rel_mid = await conn.fetchrow(
        "SELECT status, audit FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_rel["id"],
    )
    assert r_rel_mid["status"] == "running"
    assert json.loads(r_rel_mid["audit"])["prior_status"] == "passed"

    rel_norm = await release_report_claims(
        conn, [c_rel["id"]], now=now + timedelta(seconds=5)
    )
    assert rel_norm == {"released": 1, "cycle_ids": [c_rel["id"]]}
    r_rel_after = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_rel["id"],
    )
    assert r_rel_after["status"] == "passed"
    assert r_rel_after["claimed_until"] is None
    assert "prior_status" not in json.loads(r_rel_after["audit"])
    # Old report stays visible after release!
    assert build_api_report_payload(dict(r_rel_after)) is not None

    # Set c_rel to v4 so patch backlog focuses on c_pass & c_fail
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET prompt_version = $2 WHERE cycle_id = $1",
        c_rel["id"],
        REPORT_PROMPT_VERSION,
    )

    # 2) Patch backlog export picks ONLY c_pass and c_fail (skips c_v4 and c_rel!)
    patch_tasks = await export_report_tasks(conn, 10, patch=True, now=now)
    assert {t["cycle_id"] for t in patch_tasks} == {c_pass["id"], c_fail["id"]}
    for task in patch_tasks:
        assert task["task_type"] == "report_write"
        assert task["patch"] is True
        assert "## 原报告（在此基础上修补）" in task["user_prompt"]
    by_cid = {t["cycle_id"]: t for t in patch_tasks}
    assert old_rep_pass["one_liner"] in by_cid[c_pass["id"]]["user_prompt"]
    assert old_rep_fail["one_liner"] in by_cid[c_fail["id"]]["user_prompt"]

    # While patch is running: old rows MUST remain untouched and visible!
    for cyc, exp_status, exp_md, exp_ol in (
        (c_pass, "passed", "# old pass", old_rep_pass["one_liner"]),
        (c_fail, "flagged", "# old fail", old_rep_fail["one_liner"]),
    ):
        row = await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
            cyc["id"],
        )
        assert row["status"] == exp_status
        assert row["prompt_version"] == "cycle-report-v2"
        assert row["version"] == 1
        assert row["markdown"] == exp_md
        assert json.loads(row["report"])["one_liner"] == exp_ol
        assert row["claimed_until"] is not None
        assert json.loads(row["audit"])["patch_state"]["stage"] == "running_write"
        api_live = build_api_report_payload(dict(row))
        assert api_live is not None and api_live["one_liner"] == exp_ol

    # 3) Release-claims on patch running row preserves status='passed' & resets stage
    rel_patch = await release_report_claims(
        conn, [c_pass["id"]], now=now + timedelta(seconds=10)
    )
    assert rel_patch == {"released": 1, "cycle_ids": [c_pass["id"]]}
    row_p_rel = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_pass["id"],
    )
    assert row_p_rel["status"] == "passed"
    assert row_p_rel["prompt_version"] == "cycle-report-v2"
    assert row_p_rel["claimed_until"] is None
    assert json.loads(row_p_rel["audit"])["patch_state"]["stage"] == "pending"
    api_p_rel = build_api_report_payload(dict(row_p_rel))
    assert api_p_rel is not None
    assert api_p_rel["one_liner"] == old_rep_pass["one_liner"]

    # Re-export c_pass via --patch -> succeeds cleanly
    re_tasks = await export_report_tasks(
        conn, 1, cycle_ids=[c_pass["id"]], patch=True, now=now + timedelta(seconds=15)
    )
    assert [t["cycle_id"] for t in re_tasks] == [c_pass["id"]]

    # 4) c_pass happy path: writer passes lint -> old row untouched until audit pass!
    ps_pass = json.loads(
        await conn.fetchval(
            "SELECT audit::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_pass["id"],
        )
    )["patch_state"]
    patched_pass = _valid_report_for_pack(ps_pass["pack"])
    patched_pass["one_liner"] = (
        f"修补后一句话：{ps_pass['pack']['phases'][0]['start_bj']} 放量上攻。"
    )
    patched_pass["patch_notes"] = [
        {
            "location": "one_liner",
            "old": "旧版已通过报告，修补完成前必须持续可见。",
            "new": patched_pass["one_liner"],
            "reason": "补充 v2.1 成交与全家族证据",
        }
    ]
    res_pw = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_pass["id"],
                "task_type": "report_write",
                "model": "patch-writer",
                "response": patched_pass,
            }
        ],
        now=now + timedelta(seconds=20),
    )
    assert res_pw["written"] == 1
    row_p_written = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_pass["id"],
    )
    # Still old v2 report live until auditor approves!
    assert row_p_written["status"] == "passed"
    assert row_p_written["prompt_version"] == "cycle-report-v2"
    assert json.loads(row_p_written["report"])["one_liner"] == old_rep_pass["one_liner"]
    assert json.loads(row_p_written["audit"])["patch_state"]["stage"] == "written"

    # Export patch audit -> contains old report for comparison
    aud_tasks = await export_report_tasks(
        conn,
        2,
        cycle_ids=[c_pass["id"]],
        stage="auto",
        patch=True,
        now=now + timedelta(seconds=25),
    )
    assert len(aud_tasks) == 1
    assert aud_tasks[0]["task_type"] == "report_audit"
    assert aud_tasks[0]["patch"] is True
    assert "## 原报告（修补前，仅用于对照核查）" in aud_tasks[0]["user_prompt"]
    assert old_rep_pass["one_liner"] in aud_tasks[0]["user_prompt"]

    # Release audit claim -> stays 'passed', patch_state reverts to 'written'
    await release_report_claims(conn, [c_pass["id"]], now=now + timedelta(seconds=26))
    assert (
        json.loads(
            await conn.fetchval(
                "SELECT audit::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
                c_pass["id"],
            )
        )["patch_state"]["stage"]
        == "written"
    )
    aud_tasks2 = await export_report_tasks(
        conn,
        2,
        cycle_ids=[c_pass["id"]],
        stage="audit",
        patch=True,
        now=now + timedelta(seconds=27),
    )
    assert len(aud_tasks2) == 1

    # Auditor passes -> promotes patched report to v4!
    res_pa = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_pass["id"],
                "task_type": "report_audit",
                "model": "patch-auditor",
                "response": {"verdict": "pass", "faults": [], "summary": "patch ok"},
            }
        ],
        now=now + timedelta(seconds=30),
    )
    assert res_pa["passed"] == 1
    row_p_done = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_pass["id"],
    )
    assert row_p_done["status"] == "passed"
    assert row_p_done["prompt_version"] == REPORT_PROMPT_VERSION
    assert row_p_done["version"] == 2
    assert row_p_done["writer_model"] == "patch-writer"
    assert row_p_done["auditor_model"] == "patch-auditor"
    assert "## 修补记录" in row_p_done["markdown"]
    assert "patch_state" not in json.loads(row_p_done["audit"])
    api_promoted = build_api_report_payload(dict(row_p_done))
    assert api_promoted is not None
    assert api_promoted["one_liner"] == patched_pass["one_liner"]
    assert api_promoted["patch_notes"] == patched_pass["patch_notes"]

    # 5) c_fail fail/flag path: fails lint twice -> old flagged v2 stays untouched
    bad_patch = _valid_report_for_pack(old_pack)
    bad_patch.pop("patch_notes", None)
    r_f1 = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_fail["id"],
                "task_type": "report_write",
                "model": "patch-writer",
                "response": bad_patch,
            }
        ],
        now=now + timedelta(seconds=35),
    )
    assert r_f1["requeued_rewrite"] == 1
    # Re-export rewrite for c_fail
    rw_tasks = await export_report_tasks(
        conn,
        2,
        cycle_ids=[c_fail["id"]],
        only_incomplete=True,
        patch=True,
        now=now + timedelta(seconds=40),
    )
    assert len(rw_tasks) == 1
    assert "上次复核发现的问题" in rw_tasks[0]["user_prompt"]
    assert "## 原报告（在此基础上修补）" in rw_tasks[0]["user_prompt"]

    r_f2 = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_fail["id"],
                "task_type": "report_write",
                "model": "patch-writer",
                "response": bad_patch,
            }
        ],
        now=now + timedelta(seconds=45),
    )
    assert r_f2["flagged"] == 1

    row_f_after = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1",
        c_fail["id"],
    )
    # Old flagged v2 report is 100% preserved!
    assert row_f_after["status"] == "flagged"
    assert row_f_after["prompt_version"] == "cycle-report-v2"
    assert row_f_after["version"] == 1
    assert row_f_after["markdown"] == "# old fail"
    assert json.loads(row_f_after["report"])["one_liner"] == old_rep_fail["one_liner"]
    aud_f = json.loads(row_f_after["audit"])
    assert aud_f["faults"] == old_audit_fail["faults"]
    assert aud_f["patch_state"]["stage"] == "flagged"
    assert len(aud_f["patch_history"]) == 1
    assert aud_f["patch_history"][0]["outcome"] == "flagged_lint"

    # Patch backlog is now empty (c_pass is v4, c_fail is terminal flagged for v4)
    empty_patch = await export_report_tasks(
        conn, 10, patch=True, now=now + timedelta(seconds=50)
    )
    assert empty_patch == []
    diag = await diagnose_unexported_cycles(
        conn,
        [c_pass["id"], c_fail["id"]],
        only_incomplete=True,
        patch=True,
        now=now + timedelta(seconds=50),
    )
    diag_map = {d["cycle_id"]: d["reason"] for d in diag}
    assert diag_map[c_pass["id"]].startswith("already_upgraded")
    assert diag_map[c_fail["id"]].startswith("patch_terminal")


def test_program_report_helper_schema_and_auditor_routing(monkeypatch):
    """Ops helper routes program_report_ai to auditor model + direct keys."""
    helper = _load_helper_module()
    item = {
        "cycle_id": 77,
        "symbol": "PROG-USDT-SWAP",
        "task_type": PROGRAM_AI_TASK_TYPE,
        "model_role": "auditor",
        "prompt_version": PROGRAM_REPORT_PROMPT_VERSION,
        "system_prompt": "sys",
        "user_prompt": "usr",
    }
    schema, keys = helper._resolve_task_schema_and_keys(item)
    assert keys == ("audit_flags", "synthesis", "hypotheses", "tags")
    assert set(schema["required"]) == {"audit_flags", "synthesis", "hypotheses", "tags"}

    seen_cmds: list[list[str]] = []

    class _FakeProc:
        returncode = 0

        async def communicate(self, _stdin: bytes):
            payload = {
                "audit_flags": [],
                "synthesis": "拉升后回落。",
                "hypotheses": [],
                "tags": {
                    "rise_driver": ["active_chase_buy"],
                    "top_signal": ["abrupt_dump"],
                    "fall_driver": ["voluntary_unwind"],
                    "crowd_pattern": "broad_consensus_long",
                },
            }
            return json.dumps({"result": json.dumps(payload)}).encode("utf-8"), b""

    async def _fake_exec(*cmd, **_kwargs):
        seen_cmds.append(list(cmd))
        return _FakeProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec)
    out, hit = asyncio.run(
        helper.run_one(
            item,
            claude_bin="claude",
            model="claude-opus-5-5",
            auditor_model="claude-sonnet-5-5",
            timeout=30,
            limit_hit=asyncio.Event(),
        )
    )
    assert hit is False and out is not None
    assert out["task_type"] == PROGRAM_AI_TASK_TYPE
    assert out["prompt_version"] == PROGRAM_REPORT_PROMPT_VERSION
    assert out["model"].startswith("claude-sonnet-5-5")
    assert "--model" in seen_cmds[0]
    assert seen_cmds[0][seen_cmds[0].index("--model") + 1] == "claude-sonnet-5-5"

    # Optional program_ai_model override takes precedence
    seen_cmds.clear()
    out2, _ = asyncio.run(
        helper.run_one(
            item,
            claude_bin="claude",
            model="claude-opus-5-5",
            auditor_model="claude-sonnet-5-5",
            program_ai_model="claude-haiku-5-5",
            timeout=30,
            limit_hit=asyncio.Event(),
        )
    )
    assert out2 is not None and out2["model"].startswith("claude-haiku-5-5")
    assert seen_cmds[0][seen_cmds[0].index("--model") + 1] == "claude-haiku-5-5"

    # Check ops script/service wiring for REPORT_PARALLEL and expired-claim startup
    script_txt = SCRIPT_PATH.read_text(encoding="utf-8")
    service_txt = SERVICE_PATH.read_text(encoding="utf-8")
    assert 'REPORT_PARALLEL="${REPORT_PARALLEL:-1}"' in script_txt
    assert '--parallel "$REPORT_PARALLEL"' in script_txt
    assert "--release-claims --expired-only" in script_txt
    assert "REPORT_PARALLEL=1" in service_txt

    # CLI flags and Settings default stay ai
    assert Settings().report_writer_mode == "ai"
    parsed_cli = report_cli_arguments(
        ["--report-export", "2", "--writer-mode", "program", "--expired-only"]
    )
    assert parsed_cli.writer_mode == "program"
    assert parsed_cli.expired_only is True


def test_build_api_report_payload_program_passed_flagged_and_feedback_pending():
    """build_api_report_payload handles program passed, flagged, feedback_pending."""
    now = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    base_row = {
        "version": 2,
        "status": "passed",
        "mode": "full",
        "prompt_version": PROGRAM_REPORT_PROMPT_VERSION,
        "markdown": "# TEST 周期 5 分钟程序报告\n\n## 一句话\n涨 50%。\n",
        "report": {
            "synthesis": "多头主动买盘推动拉升，高位派发后回落。",
            "hypotheses": ["可能存在外部现货配合。"],
            "tags": {
                "rise_driver": ["active_chase_buy"],
                "top_signal": ["distribution_absorption"],
                "fall_driver": ["voluntary_unwind"],
                "crowd_pattern": "broad_consensus_long",
            },
            "audit_flags": [
                {
                    "leg_id": "L2",
                    "issue_type": "hidden_intra_leg_event",
                    "reason": "段内中段出现插针",
                }
            ],
        },
        "audit": {"stage": "code_lint", "verdict": "pass", "faults": []},
        "writer_model": "program-v1",
        "auditor_model": "claude-sonnet-5-5",
        "updated_at": now,
        "user_feedback": None,
    }

    p_pass = build_api_report_payload(base_row, has_archived_v4=True)
    assert p_pass is not None
    assert p_pass["format"] == "program"
    assert p_pass["has_archived_v4"] is True
    assert p_pass["ai_hidden"] is False
    assert p_pass["ai_hidden_notice"] is None
    assert p_pass["synthesis"] == "多头主动买盘推动拉升，高位派发后回落。"
    assert p_pass["hypotheses"] == ["可能存在外部现货配合。"]
    assert p_pass["tags"]["rise_driver"] == ["active_chase_buy"]
    assert "# TEST 周期 5 分钟程序报告" in p_pass["report_md"]
    assert "audit_flags" not in p_pass  # not exposed as user-facing warning

    # Flagged hides ALL AI fields and sets notice, while keeping report_md
    flagged_row = {
        **base_row,
        "status": "flagged",
        "audit": {
            "stage": "code_lint",
            "verdict": "fail",
            "faults": [
                {"category": "tags_mismatch", "location": "tags", "detail": "x"}
            ],
        },
    }
    p_flag = build_api_report_payload(flagged_row, has_archived_v4=False)
    assert p_flag is not None
    assert p_flag["format"] == "program"
    assert p_flag["status"] == "flagged"
    assert p_flag["ai_hidden"] is True
    assert p_flag["ai_hidden_notice"] == PROGRAM_HIDDEN_NOTICE
    assert p_flag["synthesis"] is None
    assert p_flag["hypotheses"] == []
    assert p_flag["tags"] == {
        "rise_driver": [],
        "top_signal": [],
        "fall_driver": [],
        "crowd_pattern": None,
    }
    assert "# TEST 周期 5 分钟程序报告" in p_flag["report_md"]

    # feedback_pending keeps program report visible even if status were pending
    fb_row = {
        **base_row,
        "status": "pending",
        "user_feedback": {
            "note": "修正标签",
            "submitted_at": now.isoformat(),
            "resolved_at": None,
        },
    }
    p_fb = build_api_report_payload(fb_row, has_archived_v4=True)
    assert p_fb is not None
    assert p_fb["feedback_pending"] is True
    assert p_fb["status"] == "passed"
    assert p_fb["synthesis"] == base_row["report"]["synthesis"]


async def _write_5m_bars(
    conn,
    symbol: str,
    start: datetime,
    hours_before: int = 2,
    hours_after: int = 10,
    *,
    positive_delta: bool = True,
) -> None:
    m5 = timedelta(minutes=5)
    rows = []
    px = 1.0
    for idx in range(-hours_before * 12, hours_after * 12):
        ts = start + idx * m5
        if idx < 0:
            nxt = 1.0
            vol = 100_000.0
            delta = 10_000.0
        elif idx < 5 * 12:
            nxt = 1.0 + (idx + 1) * (0.6 / (5 * 12))
            vol = 300_000.0
            delta = 90_000.0 if positive_delta else -90_000.0
        else:
            nxt = max(1.05, 1.6 - (idx - 5 * 12 + 1) * (0.5 / (5 * 12)))
            vol = 220_000.0
            delta = -60_000.0
        hi = max(px, nxt) * 1.004
        lo = min(px, nxt) * 0.996
        oi = 10_000_000.0 + max(0, idx) * 20_000.0
        rows.append(
            (
                symbol,
                ts,
                px,
                hi,
                lo,
                nxt,
                vol / nxt,
                vol,
                (vol + delta) / 2.0,
                (vol - delta) / 2.0,
                delta,
                120,
                vol / 120.0,
                "VALID",
                oi,
                oi * nxt,
                "VALID",
                0.0001,
                8,
                "VALID",
                5.0,
                5.0,
                1.0,
                9.0,
                nxt * 1.0005,
                nxt,
                "VALID",
                1.1,
                "VALID",
                1.3,
                "VALID",
                1.2,
                "VALID",
                0.0,
                0.0,
                0,
                0,
                0,
                0.0,
                "NONE_OBSERVED",
                50_000.0,
                50_000.0,
                40_000.0,
                40_000.0,
                120_000.0,
                120_000.0,
                0.05,
                0.05,
                2.0,
                4.0,
                0,
                0,
                "VALID",
                "NO_SPOT_PAIR",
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
            basis_mark_index_bps_min, basis_mark_index_bps_max,
            mark_close, index_close, basis_status,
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
            spot_status
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
            $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27,
            $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
            $41, $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54
        )
        """,
        rows,
    )


@pytest.mark.asyncio
async def test_program_mode_archive_restore_cap_claims_feedback_bounds_and_api(rep_db):
    """End-to-end DB test for doc 92 program-mode wiring, archive, cap, claims, API."""
    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 72 * HOUR
    now = t0 + 16 * HOUR

    s1 = f"PG1-{uuid4().hex[:6]}-USDT-SWAP"
    s2 = f"PG2-{uuid4().hex[:6]}-USDT-SWAP"
    s3 = f"PG3-{uuid4().hex[:6]}-USDT-SWAP"
    s_open = f"PGOP-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s1, s2, s3, s_open])

    for sym, pos_d in ((s1, False), (s2, True), (s3, True), (s_open, True)):
        await _write_hourly_rows(conn, sym, t0, range(-12, 16))
        await _write_5m_bars(conn, sym, t0, hours_after=16, positive_delta=pos_d)

    c1 = await _insert_reviewed_cycle(conn, s1, start_at=t0)
    c2 = await _insert_reviewed_cycle(conn, s2, start_at=t0 + HOUR)
    c3 = await _insert_reviewed_cycle(conn, s3, start_at=t0 + 2 * HOUR)
    c_open_id = await conn.fetchval(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status, start_at, start_price,
            trigger_at, extreme_at, extreme_price, end_at, move_pct,
            hours_up, evaluated_at, copied_through, sources
        ) VALUES (
            $1, 'up', 'fast', 'open', $2, 1.0, $3, $4, 1.6, NULL, 0.6,
            5.0, $4, $5, ARRAY['detector']::text[]
        ) RETURNING id
        """,
        s_open,
        t0,
        t0 + HOUR,
        t0 + 5 * HOUR,
        now,
    )

    # Seed existing v4 passed reports on c1 and c2 with OLD created_at (10 days ago)
    old_ts = now - timedelta(days=10)
    old_v4_pack = {"mode": "full", "phases": [], "data_quality": ["full_1m"]}
    old_v4_rep = {
        "one_liner": "旧版 v4 一句话总结",
        "phases": [],
        "anomalies": [],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "hypotheses": [],
        "watch": [],
        "data_gaps_note": "",
    }
    old_v4_audit = {"stage": "claude_auditor", "verdict": "pass", "faults": []}
    for cid in (c1["id"], c2["id"]):
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reports (
                cycle_id, version, status, mode, pack, report, markdown, audit,
                writer_model, auditor_model, prompt_version, last_cycle_status,
                created_at, updated_at
            ) VALUES (
                $1, 1, 'passed', 'full', $2::jsonb, $3::jsonb, $4, $5::jsonb,
                'claude-opus-5-5', 'claude-sonnet-5-5', $6, 'complete', $7, $7
            )
            """,
            cid,
            json.dumps(old_v4_pack, ensure_ascii=False),
            json.dumps(old_v4_rep, ensure_ascii=False),
            "# old v4 markdown",
            json.dumps(old_v4_audit, ensure_ascii=False),
            REPORT_PROMPT_VERSION,
            old_ts,
        )

    # 1) Default ai mode unchanged: backlog_enabled=False returns []
    assert await export_report_tasks(conn, 5, backlog_enabled=False, now=now) == []

    # 2) Step 2 (program mode, backlog_enabled=False): picks up brand-new c3 only!
    #    Existing v4 c1/c2 wait for backlog_enabled=True; open cycle excluded.
    step2 = await export_report_tasks(
        conn, 5, writer_mode="program", backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in step2] == [c3["id"]]
    assert step2[0]["task_type"] == PROGRAM_AI_TASK_TYPE
    assert step2[0]["model_role"] == "auditor"
    assert step2[0]["prompt_version"] == PROGRAM_REPORT_PROMPT_VERSION
    assert (
        await export_report_tasks(
            conn, 5, cycle_ids=[c_open_id], writer_mode="program", now=now
        )
        == []
    )

    # 3) Targeted canary on existing v4 c1 with --pending-only: INCLUDED!
    #    Staged non-destructively so live v4 columns stay untouched while running.
    t_c1 = await export_report_tasks(
        conn,
        2,
        cycle_ids=[c1["id"]],
        only_incomplete=True,
        writer_mode="program",
        backlog_enabled=False,
        now=now,
    )
    assert [t["cycle_id"] for t in t_c1] == [c1["id"]]
    c1_running = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    assert c1_running["status"] == "passed"
    assert c1_running["prompt_version"] == REPORT_PROMPT_VERSION
    assert c1_running["markdown"] == "# old v4 markdown"
    assert json.loads(c1_running["report"])["one_liner"] == "旧版 v4 一句话总结"
    assert json.loads(c1_running["audit"])["program_stage"]["stage"] == "running"

    # 4) Tempfail (rate limit) releases claim without consuming attempts or rewrite
    res_tf = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "error": (
                    "claude_error(rc=1): You've hit your 5-hour limit "
                    "· resets 12pm (UTC)"
                ),
                "response": None,
            }
        ],
        now=now + timedelta(minutes=1),
    )
    assert res_tf["tempfail"] == 1
    c1_after_tf = await conn.fetchrow(
        "SELECT status, claimed_until, audit FROM bn.library_cycle_reports "
        "WHERE cycle_id = $1",
        c1["id"],
    )
    assert c1_after_tf["status"] == "passed"
    assert c1_after_tf["claimed_until"] is None
    ps_tf = json.loads(c1_after_tf["audit"])["program_stage"]
    assert ps_tf["attempts"] == 0 and ps_tf["rewrite_count"] == 0

    # Re-export c1 -> transport timeout increments attempts (not rewrite_count)
    await export_report_tasks(
        conn,
        2,
        cycle_ids=[c1["id"]],
        writer_mode="program",
        now=now + timedelta(minutes=2),
    )
    res_err = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "error": "TimeoutError: claude -p exceeded 600s",
                "response": None,
            }
        ],
        now=now + timedelta(minutes=3),
    )
    assert res_err["failed"] == 0
    ps_err = json.loads(
        await conn.fetchval(
            "SELECT audit::text FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c1["id"],
        )
    )["program_stage"]
    assert ps_err["attempts"] == 1 and ps_err["rewrite_count"] == 0

    # 5) Code lint fails on invalid tag (c1 negative rise delta -> invalid)
    await export_report_tasks(
        conn,
        2,
        cycle_ids=[c1["id"]],
        writer_mode="program",
        now=now + timedelta(minutes=10),
    )
    bad_ai = {
        "audit_flags": [],
        "synthesis": "上涨期间多头主导拉升，随后见顶回落。",
        "hypotheses": ["合约数据外可能有现货配合。"],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    res_bad = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": bad_ai,
            }
        ],
        now=now + timedelta(minutes=11),
    )
    assert res_bad["requeued_rewrite"] == 1
    # Live v4 STILL intact during lint retry!
    assert (
        await conn.fetchval(
            "SELECT prompt_version FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c1["id"],
        )
        == REPORT_PROMPT_VERSION
    )

    # Re-export lint retry includes fault list
    t_rw = await export_report_tasks(
        conn,
        2,
        cycle_ids=[c1["id"]],
        only_incomplete=True,
        writer_mode="program",
        now=now + timedelta(minutes=12),
    )
    assert len(t_rw) == 1
    assert "上次自动核对未通过项" in t_rw[0]["user_prompt"]
    assert "active_chase_buy" in t_rw[0]["user_prompt"]

    # Valid AI response WITH non-empty audit_flags -> passed + archives v4
    good_ai = {
        "audit_flags": [
            {
                "leg_id": "L1",
                "issue_type": "hidden_intra_leg_event",
                "reason": "段内中段成交略有放大",
            }
        ],
        "synthesis": "上涨期间合约主动净买为负，随后见顶回落并伴随减仓。",
        "hypotheses": ["可能由外部现货推动，本系统无币安现货数据。"],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    t_commit = now + timedelta(minutes=13)
    res_ok = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": good_ai,
            }
        ],
        now=t_commit,
    )
    assert res_ok["passed"] == 1

    c1_prog = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    assert c1_prog["status"] == "passed"
    assert c1_prog["prompt_version"] == PROGRAM_REPORT_PROMPT_VERSION
    assert c1_prog["version"] == 2
    assert c1_prog["generated_at"] == t_commit
    c1_aud = json.loads(c1_prog["audit"])
    assert c1_aud["program_rev"] == "program-v1.2"
    assert c1_aud["ai_audit_flags_count"] == 1
    assert c1_aud["ai_audit_issue_counts"] == {"hidden_intra_leg_event": 1}
    assert "program_stage" not in c1_aud
    assert "lint_ctx" in json.loads(c1_prog["pack"])

    # Archive table has exact full v4 row (without program_stage)
    arch_rows = await conn.fetch(
        "SELECT * FROM bn.library_cycle_reports_v4_archive WHERE cycle_id = $1",
        c1["id"],
    )
    assert len(arch_rows) == 1
    assert arch_rows[0]["prompt_version"] == REPORT_PROMPT_VERSION
    assert arch_rows[0]["version"] == 1
    assert arch_rows[0]["markdown"] == "# old v4 markdown"
    assert "program_stage" not in json.loads(arch_rows[0]["audit"])

    # --pending-only now skips c1 (program-v1 + passed), and ELIGIBLE_AUDIT_SQL skips it
    assert (
        await export_report_tasks(
            conn,
            2,
            cycle_ids=[c1["id"]],
            only_incomplete=True,
            writer_mode="program",
            now=t_commit + timedelta(minutes=1),
        )
        == []
    )
    assert (
        await export_report_tasks(
            conn,
            5,
            stage="audit",
            writer_mode="ai",
            now=t_commit + timedelta(minutes=1),
        )
        == []
    )

    # 6) Rollback SQL safety guard refuses to drop non-empty archive table!
    rb_sql = (
        REPO_ROOT / "scripts" / "rollback_library_cycle_reports_v4_archive.sql"
    ).read_text(encoding="utf-8")
    rb_body = rb_sql.replace("BEGIN;", "").replace("COMMIT;", "")
    with pytest.raises(asyncpg.RaiseError, match="Refusing to drop non-empty"):
        async with conn.transaction():
            await conn.execute(rb_body)

    # 7) Restore script round-trip + archive idempotency on re-upgrade
    rest = await restore_v4_reports(conn, cycle_ids=[c1["id"]])
    assert rest["restored"] == 1 and rest["cycle_ids"] == [c1["id"]]
    c1_restored = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    assert c1_restored["prompt_version"] == REPORT_PROMPT_VERSION
    assert c1_restored["version"] == 1
    assert c1_restored["markdown"] == "# old v4 markdown"
    assert c1_restored["created_at"] == old_ts
    assert c1_restored["updated_at"] == old_ts
    assert c1_restored["generated_at"] is None

    # Re-upgrade restored c1 -> ON CONFLICT DO NOTHING keeps exactly 1 archive row
    await export_report_tasks(
        conn,
        2,
        cycle_ids=[c1["id"]],
        writer_mode="program",
        now=t_commit + timedelta(minutes=2),
    )
    res_reup = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": good_ai,
            }
        ],
        now=t_commit + timedelta(minutes=3),
    )
    assert res_reup["passed"] == 1
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reports_v4_archive "
            "WHERE cycle_id = $1",
            c1["id"],
        )
        == 1
    )

    # 8) Flagged path on c3 (fails lint twice -> flagged, API hides AI fields)
    bad_c3 = {
        "audit_flags": [],
        "synthesis": "拉升后在 99-99 99:99 见顶，涨幅 99999%。",
        "hypotheses": [],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c3["id"],
                    "task_type": PROGRAM_AI_TASK_TYPE,
                    "response": bad_c3,
                }
            ],
            now=t_commit + timedelta(minutes=4),
        )
    )["requeued_rewrite"] == 1
    await export_report_tasks(
        conn,
        2,
        cycle_ids=[c3["id"]],
        writer_mode="program",
        now=t_commit + timedelta(minutes=5),
    )
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c3["id"],
                    "task_type": PROGRAM_AI_TASK_TYPE,
                    "response": bad_c3,
                }
            ],
            now=t_commit + timedelta(minutes=6),
        )
    )["flagged"] == 1
    # Brand-new c3 had no v4 report, so archive table has no row for c3
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reports_v4_archive "
            "WHERE cycle_id = $1",
            c3["id"],
        )
        == 0
    )

    # 9) HTTP API routes: program passed + archived v4 endpoint + program flagged
    app_bn = FastAPI()
    app_bn.state.settings = SimpleNamespace(venue="binance")
    app_bn.include_router(library_cycles_router)
    app_bn.dependency_overrides[get_db] = lambda: conn
    app_bn.dependency_overrides[get_redis] = lambda: None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_bn), base_url="http://test"
    ) as cli:
        r_c1 = await cli.get(f"/library/cycles/{c1['id']}")
        assert r_c1.status_code == 200
        d1 = r_c1.json()["deep_report"]
        assert d1["format"] == "program"
        assert d1["has_archived_v4"] is True
        assert d1["synthesis"] == good_ai["synthesis"]
        assert d1["report_md"]

        r_arch = await cli.get(f"/library/cycles/{c1['id']}/archived-report")
        assert r_arch.status_code == 200
        arch_json = r_arch.json()
        assert arch_json["format"] == "ai"
        assert arch_json["one_liner"] == "旧版 v4 一句话总结"
        assert arch_json["archived_at"] is not None

        r_c3 = await cli.get(f"/library/cycles/{c3['id']}")
        assert r_c3.status_code == 200
        d3 = r_c3.json()["deep_report"]
        assert d3["format"] == "program"
        assert d3["status"] == "flagged"
        assert d3["ai_hidden"] is True
        assert d3["ai_hidden_notice"] == PROGRAM_HIDDEN_NOTICE
        assert d3["synthesis"] is None
        assert d3["tags"]["rise_driver"] == []
        assert d3["report_md"]
        r_c3_arch = await cli.get(f"/library/cycles/{c3['id']}/archived-report")
        assert r_c3_arch.status_code == 404

    # 10) Daily cap on pre-existing rows: 2 generated in 24h -> cap=2 blocks c2!
    t_cap = t_commit + timedelta(minutes=10)
    assert (
        await export_report_tasks(
            conn,
            5,
            writer_mode="program",
            backlog_enabled=True,
            daily_cap=2,
            now=t_cap,
        )
        == []
    )
    # Raising daily_cap=3 picks up existing v4 c2!
    t_c2 = await export_report_tasks(
        conn,
        5,
        writer_mode="program",
        backlog_enabled=True,
        daily_cap=3,
        now=t_cap,
    )
    assert [t["cycle_id"] for t in t_c2] == [c2["id"]]

    # 11) Expired-claim auto-recovery & release_report_claims(expired_only=True)
    #     Fresh lease on c2 is untouched by expired_only=True
    rel_none = await release_report_claims(
        conn, expired_only=True, now=t_cap + timedelta(minutes=5)
    )
    assert rel_none["released"] == 0
    #     After lease expires (35m later), export auto-reclaims c2 cleanly
    t_exp = t_cap + timedelta(minutes=35)
    t_c2_reclaimed = await export_report_tasks(
        conn,
        5,
        writer_mode="program",
        backlog_enabled=True,
        daily_cap=3,
        now=t_exp,
    )
    assert [t["cycle_id"] for t in t_c2_reclaimed] == [c2["id"]]
    #     Also verify expired normal status='running' row auto-reclaims cleanly
    await conn.execute(
        "UPDATE bn.library_cycle_reports "
        "SET status = 'running', claimed_until = $2, "
        "    audit = jsonb_set("
        "        coalesce(audit, '{}'::jsonb), "
        "        '{prior_status}', '\"pending\"'::jsonb"
        "    ) "
        "WHERE cycle_id = $1",
        c3["id"],
        t_exp - timedelta(minutes=5),
    )
    rel_exp = await release_report_claims(conn, expired_only=True, now=t_exp)
    assert c3["id"] in rel_exp["cycle_ids"]
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c3["id"],
        )
        == "pending"
    )
    # Restore c3 back to flagged so Step 12 tests c1 feedback/bounds in isolation
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET status = 'flagged' WHERE cycle_id = $1",
        c3["id"],
    )

    # 12) Feedback (报告有问题) AI-only re-run + history + boundary invalidation
    orig_c1_md = await conn.fetchval(
        "SELECT markdown FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    fb_res = await submit_report_feedback(
        conn, c1["id"], "请补充高位派发原因", now=t_exp + timedelta(minutes=1)
    )
    assert fb_res is not None
    # Live c1 program report remains visible with feedback_pending=True!
    c1_fb_row = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    assert c1_fb_row["status"] == "passed"
    assert build_api_report_payload(dict(c1_fb_row))["feedback_pending"] is True

    # Export feedback task reuses stored report_md (AI-only re-run)
    fb_tasks = await export_report_tasks(
        conn,
        2,
        writer_mode="program",
        backlog_enabled=False,
        now=t_exp + timedelta(minutes=2),
    )
    assert [t["cycle_id"] for t in fb_tasks] == [c1["id"]]
    assert "请补充高位派发原因" in fb_tasks[0]["user_prompt"]
    assert orig_c1_md.strip() in fb_tasks[0]["user_prompt"]

    res_fb_ok = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": good_ai,
            }
        ],
        now=t_exp + timedelta(minutes=3),
    )
    assert res_fb_ok["passed"] == 1
    c1_fb_done = await conn.fetchrow(
        "SELECT audit FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
    )
    hist = json.loads(c1_fb_done["audit"]).get("feedback_history") or []
    assert len(hist) == 1 and hist[0]["note"] == "请补充高位派发原因"
    # program-v1 row was NEVER archived into v4_archive!
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM bn.library_cycle_reports_v4_archive "
            "WHERE cycle_id = $1 AND prompt_version = 'program-v1'",
            c1["id"],
        )
        == 0
    )

    # Boundary invalidation (adjust / merge_next) forces full regeneration
    await _invalidate_cycle_report_on_bounds_change(
        conn, c1["id"], now=t_exp + timedelta(minutes=4)
    )
    inv_tasks = await export_report_tasks(
        conn,
        2,
        writer_mode="program",
        backlog_enabled=False,
        now=t_exp + timedelta(minutes=5),
    )
    assert [t["cycle_id"] for t in inv_tasks] == [c1["id"]]


@pytest.mark.asyncio
async def test_bounds_invalidation_preserves_live_report_and_ai_mode(rep_db):
    """Unchanged bounds leave report untouched; changed bounds keep live/ai intact."""
    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 96 * HOUR
    now = t0 + 220 * HOUR
    sym = f"BNDI-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(sym)

    await _write_hourly_rows(conn, sym, t0, range(-24, 24))
    await _write_5m_bars(conn, sym, t0, hours_after=16, positive_delta=True)
    cyc = await _insert_reviewed_cycle(conn, sym, start_at=t0)

    # Pure unit checks for _cycle_bounds_changed
    assert _cycle_bounds_changed(cyc, dict(cyc)) is False
    assert _cycle_bounds_changed(cyc, {**cyc, "end_at": cyc["end_at"] + HOUR}) is True
    assert _cycle_bounds_changed(cyc, {**cyc, "extreme_price": 1.75}) is True

    old_ts = now - timedelta(days=3)
    v4_pack = {"mode": "full", "phases": [], "data_quality": ["full_1m"]}
    v4_rep = {
        "one_liner": "边界未变前仍展示的旧报告",
        "phases": [],
        "anomalies": [],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "hypotheses": [],
        "watch": [],
        "data_gaps_note": "",
    }
    v4_audit = {"stage": "claude_auditor", "verdict": "pass", "faults": []}
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version, attempts,
            rewrite_count, last_cycle_extreme_price, last_cycle_low_price,
            last_cycle_status, created_at, updated_at
        ) VALUES (
            $1, 1, 'passed', 'full', $2::jsonb, $3::jsonb, '# v4 live',
            $4::jsonb, 'claude-opus-5-5', 'claude-sonnet-5-5', $5, 1,
            0, $6, $7, 'complete', $8, $8
        )
        """,
        cyc["id"],
        json.dumps(v4_pack, ensure_ascii=False),
        json.dumps(v4_rep, ensure_ascii=False),
        json.dumps(v4_audit, ensure_ascii=False),
        REPORT_PROMPT_VERSION,
        float(cyc["extreme_price"]),
        float(cyc["low_price"]),
        old_ts,
    )

    # 1) Unchanged bounds -> _apply_bounds_and_recompute leaves report untouched
    same_bounds = {
        "start_at": cyc["start_at"].isoformat(),
        "start_price": float(cyc["start_price"]),
        "extreme_at": cyc["extreme_at"].isoformat(),
        "extreme_price": float(cyc["extreme_price"]),
        "low_at": cyc["low_at"].isoformat(),
        "low_price": float(cyc["low_price"]),
        "end_at": cyc["end_at"].isoformat(),
    }
    await _apply_bounds_and_recompute(
        conn, cyc, same_bounds, now, venue="binance", reset_analysis=False
    )
    row_same = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", cyc["id"]
    )
    assert row_same["status"] == "passed"
    assert row_same["attempts"] == 1
    assert row_same["rewrite_count"] == 0
    assert row_same["claimed_until"] is None
    assert row_same["updated_at"] == old_ts
    assert "boundary_invalidated_at" not in json.loads(row_same["audit"])

    # 2) Changed bounds (end_at/low_at +1h, same prices) -> sets ONLY
    #    audit.boundary_invalidated_at; live report stays visible; ai mode unchanged
    shifted_bounds = {
        **same_bounds,
        "low_at": (cyc["low_at"] + HOUR).isoformat(),
        "end_at": (cyc["end_at"] + HOUR).isoformat(),
    }
    await _apply_bounds_and_recompute(
        conn, cyc, shifted_bounds, now, venue="binance", reset_analysis=False
    )
    row_changed = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", cyc["id"]
    )
    assert row_changed["status"] == "passed"
    assert row_changed["attempts"] == 1
    assert row_changed["rewrite_count"] == 0
    assert row_changed["claimed_until"] is None
    assert row_changed["updated_at"] == old_ts
    assert row_changed["last_cycle_status"] == "complete"
    aud_changed = json.loads(row_changed["audit"])
    assert aud_changed["boundary_invalidated_at"] == now.isoformat()
    assert aud_changed["verdict"] == "pass"

    # Live report still served by build_api_report_payload and HTTP API
    api_payload = build_api_report_payload(dict(row_changed))
    assert api_payload is not None
    assert api_payload["one_liner"] == "边界未变前仍展示的旧报告"

    app_bn = FastAPI()
    app_bn.state.settings = SimpleNamespace(venue="binance")
    app_bn.include_router(library_cycles_router)
    app_bn.dependency_overrides[get_db] = lambda: conn
    app_bn.dependency_overrides[get_redis] = lambda: None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_bn), base_url="http://test"
    ) as cli:
        resp = await cli.get(f"/library/cycles/{cyc['id']}")
        assert resp.status_code == 200
        assert resp.json()["deep_report"]["one_liner"] == "边界未变前仍展示的旧报告"

    # Default ai mode export unchanged vs main (does NOT re-export passed complete row)
    assert (
        await export_report_tasks(
            conn, 5, writer_mode="ai", backlog_enabled=True, now=now
        )
        == []
    )
    # Program mode picks up boundary-stale cycle automatically
    prog_tasks = await export_report_tasks(
        conn, 5, writer_mode="program", backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in prog_tasks] == [cyc["id"]]

    # 3) merge_next reopen sets last_cycle_status='open' + boundary_invalidated_at
    #    without altering status, attempts, rewrite_count, or claimed_until
    await _invalidate_cycle_report_on_bounds_change(
        conn, cyc["id"], now=now + HOUR, reopen=True
    )
    row_reopen = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", cyc["id"]
    )
    assert row_reopen["status"] == "passed"
    assert row_reopen["attempts"] == 1
    assert row_reopen["rewrite_count"] == 0
    assert row_reopen["last_cycle_status"] == "open"
    assert row_reopen["claimed_until"] is not None  # untouched from program export


@pytest.mark.asyncio
async def test_program_mode_fails_closed_when_v4_archive_table_missing(rep_db, caplog):
    """Program export & apply log + skip with zero row changes if archive missing."""
    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 120 * HOUR
    now = t0 + 16 * HOUR
    s_v4 = f"NOARC1-{uuid4().hex[:6]}-USDT-SWAP"
    s_new = f"NOARC2-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s_v4, s_new])

    for sym in (s_v4, s_new):
        await _write_hourly_rows(conn, sym, t0, range(-12, 16))
        await _write_5m_bars(conn, sym, t0, hours_after=16, positive_delta=True)

    c_v4 = await _insert_reviewed_cycle(conn, s_v4, start_at=t0)
    c_new = await _insert_reviewed_cycle(conn, s_new, start_at=t0 + HOUR)

    # Seed an existing v4 row with an in-flight program_stage ready to apply
    staged_audit = {
        "stage": "claude_auditor",
        "verdict": "pass",
        "faults": [],
        "program_stage": {
            "stage": "running",
            "target_prompt_version": PROGRAM_REPORT_PROMPT_VERSION,
            "mode": "full",
            "ai_input": {"cycle_id": c_v4["id"], "overview": {"rise": {}}},
            "report_md": "# staged md\n",
            "lint_ctx": {"overview": {"rise": None, "fall": None}, "top_check": {}},
            "rewrite_count": 0,
            "attempts": 0,
            "last_faults": [],
        },
    }
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version, last_cycle_status,
            created_at, updated_at
        ) VALUES (
            $1, 1, 'passed', 'full', '{}'::jsonb, '{"one_liner":"v4"}'::jsonb,
            '# old v4', $2::jsonb, 'claude-opus-5-5', 'claude-sonnet-5-5',
            $3, 'complete', $4, $4
        )
        """,
        c_v4["id"],
        json.dumps(staged_audit, ensure_ascii=False),
        REPORT_PROMPT_VERSION,
        now - timedelta(days=2),
    )

    mig_sql = (
        REPO_ROOT / "scripts" / "migrate_library_cycle_reports_v4_archive.sql"
    ).read_text(encoding="utf-8")
    try:
        await conn.execute("DROP TABLE IF EXISTS bn.library_cycle_reports_v4_archive")
        await conn.execute(
            "DROP TABLE IF EXISTS public.library_cycle_reports_v4_archive"
        )

        with caplog.at_level(logging.ERROR, logger="backend.library.cycle_reports"):
            exported = await export_report_tasks(
                conn, 5, writer_mode="program", backlog_enabled=True, now=now
            )
            assert exported == []

            diag = await diagnose_unexported_cycles(
                conn, [c_v4["id"], c_new["id"]], writer_mode="program", now=now
            )
            assert all(d["reason"] == "missing_v4_archive_table" for d in diag)

            # No row created for c_new and c_v4 untouched
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM bn.library_cycle_reports WHERE cycle_id = $1",
                    c_new["id"],
                )
                == 0
            )
            assert (
                await conn.fetchval(
                    "SELECT claimed_until FROM bn.library_cycle_reports "
                    "WHERE cycle_id = $1",
                    c_v4["id"],
                )
                is None
            )

            # Apply also refuses (skipped, zero DB changes, never commits program-v1)
            res = await apply_report_responses(
                conn,
                [
                    {
                        "cycle_id": c_v4["id"],
                        "task_type": PROGRAM_AI_TASK_TYPE,
                        "model": "claude-sonnet-5-5",
                        "response": {
                            "audit_flags": [],
                            "synthesis": "拉升后回落。",
                            "hypotheses": [],
                            "tags": {
                                "rise_driver": ["spot_or_external_led"],
                                "top_signal": ["abrupt_dump"],
                                "fall_driver": ["voluntary_unwind"],
                                "crowd_pattern": "broad_consensus_long",
                            },
                        },
                    }
                ],
                now=now,
            )
            assert res["skipped"] == 1
            assert res["passed"] == 0
            assert res["details"][0]["action"] == "missing_v4_archive_table"

        assert any(
            "library_cycle_reports_v4_archive" in rec.message for rec in caplog.records
        )
        row_after = await conn.fetchrow(
            "SELECT status, prompt_version, markdown FROM bn.library_cycle_reports "
            "WHERE cycle_id = $1",
            c_v4["id"],
        )
        assert row_after["status"] == "passed"
        assert row_after["prompt_version"] == REPORT_PROMPT_VERSION
        assert row_after["markdown"] == "# old v4"
    finally:
        await conn.execute(mig_sql)


@pytest.mark.asyncio
async def test_ai_mode_skips_program_v1_export_patch_apply_and_diagnose(rep_db):
    """ai mode never exports, patches, or overwrites prompt_version='program-v1'."""
    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 144 * HOUR
    now = t0 + 16 * HOUR
    s1 = f"SKIP1-{uuid4().hex[:6]}-USDT-SWAP"
    s2 = f"SKIP2-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s1, s2])

    for sym in (s1, s2):
        await _write_hourly_rows(conn, sym, t0, range(-12, 16))
        await _write_5m_bars(conn, sym, t0, hours_after=16, positive_delta=True)

    c1 = await _insert_reviewed_cycle(conn, s1, start_at=t0)
    c2 = await _insert_reviewed_cycle(conn, s2, start_at=t0 + HOUR)

    prog_pack = {
        "ai_input": {"cycle_id": c1["id"], "overview": {"rise": {}}},
        "lint_ctx": {"overview": {"rise": None, "fall": None}, "top_check": {}},
    }
    prog_rep = {
        "synthesis": "5 分钟程序报告综合判断。",
        "hypotheses": ["外部现货可能参与。"],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "audit_flags": [],
    }
    prog_audit = {
        "stage": "code_lint",
        "verdict": "pass",
        "faults": [],
        "patch_state": {
            "stage": "written",
            "target_prompt_version": REPORT_PROMPT_VERSION,
        },
    }
    # c1: program-v1 with changed last_cycle_extreme_price, last_cycle_status='open',
    #     and open user feedback (报告有问题)
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version,
            last_cycle_extreme_price, last_cycle_low_price, last_cycle_status,
            created_at, updated_at, generated_at
        ) VALUES (
            $1, 2, 'passed', 'full', $2::jsonb, $3::jsonb,
            '# program v1 md', $4::jsonb, 'program-v1', 'claude-sonnet-5-5',
            $5, 9.99, 0.01, 'open', $6, $6, $6
        )
        """,
        c1["id"],
        json.dumps(prog_pack, ensure_ascii=False),
        json.dumps(prog_rep, ensure_ascii=False),
        json.dumps(prog_audit, ensure_ascii=False),
        PROGRAM_REPORT_PROMPT_VERSION,
        now - HOUR,
    )
    await submit_report_feedback(conn, c1["id"], "综合判断需细化", now=now)

    # c2: program-v1 passed complete row (checks patch write/audit + targeted ai export)
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version,
            last_cycle_extreme_price, last_cycle_low_price, last_cycle_status,
            created_at, updated_at, generated_at
        ) VALUES (
            $1, 2, 'passed', 'full', $2::jsonb, $3::jsonb,
            '# program v1 c2', $4::jsonb, 'program-v1', 'claude-sonnet-5-5',
            $5, $6, $7, 'complete', $8, $8, $8
        )
        """,
        c2["id"],
        json.dumps(prog_pack, ensure_ascii=False),
        json.dumps(prog_rep, ensure_ascii=False),
        json.dumps(prog_audit, ensure_ascii=False),
        PROGRAM_REPORT_PROMPT_VERSION,
        float(c2["extreme_price"]),
        float(c2["low_price"]),
        now - HOUR,
    )

    c1_before = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
        )
    )
    c2_before = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c2["id"]
        )
    )

    # 1) All ai-mode exports skip both program-v1 rows (write, backlog, targeted, patch)
    assert (
        await export_report_tasks(
            conn, 10, writer_mode="ai", backlog_enabled=True, now=now
        )
        == []
    )
    assert (
        await export_report_tasks(
            conn,
            10,
            cycle_ids=[c1["id"], c2["id"]],
            only_incomplete=False,
            writer_mode="ai",
            backlog_enabled=True,
            now=now,
        )
        == []
    )
    assert (
        await export_report_tasks(
            conn,
            10,
            cycle_ids=[c1["id"], c2["id"]],
            only_incomplete=True,
            writer_mode="ai",
            backlog_enabled=True,
            now=now,
        )
        == []
    )
    assert (
        await export_report_tasks(conn, 10, stage="audit", writer_mode="ai", now=now)
        == []
    )
    assert (
        await export_report_tasks(conn, 10, patch=True, writer_mode="ai", now=now) == []
    )
    assert (
        await export_report_tasks(
            conn,
            10,
            cycle_ids=[c1["id"], c2["id"]],
            patch=True,
            writer_mode="ai",
            now=now,
        )
        == []
    )

    # Diagnose in ai mode (and patch mode) explains program-v1 waits for program mode
    diag_ai = await diagnose_unexported_cycles(
        conn, [c1["id"], c2["id"]], writer_mode="ai", now=now
    )
    assert all(d["reason"] == "program_v1_waits_for_program_mode" for d in diag_ai)
    diag_patch = await diagnose_unexported_cycles(
        conn, [c2["id"]], patch=True, writer_mode="ai", now=now
    )
    assert diag_patch == [
        {"cycle_id": c2["id"], "reason": "program_v1_waits_for_program_mode"}
    ]

    # 2) Stray ai-mode v4 write/audit/patch responses for program-v1 rows are skipped
    stray_res = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c1["id"],
                "task_type": "report_write",
                "response": {"one_liner": "stray v4"},
            },
            {
                "cycle_id": c1["id"],
                "task_type": "report_audit",
                "response": {"verdict": "pass", "faults": [], "summary": "ok"},
            },
            {
                "cycle_id": c2["id"],
                "task_type": "report_write",
                "patch": True,
                "response": {"one_liner": "stray patch"},
            },
            {
                "cycle_id": c2["id"],
                "task_type": "report_audit",
                "patch": True,
                "response": {"verdict": "pass", "faults": [], "summary": "ok"},
            },
        ],
        now=now + timedelta(minutes=1),
    )
    assert stray_res["skipped"] == 4
    assert stray_res["written"] == 0
    assert stray_res["passed"] == 0
    assert all(d["action"] == "skipped_program_v1" for d in stray_res["details"])

    # Both rows completely untouched; c1 open feedback remains pending & report visible
    c1_after = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c1["id"]
        )
    )
    c2_after = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c2["id"]
        )
    )
    assert c1_after == c1_before
    assert c2_after == c2_before
    c1_payload = build_api_report_payload(c1_after)
    assert c1_payload is not None
    assert c1_payload["format"] == "program"
    assert c1_payload["feedback_pending"] is True
    assert c1_payload["synthesis"] == prog_rep["synthesis"]

    # 3) Program mode still picks up c1 (open feedback / stale open) cleanly
    prog_tasks = await export_report_tasks(
        conn, 5, writer_mode="program", backlog_enabled=False, now=now
    )
    assert [t["cycle_id"] for t in prog_tasks] == [c1["id"]]
    assert prog_tasks[0]["task_type"] == PROGRAM_AI_TASK_TYPE


async def test_program_stale_open_commit_cooldown_quota_and_cycle_534_recovery(rep_db):
    """Regression: stale-open sync, 6h cooldown, generation quota, and 534 cleanup."""
    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 220 * HOUR
    now = t0 + 16 * HOUR

    # Pure helper cap check: keep at most 20 generation timestamps
    seed_audit = {
        "program_generations": [
            (now - timedelta(hours=25 - i)).isoformat() for i in range(22)
        ]
    }
    capped = _append_program_generation(seed_audit, now)
    assert len(capped) == 20
    assert capped[-1] == now.isoformat()

    s_pass = f"LOOP1-{uuid4().hex[:6]}-USDT-SWAP"
    s_flag = f"LOOP2-{uuid4().hex[:6]}-USDT-SWAP"
    s_leg = f"LOOP3-{uuid4().hex[:6]}-USDT-SWAP"
    s_wait = f"LOOP4-{uuid4().hex[:6]}-USDT-SWAP"
    s_534 = f"LOOP534-{uuid4().hex[:6]}-USDT-SWAP"
    s_bnd = f"LOOPBND-{uuid4().hex[:6]}-USDT-SWAP"
    all_syms = [s_pass, s_flag, s_leg, s_wait, s_534, s_bnd]
    symbols.extend(all_syms)

    for sym in all_syms:
        await _write_hourly_rows(conn, sym, t0, range(-12, 16))
        await _write_5m_bars(conn, sym, t0, hours_after=16, positive_delta=False)

    c_pass = await _insert_reviewed_cycle(conn, s_pass, start_at=t0)
    c_flag = await _insert_reviewed_cycle(conn, s_flag, start_at=t0 + HOUR)
    c_wait = await _insert_reviewed_cycle(conn, s_wait, start_at=t0 + 3 * HOUR)

    # Set distinct extreme_price/low_price on cycles to verify exact sync from DB
    for cid, ext_px, low_px in (
        (c_pass["id"], 2.345, 0.912),
        (c_flag["id"], 3.456, 0.823),
    ):
        await conn.execute(
            "UPDATE bn.library_cycles "
            "SET extreme_price = $2, low_price = $3 WHERE id = $1",
            cid,
            ext_px,
            low_px,
        )

    # Seed v2-era stale-open rows on c_pass and c_flag, and a v4 backlog row on c_wait
    old_ts = now - timedelta(days=3)
    for cid, pv, lcs in (
        (c_pass["id"], "cycle-report-v2", "open"),
        (c_flag["id"], "cycle-report-v2", "open"),
        (c_wait["id"], REPORT_PROMPT_VERSION, "complete"),
    ):
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reports (
                cycle_id, version, status, mode, pack, report, markdown, audit,
                writer_model, auditor_model, prompt_version,
                last_cycle_extreme_price, last_cycle_low_price, last_cycle_status,
                created_at, updated_at
            ) VALUES (
                $1, 1, 'passed', 'full', '{}'::jsonb, '{"one_liner":"old"}'::jsonb,
                '# old', '{"stage":"claude_auditor","verdict":"pass"}'::jsonb,
                'claude-opus-5-5', 'claude-sonnet-5-5', $2,
                0.5, 0.4, $3, $4, $4
            )
            """,
            cid,
            pv,
            lcs,
            old_ts,
        )

    good_ai = {
        "audit_flags": [],
        "synthesis": "上涨期间合约主动净买为负，随后见顶回落并伴随减仓。",
        "hypotheses": ["可能由外部现货推动，本系统无币安现货数据。"],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }
    bad_ai = {
        "audit_flags": [],
        "synthesis": "拉升后在 99-99 99:99 见顶，涨幅 99999%。",
        "hypotheses": [],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
    }

    # --- Fix 1: Stale-open v2 rows commit synced last_cycle_* (passed & flagged) ---
    tasks_open = await export_report_tasks(
        conn, 10, writer_mode="program", backlog_enabled=False, now=now
    )
    assert {t["cycle_id"] for t in tasks_open} == {c_pass["id"], c_flag["id"]}

    t1 = now + timedelta(minutes=1)
    r_p = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_pass["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": good_ai,
            },
            {
                "cycle_id": c_flag["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": bad_ai,
            },
        ],
        now=t1,
    )
    assert r_p["passed"] == 1 and r_p["requeued_rewrite"] == 1

    # Complete the lint retry -> flagged on c_flag
    t_rw = await export_report_tasks(
        conn, 5, writer_mode="program", backlog_enabled=False, now=t1
    )
    assert [t["cycle_id"] for t in t_rw] == [c_flag["id"]]
    t2 = now + timedelta(minutes=2)
    r_f = await apply_report_responses(
        conn,
        [
            {
                "cycle_id": c_flag["id"],
                "task_type": PROGRAM_AI_TASK_TYPE,
                "model": "claude-sonnet-5-5",
                "response": bad_ai,
            }
        ],
        now=t2,
    )
    assert r_f["flagged"] == 1

    row_pass = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c_pass["id"]
    )
    row_flag = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c_flag["id"]
    )
    assert row_pass["status"] == "passed"
    assert row_pass["last_cycle_status"] == "complete"
    assert row_pass["last_cycle_extreme_price"] == pytest.approx(2.345)
    assert row_pass["last_cycle_low_price"] == pytest.approx(0.912)
    pass_aud = json.loads(row_pass["audit"])
    assert pass_aud["program_generations"] == [t1.isoformat()]
    assert "program_stage" not in pass_aud

    assert row_flag["status"] == "flagged"
    assert row_flag["last_cycle_status"] == "complete"
    assert row_flag["last_cycle_extreme_price"] == pytest.approx(3.456)
    assert row_flag["last_cycle_low_price"] == pytest.approx(0.823)
    flag_aud = json.loads(row_flag["audit"])
    assert flag_aud["program_generations"] == [t2.isoformat()]
    assert "program_stage" not in flag_aud

    # Neither row is exported again!
    assert (
        await export_report_tasks(
            conn,
            10,
            writer_mode="program",
            backlog_enabled=False,
            now=t2 + timedelta(minutes=1),
        )
        == []
    )

    # --- Fix 2: 6h cooldown blocks even if stale_open/pending reappears ---
    t3 = t2 + timedelta(minutes=5)
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET last_cycle_status = 'open' "
        "WHERE cycle_id = $1",
        c_pass["id"],
    )
    assert (
        await export_report_tasks(
            conn, 10, writer_mode="program", backlog_enabled=False, now=t3
        )
        == []
    )
    assert (
        await export_report_tasks(
            conn,
            10,
            cycle_ids=[c_pass["id"]],
            only_incomplete=True,
            writer_mode="program",
            now=t3,
        )
        == []
    )
    # Bypass 1: open user feedback still exports within 6h
    await submit_report_feedback(conn, c_pass["id"], "补充细节", now=t3)
    fb_exp = await export_report_tasks(
        conn, 10, writer_mode="program", backlog_enabled=False, now=t3
    )
    assert [t["cycle_id"] for t in fb_exp] == [c_pass["id"]]
    # Commit feedback rerun -> clears feedback and records 2nd generation
    t4 = t3 + timedelta(minutes=1)
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c_pass["id"],
                    "task_type": PROGRAM_AI_TASK_TYPE,
                    "response": good_ai,
                }
            ],
            now=t4,
        )
    )["passed"] == 1

    # Bypass 2: boundary_invalidated_at still exports within 6h
    await conn.execute(
        "UPDATE bn.library_cycle_reports "
        "SET audit = jsonb_set(audit, '{boundary_invalidated_at}', to_jsonb($2::text)) "
        "WHERE cycle_id = $1",
        c_pass["id"],
        t4.isoformat(),
    )
    bnd_exp = await export_report_tasks(
        conn, 10, writer_mode="program", backlog_enabled=False, now=t4
    )
    assert [t["cycle_id"] for t in bnd_exp] == [c_pass["id"]]
    t5 = t4 + timedelta(minutes=1)
    assert (
        await apply_report_responses(
            conn,
            [
                {
                    "cycle_id": c_pass["id"],
                    "task_type": PROGRAM_AI_TASK_TYPE,
                    "response": good_ai,
                }
            ],
            now=t5,
        )
    )["passed"] == 1

    # --- Fix 3: Daily cap counts generations (not rows) + legacy fallback ---
    # Seed legacy program-v1 row WITHOUT audit.program_generations (counts as 1)
    c_leg = await _insert_reviewed_cycle(conn, s_leg, start_at=t0 + 2 * HOUR)
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version, last_cycle_status,
            generated_at, created_at, updated_at
        ) VALUES (
            $1, 1, 'passed', 'full', '{}'::jsonb, '{"synthesis":"leg"}'::jsonb,
            '# leg', '{"stage":"code_lint","verdict":"pass"}'::jsonb,
            'program-v1', 'claude-sonnet-5-5', $2, 'complete',
            $3, $3, $3
        )
        """,
        c_leg["id"],
        PROGRAM_REPORT_PROMPT_VERSION,
        t5,
    )
    # c_pass has 3 generations (t1, t4, t5), c_flag has 1 (t2), c_leg legacy = 1 => 5
    c_pass_gens = json.loads(
        await conn.fetchval(
            "SELECT audit FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_pass["id"],
        )
    )["program_generations"]
    assert c_pass_gens == [t1.isoformat(), t4.isoformat(), t5.isoformat()]
    cnt = int(
        await conn.fetchval(RECENT_PROGRAM_BACKLOG_COUNT_SQL, t5 + timedelta(minutes=1))
    )
    assert cnt == 5
    # Cap=5 blocks c_wait even though only 3 program-v1 rows exist!
    assert (
        await export_report_tasks(
            conn,
            10,
            writer_mode="program",
            backlog_enabled=True,
            daily_cap=5,
            now=t5 + timedelta(minutes=1),
        )
        == []
    )
    # Cap=6 allows c_wait
    cap6 = await export_report_tasks(
        conn,
        10,
        writer_mode="program",
        backlog_enabled=True,
        daily_cap=6,
        now=t5 + timedelta(minutes=1),
    )
    assert [t["cycle_id"] for t in cap6] == [c_wait["id"]]
    await release_report_claims(conn, [c_wait["id"]], now=t5 + timedelta(minutes=2))
    await conn.execute(
        "UPDATE bn.library_cycle_reports SET audit = audit - 'program_stage' "
        "WHERE cycle_id = $1",
        c_wait["id"],
    )

    # --- Fix 4: Prod cycle 534 fixture (stale pending stage + matching bounds) ---
    c_534 = await _insert_reviewed_cycle(conn, s_534, start_at=t0 + 4 * HOUR)
    c_bnd = await _insert_reviewed_cycle(conn, s_bnd, start_at=t0 + 5 * HOUR)
    await conn.execute(
        "UPDATE bn.library_cycles SET extreme_price = $2, low_price = $3 WHERE id = $1",
        c_534["id"],
        4.567,
        0.734,
    )
    c_534_row = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE id = $1", c_534["id"]
        )
    )
    c_bnd_row = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycles WHERE id = $1", c_bnd["id"]
        )
    )
    t6 = t5 + timedelta(minutes=5)
    audit_534 = {
        "stage": "code_lint",
        "verdict": "pass",
        "cycle_bounds": _cycle_bounds_dict(c_534_row),
        "program_generations": [t5.isoformat()],
        "program_stage": {
            "stage": "pending",
            "rewrite_count": 0,
            "attempts": 0,
            "updated_at": t5.isoformat(),
        },
    }
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version,
            last_cycle_extreme_price, last_cycle_low_price, last_cycle_status,
            generated_at, created_at, updated_at
        ) VALUES (
            $1, 2, 'passed', 'full', '{}'::jsonb, '{"synthesis":"ok"}'::jsonb,
            '# 534', $2::jsonb, 'program-v1', 'claude-sonnet-5-5', $3,
            0.01, 0.005, 'open', $4, $4, $4
        )
        """,
        c_534["id"],
        json.dumps(audit_534, ensure_ascii=False),
        PROGRAM_REPORT_PROMPT_VERSION,
        t5,
    )
    # Also seed a row with MISMATCHED cycle_bounds + pending stage (must NOT clear)
    bad_bounds = _cycle_bounds_dict(c_bnd_row)
    bad_bounds["end_at"] = (c_bnd_row["end_at"] - timedelta(hours=1)).isoformat()
    audit_bnd = {
        "stage": "code_lint",
        "verdict": "pass",
        "cycle_bounds": bad_bounds,
        "program_generations": [t5.isoformat()],
        "program_stage": {
            "stage": "pending",
            "rewrite_count": 0,
            "attempts": 0,
            "updated_at": t5.isoformat(),
        },
    }
    await conn.execute(
        """
        INSERT INTO bn.library_cycle_reports (
            cycle_id, version, status, mode, pack, report, markdown, audit,
            writer_model, auditor_model, prompt_version, last_cycle_status,
            generated_at, created_at, updated_at
        ) VALUES (
            $1, 2, 'passed', 'full', '{}'::jsonb, '{"synthesis":"ok"}'::jsonb,
            '# bnd', $2::jsonb, 'program-v1', 'claude-sonnet-5-5', $3, 'open',
            $4, $4, $4
        )
        """,
        c_bnd["id"],
        json.dumps(audit_bnd, ensure_ascii=False),
        PROGRAM_REPORT_PROMPT_VERSION,
        t5,
    )

    # Program export clears 534's stale pending stage & syncs last_cycle_*,
    # does NOT export 534, while exporting c_bnd (whose bounds truly changed).
    exp_534 = await export_report_tasks(
        conn, 10, writer_mode="program", backlog_enabled=False, now=t6
    )
    assert [t["cycle_id"] for t in exp_534] == [c_bnd["id"]]
    row_534 = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c_534["id"]
    )
    assert "program_stage" not in json.loads(row_534["audit"])
    assert row_534["last_cycle_status"] == "complete"
    assert row_534["last_cycle_extreme_price"] == pytest.approx(4.567)
    assert row_534["last_cycle_low_price"] == pytest.approx(0.734)

    # Even 7 hours later (past cooldown), 534 is NOT re-exported (no extra run)!
    assert (
        await export_report_tasks(
            conn,
            10,
            cycle_ids=[c_534["id"]],
            only_incomplete=True,
            writer_mode="program",
            now=t6 + timedelta(hours=7),
        )
        == []
    )

    # Direct release_report_claims on a running program_stage of fresh program-v1
    # passed row also drops program_stage and syncs last_cycle_status
    audit_534_run = {
        **json.loads(row_534["audit"]),
        "program_stage": {
            "stage": "running",
            "rewrite_count": 0,
            "attempts": 0,
            "updated_at": t6.isoformat(),
        },
    }
    await conn.execute(
        "UPDATE bn.library_cycle_reports "
        "SET claimed_until = $2, last_cycle_status = 'open', audit = $3::jsonb "
        "WHERE cycle_id = $1",
        c_534["id"],
        t6 + timedelta(minutes=20),
        json.dumps(audit_534_run, ensure_ascii=False),
    )
    rel_534 = await release_report_claims(conn, [c_534["id"]], now=t6)
    assert c_534["id"] in rel_534["cycle_ids"]
    row_534_rel = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c_534["id"]
    )
    assert "program_stage" not in json.loads(row_534_rel["audit"])
    assert row_534_rel["last_cycle_status"] == "complete"


async def test_relint_program_reports_dry_run_and_unflag_cycle_63(rep_db):
    """CLI --relint-program re-runs code_lint without LLM, with --dry-run guard."""
    cli = report_cli_arguments(["--relint-program", "--cycle-ids", "63", "--dry-run"])
    assert cli.relint_program is True
    assert cli.dry_run is True
    assert parse_cycle_ids(cli.cycle_ids) == [63]

    conn, symbols = rep_db
    t0 = LIVE_HOURLY_START + 250 * HOUR
    now = t0 + 16 * HOUR
    t_gen = now - timedelta(hours=2)
    t_relint = now + timedelta(minutes=5)

    s63 = f"RL63-{uuid4().hex[:6]}-USDT-SWAP"
    s_bad = f"RLBAD-{uuid4().hex[:6]}-USDT-SWAP"
    s_v4 = f"RLV4-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([s63, s_bad, s_v4])
    for sym in (s63, s_bad, s_v4):
        await _write_hourly_rows(conn, sym, t0, range(-12, 16))

    c63 = await _insert_reviewed_cycle(conn, s63, start_at=t0)
    c_bad = await _insert_reviewed_cycle(conn, s_bad, start_at=t0 + HOUR)
    c_v4 = await _insert_reviewed_cycle(conn, s_v4, start_at=t0 + 2 * HOUR)

    lint_ctx = {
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
    }
    pack_json = json.dumps({"ai_input": {}, "lint_ctx": lint_ctx}, ensure_ascii=False)
    md_63 = "# C63\n- 11-11 21:20 见顶 0.5518。\n"
    rep_63 = {
        "synthesis": "11-11 21:20 见顶 0.5518。",
        "hypotheses": [],
        "tags": {
            "rise_driver": ["spot_or_external_led"],
            "top_signal": [],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "audit_flags": [],
    }
    audit_63 = {
        "stage": "code_lint",
        "verdict": "fail",
        "faults": [
            {
                "category": "number_mismatch",
                "location": "synthesis",
                "detail": "以下数字未出现在程序版报告中：518",
            }
        ],
        "summary": "代码校验发现 1 处问题",
        "model": "claude-sonnet-5-5",
        "program_rev": "program-v1.2",
        "program_generated_at": t_gen.isoformat(),
        "program_generations": [t_gen.isoformat()],
    }
    rep_bad = {**rep_63, "synthesis": "11-11 21:20 见顶 0.5518，涨幅 888%。"}
    audit_bad = {
        "stage": "code_lint",
        "verdict": "pass",
        "faults": [],
        "summary": "代码校验通过",
        "model": "claude-sonnet-5-5",
        "program_rev": "program-v1.2",
        "program_generated_at": t_gen.isoformat(),
        "program_generations": [t_gen.isoformat()],
    }

    for cid, status, pv, rep, md, aud in (
        (c63["id"], "flagged", PROGRAM_REPORT_PROMPT_VERSION, rep_63, md_63, audit_63),
        (
            c_bad["id"],
            "passed",
            PROGRAM_REPORT_PROMPT_VERSION,
            rep_bad,
            md_63,
            audit_bad,
        ),
        (c_v4["id"], "flagged", REPORT_PROMPT_VERSION, {"one_liner": "v4"}, "# v4", {}),
    ):
        await conn.execute(
            """
            INSERT INTO bn.library_cycle_reports (
                cycle_id, version, status, mode, pack, report, markdown, audit,
                writer_model, auditor_model, prompt_version, last_cycle_status,
                generated_at, created_at, updated_at
            ) VALUES (
                $1, 1, $2, 'full', $3::jsonb, $4::jsonb, $5, $6::jsonb,
                'program-v1', 'claude-sonnet-5-5', $7, 'complete',
                $8, $8, $8
            )
            """,
            cid,
            status,
            pack_json,
            json.dumps(rep, ensure_ascii=False),
            md,
            json.dumps(aud, ensure_ascii=False),
            pv,
            t_gen,
        )

    # 1) Dry run reports transitions without modifying DB
    dry = await relint_program_reports(
        conn,
        [c63["id"], c_bad["id"], c_v4["id"], 999999],
        dry_run=True,
        now=t_relint,
    )
    assert dry["dry_run"] is True
    assert dry["checked"] == 4
    assert dry["updated"] == 2
    assert dry["skipped"] == 2
    by_id = {d["cycle_id"]: d for d in dry["details"]}
    assert by_id[c63["id"]]["action"] == "would_update"
    assert by_id[c63["id"]]["old_status"] == "flagged"
    assert by_id[c63["id"]]["new_status"] == "passed"
    assert by_id[c63["id"]]["new_fault_count"] == 0
    assert by_id[c_bad["id"]]["action"] == "would_update"
    assert by_id[c_bad["id"]]["new_status"] == "flagged"
    assert by_id[c_v4["id"]]["action"] == "skipped_not_program_v1"
    assert by_id[999999]["action"] == "skipped_missing"

    # DB completely untouched after dry-run
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_reports WHERE cycle_id = $1", c63["id"]
        )
        == "flagged"
    )
    assert (
        await conn.fetchval(
            "SELECT status FROM bn.library_cycle_reports WHERE cycle_id = $1",
            c_bad["id"],
        )
        == "passed"
    )

    # 2) Live relint unflags c63, flags c_bad, preserves generated_at & quota
    live = await relint_program_reports(
        conn,
        [c63["id"], c_bad["id"], c_v4["id"], 999999],
        dry_run=False,
        now=t_relint,
    )
    assert live["dry_run"] is False
    assert live["updated"] == 2
    assert live["skipped"] == 2

    row63 = dict(
        await conn.fetchrow(
            "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c63["id"]
        )
    )
    assert row63["status"] == "passed"
    assert row63["generated_at"] == t_gen
    aud63_after = json.loads(row63["audit"])
    assert aud63_after["verdict"] == "pass"
    assert aud63_after["faults"] == []
    assert aud63_after["relinted_at"] == t_relint.isoformat()
    assert aud63_after["program_generations"] == [t_gen.isoformat()]
    assert "program_stage" not in aud63_after
    payload63 = build_api_report_payload(row63)
    assert payload63 is not None
    assert payload63["ai_hidden"] is False
    assert payload63["synthesis"] == rep_63["synthesis"]

    row_bad = await conn.fetchrow(
        "SELECT * FROM bn.library_cycle_reports WHERE cycle_id = $1", c_bad["id"]
    )
    assert row_bad["status"] == "flagged"
    assert row_bad["generated_at"] == t_gen
    assert json.loads(row_bad["audit"])["verdict"] == "fail"

    # 3) Idempotent second run reports unchanged=1, updated=0
    again = await relint_program_reports(
        conn, [c63["id"]], dry_run=False, now=t_relint + timedelta(minutes=1)
    )
    assert again["unchanged"] == 1 and again["updated"] == 0

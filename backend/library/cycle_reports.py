"""Deep per-cycle report pipeline: Claude writer, code lint, independent auditor, CLI.

Flow (Binance only):
  detector -> Claude cycle review (keep/adjust) -> cycle_reports:
    1. Build deterministic data pack (cycle_report_pack.py, oi_coin only).
    2. Host Claude writer (opus) outputs structured JSON -> code lint -> markdown.
    3. Independent host Claude auditor (sonnet, read-only) checks claims vs pack.
    4. Fail (lint or auditor) -> max ONE rewrite with faults -> fail again -> 'flagged'.

Targeted CLI example (inside api container, bypassing report_backlog_enabled):
  python -m backend.library.cycle_reports --report-export 2 --cycle-ids 561,562
  python -m backend.library.cycle_reports --apply-responses < responses.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import re
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

from backend.binance.features import LIVE_HOURLY_START
from backend.config.settings import get_settings
from backend.library.cycle_feedback import (
    sanitize_user_note,
    wrap_user_note,
)
from backend.library.cycle_report_pack import (
    FAMILY_KEYS,
    build_cycle_report_pack,
    format_pack_for_prompt,
)
from backend.library.cycle_review import is_tempfail_response

# Next reserved advisory lock after cycle_review.LOCK=420231.
log = logging.getLogger(__name__)
LOCK = 420232
REPORT_PROMPT_VERSION = "cycle-report-v4"
PROGRAM_REPORT_PROMPT_VERSION = "program-v1"
PROGRAM_AI_TASK_TYPE = "program_report_ai"
PROGRAM_WRITER_MODEL = "program-v1"
PROGRAM_HIDDEN_NOTICE = "综合判断未通过自动核对，已隐藏"
PHASE_FAMILY_KEYS: tuple[str, ...] = FAMILY_KEYS
DEFAULT_WRITER_MODEL = "claude-opus-5-5"
DEFAULT_AUDITOR_MODEL = "claude-sonnet-5-5"
CLAIM_LEASE_DURATION = timedelta(minutes=30)
MAX_REPORT_ATTEMPTS = 3
MIN_LIQ_VOL_SHARE_PCT = 1.0
NEUTRAL_FUNDING_CLAMP_PCT = 0.005
PATCH_NOTE_KEYS: tuple[str, ...] = ("location", "old", "new", "reason")
_RESTORABLE_STATUSES: frozenset[str] = frozenset(
    {"pending", "written", "passed", "flagged", "failed"}
)
_MAX_PATCH_HISTORY = 5
_MAX_FEEDBACK_HISTORY = 20
_MAX_PROGRAM_GENERATIONS = 20
PROGRAM_COOLDOWN_HOURS = 6

RISE_DRIVER_TAGS: frozenset[str] = frozenset(
    {
        "leveraged_long_build",
        "active_chase_buy",
        "short_squeeze",
        "hybrid_buy_squeeze",
        "spot_or_external_led",
        "thin_book_spike",
    }
)
TOP_SIGNAL_TAGS: frozenset[str] = frozenset(
    {
        "long_profit_take",
        "distribution_absorption",
        "short_capitulation",
        "long_crowding_exhaustion",
        "abrupt_dump",
    }
)
FALL_DRIVER_TAGS: frozenset[str] = frozenset(
    {
        "voluntary_unwind",
        "long_liq_cascade",
        "short_attack",
        "squeeze_bounce_bleed",
    }
)
CROWD_PATTERN_TAGS: frozenset[str] = frozenset(
    {
        "retail_contrarian",
        "retail_fomo_chase",
        "whale_retail_diverge",
        "broad_consensus_long",
        "data_insufficient",
    }
)
DATA_QUALITY_FLAGS: frozenset[str] = frozenset(
    {"full_1m", "no_liq", "no_book", "no_tacc", "hourly_only"}
)

TAG_LABELS_ZH: dict[str, str] = {
    "leveraged_long_build": "杠杆新仓推升",
    "active_chase_buy": "主动追买",
    "short_squeeze": "空头回补逼空",
    "hybrid_buy_squeeze": "追买 + 逼空混合",
    "spot_or_external_led": "现货/外部主导",
    "thin_book_spike": "薄盘口冲高",
    "long_profit_take": "多头止盈退场",
    "distribution_absorption": "挂单吸收派发",
    "short_capitulation": "空头投降爆仓顶",
    "long_crowding_exhaustion": "多头拥挤衰竭",
    "abrupt_dump": "急跌砸盘见顶",
    "voluntary_unwind": "主动减仓回落",
    "long_liq_cascade": "多头强平冲击",
    "short_attack": "新空单砸盘",
    "squeeze_bounce_bleed": "逼空反抽后阴跌",
    "retail_contrarian": "账户多数逆势",
    "retail_fomo_chase": "散户追涨接盘",
    "whale_retail_diverge": "大户与账户分化",
    "broad_consensus_long": "全市场一致偏多",
    "data_insufficient": "数据不足",
}

REPORT_WRITER_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "one_liner",
        "volume",
        "phases",
        "anomalies",
        "tags",
        "hypotheses",
        "watch",
        "data_gaps_note",
        "patch_notes",
    ],
    "properties": {
        "one_liner": {"type": "string"},
        "volume": {"type": "string"},
        "phases": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "id",
                    "start_bj",
                    "end_bj",
                    "title",
                    "narrative",
                    "who_buys",
                    "who_sells",
                    "family_signals",
                    "evidence",
                ],
                "properties": {
                    "id": {"type": "string"},
                    "start_bj": {"type": "string"},
                    "end_bj": {"type": "string"},
                    "title": {"type": "string"},
                    "narrative": {"type": "string"},
                    "who_buys": {"type": "string"},
                    "who_sells": {"type": "string"},
                    "family_signals": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": list(PHASE_FAMILY_KEYS),
                        "properties": {
                            k: {"type": "string"} for k in PHASE_FAMILY_KEYS
                        },
                    },
                    "evidence": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["ref", "value"],
                            "properties": {
                                "ref": {"type": "string"},
                                "value": {"type": "string"},
                            },
                        },
                    },
                },
            },
        },
        "anomalies": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["metric", "summary"],
                "properties": {
                    "metric": {"type": "string"},
                    "summary": {"type": "string"},
                },
            },
        },
        "tags": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "rise_driver",
                "top_signal",
                "fall_driver",
                "crowd_pattern",
            ],
            "properties": {
                "rise_driver": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(RISE_DRIVER_TAGS)},
                },
                "top_signal": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(TOP_SIGNAL_TAGS)},
                },
                "fall_driver": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(FALL_DRIVER_TAGS)},
                },
                "crowd_pattern": {
                    "type": "string",
                    "enum": sorted(CROWD_PATTERN_TAGS),
                },
            },
        },
        "hypotheses": {"type": "array", "items": {"type": "string"}},
        "watch": {"type": "array", "items": {"type": "string"}},
        "data_gaps_note": {"type": "string"},
        "patch_notes": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["location", "old", "new", "reason"],
                "properties": {
                    "location": {"type": "string"},
                    "old": {"type": "string"},
                    "new": {"type": "string"},
                    "reason": {"type": "string"},
                },
            },
        },
    },
}

REPORT_AUDITOR_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "faults", "summary"],
    "properties": {
        "verdict": {"type": "string", "enum": ["pass", "fail"]},
        "faults": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["category", "location", "detail"],
                "properties": {
                    "category": {
                        "type": "string",
                        "enum": [
                            "oi_usd_trap",
                            "oi_drop_overclaim",
                            "ratio_leverage_trap",
                            "liq_overclaim",
                            "funding_floor_trap",
                            "missing_major_event",
                            "forward_prediction",
                            "number_mismatch",
                            "tags_mismatch",
                            "volume",
                            "family_signals",
                            "patch_notes",
                            "user_feedback_unaddressed",
                            "other",
                        ],
                    },
                    "location": {"type": "string"},
                    "detail": {"type": "string"},
                },
            },
        },
        "summary": {"type": "string"},
    },
}

WRITER_SYSTEM_PROMPT = (
    "你是加密货币永续合约深度行情研究员，负责根据程序算好的数据包写一份"
    "「谁在买、谁在卖、谁被清」的简体中文周期报告（大白话，说人话，不写空话套话）。\n\n"
    "必须严格遵守以下硬规则（违反任一条都会被自动驳回）：\n"
    "1. 只引用数据包里明确给出的数字，"
    "绝不自己心算加总多行数据或编造未在数据包中的数字。"
    "一句话总结和现状必须引用数据包「跨阶段汇总」与「最新状态」里的现成数值。\n"
    "2. phases 数组必须与数据包「逐段汇总」的阶段完全一一对应"
    "（相同的 id、start_bj、end_bj），"
    "不得合并、拆分、跳段或修改时间。所有时间均为北京时间。\n"
    "3. 持仓量一律用币的个数（oi_coin），绝不用美元金额（oi_usd）解释开平仓。\n"
    "4. 持仓量下降（oi_coin 减少）同时平掉一份多单和一份空单，不能单凭持仓下降就断定"
    "「多头平仓」或「大户出货」，"
    "必须结合主动净买（delta）、基差（basis）和大户持仓比（tpos）说明。"
    "同理：oi_coin 下降 + acc/tpos 上升不能证明新多头抄底（空头平仓同样抬高比值）；"
    "oi_coin 下降 + delta < 0 不能说成空单主动买回平仓；"
    "oi_coin 上升 + tpos 上升不能单独证明是大户新开多单。\n"
    "5. account_ls < 1 且 top_position_ls > 1 仅说明平均每户多单量大于空单量，"
    "绝不能说「大户用杠杆做多」或「高杠杆」；account_ls 是全部账户，不限于散户。\n"
    "6. 爆仓数据来自交易所限频推送，仅代表下限，"
    "绝不能由爆仓/OI 比例断定「没有强平冲击」。"
    "同时区分纯逼空（oi_coin 降或平 + 空爆高）"
    "与追买+逼空混合（oi_coin 升 + delta 为正 + 空爆高）；"
    "若爆仓占该段成交额不足 1% 且 oi_coin 上升，不得称为纯逼空或强平瀑布。\n"
    "7. 0.005%/4h（=0.01%/8h）资金费率是币安中性默认值（溢价消失），"
    "绝不能称为「最低档」「地板」或「底线」（费率可以转负）。\n"
    "8. 绝不做未来方向预测（如「后面还会被逼空」「必然继续涨/跌」），绝不给交易建议。\n"
    "9. anomalies 只从数据包「特征库对比」里的分位数与计数提炼（使用大白话）；"
    "tags 必须严格匹配对应阶段的数据事实：无爆仓阶段禁选爆仓/逼空标签，"
    "无盘口阶段禁选 thin_book_spike，上涨段 delta<=0 禁选 active_chase_buy，"
    "周期最高费率<=0.005% 禁选 long_crowding_exhaustion，"
    "short_squeeze/short_capitulation/long_liq_cascade 须对应爆仓占该段成交 >=1%。\n"
    "10. 数据证明不了的推论（如现货推动、挂单是谁的、消息面）"
    "一律放进 hypotheses 并明确标注推测；若周期内某小时最高价高于记录的见顶价，"
    "必须在正文里明确说明。\n"
    "11. 必须如实在 data_gaps_note 中披露数据包给出的数据缺口；"
    "无爆仓或无盘口的阶段不得提及或编造对应数值。\n"
    "12. 必填「volume」（成交额）专段：按「起涨前 / 主升 / 冲顶 / 下跌」顺序，"
    "原样引用数据包「2h 等宽成交额对比」与下跌期 2h 成交额数字"
    "（pre_rise_vol_2h_m、peak_vol_2h_m 及 peak_vol_2h_at_bj、pre_to_peak_vol_x、"
    "top_push_vol_2h_m、top_vs_peak_vol_2h_ratio、fall_vol_2h_median_m、"
    "fall_vs_peak_vol_ratio），绝不自己心算比值；"
    "若 top_vs_peak_vol_2h_ratio < 0.5 必须明确写出「缩量新高」，"
    "若 > 1 必须明确写出「放量冲顶」。\n"
    "13. 若附带修正清单或用户意见，必须逐条落实，但绝不能在报告任何字段"
    "（含 data_gaps_note）提及「上次复核」「上次审核」「复核发现」或改稿过程。\n"
    "14. 每个阶段必填 family_signals 对象，包含全部 9 个键："
    "price_path（价格路径/振幅/高低点分钟）、"
    "volume_trades（成交额/币量/笔数/单笔均额）、"
    "taker_cvd（主动买卖/净买/买卖比/窗口累计净买 cum_delta）、"
    "oi（持仓币数/变动%/OI成交比）、"
    "funding（资金费率/周期切换/触及上下限）、basis_mark_index（基差均/极值与标指价）、"
    "ratios_3（账户/大户持仓/大户账户三组多空比）、"
    "liquidations（多空爆仓额/笔数/强度/偏度）、"
    "orderbook（10bps 深度均/极小/OBI、前10档深度/OBI、价差均/极值）。"
    "每个键必须为非空字符串：有信号须引用对应北京时间小时（MM-DD HH:00）与数据包数值，"
    "无信号写「无明显信号」，该阶段未采集写「未采集」；"
    "绝不得把数据包中的 '-'（未采集）写成 0。"
    "若数据包「结构事件」包含新币上线、费率周期切换或触及上下限，"
    "必须在对应阶段或正文说明。\n"
    "15. 顶层必填 patch_notes 数组：全新撰写的报告输出空数组 []；"
    "修补模式若修正了原报告与新数据包矛盾的表述，"
    "须逐条记录 {location, old, new, reason}。\n\n"
    "只返回符合 JSON Schema 的 JSON 对象。"
)

AUDITOR_SYSTEM_PROMPT = (
    "你是独立的加密货币周期报告复核审计员（只读审计，不得重写报告）。\n"
    "你会收到同一周期的原始数据包和待审报告 JSON，请严格对照数据包核查：\n"
    "1. 五大解读陷阱与常见过推：\n"
    "   - oi_usd_trap：把美元持仓波动当成净开平仓，或忽略 oi_coin 实际变化。\n"
    "   - oi_drop_overclaim：仅凭 oi_coin 下降就断定「全是多头平仓/大户出货」；"
    "或把 oi_coin 下降 + acc/tpos 上升当成新多头抄底证据（空头止盈平仓同样抬高比值）；"
    "或把 oi_coin 下降 + delta < 0 说成空单主动买回平仓；"
    "或把 oi_coin 上升 + tpos 上升当成大户新开多单的证明。\n"
    "   - ratio_leverage_trap：把 account_ls < 1 & tpos > 1 说成「高杠杆做多」，"
    "或忽视 tpos 实际走势（如 <1 净空）。\n"
    "   - liq_overclaim：把上涨中 sliq > lliq 直接当纯逼空而不看 oi_coin 是否上升，"
    "用爆仓/OI 否认强平冲击，或把极小爆仓（<1% 成交）配合 oi_coin 上升写成逼空/瀑布。\n"
    "   - funding_floor_trap：把 0.005%/4h 写成「最低档/地板」，或把费率时序说反。\n"
    "2. missing_major_event：是否遗漏了「关键单小时事件」中的重大爆仓或单小时 "
    "oi_coin 变动 >10%，或遗漏了周期内高于记录见顶价（top_price）的小时最高价。\n"
    "3. forward_prediction：是否包含对未来的预测（如「后面还会被逼空」）"
    "或交易建议，或现状与最新数据不符。\n"
    "4. number_mismatch：是否有数字与数据包矛盾、混用不同阶段窗口、或边界不连续。\n"
    "5. user_feedback_unaddressed：若存在用户反馈，"
    "报告是否切实回应了用户指出的问题。\n"
    "6. tags_mismatch：逐一核对 tags（rise_driver / top_signal / fall_driver / "
    "crowd_pattern）与数据包及正文是否一致——无爆仓阶段不得选爆仓/逼空标签，"
    "无盘口阶段不得选 thin_book_spike，delta<=0 不得选 active_chase_buy，"
    "最高费率<=0.005% 不得选 long_crowding_exhaustion，"
    "极小爆仓（<1% 成交）不得选 short_squeeze/short_capitulation/long_liq_cascade。\n"
    "7. volume：核查必填「volume」（成交额）专段是否存在且覆盖"
    "起涨前 / 主升 / 冲顶 / 下跌，引用数字是否与数据包 2h 等宽成交额数值一致，"
    "且「缩量新高」（top_vs_peak_vol_2h_ratio < 0.5）/"
    "「放量冲顶」（top_vs_peak_vol_2h_ratio > 1）表述是否与数据包比值一致；"
    "否则记录 category='volume' 故障。\n"
    "8. family_signals：核查每个阶段是否完整覆盖全部 9 个家族键"
    "（price_path/volume_trades/taker_cvd/oi/funding/basis_mark_index/"
    "ratios_3/liquidations/orderbook），标注「无明显信号」的家族是否确实无显著异动，"
    "标注「未采集」的家族是否确实未采集（未把 '-' 误读为 0），"
    "以及是否遗漏数据包「结构事件」中的费率周期切换或触及上下限；"
    "否则记录 category='family_signals' 故障。\n"
    "9. patch_notes（修补模式）：若附带「原报告（修补前）」，须额外核查：\n"
    "   - 待审报告 patch_notes 中每条修正是否确有数据包数字支撑"
    "（location/old/new/reason 准确无误），不存在无依据修改或漏记实质修正；\n"
    "   - 原报告中符合新数据包的正确结论、关键细节与买卖方判断未被无故删减；\n"
    "   - 否则记录 category='patch_notes' 故障。\n\n"
    "没有实质性错误则 verdict='pass'（faults 为空数组）；"
    "存在任一实质性错误则 verdict='fail' 并在 faults 逐条列出位置和具体问题。\n"
    "只返回符合 JSON Schema 的 JSON 对象。"
)

_META_TALK_PHRASES: tuple[str, ...] = (
    "上次复核",
    "上次审核",
    "复核发现",
)

_FORBIDDEN_PHRASES: tuple[tuple[str, str], ...] = (
    ("最低档", "funding_floor_trap"),
    ("资金费地板", "funding_floor_trap"),
    ("费率底线", "funding_floor_trap"),
    ("后面还会被逼空", "forward_prediction"),
    ("接下来一定会", "forward_prediction"),
    ("必然继续", "forward_prediction"),
    ("建议做多", "forward_prediction"),
    ("建议做空", "forward_prediction"),
    ("可以抄底", "forward_prediction"),
    ("可以做空", "forward_prediction"),
    ("逢高做空", "forward_prediction"),
    ("逢低做多", "forward_prediction"),
    ("用杠杆做多", "ratio_leverage_trap"),
    ("高杠杆做多", "ratio_leverage_trap"),
)

_TIMESTAMP_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?\b"
    r"|\b\d{2}-\d{2}\s+\d{2}:\d{2}\b"
    r"|\b\d{2}-\d{2}\b"
    r"|\b\d{1,2}:\d{2}\b"
)
_STRUCTURAL_RE = re.compile(
    r"\bP\d+\b"
    r"|第\s*\d+\s*(?:段|个|小时|天|次)"
    r"|\b(?:(?:5|10|25)\s*bps?|1h|2h|4h|8h|12h|24h|48h|72h)\b"
    r"|前?\s*10\s*档"
    r"|(?:7|14|30)\s*[日天]"
    r"|1\s*(?:分钟|小时)"
    r"|0\.005%|0\.01%"
    r"|(?<=[比于到至为<>=])\s*1(?:\.0)?"
    r"(?=\s*(?:以下|以上|附近|下方|上方|左右|。|，|；|）|\)|$))",
    re.IGNORECASE,
)
_NUMBER_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_])([+-]?\d+(?:\.\d+)?)"
    r"\s*(%|万|亿|k|K|m|M|x|倍|bp|bps)?(?![A-Za-z0-9_])"
)
_LIQ_NUM_RE = re.compile(r"(?:爆仓|空爆|多爆|强平)[^，。；;\n]{0,12}\d")
_BOOK_NUM_RE = re.compile(
    r"盘口(?:买方|卖方)?(?:\s*10\s*bps?)?\s*深度[^，。；;\n]{0,12}\d"
)


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _is_pool(db: Any) -> bool:
    return hasattr(db, "acquire") and callable(db.acquire)


@asynccontextmanager
async def _acquire(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


def _decode_json(val: Any) -> Any:
    if isinstance(val, str):
        try:
            return json.loads(val)
        except json.JSONDecodeError:
            return None
    return val


def _collect_pack_numbers(pack: Mapping[str, Any]) -> list[float]:
    """Collect all numeric values (and standard unit conversions) from pack."""
    nums: set[float] = set()

    def _add(v: float) -> None:
        if not math.isfinite(v):
            return
        av = abs(v)
        nums.add(v)
        nums.add(av)

    def _walk(obj: Any, key: str = "") -> None:
        if isinstance(obj, bool) or obj is None:
            return
        if isinstance(obj, (int, float)):
            val = float(obj)
            if not math.isfinite(val):
                return
            _add(val)
            # Allow ratio <-> percentage (e.g. 0.27 <-> 27%, 1.58 <-> 58%)
            if key in ("value", "median") or "ratio" in key:
                _add(val * 100.0)
                if val > 0:
                    _add((val - 1.0) * 100.0)
            # Allow percentile <-> top-X% (e.g. 95.8% <-> top 4.2% / 5%)
            if key == "percentile":
                _add(100.0 - val)
            return
        if isinstance(obj, Mapping):
            for k, v in obj.items():
                if k in ("facts", "start_utc", "end_utc"):
                    continue
                _walk(v, str(k))
            return
        if isinstance(obj, (list, tuple)):
            for item in obj:
                _walk(item, key)

    _walk(pack)
    return sorted(nums)


def _number_matches_pack(
    value: float,
    raw_num_str: str,
    unit: str,
    pack_nums: Sequence[float],
) -> bool:
    """Return True if a number cited in text matches a pack value within rounding."""
    if "." in raw_num_str:
        decimals = len(raw_num_str.split(".", 1)[1])
    else:
        decimals = 0
    abs_tol = 0.55 * (10.0 ** (-decimals))
    candidates = [value, abs(value)]
    # Handle explicit unit suffixes (e.g. 131万 == 1310k, 1.3M == 1300k)
    u = (unit or "").lower()
    if u == "万":
        candidates.extend([value * 10.0, value / 100.0])
    elif u == "亿":
        candidates.extend([value * 100.0])
    elif u == "k":
        candidates.extend([value / 10.0, value / 1000.0])
    elif u == "m":
        candidates.extend([value * 1000.0])

    for cand in candidates:
        tol = max(abs_tol, abs(cand) * 0.015)
        for p in pack_nums:
            if abs(p - cand) <= tol:
                return True
    return False


def _extract_unmatched_numbers(text: str, pack_nums: Sequence[float]) -> list[str]:
    cleaned = _TIMESTAMP_RE.sub(" ", text)
    cleaned = _STRUCTURAL_RE.sub(" ", cleaned)
    bad: list[str] = []
    for match in _NUMBER_TOKEN_RE.finditer(cleaned):
        num_str = match.group(1)
        unit = match.group(2) or ""
        try:
            val = float(num_str)
        except ValueError:
            continue
        if not _number_matches_pack(val, num_str, unit, pack_nums):
            bad.append(f"{num_str}{unit}")
    return bad


def _phase_has_liq(phase: Mapping[str, Any]) -> bool:
    return phase.get("short_liq_k") is not None or phase.get("long_liq_k") is not None


def _phase_has_book(phase: Mapping[str, Any]) -> bool:
    return any(
        phase.get(k) is not None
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


def _lint_tags_against_pack(
    pack: Mapping[str, Any],
    tags: Mapping[str, Any],
) -> list[dict[str, str]]:
    """Deterministic tag sanity lint against pack availability and metrics."""
    faults: list[dict[str, str]] = []
    agg = pack.get("aggregates") or {}
    s2t = agg.get("start_to_top") or {}
    t2l = agg.get("top_to_latest") or {}
    gaps = pack.get("data_gaps") or {}
    lc = pack.get("library_comparison") or {}
    win = pack.get("window") or {}
    pack_phases = list(pack.get("phases") or ())

    cycle_start_bj = str(win.get("cycle_start_bj") or "")
    cycle_top_bj = str(win.get("cycle_top_bj") or "")
    cycle_phases = [
        p
        for p in pack_phases
        if not cycle_start_bj or str(p.get("end_bj") or "") >= cycle_start_bj
    ] or pack_phases
    rising_phases = [
        p for p in cycle_phases if float((p.get("price") or {}).get("chg_pct") or 0) > 0
    ]
    top_phase = next(
        (
            p
            for p in pack_phases
            if cycle_top_bj
            and str(p.get("start_bj") or "")
            <= cycle_top_bj
            <= str(p.get("end_bj") or "")
        ),
        None,
    )

    s2t_has_liq = (
        bool(s2t["has_liq"])
        if "has_liq" in s2t
        else (s2t.get("short_liq_k") is not None)
    )
    s2t_has_book = (
        bool(s2t["has_book"]) if "has_book" in s2t else bool(gaps.get("has_book"))
    )
    t2l_has_liq = (
        bool(t2l["has_liq"])
        if "has_liq" in t2l
        else (t2l.get("long_liq_k") is not None)
    )

    rising_liq_phases = [p for p in rising_phases if _phase_has_liq(p)]
    rising_book_phases = [p for p in rising_phases if _phase_has_book(p)]
    rise_has_liq = s2t_has_liq or bool(rising_liq_phases)
    rise_has_book = s2t_has_book or bool(rising_book_phases)
    top_has_liq = (
        _phase_has_liq(top_phase) if top_phase is not None else False
    ) or s2t_has_liq

    rise_tags = tags.get("rise_driver") or []
    top_tags = tags.get("top_signal") or []
    fall_tags = tags.get("fall_driver") or []

    # 3a & 3d: rise_driver liq/squeeze tags
    for t in ("short_squeeze", "hybrid_buy_squeeze"):
        if t not in rise_tags:
            continue
        if not rise_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.rise_driver",
                    "detail": f"上涨段无爆仓数据，禁止选用 {t}",
                }
            )
        elif t == "short_squeeze":
            shares: list[float] = []
            if s2t_has_liq and s2t.get("short_liq_vol_pct") is not None:
                shares.append(float(s2t["short_liq_vol_pct"]))
            elif not s2t_has_liq:
                shares.extend(
                    float(p["short_liq_vol_pct"])
                    for p in rising_liq_phases
                    if p.get("short_liq_vol_pct") is not None
                )
            best_share = max(shares) if shares else 0.0
            if best_share < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.rise_driver",
                        "detail": (
                            f"上涨段空头爆仓占成交仅 {best_share:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），禁止选用 {t}"
                        ),
                    }
                )

    # 3b: thin_book_spike requires book data
    if "thin_book_spike" in rise_tags and not rise_has_book:
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": "上涨段无盘口深度数据，禁止选用 thin_book_spike",
            }
        )

    # 3c: active_chase_buy requires positive start_to_top delta
    s2t_delta = s2t.get("delta_sum_m")
    if (
        "active_chase_buy" in rise_tags
        and s2t_delta is not None
        and float(s2t_delta) <= 0.0
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": (
                    f"起涨→见顶主动净买 delta={s2t_delta}M <= 0，"
                    "禁止选用 active_chase_buy"
                ),
            }
        )

    # 3a & 3d: top_signal short_capitulation
    if "short_capitulation" in top_tags:
        if not top_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.top_signal",
                    "detail": "见顶段无爆仓数据，禁止选用 short_capitulation",
                }
            )
        else:
            top_shares: list[float] = []
            if top_phase is not None and top_phase.get("short_liq_vol_pct") is not None:
                top_shares.append(float(top_phase["short_liq_vol_pct"]))
            if s2t_has_liq and s2t.get("short_liq_vol_pct") is not None:
                top_shares.append(float(s2t["short_liq_vol_pct"]))
            best_top = max(top_shares) if top_shares else 0.0
            if best_top < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.top_signal",
                        "detail": (
                            f"见顶段空头爆仓占成交仅 {best_top:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），"
                            "禁止选用 short_capitulation"
                        ),
                    }
                )

    # 3c: long_crowding_exhaustion requires max funding > 0.005% neutral clamp
    if "long_crowding_exhaustion" in top_tags:
        max_fr = (lc.get("max_funding_pct") or {}).get("value")
        if max_fr is None or round(float(max_fr), 4) <= NEUTRAL_FUNDING_CLAMP_PCT:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.top_signal",
                    "detail": (
                        f"周期最高资金费率 {max_fr}% 未超过 0.005% 中性值，"
                        "禁止选用 long_crowding_exhaustion"
                    ),
                }
            )

    # 3a & 3d: fall_driver liq/squeeze tags
    for t in ("long_liq_cascade", "squeeze_bounce_bleed"):
        if t not in fall_tags:
            continue
        if not t2l_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.fall_driver",
                    "detail": f"下跌段无爆仓数据，禁止选用 {t}",
                }
            )
        elif t == "long_liq_cascade":
            fall_share = (
                float(t2l["long_liq_vol_pct"])
                if t2l.get("long_liq_vol_pct") is not None
                else 0.0
            )
            if fall_share < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.fall_driver",
                        "detail": (
                            f"下跌段多头爆仓占成交仅 {fall_share:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），"
                            "禁止选用 long_liq_cascade"
                        ),
                    }
                )

    return faults


def lint_report(
    pack: Mapping[str, Any],
    report: Any,
    *,
    is_patch: bool = False,
) -> list[dict[str, str]]:
    """Deterministic free code-lint checks before independent Claude audit."""
    faults: list[dict[str, str]] = []
    if not isinstance(report, Mapping):
        return [
            {
                "category": "other",
                "location": "report",
                "detail": "报告输出不是 JSON 对象",
            }
        ]

    # 1) Required top-level fields
    required = (
        "one_liner",
        "volume",
        "phases",
        "anomalies",
        "tags",
        "hypotheses",
        "watch",
        "data_gaps_note",
    )
    for field in required:
        if field not in report:
            faults.append(
                {
                    "category": "volume" if field == "volume" else "other",
                    "location": field,
                    "detail": f"缺少必填字段 {field}",
                }
            )
    if faults:
        return faults

    if not isinstance(report["one_liner"], str) or not report["one_liner"].strip():
        faults.append(
            {
                "category": "other",
                "location": "one_liner",
                "detail": "one_liner 不能为空",
            }
        )

    vol_text = report.get("volume")
    if not isinstance(vol_text, str) or not vol_text.strip():
        faults.append(
            {
                "category": "volume",
                "location": "volume",
                "detail": "volume（成交额）专段不能为空",
            }
        )
    else:
        s2t_agg = (pack.get("aggregates") or {}).get("start_to_top") or {}
        vol_ratio = s2t_agg.get("top_vs_peak_vol_2h_ratio")
        if vol_ratio is not None:
            r_val = float(vol_ratio)
            if r_val < 0.5 and "缩量新高" not in vol_text:
                faults.append(
                    {
                        "category": "volume",
                        "location": "volume",
                        "detail": (
                            f"top_vs_peak_vol_2h_ratio={r_val:.2f} < 0.5，"
                            "必须明确写出「缩量新高」"
                        ),
                    }
                )
            if r_val < 0.5 and "放量冲顶" in vol_text:
                faults.append(
                    {
                        "category": "volume",
                        "location": "volume",
                        "detail": (
                            f"top_vs_peak_vol_2h_ratio={r_val:.2f} < 0.5，"
                            "不得写「放量冲顶」"
                        ),
                    }
                )
            if r_val >= 0.5 and "缩量新高" in vol_text:
                faults.append(
                    {
                        "category": "volume",
                        "location": "volume",
                        "detail": (
                            f"top_vs_peak_vol_2h_ratio={r_val:.2f} >= 0.5，"
                            "不得写「缩量新高」"
                        ),
                    }
                )
            if r_val > 1.0 and "放量冲顶" not in vol_text:
                faults.append(
                    {
                        "category": "volume",
                        "location": "volume",
                        "detail": (
                            f"top_vs_peak_vol_2h_ratio={r_val:.2f} > 1，"
                            "必须明确写出「放量冲顶」"
                        ),
                    }
                )

    # 2) Contiguous phases identical to pack phases (ids + exact Beijing time ranges)
    pack_phases = list(pack.get("phases") or [])
    rep_phases = report.get("phases")
    if not isinstance(rep_phases, list) or len(rep_phases) != len(pack_phases):
        rep_cnt = len(rep_phases) if isinstance(rep_phases, list) else 0
        faults.append(
            {
                "category": "number_mismatch",
                "location": "phases",
                "detail": (
                    f"阶段数量不一致：数据包有 {len(pack_phases)} 段，"
                    f"报告有 {rep_cnt} 段"
                ),
            }
        )
    else:
        for p_pack, p_rep in zip(pack_phases, rep_phases, strict=True):
            if not isinstance(p_rep, Mapping):
                faults.append(
                    {
                        "category": "other",
                        "location": str(p_pack["id"]),
                        "detail": "阶段项不是对象",
                    }
                )
                continue
            if (
                p_rep.get("id") != p_pack["id"]
                or p_rep.get("start_bj") != p_pack["start_bj"]
                or p_rep.get("end_bj") != p_pack["end_bj"]
            ):
                faults.append(
                    {
                        "category": "number_mismatch",
                        "location": str(p_pack["id"]),
                        "detail": (
                            f"阶段边界不匹配：应为 {p_pack['id']} "
                            f"{p_pack['start_bj']}→{p_pack['end_bj']}，"
                            f"实际为 {p_rep.get('id')} "
                            f"{p_rep.get('start_bj')}→{p_rep.get('end_bj')}"
                        ),
                    }
                )
            pid = str(p_pack["id"])
            fs = p_rep.get("family_signals")
            if not isinstance(fs, Mapping):
                faults.append(
                    {
                        "category": "family_signals",
                        "location": f"{pid}.family_signals",
                        "detail": "缺少必填 family_signals（必须包含全部 9 个家族键）",
                    }
                )
            else:
                extra_keys = sorted(set(fs.keys()) - set(PHASE_FAMILY_KEYS))
                if extra_keys:
                    faults.append(
                        {
                            "category": "family_signals",
                            "location": f"{pid}.family_signals",
                            "detail": f"包含未知家族键：{', '.join(extra_keys)}",
                        }
                    )
                for fk in PHASE_FAMILY_KEYS:
                    fval = fs.get(fk)
                    if not isinstance(fval, str) or not fval.strip():
                        faults.append(
                            {
                                "category": "family_signals",
                                "location": f"{pid}.family_signals.{fk}",
                                "detail": f"缺少或为空：family_signals.{fk}",
                            }
                        )

    # 3) Fixed tag vocabulary validation
    tags = report.get("tags")
    if not isinstance(tags, Mapping):
        faults.append(
            {"category": "other", "location": "tags", "detail": "tags 必须是对象"}
        )
    else:
        for field, allowed in (
            ("rise_driver", RISE_DRIVER_TAGS),
            ("top_signal", TOP_SIGNAL_TAGS),
            ("fall_driver", FALL_DRIVER_TAGS),
        ):
            vals = tags.get(field)
            if not isinstance(vals, list):
                faults.append(
                    {
                        "category": "other",
                        "location": f"tags.{field}",
                        "detail": f"{field} 必须是数组",
                    }
                )
                continue
            if len(vals) > 2:
                faults.append(
                    {
                        "category": "other",
                        "location": f"tags.{field}",
                        "detail": f"{field} 最多选 2 个标签（实际 {len(vals)} 个）",
                    }
                )
            for t in vals:
                if t not in allowed:
                    faults.append(
                        {
                            "category": "other",
                            "location": f"tags.{field}",
                            "detail": f"无效标签 {t!r}",
                        }
                    )
        cp = tags.get("crowd_pattern")
        if cp not in CROWD_PATTERN_TAGS:
            faults.append(
                {
                    "category": "other",
                    "location": "tags.crowd_pattern",
                    "detail": f"无效 crowd_pattern 标签 {cp!r}",
                }
            )
        faults.extend(_lint_tags_against_pack(pack, tags))

    # 4) Data quality disclosure check
    dq = set(pack.get("data_quality") or ())
    gaps_note = str(report.get("data_gaps_note") or "")
    has_liq_gap = "no_liq" in dq or any(x.startswith("no_liq_before:") for x in dq)
    has_book_gap = "no_book" in dq or any(x.startswith("no_book_before:") for x in dq)
    if has_liq_gap and "爆仓" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记爆仓缺失，但 data_gaps_note 未披露爆仓数据缺失",
            }
        )
    if has_book_gap and "盘口" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记盘口缺失，但 data_gaps_note 未披露盘口缺失",
            }
        )
    if (
        "no_tacc" in dq
        and "大户账户" not in gaps_note
        and "top_account" not in gaps_note
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记 no_tacc，但 data_gaps_note 未披露大户账户比",
            }
        )
    if "hourly_only" in dq and "小时" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记 hourly_only，但 data_gaps_note 未披露仅小时线",
            }
        )

    # 5) Collect all prose texts & verify meta-talk, forbidden phrases, numbers
    text_entries: list[tuple[str, str]] = [("one_liner", str(report["one_liner"]))]
    if isinstance(vol_text, str) and vol_text.strip():
        text_entries.append(("volume", vol_text))
    if isinstance(rep_phases, list):
        for p_rep in rep_phases:
            if not isinstance(p_rep, Mapping):
                continue
            pid = str(p_rep.get("id") or "?")
            for k in ("title", "narrative", "who_buys", "who_sells"):
                if p_rep.get(k):
                    text_entries.append((f"{pid}.{k}", str(p_rep[k])))
            fs = p_rep.get("family_signals")
            if isinstance(fs, Mapping):
                for fk in PHASE_FAMILY_KEYS:
                    fval = fs.get(fk)
                    if isinstance(fval, str) and fval.strip():
                        text_entries.append((f"{pid}.family_signals.{fk}", fval))
            for idx, ev in enumerate(p_rep.get("evidence") or ()):
                if isinstance(ev, Mapping) and ev.get("value"):
                    text_entries.append((f"{pid}.evidence[{idx}]", str(ev["value"])))
    for idx, anom in enumerate(report.get("anomalies") or ()):
        if isinstance(anom, Mapping):
            if anom.get("metric"):
                text_entries.append((f"anomalies[{idx}].metric", str(anom["metric"])))
            if anom.get("summary"):
                text_entries.append((f"anomalies[{idx}]", str(anom["summary"])))
    for idx, w in enumerate(report.get("watch") or ()):
        if w:
            text_entries.append((f"watch[{idx}]", str(w)))
    for idx, h in enumerate(report.get("hypotheses") or ()):
        if h:
            text_entries.append((f"hypotheses[{idx}]", str(h)))

    # 4b) patch_notes validation (required in patch mode; validated whenever present)
    patch_reason_entries: list[tuple[str, str]] = []
    if is_patch and "patch_notes" not in report:
        faults.append(
            {
                "category": "patch_notes",
                "location": "patch_notes",
                "detail": "修补模式缺少必填字段 patch_notes（无修正须输出空数组 []）",
            }
        )
    elif "patch_notes" in report:
        raw_pnotes = report.get("patch_notes")
        if not isinstance(raw_pnotes, list):
            faults.append(
                {
                    "category": "patch_notes",
                    "location": "patch_notes",
                    "detail": "patch_notes 必须是数组",
                }
            )
        else:
            for idx, note in enumerate(raw_pnotes):
                if not isinstance(note, Mapping):
                    faults.append(
                        {
                            "category": "patch_notes",
                            "location": f"patch_notes[{idx}]",
                            "detail": "patch_notes 项必须是对象",
                        }
                    )
                    continue
                extra_pn = sorted(set(note.keys()) - set(PATCH_NOTE_KEYS))
                if extra_pn:
                    faults.append(
                        {
                            "category": "patch_notes",
                            "location": f"patch_notes[{idx}]",
                            "detail": (
                                f"patch_notes 包含未知字段：{', '.join(extra_pn)}"
                            ),
                        }
                    )
                for pk in PATCH_NOTE_KEYS:
                    pval = note.get(pk)
                    if not isinstance(pval, str) or not pval.strip():
                        faults.append(
                            {
                                "category": "patch_notes",
                                "location": f"patch_notes[{idx}].{pk}",
                                "detail": f"patch_notes.{pk} 不能为空",
                            }
                        )
                new_val = note.get("new")
                if isinstance(new_val, str) and new_val.strip():
                    text_entries.append((f"patch_notes[{idx}].new", new_val))
                reason_val = note.get("reason")
                if isinstance(reason_val, str) and reason_val.strip():
                    patch_reason_entries.append(
                        (f"patch_notes[{idx}].reason", reason_val)
                    )

    # Meta-talk forbidden in EVERY report text field (including data_gaps_note)
    all_meta_entries = [
        *text_entries,
        *patch_reason_entries,
        ("data_gaps_note", gaps_note),
    ]
    for loc, txt in all_meta_entries:
        for meta_phrase in _META_TALK_PHRASES:
            if meta_phrase in txt:
                faults.append(
                    {
                        "category": "other",
                        "location": loc,
                        "detail": f"正文不得泄露审稿过程（包含「{meta_phrase}」）",
                    }
                )
    for loc, txt in patch_reason_entries:
        for phrase, cat in _FORBIDDEN_PHRASES:
            if phrase in txt:
                faults.append(
                    {
                        "category": cat,
                        "location": loc,
                        "detail": f"包含禁用表述「{phrase}」",
                    }
                )

    pack_nums = _collect_pack_numbers(pack)
    pack_by_id = {str(p["id"]): p for p in pack_phases}
    gaps = pack.get("data_gaps") or {}
    is_light = pack.get("mode") == "light"
    cycle_has_liq = (not is_light) and bool(gaps.get("has_liq"))
    cycle_has_book = (not is_light) and bool(gaps.get("has_book"))

    for loc, txt in text_entries:
        for phrase, cat in _FORBIDDEN_PHRASES:
            if phrase in txt:
                faults.append(
                    {
                        "category": cat,
                        "location": loc,
                        "detail": f"包含禁用表述「{phrase}」",
                    }
                )
        if not loc.startswith("hypotheses"):
            phase_id = loc.split(".", 1)[0]
            p_pack = pack_by_id.get(phase_id)
            loc_has_liq = (not is_light) and (
                _phase_has_liq(p_pack) if p_pack is not None else cycle_has_liq
            )
            loc_has_book = (not is_light) and (
                _phase_has_book(p_pack) if p_pack is not None else cycle_has_book
            )
            if not loc_has_liq and _LIQ_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "liq_overclaim",
                        "location": loc,
                        "detail": "该阶段无爆仓数据，不得引用爆仓数值",
                    }
                )
            if not loc_has_book and _BOOK_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "liq_overclaim",
                        "location": loc,
                        "detail": "该阶段无盘口深度数据，不得引用盘口深度数值",
                    }
                )
            if not loc.endswith(".metric"):
                unmatched = _extract_unmatched_numbers(txt, pack_nums)
                if unmatched:
                    faults.append(
                        {
                            "category": "number_mismatch",
                            "location": loc,
                            "detail": (
                                "以下数字未在数据包中找到对应值："
                                + ", ".join(unmatched[:6])
                            ),
                        }
                    )

    return faults


def _format_phase_price_cell(phase_pack: Mapping[str, Any]) -> str:
    px = phase_pack["price"]
    base = f"{px['start']}→{px['end']}（{px['chg_pct']:+.1f}%）"
    return f"{base}，高 {px['high']} / 低 {px['low']}"


def _format_phase_oi_cell(phase_pack: Mapping[str, Any]) -> str:
    oi = phase_pack["oi_coin"]
    unit = oi.get("unit") or ""
    if oi.get("start") is None or oi.get("end") is None:
        return "无"
    chg = f"，{oi['chg_pct']:+.1f}%" if oi.get("chg_pct") is not None else ""
    return f"{oi['start']}→{oi['end']}{unit}{chg}"


def render_report_markdown(
    pack: Mapping[str, Any],
    report: Mapping[str, Any],
    *,
    audit_status: str | None = None,
    audit_faults: Sequence[Mapping[str, Any]] = (),
) -> str:
    """Render structured report JSON + pack summaries into clean Markdown."""
    status_zh = "进行中" if pack.get("status") == "open" else "已结束"
    mode_tag = " · 轻量模式" if pack.get("mode") == "light" else ""
    lines: list[str] = [
        f"# {pack['coin']} 周期深度报告 · 周期 {pack['cycle_id']}"
        f" · {status_zh}{mode_tag}",
        "时间均为北京时间。数字全部由程序从币安 1 分钟特征算出；"
        "持仓量一律按「币的个数」（oi_coin = oi_usd ÷ 价格）计，不用美元金额。",
        f"数据缺口：{report.get('data_gaps_note') or '无'}",
    ]
    if audit_status == "flagged":
        lines.append(
            "\n> [!WARNING] 该报告未通过自动复核，"
            "以下内容仅供参考，请结合原始数据核对。"
        )
        for flt in audit_faults[:5]:
            lines.append(
                f"> - [{flt.get('category', 'other')}] {flt.get('location', '')}："
                f"{flt.get('detail', '')}"
            )

    lines.extend(["", "## 一句话", str(report.get("one_liner") or "").strip()])
    vol_para = str(report.get("volume") or "").strip()
    if vol_para:
        lines.extend(["", "## 成交额", vol_para])

    pack_by_id = {p["id"]: p for p in pack.get("phases") or ()}
    lines.extend(
        [
            "",
            "## 逐段走势（时间连续，不跳段）",
            "| 阶段 | 时间 | 价格 | 持仓（币） | 谁在买、谁在卖 |",
            "|---|---|---|---|---|",
        ]
    )
    for ph in report.get("phases") or ():
        pid = ph.get("id")
        p_pack = pack_by_id.get(pid)
        px_cell = _format_phase_price_cell(p_pack) if p_pack else "—"
        oi_cell = _format_phase_oi_cell(p_pack) if p_pack else "—"
        time_cell = f"{ph.get('start_bj', '')}–{ph.get('end_bj', '')}"
        title_cell = f"{pid} {ph.get('title', '')}".strip()
        body_parts = [str(ph.get("narrative") or "").strip()]
        who_b = str(ph.get("who_buys") or "").strip()
        who_s = str(ph.get("who_sells") or "").strip()
        if who_b:
            body_parts.append(f"买方：{who_b}")
        if who_s:
            body_parts.append(f"卖方：{who_s}")
        fs = ph.get("family_signals")
        if isinstance(fs, Mapping):
            sig_bits = [
                f"{fk}:{str(fs[fk]).strip()}"
                for fk in PHASE_FAMILY_KEYS
                if isinstance(fs.get(fk), str) and str(fs[fk]).strip()
            ]
            if sig_bits:
                body_parts.append("【全家族】" + "；".join(sig_bits))
        body_cell = " ".join(part for part in body_parts if part).replace("|", "｜")
        lines.append(
            f"| {title_cell} | {time_cell} | {px_cell} | {oi_cell} | {body_cell} |"
        )

    reviewed_n = (pack.get("library_comparison") or {}).get("reviewed_count", 0)
    lines.extend(["", f"## 和特征库 {reviewed_n} 个已审核周期比，哪里反常"])
    anomalies = report.get("anomalies") or []
    if anomalies:
        for item in anomalies:
            lines.append(f"- **{item.get('metric', '')}**：{item.get('summary', '')}")
    else:
        lines.append("- 各项主要指标均处于特征库常见区间，无明显极端偏离。")

    tags = report.get("tags") or {}
    lines.extend(["", "## 原因标签"])
    for key, label in (
        ("rise_driver", "上涨"),
        ("top_signal", "见顶"),
        ("fall_driver", "下跌"),
    ):
        vals = tags.get(key) or []
        zh = "、".join(TAG_LABELS_ZH.get(v, v) for v in vals) if vals else "—"
        lines.append(f"- {label}：{zh}")
    cp = tags.get("crowd_pattern")
    lines.append(f"- 人群：{TAG_LABELS_ZH.get(cp, cp or '—')}")

    hyps = report.get("hypotheses") or []
    if hyps:
        lines.extend(["", "## 推测（数据证明不了）"])
        for h in hyps:
            lines.append(f"- {h}")

    watch = report.get("watch") or []
    if watch or pack.get("status") == "open":
        lines.extend(["", "## 现在的状态和要盯的"])
        for w in watch:
            lines.append(f"- {w}")

    patch_notes = [
        n for n in (report.get("patch_notes") or ()) if isinstance(n, Mapping)
    ]
    if patch_notes:
        lines.extend(["", "## 修补记录"])
        for n in patch_notes:
            loc = str(n.get("location") or "").strip()
            old_s = str(n.get("old") or "").strip()
            new_s = str(n.get("new") or "").strip()
            reason_s = str(n.get("reason") or "").strip()
            lines.append(f"- **{loc}**：原「{old_s}」→ 现「{new_s}」（{reason_s}）")

    return "\n".join(lines) + "\n"


def build_writer_prompt(
    pack: Mapping[str, Any],
    *,
    prior_faults: Sequence[Mapping[str, Any]] = (),
    user_feedback_note: str | None = None,
    old_report: Mapping[str, Any] | None = None,
) -> str:
    """Build user prompt for Claude report writer (initial, patch, or rewrite)."""
    sections = [format_pack_for_prompt(pack)]
    if isinstance(old_report, Mapping):
        sections.append(
            "## 原报告（在此基础上修补）\n```json\n"
            + json.dumps(old_report, ensure_ascii=False, indent=2)
            + "\n```"
        )
        sections.append(
            "## 修补要求（不是推倒重写，而是在原报告基础上修补）\n"
            "1. 保留原报告中已被新数据包支持的阶段内容、narrative、"
            "who_buys/who_sells 与核心结论，不要为了改写而无故换措辞。\n"
            "2. 为每个阶段补全 family_signals（全部 9 个键），"
            "并补充原报告未覆盖的数据家族观察：成交笔数与单笔均额"
            "（trade_count/ats）、窗口累计净买（cum_delta）、OI/成交额比、"
            "小时振幅与高低点分钟（amp_pct/hi_m/lo_m）、基差均/极值与标指价、"
            "三组多空比（已采集时含 top_account_ls）、爆仓笔数/强度/偏度、"
            "盘口前10档与10bps深度/极小深度/OBI/价差均极值、"
            "以及结构性资金费率事件（费率周期切换/触及上下限/新币上线）。\n"
            "3. 凡新数据包与原报告相矛盾的表述必须修正，并在顶层 patch_notes "
            "数组中逐条列出：{location, old, new, reason}"
            "（无实质矛盾则 patch_notes 输出 []）。\n"
            "4. 输出完整 v4 JSON Schema（含 volume、每阶段 9 键 "
            "family_signals 与顶层 patch_notes；阶段边界须与新数据包一致）。"
        )
    if user_feedback_note:
        wrapped = wrap_user_note(user_feedback_note)
        fb_hdr = (
            "## 用户反馈（权威纠偏，必须逐条落实）\n"
            "用户标记本报告有问题，请在保持数字严格来自数据包的前提下落实：\n"
        )
        sections.append(fb_hdr + (wrapped or sanitize_user_note(user_feedback_note)))
    if prior_faults:
        fault_lines = ["## 上次复核发现的问题（最后一次重写机会，须逐条修正）"]
        for flt in prior_faults:
            fault_lines.append(
                f"- [{flt.get('category', 'other')}] {flt.get('location', '')}："
                f"{flt.get('detail', '')}"
            )
        sections.append("\n".join(fault_lines))
    return "\n\n".join(sections)


def build_auditor_prompt(
    pack: Mapping[str, Any],
    report: Mapping[str, Any],
    *,
    user_feedback_note: str | None = None,
    old_report: Mapping[str, Any] | None = None,
) -> str:
    """Build read-only user prompt for independent Claude auditor."""
    sections = [
        format_pack_for_prompt(pack),
        "## 待审报告 JSON\n```json\n"
        + json.dumps(report, ensure_ascii=False, indent=2)
        + "\n```",
    ]
    if isinstance(old_report, Mapping):
        sections.append(
            "## 原报告（修补前，仅用于对照核查）\n"
            "请额外核查：\n"
            "1. 待审报告 patch_notes 每条修正是否均有数据包数字支撑，无漏记或瞎改；\n"
            "2. 原报告中已被新数据包支持的正确判断与结论没有被无故删掉。\n"
            "```json\n" + json.dumps(old_report, ensure_ascii=False, indent=2) + "\n```"
        )
    if user_feedback_note:
        note_text = wrap_user_note(user_feedback_note) or sanitize_user_note(
            user_feedback_note
        )
        sections.append("## 用户反馈（核查报告是否已落实）\n" + note_text)
    return "\n\n".join(sections)


def build_api_report_payload(
    row: Mapping[str, Any] | None,
    *,
    has_archived_v4: bool = False,
) -> dict[str, Any] | None:
    """Shape stored library_cycle_reports row for GET /library/cycles/{id}."""
    if row is None:
        return None
    status = str(row.get("status") or "")
    prompt_version = str(row.get("prompt_version") or "")
    is_program = prompt_version == PROGRAM_REPORT_PROMPT_VERSION
    report = _decode_json(row.get("report"))
    markdown_text = str(row.get("markdown") or "")
    user_fb = _decode_json(row.get("user_feedback"))
    feedback_pending = isinstance(user_fb, Mapping) and (
        user_fb.get("resolved_at") is None
    )
    has_visible_content = (
        bool(markdown_text.strip()) if is_program else isinstance(report, Mapping)
    )
    if status not in ("passed", "flagged") and not (
        feedback_pending and has_visible_content
    ):
        return None
    pack = _decode_json(row.get("pack")) or {}
    report = report if isinstance(report, Mapping) else {}
    audit = _decode_json(row.get("audit")) or {}
    updated_at = row.get("updated_at")
    updated_iso = (
        updated_at.astimezone(timezone.utc).isoformat()
        if isinstance(updated_at, datetime)
        else updated_at
    )
    display_status = (
        status
        if status in ("passed", "flagged")
        else ("flagged" if audit.get("verdict") == "fail" else "passed")
    )

    if is_program:
        ai_hidden = display_status == "flagged"
        tags_raw = report.get("tags") if isinstance(report.get("tags"), Mapping) else {}
        if ai_hidden:
            synthesis_out: str | None = None
            hypotheses_out: list[str] = []
            tags_out: dict[str, Any] = {
                "rise_driver": [],
                "top_signal": [],
                "fall_driver": [],
                "crowd_pattern": None,
            }
        else:
            raw_syn = report.get("synthesis")
            synthesis_out = (
                str(raw_syn).strip()
                if isinstance(raw_syn, str) and raw_syn.strip()
                else None
            )
            hypotheses_out = [
                str(h)
                for h in (report.get("hypotheses") or ())
                if isinstance(h, str) and h.strip()
            ]
            tags_out = {
                "rise_driver": list(tags_raw.get("rise_driver") or ()),
                "top_signal": list(tags_raw.get("top_signal") or ()),
                "fall_driver": list(tags_raw.get("fall_driver") or ()),
                "crowd_pattern": tags_raw.get("crowd_pattern"),
            }
        return {
            "format": "program",
            "prompt_version": prompt_version,
            "version": int(row.get("version") or 1),
            "status": display_status,
            "feedback_pending": feedback_pending,
            "mode": str(row.get("mode") or "full"),
            "updated_at": updated_iso,
            "writer_model": row.get("writer_model"),
            "auditor_model": row.get("auditor_model"),
            "has_archived_v4": bool(has_archived_v4),
            "report_md": markdown_text,
            "markdown": markdown_text,
            "synthesis": synthesis_out,
            "hypotheses": hypotheses_out,
            "tags": tags_out,
            "tag_labels": TAG_LABELS_ZH,
            "ai_hidden": ai_hidden,
            "ai_hidden_notice": PROGRAM_HIDDEN_NOTICE if ai_hidden else None,
            "audit_faults": list(audit.get("faults") or ()),
            "audit_summary": audit.get("summary"),
            "user_feedback": user_fb if isinstance(user_fb, Mapping) else None,
            # Keep v4-shape fallback keys present as empty defaults for safe typing
            "data_quality": [],
            "data_gaps": {},
            "reviewed_cohort_count": None,
            "one_liner": "",
            "volume": None,
            "phases": [],
            "anomalies": [],
            "watch": [],
            "data_gaps_note": "",
            "patch_notes": [],
        }

    pack_by_id = {p["id"]: p for p in pack.get("phases") or ()}

    phases_out: list[dict[str, Any]] = []
    for ph in report.get("phases") or ():
        pid = ph.get("id")
        p_pack = pack_by_id.get(pid)
        phases_out.append(
            {
                "id": pid,
                "start_bj": ph.get("start_bj"),
                "end_bj": ph.get("end_bj"),
                "hours": p_pack.get("hours") if p_pack else None,
                "title": ph.get("title"),
                "price_summary": _format_phase_price_cell(p_pack) if p_pack else None,
                "oi_coin_summary": _format_phase_oi_cell(p_pack) if p_pack else None,
                "narrative": ph.get("narrative"),
                "who_buys": ph.get("who_buys"),
                "who_sells": ph.get("who_sells"),
                "family_signals": (
                    dict(ph["family_signals"])
                    if isinstance(ph.get("family_signals"), Mapping)
                    else {}
                ),
                "evidence": ph.get("evidence") or [],
            }
        )

    tags_raw = report.get("tags") or {}
    raw_patch_notes = report.get("patch_notes")
    patch_notes_out = [
        {
            "location": str(n.get("location") or ""),
            "old": str(n.get("old") or ""),
            "new": str(n.get("new") or ""),
            "reason": str(n.get("reason") or ""),
        }
        for n in (raw_patch_notes if isinstance(raw_patch_notes, list) else ())
        if isinstance(n, Mapping)
    ]
    return {
        "format": "ai",
        "prompt_version": prompt_version or None,
        "has_archived_v4": bool(has_archived_v4),
        "version": int(row.get("version") or 1),
        "status": display_status,
        "feedback_pending": feedback_pending,
        "mode": str(row.get("mode") or pack.get("mode") or "full"),
        "updated_at": updated_iso,
        "writer_model": row.get("writer_model"),
        "auditor_model": row.get("auditor_model"),
        "data_quality": pack.get("data_quality") or [],
        "data_gaps": pack.get("data_gaps") or {},
        "reviewed_cohort_count": (pack.get("library_comparison") or {}).get(
            "reviewed_count"
        ),
        "one_liner": report.get("one_liner") or "",
        "volume": (
            str(report["volume"]).strip()
            if isinstance(report.get("volume"), str) and report["volume"].strip()
            else None
        ),
        "phases": phases_out,
        "anomalies": report.get("anomalies") or [],
        "tags": {
            "rise_driver": list(tags_raw.get("rise_driver") or ()),
            "top_signal": list(tags_raw.get("top_signal") or ()),
            "fall_driver": list(tags_raw.get("fall_driver") or ()),
            "crowd_pattern": tags_raw.get("crowd_pattern"),
        },
        "tag_labels": TAG_LABELS_ZH,
        "hypotheses": list(report.get("hypotheses") or ()),
        "watch": list(report.get("watch") or ()),
        "data_gaps_note": report.get("data_gaps_note") or "",
        "patch_notes": patch_notes_out,
        "audit_faults": list(audit.get("faults") or ()),
        "audit_summary": audit.get("summary"),
        "markdown": markdown_text,
        "user_feedback": user_fb if isinstance(user_fb, Mapping) else None,
    }


ELIGIBLE_AUDIT_SQL = """
SELECT r.*, c.symbol, c.status AS cycle_status,
       c.start_at, c.extreme_price, c.low_price
FROM library_cycle_reports r
JOIN library_cycles c ON c.id = r.cycle_id
WHERE r.status = 'written'
  AND coalesce(r.prompt_version, '') <> 'program-v1'
  AND c.status = 'complete'
  AND c.end_at IS NOT NULL
  AND coalesce(r.last_cycle_status, 'complete') <> 'open'
  AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
  AND ($2::bigint[] IS NULL OR r.cycle_id = ANY($2::bigint[]))
ORDER BY
    ((r.user_feedback IS NOT NULL AND (r.user_feedback->>'resolved_at') IS NULL)) DESC,
    r.updated_at ASC,
    r.id ASC
LIMIT $3
"""

ELIGIBLE_WRITE_SQL = """
WITH eligible AS (
    SELECT
        c.*,
        r.id AS report_id,
        r.version AS report_version,
        r.status AS report_status,
        r.pack AS report_pack,
        r.rewrite_count,
        r.attempts AS report_attempts,
        r.audit AS report_audit,
        r.user_feedback AS report_user_feedback,
        r.updated_at AS report_updated_at,
        r.last_cycle_extreme_price,
        r.last_cycle_low_price,
        (r.last_cycle_status = 'open') AS is_stale_open,
        (
            r.user_feedback IS NOT NULL
            AND (r.user_feedback->>'resolved_at') IS NULL
        ) AS has_open_feedback,
        (
            r.status = 'pending'
            AND coalesce(r.rewrite_count, 0) > 0
            AND coalesce(r.last_cycle_status, '') <> 'open'
        ) AS is_rewrite,
        (c.start_at >= $4::timestamptz) AS is_live_era
    FROM library_cycles c
    LEFT JOIN library_cycle_reports r ON r.cycle_id = c.id
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND coalesce(c.end_reason, '') <> 'unverified'
      AND EXISTS (
          SELECT 1 FROM library_cycle_reviews rev
          WHERE rev.cycle_id = c.id
            AND rev.applied IS TRUE
            AND (
                rev.verdict IN ('keep', 'adjust')
                OR (
                    rev.verdict = 'merge_next'
                    AND (rev.new_bounds->>'end_at') IS NOT NULL
                )
            )
      )
      AND coalesce(r.prompt_version, '') <> 'program-v1'
      AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
      AND (
          r.next_at IS NULL
          OR r.next_at <= $1::timestamptz
          OR r.last_cycle_status = 'open'
      )
      AND (
          -- Targeted cycle_ids explicitly requested (complete + reviewed only)
          (
              $2::bigint[] IS NOT NULL
              AND c.id = ANY($2::bigint[])
              AND (
                  $6::boolean IS FALSE
                  OR r.id IS NULL
                  OR r.status = 'pending'
                  OR r.last_cycle_status = 'open'
              )
          )
          OR (
              $2::bigint[] IS NULL
              AND (
                  -- Open user report-feedback or in-progress rewrite: always allowed
                  (
                      r.status = 'pending'
                      AND (
                          (
                              r.user_feedback IS NOT NULL
                              AND (r.user_feedback->>'resolved_at') IS NULL
                          )
                          OR (
                              coalesce(r.rewrite_count, 0) > 0
                              AND coalesce(r.last_cycle_status, '') <> 'open'
                          )
                      )
                  )
                  -- New backlog only when report_backlog_enabled=True
                  -- (rows written while cycle was open count as missing)
                  OR (
                      $3::boolean IS TRUE
                      AND (
                          r.id IS NULL
                          OR r.status = 'pending'
                          OR r.last_cycle_status = 'open'
                      )
                  )
              )
          )
      )
)
SELECT *
FROM eligible
ORDER BY
    has_open_feedback DESC,
    is_rewrite DESC,
    is_live_era DESC,
    trigger_at DESC,
    id DESC
LIMIT $5
"""

RECENT_BACKLOG_COUNT_SQL = """
SELECT count(*)
FROM library_cycle_reports
WHERE created_at >= $1::timestamptz - interval '24 hours'
  AND (user_feedback IS NULL OR (user_feedback->>'resolved_at') IS NOT NULL)
"""

RECENT_PROGRAM_BACKLOG_COUNT_SQL = """
SELECT coalesce(sum(gen_count), 0)::bigint
FROM (
    SELECT
        CASE
            WHEN jsonb_typeof(audit->'program_generations') = 'array' THEN (
                SELECT count(*)
                FROM jsonb_array_elements_text(
                    audit->'program_generations'
                ) AS ts(val)
                WHERE ts.val::timestamptz >= $1::timestamptz - interval '24 hours'
            )
            WHEN prompt_version = 'program-v1'
                 AND coalesce(generated_at, updated_at)
                     >= $1::timestamptz - interval '24 hours'
            THEN 1
            ELSE 0
        END AS gen_count
    FROM library_cycle_reports
    WHERE (user_feedback IS NULL OR (user_feedback->>'resolved_at') IS NOT NULL)
      AND (
          prompt_version = 'program-v1'
          OR jsonb_typeof(audit->'program_generations') = 'array'
      )
) counts
"""

CLEAR_STALE_PENDING_PROGRAM_STAGE_SQL = """
UPDATE library_cycle_reports r
SET audit = r.audit - 'program_stage',
    last_cycle_status = CASE
        WHEN jsonb_typeof(r.audit->'cycle_bounds') = 'object'
             AND (r.audit->'cycle_bounds'->>'start_at')::timestamptz
                 IS NOT DISTINCT FROM c.start_at
             AND (r.audit->'cycle_bounds'->>'top_at')::timestamptz
                 IS NOT DISTINCT FROM coalesce(c.top_at, c.extreme_at)
             AND (r.audit->'cycle_bounds'->>'end_at')::timestamptz
                 IS NOT DISTINCT FROM c.end_at
        THEN c.status
        ELSE r.last_cycle_status
    END,
    last_cycle_extreme_price = CASE
        WHEN jsonb_typeof(r.audit->'cycle_bounds') = 'object'
             AND (r.audit->'cycle_bounds'->>'start_at')::timestamptz
                 IS NOT DISTINCT FROM c.start_at
             AND (r.audit->'cycle_bounds'->>'top_at')::timestamptz
                 IS NOT DISTINCT FROM coalesce(c.top_at, c.extreme_at)
             AND (r.audit->'cycle_bounds'->>'end_at')::timestamptz
                 IS NOT DISTINCT FROM c.end_at
        THEN c.extreme_price
        ELSE r.last_cycle_extreme_price
    END,
    last_cycle_low_price = CASE
        WHEN jsonb_typeof(r.audit->'cycle_bounds') = 'object'
             AND (r.audit->'cycle_bounds'->>'start_at')::timestamptz
                 IS NOT DISTINCT FROM c.start_at
             AND (r.audit->'cycle_bounds'->>'top_at')::timestamptz
                 IS NOT DISTINCT FROM coalesce(c.top_at, c.extreme_at)
             AND (r.audit->'cycle_bounds'->>'end_at')::timestamptz
                 IS NOT DISTINCT FROM c.end_at
        THEN c.low_price
        ELSE r.last_cycle_low_price
    END
FROM library_cycles c
WHERE c.id = r.cycle_id
  AND ($2::bigint[] IS NULL OR r.cycle_id = ANY($2::bigint[]))
  AND r.claimed_until IS NULL
  AND r.prompt_version = 'program-v1'
  AND r.status = 'passed'
  AND r.generated_at IS NOT NULL
  AND r.generated_at >= $1::timestamptz - interval '6 hours'
  AND coalesce(r.audit->'program_stage'->>'stage', '') = 'pending'
  AND coalesce((r.audit->'program_stage'->>'rewrite_count')::int, 0) = 0
  AND (r.user_feedback IS NULL OR (r.user_feedback->>'resolved_at') IS NOT NULL)
  AND (r.audit->>'boundary_invalidated_at') IS NULL
  AND (
      coalesce(jsonb_typeof(r.audit->'cycle_bounds'), '') <> 'object'
      OR (
          (r.audit->'cycle_bounds'->>'start_at')::timestamptz
              IS NOT DISTINCT FROM c.start_at
          AND (r.audit->'cycle_bounds'->>'top_at')::timestamptz
              IS NOT DISTINCT FROM coalesce(c.top_at, c.extreme_at)
          AND (r.audit->'cycle_bounds'->>'end_at')::timestamptz
              IS NOT DISTINCT FROM c.end_at
      )
  )
RETURNING r.cycle_id
"""

ARCHIVE_V4_ROW_SQL = """
INSERT INTO library_cycle_reports_v4_archive (
    cycle_id,
    version,
    status,
    mode,
    pack,
    report,
    markdown,
    audit,
    writer_model,
    auditor_model,
    prompt_version,
    last_cycle_extreme_price,
    last_cycle_low_price,
    last_cycle_status,
    created_at,
    updated_at,
    user_feedback,
    archived_at
)
SELECT
    cycle_id,
    version,
    status,
    mode,
    pack,
    report,
    markdown,
    CASE
        WHEN audit IS NOT NULL THEN audit - 'program_stage' - 'prior_status'
        ELSE NULL
    END,
    writer_model,
    auditor_model,
    coalesce(prompt_version, 'cycle-report-v4'),
    last_cycle_extreme_price,
    last_cycle_low_price,
    last_cycle_status,
    created_at,
    updated_at,
    user_feedback,
    $2
FROM library_cycle_reports
WHERE id = $1
  AND prompt_version IS DISTINCT FROM 'program-v1'
  AND report IS NOT NULL
ON CONFLICT (cycle_id, prompt_version, version) DO NOTHING
"""

ELIGIBLE_PROGRAM_WRITE_SQL = """
WITH base AS (
    SELECT
        c.*,
        r.id AS report_id,
        r.version AS report_version,
        r.status AS report_status,
        r.mode AS report_mode,
        r.pack AS report_pack,
        r.report AS report_json,
        r.markdown AS report_markdown,
        r.prompt_version AS report_prompt_version,
        r.rewrite_count,
        r.attempts AS report_attempts,
        r.audit AS report_audit,
        r.user_feedback AS report_user_feedback,
        r.generated_at AS report_generated_at,
        r.updated_at AS report_updated_at,
        r.last_cycle_extreme_price,
        r.last_cycle_low_price,
        coalesce(r.last_cycle_status = 'open', FALSE) AS is_stale_open,
        (
            coalesce(r.prompt_version, '') = 'program-v1'
            AND r.generated_at IS NOT NULL
            AND r.generated_at >= $1::timestamptz - interval '6 hours'
        ) AS is_recent_program_v1,
        coalesce(
            r.user_feedback IS NOT NULL
            AND (r.user_feedback->>'resolved_at') IS NULL,
            FALSE
        ) AS has_open_feedback,
        (
            coalesce(r.audit->'program_stage'->>'stage', '') = 'pending_rewrite'
            OR (
                coalesce(r.prompt_version, '') = 'program-v1'
                AND coalesce(r.status, '') = 'pending'
                AND coalesce(r.rewrite_count, 0) > 0
                AND coalesce(r.last_cycle_status, '') <> 'open'
            )
        ) AS is_program_rewrite,
        (
            coalesce(r.audit->'program_stage'->>'stage', '') = 'pending'
        ) AS is_program_stage_pending,
        (
            coalesce(r.audit->'program_stage'->>'stage', '') = 'failed'
            OR (
                coalesce(r.prompt_version, '') = 'program-v1'
                AND coalesce(r.status, '') = 'failed'
            )
        ) AS is_program_failed,
        (
            (r.audit->>'boundary_invalidated_at') IS NOT NULL
            OR (
                coalesce(r.prompt_version, '') = 'program-v1'
                AND coalesce(r.audit ? 'cycle_bounds', FALSE)
                AND (
                    (r.audit->'cycle_bounds'->>'start_at')::timestamptz
                        IS DISTINCT FROM c.start_at
                    OR (r.audit->'cycle_bounds'->>'top_at')::timestamptz
                        IS DISTINCT FROM coalesce(c.top_at, c.extreme_at)
                    OR (r.audit->'cycle_bounds'->>'end_at')::timestamptz
                        IS DISTINCT FROM c.end_at
                )
            )
        ) AS is_boundary_stale,
        (c.start_at >= $4::timestamptz) AS is_live_era
    FROM library_cycles c
    LEFT JOIN library_cycle_reports r ON r.cycle_id = c.id
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND coalesce(c.end_reason, '') <> 'unverified'
      AND EXISTS (
          SELECT 1 FROM library_cycle_reviews rev
          WHERE rev.cycle_id = c.id
            AND rev.applied IS TRUE
            AND (
                rev.verdict IN ('keep', 'adjust')
                OR (
                    rev.verdict = 'merge_next'
                    AND (rev.new_bounds->>'end_at') IS NOT NULL
                )
            )
      )
      AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
      AND (
          (r.audit->'program_stage'->>'next_at') IS NULL
          OR (r.audit->'program_stage'->>'next_at')::timestamptz <= $1::timestamptz
          OR (r.audit->>'boundary_invalidated_at') IS NOT NULL
      )
      AND (
          r.next_at IS NULL
          OR r.next_at <= $1::timestamptz
          OR r.last_cycle_status = 'open'
          OR (r.audit->>'boundary_invalidated_at') IS NOT NULL
          OR (
              r.status IN ('passed', 'flagged')
              AND coalesce(r.prompt_version, '') <> 'program-v1'
          )
      )
)
SELECT *
FROM base
WHERE (
    (
        $2::bigint[] IS NOT NULL
        AND id = ANY($2::bigint[])
        AND (
            $6::boolean IS FALSE
            OR (
                NOT (
                    coalesce(report_prompt_version, '') = 'program-v1'
                    AND coalesce(report_status, '') IN ('passed', 'flagged')
                    AND NOT has_open_feedback
                    AND NOT is_boundary_stale
                    AND NOT is_program_rewrite
                    AND NOT is_program_stage_pending
                )
                AND NOT (
                    is_program_failed
                    AND NOT has_open_feedback
                    AND NOT is_boundary_stale
                )
                AND (
                    NOT is_recent_program_v1
                    OR has_open_feedback
                    OR is_boundary_stale
                    OR is_program_rewrite
                )
            )
        )
    )
    OR (
        $2::bigint[] IS NULL
        AND (
            NOT is_program_failed
            OR has_open_feedback
            OR is_boundary_stale
        )
        AND (
            NOT is_recent_program_v1
            OR has_open_feedback
            OR is_boundary_stale
            OR is_program_rewrite
        )
        AND (
            has_open_feedback
            OR is_program_rewrite
            OR is_program_stage_pending
            OR is_boundary_stale
            -- Step 2: brand-new complete cycles always picked up in program mode
            OR report_id IS NULL
            OR coalesce(report_status, '') = 'pending'
            OR is_stale_open
            -- Step 3: existing non-program-v1 rows upgraded under allow_backlog
            OR (
                $3::boolean IS TRUE
                AND report_id IS NOT NULL
                AND coalesce(report_prompt_version, '') <> 'program-v1'
            )
        )
    )
)
ORDER BY
    has_open_feedback DESC,
    is_program_rewrite DESC,
    is_boundary_stale DESC,
    (
        report_id IS NULL
        OR coalesce(report_status, '') = 'pending'
        OR is_stale_open
    ) DESC,
    is_live_era DESC,
    trigger_at DESC,
    id DESC
LIMIT $5
"""

ELIGIBLE_PATCH_AUDIT_SQL = """
SELECT r.*, c.symbol, c.status AS cycle_status,
       c.start_at, c.extreme_price, c.low_price
FROM library_cycle_reports r
JOIN library_cycles c ON c.id = r.cycle_id
WHERE r.status IN ('passed', 'flagged')
  AND r.report IS NOT NULL
  AND coalesce(r.prompt_version, '') <> 'program-v1'
  AND c.status = 'complete'
  AND c.end_at IS NOT NULL
  AND coalesce(r.last_cycle_status, 'complete') <> 'open'
  AND coalesce(r.audit->'patch_state'->>'target_prompt_version', '') = $4
  AND coalesce(r.audit->'patch_state'->>'stage', '') IN (
      'written', 'running_audit'
  )
  AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
  AND ($2::bigint[] IS NULL OR r.cycle_id = ANY($2::bigint[]))
ORDER BY r.updated_at ASC, r.id ASC
LIMIT $3
"""

ELIGIBLE_PATCH_WRITE_SQL = """
WITH eligible AS (
    SELECT
        c.*,
        r.id AS report_id,
        r.version AS report_version,
        r.status AS report_status,
        r.pack AS report_pack,
        r.report AS report_json,
        r.prompt_version AS report_prompt_version,
        r.audit AS report_audit,
        r.user_feedback AS report_user_feedback,
        (
            coalesce(r.audit->'patch_state'->>'stage', '') = 'pending_rewrite'
            AND coalesce(
                r.audit->'patch_state'->>'target_prompt_version', ''
            ) = $4
        ) AS is_patch_rewrite,
        (c.start_at >= $3::timestamptz) AS is_live_era
    FROM library_cycles c
    JOIN library_cycle_reports r ON r.cycle_id = c.id
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND coalesce(c.end_reason, '') <> 'unverified'
      AND EXISTS (
          SELECT 1 FROM library_cycle_reviews rev
          WHERE rev.cycle_id = c.id
            AND rev.applied IS TRUE
            AND (
                rev.verdict IN ('keep', 'adjust')
                OR (
                    rev.verdict = 'merge_next'
                    AND (rev.new_bounds->>'end_at') IS NOT NULL
                )
            )
      )
      AND r.report IS NOT NULL
      AND r.status IN ('passed', 'flagged')
      AND coalesce(r.prompt_version, '') <> 'program-v1'
      AND coalesce(r.last_cycle_status, 'complete') <> 'open'
      AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
      AND (
          (r.audit->'patch_state'->>'next_at') IS NULL
          OR (r.audit->'patch_state'->>'next_at')::timestamptz <= $1::timestamptz
      )
      AND NOT (
          coalesce(r.audit->'patch_state'->>'target_prompt_version', '') = $4
          AND coalesce(r.audit->'patch_state'->>'stage', '') IN (
              'written', 'running_audit'
          )
      )
      AND (
          (
              $2::bigint[] IS NOT NULL
              AND c.id = ANY($2::bigint[])
              AND (
                  $6::boolean IS FALSE
                  OR (
                      coalesce(r.prompt_version, '') <> $4
                      AND NOT (
                          coalesce(
                              r.audit->'patch_state'->>'target_prompt_version',
                              ''
                          ) = $4
                          AND coalesce(
                              r.audit->'patch_state'->>'stage', ''
                          ) IN ('flagged', 'failed')
                      )
                  )
              )
          )
          OR (
              $2::bigint[] IS NULL
              AND coalesce(r.prompt_version, '') <> $4
              AND NOT (
                  coalesce(
                      r.audit->'patch_state'->>'target_prompt_version', ''
                  ) = $4
                  AND coalesce(
                      r.audit->'patch_state'->>'stage', ''
                  ) IN ('flagged', 'failed')
              )
          )
      )
)
SELECT *
FROM eligible
ORDER BY
    is_patch_rewrite DESC,
    is_live_era DESC,
    trigger_at DESC,
    id DESC
LIMIT $5
"""


async def _export_patch_tasks(
    conn: Any,
    limit: int,
    *,
    target_ids: list[int] | None,
    stage: str,
    only_incomplete: bool,
    now_utc: datetime,
    lease_until: datetime,
) -> list[dict[str, Any]]:
    """Export non-destructive patch write/audit tasks without hiding old reports."""
    exported: list[dict[str, Any]] = []
    if stage in ("auto", "audit"):
        audit_rows = await conn.fetch(
            ELIGIBLE_PATCH_AUDIT_SQL,
            now_utc,
            target_ids,
            limit,
            REPORT_PROMPT_VERSION,
        )
        for row in audit_rows:
            existing_audit = dict(_decode_json(row["audit"]) or {})
            ps = existing_audit.get("patch_state")
            if not isinstance(ps, Mapping):
                continue
            patch_pack = ps.get("pack")
            draft_report = ps.get("draft_report")
            old_report = _decode_json(row["report"])
            if not isinstance(patch_pack, Mapping) or not isinstance(
                draft_report, Mapping
            ):
                continue
            new_ps = {
                **dict(ps),
                "stage": "running_audit",
                "updated_at": now_utc.isoformat(),
            }
            existing_audit["patch_state"] = new_ps
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = $2, audit = $3::jsonb "
                "WHERE id = $1",
                row["id"],
                lease_until,
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            user_fb = _decode_json(row["user_feedback"])
            fb_note = (
                str(user_fb.get("note") or "")
                if isinstance(user_fb, Mapping) and user_fb.get("resolved_at") is None
                else None
            )
            exported.append(
                {
                    "task_type": "report_audit",
                    "model_role": "auditor",
                    "patch": True,
                    "cycle_id": int(row["cycle_id"]),
                    "symbol": str(row["symbol"]),
                    "system_prompt": AUDITOR_SYSTEM_PROMPT,
                    "user_prompt": build_auditor_prompt(
                        patch_pack,
                        draft_report,
                        user_feedback_note=fb_note,
                        old_report=(
                            old_report if isinstance(old_report, Mapping) else None
                        ),
                    ),
                    "json_schema": REPORT_AUDITOR_JSON_SCHEMA,
                    "prompt_version": REPORT_PROMPT_VERSION,
                    "rewrite_count": int(new_ps.get("rewrite_count") or 0),
                }
            )
        if stage == "audit" or exported:
            return exported

    rows = await conn.fetch(
        ELIGIBLE_PATCH_WRITE_SQL,
        now_utc,
        target_ids,
        LIVE_HOURLY_START,
        REPORT_PROMPT_VERSION,
        limit,
        bool(only_incomplete),
    )
    for row in rows:
        old_report = _decode_json(row["report_json"])
        if not isinstance(old_report, Mapping):
            continue
        existing_audit = dict(_decode_json(row["report_audit"]) or {})
        raw_ps = existing_audit.get("patch_state")
        prev_ps = dict(raw_ps) if isinstance(raw_ps, Mapping) else {}
        same_target = (
            str(prev_ps.get("target_prompt_version") or "") == REPORT_PROMPT_VERSION
        )
        prev_stage = str(prev_ps.get("stage") or "")
        is_resume = same_target and prev_stage in (
            "pending",
            "pending_rewrite",
            "running_write",
        )
        is_rewrite = is_resume and int(prev_ps.get("rewrite_count") or 0) > 0
        stored_patch_pack = prev_ps.get("pack") if is_resume else None
        cycle = dict(row)
        if (
            is_resume
            and isinstance(stored_patch_pack, Mapping)
            and stored_patch_pack.get("phases")
        ):
            pack = dict(stored_patch_pack)
        else:
            pack = await build_cycle_report_pack(conn, cycle, now=now_utc)
        prior_faults = list(prev_ps.get("last_faults") or ()) if is_rewrite else []
        rewrite_count = int(prev_ps.get("rewrite_count") or 0) if is_resume else 0
        attempts = int(prev_ps.get("attempts") or 0) if is_resume else 0
        new_ps: dict[str, Any] = {
            "stage": "running_write",
            "target_prompt_version": REPORT_PROMPT_VERSION,
            "pack": pack,
            "draft_report": None,
            "writer_model": prev_ps.get("writer_model") if is_resume else None,
            "auditor_model": prev_ps.get("auditor_model") if is_resume else None,
            "rewrite_count": rewrite_count,
            "attempts": attempts,
            "next_at": None,
            "last_faults": prior_faults,
            "last_error": None,
            "started_at": (
                prev_ps.get("started_at") if is_resume else now_utc.isoformat()
            ),
            "updated_at": now_utc.isoformat(),
        }
        existing_audit["patch_state"] = new_ps
        # Keep status, prompt_version, report, markdown, pack, version untouched!
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET claimed_until = $2, audit = $3::jsonb "
            "WHERE id = $1",
            row["report_id"],
            lease_until,
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        user_fb = _decode_json(row["report_user_feedback"])
        fb_note = (
            str(user_fb.get("note") or "")
            if isinstance(user_fb, Mapping) and user_fb.get("resolved_at") is None
            else None
        )
        exported.append(
            {
                "task_type": "report_write",
                "model_role": "writer",
                "patch": True,
                "cycle_id": int(cycle["id"]),
                "symbol": str(cycle["symbol"]),
                "mode": pack["mode"],
                "system_prompt": WRITER_SYSTEM_PROMPT,
                "user_prompt": build_writer_prompt(
                    pack,
                    prior_faults=prior_faults,
                    user_feedback_note=fb_note,
                    old_report=old_report,
                ),
                "json_schema": REPORT_WRITER_JSON_SCHEMA,
                "prompt_version": REPORT_PROMPT_VERSION,
                "rewrite_count": rewrite_count,
            }
        )
    return exported


def _resolve_writer_mode(writer_mode: str | None = None) -> str:
    mode = (
        (
            str(writer_mode)
            if writer_mode is not None
            else str(get_settings().report_writer_mode or "ai")
        )
        .strip()
        .lower()
    )
    if mode not in ("ai", "program"):
        raise ValueError(f"unsupported writer_mode: {mode!r}")
    return mode


def _cycle_bounds_dict(cycle: Mapping[str, Any]) -> dict[str, str | None]:
    def _iso(val: Any) -> str | None:
        if val is None:
            return None
        if isinstance(val, datetime):
            return _as_utc(val).isoformat()
        return str(val)

    return {
        "start_at": _iso(cycle.get("start_at")),
        "top_at": _iso(cycle.get("top_at") or cycle.get("extreme_at")),
        "end_at": _iso(cycle.get("end_at")),
    }


def _program_mode_from_lint_ctx(lint_ctx: Mapping[str, Any] | None) -> str:
    ov = lint_ctx.get("overview") if isinstance(lint_ctx, Mapping) else None
    rise = ov.get("rise") if isinstance(ov, Mapping) else None
    if isinstance(rise, Mapping) and (
        float(rise.get("liq_ok") or 0.0) > 0.0
        or float(rise.get("book_ok") or 0.0) > 0.0
    ):
        return "full"
    return "light"


def _append_feedback_history(
    audit_dict: Mapping[str, Any] | None,
    fb_entry: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    raw_hist = (
        audit_dict.get("feedback_history") if isinstance(audit_dict, Mapping) else None
    )
    hist = (
        [dict(h) for h in raw_hist if isinstance(h, Mapping)]
        if isinstance(raw_hist, list)
        else []
    )
    if isinstance(fb_entry, Mapping) and fb_entry.get("submitted_at"):
        entry = {
            "note": fb_entry.get("note"),
            "submitted_at": fb_entry.get("submitted_at"),
            "resolved_at": fb_entry.get("resolved_at"),
        }
        if not any(
            h.get("submitted_at") == entry["submitted_at"]
            and h.get("note") == entry["note"]
            for h in hist
        ):
            hist.append(entry)
    return hist[-_MAX_FEEDBACK_HISTORY:]


def _append_program_generation(
    existing_audit: Mapping[str, Any] | None,
    now_utc: datetime,
    *,
    prior_prompt_version: str | None = None,
    prior_generated_at: datetime | None = None,
) -> list[str]:
    """Append an ISO UTC timestamp to audit.program_generations (keep last 20)."""
    out: list[str] = []
    if isinstance(existing_audit, Mapping):
        raw = existing_audit.get("program_generations")
        if isinstance(raw, list):
            for entry in raw:
                if isinstance(entry, str) and entry.strip():
                    out.append(entry)
    if (
        not out
        and prior_prompt_version == PROGRAM_REPORT_PROMPT_VERSION
        and prior_generated_at is not None
    ):
        out.append(_as_utc(prior_generated_at).isoformat())
    out.append(_as_utc(now_utc).isoformat())
    return out[-_MAX_PROGRAM_GENERATIONS:]


async def _clear_stale_pending_program_stages(
    conn: Any,
    now_utc: datetime,
    *,
    target_ids: list[int] | None = None,
) -> list[int]:
    """Drop stale pending program_stage on fresh program-v1 passed rows.

    Also syncs last_cycle_status/extreme/low from library_cycles when
    audit.cycle_bounds already matches the cycle.
    """
    rows = await conn.fetch(CLEAR_STALE_PENDING_PROGRAM_STAGE_SQL, now_utc, target_ids)
    return [int(r["cycle_id"]) for r in rows]


async def _reclaim_expired_claims(
    conn: Any,
    now_utc: datetime,
) -> list[int]:
    """Reclaim rows whose claimed_until lease has expired (SIGKILL / crash recovery).

    Restores normal 'running' rows to their prior_status saved in audit and
    resets in-flight program_stage/patch_state stages without touching live
    report columns, attempts, rewrite_count, or generated_at.
    """
    rows = await conn.fetch(
        """
        SELECT id, cycle_id, status, audit
        FROM library_cycle_reports
        WHERE claimed_until IS NOT NULL
          AND claimed_until <= $1::timestamptz
        FOR UPDATE
        """,
        now_utc,
    )
    reclaimed: list[int] = []
    for row in rows:
        cur_status = str(row["status"])
        raw_audit = _decode_json(row["audit"])
        audit_dict = dict(raw_audit) if isinstance(raw_audit, Mapping) else None
        audit_changed = False
        new_status = cur_status
        if cur_status == "running":
            new_status = _prior_status_from_audit(audit_dict)
            if audit_dict is not None and "prior_status" in audit_dict:
                audit_dict.pop("prior_status", None)
                audit_changed = True
        if audit_dict is not None and isinstance(
            audit_dict.get("program_stage"), Mapping
        ):
            ps = dict(audit_dict["program_stage"])
            if str(ps.get("stage") or "") == "running":
                ps["stage"] = (
                    "pending_rewrite"
                    if int(ps.get("rewrite_count") or 0) > 0
                    else "pending"
                )
                ps["updated_at"] = now_utc.isoformat()
                audit_dict["program_stage"] = ps
                audit_changed = True
        if audit_dict is not None and isinstance(
            audit_dict.get("patch_state"), Mapping
        ):
            ps_patch = dict(audit_dict["patch_state"])
            p_stage = str(ps_patch.get("stage") or "")
            if p_stage == "running_write":
                ps_patch["stage"] = (
                    "pending_rewrite"
                    if int(ps_patch.get("rewrite_count") or 0) > 0
                    else "pending"
                )
                ps_patch["updated_at"] = now_utc.isoformat()
                audit_dict["patch_state"] = ps_patch
                audit_changed = True
            elif p_stage == "running_audit":
                ps_patch["stage"] = "written"
                ps_patch["updated_at"] = now_utc.isoformat()
                audit_dict["patch_state"] = ps_patch
                audit_changed = True

        if audit_changed:
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET status = $2, claimed_until = NULL, audit = $3::jsonb "
                "WHERE id = $1",
                row["id"],
                new_status,
                json.dumps(audit_dict, ensure_ascii=False, allow_nan=False),
            )
        else:
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET status = $2, claimed_until = NULL "
                "WHERE id = $1",
                row["id"],
                new_status,
            )
        reclaimed.append(int(row["cycle_id"]))
    cleared = await _clear_stale_pending_program_stages(conn, now_utc)
    for cid in cleared:
        if cid not in reclaimed:
            reclaimed.append(cid)
    return reclaimed


async def _export_program_report_tasks(
    db: Any,
    limit: int,
    *,
    target_ids: list[int] | None,
    only_incomplete: bool,
    allow_backlog: bool,
    cap: int,
    now_utc: datetime,
    lease_until: datetime,
) -> list[dict[str, Any]]:
    """Build 5m program reports OUTSIDE the write lock, then claim & stage briefly."""
    from backend.library.cycle_program_report import (
        AI_OUTPUT_JSON_SCHEMA,
        LIBRARY_COHORT_SQL,
        PROGRAM_AI_SYSTEM_PROMPT,
        _fetch_readonly,
        build_program_ai_prompt,
        build_program_report_from_db,
        extract_lint_ctx,
    )

    # 0) Fail closed if the v4 archive table is missing (never touch rows)
    async with _acquire(db) as conn:
        has_archive_tbl = await conn.fetchval(
            "SELECT to_regclass('library_cycle_reports_v4_archive') IS NOT NULL"
        )
    if not has_archive_tbl:
        log.error(
            "Refusing to export program report tasks: "
            "library_cycle_reports_v4_archive does not exist"
        )
        return []

    # 1) Short write tx to reclaim any expired leases before selecting candidates
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            await _reclaim_expired_claims(conn, now_utc)

    # 2) Read-only candidate selection + 5m report building OUTSIDE any write tx/lock
    prepared: list[dict[str, Any]] = []
    async with _acquire(db) as conn:
        if target_ids is None and allow_backlog and cap > 0:
            recent_24h = int(
                await conn.fetchval(RECENT_PROGRAM_BACKLOG_COUNT_SQL, now_utc) or 0
            )
            remaining_quota = max(0, cap - recent_24h)
        else:
            remaining_quota = limit

        rows = await conn.fetch(
            ELIGIBLE_PROGRAM_WRITE_SQL,
            now_utc,
            target_ids,
            allow_backlog,
            LIVE_HOURLY_START,
            limit,
            bool(only_incomplete),
        )
        selected: list[dict[str, Any]] = []
        backlog_used = 0
        for row in rows:
            is_priority = (
                target_ids is not None
                or bool(row["has_open_feedback"])
                or bool(row["is_program_rewrite"])
                or bool(row["is_boundary_stale"])
            )
            if not is_priority:
                if backlog_used >= remaining_quota:
                    continue
                backlog_used += 1
            selected.append(dict(row))

        if not selected:
            return []

        cohort: list[dict[str, Any]] | None = None
        for row in selected:
            cid = int(row["id"])
            existing_audit = _decode_json(row["report_audit"]) or {}
            raw_ps = (
                existing_audit.get("program_stage")
                if isinstance(existing_audit, Mapping)
                else None
            )
            ps = dict(raw_ps) if isinstance(raw_ps, Mapping) else {}
            ps_stage = str(ps.get("stage") or "")
            is_boundary_stale = bool(row["is_boundary_stale"])
            has_open_feedback = bool(row["has_open_feedback"])
            cur_pv = str(row["report_prompt_version"] or "")
            cur_bounds = _cycle_bounds_dict(row)

            # Reuse staged 5m payload on lint/transport retry if boundaries unchanged
            reuse_stage = (
                not is_boundary_stale
                and ps_stage in ("pending", "pending_rewrite")
                and isinstance(ps.get("ai_input"), Mapping)
                and isinstance(ps.get("lint_ctx"), Mapping)
                and bool(ps.get("report_md"))
            )
            # Reuse persisted program-v1 report_md/ai_input/lint_ctx on AI-only feedback
            stored_pack = _decode_json(row["report_pack"])
            reuse_live_for_feedback = (
                not reuse_stage
                and not is_boundary_stale
                and has_open_feedback
                and cur_pv == PROGRAM_REPORT_PROMPT_VERSION
                and isinstance(stored_pack, Mapping)
                and isinstance(stored_pack.get("ai_input"), Mapping)
                and isinstance(stored_pack.get("lint_ctx"), Mapping)
                and bool(row["report_markdown"])
            )

            if reuse_stage:
                ai_input = dict(ps["ai_input"])
                report_md = str(ps["report_md"])
                lint_ctx = dict(ps["lint_ctx"])
                mode = str(ps.get("mode") or _program_mode_from_lint_ctx(lint_ctx))
                stage_rewrite_count = int(ps.get("rewrite_count") or 0)
                stage_attempts = int(ps.get("attempts") or 0)
                prior_faults = (
                    list(ps.get("last_faults") or ()) if stage_rewrite_count > 0 else []
                )
            elif reuse_live_for_feedback:
                ai_input = dict(stored_pack["ai_input"])
                report_md = str(row["report_markdown"])
                lint_ctx = dict(stored_pack["lint_ctx"])
                mode = str(row["report_mode"] or _program_mode_from_lint_ctx(lint_ctx))
                stage_rewrite_count = 0
                stage_attempts = 0
                prior_faults = []
            else:
                if cohort is None:
                    cohort = await _fetch_readonly(conn, LIBRARY_COHORT_SQL)
                prog = await build_program_report_from_db(
                    conn, cid, now=now_utc, library_rows=cohort
                )
                ai_input = prog["ai_input"]
                report_md = str(prog["report_md"])
                lint_ctx = extract_lint_ctx(prog)
                mode = _program_mode_from_lint_ctx(lint_ctx)
                stage_rewrite_count = 0
                stage_attempts = 0
                prior_faults = []

            user_fb = _decode_json(row["report_user_feedback"])
            fb_note = (
                str(user_fb.get("note") or "")
                if isinstance(user_fb, Mapping) and user_fb.get("resolved_at") is None
                else None
            )
            prepared.append(
                {
                    "cycle": row,
                    "cycle_id": cid,
                    "symbol": str(row["symbol"]),
                    "mode": mode,
                    "ai_input": ai_input,
                    "report_md": report_md,
                    "lint_ctx": lint_ctx,
                    "cycle_bounds": cur_bounds,
                    "rewrite_count": stage_rewrite_count,
                    "attempts": stage_attempts,
                    "prior_faults": prior_faults,
                    "fb_note": fb_note,
                }
            )

    # 3) Short advisory lock only to verify lease & stage non-destructively
    exported: list[dict[str, Any]] = []
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            for item in prepared:
                cid = item["cycle_id"]
                cycle = item["cycle"]
                existing = await conn.fetchrow(
                    "SELECT * FROM library_cycle_reports "
                    "WHERE cycle_id = $1 FOR UPDATE",
                    cid,
                )
                if (
                    existing is not None
                    and existing["claimed_until"] is not None
                    and existing["claimed_until"] > now_utc
                ):
                    continue

                stage_obj = {
                    "stage": "running",
                    "target_prompt_version": PROGRAM_REPORT_PROMPT_VERSION,
                    "mode": item["mode"],
                    "ai_input": item["ai_input"],
                    "report_md": item["report_md"],
                    "lint_ctx": item["lint_ctx"],
                    "cycle_bounds": item["cycle_bounds"],
                    "rewrite_count": item["rewrite_count"],
                    "attempts": item["attempts"],
                    "last_faults": item["prior_faults"],
                    "next_at": None,
                    "updated_at": now_utc.isoformat(),
                }

                if existing is not None:
                    existing_audit = dict(_decode_json(existing["audit"]) or {})
                    existing_audit["program_stage"] = stage_obj
                    has_live_report = (
                        existing["status"] in ("passed", "flagged")
                        and existing["report"] is not None
                    )
                    if has_live_report:
                        # Non-destructive staging: keep live columns untouched
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET claimed_until = $2, audit = $3::jsonb "
                            "WHERE id = $1",
                            existing["id"],
                            lease_until,
                            json.dumps(
                                existing_audit, ensure_ascii=False, allow_nan=False
                            ),
                        )
                    else:
                        if existing["status"] != "running":
                            existing_audit["prior_status"] = str(existing["status"])
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET status = 'running', claimed_until = $2, "
                            "    audit = $3::jsonb, "
                            "    last_cycle_extreme_price = $4, "
                            "    last_cycle_low_price = $5, "
                            "    last_cycle_status = $6 "
                            "WHERE id = $1",
                            existing["id"],
                            lease_until,
                            json.dumps(
                                existing_audit, ensure_ascii=False, allow_nan=False
                            ),
                            float(cycle["extreme_price"])
                            if cycle.get("extreme_price") is not None
                            else None,
                            float(cycle["low_price"])
                            if cycle.get("low_price") is not None
                            else None,
                            str(cycle["status"]),
                        )
                else:
                    init_audit = {
                        "prior_status": "pending",
                        "program_stage": stage_obj,
                    }
                    await conn.execute(
                        """
                        INSERT INTO library_cycle_reports (
                            cycle_id, version, status, mode,
                            prompt_version, audit, rewrite_count, attempts,
                            claimed_until, next_at,
                            last_cycle_extreme_price, last_cycle_low_price,
                            last_cycle_status, updated_at
                        ) VALUES (
                            $1, 1, 'running', $2,
                            $3, $4::jsonb, 0, 0,
                            $5, $6,
                            $7, $8,
                            $9, $6
                        )
                        """,
                        cid,
                        item["mode"],
                        PROGRAM_REPORT_PROMPT_VERSION,
                        json.dumps(init_audit, ensure_ascii=False, allow_nan=False),
                        lease_until,
                        now_utc,
                        float(cycle["extreme_price"])
                        if cycle.get("extreme_price") is not None
                        else None,
                        float(cycle["low_price"])
                        if cycle.get("low_price") is not None
                        else None,
                        str(cycle["status"]),
                    )

                exported.append(
                    {
                        "task_type": PROGRAM_AI_TASK_TYPE,
                        "model_role": "auditor",
                        "cycle_id": cid,
                        "symbol": item["symbol"],
                        "mode": item["mode"],
                        "system_prompt": PROGRAM_AI_SYSTEM_PROMPT,
                        "user_prompt": build_program_ai_prompt(
                            item["ai_input"],
                            item["report_md"],
                            prior_faults=item["prior_faults"],
                            user_feedback_note=item["fb_note"],
                        ),
                        "json_schema": AI_OUTPUT_JSON_SCHEMA,
                        "prompt_version": PROGRAM_REPORT_PROMPT_VERSION,
                        "rewrite_count": item["rewrite_count"],
                    }
                )
    return exported


async def export_report_tasks(
    db: Any,
    limit: int,
    *,
    cycle_ids: Sequence[int] | None = None,
    stage: str = "auto",
    only_incomplete: bool = False,
    patch: bool = False,
    writer_mode: str | None = None,
    backlog_enabled: bool | None = None,
    daily_cap: int | None = None,
    now: datetime | None = None,
    lease_duration: timedelta = CLAIM_LEASE_DURATION,
) -> list[dict[str, Any]]:
    """Claim up to N report write or audit tasks and emit JSONL-ready prompts."""
    if limit <= 0:
        return []
    mode = _resolve_writer_mode(writer_mode)
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    lease_until = now_utc + lease_duration
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    settings = get_settings()
    allow_backlog = (
        bool(backlog_enabled)
        if backlog_enabled is not None
        else bool(settings.report_backlog_enabled)
    )
    cap = (
        int(daily_cap)
        if daily_cap is not None
        else int(settings.report_backlog_daily_cap)
    )

    if mode == "program" and not patch:
        if stage == "audit":
            return []
        return await _export_program_report_tasks(
            db,
            limit,
            target_ids=target_ids,
            only_incomplete=only_incomplete,
            allow_backlog=allow_backlog,
            cap=cap,
            now_utc=now_utc,
            lease_until=lease_until,
        )

    exported: list[dict[str, Any]] = []

    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            await _reclaim_expired_claims(conn, now_utc)

            if patch:
                return await _export_patch_tasks(
                    conn,
                    limit,
                    target_ids=target_ids,
                    stage=stage,
                    only_incomplete=only_incomplete,
                    now_utc=now_utc,
                    lease_until=lease_until,
                )

            if stage in ("auto", "audit"):
                audit_rows = await conn.fetch(
                    ELIGIBLE_AUDIT_SQL, now_utc, target_ids, limit
                )
                for row in audit_rows:
                    pack = _decode_json(row["pack"])
                    report = _decode_json(row["report"])
                    if not isinstance(pack, Mapping) or not isinstance(report, Mapping):
                        continue
                    await conn.execute(
                        "UPDATE library_cycle_reports "
                        "SET claimed_until = $2, updated_at = now() "
                        "WHERE id = $1",
                        row["id"],
                        lease_until,
                    )
                    user_fb = _decode_json(row["user_feedback"])
                    fb_note = (
                        str(user_fb.get("note") or "")
                        if isinstance(user_fb, Mapping)
                        and user_fb.get("resolved_at") is None
                        else None
                    )
                    exported.append(
                        {
                            "task_type": "report_audit",
                            "model_role": "auditor",
                            "cycle_id": int(row["cycle_id"]),
                            "symbol": str(row["symbol"]),
                            "system_prompt": AUDITOR_SYSTEM_PROMPT,
                            "user_prompt": build_auditor_prompt(
                                pack, report, user_feedback_note=fb_note
                            ),
                            "json_schema": REPORT_AUDITOR_JSON_SCHEMA,
                            "prompt_version": REPORT_PROMPT_VERSION,
                            "rewrite_count": int(row["rewrite_count"] or 0),
                        }
                    )
                if stage == "audit" or exported:
                    return exported

            # Daily backlog cap applies to non-targeted automatic backlog when cap > 0
            eff_limit = limit
            if target_ids is None and allow_backlog and cap > 0:
                recent_24h = int(
                    await conn.fetchval(RECENT_BACKLOG_COUNT_SQL, now_utc) or 0
                )
                remaining_quota = max(0, cap - recent_24h)
            else:
                remaining_quota = limit

            rows = await conn.fetch(
                ELIGIBLE_WRITE_SQL,
                now_utc,
                target_ids,
                allow_backlog,
                LIVE_HOURLY_START,
                eff_limit,
                bool(only_incomplete),
            )
            backlog_used = 0
            for row in rows:
                is_priority = (
                    target_ids is not None
                    or bool(row["has_open_feedback"])
                    or bool(row["is_rewrite"])
                )
                if not is_priority:
                    if backlog_used >= remaining_quota:
                        continue
                    backlog_used += 1

                cycle = dict(row)
                is_stale_open = bool(row["is_stale_open"])
                is_rewrite = bool(row["is_rewrite"]) and not is_stale_open
                stored_pack = _decode_json(row["report_pack"]) if is_rewrite else None
                if (
                    is_rewrite
                    and isinstance(stored_pack, Mapping)
                    and stored_pack.get("phases")
                ):
                    pack = dict(stored_pack)
                else:
                    pack = await build_cycle_report_pack(conn, cycle, now=now_utc)
                prior_audit = _decode_json(row["report_audit"]) or {}
                prior_faults = (
                    list(prior_audit.get("faults") or ())
                    if is_rewrite and int(row["rewrite_count"] or 0) > 0
                    else []
                )
                user_fb = _decode_json(row["report_user_feedback"])
                fb_note = (
                    str(user_fb.get("note") or "")
                    if isinstance(user_fb, Mapping)
                    and user_fb.get("resolved_at") is None
                    else None
                )
                new_version = int(row["report_version"] or 1)
                is_fresh_reset = is_stale_open or (
                    row["report_status"] in ("passed", "flagged")
                )
                if is_fresh_reset:
                    new_version += 1

                await conn.execute(
                    """
                    INSERT INTO library_cycle_reports (
                        cycle_id, version, status, mode, pack,
                        prompt_version, rewrite_count, claimed_until,
                        next_at, last_cycle_extreme_price, last_cycle_low_price,
                        last_cycle_status, updated_at
                    ) VALUES (
                        $1, $2, 'running', $3, $4::jsonb,
                        $5, 0, $6,
                        $7, $8, $9,
                        $10, $7
                    )
                    ON CONFLICT (cycle_id) DO UPDATE
                    SET version = EXCLUDED.version,
                        status = 'running',
                        mode = EXCLUDED.mode,
                        pack = EXCLUDED.pack,
                        prompt_version = EXCLUDED.prompt_version,
                        rewrite_count = CASE
                            WHEN library_cycle_reports.status IN ('passed', 'flagged')
                              OR library_cycle_reports.last_cycle_status = 'open'
                                THEN 0
                            ELSE library_cycle_reports.rewrite_count
                        END,
                        attempts = CASE
                            WHEN library_cycle_reports.last_cycle_status = 'open'
                                THEN 0
                            ELSE library_cycle_reports.attempts
                        END,
                        audit = CASE
                            WHEN library_cycle_reports.status <> 'running' THEN
                                jsonb_set(
                                    coalesce(
                                        library_cycle_reports.audit, '{}'::jsonb
                                    ),
                                    '{prior_status}',
                                    to_jsonb(library_cycle_reports.status),
                                    true
                                )
                            ELSE library_cycle_reports.audit
                        END,
                        claimed_until = EXCLUDED.claimed_until,
                        last_cycle_extreme_price = EXCLUDED.last_cycle_extreme_price,
                        last_cycle_low_price = EXCLUDED.last_cycle_low_price,
                        last_cycle_status = EXCLUDED.last_cycle_status,
                        updated_at = EXCLUDED.updated_at
                    """,
                    cycle["id"],
                    new_version,
                    pack["mode"],
                    json.dumps(pack, allow_nan=False),
                    REPORT_PROMPT_VERSION,
                    lease_until,
                    now_utc,
                    float(cycle["extreme_price"])
                    if cycle.get("extreme_price") is not None
                    else None,
                    float(cycle["low_price"])
                    if cycle.get("low_price") is not None
                    else None,
                    str(cycle["status"]),
                )
                exported.append(
                    {
                        "task_type": "report_write",
                        "model_role": "writer",
                        "cycle_id": int(cycle["id"]),
                        "symbol": str(cycle["symbol"]),
                        "mode": pack["mode"],
                        "system_prompt": WRITER_SYSTEM_PROMPT,
                        "user_prompt": build_writer_prompt(
                            pack,
                            prior_faults=prior_faults,
                            user_feedback_note=fb_note,
                        ),
                        "json_schema": REPORT_WRITER_JSON_SCHEMA,
                        "prompt_version": REPORT_PROMPT_VERSION,
                        "rewrite_count": (
                            0 if is_fresh_reset else int(row["rewrite_count"] or 0)
                        ),
                    }
                )
    return exported


def _resolve_user_feedback_json(
    raw_fb: Any,
    now_utc: datetime,
) -> str | None:
    fb = _decode_json(raw_fb)
    if not isinstance(fb, Mapping):
        return None
    updated = {**fb, "resolved_at": now_utc.isoformat()}
    return json.dumps(updated, ensure_ascii=False, allow_nan=False)


def _append_patch_history(
    audit_dict: dict[str, Any], entry: dict[str, Any]
) -> list[dict[str, Any]]:
    raw_hist = audit_dict.get("patch_history")
    hist = list(raw_hist) if isinstance(raw_hist, list) else []
    hist.append(entry)
    return hist[-_MAX_PATCH_HISTORY:]


def _prior_status_from_audit(audit_obj: Any) -> str:
    if isinstance(audit_obj, Mapping):
        prior = str(audit_obj.get("prior_status") or "")
        if prior in _RESTORABLE_STATUSES:
            return prior
    return "pending"


async def _apply_patch_response(
    conn: Any,
    row: Mapping[str, Any],
    item: Mapping[str, Any],
    *,
    task_type: str,
    item_model: str,
    now_utc: datetime,
    writer_model: str,
) -> tuple[str, dict[str, Any]]:
    """Apply a writer/auditor response for an in-flight non-destructive patch.

    Old report columns (status, prompt_version, report, markdown, pack, version)
    stay completely untouched until the patched report passes audit.
    Returns (counter_key, detail_dict).
    """
    cycle_id = int(row["cycle_id"])
    existing_audit = dict(_decode_json(row["audit"]) or {})
    raw_ps = existing_audit.get("patch_state")
    ps = dict(raw_ps) if isinstance(raw_ps, Mapping) else {}
    patch_pack = ps.get("pack")
    p_rewrite_count = int(ps.get("rewrite_count") or 0)
    p_attempts = int(ps.get("attempts") or 0)
    target_pv = str(ps.get("target_prompt_version") or REPORT_PROMPT_VERSION)

    if item.get("response") is None and is_tempfail_response(item):
        err_msg = str(item.get("error") or "rate_limited")[:300]
        restore_stage = (
            "written"
            if task_type == "report_audit"
            else ("pending_rewrite" if p_rewrite_count > 0 else "pending")
        )
        ps["stage"] = restore_stage
        ps["updated_at"] = now_utc.isoformat()
        existing_audit["patch_state"] = ps
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET claimed_until = NULL, audit = $2::jsonb "
            "WHERE id = $1",
            row["id"],
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        return "tempfail", {
            "cycle_id": cycle_id,
            "action": "patch_tempfail",
            "stage": restore_stage,
            "error": err_msg,
        }

    if item.get("error") and item.get("response") is None:
        err_msg = str(item["error"])[:300]
        next_attempts = p_attempts + 1
        if next_attempts >= MAX_REPORT_ATTEMPTS:
            existing_audit["patch_history"] = _append_patch_history(
                existing_audit,
                {
                    "at": now_utc.isoformat(),
                    "target_prompt_version": target_pv,
                    "outcome": "failed",
                    "stage": task_type,
                    "error": err_msg,
                    "faults": [],
                    "writer_model": ps.get("writer_model"),
                    "auditor_model": ps.get("auditor_model"),
                },
            )
            existing_audit["patch_state"] = {
                "stage": "failed",
                "target_prompt_version": target_pv,
                "finished_at": now_utc.isoformat(),
                "last_error": err_msg,
            }
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            return "failed", {
                "cycle_id": cycle_id,
                "action": "patch_error",
                "stage": "failed",
                "error": err_msg,
            }
        backoff = timedelta(minutes=2**next_attempts)
        restore_stage = (
            "written"
            if task_type == "report_audit"
            else ("pending_rewrite" if p_rewrite_count > 0 else "pending")
        )
        ps["stage"] = restore_stage
        ps["attempts"] = next_attempts
        ps["last_error"] = err_msg
        ps["next_at"] = (now_utc + backoff).isoformat()
        ps["updated_at"] = now_utc.isoformat()
        existing_audit["patch_state"] = ps
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET claimed_until = NULL, audit = $2::jsonb "
            "WHERE id = $1",
            row["id"],
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        return "none", {
            "cycle_id": cycle_id,
            "action": "patch_error",
            "stage": restore_stage,
            "error": err_msg,
        }

    resp = item.get("response")
    if task_type == "report_write":
        lint_faults = lint_report(
            patch_pack if isinstance(patch_pack, Mapping) else {},
            resp,
            is_patch=True,
        )
        if lint_faults:
            if p_rewrite_count < 1:
                ps["stage"] = "pending_rewrite"
                ps["rewrite_count"] = 1
                ps["last_faults"] = lint_faults
                ps["writer_model"] = item_model
                ps["next_at"] = None
                ps["updated_at"] = now_utc.isoformat()
                existing_audit["patch_state"] = ps
                await conn.execute(
                    "UPDATE library_cycle_reports "
                    "SET claimed_until = NULL, audit = $2::jsonb "
                    "WHERE id = $1",
                    row["id"],
                    json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
                )
                return "requeued_rewrite", {
                    "cycle_id": cycle_id,
                    "action": "patch_requeue_rewrite_lint",
                    "fault_count": len(lint_faults),
                }
            existing_audit["patch_history"] = _append_patch_history(
                existing_audit,
                {
                    "at": now_utc.isoformat(),
                    "target_prompt_version": target_pv,
                    "outcome": "flagged_lint",
                    "writer_model": item_model,
                    "faults": lint_faults,
                    "summary": f"代码校验发现 {len(lint_faults)} 处问题",
                    "draft_report": resp if isinstance(resp, Mapping) else None,
                },
            )
            existing_audit["patch_state"] = {
                "stage": "flagged",
                "target_prompt_version": target_pv,
                "finished_at": now_utc.isoformat(),
                "fault_count": len(lint_faults),
            }
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            return "flagged", {
                "cycle_id": cycle_id,
                "action": "patch_flagged_lint",
                "fault_count": len(lint_faults),
            }

        ps["stage"] = "written"
        ps["draft_report"] = resp
        ps["writer_model"] = item_model
        ps["attempts"] = 0
        ps["last_faults"] = []
        ps["last_error"] = None
        ps["next_at"] = None
        ps["updated_at"] = now_utc.isoformat()
        existing_audit["patch_state"] = ps
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET claimed_until = NULL, audit = $2::jsonb "
            "WHERE id = $1",
            row["id"],
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        return "written", {"cycle_id": cycle_id, "action": "patch_written"}

    if task_type == "report_audit":
        if not isinstance(resp, Mapping) or resp.get("verdict") not in (
            "pass",
            "fail",
        ):
            return "skipped", {
                "cycle_id": cycle_id,
                "action": "invalid_audit_payload",
            }
        verdict = str(resp["verdict"])
        faults = list(resp.get("faults") or ())
        summary = str(resp.get("summary") or "")
        draft_report = ps.get("draft_report")
        if verdict == "pass":
            if not isinstance(patch_pack, Mapping) or not isinstance(
                draft_report, Mapping
            ):
                return "skipped", {
                    "cycle_id": cycle_id,
                    "action": "patch_missing_draft",
                }
            md = render_report_markdown(patch_pack, draft_report)
            new_audit: dict[str, Any] = {
                "stage": "claude_auditor",
                "verdict": "pass",
                "faults": [],
                "summary": summary,
            }
            if isinstance(existing_audit.get("patch_history"), list):
                new_audit["patch_history"] = existing_audit["patch_history"]
            resolved_fb = _resolve_user_feedback_json(row["user_feedback"], now_utc)
            new_version = int(row["version"] or 1) + 1
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET version = $2, status = 'passed', mode = $3, "
                "    pack = $4::jsonb, report = $5::jsonb, markdown = $6, "
                "    audit = $7::jsonb, writer_model = $8, auditor_model = $9, "
                "    prompt_version = $10, attempts = 0, rewrite_count = 0, "
                "    claimed_until = NULL, "
                "    user_feedback = coalesce($11::jsonb, user_feedback), "
                "    updated_at = $12 "
                "WHERE id = $1",
                row["id"],
                new_version,
                str(patch_pack.get("mode") or row["mode"] or "full"),
                json.dumps(patch_pack, ensure_ascii=False, allow_nan=False),
                json.dumps(draft_report, ensure_ascii=False, allow_nan=False),
                md,
                json.dumps(new_audit, ensure_ascii=False, allow_nan=False),
                str(ps.get("writer_model") or writer_model),
                item_model,
                target_pv,
                resolved_fb,
                now_utc,
            )
            return "passed", {"cycle_id": cycle_id, "action": "patch_passed"}

        if p_rewrite_count < 1:
            ps["stage"] = "pending_rewrite"
            ps["rewrite_count"] = 1
            ps["last_faults"] = faults
            ps["auditor_model"] = item_model
            ps["next_at"] = None
            ps["updated_at"] = now_utc.isoformat()
            existing_audit["patch_state"] = ps
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            return "requeued_rewrite", {
                "cycle_id": cycle_id,
                "action": "patch_requeue_rewrite_audit",
                "fault_count": len(faults),
            }

        existing_audit["patch_history"] = _append_patch_history(
            existing_audit,
            {
                "at": now_utc.isoformat(),
                "target_prompt_version": target_pv,
                "outcome": "flagged_audit",
                "writer_model": ps.get("writer_model"),
                "auditor_model": item_model,
                "faults": faults,
                "summary": summary,
                "draft_report": (
                    draft_report if isinstance(draft_report, Mapping) else None
                ),
            },
        )
        existing_audit["patch_state"] = {
            "stage": "flagged",
            "target_prompt_version": target_pv,
            "finished_at": now_utc.isoformat(),
            "fault_count": len(faults),
        }
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET claimed_until = NULL, audit = $2::jsonb "
            "WHERE id = $1",
            row["id"],
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        return "flagged", {
            "cycle_id": cycle_id,
            "action": "patch_flagged_audit",
            "fault_count": len(faults),
        }

    return "skipped", {"cycle_id": cycle_id, "action": "patch_unknown_task"}


async def _apply_program_report_response(
    conn: Any,
    row: Mapping[str, Any],
    item: Mapping[str, Any],
    *,
    item_model: str,
    now_utc: datetime,
) -> tuple[str, dict[str, Any]]:
    """Apply one program_report_ai response with code_lint and atomic v4 archive."""
    from backend.library.cycle_program_report import PROGRAM_REPORT_REV, code_lint

    cycle_id = int(row["cycle_id"])
    has_archive_tbl = await conn.fetchval(
        "SELECT to_regclass('library_cycle_reports_v4_archive') IS NOT NULL"
    )
    if not has_archive_tbl:
        log.error(
            "Refusing to apply program_report_ai for cycle_id=%s: "
            "library_cycle_reports_v4_archive does not exist",
            cycle_id,
        )
        return "skipped", {
            "cycle_id": cycle_id,
            "action": "missing_v4_archive_table",
        }

    existing_audit = dict(_decode_json(row["audit"]) or {})
    raw_ps = existing_audit.get("program_stage")
    ps = dict(raw_ps) if isinstance(raw_ps, Mapping) else {}
    has_live_report = (
        row["status"] in ("passed", "flagged") and row["report"] is not None
    )

    p_rewrite_count = int(ps.get("rewrite_count") or 0)
    p_attempts = int(ps.get("attempts") or 0)

    if item.get("response") is None and is_tempfail_response(item):
        err_msg = str(item.get("error") or "rate_limited")[:300]
        restore_stage = "pending_rewrite" if p_rewrite_count > 0 else "pending"
        if ps:
            ps["stage"] = restore_stage
            ps["next_at"] = now_utc.isoformat()
            ps["updated_at"] = now_utc.isoformat()
            existing_audit["program_stage"] = ps
        if has_live_report:
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            return "tempfail", {
                "cycle_id": cycle_id,
                "action": "program_tempfail",
                "stage": restore_stage,
                "error": err_msg,
            }
        restore_status = _prior_status_from_audit(existing_audit)
        existing_audit.pop("prior_status", None)
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET status = $2, claimed_until = NULL, next_at = $3, "
            "    audit = $4::jsonb "
            "WHERE id = $1",
            row["id"],
            restore_status,
            now_utc,
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
        )
        return "tempfail", {
            "cycle_id": cycle_id,
            "action": "program_tempfail",
            "status": restore_status,
            "error": err_msg,
        }

    if item.get("error") and item.get("response") is None:
        err_msg = str(item["error"])[:300]
        next_attempts = p_attempts + 1
        backoff = timedelta(minutes=2**next_attempts)
        if ps:
            ps["attempts"] = next_attempts
            ps["last_error"] = err_msg
            ps["updated_at"] = now_utc.isoformat()
            if next_attempts >= MAX_REPORT_ATTEMPTS:
                ps["stage"] = "failed"
                ps["next_at"] = None
            else:
                ps["stage"] = "pending_rewrite" if p_rewrite_count > 0 else "pending"
                ps["next_at"] = (now_utc + backoff).isoformat()
            existing_audit["program_stage"] = ps

        if has_live_report:
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
            return (
                ("failed" if next_attempts >= MAX_REPORT_ATTEMPTS else "error"),
                {
                    "cycle_id": cycle_id,
                    "action": "program_error",
                    "stage": ps.get("stage"),
                    "attempts": next_attempts,
                    "error": err_msg,
                },
            )
        new_status = "failed" if next_attempts >= MAX_REPORT_ATTEMPTS else "pending"
        existing_audit.pop("prior_status", None)
        await conn.execute(
            "UPDATE library_cycle_reports "
            "SET status = $2, attempts = $3, claimed_until = NULL, "
            "    next_at = $4, audit = $5::jsonb, updated_at = $6 "
            "WHERE id = $1",
            row["id"],
            new_status,
            next_attempts,
            now_utc + backoff,
            json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            now_utc,
        )
        return (
            ("failed" if new_status == "failed" else "error"),
            {
                "cycle_id": cycle_id,
                "action": "program_error",
                "status": new_status,
                "attempts": next_attempts,
                "error": err_msg,
            },
        )

    ai_input = ps.get("ai_input")
    report_md = str(ps.get("report_md") or "")
    lint_ctx = ps.get("lint_ctx")
    if (
        not isinstance(ai_input, Mapping)
        or not isinstance(lint_ctx, Mapping)
        or not report_md
    ):
        stored_pack = _decode_json(row["pack"])
        if isinstance(stored_pack, Mapping):
            ai_input = stored_pack.get("ai_input")
            lint_ctx = stored_pack.get("lint_ctx")
        report_md = report_md or str(row["markdown"] or "")
    if (
        not isinstance(ai_input, Mapping)
        or not isinstance(lint_ctx, Mapping)
        or not report_md
    ):
        return "skipped", {"cycle_id": cycle_id, "action": "program_missing_stage"}

    resp = item.get("response")
    lint_target = {
        "report_md": report_md,
        "ai_input": ai_input,
        "lint_ctx": lint_ctx,
    }
    lint_faults = code_lint(lint_target, resp)

    if lint_faults and p_rewrite_count < 1:
        ps["stage"] = "pending_rewrite"
        ps["rewrite_count"] = 1
        ps["last_faults"] = lint_faults
        ps["next_at"] = None
        ps["updated_at"] = now_utc.isoformat()
        existing_audit["program_stage"] = ps
        if has_live_report:
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET claimed_until = NULL, audit = $2::jsonb "
                "WHERE id = $1",
                row["id"],
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
            )
        else:
            existing_audit.pop("prior_status", None)
            await conn.execute(
                "UPDATE library_cycle_reports "
                "SET status = 'pending', rewrite_count = 1, "
                "    claimed_until = NULL, next_at = $2, "
                "    audit = $3::jsonb, auditor_model = $4, updated_at = $2 "
                "WHERE id = $1",
                row["id"],
                now_utc,
                json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
                item_model,
            )
        return "requeued_rewrite", {
            "cycle_id": cycle_id,
            "action": "program_requeue_rewrite_lint",
            "fault_count": len(lint_faults),
        }

    # Commit passed (0 faults) or flagged (faults after retry).
    # Archive any existing non-program-v1 report in the SAME transaction first.
    await conn.execute(ARCHIVE_V4_ROW_SQL, row["id"], now_utc)

    final_status = "flagged" if lint_faults else "passed"
    raw_flags = resp.get("audit_flags") if isinstance(resp, Mapping) else []
    audit_flags = (
        [dict(f) for f in raw_flags if isinstance(f, Mapping)]
        if isinstance(raw_flags, list)
        else []
    )
    issue_counts = Counter(
        str(f.get("issue_type") or "") for f in audit_flags if f.get("issue_type")
    )
    report_out = {
        "synthesis": (
            resp.get("synthesis")
            if isinstance(resp, Mapping) and isinstance(resp.get("synthesis"), str)
            else None
        ),
        "hypotheses": (
            [str(h) for h in resp["hypotheses"] if isinstance(h, str)]
            if isinstance(resp, Mapping) and isinstance(resp.get("hypotheses"), list)
            else []
        ),
        "tags": (
            dict(resp["tags"])
            if isinstance(resp, Mapping) and isinstance(resp.get("tags"), Mapping)
            else {}
        ),
        "audit_flags": audit_flags,
    }
    resolved_fb_str = _resolve_user_feedback_json(row["user_feedback"], now_utc)
    resolved_fb_obj = _decode_json(resolved_fb_str) if resolved_fb_str else None
    feedback_history = _append_feedback_history(existing_audit, resolved_fb_obj)
    program_generations = _append_program_generation(
        existing_audit,
        now_utc,
        prior_prompt_version=row["prompt_version"],
        prior_generated_at=row["generated_at"],
    )

    new_audit: dict[str, Any] = {
        "stage": "code_lint",
        "verdict": "fail" if lint_faults else "pass",
        "faults": lint_faults,
        "summary": (
            f"代码校验发现 {len(lint_faults)} 处问题" if lint_faults else "代码校验通过"
        ),
        "model": item_model,
        "program_rev": PROGRAM_REPORT_REV,
        "ai_audit_flags": audit_flags,
        "ai_audit_flags_count": len(audit_flags),
        "ai_audit_issue_counts": dict(issue_counts),
        "cycle_bounds": ps.get("cycle_bounds"),
        "program_generated_at": now_utc.isoformat(),
        "program_generations": program_generations,
    }
    if feedback_history:
        new_audit["feedback_history"] = feedback_history
    new_audit.pop("program_stage", None)

    new_pack = {"ai_input": dict(ai_input), "lint_ctx": dict(lint_ctx)}
    new_version = int(row["version"] or 1) + (1 if row["report"] is not None else 0)
    mode_val = str(
        ps.get("mode") or row["mode"] or _program_mode_from_lint_ctx(lint_ctx)
    )

    await conn.execute(
        "UPDATE library_cycle_reports r "
        "SET version = $2, status = $3, mode = $4, "
        "    pack = $5::jsonb, report = $6::jsonb, markdown = $7, "
        "    audit = $8::jsonb, writer_model = $9, auditor_model = $10, "
        "    prompt_version = $11, attempts = 0, rewrite_count = 0, "
        "    claimed_until = NULL, next_at = $12, "
        "    user_feedback = coalesce($13::jsonb, r.user_feedback), "
        "    last_cycle_status = c.status, "
        "    last_cycle_extreme_price = c.extreme_price, "
        "    last_cycle_low_price = c.low_price, "
        "    generated_at = $12, updated_at = $12 "
        "FROM library_cycles c "
        "WHERE r.id = $1 AND c.id = r.cycle_id",
        row["id"],
        new_version,
        final_status,
        mode_val,
        json.dumps(new_pack, ensure_ascii=False, allow_nan=False),
        json.dumps(report_out, ensure_ascii=False, allow_nan=False),
        report_md,
        json.dumps(new_audit, ensure_ascii=False, allow_nan=False),
        PROGRAM_WRITER_MODEL,
        item_model,
        PROGRAM_REPORT_PROMPT_VERSION,
        now_utc,
        resolved_fb_str,
    )
    return final_status, {
        "cycle_id": cycle_id,
        "action": (
            "program_flagged_lint" if final_status == "flagged" else "program_passed"
        ),
        "fault_count": len(lint_faults),
        "audit_flags_count": len(audit_flags),
    }


async def apply_report_responses(
    db: Any,
    items: Sequence[Mapping[str, Any]],
    *,
    now: datetime | None = None,
    writer_model: str = DEFAULT_WRITER_MODEL,
    auditor_model: str = DEFAULT_AUDITOR_MODEL,
) -> dict[str, Any]:
    """Apply writer or auditor JSONL responses with code lint and max-1 rewrite."""
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    processed = 0
    written = 0
    passed = 0
    flagged = 0
    requeued_rewrite = 0
    tempfail = 0
    failed = 0
    skipped = 0
    details: list[dict[str, Any]] = []

    for item in items:
        processed += 1
        cycle_id = int(item["cycle_id"])
        task_type = str(item.get("task_type") or "report_write")
        item_model = str(
            item.get("model")
            or (
                auditor_model
                if task_type in ("report_audit", PROGRAM_AI_TASK_TYPE)
                else writer_model
            )
        )

        async with _acquire(db) as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                row = await conn.fetchrow(
                    "SELECT * FROM library_cycle_reports "
                    "WHERE cycle_id = $1 FOR UPDATE",
                    cycle_id,
                )
                if row is None:
                    skipped += 1
                    details.append({"cycle_id": cycle_id, "action": "skipped"})
                    continue

                if task_type == PROGRAM_AI_TASK_TYPE:
                    counter, detail = await _apply_program_report_response(
                        conn,
                        row,
                        item,
                        item_model=item_model,
                        now_utc=now_utc,
                    )
                    if counter == "passed":
                        passed += 1
                    elif counter == "flagged":
                        flagged += 1
                    elif counter == "requeued_rewrite":
                        requeued_rewrite += 1
                    elif counter == "tempfail":
                        tempfail += 1
                    elif counter == "failed":
                        failed += 1
                    elif counter == "skipped":
                        skipped += 1
                    details.append(detail)
                    continue

                if str(row["prompt_version"] or "") == PROGRAM_REPORT_PROMPT_VERSION:
                    log.warning(
                        "Skipping ai-mode %s response for program-v1 cycle_id=%s",
                        task_type,
                        cycle_id,
                    )
                    skipped += 1
                    details.append(
                        {
                            "cycle_id": cycle_id,
                            "action": "skipped_program_v1",
                        }
                    )
                    continue

                pack = _decode_json(row["pack"])
                existing_audit = _decode_json(row["audit"])
                ps_obj = (
                    existing_audit.get("patch_state")
                    if isinstance(existing_audit, Mapping)
                    else None
                )
                ps_stage = (
                    str(ps_obj.get("stage") or "")
                    if isinstance(ps_obj, Mapping)
                    else ""
                )
                is_active_patch = row["status"] in ("passed", "flagged") and (
                    ps_stage in ("running_write", "running_audit")
                    or (
                        bool(item.get("patch"))
                        and isinstance(ps_obj, Mapping)
                        and ps_stage in ("pending", "pending_rewrite", "written")
                    )
                )
                if is_active_patch:
                    counter, detail = await _apply_patch_response(
                        conn,
                        row,
                        item,
                        task_type=task_type,
                        item_model=item_model,
                        now_utc=now_utc,
                        writer_model=writer_model,
                    )
                    if counter == "written":
                        written += 1
                    elif counter == "passed":
                        passed += 1
                    elif counter == "flagged":
                        flagged += 1
                    elif counter == "requeued_rewrite":
                        requeued_rewrite += 1
                    elif counter == "tempfail":
                        tempfail += 1
                    elif counter == "failed":
                        failed += 1
                    elif counter == "skipped":
                        skipped += 1
                    details.append(detail)
                    continue

                rewrite_count = int(row["rewrite_count"] or 0)
                attempts = int(row["attempts"] or 0)

                if item.get("response") is None and is_tempfail_response(item):
                    err_msg = str(item.get("error") or "rate_limited")[:300]
                    restore_status = (
                        "written"
                        if task_type == "report_audit"
                        else _prior_status_from_audit(existing_audit)
                    )
                    cleaned_audit = (
                        {k: v for k, v in existing_audit.items() if k != "prior_status"}
                        if isinstance(existing_audit, Mapping)
                        else None
                    )
                    await conn.execute(
                        "UPDATE library_cycle_reports "
                        "SET status = $2, claimed_until = NULL, "
                        "    audit = $3::jsonb, next_at = $4, updated_at = $4 "
                        "WHERE id = $1",
                        row["id"],
                        restore_status,
                        (
                            json.dumps(
                                cleaned_audit, ensure_ascii=False, allow_nan=False
                            )
                            if cleaned_audit is not None
                            else None
                        ),
                        now_utc,
                    )
                    tempfail += 1
                    details.append(
                        {
                            "cycle_id": cycle_id,
                            "action": "tempfail",
                            "status": restore_status,
                            "error": err_msg,
                        }
                    )
                    continue

                if item.get("error") and item.get("response") is None:
                    err_msg = str(item["error"])[:300]
                    next_attempts = attempts + 1
                    new_status = (
                        "failed"
                        if next_attempts >= MAX_REPORT_ATTEMPTS
                        else ("written" if task_type == "report_audit" else "pending")
                    )
                    backoff = timedelta(minutes=2**next_attempts)
                    await conn.execute(
                        "UPDATE library_cycle_reports "
                        "SET status = $2, attempts = $3, claimed_until = NULL, "
                        "    next_at = $4, audit = $5::jsonb, updated_at = $6 "
                        "WHERE id = $1",
                        row["id"],
                        new_status,
                        next_attempts,
                        now_utc + backoff,
                        json.dumps(
                            {
                                "stage": task_type,
                                "error": err_msg,
                                "faults": [],
                            },
                            ensure_ascii=False,
                        ),
                        now_utc,
                    )
                    if new_status == "failed":
                        failed += 1
                    details.append(
                        {
                            "cycle_id": cycle_id,
                            "action": "error",
                            "status": new_status,
                            "error": err_msg,
                        }
                    )
                    continue

                resp = item.get("response")
                if task_type == "report_write":
                    lint_faults = lint_report(pack or {}, resp)
                    if lint_faults:
                        audit_obj = {
                            "stage": "code_lint",
                            "verdict": "fail",
                            "faults": lint_faults,
                            "summary": f"代码校验发现 {len(lint_faults)} 处问题",
                        }
                        if rewrite_count < 1:
                            await conn.execute(
                                "UPDATE library_cycle_reports "
                                "SET status = 'pending', rewrite_count = 1, "
                                "    claimed_until = NULL, next_at = $2, "
                                "    audit = $3::jsonb, writer_model = $4, "
                                "    updated_at = $2 "
                                "WHERE id = $1",
                                row["id"],
                                now_utc,
                                json.dumps(audit_obj, ensure_ascii=False),
                                item_model,
                            )
                            requeued_rewrite += 1
                            details.append(
                                {
                                    "cycle_id": cycle_id,
                                    "action": "requeue_rewrite_lint",
                                    "fault_count": len(lint_faults),
                                }
                            )
                        else:
                            md = (
                                render_report_markdown(
                                    pack,
                                    resp,
                                    audit_status="flagged",
                                    audit_faults=lint_faults,
                                )
                                if isinstance(pack, Mapping)
                                and isinstance(resp, Mapping)
                                else ""
                            )
                            resolved_fb = _resolve_user_feedback_json(
                                row["user_feedback"], now_utc
                            )
                            await conn.execute(
                                "UPDATE library_cycle_reports "
                                "SET status = 'flagged', report = $2::jsonb, "
                                "    markdown = $3, audit = $4::jsonb, "
                                "    writer_model = $5, claimed_until = NULL, "
                                "    user_feedback = "
                                "coalesce($6::jsonb, user_feedback), "
                                "    updated_at = $7 "
                                "WHERE id = $1",
                                row["id"],
                                json.dumps(resp, ensure_ascii=False),
                                md,
                                json.dumps(audit_obj, ensure_ascii=False),
                                item_model,
                                resolved_fb,
                                now_utc,
                            )
                            flagged += 1
                            details.append(
                                {
                                    "cycle_id": cycle_id,
                                    "action": "flagged_lint",
                                    "fault_count": len(lint_faults),
                                }
                            )
                    else:
                        md = render_report_markdown(pack, resp)
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET status = 'written', report = $2::jsonb, "
                            "    markdown = $3, writer_model = $4, "
                            "    claimed_until = NULL, attempts = 0, "
                            "    updated_at = $5 "
                            "WHERE id = $1",
                            row["id"],
                            json.dumps(resp, ensure_ascii=False),
                            md,
                            item_model,
                            now_utc,
                        )
                        written += 1
                        details.append({"cycle_id": cycle_id, "action": "written"})
                elif task_type == "report_audit":
                    if not isinstance(resp, Mapping) or resp.get("verdict") not in (
                        "pass",
                        "fail",
                    ):
                        skipped += 1
                        details.append(
                            {"cycle_id": cycle_id, "action": "invalid_audit_payload"}
                        )
                        continue
                    verdict = str(resp["verdict"])
                    faults = list(resp.get("faults") or ())
                    audit_obj = {
                        "stage": "claude_auditor",
                        "verdict": verdict,
                        "faults": faults,
                        "summary": str(resp.get("summary") or ""),
                    }
                    if verdict == "pass":
                        resolved_fb = _resolve_user_feedback_json(
                            row["user_feedback"], now_utc
                        )
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET status = 'passed', audit = $2::jsonb, "
                            "    auditor_model = $3, claimed_until = NULL, "
                            "    attempts = 0, "
                            "    user_feedback = coalesce($4::jsonb, user_feedback), "
                            "    updated_at = $5 "
                            "WHERE id = $1",
                            row["id"],
                            json.dumps(audit_obj, ensure_ascii=False),
                            item_model,
                            resolved_fb,
                            now_utc,
                        )
                        passed += 1
                        details.append({"cycle_id": cycle_id, "action": "passed"})
                    elif rewrite_count < 1:
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET status = 'pending', rewrite_count = 1, "
                            "    audit = $2::jsonb, auditor_model = $3, "
                            "    claimed_until = NULL, next_at = $4, "
                            "    updated_at = $4 "
                            "WHERE id = $1",
                            row["id"],
                            json.dumps(audit_obj, ensure_ascii=False),
                            item_model,
                            now_utc,
                        )
                        requeued_rewrite += 1
                        details.append(
                            {
                                "cycle_id": cycle_id,
                                "action": "requeue_rewrite_audit",
                                "fault_count": len(faults),
                            }
                        )
                    else:
                        report_obj = _decode_json(row["report"]) or {}
                        md = (
                            render_report_markdown(
                                pack,
                                report_obj,
                                audit_status="flagged",
                                audit_faults=faults,
                            )
                            if isinstance(pack, Mapping)
                            and isinstance(report_obj, Mapping)
                            else (row["markdown"] or "")
                        )
                        resolved_fb = _resolve_user_feedback_json(
                            row["user_feedback"], now_utc
                        )
                        await conn.execute(
                            "UPDATE library_cycle_reports "
                            "SET status = 'flagged', markdown = $2, "
                            "    audit = $3::jsonb, auditor_model = $4, "
                            "    claimed_until = NULL, "
                            "    user_feedback = coalesce($5::jsonb, user_feedback), "
                            "    updated_at = $6 "
                            "WHERE id = $1",
                            row["id"],
                            md,
                            json.dumps(audit_obj, ensure_ascii=False),
                            item_model,
                            resolved_fb,
                            now_utc,
                        )
                        flagged += 1
                        details.append(
                            {
                                "cycle_id": cycle_id,
                                "action": "flagged_audit",
                                "fault_count": len(faults),
                            }
                        )

    return {
        "processed": processed,
        "written": written,
        "passed": passed,
        "flagged": flagged,
        "requeued_rewrite": requeued_rewrite,
        "tempfail": tempfail,
        "failed": failed,
        "skipped": skipped,
        "details": details,
    }


async def submit_report_feedback(
    db: Any,
    cycle_id: int,
    note: str | None,
    *,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Store user feedback on a deep report and requeue ONE binding rewrite."""
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    clean_note = sanitize_user_note(note)
    fb_payload = {
        "note": clean_note or None,
        "submitted_at": now_utc.isoformat(),
        "resolved_at": None,
    }
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            row = await conn.fetchrow(
                "SELECT r.id, r.cycle_id, r.status, r.prompt_version, "
                "       r.audit, r.user_feedback "
                "FROM library_cycle_reports r "
                "JOIN library_cycles c ON c.id = r.cycle_id "
                "WHERE r.cycle_id = $1 "
                "  AND c.status = 'complete' "
                "  AND c.end_at IS NOT NULL "
                "FOR UPDATE OF r",
                cycle_id,
            )
            if row is None:
                return None

            existing_audit = dict(_decode_json(row["audit"]) or {})
            prev_fb = _decode_json(row["user_feedback"])
            if isinstance(prev_fb, Mapping) and prev_fb.get("resolved_at") is not None:
                existing_audit["feedback_history"] = _append_feedback_history(
                    existing_audit, prev_fb
                )

            if str(row["prompt_version"] or "") == PROGRAM_REPORT_PROMPT_VERSION:
                # Non-destructive AI-only re-run: keep live status/markdown visible
                existing_audit.pop("program_stage", None)
                await conn.execute(
                    "UPDATE library_cycle_reports "
                    "SET rewrite_count = 0, attempts = 0, "
                    "    claimed_until = NULL, next_at = $2, "
                    "    audit = $3::jsonb, user_feedback = $4::jsonb "
                    "WHERE id = $1",
                    row["id"],
                    now_utc,
                    json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
                    json.dumps(fb_payload, ensure_ascii=False),
                )
            else:
                await conn.execute(
                    "UPDATE library_cycle_reports "
                    "SET status = 'pending', rewrite_count = 0, attempts = 0, "
                    "    claimed_until = NULL, next_at = $2, "
                    "    audit = $3::jsonb, user_feedback = $4::jsonb, "
                    "    updated_at = $2 "
                    "WHERE id = $1",
                    row["id"],
                    now_utc,
                    json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
                    json.dumps(fb_payload, ensure_ascii=False),
                )
    return {
        "cycle_id": int(cycle_id),
        "status": "pending",
        "user_feedback": fb_payload,
    }


async def release_report_claims(
    db: Any,
    cycle_ids: Sequence[int] | None = None,
    *,
    expired_only: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Release running/claimed report rows, restoring their prior status safely.

    For normal running rows, restores prior_status saved in audit (fallback
    'pending') so passed/flagged reports are never hidden by a claim release.
    For in-flight program_stage or patch_state rows, keeps status untouched and
    resets only the staging stage. Leaves attempts, rewrite_count, pack,
    generated_at, and audit findings untouched.
    """
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    released: list[int] = []
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                """
                SELECT id, cycle_id, status, audit
                FROM library_cycle_reports
                WHERE ($1::bigint[] IS NULL OR cycle_id = ANY($1::bigint[]))
                  AND (
                      (
                          $2::boolean IS TRUE
                          AND claimed_until IS NOT NULL
                          AND claimed_until <= $3::timestamptz
                      )
                      OR (
                          $2::boolean IS FALSE
                          AND (status = 'running' OR claimed_until IS NOT NULL)
                      )
                  )
                FOR UPDATE
                """,
                target_ids,
                bool(expired_only),
                now_utc,
            )
            for row in rows:
                cur_status = str(row["status"])
                raw_audit = _decode_json(row["audit"])
                audit_dict = dict(raw_audit) if isinstance(raw_audit, Mapping) else None
                audit_changed = False
                new_status = cur_status
                if cur_status == "running":
                    new_status = _prior_status_from_audit(audit_dict)
                    if audit_dict is not None and "prior_status" in audit_dict:
                        audit_dict.pop("prior_status", None)
                        audit_changed = True
                if audit_dict is not None and isinstance(
                    audit_dict.get("program_stage"), Mapping
                ):
                    ps_prog = dict(audit_dict["program_stage"])
                    if str(ps_prog.get("stage") or "") == "running":
                        ps_prog["stage"] = (
                            "pending_rewrite"
                            if int(ps_prog.get("rewrite_count") or 0) > 0
                            else "pending"
                        )
                        ps_prog["updated_at"] = now_utc.isoformat()
                        audit_dict["program_stage"] = ps_prog
                        audit_changed = True
                if audit_dict is not None and isinstance(
                    audit_dict.get("patch_state"), Mapping
                ):
                    ps = dict(audit_dict["patch_state"])
                    p_stage = str(ps.get("stage") or "")
                    if p_stage == "running_write":
                        ps["stage"] = (
                            "pending_rewrite"
                            if int(ps.get("rewrite_count") or 0) > 0
                            else "pending"
                        )
                        ps["updated_at"] = now_utc.isoformat()
                        audit_dict["patch_state"] = ps
                        audit_changed = True
                    elif p_stage == "running_audit":
                        ps["stage"] = "written"
                        ps["updated_at"] = now_utc.isoformat()
                        audit_dict["patch_state"] = ps
                        audit_changed = True

                if audit_changed:
                    await conn.execute(
                        "UPDATE library_cycle_reports "
                        "SET status = $2, claimed_until = NULL, "
                        "    audit = $3::jsonb "
                        "WHERE id = $1",
                        row["id"],
                        new_status,
                        json.dumps(audit_dict, ensure_ascii=False, allow_nan=False),
                    )
                else:
                    await conn.execute(
                        "UPDATE library_cycle_reports "
                        "SET status = $2, claimed_until = NULL "
                        "WHERE id = $1",
                        row["id"],
                        new_status,
                    )
                released.append(int(row["cycle_id"]))
            cleared = await _clear_stale_pending_program_stages(
                conn, now_utc, target_ids=target_ids
            )
            for cid in cleared:
                if cid not in released:
                    released.append(cid)
    return {
        "released": len(released),
        "cycle_ids": released,
    }


async def diagnose_unexported_cycles(
    db: Any,
    cycle_ids: Sequence[int],
    *,
    only_incomplete: bool = False,
    patch: bool = False,
    writer_mode: str | None = None,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Explain why targeted cycle IDs were not exported (for stderr logging)."""
    if not cycle_ids:
        return []
    mode = _resolve_writer_mode(writer_mode)
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    ids = [int(cid) for cid in cycle_ids]
    async with _acquire(db) as conn:
        if mode == "program" and not patch:
            has_archive_tbl = await conn.fetchval(
                "SELECT to_regclass('library_cycle_reports_v4_archive') IS NOT NULL"
            )
            if not has_archive_tbl:
                return [
                    {"cycle_id": cid, "reason": "missing_v4_archive_table"}
                    for cid in ids
                ]
        rows = await conn.fetch(
            """
            SELECT
                req.cid AS cycle_id,
                c.id IS NOT NULL AS cycle_exists,
                c.status AS cycle_status,
                c.end_at,
                c.end_reason,
                EXISTS (
                    SELECT 1 FROM library_cycle_reviews rev
                    WHERE rev.cycle_id = c.id
                      AND rev.applied IS TRUE
                      AND (
                          rev.verdict IN ('keep', 'adjust')
                          OR (
                              rev.verdict = 'merge_next'
                              AND (rev.new_bounds->>'end_at') IS NOT NULL
                          )
                      )
                ) AS is_reviewed,
                r.status AS report_status,
                r.report IS NOT NULL AS has_report,
                r.prompt_version AS report_prompt_version,
                r.audit->'patch_state'->>'stage' AS patch_stage,
                r.audit->'patch_state'->>'target_prompt_version' AS patch_target,
                r.audit->'program_stage'->>'stage' AS program_stage,
                r.attempts,
                r.claimed_until,
                r.next_at,
                r.last_cycle_status
            FROM unnest($1::bigint[]) AS req(cid)
            LEFT JOIN library_cycles c ON c.id = req.cid
            LEFT JOIN library_cycle_reports r ON r.cycle_id = req.cid
            """,
            ids,
        )

    out: list[dict[str, Any]] = []
    for r in rows:
        cid = int(r["cycle_id"])
        if not r["cycle_exists"]:
            reason = "not_found"
        elif r["cycle_status"] != "complete" or r["end_at"] is None:
            reason = f"not_complete(status={r['cycle_status']})"
        elif (r["end_reason"] or "") == "unverified":
            reason = "unverified"
        elif not r["is_reviewed"]:
            reason = "unreviewed"
        elif r["claimed_until"] is not None and r["claimed_until"] > now_utc:
            until_s = r["claimed_until"].astimezone(timezone.utc).isoformat()
            reason = f"claimed(status={r['report_status']},until={until_s})"
        elif (mode != "program" or patch) and (
            r["report_prompt_version"] or ""
        ) == PROGRAM_REPORT_PROMPT_VERSION:
            reason = "program_v1_waits_for_program_mode"
        elif patch:
            if not r["has_report"] or r["report_status"] not in ("passed", "flagged"):
                reason = f"not_patchable(status={r['report_status']})"
            elif (
                only_incomplete
                and (r["report_prompt_version"] or "") == REPORT_PROMPT_VERSION
            ):
                reason = f"already_upgraded(prompt_version={REPORT_PROMPT_VERSION})"
            elif (
                only_incomplete
                and (r["patch_target"] or "") == REPORT_PROMPT_VERSION
                and (r["patch_stage"] or "") in ("flagged", "failed")
            ):
                reason = f"patch_terminal(stage={r['patch_stage']})"
            else:
                reason = f"skipped_patch(stage={r['patch_stage']})"
        elif mode == "program":
            if (r["program_stage"] or "") == "failed" or (
                (r["report_prompt_version"] or "") == PROGRAM_REPORT_PROMPT_VERSION
                and r["report_status"] == "failed"
            ):
                reason = f"program_failed(attempts={r['attempts']})"
            elif (
                only_incomplete
                and (r["report_prompt_version"] or "") == PROGRAM_REPORT_PROMPT_VERSION
                and r["report_status"] in ("passed", "flagged")
                and r["last_cycle_status"] != "open"
            ):
                reason = (
                    f"already_done(prompt_version={PROGRAM_REPORT_PROMPT_VERSION},"
                    f"status={r['report_status']})"
                )
            else:
                reason = f"skipped_program(status={r['report_status']})"
        elif r["report_status"] == "failed":
            reason = f"attempts_exhausted(attempts={r['attempts']})"
        elif (
            r["next_at"] is not None
            and r["next_at"] > now_utc
            and r["last_cycle_status"] != "open"
        ):
            nxt_s = r["next_at"].astimezone(timezone.utc).isoformat()
            reason = f"next_at_future(next_at={nxt_s})"
        elif (
            only_incomplete
            and r["report_status"] in ("passed", "flagged")
            and r["last_cycle_status"] != "open"
        ):
            reason = f"already_done(status={r['report_status']})"
        elif r["report_status"] == "running":
            reason = "running_unclaimed"
        else:
            reason = f"skipped(report_status={r['report_status']})"
        out.append({"cycle_id": cid, "reason": reason})
    return out


async def relint_program_reports(
    db: Any,
    cycle_ids: Sequence[int],
    *,
    dry_run: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Re-run deterministic code_lint on stored program-v1 reports (no LLM)."""
    from backend.library.cycle_program_report import code_lint

    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    ids = [int(cid) for cid in cycle_ids]
    if not ids:
        raise ValueError("at least one cycle id is required for --relint-program")

    checked = 0
    updated = 0
    unchanged = 0
    skipped = 0
    details: list[dict[str, Any]] = []

    for cid in ids:
        checked += 1
        async with _acquire(db) as conn:
            async with conn.transaction(readonly=bool(dry_run)):
                if not dry_run:
                    await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                    row = await conn.fetchrow(
                        "SELECT * FROM library_cycle_reports "
                        "WHERE cycle_id = $1 FOR UPDATE",
                        cid,
                    )
                else:
                    row = await conn.fetchrow(
                        "SELECT * FROM library_cycle_reports WHERE cycle_id = $1",
                        cid,
                    )

                if row is None:
                    skipped += 1
                    details.append({"cycle_id": cid, "action": "skipped_missing"})
                    continue
                if str(row["prompt_version"] or "") != PROGRAM_REPORT_PROMPT_VERSION:
                    skipped += 1
                    details.append(
                        {
                            "cycle_id": cid,
                            "action": "skipped_not_program_v1",
                            "prompt_version": row["prompt_version"],
                        }
                    )
                    continue
                old_status = str(row["status"] or "")
                if old_status not in ("passed", "flagged"):
                    skipped += 1
                    details.append(
                        {
                            "cycle_id": cid,
                            "action": "skipped_status",
                            "status": old_status,
                        }
                    )
                    continue

                stored_pack = _decode_json(row["pack"])
                stored_report = _decode_json(row["report"])
                report_md = str(row["markdown"] or "")
                ai_input = (
                    stored_pack.get("ai_input")
                    if isinstance(stored_pack, Mapping)
                    else None
                )
                lint_ctx = (
                    stored_pack.get("lint_ctx")
                    if isinstance(stored_pack, Mapping)
                    else None
                )
                if (
                    not isinstance(ai_input, Mapping)
                    or not isinstance(lint_ctx, Mapping)
                    or not isinstance(stored_report, Mapping)
                    or not report_md
                ):
                    skipped += 1
                    details.append(
                        {"cycle_id": cid, "action": "skipped_missing_inputs"}
                    )
                    continue

                lint_faults = code_lint(
                    {
                        "report_md": report_md,
                        "ai_input": ai_input,
                        "lint_ctx": lint_ctx,
                    },
                    stored_report,
                )
                new_status = "flagged" if lint_faults else "passed"
                existing_audit = dict(_decode_json(row["audit"]) or {})
                old_faults = existing_audit.get("faults") or []
                changed = new_status != old_status or old_faults != lint_faults

                if not changed:
                    unchanged += 1
                    details.append(
                        {
                            "cycle_id": cid,
                            "action": "unchanged",
                            "old_status": old_status,
                            "new_status": new_status,
                            "old_fault_count": len(old_faults),
                            "new_fault_count": len(lint_faults),
                        }
                    )
                    continue

                if dry_run:
                    updated += 1
                    details.append(
                        {
                            "cycle_id": cid,
                            "action": "would_update",
                            "old_status": old_status,
                            "new_status": new_status,
                            "old_fault_count": len(old_faults),
                            "new_fault_count": len(lint_faults),
                            "faults": lint_faults,
                        }
                    )
                    continue

                existing_audit["stage"] = "code_lint"
                existing_audit["verdict"] = "fail" if lint_faults else "pass"
                existing_audit["faults"] = lint_faults
                existing_audit["summary"] = (
                    f"代码校验发现 {len(lint_faults)} 处问题"
                    if lint_faults
                    else "代码校验通过"
                )
                existing_audit["relinted_at"] = now_utc.isoformat()
                existing_audit.pop("program_stage", None)
                await conn.execute(
                    "UPDATE library_cycle_reports "
                    "SET status = $2, audit = $3::jsonb, updated_at = $4 "
                    "WHERE id = $1",
                    row["id"],
                    new_status,
                    json.dumps(existing_audit, ensure_ascii=False, allow_nan=False),
                    now_utc,
                )
                updated += 1
                details.append(
                    {
                        "cycle_id": cid,
                        "action": "updated",
                        "old_status": old_status,
                        "new_status": new_status,
                        "old_fault_count": len(old_faults),
                        "new_fault_count": len(lint_faults),
                        "faults": lint_faults,
                    }
                )

    return {
        "dry_run": bool(dry_run),
        "checked": checked,
        "updated": updated,
        "unchanged": unchanged,
        "skipped": skipped,
        "details": details,
    }


def parse_cycle_ids(raw: str | None) -> list[int] | None:
    if raw is None:
        return None
    ids: list[int] = []
    seen: set[int] = set()
    for part in raw.split(","):
        s = part.strip()
        if not s:
            continue
        cid = int(s)
        if cid <= 0:
            raise ValueError(f"cycle id must be positive: {cid}")
        if cid not in seen:
            seen.add(cid)
            ids.append(cid)
    if not ids:
        raise ValueError("at least one cycle id is required")
    return ids


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--report-export",
        "--export",
        dest="report_export",
        type=int,
        default=None,
        metavar="N",
        help="export up to N deep-report tasks (write or audit) as JSONL",
    )
    parser.add_argument(
        "--stage",
        choices=("auto", "write", "audit"),
        default="auto",
        help="report export stage (auto: audit written rows first, else write)",
    )
    parser.add_argument(
        "--cycle-ids",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs for targeted export (bypasses cap)",
    )
    parser.add_argument(
        "--pending-only",
        action="store_true",
        help="with --cycle-ids, skip cycles already in passed/flagged status",
    )
    parser.add_argument(
        "--patch",
        action="store_true",
        help=(
            "patch existing passed/flagged reports with v2.1 pack without "
            "replacing the old report until the patched version passes audit"
        ),
    )
    parser.add_argument(
        "--writer-mode",
        choices=("ai", "program"),
        default=None,
        help="override REPORT_WRITER_MODE setting (ai or program)",
    )
    parser.add_argument(
        "--apply-responses",
        action="store_true",
        help="read JSONL writer/auditor responses from stdin, lint, and apply",
    )
    parser.add_argument(
        "--release-claims",
        action="store_true",
        help="release claimed/running report rows (scoped by --cycle-ids) to pending",
    )
    parser.add_argument(
        "--expired-only",
        action="store_true",
        help="with --release-claims, only release claims whose lease already expired",
    )
    parser.add_argument(
        "--relint-program",
        action="store_true",
        help=(
            "re-run deterministic code_lint on stored program-v1 reports for "
            "--cycle-ids (no LLM) and update passed/flagged status"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="with --relint-program, preview status/fault changes without writing DB",
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    target_ids = parse_cycle_ids(args.cycle_ids)
    if args.relint_program and not target_ids:
        raise ValueError("--relint-program requires --cycle-ids")
    pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=1,
        max_size=4,
        server_settings={
            "application_name": "cycle_reports_worker",
            "search_path": "bn,public",
        },
    )
    try:
        if args.relint_program:
            res = await relint_program_reports(
                pool,
                target_ids or (),
                dry_run=bool(args.dry_run),
            )
            print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0
        if args.release_claims:
            res = await release_report_claims(
                pool,
                cycle_ids=target_ids,
                expired_only=bool(args.expired_only),
            )
            print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0
        if args.report_export is not None:
            tasks = await export_report_tasks(
                pool,
                args.report_export,
                cycle_ids=target_ids,
                stage=args.stage,
                only_incomplete=args.pending_only,
                patch=args.patch,
                writer_mode=args.writer_mode,
            )
            exported_ids = {int(t["cycle_id"]) for t in tasks}
            if target_ids:
                missing_ids = [cid for cid in target_ids if cid not in exported_ids]
                if missing_ids:
                    reasons = await diagnose_unexported_cycles(
                        pool,
                        missing_ids,
                        only_incomplete=args.pending_only,
                        patch=args.patch,
                        writer_mode=args.writer_mode,
                    )
                    summary = ", ".join(
                        f"{d['cycle_id']}={d['reason']}" for d in reasons
                    )
                    sys.stderr.write(f"[cycle_reports] unexported: {summary}\n")
                    sys.stderr.flush()
            for task in tasks:
                print(json.dumps(task, ensure_ascii=False))
            return 0
        if args.apply_responses:
            items = [json.loads(line) for line in sys.stdin if line.strip()]
            report = await apply_report_responses(pool, items)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
    finally:
        await pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

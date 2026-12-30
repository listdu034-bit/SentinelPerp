"""Deterministic 5-minute cycle report generator and AI post-lint (decision 91).

Pure Python (stdlib + asyncpg), read-only DB queries, no AI calls, no DB writes.
Reads bn.market_features_5m, bn.library_cycles, bn.library_cycle_reviews, and
public.bn_symbols over [start_at - 7d, now] to emit per-cycle:
  - report_<id>.md    (Chinese, Beijing time, full 5m attribution + anomalies)
  - ai_input_<id>.json (~2-3k token compact structured input for AI audit/synthesis)

CLI:
  python -m backend.library.cycle_program_report \\
      --cycle-ids 525 516 515 --out-dir /tmp/program_reports
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

import asyncpg

from backend.config.settings import get_settings
from backend.library.cycle_reports import (
    CROWD_PATTERN_TAGS,
    FALL_DRIVER_TAGS,
    RISE_DRIVER_TAGS,
    TAG_LABELS_ZH,
    TOP_SIGNAL_TAGS,
    sanitize_user_note,
    wrap_user_note,
)

UTC = timezone.utc
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
FIVE_MINUTES = timedelta(minutes=5)
QUERY_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '30s'"
PROGRAM_REPORT_PROMPT_VERSION = "program-v1"
PROGRAM_REPORT_REV = "program-v1.2"

# Exact status enums in bn.market_features_5m (doc 91 advisor review §1.7)
TRADE_VALID_STATUSES: frozenset[str] = frozenset({"VALID", "ZERO"})
LIQ_VALID_STATUSES: frozenset[str] = frozenset({"OBSERVED", "NONE_OBSERVED"})
BOOK_VALID_STATUS = "VALID"
SPOT_VALID_STATUS = "VALID"
SPOT_PAIR_STATUSES: frozenset[str] = frozenset({"VALID", "MISSING"})

# Thresholds (doc 91 advisor review §1, §3, §4, §5)
OI_BORDERLINE_PCT = 1.0
OI_CLEAR_PCT = 2.0
LIQ_PARTICIPATION_PCT = 0.2
LIQ_SHOCK_PCT = 1.0
LIQ_FULL_MIN_COVERAGE = 0.5
LIQ_FULL_MIN_NOTIONAL_USD = 5000.0
LIQ_FULL_MIN_PCT = 1.0
DIST_ABSORPTION_MIN_PCT = -1.5
DIST_ABSORPTION_MAX_PCT = 1.0
DIST_ABSORPTION_BOOK_MIN_OK = 0.3
CAP_PIN_MIN_ABS_PCT = 0.05
FALLBACK_EXTREME_CAP_PCT = 1.8
MAX_RISE_LEGS = 7
MAX_FALL_LEGS = 8
MAX_RISE_TH = 0.12
MAX_FALL_TH = 0.15
MAX_MEGA_SPLITS_PER_LEG = 3
LONG_LEG_DETAIL_HOURS = 12.0
MAX_SYNTHESIS_CHARS = 250

AUDIT_ISSUE_TYPES: frozenset[str] = frozenset(
    {
        "rule_contradiction",
        "hidden_intra_leg_event",
        "overclaim_on_missing_data",
        "mislabeled_leg",
    }
)

AI_OUTPUT_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["audit_flags", "synthesis", "hypotheses", "tags"],
    "properties": {
        "audit_flags": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["leg_id", "issue_type", "reason"],
                "properties": {
                    "leg_id": {"type": "string"},
                    "issue_type": {
                        "type": "string",
                        "enum": sorted(AUDIT_ISSUE_TYPES),
                    },
                    "reason": {"type": "string"},
                },
            },
        },
        "synthesis": {"type": "string", "maxLength": MAX_SYNTHESIS_CHARS},
        "hypotheses": {
            "type": "array",
            "items": {"type": "string"},
            "maxItems": 3,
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
                    "maxItems": 2,
                },
                "top_signal": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(TOP_SIGNAL_TAGS)},
                    "maxItems": 2,
                },
                "fall_driver": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(FALL_DRIVER_TAGS)},
                    "maxItems": 2,
                },
                "crowd_pattern": {
                    "type": "string",
                    "enum": sorted(CROWD_PATTERN_TAGS),
                },
            },
        },
    },
}

BANNED_PHRASES: tuple[tuple[str, str], ...] = (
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
    ("小账户", "ratio_mislabel"),
    ("全网无现货", "spot_overclaim"),
    ("上次复核", "meta_talk"),
    ("上次审核", "meta_talk"),
    ("复核发现", "meta_talk"),
)


def _format_tag_vocab_hint() -> str:
    def _fmt(keys: Sequence[str]) -> str:
        return "、".join(f"{k}({TAG_LABELS_ZH.get(k, k)})" for k in sorted(keys))

    return (
        f"- rise_driver（最多 2 个）：{_fmt(RISE_DRIVER_TAGS)}\n"
        f"- top_signal（最多 2 个）：{_fmt(TOP_SIGNAL_TAGS)}\n"
        f"- fall_driver（最多 2 个）：{_fmt(FALL_DRIVER_TAGS)}\n"
        f"- crowd_pattern（必选 1 个）：{_fmt(CROWD_PATTERN_TAGS)}"
    )


PROGRAM_AI_SYSTEM_PROMPT = (
    "你是加密货币永续合约与现货周期报告的审核与综合判断员。\n"
    "输入是一份由程序按 5 分钟真实数据生成的周期报告（report_md）与结构化摘要"
    "（ai_input，时间均为北京时间）。程序报告的所有数字、时间与口径均已确定，"
    "你只负责：\n"
    "1. audit_flags：挑出程序规则可能误判、互相矛盾、段内隐藏拐点或在缺失数据上"
    "过度推断的地方（无问题则输出 []）；不要把正常的长段提示强行当错误。\n"
    "2. synthesis（综合判断，严格 ≤ 250 字，纯中文）：用 2–4 句话把起涨、"
    "主升/换手、见顶、下跌与人群分化串成因果主线。\n"
    "3. hypotheses（推测，最多 3 条）：针对数据证明不了或存在分歧的现象给出有界"
    "推测，每条必须明确边界（不编造未采集数据）。\n"
    "4. tags：从固定词表选择 rise_driver（≤2）、top_signal（≤2）、"
    "fall_driver（≤2）、crowd_pattern（1个）。\n\n"
    "硬性校验规则（违反将被程序自动打回）：\n"
    "- synthesis 和 hypotheses 中出现的每一个数字与时间（MM-DD HH:MM / MM-DD / "
    "HH:MM）必须原样来自程序报告或 ai_input，严禁自行心算、四舍五入出新数字或"
    "编造时间戳。\n"
    "- synthesis 写「起涨/上涨期间」「下跌期间」的总持仓、总净买时，必须引用"
    "「一句话」（overview）的全段汇总数字；若引用某单段（如 L1）或「见顶后 3 小时」"
    "的数字，必须明确写出「L1」「见顶后 3 小时」，严禁把单段数字写成整个上涨/下跌期。\n"
    "- 严禁预测未来走势或给交易建议（禁止：后面还会被逼空、接下来一定会、必然继续、"
    "建议做多/做空、可以抄底/做空、逢高做空、逢低做多）。\n"
    "- 严禁口径错误（禁止：最低档/资金费地板/费率底线、用杠杆做多/高杠杆做多、"
    "小账户、全网无现货；不要在正文中提及上次复核/上次审核/复核发现）。\n"
    "- 若 top_check.ratio >= 0.50，严禁写「缩量新高」。\n"
    "- 标签硬规则：上涨期合约主动净买 <= 0 时禁选 active_chase_buy；"
    "无爆仓数据时禁选 short_squeeze / hybrid_buy_squeeze / short_capitulation / "
    "long_liq_cascade / squeeze_bounce_bleed；"
    "空爆占成交 < 1% 禁选 short_squeeze / short_capitulation；"
    "多爆占成交 < 1% 禁选 long_liq_cascade；"
    "无盘口数据时禁选 thin_book_spike；"
    "最高资金费率未超过中性值禁选 long_crowding_exhaustion。\n"
    "- top_signal 的 abrupt_dump 仅用于见顶后紧接首段或 3 小时内快速急跌"
    "（如 ≥15% 且数小时内未反抽接近前高）；若顶后 3 小时跌幅较小（如 <10%）且很快"
    "反抽逼近前高，或为持续十余小时的温和减仓回落（无急跌关键 5m 柱），禁选 "
    "abrupt_dump，可留空 [] 或仅选 long_profit_take。\n"
    "- crowd_pattern 以上涨期（起涨→见顶）为主判断，不得只看下跌末段的账户多空比"
    "（例如上涨期全市场账户多空比大幅下行至 <1、下跌 10 余天后才回升到 >2，"
    "应按上涨期标 retail_contrarian 或 whale_retail_diverge，严禁标 "
    "broad_consensus_long）。"
    "其中 whale_retail_diverge 仅用于上涨期 account_ls 与 top_position_ls "
    "位于 1 的两侧（即一侧 < 1 偏空、另一侧 > 1 偏多，如账户 < 1 而大户持仓 > 1，"
    "或反之）；若上涨期两者同在 > 1 同侧偏多（即使大户持仓比高于账户比，"
    "或个别分段出现轻微分歧/减多），不要标 whale_retail_diverge："
    "整体同向偏多且账户未大幅转空时选 broad_consensus_long，"
    "仅当上涨期 account_ls 显著下滑（如降幅 >= 25% 或跌破 1.0）时选 "
    "retail_contrarian。\n"
    "- rise_driver / fall_driver 按全段汇总与主要大段权重选取：上涨期持仓大增"
    "（如 >+30%）通常应含 leveraged_long_build；下跌期多次伴随强平/负费率剧烈反抽"
    "且有爆仓数据时优先考虑 squeeze_bounce_bleed；"
    "勿因占比极小的早期碎段凑满 2 个标签。\n"
    "- audit_flags 降噪：若该段已明确写出"
    "「本段缺爆仓数据，无法区分平仓里有多少是被强平」，"
    "不要再报 overclaim_on_missing_data；上涨途中同时出现 shorts_into_rise 与 "
    "external_or_passive_led 并不矛盾，不要报 rule_contradiction；不要重复上报"
    "「交给 AI 的疑点」里已提示的普通长段。\n\n"
    "标签词表：\n"
    f"{_format_tag_vocab_hint()}\n\n"
    "只输出严格符合 JSON Schema 的单个 JSON 对象，不要输出额外解释或 Markdown 代码块。"
)


def build_program_ai_prompt(
    ai_input: Mapping[str, Any],
    report_md: str,
    *,
    prior_faults: Sequence[Mapping[str, Any]] | None = None,
    user_feedback_note: str | None = None,
) -> str:
    """Build user prompt for the single program-report AI synthesis/audit call."""
    compact_json = json.dumps(
        ai_input, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )
    sections = [
        "## 程序版 5 分钟周期报告（所有数字与时间戳的唯一事实来源）\n"
        + str(report_md or "").strip(),
        "## 结构化摘要（含段内极值与交 AI 疑点）\n```json\n" + compact_json + "\n```",
    ]
    if user_feedback_note:
        wrapped = wrap_user_note(user_feedback_note)
        fb_hdr = (
            "## 用户反馈（权威纠偏，仅更新综合判断、推测与标签）\n"
            "用户标记本报告判断有问题，请在严格遵守上述数字与词表规则的前提下落实：\n"
        )
        sections.append(fb_hdr + (wrapped or sanitize_user_note(user_feedback_note)))
    if prior_faults:
        fault_lines = [
            "## 上次自动核对未通过项（最后一次重写机会，须逐条修正；"
            "输出正文中不要提及核对/复核/重试等元话术）"
        ]
        for flt in prior_faults:
            fault_lines.append(
                f"- [{flt.get('category', 'other')}] {flt.get('location', '')}："
                f"{flt.get('detail', '')}"
            )
        sections.append("\n".join(fault_lines))
    return "\n\n".join(sections)


def extract_lint_ctx(report: Mapping[str, Any]) -> dict[str, Any]:
    """Extract minimal raw numeric fields required by code_lint for DB persistence."""
    overview = report.get("overview")
    rise_raw = overview.get("rise") if isinstance(overview, Mapping) else None
    fall_raw = overview.get("fall") if isinstance(overview, Mapping) else None
    top_raw = report.get("top_check")
    legs_raw = report.get("legs") or ()

    rise_ctx: dict[str, Any] | None = None
    if isinstance(rise_raw, Mapping):
        rise_ctx = {
            k: _finite(rise_raw.get(k))
            for k in ("delta", "vol", "liq_ok", "book_ok", "sliq", "fr_max", "ih1")
        }

    fall_ctx: dict[str, Any] | None = None
    if isinstance(fall_raw, Mapping):
        fall_ctx = {k: _finite(fall_raw.get(k)) for k in ("vol", "liq_ok", "lliq")}

    top_ctx: dict[str, Any] = {}
    if isinstance(top_raw, Mapping):
        pre3_raw = top_raw.get("pre_3h")
        pre3_ctx = (
            {k: _finite(pre3_raw.get(k)) for k in ("sliq", "vol", "liq_ok")}
            if isinstance(pre3_raw, Mapping)
            else None
        )
        top_ctx = {
            "ratio": _finite(top_raw.get("ratio")),
            "fr_top_max": _finite(top_raw.get("fr_top_max")),
            "pre_3h": pre3_ctx,
        }

    legs_ctx = [
        {
            "id": str(leg.get("id") or ""),
            "fr_max": _finite(leg.get("fr_max")),
        }
        for leg in legs_raw
        if isinstance(leg, Mapping)
    ]

    return {
        "overview": {"rise": rise_ctx, "fall": fall_ctx},
        "top_check": top_ctx,
        "legs": legs_ctx,
    }


# ---------------- Read-only SQL queries ----------------

CYCLE_BY_ID_SQL = """
SELECT
    id,
    symbol,
    direction,
    kind,
    status,
    start_at,
    start_price,
    extreme_at,
    extreme_price,
    top_at,
    top_price,
    low_at,
    low_price,
    end_at,
    end_reason,
    move_pct,
    rise_pct,
    fall_pct,
    hours_up,
    hours_down
FROM bn.library_cycles
WHERE id = $1
"""

FEATURES_5M_WINDOW_SQL = """
SELECT
    symbol,
    time,
    open,
    high,
    low,
    close,
    high_minute,
    low_minute,
    volume,
    volume_usd,
    buy_volume_usd,
    sell_volume_usd,
    delta_usd,
    trade_count,
    avg_trade_size_usd,
    trade_status,
    oi,
    oi_usd,
    oi_status,
    funding_rate,
    funding_interval_hours,
    funding_status,
    basis_mark_index_bps_avg,
    basis_mark_index_bps_last,
    basis_mark_index_bps_min,
    basis_mark_index_bps_max,
    mark_close,
    index_close,
    basis_status,
    account_ls_ratio,
    account_ls_status,
    top_position_ls_ratio,
    top_position_ls_status,
    top_account_ls_ratio,
    top_account_ls_status,
    long_liq_usd,
    short_liq_usd,
    liq_count,
    long_liq_count,
    short_liq_count,
    liq_max_single_usd,
    liq_status,
    bid_depth_10bps_usd_avg,
    ask_depth_10bps_usd_avg,
    bid_depth_10bps_usd_min,
    ask_depth_10bps_usd_min,
    bid_depth_10_avg,
    ask_depth_10_avg,
    obi_10bps_avg,
    obi_avg,
    spread_bps_avg,
    spread_bps_max,
    bid_exhausted_minutes,
    ask_exhausted_minutes,
    book_status,
    spot_status,
    spot_volume_usd,
    spot_taker_buy_usd,
    spot_delta_usd,
    spot_trades,
    spot_share,
    spot_premium
FROM bn.market_features_5m
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time <= $3::timestamptz
ORDER BY time ASC
"""

SYMBOL_META_SQL = """
SELECT
    symbol,
    onboard_at,
    funding_cap,
    funding_floor,
    funding_interval_hours,
    funding_interval_changed_at
FROM public.bn_symbols
WHERE symbol = $1
"""

FUNDING_SETTLEMENTS_SQL = """
SELECT
    time,
    funding_rate
FROM public.bn_funding
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time <= $3::timestamptz
ORDER BY time ASC
"""

LIBRARY_COHORT_SQL = """
WITH reviewed AS (
    SELECT
        c.id,
        c.symbol,
        c.start_at,
        c.end_at,
        c.rise_pct,
        c.fall_pct,
        c.hours_up,
        c.hours_down
    FROM bn.library_cycles c
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND EXISTS (
          SELECT 1 FROM bn.library_cycle_reviews r
          WHERE r.cycle_id = c.id
            AND r.applied IS TRUE
            AND (
                r.verdict IN ('keep', 'adjust')
                OR (
                    r.verdict = 'merge_next'
                    AND (r.new_bounds->>'end_at') IS NOT NULL
                )
            )
      )
)
SELECT
    r.id,
    r.symbol,
    r.rise_pct,
    r.fall_pct,
    r.hours_up,
    r.hours_down,
    pre.oi_coin_pre,
    pre.vol_7d_mean,
    pre.acc_start,
    span.peak_oi_coin,
    span.min_acc,
    span.min_tpos,
    span.peak_vol,
    span.max_fr_pct
FROM reviewed r
LEFT JOIN LATERAL (
    SELECT
        (array_agg(fh.oi_usd / fh.close ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ))[1] AS oi_coin_pre,
        avg(fh.volume_usd) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '7 days'
              AND fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS vol_7d_mean,
        (array_agg(fh.account_ls_last ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour <= r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ))[1] AS acc_start
    FROM bn.feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at - interval '7 days'
      AND fh.hour <= r.start_at
) pre ON true
LEFT JOIN LATERAL (
    SELECT
        max(fh.oi_usd / fh.close) FILTER (
            WHERE fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ) AS peak_oi_coin,
        min(fh.account_ls_last) FILTER (
            WHERE fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ) AS min_acc,
        min(fh.top_position_ls_last) FILTER (
            WHERE fh.top_position_ls_last > 0 AND fh.top_position_ls_last < 'Infinity'
        ) AS min_tpos,
        max(fh.volume_usd) FILTER (
            WHERE fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS peak_vol,
        max(coalesce(fh.funding_last, fh.funding_avg) * 100.0) FILTER (
            WHERE coalesce(fh.funding_last, fh.funding_avg) IS NOT NULL
              AND abs(coalesce(fh.funding_last, fh.funding_avg)) < 'Infinity'
        ) AS max_fr_pct
    FROM bn.feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at
      AND fh.hour <= r.end_at
) span ON true
ORDER BY r.id ASC
"""

# ---------------- Time / number formatting ----------------


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def fmt_bj(ts: datetime | str | None) -> str:
    if ts is None:
        return "—"
    return _as_utc(ts).astimezone(SHANGHAI_TZ).strftime("%m-%d %H:%M")


def _finite(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _finite_pos(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num > 0 else None


def _finite_nonneg(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num >= 0 else None


def _int_opt(val: Any) -> int | None:
    num = _finite(val)
    return int(round(num)) if num is not None else None


def _round_opt(val: float | None, digits: int) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    return round(val, digits)


def pct_change(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or not math.isfinite(a) or not math.isfinite(b) or a <= 0:
        return None
    return (b / a - 1.0) * 100.0


def fmt_price(p: float | None) -> str:
    if p is None or not math.isfinite(p) or p == 0:
        return "—"
    ap = abs(p)
    decimals = max(2, 4 - int(math.floor(math.log10(ap))))
    raw = f"{p:.{decimals}f}"
    if "." in raw and decimals > 2:
        whole, frac = raw.split(".", 1)
        trimmed = frac.rstrip("0")
        if len(trimmed) < 2:
            trimmed = frac[:2]
        return f"{whole}.{trimmed}"
    return raw


def fmt_money(v: float | None) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    a = abs(v)
    if a >= 1e6:
        return f"{v / 1e6:.2f}M"
    if a >= 1e3:
        return f"{v / 1e3:.1f}k"
    return f"{v:.0f}"


def fmt_signed_money(v: float | None) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    sign = "+" if v >= 0 else "-"
    return sign + fmt_money(abs(v))


def fmt_fr(v: float | None) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    return f"{v:.4f}%"


def fmt_cap(v: float | None) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    if abs(v) < 0.1 or abs(abs(v) - round(abs(v), 2)) > 1e-6:
        return f"{v:.4f}%"
    return f"{v:.2f}%"


def _scale_opt(v: float | None, divisor: float, digits: int) -> float | None:
    if v is None or not math.isfinite(v):
        return None
    return round(float(v) / divisor, digits)


def fmt_ratio(v: float | None) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    return f"{v:.2f}"


def fmt_pct(v: float | None, digits: int = 1, signed: bool = True) -> str:
    if v is None or not math.isfinite(v):
        return "—"
    prefix = "+" if signed else ""
    return f"{v:{prefix}.{digits}f}%"


def neutral_funding_pct(interval_h: int | float | None) -> float:
    """Binance neutral default funding rate (% per interval): 0.01%/8h = 0.005%/4h."""
    iv = float(interval_h) if interval_h and interval_h > 0 else 8.0
    return 0.01 * iv / 8.0


def _first_valid(rows: Sequence[Mapping[str, Any]], key: str) -> float | None:
    for r in rows:
        v = r.get(key)
        if v is not None and math.isfinite(float(v)):
            return float(v)
    return None


def _last_valid(rows: Sequence[Mapping[str, Any]], key: str) -> float | None:
    for r in reversed(rows):
        v = r.get(key)
        if v is not None and math.isfinite(float(v)):
            return float(v)
    return None


def _mean_opt(vals: Sequence[float]) -> float | None:
    return sum(vals) / len(vals) if vals else None


def _median_opt(vals: Sequence[float]) -> float | None:
    return float(median(vals)) if vals else None


# ---------------- Row normalization ----------------


def normalize_5m_rows(raw_rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Normalize bn.market_features_5m rows with exact status masks and coin OI."""
    out: list[dict[str, Any]] = []
    for raw in raw_rows:
        close = _finite_pos(raw.get("close"))
        if close is None or raw.get("time") is None:
            continue
        ts = _as_utc(raw["time"])
        o = _finite_pos(raw.get("open")) or close
        hi = max(_finite_pos(raw.get("high")) or max(o, close), o, close)
        lo = min(_finite_pos(raw.get("low")) or min(o, close), o, close)

        oi_coin = _finite_pos(raw.get("oi"))
        if oi_coin is None:
            oi_usd = _finite_pos(raw.get("oi_usd"))
            if oi_usd is not None:
                oi_coin = oi_usd / close

        trade_status = str(raw.get("trade_status") or "")
        liq_status = str(raw.get("liq_status") or "")
        book_status = str(raw.get("book_status") or "")
        spot_status = str(raw.get("spot_status") or "")

        liq_ok = liq_status in LIQ_VALID_STATUSES
        book_ok = book_status == BOOK_VALID_STATUS
        spot_ok = spot_status == SPOT_VALID_STATUS

        vol_usd_raw = _finite_nonneg(raw.get("volume_usd"))
        perp_ok = (
            (trade_status in TRADE_VALID_STATUSES)
            if trade_status
            else (vol_usd_raw is not None)
        )
        vol_usd = vol_usd_raw if perp_ok else None
        buy_usd = _finite_nonneg(raw.get("buy_volume_usd")) if perp_ok else None
        sell_usd = _finite_nonneg(raw.get("sell_volume_usd")) if perp_ok else None
        delta_usd = _finite(raw.get("delta_usd")) if perp_ok else None
        if (
            perp_ok
            and delta_usd is None
            and buy_usd is not None
            and sell_usd is not None
        ):
            delta_usd = buy_usd - sell_usd

        fr = _finite(raw.get("funding_rate"))
        fr_iv = _int_opt(raw.get("funding_interval_hours"))
        if fr_iv is not None and fr_iv <= 0:
            fr_iv = None

        out.append(
            {
                "symbol": str(raw.get("symbol") or ""),
                "time": ts,
                "open": o,
                "high": hi,
                "low": lo,
                "close": close,
                "trade_status": trade_status,
                "perp_ok": perp_ok,
                "volume": _finite_nonneg(raw.get("volume")) if perp_ok else None,
                "volume_usd": vol_usd,
                "buy_volume_usd": buy_usd,
                "sell_volume_usd": sell_usd,
                "delta_usd": delta_usd,
                "trade_count": _int_opt(raw.get("trade_count")) if perp_ok else None,
                "avg_trade_size_usd": (
                    _finite_pos(raw.get("avg_trade_size_usd")) if perp_ok else None
                ),
                "oi": oi_coin,
                "funding_rate": fr,
                "funding_pct": fr * 100.0 if fr is not None else None,
                "funding_interval_hours": fr_iv,
                "basis_avg": _finite(raw.get("basis_mark_index_bps_avg")),
                "basis_min": _finite(raw.get("basis_mark_index_bps_min")),
                "basis_max": _finite(raw.get("basis_mark_index_bps_max")),
                "account_ls_ratio": _finite_pos(raw.get("account_ls_ratio")),
                "top_account_ls_ratio": _finite_pos(raw.get("top_account_ls_ratio")),
                "top_position_ls_ratio": _finite_pos(raw.get("top_position_ls_ratio")),
                "liq_status": liq_status,
                "liq_ok": liq_ok,
                "long_liq_usd": (
                    _finite_nonneg(raw.get("long_liq_usd")) or 0.0 if liq_ok else None
                ),
                "short_liq_usd": (
                    _finite_nonneg(raw.get("short_liq_usd")) or 0.0 if liq_ok else None
                ),
                "liq_count": _int_opt(raw.get("liq_count")) if liq_ok else None,
                "long_liq_count": (
                    _int_opt(raw.get("long_liq_count")) if liq_ok else None
                ),
                "short_liq_count": (
                    _int_opt(raw.get("short_liq_count")) if liq_ok else None
                ),
                "liq_max_single_usd": (
                    _finite_nonneg(raw.get("liq_max_single_usd")) if liq_ok else None
                ),
                "book_status": book_status,
                "book_ok": book_ok,
                "bid_depth_10bps_usd_avg": (
                    _finite_nonneg(raw.get("bid_depth_10bps_usd_avg"))
                    if book_ok
                    else None
                ),
                "ask_depth_10bps_usd_avg": (
                    _finite_nonneg(raw.get("ask_depth_10bps_usd_avg"))
                    if book_ok
                    else None
                ),
                "bid_depth_10bps_usd_min": (
                    _finite_nonneg(raw.get("bid_depth_10bps_usd_min"))
                    if book_ok
                    else None
                ),
                "ask_depth_10bps_usd_min": (
                    _finite_nonneg(raw.get("ask_depth_10bps_usd_min"))
                    if book_ok
                    else None
                ),
                "bid_depth_10_avg": (
                    _finite_nonneg(raw.get("bid_depth_10_avg")) if book_ok else None
                ),
                "ask_depth_10_avg": (
                    _finite_nonneg(raw.get("ask_depth_10_avg")) if book_ok else None
                ),
                "obi_10bps_avg": (
                    _finite(raw.get("obi_10bps_avg")) if book_ok else None
                ),
                "obi_avg": _finite(raw.get("obi_avg")) if book_ok else None,
                "spread_bps_avg": (
                    _finite_nonneg(raw.get("spread_bps_avg")) if book_ok else None
                ),
                "spread_bps_max": (
                    _finite_nonneg(raw.get("spread_bps_max")) if book_ok else None
                ),
                "bid_exhausted_minutes": (
                    _int_opt(raw.get("bid_exhausted_minutes")) or 0 if book_ok else None
                ),
                "ask_exhausted_minutes": (
                    _int_opt(raw.get("ask_exhausted_minutes")) or 0 if book_ok else None
                ),
                "spot_status": spot_status,
                "spot_ok": spot_ok,
                "spot_volume_usd": (
                    _finite_nonneg(raw.get("spot_volume_usd")) if spot_ok else None
                ),
                "spot_taker_buy_usd": (
                    _finite_nonneg(raw.get("spot_taker_buy_usd")) if spot_ok else None
                ),
                "spot_delta_usd": (
                    _finite(raw.get("spot_delta_usd")) if spot_ok else None
                ),
                "spot_trades": _int_opt(raw.get("spot_trades")) if spot_ok else None,
                "spot_share": _finite(raw.get("spot_share")) if spot_ok else None,
                "spot_premium": _finite(raw.get("spot_premium")) if spot_ok else None,
            }
        )
    out.sort(key=lambda r: r["time"])
    return out


# ---------------- 5m leg segmentation (advisor §3) ----------------


def zigzag_hl(
    highs: Sequence[float],
    lows: Sequence[float],
    threshold: float,
) -> list[int]:
    """High/low zigzag pivot indices in local [0..n-1] coordinates."""
    n = len(highs)
    if n == 0:
        return []
    if n < 3:
        return sorted({0, n - 1})
    piv: list[int] = [0]
    direction = 0
    hi = 0
    lo = 0
    for i in range(1, n):
        if direction == 0:
            if highs[i] > highs[hi]:
                hi = i
            if lows[i] < lows[lo]:
                lo = i
            if lows[lo] > 0 and (highs[hi] / lows[lo] - 1.0) >= threshold:
                direction = 1 if hi > lo else -1
                if direction == 1 and lo != 0:
                    piv.append(lo)
                elif direction == -1 and hi != 0:
                    piv.append(hi)
            continue
        if direction == 1:
            if highs[i] >= highs[hi]:
                hi = i
            if lows[i] <= highs[hi] * (1.0 - threshold):
                piv.append(hi)
                direction = -1
                lo = i
        else:
            if lows[i] <= lows[lo]:
                lo = i
            if highs[i] >= lows[lo] * (1.0 + threshold):
                piv.append(lo)
                direction = 1
                hi = i
    if piv[-1] != n - 1:
        piv.append(n - 1)
    return sorted(set(piv))


def _segment_span(
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    threshold: float,
    cap_legs: int,
    *,
    max_th: float = MAX_FALL_TH,
) -> tuple[list[int], float]:
    """Run high/low zigzag on rows[a..b] inclusive, scaling threshold up to max_th."""
    if b <= a:
        return [a], min(threshold, max_th)
    highs = [float(rows[i]["high"]) for i in range(a, b + 1)]
    lows = [float(rows[i]["low"]) for i in range(a, b + 1)]
    th = min(threshold, max_th)
    while True:
        piv = [a + idx for idx in zigzag_hl(highs, lows, th)]
        if len(piv) - 1 <= cap_legs or th >= max_th:
            return piv, th
        th = min(max_th, th * 1.2)


def _find_regime_split(
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    *,
    th_phase: float,
) -> int | None:
    """Find interior regime-shift bar inside a >=6h leg (OI/price/interval/funding)."""
    seg = rows[a : b + 1]
    n = len(seg)
    margin = 12  # 1 hour minimum on each side
    if n <= 2 * margin + 1:
        return None

    # 1) Interior OI turn:
    #    1a) Reversal (V-bottom / inverted-V top) via prefix/suffix OI extrema so
    #        opposite >=10% OI swings split at the turning bar instead of cancelling.
    #    1b) Monotonic / one-sided >=10% OI shift at global interior min/max.
    oi_pts = [(i, float(r["oi"])) for i, r in enumerate(seg) if r["oi"] is not None]
    if len(oi_pts) > 10:
        m_pts = len(oi_pts)
        pref_max = [0.0] * m_pts
        pref_min = [0.0] * m_pts
        cur_hi = -float("inf")
        cur_lo = float("inf")
        for k, (_, val) in enumerate(oi_pts):
            cur_hi = max(cur_hi, val)
            cur_lo = min(cur_lo, val)
            pref_max[k] = cur_hi
            pref_min[k] = cur_lo
        suff_max = [0.0] * m_pts
        suff_min = [0.0] * m_pts
        cur_hi = -float("inf")
        cur_lo = float("inf")
        for k in range(m_pts - 1, -1, -1):
            val = oi_pts[k][1]
            cur_hi = max(cur_hi, val)
            cur_lo = min(cur_lo, val)
            suff_max[k] = cur_hi
            suff_min[k] = cur_lo

        best_rev_score = 0.0
        best_rev_idx: int | None = None
        for k in range(1, m_pts - 1):
            idx, val = oi_pts[k]
            if not (margin < idx < n - margin) or val <= 0:
                continue
            l_hi = pref_max[k - 1]
            r_hi = suff_max[k + 1]
            if l_hi > 0:
                drop_l = (l_hi - val) / l_hi
                rise_r = (r_hi - val) / val
                if min(drop_l, rise_r) >= 0.08 and max(drop_l, rise_r) >= 0.10:
                    sc = min(drop_l, rise_r) * 2.0 + max(drop_l, rise_r)
                    if sc > best_rev_score:
                        best_rev_score = sc
                        best_rev_idx = idx
            l_lo = pref_min[k - 1]
            r_lo = suff_min[k + 1]
            if l_lo > 0:
                rise_l = (val - l_lo) / l_lo
                drop_r = (val - r_lo) / val
                if min(rise_l, drop_r) >= 0.08 and max(rise_l, drop_r) >= 0.10:
                    sc = min(rise_l, drop_r) * 2.0 + max(rise_l, drop_r)
                    if sc > best_rev_score:
                        best_rev_score = sc
                        best_rev_idx = idx
        if best_rev_idx is not None:
            return a + best_rev_idx

        oi_start = oi_pts[0][1]
        oi_end = oi_pts[-1][1]
        imax, max_oi = max(oi_pts, key=lambda x: x[1])
        imin, min_oi = min(oi_pts, key=lambda x: x[1])
        oi_cands: list[tuple[float, int]] = []
        if min_oi > 0 and (max_oi / min_oi - 1.0) >= 0.10:
            for idx, val in ((imin, min_oi), (imax, max_oi)):
                if margin < idx < n - margin:
                    s1 = abs(val / oi_start - 1.0) if oi_start > 0 else 0.0
                    s2 = abs(oi_end / val - 1.0) if val > 0 else 0.0
                    if max(s1, s2) >= 0.10:
                        # Prefer true turning points where both sides move
                        score = min(s1, s2) * 2.0 + max(s1, s2)
                        oi_cands.append((score, idx))
        if oi_cands:
            oi_cands.sort(key=lambda x: x[0], reverse=True)
            return a + oi_cands[0][1]

    # 2) Price chop-to-trend inflection: >= 1h sub-window moves >= th_phase while
    #    opposite side stays relatively flat (< 0.5 * sub_move)
    closes = [float(r["close"]) for r in seg]
    c0, c_end = closes[0], closes[-1]
    best_px_score = 0.0
    best_px_idx: int | None = None
    for idx in range(margin + 1, n - margin):
        cm = closes[idx]
        if c0 <= 0 or cm <= 0:
            continue
        m1 = abs(cm / c0 - 1.0)
        m2 = abs(c_end / cm - 1.0)
        hi_m, lo_m = (m1, m2) if m1 >= m2 else (m2, m1)
        if hi_m >= th_phase and lo_m < 0.5 * hi_m:
            score = hi_m - lo_m
            if score > best_px_score:
                best_px_score = score
                best_px_idx = idx
    if best_px_idx is not None:
        return a + best_px_idx

    # 3) Funding interval switch (e.g. 4h <-> 1h)
    prev_iv: int | None = None
    for i, r in enumerate(seg):
        cur_iv = r.get("funding_interval_hours")
        if cur_iv is not None:
            if prev_iv is not None and cur_iv != prev_iv and margin < i < n - margin:
                return a + i
            prev_iv = cur_iv

    # 4) Funding regime shift (fr < -0.05% crossing to >= 0%, or vice versa)
    prev_fr: float | None = None
    for i, r in enumerate(seg):
        cur_fr = r.get("funding_pct")
        if cur_fr is not None:
            if (
                prev_fr is not None
                and margin < i < n - margin
                and (
                    (prev_fr < -0.05 and cur_fr >= 0.0)
                    or (prev_fr >= 0.0 and cur_fr < -0.05)
                )
            ):
                return a + i
            prev_fr = cur_fr

    return None


def _span_oi_pct(cy_rows: Sequence[Mapping[str, Any]], a: int, b: int) -> float | None:
    oi0 = _finite_pos(cy_rows[a].get("oi"))
    oi1 = _finite_pos(cy_rows[b].get("oi"))
    if oi0 is None or oi1 is None:
        return None
    return (oi1 / oi0 - 1.0) * 100.0


def _enforce_phase_leg_cap(
    piv: list[int],
    cy_rows: Sequence[Mapping[str, Any]],
    *,
    phase_start: int,
    phase_end: int,
    cap_legs: int,
    th_phase: float,
    peak_idx: int,
    anchors: set[int],
    mega_cuts: set[int],
) -> tuple[list[int], bool]:
    """Soft leg-cap pruning: only merge |move| < th legs, lowest amplitude first.

    A swing whose |move| >= th_phase (or >= 20%) is never merged away regardless
    of leg count. Returns ``(pivots, cap_exceeded)``.
    """
    protect_th = min(th_phase, 0.20)

    while True:
        in_phase = [p for p in piv if phase_start <= p <= phase_end]
        if len(in_phase) - 1 <= cap_legs:
            return piv, False

        cands: list[dict[str, Any]] = []
        for pos in range(1, len(in_phase) - 1):
            x = in_phase[pos]
            if x in anchors:
                continue
            left_i = in_phase[pos - 1]
            right_i = in_phase[pos + 1]
            p_l = _pivot_price(cy_rows, left_i, peak_idx=peak_idx, mega_cuts=mega_cuts)
            p_x = _pivot_price(cy_rows, x, peak_idx=peak_idx, mega_cuts=mega_cuts)
            p_r = _pivot_price(cy_rows, right_i, peak_idx=peak_idx, mega_cuts=mega_cuts)
            r_l = (p_x / p_l - 1.0) if p_l > 0 else 0.0
            r_r = (p_r / p_x - 1.0) if p_x > 0 else 0.0
            r_m = (p_r / p_l - 1.0) if p_l > 0 else 0.0
            m_l, m_r, m_m = abs(r_l), abs(r_r), abs(r_m)
            min_adj = min(m_l, m_r)
            is_regime = x in mega_cuts

            # Never merge away a swing whose |move| >= th_phase (or >= 20%).
            if min_adj >= protect_th:
                continue
            if not is_regime:
                zz_l = left_i
                for q in range(pos - 1, -1, -1):
                    if in_phase[q] not in mega_cuts:
                        zz_l = in_phase[q]
                        break
                zz_r = right_i
                for q in range(pos + 1, len(in_phase)):
                    if in_phase[q] not in mega_cuts:
                        zz_r = in_phase[q]
                        break
                p_zl = _pivot_price(
                    cy_rows, zz_l, peak_idx=peak_idx, mega_cuts=mega_cuts
                )
                p_zr = _pivot_price(
                    cy_rows, zz_r, peak_idx=peak_idx, mega_cuts=mega_cuts
                )
                eff_l = abs(p_x / p_zl - 1.0) if p_zl > 0 else m_l
                eff_r = abs(p_zr / p_x - 1.0) if p_x > 0 else m_r
                eff_m = abs(p_zr / p_zl - 1.0) if p_zl > 0 else m_m
                eff_min = min(eff_l, eff_r)
                eff_max = max(eff_l, eff_r)
                if eff_min >= protect_th or (
                    eff_max >= protect_th and eff_m < 0.75 * eff_max
                ):
                    continue
            elif max(m_l, m_r) >= protect_th and m_m < 0.75 * max(m_l, m_r):
                continue

            dur_l_h = (x - left_i) * 5.0 / 60.0
            dur_r_h = (right_i - x) * 5.0 / 60.0
            doi_l = _span_oi_pct(cy_rows, left_i, x)
            doi_r = _span_oi_pct(cy_rows, x, right_i)
            oi_contrast = (
                abs(doi_l - doi_r) if doi_l is not None and doi_r is not None else 0.0
            )
            oi_regime_flip = bool(
                doi_l is not None
                and doi_r is not None
                and (
                    (doi_l * doi_r < 0.0 and oi_contrast >= 15.0)
                    or (
                        min(abs(doi_l), abs(doi_r)) < 3.0
                        and max(abs(doi_l), abs(doi_r)) >= 20.0
                    )
                )
            )
            is_strong_oi = bool(
                is_regime and dur_l_h >= 2.0 and dur_r_h >= 2.0 and oi_regime_flip
            )
            if is_strong_oi:
                tier = 2
            elif is_regime:
                tier = 1
            else:
                tier = 0
            cands.append(
                {
                    "x": x,
                    "tier": tier,
                    "min_adj": min_adj,
                    "sum_adj": m_l + m_r,
                    "oi_contrast": oi_contrast,
                }
            )

        if not cands:
            return piv, True

        t0 = [c for c in cands if c["tier"] == 0]
        t1 = [c for c in cands if c["tier"] == 1]
        if t0 or t1:
            best0 = min(t0, key=lambda c: (c["min_adj"], c["sum_adj"])) if t0 else None
            best1 = min(t1, key=lambda c: (c["min_adj"], c["sum_adj"])) if t1 else None
            prefer_t1 = (
                best1 is not None
                and best1["min_adj"] < 0.05
                and (best0 is None or best1["min_adj"] + 0.01 < best0["min_adj"])
            )
            pick = best1 if prefer_t1 else (best0 or best1)
        else:
            pick = min(
                cands, key=lambda c: (c["oi_contrast"], c["min_adj"], c["sum_adj"])
            )
        if pick is None:
            return piv, True
        piv.remove(pick["x"])
        mega_cuts.discard(pick["x"])


def segment_cycle_5m(
    cy_rows: Sequence[Mapping[str, Any]],
    *,
    rise_frac: float,
    fall_frac: float,
    rise_cap: int = MAX_RISE_LEGS,
    fall_cap: int = MAX_FALL_LEGS,
) -> dict[str, Any]:
    """Segment 5m cycle bars into non-overlapping half-open legs (advisor §3).

    Returns dict with keys: ``pivots``, ``peak_idx``, ``low_after_peak_idx``,
    ``anchors``, ``th_rise``, ``th_fall``, ``mega_cuts``, ``cap_exceeded``.
    """
    n = len(cy_rows)
    if n == 0:
        return {
            "pivots": [],
            "peak_idx": 0,
            "low_after_peak_idx": 0,
            "anchors": set(),
            "th_rise": 0.04,
            "th_fall": 0.05,
            "mega_cuts": set(),
            "cap_exceeded": False,
        }
    if n == 1:
        return {
            "pivots": [0, 0],
            "peak_idx": 0,
            "low_after_peak_idx": 0,
            "anchors": {0},
            "th_rise": 0.04,
            "th_fall": 0.05,
            "mega_cuts": set(),
            "cap_exceeded": False,
        }

    peak = max(range(n), key=lambda i: float(cy_rows[i]["high"]))
    low_after = min(range(peak, n), key=lambda i: float(cy_rows[i]["low"]))

    th_r0 = min(MAX_RISE_TH, max(0.04, 0.15 * math.log(1.0 + max(rise_frac, 0.01))))
    th_f0 = min(MAX_FALL_TH, max(0.05, 0.18 * max(fall_frac, 0.01)))

    piv_r, th_r = _segment_span(cy_rows, 0, peak, th_r0, rise_cap, max_th=MAX_RISE_TH)
    piv_f, th_f = _segment_span(
        cy_rows, peak, n - 1, th_f0, fall_cap, max_th=MAX_FALL_TH
    )

    anchors: set[int] = {0, peak, n - 1}
    # Protect low_after_peak as an anchor if post-low bounce >= th_f and away from end
    if peak < low_after < n - 3:
        post_hi = max(float(cy_rows[i]["high"]) for i in range(low_after, n))
        lo_px = float(cy_rows[low_after]["low"])
        if lo_px > 0 and (post_hi / lo_px - 1.0) >= th_f:
            anchors.add(low_after)
            piv_f.append(low_after)

    piv = sorted(set(piv_r) | set(piv_f))

    # Micro-leg merge: merge <= 2 bars unless >= 3% cycle vol or |ret| >= 1.5 * th
    total_vol = sum(float(r["volume_usd"] or 0.0) for r in cy_rows if r["perp_ok"])
    changed = True
    while changed and len(piv) > 2:
        changed = False
        for k in range(len(piv) - 1):
            a, b = piv[k], piv[k + 1]
            if b - a <= 2:
                slice_start = 0 if k == 0 else a + 1
                leg_vol = sum(
                    float(cy_rows[i]["volume_usd"] or 0.0)
                    for i in range(slice_start, b + 1)
                )
                c0 = float(cy_rows[a]["close"])
                c1 = float(cy_rows[b]["close"])
                ret = abs(c1 / c0 - 1.0) if c0 > 0 else 0.0
                th_x = th_r if b <= peak else th_f
                if (total_vol > 0 and leg_vol >= 0.03 * total_vol) or ret >= 1.5 * th_x:
                    continue
                droppable = [x for x in (a, b) if x not in anchors]
                if droppable:
                    piv.remove(droppable[0])
                    changed = True
                    break

    # Split legs >= 6h (72 bars) on interior OI >= 10% / price >= th / funding turns
    mega_cuts: set[int] = set()
    for _ in range(MAX_MEGA_SPLITS_PER_LEG):
        new_piv = [piv[0]]
        did_split = False
        for k in range(len(piv) - 1):
            a, b = piv[k], piv[k + 1]
            if (b - a) * 5 / 60.0 >= 6.0:
                th_x = th_r if b <= peak else th_f
                cut = _find_regime_split(cy_rows, a, b, th_phase=th_x)
                if cut is not None and a < cut < b:
                    new_piv.append(cut)
                    mega_cuts.add(cut)
                    did_split = True
            new_piv.append(b)
        piv = sorted(set(new_piv))
        if not did_split:
            break

    # Soft leg-cap pruning: only merge |move| < th legs, never >= th / >= 20% swings
    piv, rise_exceeded = _enforce_phase_leg_cap(
        piv,
        cy_rows,
        phase_start=0,
        phase_end=peak,
        cap_legs=rise_cap,
        th_phase=th_r,
        peak_idx=peak,
        anchors=anchors,
        mega_cuts=mega_cuts,
    )
    piv, fall_exceeded = _enforce_phase_leg_cap(
        piv,
        cy_rows,
        phase_start=peak,
        phase_end=n - 1,
        cap_legs=fall_cap,
        th_phase=th_f,
        peak_idx=peak,
        anchors=anchors,
        mega_cuts=mega_cuts,
    )

    return {
        "pivots": piv,
        "peak_idx": peak,
        "low_after_peak_idx": low_after,
        "anchors": anchors,
        "th_rise": th_r,
        "th_fall": th_f,
        "mega_cuts": mega_cuts,
        "cap_exceeded": rise_exceeded or fall_exceeded,
    }


def _pivot_price(
    cy_rows: Sequence[Mapping[str, Any]],
    idx: int,
    *,
    peak_idx: int,
    mega_cuts: set[int],
) -> float:
    """Continuous pivot price: open at start, close at end/mega-cut, wick at extrema."""
    if idx == 0:
        return float(cy_rows[0]["open"])
    if idx == len(cy_rows) - 1 or idx in mega_cuts:
        return float(cy_rows[idx]["close"])
    if idx == peak_idx:
        return float(cy_rows[idx]["high"])
    prev_hi = float(cy_rows[max(idx - 1, 0)]["high"])
    next_hi = float(cy_rows[min(idx + 1, len(cy_rows) - 1)]["high"])
    if float(cy_rows[idx]["high"]) >= max(prev_hi, next_hi):
        return float(cy_rows[idx]["high"])
    return float(cy_rows[idx]["low"])


# ---------------- Per-leg statistics ----------------


def compute_leg_stats(
    bars: Sequence[Mapping[str, Any]],
    start_state: Mapping[str, Any],
    p0: float,
    p1: float,
    *,
    total_cycle_vol: float,
    base_vol_5m: float | None,
    base_ats: float | None,
) -> dict[str, Any]:
    """Compute full multi-family statistics for a contiguous slice of 5m bars."""
    n = len(bars)
    hi_row = max(bars, key=lambda r: float(r["high"]))
    lo_row = min(bars, key=lambda r: float(r["low"]))

    perp_rows = [r for r in bars if r.get("perp_ok", r.get("volume_usd") is not None)]
    perp_ok_frac = len(perp_rows) / n if n > 0 else 0.0
    vol_vals = [
        float(r["volume_usd"]) for r in perp_rows if r["volume_usd"] is not None
    ]
    vol: float | None = sum(vol_vals) if vol_vals else None
    buy_vals = [
        float(r["buy_volume_usd"]) for r in perp_rows if r["buy_volume_usd"] is not None
    ]
    sell_vals = [
        float(r["sell_volume_usd"])
        for r in perp_rows
        if r["sell_volume_usd"] is not None
    ]
    delta_vals = [
        float(r["delta_usd"]) for r in perp_rows if r["delta_usd"] is not None
    ]
    delta: float | None = sum(delta_vals) if delta_vals else None
    dr = (
        (delta / vol * 100.0)
        if (vol is not None and vol > 0 and delta is not None)
        else None
    )
    vshare = (
        (vol / total_cycle_vol * 100.0)
        if vol is not None and total_cycle_vol > 0
        else None
    )
    vol_mean = _mean_opt(vol_vals)
    vx = (
        (vol_mean / base_vol_5m)
        if vol_mean is not None and base_vol_5m and base_vol_5m > 0
        else None
    )

    # Peak UTC-hour perp volume inside leg (surfaces peak-volume hours on >=24h legs)
    hr_vols: dict[datetime, float] = {}
    for r in perp_rows:
        if r["volume_usd"] is not None:
            hr_t = r["time"].replace(minute=0, second=0, microsecond=0)
            hr_vols[hr_t] = hr_vols.get(hr_t, 0.0) + float(r["volume_usd"])
    vol_peak_1h_pair = max(hr_vols.items(), key=lambda x: x[1]) if hr_vols else None
    vol_peak_1h = (
        vol_peak_1h_pair[1] if vol_peak_1h_pair and vol_peak_1h_pair[1] > 0 else None
    )
    vol_peak_1h_t = vol_peak_1h_pair[0] if vol_peak_1h is not None else None

    trades_vals = [
        int(r["trade_count"]) for r in perp_rows if r["trade_count"] is not None
    ]
    trades = sum(trades_vals) if trades_vals else None
    ats = (
        (vol / trades)
        if trades and trades > 0 and vol is not None and vol > 0
        else None
    )
    atsx = (ats / base_ats) if ats is not None and base_ats and base_ats > 0 else None

    # Peak 30-min (6 x 5m) window average trade size (catches launch whale jumps)
    ats_30m_max: float | None = None
    ats_30m_max_t: datetime | None = None
    win_bars = min(6, n)
    if win_bars > 0 and perp_rows:
        for i in range(0, n - win_bars + 1):
            w_slice = bars[i : i + win_bars]
            w_vol = sum(
                float(r["volume_usd"] or 0.0)
                for r in w_slice
                if r.get("perp_ok", r.get("volume_usd") is not None)
            )
            w_tr = sum(
                int(r["trade_count"] or 0)
                for r in w_slice
                if r.get("perp_ok", r.get("volume_usd") is not None)
            )
            if w_tr > 0 and w_vol > 0:
                w_ats = w_vol / w_tr
                if ats_30m_max is None or w_ats > ats_30m_max:
                    ats_30m_max = w_ats
                    ats_30m_max_t = w_slice[0]["time"]
    ats_30m_max_x = (
        (ats_30m_max / base_ats)
        if ats_30m_max is not None and base_ats and base_ats > 0
        else None
    )

    oi_rows = [(r["time"], float(r["oi"])) for r in bars if r["oi"] is not None]
    oi0 = _finite_pos(start_state.get("oi")) or (oi_rows[0][1] if oi_rows else None)
    oi1 = oi_rows[-1][1] if oi_rows else None
    doi = pct_change(oi0, oi1)
    oi_max_pair = max(oi_rows, key=lambda x: x[1]) if oi_rows else None
    oi_min_pair = min(oi_rows, key=lambda x: x[1]) if oi_rows else None

    fr_rows = [
        (r["time"], float(r["funding_pct"]))
        for r in bars
        if r["funding_pct"] is not None
    ]
    fr0 = _finite(start_state.get("funding_pct"))
    if fr0 is None and fr_rows:
        fr0 = fr_rows[0][1]
    fr1 = fr_rows[-1][1] if fr_rows else None
    fr_min_pair = min(fr_rows, key=lambda x: x[1]) if fr_rows else None
    fr_max_pair = max(fr_rows, key=lambda x: x[1]) if fr_rows else None
    ih_vals = [
        int(r["funding_interval_hours"])
        for r in bars
        if r.get("funding_interval_hours") is not None
    ]
    ih0 = _int_opt(start_state.get("funding_interval_hours")) or (
        ih_vals[0] if ih_vals else None
    )
    ih1 = ih_vals[-1] if ih_vals else ih0

    b_avgs = [float(r["basis_avg"]) for r in bars if r["basis_avg"] is not None]
    b_mins = [
        float(r["basis_min"]) for r in bars if r["basis_min"] is not None
    ] or b_avgs
    b_maxs = [
        float(r["basis_max"]) for r in bars if r["basis_max"] is not None
    ] or b_avgs

    ratios: dict[str, Any] = {}
    for prefix, col in (
        ("acc", "account_ls_ratio"),
        ("tacc", "top_account_ls_ratio"),
        ("tpos", "top_position_ls_ratio"),
    ):
        v0 = _finite_pos(start_state.get(col)) or _first_valid(bars, col)
        v1 = _last_valid(bars, col)
        ratios[f"{prefix}0"] = v0
        ratios[f"{prefix}1"] = v1
    acc_rows = [
        (r["time"], float(r["account_ls_ratio"]))
        for r in bars
        if r["account_ls_ratio"] is not None
    ]
    acc_min_pair = min(acc_rows, key=lambda x: x[1]) if acc_rows else None
    acc_max_pair = max(acc_rows, key=lambda x: x[1]) if acc_rows else None
    ratios["acc_min"] = acc_min_pair[1] if acc_min_pair else None
    ratios["acc_min_t"] = acc_min_pair[0] if acc_min_pair else None
    ratios["acc_max"] = acc_max_pair[1] if acc_max_pair else None
    ratios["acc_max_t"] = acc_max_pair[0] if acc_max_pair else None

    # Liquidations (exact enum: OBSERVED / NONE_OBSERVED)
    lq_rows = [r for r in bars if r["liq_ok"]]
    liq_ok_frac = len(lq_rows) / n if n > 0 else 0.0
    liq_first_t = lq_rows[0]["time"] if lq_rows else None
    liq_covered_vol = sum(float(r["volume_usd"] or 0.0) for r in lq_rows)
    lliq = sum(float(r["long_liq_usd"] or 0.0) for r in lq_rows) if lq_rows else 0.0
    sliq = sum(float(r["short_liq_usd"] or 0.0) for r in lq_rows) if lq_rows else 0.0
    liq_max_rows = [
        (r["time"], float(r["liq_max_single_usd"]))
        for r in lq_rows
        if r["liq_max_single_usd"] is not None and float(r["liq_max_single_usd"]) > 0
    ]
    liq_peak_pair = (
        max(
            lq_rows,
            key=lambda r: (
                float(r["long_liq_usd"] or 0.0) + float(r["short_liq_usd"] or 0.0)
            ),
        )
        if lq_rows and (lliq + sliq) > 0
        else None
    )
    liq_max_single = (
        max(v for _, v in liq_max_rows)
        if liq_max_rows
        else (
            float(liq_peak_pair["long_liq_usd"] or 0.0)
            + float(liq_peak_pair["short_liq_usd"] or 0.0)
            if liq_peak_pair is not None
            else None
        )
    )
    liq_counts = [int(r["liq_count"]) for r in lq_rows if r["liq_count"] is not None]

    # Orderbook (exact enum: book_status == 'VALID')
    bk_rows = [r for r in bars if r["book_ok"]]
    book_ok_frac = len(bk_rows) / n if n > 0 else 0.0
    book_first_t = bk_rows[0]["time"] if bk_rows else None
    ask10 = [
        float(r["ask_depth_10bps_usd_avg"])
        for r in bk_rows
        if r["ask_depth_10bps_usd_avg"] is not None
    ]
    bid10 = [
        float(r["bid_depth_10bps_usd_avg"])
        for r in bk_rows
        if r["bid_depth_10bps_usd_avg"] is not None
    ]
    ask10_min = [
        float(r["ask_depth_10bps_usd_min"])
        for r in bk_rows
        if r["ask_depth_10bps_usd_min"] is not None
    ]
    bid10_min = [
        float(r["bid_depth_10bps_usd_min"])
        for r in bk_rows
        if r["bid_depth_10bps_usd_min"] is not None
    ]
    ask_t10 = [
        float(r["ask_depth_10_avg"])
        for r in bk_rows
        if r["ask_depth_10_avg"] is not None
    ]
    bid_t10 = [
        float(r["bid_depth_10_avg"])
        for r in bk_rows
        if r["bid_depth_10_avg"] is not None
    ]
    obi10 = [
        float(r["obi_10bps_avg"]) for r in bk_rows if r["obi_10bps_avg"] is not None
    ]
    obis = [float(r["obi_avg"]) for r in bk_rows if r["obi_avg"] is not None]
    spds = [
        float(r["spread_bps_avg"]) for r in bk_rows if r["spread_bps_avg"] is not None
    ]
    spd_maxs = [
        float(r["spread_bps_max"]) for r in bk_rows if r["spread_bps_max"] is not None
    ]
    ask_ex = sum(int(r["ask_exhausted_minutes"] or 0) for r in bk_rows)
    bid_ex = sum(int(r["bid_exhausted_minutes"] or 0) for r in bk_rows)

    # Spot (exact enum: spot_status == 'VALID'; share from summed volumes)
    sp_rows = [r for r in bars if r["spot_ok"]]
    spot_ok_frac = len(sp_rows) / n if n > 0 else 0.0
    svol = sum(float(r["spot_volume_usd"] or 0.0) for r in sp_rows) if sp_rows else 0.0
    sbuy = (
        sum(float(r["spot_taker_buy_usd"] or 0.0) for r in sp_rows) if sp_rows else 0.0
    )
    sdelta = sum(float(r["spot_delta_usd"] or 0.0) for r in sp_rows) if sp_rows else 0.0
    sdr = (sdelta / svol * 100.0) if svol > 0 else None
    sp_perp_rows = [
        r
        for r in sp_rows
        if r.get("perp_ok", r.get("volume_usd") is not None)
        and r["volume_usd"] is not None
    ]
    sp_both_svol = sum(float(r["spot_volume_usd"] or 0.0) for r in sp_perp_rows)
    sp_perp_vol = sum(float(r["volume_usd"] or 0.0) for r in sp_perp_rows)
    share_pct = (
        (sp_both_svol / (sp_both_svol + sp_perp_vol) * 100.0)
        if sp_perp_rows and (sp_both_svol + sp_perp_vol) > 0
        else None
    )
    prems = [
        float(r["spot_premium"]) * 100.0
        for r in sp_rows
        if r["spot_premium"] is not None
    ]

    return {
        "t0": bars[0]["time"],
        "t1": bars[-1]["time"] + FIVE_MINUTES,
        "p0": p0,
        "p1": p1,
        "pct": pct_change(p0, p1),
        "n": n,
        "hours": n * 5.0 / 60.0,
        "hi": float(hi_row["high"]),
        "hi_t": hi_row["time"],
        "lo": float(lo_row["low"]),
        "lo_t": lo_row["time"],
        "perp_ok": perp_ok_frac,
        "vol": vol,
        "vol_peak_1h": vol_peak_1h,
        "vol_peak_1h_t": vol_peak_1h_t,
        "buy_vol": sum(buy_vals) if buy_vals else None,
        "sell_vol": sum(sell_vals) if sell_vals else None,
        "delta": delta,
        "dr": dr,
        "vshare": vshare,
        "vx": vx,
        "trades": trades,
        "ats": ats,
        "atsx": atsx,
        "ats_30m_max": ats_30m_max,
        "ats_30m_max_t": ats_30m_max_t,
        "ats_30m_max_x": ats_30m_max_x,
        "oi0": oi0,
        "oi1": oi1,
        "doi": doi,
        "oi_max": oi_max_pair[1] if oi_max_pair else None,
        "oi_max_t": oi_max_pair[0] if oi_max_pair else None,
        "oi_min": oi_min_pair[1] if oi_min_pair else None,
        "oi_min_t": oi_min_pair[0] if oi_min_pair else None,
        "fr0": fr0,
        "fr1": fr1,
        "fr_min": fr_min_pair[1] if fr_min_pair else None,
        "fr_min_t": fr_min_pair[0] if fr_min_pair else None,
        "fr_max": fr_max_pair[1] if fr_max_pair else None,
        "fr_max_t": fr_max_pair[0] if fr_max_pair else None,
        "ih0": ih0,
        "ih1": ih1,
        "bavg": _mean_opt(b_avgs),
        "bmin": min(b_mins) if b_mins else None,
        "bmax": max(b_maxs) if b_maxs else None,
        **ratios,
        "liq_ok": liq_ok_frac,
        "liq_first_t": liq_first_t,
        "liq_covered_vol": liq_covered_vol,
        "lliq": lliq,
        "sliq": sliq,
        "liq_count": sum(liq_counts) if liq_counts else None,
        "liq_max_single": liq_max_single,
        "liq_peak_t": liq_peak_pair["time"] if liq_peak_pair is not None else None,
        "book_ok": book_ok_frac,
        "book_first_t": book_first_t,
        "ask_med": _median_opt(ask10),
        "bid_med": _median_opt(bid10),
        "ask_min": min(ask10_min) if ask10_min else None,
        "bid_min": min(bid10_min) if bid10_min else None,
        "ask_t10_med": _median_opt(ask_t10),
        "bid_t10_med": _median_opt(bid_t10),
        "obi10": _mean_opt(obi10),
        "obi": _mean_opt(obis),
        "spd_avg": _mean_opt(spds),
        "spd_max": max(spd_maxs) if spd_maxs else None,
        "ask_ex": ask_ex,
        "bid_ex": bid_ex,
        "spot_ok": spot_ok_frac,
        "svol": svol,
        "sbuy": sbuy,
        "sdelta": sdelta,
        "sdr": sdr,
        "share": share_pct,
        "prem0": prems[0] if prems else None,
        "prem1": prems[-1] if prems else None,
        "prem_min": min(prems) if prems else None,
        "prem_max": max(prems) if prems else None,
    }


def _book_baseline_6h(
    all_rows: Sequence[Mapping[str, Any]],
    t0: datetime,
) -> tuple[float | None, float | None, int]:
    lo = t0 - timedelta(hours=6)
    asks: list[float] = []
    bids: list[float] = []
    cnt = 0
    for r in all_rows:
        t = r["time"]
        if t < lo:
            continue
        if t >= t0:
            break
        if r["book_ok"]:
            cnt += 1
            if r["ask_depth_10bps_usd_avg"] is not None:
                asks.append(float(r["ask_depth_10bps_usd_avg"]))
            if r["bid_depth_10bps_usd_avg"] is not None:
                bids.append(float(r["bid_depth_10bps_usd_avg"]))
    return _median_opt(asks), _median_opt(bids), cnt


# ---------------- Deterministic rule engine ----------------


def describe_liq_tier(
    liq_usd: float, vol_usd: float, *, allow_shock: bool = True
) -> str | None:
    """3-tier liquidation attribution with mandatory lower-bound caveat."""
    if vol_usd <= 0 or liq_usd <= 0:
        return None
    share_pct = liq_usd / vol_usd * 100.0
    share_r = round(share_pct, 2)
    if share_r >= LIQ_SHOCK_PCT and allow_shock:
        return (
            f"显著强平冲击（记录到 {fmt_money(liq_usd)}，占成交 {share_r:.2f}%，"
            "已达 1% 冲击门槛；推送数据只是下限）"
        )
    if share_r >= LIQ_PARTICIPATION_PCT:
        if share_r >= LIQ_SHOCK_PCT:
            return (
                f"有明显单边强平参与（记录到 {fmt_money(liq_usd)}，"
                f"占覆盖成交 {share_r:.2f}%；未达全段强平主导条件，推送数据只是下限）"
            )
        return (
            f"有明显单边强平参与（记录到 {fmt_money(liq_usd)}，"
            f"占成交 {share_r:.2f}%；下限，未达 1% 纯逼空/连环强平门槛）"
        )
    return None


def _effective_cap_floor(
    cap_pct: float | None,
    floor_pct: float | None,
) -> tuple[float, float, bool]:
    """Resolve effective cap/floor % for pin detection; detect narrow post-clamps."""
    raw_cap = abs(cap_pct) if cap_pct is not None and cap_pct > 0 else 2.0
    raw_flr = -abs(floor_pct) if floor_pct is not None and floor_pct < 0 else -raw_cap
    narrow_clamp = raw_cap <= CAP_PIN_MIN_ABS_PCT
    if narrow_clamp:
        return FALLBACK_EXTREME_CAP_PCT, -FALLBACK_EXTREME_CAP_PCT, True
    return raw_cap, raw_flr, False


def resolve_wide_cap_floor(
    *,
    cap_pct: float | None,
    floor_pct: float | None,
    funding_settlements: Sequence[Mapping[str, Any]] = (),
    rows_5m: Sequence[Mapping[str, Any]] = (),
) -> tuple[float, float, bool, bool]:
    """Resolve wide-period ``(eff_cap, eff_flr, is_narrow_meta, is_fallback)``.

    When ``bn_symbols`` currently has a narrowed cap (``<= CAP_PIN_MIN_ABS_PCT``),
    prefer the actual extreme settled in ``public.bn_funding`` whenever
    ``settled_max >= FALLBACK_EXTREME_CAP_PCT`` (never let 5m predicted funding
    replace the settled exchange cap). Fall back to 5m predicted extreme only
    when no settled extreme reaches ``FALLBACK_EXTREME_CAP_PCT``; otherwise use
    ``FALLBACK_EXTREME_CAP_PCT`` with ``is_fallback=True``.
    """
    raw_cap = abs(cap_pct) if cap_pct is not None and cap_pct > 0 else 2.0
    raw_flr = -abs(floor_pct) if floor_pct is not None and floor_pct < 0 else -raw_cap
    narrow_clamp = raw_cap <= CAP_PIN_MIN_ABS_PCT
    if not narrow_clamp:
        return raw_cap, raw_flr, False, False

    settled_max = 0.0
    for s in funding_settlements:
        r = _finite(s.get("funding_rate"))
        if r is not None:
            settled_max = max(settled_max, abs(r) * 100.0)
    if settled_max >= FALLBACK_EXTREME_CAP_PCT:
        return settled_max, -settled_max, True, False

    pred_max = 0.0
    for row in rows_5m:
        fp = _finite(row.get("funding_pct"))
        if fp is None:
            fr = _finite(row.get("funding_rate"))
            if fr is not None:
                fp = fr * 100.0
        if fp is not None:
            pred_max = max(pred_max, abs(fp))
    if pred_max >= FALLBACK_EXTREME_CAP_PCT:
        return pred_max, -pred_max, True, False

    return FALLBACK_EXTREME_CAP_PCT, -FALLBACK_EXTREME_CAP_PCT, True, True


def resolve_narrow_cap_since(
    funding_settlements: Sequence[Mapping[str, Any]],
    *,
    cap_pct: float | None,
    floor_pct: float | None,
    rows_5m: Sequence[Mapping[str, Any]] = (),
) -> tuple[datetime | None, bool]:
    """Return ``(narrow_since, transition_observed)`` for a narrowed funding cap.

    For a narrowed cap ``c`` (``|cap| <= CAP_PIN_MIN_ABS_PCT``), ``narrow_since``
    is the first 5m bar (or settlement if ``rows_5m`` is empty) strictly after
    the last bar (settled OR 5m predicted) with ``|rate_pct| > c``. If all
    observations in the report window are already within ``±c``, returns
    ``(earliest_time, False)``.
    """
    _, _, narrow_clamp = _effective_cap_floor(cap_pct, floor_pct)
    if not narrow_clamp or (not funding_settlements and not rows_5m):
        return None, False

    limit_pct = max(
        abs(cap_pct) if cap_pct is not None else 0.0,
        abs(floor_pct) if floor_pct is not None else 0.0,
    )
    if limit_pct <= 0.0:
        return None, False

    by_time: dict[datetime, float] = {}
    for row in funding_settlements:
        t_raw = row.get("time")
        r_raw = _finite(row.get("funding_rate"))
        if t_raw is None or r_raw is None:
            continue
        ts = _as_utc(t_raw)
        rate_abs_pct = abs(r_raw) * 100.0
        prev = by_time.get(ts)
        if prev is None or rate_abs_pct > prev:
            by_time[ts] = rate_abs_pct

    bar_times_set: set[datetime] = set()
    for row in rows_5m:
        t_raw = row.get("time")
        fp = _finite(row.get("funding_pct"))
        if fp is None:
            fr = _finite(row.get("funding_rate"))
            if fr is not None:
                fp = fr * 100.0
        if t_raw is None or fp is None:
            continue
        ts = _as_utc(t_raw)
        bar_times_set.add(ts)
        rate_abs_pct = abs(fp)
        prev = by_time.get(ts)
        if prev is None or rate_abs_pct > prev:
            by_time[ts] = rate_abs_pct

    if not by_time:
        return None, False

    all_times = sorted(by_time)
    bar_times = sorted(bar_times_set)
    eps = 1e-5  # percent units (1e-7 decimal)
    wide_times = [t for t in all_times if by_time[t] > limit_pct + eps]
    if wide_times:
        last_wide = max(wide_times)
        for t in bar_times:
            if t > last_wide:
                return t, True
        for t in all_times:
            if t > last_wide:
                return t, True
        return None, False

    return (bar_times[0] if bar_times else all_times[0]), False


def _detect_end_cap_clamp(
    o: Mapping[str, Any],
    *,
    cap_pct: float | None,
    floor_pct: float | None,
    narrow_since: datetime | None = None,
    wide_cap_pct: float | None = None,
    wide_floor_pct: float | None = None,
    wide_is_fallback: bool | None = None,
) -> tuple[float | None, bool]:
    """Return ``(bound_pct, is_fallback)`` if leg-end funding sits on cap/floor."""
    f1 = o.get("fr1")
    if f1 is None:
        return None, False
    f0 = o.get("fr0")
    ih0, ih1 = o.get("ih0"), o.get("ih1")
    bavg = o.get("bavg")
    prem1 = o.get("prem1")
    eff_cap, eff_flr, narrow_clamp = _effective_cap_floor(cap_pct, floor_pct)
    is_fb = narrow_clamp if wide_is_fallback is None else wide_is_fallback
    if wide_cap_pct is not None:
        eff_cap = abs(wide_cap_pct)
    if wide_floor_pct is not None:
        eff_flr = -abs(wide_floor_pct)

    # Case A: wide cap/floor (or historical ±2% extreme when current cap was narrowed)
    if f1 <= min(-CAP_PIN_MIN_ABS_PCT, 0.9 * eff_flr):
        if is_fb:
            obs_mag = max(abs(f1), abs(f0) if f0 is not None else 0.0)
            bound_mag = max(abs(eff_flr), obs_mag)
            fb_out = obs_mag < FALLBACK_EXTREME_CAP_PCT
            return -bound_mag, fb_out
        return eff_flr, False
    if f1 >= max(CAP_PIN_MIN_ABS_PCT, 0.9 * eff_cap):
        if is_fb:
            obs_mag = max(abs(f1), abs(f0) if f0 is not None else 0.0)
            bound_mag = max(abs(eff_cap), obs_mag)
            fb_out = obs_mag < FALLBACK_EXTREME_CAP_PCT
            return bound_mag, fb_out
        return eff_cap, False

    # Case B: narrowed exchange cap/floor clamp — effective ONLY on [narrow_since, inf)
    leg_end = o.get("t1")
    narrow_active = bool(
        narrow_clamp
        and narrow_since is not None
        and leg_end is not None
        and _as_utc(leg_end) >= _as_utc(narrow_since)
    )
    if narrow_active:
        raw_cap = abs(cap_pct) if cap_pct is not None and cap_pct > 0 else 0.005
        raw_flr = (
            -abs(floor_pct) if floor_pct is not None and floor_pct < 0 else -raw_cap
        )
        stressed = bool(
            (f0 is not None and abs(f0) >= CAP_PIN_MIN_ABS_PCT)
            or (ih0 is not None and ih1 is not None and ih0 != ih1)
            or (bavg is not None and abs(bavg) >= 50.0)
            or (prem1 is not None and abs(prem1) >= 3.0)
        )
        # Negative -0.0050% is NEVER neutral (+0.0050%), valid ONLY >= narrow_since
        if abs(f1 - raw_flr) <= 0.0005 and (f1 < 0 or stressed):
            return raw_flr, False
        if abs(f1 - raw_cap) <= 0.0005 and stressed:
            return raw_cap, False
    return None, False


def describe_funding(
    o: Mapping[str, Any],
    *,
    cap_pct: float | None,
    floor_pct: float | None,
    narrow_since: datetime | None = None,
    wide_cap_pct: float | None = None,
    wide_floor_pct: float | None = None,
    wide_is_fallback: bool | None = None,
) -> str | None:
    """Describe funding sign/direction, cap clamps, and intra-leg extremes."""
    f0, f1, ih = o.get("fr0"), o.get("fr1"), o.get("ih1")
    fr_min = o.get("fr_min")
    fr_max = o.get("fr_max")
    fr_min_t = o.get("fr_min_t")
    fr_max_t = o.get("fr_max_t")
    parts: list[str] = []

    clamped_bound, clamped_is_fb = _detect_end_cap_clamp(
        o,
        cap_pct=cap_pct,
        floor_pct=floor_pct,
        narrow_since=narrow_since,
        wide_cap_pct=wide_cap_pct,
        wide_floor_pct=wide_floor_pct,
        wide_is_fallback=wide_is_fallback,
    )
    ep_lo = min(f0, f1) if f0 is not None and f1 is not None else None
    ep_hi = max(f0, f1) if f0 is not None and f1 is not None else None
    deep_intra_low = bool(
        fr_min is not None and ep_lo is not None and fr_min < ep_lo - 0.005
    )
    deep_intra_high = bool(
        fr_max is not None and ep_hi is not None and fr_max > ep_hi + 0.005
    )

    flipped_pos_to_neg = False
    if clamped_bound is not None and f0 is not None and f1 is not None:
        cap_s = fmt_cap(clamped_bound)
        bound_lbl = f"参考值 {cap_s}" if clamped_is_fb else cap_s
        parts.append(
            f"资金费 {fmt_fr(f0)}→{fmt_fr(f1)}，"
            f"资金费被交易所上下限压住（{bound_lbl}），"
            "不能据此判断拥挤变化"
        )
    elif f0 is not None and f1 is not None:
        nu = neutral_funding_pct(ih)
        if f0 < 0 and f1 < 0 and fr_max is not None and fr_max > 0:
            t_s = f" 于 {fmt_bj(fr_max_t)}" if fr_max_t is not None else ""
            parts.append(
                f"资金费段内由正转负 {fmt_fr(f0)}→{fmt_fr(f1)}"
                f"（最高 +{fmt_fr(fr_max)}{t_s}）"
            )
            flipped_pos_to_neg = True
        elif abs(f1 - f0) >= 0.005:
            if f0 < 0 and f1 < 0:
                if f1 > f0:
                    if fr_min is not None and fr_min < ep_lo - 0.05:
                        parts.append(
                            f"负费率段内宽幅震荡 {fmt_fr(f0)}→{fmt_fr(f1)}"
                            "（曾深探更低负费率）"
                        )
                    else:
                        parts.append(
                            f"负费率收窄 {fmt_fr(f0)}→{fmt_fr(f1)}（空头付费压力缓解）"
                        )
                else:
                    parts.append(
                        f"负费率加深 {fmt_fr(f0)}→{fmt_fr(f1)}"
                        "（空头付费更多，做空更拥挤）"
                    )
            elif f1 < 0 <= f0:
                parts.append(
                    f"资金费由正转负 {fmt_fr(f0)}→{fmt_fr(f1)}（转为空头付费）"
                )
            elif f0 < 0 <= f1:
                parts.append(
                    f"资金费由负转正 {fmt_fr(f0)}→{fmt_fr(f1)}（空头付费结束）"
                )
            elif f1 > f0:
                if f1 <= nu + 0.0005:
                    parts.append(
                        f"资金费回升至中性附近 {fmt_fr(f0)}→{fmt_fr(f1)}"
                        f"（中性值 {fmt_fr(nu)}）"
                    )
                else:
                    parts.append(
                        f"资金费上升 {fmt_fr(f0)}→{fmt_fr(f1)}"
                        f"（多头付费增加，多单更拥挤；中性值 {fmt_fr(nu)}）"
                    )
            else:
                if f0 > nu:
                    parts.append(
                        f"资金费回落 {fmt_fr(f0)}→{fmt_fr(f1)}"
                        f"（多头付费减少，向中性 {fmt_fr(nu)} 靠拢）"
                    )
                else:
                    parts.append(
                        f"资金费回落 {fmt_fr(f0)}→{fmt_fr(f1)}"
                        f"（多头付费减少，降至中性 {fmt_fr(nu)} 以下）"
                    )

    if deep_intra_low and fr_min is not None:
        t_s = f"（{fmt_bj(fr_min_t)}）" if fr_min_t is not None else ""
        parts.append(f"段内资金费最低探至 {fmt_fr(fr_min)}{t_s}")
    if deep_intra_high and fr_max is not None and not flipped_pos_to_neg:
        t_s = f"（{fmt_bj(fr_max_t)}）" if fr_max_t is not None else ""
        parts.append(f"段内资金费最高触及 {fmt_fr(fr_max)}{t_s}")

    eff_cap, eff_flr, narrow_clamp = _effective_cap_floor(cap_pct, floor_pct)
    is_fb = narrow_clamp if wide_is_fallback is None else wide_is_fallback
    if wide_cap_pct is not None:
        eff_cap = abs(wide_cap_pct)
    if wide_floor_pct is not None:
        eff_flr = -abs(wide_floor_pct)
    if (
        clamped_bound is None
        and fr_min is not None
        and fr_min <= min(-CAP_PIN_MIN_ABS_PCT, 0.9 * eff_flr)
    ):
        if not is_fb and abs(fr_min) > abs(eff_flr) + 1e-4:
            flr_s = fmt_cap(eff_flr)
            parts.append(f"段内预测资金费最低 {fmt_fr(fr_min)}（结算下限 {flr_s}）")
        else:
            flr_s = fmt_cap(-max(abs(eff_flr), abs(fr_min)))
            if is_fb and abs(fr_min) < FALLBACK_EXTREME_CAP_PCT:
                tag = "参考值下限"
            else:
                tag = "下限"
            parts.append(f"段内资金费触及下限附近 {fmt_fr(fr_min)}（{tag} {flr_s}）")
    if (
        clamped_bound is None
        and fr_max is not None
        and fr_max >= max(CAP_PIN_MIN_ABS_PCT, 0.9 * eff_cap)
    ):
        if not is_fb and abs(fr_max) > abs(eff_cap) + 1e-4:
            cap_s = fmt_cap(eff_cap)
            parts.append(f"段内预测资金费最高 {fmt_fr(fr_max)}（结算上限 +{cap_s}）")
        else:
            cap_s = fmt_cap(max(abs(eff_cap), abs(fr_max)))
            if is_fb and abs(fr_max) < FALLBACK_EXTREME_CAP_PCT:
                tag = "参考值上限"
            else:
                tag = "上限"
            parts.append(f"段内资金费触及上限附近 {fmt_fr(fr_max)}（{tag} +{cap_s}）")
    ih0, ih1 = o.get("ih0"), o.get("ih1")
    if ih0 is not None and ih1 is not None and ih0 != ih1:
        parts.append(
            f"资金费结算周期 {int(ih0)}h→{int(ih1)}h（交易所因费率极端调整周期）"
        )
    return "；".join(parts) if parts else None


def _oi_strength_label(doi: float) -> str:
    mag = "明显" if abs(doi) >= OI_CLEAR_PCT else "小幅"
    verb = "增加" if doi > 0 else "减少"
    return f"持仓{mag}{verb} {doi:+.1f}%"


def judge_leg(
    o: Mapping[str, Any],
    *,
    has_spot_pair: bool,
    cap_pct: float | None = 2.0,
    floor_pct: float | None = -2.0,
    narrow_since: datetime | None = None,
    wide_cap_pct: float | None = None,
    wide_floor_pct: float | None = None,
    wide_is_fallback: bool | None = None,
    book_baseline: tuple[float | None, float | None, int] = (None, None, 0),
    emit_volume_callout: bool = True,
) -> tuple[list[str], list[str], list[str], list[str], list[str]]:
    """Deterministic per-leg attribution (buyers, sellers, notes, tags, questions)."""
    pct = o.get("pct")
    up = (pct or 0.0) > 0.0
    doi = o.get("doi")
    dr = o.get("dr")
    perp_ok = float(o.get("perp_ok", 1.0 if o.get("vol") is not None else 0.0))

    buyers: list[str] = []
    sellers: list[str] = []
    notes: list[str] = []
    tags: list[str] = []
    questions: list[str] = []
    if perp_ok <= 0.0:
        notes.append("本段缺合约成交数据（未采集），合约买卖与现货占比无法判断")

    liq_ok_frac = float(o.get("liq_ok") or 0.0)
    liq_has = liq_ok_frac > 0.0
    liq_partial = 0.0 < liq_ok_frac < 1.0
    liq_cov_tag = (
        f"（仅覆盖 {fmt_bj(o.get('liq_first_t'))} 起）"
        if liq_partial and o.get("liq_first_t") is not None
        else ""
    )
    leg_vol = float(o.get("vol") or 0.0)
    liq_denom = float(o.get("liq_covered_vol") or 0.0) or leg_vol

    spot_ok = float(o.get("spot_ok") or 0.0) > 0.8
    share = o.get("share")
    spot_main = spot_ok and share is not None and share >= 10.0
    sdr = o.get("sdr")
    sdelta = float(o.get("sdelta") or 0.0)

    oi_up = doi is not None and doi >= OI_BORDERLINE_PCT
    oi_clear_up = doi is not None and doi >= OI_CLEAR_PCT
    oi_dn = doi is not None and doi <= -OI_BORDERLINE_PCT
    oi_clear_dn = doi is not None and doi <= -OI_CLEAR_PCT
    dr_val = dr if dr is not None else 0.0
    is_dist_absorption = (
        pct is not None
        and DIST_ABSORPTION_MIN_PCT <= pct <= DIST_ABSORPTION_MAX_PCT
        and dr is not None
        and dr >= 1.0
        and (doi is None or doi >= -1.0)
    )

    clamped_bound, _ = _detect_end_cap_clamp(
        o,
        cap_pct=cap_pct,
        floor_pct=floor_pct,
        narrow_since=narrow_since,
        wide_cap_pct=wide_cap_pct,
        wide_floor_pct=wide_floor_pct,
        wide_is_fallback=wide_is_fallback,
    )
    funding_clamped = clamped_bound is not None

    # 1) Core price x OI_coin x perp_delta x liquidation backbone
    if up:
        if liq_has and liq_denom > 0 and o["sliq"] >= 2.0 * max(float(o["lliq"]), 1.0):
            sliq_usd = float(o["sliq"])
            sliq_share = sliq_usd / liq_denom * 100.0
            sliq_hit = sliq_share >= 0.5 or (
                oi_clear_dn and sliq_share >= LIQ_PARTICIPATION_PCT
            )
            if sliq_hit:
                sliq_full_cov = liq_ok_frac >= LIQ_FULL_MIN_COVERAGE or (
                    leg_vol > 0 and sliq_usd / leg_vol * 100.0 >= LIQ_SHOCK_PCT
                )
                sliq_full = (
                    round(sliq_share, 2) >= LIQ_SHOCK_PCT
                    and sliq_full_cov
                    and sliq_usd >= LIQ_FULL_MIN_NOTIONAL_USD
                    and pct is not None
                    and pct >= LIQ_FULL_MIN_PCT
                )
                tier = describe_liq_tier(sliq_usd, liq_denom, allow_shock=sliq_full)
                if tier:
                    if sliq_full:
                        buyers.append(f"空单被强平推升{liq_cov_tag}：" + tier)
                        tags.append("short_squeeze")
                    else:
                        buyers.append(f"空单强平参与{liq_cov_tag}：" + tier)
                        tags.append("short_liq_participation")
        if oi_up and dr is not None and dr >= 1.0:
            if not is_dist_absorption:
                prefix = "新开多单主动追买" if oi_clear_up else "小幅加仓配合主动追买"
                buyers.append(
                    f"{prefix}（{_oi_strength_label(doi)}，"
                    f"合约主动净买 {fmt_signed_money(o['delta'])}，"
                    f"占成交 {dr:+.1f}%）"
                )
                tags.append("active_chase_buy")
        elif oi_up and dr is not None and dr <= -1.0:
            sellers.append(
                f"上涨途中合约主动净卖 {fmt_signed_money(o['delta'])}（{dr:+.1f}%）"
                f"而{_oi_strength_label(doi)}：有人顶着涨势开空，形成潜在逼空燃料"
            )
            tags.append("shorts_into_rise")
        elif oi_up:
            notes.append(
                f"多空同时加仓（{_oi_strength_label(doi)}），"
                f"合约主动买卖基本相抵（{dr_val:+.1f}%）"
            )
            tags.append("two_way_build")
        elif oi_dn:
            if dr is not None and dr >= 0.5:
                buyers.append(
                    f"空头主动买回平仓（{_oi_strength_label(doi)}，"
                    f"合约主动净买 {fmt_signed_money(o['delta'])}，{dr:+.1f}%）"
                )
                tags.append("short_covering")
            elif dr is not None and dr <= 0.0:
                notes.append(
                    f"价涨仓降（{_oi_strength_label(doi)}）但合约主动净卖 "
                    f"{fmt_signed_money(o['delta'])}（{dr:+.1f}%）："
                    "多空同平+被动买盘承接，不能归因于空头主动买回"
                )
                tags.append("passive_bid_unwind")
            else:
                notes.append(
                    f"价涨仓降（{_oi_strength_label(doi)}），"
                    f"合约主动净买偏弱（{dr_val:+.1f}%）"
                )
                tags.append("mixed_unwind")
            if oi_clear_dn and not liq_has:
                notes.append("本段缺爆仓数据，无法区分平仓里有多少是被强平")
            elif oi_clear_dn and liq_partial and o.get("liq_first_t") is not None:
                notes.append(
                    f"本段爆仓仅覆盖 {fmt_bj(o['liq_first_t'])} 起，"
                    "此前平仓无法区分强平占比"
                )
        elif dr is not None and dr >= 1.0:
            if not is_dist_absorption:
                doi_s = f"{doi:+.1f}%" if doi is not None else "—"
                buyers.append(
                    f"持仓基本不变（{doi_s}），"
                    f"合约主动净买 {fmt_signed_money(o['delta'])}（{dr:+.1f}%）"
                    "推动换手上涨"
                )
                tags.append("turnover_buy")

        # Spot / external-led rise attribution
        if dr is not None and dr < 0.5 and "short_covering" not in tags:
            if spot_main and sdr is not None and sdr >= 2.0:
                buyers.append(
                    f"币安现货主动净买 {fmt_signed_money(sdelta)}"
                    f"（占现货成交 {sdr:+.1f}%，现货占全部成交 {share:.0f}%）："
                    "本段主要由币安现货推升"
                )
                tags.append("spot_led")
            else:
                if not has_spot_pair:
                    why = "币安无现货交易对（未覆盖站外现货）"
                elif share is not None:
                    why = f"币安现货仅占成交 {share:.0f}%"
                else:
                    why = "币安现货数据不全"
                notes.append(
                    f"合约未见主动追买（{dr:+.1f}%），且{why}："
                    "推力可能来自站外现货或被动买盘承接，数据无法再细分"
                )
                tags.append("external_or_passive_led")
                questions.append("上涨但合约未见主动追买，且非币安现货主力，推力在哪？")
        elif spot_main and sdr is not None and abs(sdr) >= 2.0:
            target = buyers if sdelta > 0 else sellers
            verb = "买" if sdelta > 0 else "卖"
            target.append(
                f"币安现货主动净{verb} {fmt_signed_money(sdelta)}"
                f"（{sdr:+.1f}%，现货占成交 {share:.0f}%）"
            )
    else:
        if liq_has and liq_denom > 0 and o["lliq"] >= 2.0 * max(float(o["sliq"]), 1.0):
            lliq_usd = float(o["lliq"])
            lliq_share = lliq_usd / liq_denom * 100.0
            lliq_hit = lliq_share >= 0.5 or (
                oi_clear_dn and lliq_share >= LIQ_PARTICIPATION_PCT
            )
            if lliq_hit:
                lliq_full_cov = liq_ok_frac >= LIQ_FULL_MIN_COVERAGE or (
                    leg_vol > 0 and lliq_usd / leg_vol * 100.0 >= LIQ_SHOCK_PCT
                )
                lliq_full = (
                    round(lliq_share, 2) >= LIQ_SHOCK_PCT
                    and lliq_full_cov
                    and lliq_usd >= LIQ_FULL_MIN_NOTIONAL_USD
                    and pct is not None
                    and pct <= -LIQ_FULL_MIN_PCT
                )
                tier = describe_liq_tier(lliq_usd, liq_denom, allow_shock=lliq_full)
                if tier:
                    if lliq_full:
                        sellers.append(f"多单被强平砸下{liq_cov_tag}：" + tier)
                        tags.append("long_liquidation")
                    else:
                        sellers.append(f"多单强平参与{liq_cov_tag}：" + tier)
                        tags.append("long_liq_participation")
        if oi_up and dr is not None and dr <= -1.0:
            confirm = ""
            bavg_v = o.get("bavg")
            fr1_v = o.get("fr1")
            if (
                not funding_clamped
                and bavg_v is not None
                and bavg_v < 0
                and ((fr1_v is not None and fr1_v < 0) or bavg_v <= -15)
            ):
                confirm = "（负费率/负基差印证空头主导）"
            elif bavg_v is not None and bavg_v > 0 and fr1_v is not None and fr1_v > 0:
                confirm = "（但段均基差与资金费均为正，缺少负费率/负基差印证）"
            prefix = "新开空单主动打压" if oi_clear_up else "小幅加仓配合主动砸盘"
            sellers.append(
                f"{prefix}（{_oi_strength_label(doi)}，"
                f"合约主动净卖 {fmt_signed_money(o['delta'])}，"
                f"{dr:+.1f}%）{confirm}"
            )
            tags.append("short_attack")
        elif oi_up and dr is not None and dr >= 1.0:
            buyers.append(
                f"下跌中合约主动净买 {fmt_signed_money(o['delta'])}（{dr:+.1f}%）"
                f"且{_oi_strength_label(doi)}：有人逆势开多抄底，当前处于被套位置"
            )
            tags.append("dip_buyers_trapped")
        elif oi_up:
            notes.append(
                f"多空同时加仓（{_oi_strength_label(doi)}），"
                f"合约主动买卖基本相抵（{dr_val:+.1f}%）"
            )
            tags.append("two_way_build")
        elif oi_dn:
            if dr is not None and dr <= -0.5:
                confirm = ""
                fr0, fr1, ih1 = o.get("fr0"), o.get("fr1"), o.get("ih1")
                nu = neutral_funding_pct(ih1)
                if (
                    fr0 is not None
                    and fr1 is not None
                    and fr0 > nu
                    and fr1 < fr0
                    and abs(fr1 - nu) < abs(fr0 - nu)
                    and abs(fr1 - fr0) >= 0.005
                ):
                    confirm = "（费率向中性回落印证主动减仓）"
                sellers.append(
                    f"多头主动卖出离场（{_oi_strength_label(doi)}，"
                    f"合约主动净卖 {fmt_signed_money(o['delta'])}，"
                    f"{dr:+.1f}%）{confirm}"
                )
                tags.append("voluntary_unwind")
            elif dr is not None and dr >= 0.0:
                notes.append(
                    f"价跌仓降（{_oi_strength_label(doi)}）但合约主动净买 "
                    f"{fmt_signed_money(o['delta'])}（{dr:+.1f}%）："
                    "多空同平，空头获利了结，卖压来自被动挂单"
                )
                tags.append("passive_ask_unwind")
            else:
                notes.append(
                    f"价跌仓降（{_oi_strength_label(doi)}），"
                    f"合约主动净卖偏弱（{dr_val:+.1f}%）"
                )
                tags.append("mixed_unwind")
            if oi_clear_dn and not liq_has:
                notes.append("本段缺爆仓数据，无法区分平仓里有多少是被强平")
            elif oi_clear_dn and liq_partial and o.get("liq_first_t") is not None:
                notes.append(
                    f"本段爆仓仅覆盖 {fmt_bj(o['liq_first_t'])} 起，"
                    "此前平仓无法区分强平占比"
                )
        elif dr is not None and dr <= -1.0:
            doi_s = f"{doi:+.1f}%" if doi is not None else "—"
            sellers.append(
                f"持仓基本不变（{doi_s}），"
                f"合约主动净卖 {fmt_signed_money(o['delta'])}（{dr:+.1f}%）推动换手下跌"
            )
            tags.append("turnover_sell")

        if spot_main and sdr is not None and abs(sdr) >= 2.0:
            target = buyers if sdelta > 0 else sellers
            verb = "买" if sdelta > 0 else "卖"
            target.append(
                f"币安现货主动净{verb} {fmt_signed_money(sdelta)}"
                f"（{sdr:+.1f}%，现货占成交 {share:.0f}%）"
            )

    # 2) Distribution absorption (price flat/mild dip while perp buys & OI holds)
    if is_dist_absorption and "dip_buyers_trapped" not in tags:
        book_ok_frac = float(o.get("book_ok") or 0.0)
        if book_ok_frac >= DIST_ABSORPTION_BOOK_MIN_OK:
            abs_phrase = "卖方挂单在高位持续吸收买盘（派发吸收）"
        else:
            abs_phrase = "被动卖盘在高位吸收买盘（派发吸收，本段无盘口数据）"
        sellers.append(
            f"合约主动净买 {fmt_signed_money(o['delta'])}（{dr:+.1f}%）"
            f"但价格仅 {pct:+.1f}%：{abs_phrase}"
        )
        tags.append("distribution_absorption")

    # 3) Spot vs perp opposite direction
    if (
        spot_main
        and o.get("delta") is not None
        and sdr is not None
        and abs(sdr) >= 5.0
        and dr is not None
        and abs(dr) >= 1.0
        and (sdelta > 0) != (float(o["delta"]) > 0)
    ):
        notes.append(
            f"币安现货与合约主动方向相反（现货 {fmt_signed_money(sdelta)}，"
            f"合约 {fmt_signed_money(o['delta'])}）"
        )
        questions.append("币安现货与合约主动方向相反，是否存在跨市对冲或派发？")

    # 4) Spot-perp premium dislocation (check intra-leg min/max, not just endpoint)
    if spot_ok and o.get("prem_min") is not None and o.get("prem_max") is not None:
        pmin, pmax = float(o["prem_min"]), float(o["prem_max"])
        ext = pmin if abs(pmin) >= abs(pmax) else pmax
        if abs(ext) >= 3.0:
            side = "溢价" if ext > 0 else "折价"
            notes.append(
                f"合约相对币安现货{side}最深 {ext:+.1f}%"
                f"（段初 {fmt_pct(o.get('prem0'))}，段末 {fmt_pct(o.get('prem1'))}）："
                "套利受阻导致两市脱节"
            )
            questions.append("合约相对币安现货价差显著偏离且未被拉平，套利受阻原因？")

    # 5) Mark-index basis (directional wording needs |bavg| >= 10bp & no spot decouple)
    if o.get("bmin") is not None and o.get("bmax") is not None:
        bmin, bmax = float(o["bmin"]), float(o["bmax"])
        bavg = o.get("bavg")
        prem_min_v = o.get("prem_min")
        spot_deep_disc = (
            spot_ok and prem_min_v is not None and float(prem_min_v) <= -10.0
        )
        if bmin <= -50.0 or bmax >= 50.0:
            mean_s = f"{bavg:+.0f}bp" if bavg is not None else "—"
            if bavg is not None and bavg <= -10.0 and bmin <= -50.0:
                extra = f"，另单根最高 {bmax:+.0f}bp" if bmax >= 50.0 else ""
                notes.append(
                    f"合约标记价相对指数价折价最深 {bmin:+.0f}bp"
                    f"（段均 {mean_s}{extra}）：合约被卖得明显低于现货指数"
                )
            elif bavg is not None and bavg >= 10.0 and bmax >= 50.0:
                extra = f"，另单根最深 {bmin:+.0f}bp" if bmin <= -50.0 else ""
                if spot_deep_disc:
                    tail = "指数与币安现货脱节"
                else:
                    tail = "合约买盘明显领先现货指数"
                notes.append(
                    f"合约标记价相对指数价溢价最深 {bmax:+.0f}bp"
                    f"（段均 {mean_s}{extra}）：{tail}"
                )
            elif (
                bavg is not None and abs(bavg) < 10.0 and bmax >= 50.0 and bmin <= -50.0
            ):
                notes.append(
                    f"基差两向剧烈摆动（最高 {bmax:+.0f}bp / "
                    f"最低 {bmin:+.0f}bp，段均 {mean_s}）"
                )
            else:
                ext_b = bmin if abs(bmin) >= abs(bmax) else bmax
                notes.append(f"基差段均 {mean_s}，单根最深 {ext_b:+.0f}bp")

    # 6) 3 Ratios (accurate labels, strictly OI-conditioned to avoid oi_drop_overclaim)
    a0, a1 = o.get("acc0"), o.get("acc1")
    ta0, ta1 = o.get("tacc0"), o.get("tacc1")
    tp0, tp1 = o.get("tpos0"), o.get("tpos1")
    da, dta, dtp = pct_change(a0, a1), pct_change(ta0, ta1), pct_change(tp0, tp1)
    rtxt = (
        f"全市场账户多空比 {fmt_ratio(a0)}→{fmt_ratio(a1)}，"
        f"大户账户多空比 {fmt_ratio(ta0)}→{fmt_ratio(ta1)}，"
        f"大户持仓多空比 {fmt_ratio(tp0)}→{fmt_ratio(tp1)}"
    )
    if oi_up and da is not None and dta is not None:
        qual = "" if oi_clear_up else "（持仓仅小幅增加）"
        if da >= 3.0 and dta <= -3.0:
            notes.append(
                f"{rtxt}：全市场按户数偏多而大户按户数减多，"
                f"新增多头更偏向非大户账户{qual}"
            )
        elif da <= -3.0 and dta >= 3.0:
            notes.append(f"{rtxt}：大户按户数加多而全市场按户数减多{qual}")
        elif da >= 3.0 and dta >= 3.0:
            notes.append(f"{rtxt}：大户与全市场按户数同步偏多{qual}")
        elif da <= -3.0 and dta <= -3.0:
            notes.append(f"{rtxt}：大户与全市场按户数同步偏空{qual}")
        if dtp is not None and (
            (dtp >= 5.0 and dta <= -3.0) or (dtp <= -5.0 and dta >= 3.0)
        ):
            notes.append("大户内部按持仓量与按户数反向：少数重仓大户与多数大户方向分歧")
    elif oi_clear_dn and any(abs(x) >= 3.0 for x in (da, dta, dtp) if x is not None):
        notes.append(
            f"{rtxt}：持仓下降中比值变化可能只是一侧平得更快，不能判定为新多头进场"
        )
    elif any(abs(x) >= 5.0 for x in (da, dta, dtp) if x is not None):
        notes.append(rtxt)

    # 7) Funding (sign vs direction, interval switch, guarded cap/floor pin)
    ft = describe_funding(
        o,
        cap_pct=cap_pct,
        floor_pct=floor_pct,
        narrow_since=narrow_since,
        wide_cap_pct=wide_cap_pct,
        wide_floor_pct=wide_floor_pct,
        wide_is_fallback=wide_is_fallback,
    )
    if ft:
        notes.append(ft)

    # 8) Average trade size (whole-leg whale/retail + 30-min launch jump >= 2x)
    atsx = o.get("atsx")
    if atsx is not None and (atsx >= 2.0 or atsx <= 0.5):
        role = "大单主导" if atsx >= 2.0 else "碎单增多，参与者变散"
        notes.append(
            f"单笔均额 {fmt_money(o.get('ats'))}，为起涨前 7 天基线的 "
            f"{atsx:.1f} 倍：{role}"
        )
    ats_30m_x = o.get("ats_30m_max_x")
    if (
        (atsx is None or atsx < 2.0)
        and ats_30m_x is not None
        and ats_30m_x >= 2.0
        and o.get("ats_30m_max") is not None
    ):
        t30 = fmt_bj(o.get("ats_30m_max_t"))
        notes.append(
            f"30 分钟窗口单笔均额最高冲至 {fmt_money(o['ats_30m_max'])}"
            f"（{t30} 起，为起涨前 7 天基线的 {ats_30m_x:.1f} 倍）："
            "阶段内出现大单集中进场"
        )

    # 9) Orderbook (0 < ok <= 1; partial coverage labeled with 仅覆盖 HH:MM 起)
    book_ok_frac = float(o.get("book_ok") or 0.0)
    if book_ok_frac > 0.0:
        book_partial = book_ok_frac < 1.0
        book_cov_tag = (
            f"（仅覆盖 {fmt_bj(o.get('book_first_t'))} 起）"
            if book_partial and o.get("book_first_t") is not None
            else ""
        )
        base_ask, base_bid, n_base = book_baseline
        emitted_book = False
        if n_base >= 24:
            if up and base_ask is not None and o.get("ask_med") is not None:
                d_ask = pct_change(base_ask, float(o["ask_med"]))
                if d_ask is not None and d_ask <= -30.0:
                    notes.append(
                        f"上方 10bp 卖盘中位 {fmt_money(o['ask_med'])}"
                        f"（最低 {fmt_money(o.get('ask_min'))}）{book_cov_tag}，"
                        f"比前 6 小时少 {abs(d_ask):.0f}%：卖单撤离使拉升阻力变轻"
                    )
                    emitted_book = True
            if (not up) and base_bid is not None and o.get("bid_med") is not None:
                d_bid = pct_change(base_bid, float(o["bid_med"]))
                if d_bid is not None and d_bid <= -30.0:
                    notes.append(
                        f"下方 10bp 买盘中位 {fmt_money(o['bid_med'])}"
                        f"（最低 {fmt_money(o.get('bid_min'))}）{book_cov_tag}，"
                        f"比前 6 小时少 {abs(d_bid):.0f}%：买盘撤离使砸盘更易击穿"
                    )
                    emitted_book = True
        ex_mins = int(o["ask_ex"] if up else o["bid_ex"])
        if ex_mins >= 3:
            side_ex = "上方卖盘" if up else "下方买盘"
            spd_s = f"{o['spd_max']:.0f}bp" if o.get("spd_max") is not None else "—"
            notes.append(
                f"有 {ex_mins} 分钟{side_ex} 10bp 深度被吃光{book_cov_tag}"
                f"（最大点差 {spd_s}）"
            )
            tags.append("thin_book_spike")
            emitted_book = True
        obi10 = o.get("obi10")
        if obi10 is not None and abs(obi10) >= 0.25:
            t10_b = fmt_money(o.get("bid_t10_med"))
            t10_a = fmt_money(o.get("ask_t10_med"))
            bias = "买盘明显厚于卖盘" if obi10 > 0 else "卖盘明显厚于买盘"
            notes.append(
                f"盘口 10bp 失衡均值 {obi10:+.2f}{book_cov_tag}"
                f"（前 10 档买/卖中位 {t10_b}/{t10_a}）：{bias}"
            )
            emitted_book = True
        if (
            book_partial
            and not emitted_book
            and (o.get("bid_med") is not None or o.get("ask_med") is not None)
        ):
            notes.append(
                f"盘口 10bp 买/卖中位 {fmt_money(o.get('bid_med'))}/"
                f"{fmt_money(o.get('ask_med'))}{book_cov_tag}"
            )

    # 10) Standout volume callout only (avoid 14x boilerplate; table has exact vx)
    vx = o.get("vx")
    if emit_volume_callout and vx is not None and (vx >= 10.0 or vx <= 0.5):
        v_tag = "显著放量" if vx >= 10.0 else "明显缩量"
        notes.append(f"每 5 分钟成交为起涨前 7 天中位的 {vx:.1f} 倍（{v_tag}）")

    # Flat fallback ONLY when neither OI nor delta nor any directional rule fired;
    # absorption wording ONLY when |pct| < 5% or leg is 横盘/宽幅震荡
    leg_name = str(o.get("name") or "")
    is_small_move = (
        (pct is not None and abs(float(pct)) < 5.0)
        or "横盘" in leg_name
        or "宽幅震荡" in leg_name
    )
    if (
        perp_ok > 0.0
        and not buyers
        and not sellers
        and not tags
        and (doi is None or abs(doi) < OI_BORDERLINE_PCT)
        and (dr is None or abs(dr) < 1.0)
    ):
        if (
            is_small_move
            and vx is not None
            and vx >= 20.0
            and dr is not None
            and abs(dr) >= 0.5
        ):
            if dr > 0:
                if book_ok_frac > 0.0:
                    notes.insert(0, "放量但价格未突破：买盘被挂单吸收")
                else:
                    notes.insert(
                        0,
                        "放量但价格未突破：主动买盘未能推高价格"
                        "（无盘口数据，无法确认挂单吸收）",
                    )
            else:
                if book_ok_frac > 0.0:
                    notes.insert(0, "放量但价格未跌破：卖盘被挂单吸收")
                else:
                    notes.insert(
                        0,
                        "放量但价格未跌破：主动卖盘未能压低价格"
                        "（无盘口数据，无法确认挂单吸收）",
                    )
        else:
            notes.insert(0, "主动买卖与持仓均无明显变化，本段以价格波动为主")

    return buyers, sellers, notes, tags, questions


def _name_leg(
    o: Mapping[str, Any],
    b_idx: int,
    *,
    peak_idx: int,
    th_rise: float,
    th_fall: float,
) -> str:
    pct = float(o.get("pct") or 0.0)
    in_rise = b_idx <= peak_idx
    phase_th = th_rise if in_rise else th_fall
    phase_th_pct = phase_th * 100.0
    hi = _finite_pos(o.get("hi"))
    lo = _finite_pos(o.get("lo"))
    intra_range = (hi / lo - 1.0) if (hi is not None and lo is not None) else 0.0
    wide_intra = intra_range > 0.15 or intra_range > 2.0 * phase_th
    if abs(pct) < 0.5 * phase_th_pct:
        if wide_intra:
            return "涨段宽幅震荡" if in_rise else "跌段宽幅震荡"
        return "涨段横盘" if in_rise else "跌段横盘"
    up = pct > 0.0
    if b_idx == peak_idx:
        return "冲顶" if up else "顶前回落"
    if b_idx < peak_idx:
        if up:
            return "主升" if pct >= 2.0 * phase_th_pct else "上涨"
        return "回调"
    if up:
        return "反弹"
    return "主跌" if pct <= -2.0 * phase_th_pct else "下跌"


# ---------------- Key 5m bars, Top check, Library rank ----------------


def select_key_5m_bars(
    cy_rows: Sequence[Mapping[str, Any]],
    *,
    base_vol_5m: float | None,
    base_ats: float | None = None,
    limit: int = 8,
) -> list[dict[str, Any]]:
    """Select top-N 5m bars by |close/open - 1| with book-safe one-line labels."""
    enriched: list[dict[str, Any]] = []
    prev_oi: float | None = None
    for idx, r in enumerate(cy_rows):
        o_px = float(r["open"])
        c_px = float(r["close"])
        ret = (c_px / o_px - 1.0) * 100.0 if o_px > 0 else 0.0
        cur_oi = r["oi"]
        doi5 = pct_change(prev_oi, cur_oi)
        if cur_oi is not None:
            prev_oi = float(cur_oi)
        perp_ok = bool(r.get("perp_ok", r.get("volume_usd") is not None))
        vol = (
            float(r["volume_usd"])
            if (perp_ok and r["volume_usd"] is not None)
            else None
        )
        vx = (
            (vol / base_vol_5m)
            if (vol is not None and base_vol_5m and base_vol_5m > 0)
            else None
        )
        d = r["delta_usd"] if perp_ok else None
        up = ret >= 0.0
        thin_book = False
        dep_min: float | None = None
        if r["book_ok"]:
            dep_min = (
                r["ask_depth_10bps_usd_min"] if up else r["bid_depth_10bps_usd_min"]
            )
            ex = (
                int(r["ask_exhausted_minutes"] or 0)
                if up
                else int(r["bid_exhausted_minutes"] or 0)
            )
            thin_book = ex >= 1 or (
                vx is not None and vx < 2.0 and dep_min is not None and dep_min < 5_000
            )

        if not perp_ok:
            label = "合约成交未采集"
        elif up:
            if doi5 is not None and doi5 > 0.5 and d is not None and d > 0:
                label = "追买开多"
            elif doi5 is not None and doi5 < -0.5 and d is not None and d > 0:
                label = "空头回补"
            elif doi5 is not None and doi5 < -0.5:
                label = "仓降无主动买：被动推高"
            elif d is not None and d > 0:
                label = "主动买入"
            elif thin_book:
                label = "上方薄盘口推升"
            else:
                label = "被动/外部推升"
        else:
            if doi5 is not None and doi5 > 0.5 and d is not None and d < 0:
                label = "主动开空砸盘"
            elif doi5 is not None and doi5 < -0.5 and d is not None and d < 0:
                label = "多头离场"
            elif doi5 is not None and doi5 < -0.5:
                label = "仓降无主动卖：被动下跌"
            elif d is not None and d < 0:
                label = "主动卖出"
            elif thin_book:
                label = "下方薄盘口砸穿"
            else:
                label = "被动/外部砸盘"

        if r["book_ok"] and vx is not None and vx < 2.0 and dep_min is not None:
            label += f"；盘口薄（10bp 最低 {fmt_money(dep_min)}）"
        bar_ats = r.get("avg_trade_size_usd") if perp_ok else None
        if perp_ok and bar_ats is None and r.get("trade_count") and vol and vol > 0:
            bar_ats = vol / float(r["trade_count"])
        if (
            perp_ok
            and base_ats
            and base_ats > 0
            and bar_ats is not None
            and float(bar_ats) >= 2.0 * base_ats
        ):
            label += (
                f"；大单（均额 {fmt_money(float(bar_ats))}，"
                f"{float(bar_ats) / base_ats:.1f}x）"
            )

        enriched.append(
            {
                "idx": idx,
                "time": r["time"],
                "time_bj": fmt_bj(r["time"]),
                "ret_pct": round(ret, 1),
                "perp_ok": perp_ok,
                "vol": vol,
                "vx": _round_opt(vx, 1),
                "delta": d,
                "doi5_pct": _round_opt(doi5, 1),
                "spot_ok": r["spot_ok"],
                "spot_delta": r["spot_delta_usd"] if r["spot_ok"] else None,
                "liq_ok": r["liq_ok"],
                "lliq": r["long_liq_usd"] if r["liq_ok"] else None,
                "sliq": r["short_liq_usd"] if r["liq_ok"] else None,
                "label": label,
            }
        )

    top_bars = sorted(enriched, key=lambda x: abs(x["ret_pct"]), reverse=True)[:limit]
    # Ensure the cycle's highest-volume perp 5m bar is surfaced even if |ret| is mild
    vol_cands = [b for b in enriched if b["perp_ok"] and (b["vol"] or 0.0) > 0]
    if vol_cands and limit > 0:
        max_vol_bar = max(vol_cands, key=lambda x: float(x["vol"] or 0.0))
        if all(b["idx"] != max_vol_bar["idx"] for b in top_bars):
            max_vol_copy = dict(max_vol_bar)
            max_vol_copy["label"] = f"{max_vol_copy['label']}；周期最大 5m 成交"
            if len(top_bars) >= limit:
                top_bars[-1] = max_vol_copy
            else:
                top_bars.append(max_vol_copy)
    top_bars.sort(key=lambda x: x["time"])
    return top_bars


def compute_top_check(
    cy_rows: Sequence[Mapping[str, Any]],
    pre7_rows: Sequence[Mapping[str, Any]],
    all_rows: Sequence[Mapping[str, Any]],
    *,
    peak_idx: int,
    total_cycle_vol: float,
    base_vol_5m: float | None,
    base_ats: float | None,
    has_spot_pair: bool,
    cap_pct: float | None,
    floor_pct: float | None,
    narrow_since: datetime | None = None,
    wide_cap_pct: float | None = None,
    wide_floor_pct: float | None = None,
    wide_is_fallback: bool | None = None,
) -> dict[str, Any]:
    """Compute exact peak-anchored 2h volume ratio & separate ±3h evaluations."""
    peak_row = cy_rows[peak_idx]
    peak_t = peak_row["time"]
    peak_hi = float(peak_row["high"])

    # Exact 2h rolling perp volume strictly up to peak_bar.time (<= peak_t)
    up_rows = cy_rows[: peak_idx + 1]
    win_2h: list[tuple[datetime, float, int]] = []
    left = 0
    running_vol = 0.0
    running_cnt = 0
    two_hours = timedelta(hours=2)
    for r in up_rows:
        r_ok = bool(r.get("perp_ok", r.get("volume_usd") is not None))
        if r_ok and r["volume_usd"] is not None:
            running_vol += float(r["volume_usd"])
            running_cnt += 1
        while up_rows[left]["time"] <= r["time"] - two_hours:
            l_row = up_rows[left]
            l_ok = bool(l_row.get("perp_ok", l_row.get("volume_usd") is not None))
            if l_ok and l_row["volume_usd"] is not None:
                running_vol -= float(l_row["volume_usd"])
                running_cnt -= 1
            left += 1
        win_2h.append((r["time"], running_vol, running_cnt))

    valid_win_2h = [w for w in win_2h if w[2] > 0 and w[1] > 0]
    if valid_win_2h:
        peak2h_t, peak2h_vol_v, _ = max(valid_win_2h, key=lambda x: x[1])
        peak2h_vol: float | None = peak2h_vol_v
        last_vol, last_cnt = win_2h[-1][1], win_2h[-1][2]
        if last_cnt > 0:
            top2h_vol: float | None = last_vol
            raw_ratio: float | None = last_vol / peak2h_vol_v
        else:
            top2h_vol = None
            raw_ratio = None
    else:
        peak2h_t = peak_t
        peak2h_vol = None
        top2h_vol = None
        raw_ratio = None

    ratio_r = _round_opt(raw_ratio, 2)
    is_low_vol_high: bool | None = (ratio_r < 0.50) if ratio_r is not None else None

    # Separate before-3h and after-3h slices (never straddle peak directionally)
    pre3_rows = [
        r for r in cy_rows if (peak_t - timedelta(hours=3)) < r["time"] <= peak_t
    ]
    post3_rows = [
        r for r in cy_rows if peak_t < r["time"] <= (peak_t + timedelta(hours=3))
    ]

    def _eval_side(
        side_rows: Sequence[Mapping[str, Any]],
        *,
        is_before: bool,
    ) -> dict[str, Any] | None:
        if len(side_rows) < 2:
            return None
        first_t = side_rows[0]["time"]
        prior = [r for r in all_rows if r["time"] < first_t]
        s0 = prior[-1] if prior else side_rows[0]
        p0 = float(s0["close"]) if is_before else peak_hi
        p1 = peak_hi if is_before else float(side_rows[-1]["close"])
        st = compute_leg_stats(
            side_rows,
            s0,
            p0,
            p1,
            total_cycle_vol=total_cycle_vol,
            base_vol_5m=base_vol_5m,
            base_ats=base_ats,
        )
        bb = _book_baseline_6h(all_rows, st["t0"])
        b, s, n_lines, tgs, qs = judge_leg(
            st,
            has_spot_pair=has_spot_pair,
            cap_pct=cap_pct,
            floor_pct=floor_pct,
            narrow_since=narrow_since,
            wide_cap_pct=wide_cap_pct,
            wide_floor_pct=wide_floor_pct,
            wide_is_fallback=wide_is_fallback,
            book_baseline=bb,
            emit_volume_callout=False,
        )
        return {**st, "B": b, "S": s, "N": n_lines, "tags": tgs, "Q": qs}

    pre3 = _eval_side(pre3_rows, is_before=True)
    post3 = _eval_side(post3_rows, is_before=False)

    # Long crowding exhaustion (top funding > 0.02% + elevated acc_ls + ratio < 0.5)
    top_1h = cy_rows[max(0, peak_idx - 12) : peak_idx + 1]
    fr_top_vals = [
        float(r["funding_pct"]) for r in top_1h if r["funding_pct"] is not None
    ]
    fr_top_max = max(fr_top_vals) if fr_top_vals else None
    pre7_acc = [
        float(r["account_ls_ratio"])
        for r in pre7_rows
        if r["account_ls_ratio"] is not None
    ]
    acc_pre_med = _median_opt(pre7_acc)
    acc_top = peak_row.get("account_ls_ratio")
    crowding_exhaustion = bool(
        fr_top_max is not None
        and fr_top_max > 0.02
        and acc_pre_med is not None
        and acc_top is not None
        and float(acc_top) >= 1.1 * acc_pre_med
        and is_low_vol_high is True
    )

    return {
        "peak_time": peak_t,
        "peak_time_bj": fmt_bj(peak_t),
        "peak_price": peak_hi,
        "peak_2h_vol": peak2h_vol,
        "peak_2h_end_bj": (
            fmt_bj(peak2h_t + FIVE_MINUTES) if peak2h_vol is not None else None
        ),
        "top_2h_vol": top2h_vol,
        "ratio": ratio_r,
        "is_low_vol_high": is_low_vol_high,
        "pre_3h": pre3,
        "post_3h": post3,
        "long_crowding_exhaustion": crowding_exhaustion,
        "fr_top_max": _round_opt(fr_top_max, 4),
        "acc_pre7_med": _round_opt(acc_pre_med, 2),
        "acc_top": _round_opt(float(acc_top) if acc_top is not None else None, 2),
    }


def _midpoint_percentile(
    value: float | None,
    cohort_vals: Sequence[float],
    *,
    higher_is_more_extreme: bool = True,
) -> float | None:
    if value is None or not math.isfinite(value) or not cohort_vals:
        return None
    val_r = round(float(value), 4)
    vals = [round(float(v), 4) for v in cohort_vals if math.isfinite(float(v))]
    if not vals:
        return None
    if higher_is_more_extreme:
        less_extreme = sum(1 for v in vals if v < val_r)
    else:
        less_extreme = sum(1 for v in vals if v > val_r)
    eq = sum(1 for v in vals if v == val_r)
    return round((less_extreme + 0.5 * eq) / len(vals) * 100.0, 1)


def _compute_cycle_micro_metrics(
    pre7_rows: Sequence[Mapping[str, Any]],
    cy_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compute the 5 microstructure metrics (plus min ratio timestamps) from 5m rows."""
    oi_pre = _last_valid(pre7_rows, "oi") or _first_valid(cy_rows, "oi")
    cy_ois = [float(r["oi"]) for r in cy_rows if r["oi"] is not None]
    peak_oi_ratio = (max(cy_ois) / oi_pre) if oi_pre and cy_ois else None

    acc_start = _last_valid(pre7_rows, "account_ls_ratio") or _first_valid(
        cy_rows, "account_ls_ratio"
    )
    cy_acc_pairs = [
        (r["time"], float(r["account_ls_ratio"]))
        for r in cy_rows
        if r["account_ls_ratio"] is not None
    ]
    min_acc_pair = min(cy_acc_pairs, key=lambda x: x[1]) if cy_acc_pairs else None
    min_acc_val = min_acc_pair[1] if min_acc_pair else None
    min_acc_t = min_acc_pair[0] if min_acc_pair else None
    min_acc_ratio = (
        (min_acc_val / acc_start) if acc_start and min_acc_val is not None else None
    )

    cy_tpos_pairs = [
        (r["time"], float(r["top_position_ls_ratio"]))
        for r in cy_rows
        if r["top_position_ls_ratio"] is not None
    ]
    min_tpos_pair = min(cy_tpos_pairs, key=lambda x: x[1]) if cy_tpos_pairs else None
    min_tpos = min_tpos_pair[1] if min_tpos_pair else None
    min_tpos_t = min_tpos_pair[0] if min_tpos_pair else None

    # Hourly peak volume vs prior 7d hourly mean (apples-to-apples with feature_hourly)
    def _hourly_vols(rows_in: Sequence[Mapping[str, Any]]) -> list[float]:
        by_h: dict[datetime, float] = {}
        for r in rows_in:
            if r["volume_usd"] is None:
                continue
            hk = r["time"].replace(minute=0, second=0, microsecond=0)
            by_h[hk] = by_h.get(hk, 0.0) + float(r["volume_usd"])
        return list(by_h.values())

    pre_h_vols = _hourly_vols(pre7_rows)
    cy_h_vols = _hourly_vols(cy_rows)
    pre_h_mean = _mean_opt(pre_h_vols)
    peak_vol_ratio = (
        (max(cy_h_vols) / pre_h_mean)
        if cy_h_vols and pre_h_mean and pre_h_mean > 0
        else None
    )

    cy_frs = [float(r["funding_pct"]) for r in cy_rows if r["funding_pct"] is not None]
    max_fr_pct = max(cy_frs) if cy_frs else None

    return {
        "peak_oi_coin_vs_pre_start": peak_oi_ratio,
        "min_account_ls_vs_start": min_acc_ratio,
        "min_account_ls_value": min_acc_val,
        "min_account_ls_t": min_acc_t,
        "min_top_position_ls": min_tpos,
        "min_top_position_ls_t": min_tpos_t,
        "peak_volume_vs_prior_7d_mean": peak_vol_ratio,
        "max_funding_pct": max_fr_pct,
    }


def _format_lib_metric_text(key: str, entry: Mapping[str, Any]) -> str | None:
    val = entry.get("value")
    pct = entry.get("percentile")
    if val is None or pct is None:
        return None
    if key == "rise_pct":
        return f"涨幅 {val:.1f}%（高于 {pct:.0f}% 周期）"
    if key == "fall_pct":
        return f"跌幅 {val:.1f}%（高于 {pct:.0f}% 周期）"
    if key == "hours_up":
        return f"上涨用时 {val:.1f}h（高于 {pct:.0f}% 周期）"
    if key == "hours_down":
        return f"下跌用时 {val:.1f}h（高于 {pct:.0f}% 周期）"
    if key == "peak_oi_coin_vs_pre_start":
        return f"峰值持仓(币)倍数 {val:.2f}x（高于 {pct:.0f}% 周期）"
    if key == "min_account_ls_vs_start":
        raw_v = entry.get("raw_value")
        t_bj = entry.get("time_bj")
        if raw_v is not None and t_bj:
            return (
                f"最低账户多空比 {raw_v:.3f}"
                f"（{t_bj}，为起点 {val * 100.0:.0f}%，低于 {pct:.0f}% 周期）"
            )
        return f"最低账户多空比为起点 {val * 100.0:.0f}%（低于 {pct:.0f}% 周期）"
    if key == "min_top_position_ls":
        t_bj = entry.get("time_bj")
        if t_bj:
            return f"最低大户持仓比 {val:.3f}（{t_bj}，低于 {pct:.0f}% 周期）"
        return f"最低大户持仓比 {val:.3f}（低于 {pct:.0f}% 周期）"
    if key == "peak_volume_vs_prior_7d_mean":
        return f"峰值小时成交 {val:.1f}x 前 7 日均值（高于 {pct:.0f}% 周期）"
    if key == "max_funding_pct":
        return f"最高资金费率 {val:.4f}%（高于 {pct:.0f}% 周期）"
    return None


def compute_library_percentiles(
    cycle: Mapping[str, Any],
    library_rows: Sequence[Mapping[str, Any]],
    *,
    cycle_micro: Mapping[str, float | None] | None = None,
) -> dict[str, Any]:
    """Compute tie-safe midpoint percentiles vs reviewed library cycles (9 metrics)."""
    metrics: dict[str, Any] = {}
    for key, label in (
        ("rise_pct", "涨幅"),
        ("fall_pct", "跌幅"),
        ("hours_up", "上涨用时"),
        ("hours_down", "下跌用时"),
    ):
        cohort = [
            float(r[key]) for r in library_rows if _finite(r.get(key)) is not None
        ]
        val = _finite(cycle.get(key))
        pct = _midpoint_percentile(val, cohort, higher_is_more_extreme=True)
        entry: dict[str, Any] = {
            "label": label,
            "value": _round_opt(val, 2),
            "cohort_n": len(cohort),
            "percentile": pct,
        }
        entry["text"] = _format_lib_metric_text(key, entry)
        metrics[key] = entry

    # Extract 5 microstructure cohort vectors (support precomputed or raw columns)
    oi_ratios: list[float] = []
    acc_ratios: list[float] = []
    min_tpos_vals: list[float] = []
    vol_ratios: list[float] = []
    max_fr_vals: list[float] = []
    for row in library_rows:
        oi_r = _finite_pos(row.get("peak_oi_coin_vs_pre_start"))
        if oi_r is None:
            oi_pre = _finite_pos(row.get("oi_coin_pre"))
            oi_pk = _finite_pos(row.get("peak_oi_coin"))
            if oi_pre and oi_pk:
                oi_r = oi_pk / oi_pre
        if oi_r is not None:
            oi_ratios.append(oi_r)

        acc_r = _finite_pos(row.get("min_account_ls_vs_start"))
        if acc_r is None:
            acc_s = _finite_pos(row.get("acc_start"))
            acc_m = _finite_pos(row.get("min_acc"))
            if acc_s and acc_m:
                acc_r = acc_m / acc_s
        if acc_r is not None:
            acc_ratios.append(acc_r)

        tpos_m = _finite_pos(row.get("min_top_position_ls")) or _finite_pos(
            row.get("min_tpos")
        )
        if tpos_m is not None:
            min_tpos_vals.append(tpos_m)

        vol_r = _finite_pos(row.get("peak_volume_vs_prior_7d_mean"))
        if vol_r is None:
            v_base = _finite_pos(row.get("vol_7d_mean"))
            v_pk = _finite_pos(row.get("peak_vol"))
            if v_base and v_pk:
                vol_r = v_pk / v_base
        if vol_r is not None:
            vol_ratios.append(vol_r)

        fr_m = _finite(row.get("max_funding_pct"))
        if fr_m is None:
            fr_m = _finite(row.get("max_fr_pct"))
        if fr_m is not None:
            max_fr_vals.append(fr_m)

    micro = cycle_micro or {}
    micro_specs = (
        ("peak_oi_coin_vs_pre_start", "峰值持仓(币)倍数", oi_ratios, True, 2),
        ("min_account_ls_vs_start", "最低账户多空比相对起点", acc_ratios, False, 4),
        ("min_top_position_ls", "最低大户持仓比", min_tpos_vals, False, 3),
        ("peak_volume_vs_prior_7d_mean", "峰值小时成交倍数", vol_ratios, True, 1),
        ("max_funding_pct", "最高资金费率", max_fr_vals, True, 4),
    )
    for key, label, cohort, higher, digits in micro_specs:
        val = _finite(micro.get(key))
        pct = _midpoint_percentile(val, cohort, higher_is_more_extreme=higher)
        entry = {
            "label": label,
            "value": _round_opt(val, digits),
            "cohort_n": len(cohort),
            "percentile": pct,
        }
        if key == "min_account_ls_vs_start":
            raw_acc = _finite(micro.get("min_account_ls_value"))
            acc_t = micro.get("min_account_ls_t")
            if raw_acc is not None:
                entry["raw_value"] = round(raw_acc, 3)
            if acc_t is not None:
                entry["time_bj"] = fmt_bj(acc_t)
        elif key == "min_top_position_ls":
            tpos_t = micro.get("min_top_position_ls_t")
            if tpos_t is not None:
                entry["time_bj"] = fmt_bj(tpos_t)
        entry["text"] = _format_lib_metric_text(key, entry)
        metrics[key] = entry

    return {"reviewed_count": len(library_rows), "metrics": metrics}


# ---------------- Compact AI input builder (advisor §4) ----------------


def _should_show_acc_extremes(o: Mapping[str, Any]) -> bool:
    """True when leg >= 12h or account_ls moves >= 15% beyond leg endpoints."""
    acc_min = o.get("acc_min")
    acc_max = o.get("acc_max")
    if acc_min is None or acc_max is None:
        return False
    if float(o.get("hours") or 0.0) >= LONG_LEG_DETAIL_HOURS:
        return True
    eps = [v for v in (o.get("acc0"), o.get("acc1")) if v is not None and v > 0]
    if not eps:
        return False
    ep_lo, ep_hi = min(eps), max(eps)
    return float(acc_min) <= ep_lo * 0.85 or float(acc_max) >= ep_hi * 1.15


def _compact_leg_for_ai(leg_id: str, o: Mapping[str, Any]) -> dict[str, Any]:
    """Build compact per-leg JSON (<= 12 KB cycle target; no duplicated prose)."""
    liq_has = float(o.get("liq_ok") or 0.0) > 0.0
    liq_partial = 0.0 < float(o.get("liq_ok") or 0.0) < 1.0
    book_has = float(o.get("book_ok") or 0.0) > 0.0
    book_partial = 0.0 < float(o.get("book_ok") or 0.0) < 1.0
    spot_ok = float(o.get("spot_ok") or 0.0) > 0.8

    perp_has = float(o.get("perp_ok", 1.0 if o.get("vol") is not None else 0.0)) > 0.0
    show_acc_ext = _should_show_acc_extremes(o)
    show_vol_1h = (
        float(o.get("hours") or 0.0) >= LONG_LEG_DETAIL_HOURS
        and o.get("vol_peak_1h") is not None
    )

    raw: dict[str, Any] = {
        "id": leg_id,
        "name": o["name"],
        "t": f"{fmt_bj(o['t0'])}–{fmt_bj(o['t1'])}",
        "h": _round_opt(o["hours"], 1),
        "p": [fmt_price(o["p0"]), fmt_price(o["p1"])],
        "pct": _round_opt(o["pct"], 1),
        "hi": [fmt_price(o["hi"]), fmt_bj(o["hi_t"])],
        "lo": [fmt_price(o["lo"]), fmt_bj(o["lo_t"])],
        "vol_m": _scale_opt(o["vol"], 1e6, 2) if perp_has else None,
        "vol_1h_m": _scale_opt(o.get("vol_peak_1h"), 1e6, 2) if show_vol_1h else None,
        "vol_1h_t": fmt_bj(o.get("vol_peak_1h_t")) if show_vol_1h else None,
        "d_m": _scale_opt(o["delta"], 1e6, 2) if perp_has else None,
        "dr": _round_opt(o["dr"], 1) if perp_has else None,
        "vx": _round_opt(o["vx"], 1) if perp_has else None,
        "doi": _round_opt(o["doi"], 1),
        "oi_min_m": (
            _round_opt(o["oi_min"] / 1e6, 2) if o["oi_min"] is not None else None
        ),
        "oi_min_t": fmt_bj(o["oi_min_t"]) if o["oi_min_t"] is not None else None,
        "oi_max_m": (
            _round_opt(o["oi_max"] / 1e6, 2) if o["oi_max"] is not None else None
        ),
        "oi_max_t": fmt_bj(o["oi_max_t"]) if o["oi_max_t"] is not None else None,
        "fr": [_round_opt(o["fr0"], 4), _round_opt(o["fr1"], 4)]
        if o["fr1"] is not None
        else None,
        "fr_min": _round_opt(o["fr_min"], 4),
        "fr_max": _round_opt(o["fr_max"], 4),
        "bavg": _round_opt(o["bavg"], 0),
        "bmin": _round_opt(o["bmin"], 0),
        "bmax": _round_opt(o["bmax"], 0),
        "acc": [fmt_ratio(o["acc0"]), fmt_ratio(o["acc1"])]
        if o["acc1"] is not None
        else None,
        "acc_min": fmt_ratio(o.get("acc_min")) if show_acc_ext else None,
        "acc_min_t": fmt_bj(o.get("acc_min_t")) if show_acc_ext else None,
        "acc_max": fmt_ratio(o.get("acc_max")) if show_acc_ext else None,
        "acc_max_t": fmt_bj(o.get("acc_max_t")) if show_acc_ext else None,
        "tacc": [fmt_ratio(o["tacc0"]), fmt_ratio(o["tacc1"])]
        if o["tacc1"] is not None
        else None,
        "tpos": [fmt_ratio(o["tpos0"]), fmt_ratio(o["tpos1"])]
        if o["tpos1"] is not None
        else None,
        "ats": _round_opt(o["ats"], 0),
        "ats_30m_max": (
            _round_opt(o["ats_30m_max"], 0)
            if o.get("ats_30m_max_x") is not None and o["ats_30m_max_x"] >= 2.0
            else None
        ),
        "lliq_k": _round_opt(o["lliq"] / 1e3, 1) if liq_has else None,
        "sliq_k": _round_opt(o["sliq"] / 1e3, 1) if liq_has else None,
        "liq_max_k": (
            _round_opt(o["liq_max_single"] / 1e3, 1)
            if liq_has and o["liq_max_single"] is not None
            else None
        ),
        "liq_peak_t": (
            fmt_bj(o["liq_peak_t"]) if liq_has and o["liq_peak_t"] is not None else None
        ),
        "liq_from": (
            fmt_bj(o["liq_first_t"])
            if liq_partial and o.get("liq_first_t") is not None
            else None
        ),
        "svol_m": _round_opt(o["svol"] / 1e6, 2) if spot_ok else None,
        "sd_m": _round_opt(o["sdelta"] / 1e6, 2) if spot_ok else None,
        "sp_sh": _round_opt(o["share"], 1) if spot_ok else None,
        "prem_min": _round_opt(o["prem_min"], 1) if spot_ok else None,
        "prem_max": _round_opt(o["prem_max"], 1) if spot_ok else None,
        "ask10_k": (
            _round_opt(o["ask_med"] / 1e3, 1)
            if book_has and o["ask_med"] is not None
            else None
        ),
        "bid10_k": (
            _round_opt(o["bid_med"] / 1e3, 1)
            if book_has and o["bid_med"] is not None
            else None
        ),
        "spd_max": _round_opt(o["spd_max"], 0) if book_has else None,
        "book_from": (
            fmt_bj(o["book_first_t"])
            if book_partial and o.get("book_first_t") is not None
            else None
        ),
        "tags": list(o["tags"]),
    }
    return {k: v for k, v in raw.items() if v is not None and v != []}


def _group_leg_questions(legs: Sequence[Mapping[str, Any]]) -> list[str]:
    """Group identical consecutive per-leg AI questions into range lines."""
    per_q: dict[str, list[int]] = {}
    first_order: dict[str, int] = {}
    seq = 0

    for idx, leg in enumerate(legs):
        seen_in_leg: set[str] = set()
        leg_qs = list(leg.get("Q") or ())
        if float(leg.get("hours") or 0.0) > 24.0:
            oi_hi_bj = fmt_bj(leg.get("oi_max_t"))
            oi_lo_bj = fmt_bj(leg.get("oi_min_t"))
            leg_qs.append(
                f"长段 {float(leg['hours']):.1f} 小时，段内是否藏着转折？"
                f"（持仓最高 {oi_hi_bj}、最低 {oi_lo_bj}，"
                f"资金费 {fmt_fr(leg.get('fr_min'))}~{fmt_fr(leg.get('fr_max'))}）"
            )
        for q in leg_qs:
            if q in seen_in_leg:
                continue
            seen_in_leg.add(q)
            if q not in per_q:
                per_q[q] = []
                first_order[q] = seq
                seq += 1
            per_q[q].append(idx)

    runs: list[tuple[int, int, int, str]] = []
    for q, indices in per_q.items():
        run_start = indices[0]
        run_prev = indices[0]
        for idx in indices[1:]:
            if idx == run_prev + 1:
                run_prev = idx
            else:
                runs.append((run_start, first_order[q], run_prev, q))
                run_start = idx
                run_prev = idx
        runs.append((run_start, first_order[q], run_prev, q))

    runs.sort(key=lambda item: (item[0], item[1]))
    out: list[str] = []
    for start_i, _, end_i, q in runs:
        if start_i == end_i:
            out.append(f"{legs[start_i]['id']}：{q}")
        else:
            cnt = end_i - start_i + 1
            out.append(f"{legs[start_i]['id']}–{legs[end_i]['id']}（共 {cnt} 段）：{q}")
    return out


# ---------------- Main pure report generator ----------------


def generate_program_report(
    cycle: Mapping[str, Any],
    raw_5m_rows: Sequence[Mapping[str, Any]],
    *,
    symbol_meta: Mapping[str, Any] | None = None,
    library_rows: Sequence[Mapping[str, Any]] = (),
    funding_settlements: Sequence[Mapping[str, Any]] = (),
    now: datetime | None = None,
) -> dict[str, Any]:
    """Generate full Chinese 5m markdown report and compact AI input JSON.

    Pure function (no DB or AI calls). Returns a dict with keys:
    ``cycle_id``, ``symbol``, ``coin``, ``report_md``, ``ai_input``,
    ``legs``, ``overview``, ``top_check``, ``data_gaps``, ``structural_events``,
    ``library_comparison``, ``key_bars``, ``questions``.
    """
    rows = normalize_5m_rows(raw_5m_rows)
    if not rows:
        raise ValueError(f"No 5m rows available for cycle {cycle.get('id')}")

    cid = int(cycle["id"])
    symbol = str(cycle["symbol"])
    coin = symbol.removesuffix("-USDT-SWAP")
    start = _as_utc(cycle["start_at"])
    end = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None
    meta = symbol_meta or {}

    pre7 = [r for r in rows if (start - timedelta(days=7)) <= r["time"] < start]
    pre24 = [r for r in rows if (start - timedelta(hours=24)) <= r["time"] < start]
    if end is not None:
        cy_end_bound = end + timedelta(hours=1)
        cy_rows = [r for r in rows if start <= r["time"] < cy_end_bound]
        post_rows = [r for r in rows if r["time"] >= cy_end_bound]
    else:
        cy_rows = [r for r in rows if r["time"] >= start]
        post_rows = []
    if not cy_rows:
        raise ValueError(f"No 5m rows inside cycle window for cycle {cid}")

    has_spot_pair = any(r["spot_status"] in SPOT_PAIR_STATUSES for r in cy_rows)

    pre7_vols = [
        float(r["volume_usd"])
        for r in pre7
        if r["perp_ok"] and r["volume_usd"] is not None
    ]
    base_vol_5m = _median_opt(pre7_vols)
    pre7_trades = sum(int(r["trade_count"] or 0) for r in pre7 if r["perp_ok"])
    base_ats = (sum(pre7_vols) / pre7_trades) if pre7_trades > 0 and pre7_vols else None

    cap_raw = _finite(meta.get("funding_cap"))
    floor_raw = _finite(meta.get("funding_floor"))
    cap_pct = cap_raw * 100.0 if cap_raw is not None else 2.0
    floor_pct = floor_raw * 100.0 if floor_raw is not None else -cap_pct
    eff_cap, eff_flr, narrow_cap_clamp, wide_is_fallback = resolve_wide_cap_floor(
        cap_pct=cap_pct,
        floor_pct=floor_pct,
        funding_settlements=funding_settlements,
        rows_5m=rows,
    )
    narrow_since, narrow_transition_observed = resolve_narrow_cap_since(
        funding_settlements, cap_pct=cap_pct, floor_pct=floor_pct, rows_5m=rows
    )

    rise_raw = _finite(cycle.get("rise_pct")) or 0.0
    rise_frac = rise_raw / 100.0 if rise_raw > 3.0 else rise_raw
    fall_raw = _finite(cycle.get("fall_pct")) or 0.0
    fall_frac = fall_raw / 100.0 if fall_raw > 3.0 else fall_raw

    # 1) Segmentation
    seg_info = segment_cycle_5m(cy_rows, rise_frac=rise_frac, fall_frac=fall_frac)
    piv = seg_info["pivots"]
    peak_idx = seg_info["peak_idx"]
    th_r = seg_info["th_rise"]
    th_f = seg_info["th_fall"]
    mega_cuts = seg_info["mega_cuts"]
    total_vol = sum(float(r["volume_usd"] or 0.0) for r in cy_rows if r["perp_ok"])

    def _state_at(idx: int) -> Mapping[str, Any]:
        if idx >= 0:
            return cy_rows[idx]
        if pre24:
            return pre24[-1]
        if pre7:
            return pre7[-1]
        return cy_rows[0]

    legs: list[dict[str, Any]] = []
    for k in range(len(piv) - 1):
        a, b = piv[k], piv[k + 1]
        leg_bars = cy_rows[(0 if k == 0 else a + 1) : b + 1]
        if not leg_bars:
            continue
        s0 = _state_at(a if k > 0 else -1)
        p0 = _pivot_price(cy_rows, a, peak_idx=peak_idx, mega_cuts=mega_cuts)
        p1 = _pivot_price(cy_rows, b, peak_idx=peak_idx, mega_cuts=mega_cuts)
        st = compute_leg_stats(
            leg_bars,
            s0,
            p0,
            p1,
            total_cycle_vol=total_vol,
            base_vol_5m=base_vol_5m,
            base_ats=base_ats,
        )
        st["id"] = f"L{len(legs) + 1}"
        st["name"] = _name_leg(st, b, peak_idx=peak_idx, th_rise=th_r, th_fall=th_f)
        st["phase_th"] = th_r if b <= peak_idx else th_f
        bb = _book_baseline_6h(rows, st["t0"])
        b_list, s_list, n_list, tgs, qs = judge_leg(
            st,
            has_spot_pair=has_spot_pair,
            cap_pct=cap_pct,
            floor_pct=floor_pct,
            narrow_since=narrow_since,
            wide_cap_pct=eff_cap,
            wide_floor_pct=eff_flr,
            wide_is_fallback=wide_is_fallback,
            book_baseline=bb,
            emit_volume_callout=True,
        )
        st["B"] = b_list
        st["S"] = s_list
        st["N"] = n_list
        st["tags"] = tgs
        st["Q"] = qs
        legs.append(st)

    # 2) Data gaps
    perp_cy_ok = [r for r in cy_rows if r["perp_ok"]]
    liq_cy_ok = [r for r in cy_rows if r["liq_ok"]]
    book_cy_ok = [r for r in cy_rows if r["book_ok"]]
    spot_cy_ok = [r for r in cy_rows if r["spot_ok"]]
    gap_notes: list[str] = []
    if len(perp_cy_ok) < len(cy_rows):
        if perp_cy_ok:
            gap_notes.append(
                f"合约成交/衍生品仅覆盖 {len(perp_cy_ok)}/{len(cy_rows)} 根 5m"
                f"（{fmt_bj(perp_cy_ok[0]['time'])}–"
                f"{fmt_bj(perp_cy_ok[-1]['time'] + FIVE_MINUTES)}），"
                "缺失时段标为未采集/无法判断"
            )
        else:
            gap_notes.append("本周期合约成交数据未采集，合约买卖与缩量新高无法判断")
    if len(liq_cy_ok) < len(cy_rows):
        if liq_cy_ok:
            gap_notes.append(
                f"爆仓从 {fmt_bj(liq_cy_ok[0]['time'])} 才有数据，之前段落不判断爆仓"
            )
        else:
            gap_notes.append("本周期无爆仓数据")
    if len(book_cy_ok) < len(cy_rows):
        if book_cy_ok:
            gap_notes.append(
                f"盘口从 {fmt_bj(book_cy_ok[0]['time'])} 才有数据，之前段落不判断盘口"
            )
        else:
            gap_notes.append("本周期无盘口深度数据")
    if not has_spot_pair:
        gap_notes.append("币安无现货交易对（未覆盖站外现货），现货不判断，主要看基差")
    elif len(spot_cy_ok) < len(cy_rows):
        if spot_cy_ok:
            gap_notes.append(
                f"币安现货覆盖 {len(spot_cy_ok)}/{len(cy_rows)} 根 5m"
                f"（首次有效 {fmt_bj(spot_cy_ok[0]['time'])}；不含站外现货）"
            )
        else:
            gap_notes.append("本周期币安现货无有效数据（不含站外现货）")

    data_gaps = {
        "has_perp": bool(perp_cy_ok),
        "perp_ok_frac": len(perp_cy_ok) / len(cy_rows) if cy_rows else 0.0,
        "perp_last_bj": (
            fmt_bj(perp_cy_ok[-1]["time"] + FIVE_MINUTES) if perp_cy_ok else None
        ),
        "has_liq": bool(liq_cy_ok),
        "liq_first_bj": fmt_bj(liq_cy_ok[0]["time"]) if liq_cy_ok else None,
        "has_book": bool(book_cy_ok),
        "book_first_bj": fmt_bj(book_cy_ok[0]["time"]) if book_cy_ok else None,
        "has_spot_pair": has_spot_pair,
        "has_spot": bool(spot_cy_ok),
        "notes": gap_notes,
    }

    # 3) Structural events
    struct_events: list[str] = []
    if meta.get("onboard_at") is not None:
        onb = _as_utc(meta["onboard_at"])
        age_days = (start - onb).total_seconds() / 86400.0
        new_tag = "（新币，上线不足 7 天）" if age_days < 7.0 else ""
        struct_events.append(
            f"合约上线于 {fmt_bj(onb)}，起涨时已上线 {age_days:.0f} 天{new_tag}"
        )

    # Funding interval switches within [start - 7d, end]
    window_end_t = cy_rows[-1]["time"]
    prev_iv: int | None = None
    for r in rows:
        if r["time"] < start - timedelta(days=7) or r["time"] > window_end_t:
            continue
        cur_iv = r.get("funding_interval_hours")
        if cur_iv is not None:
            if prev_iv is not None and cur_iv != prev_iv:
                struct_events.append(
                    f"{fmt_bj(r['time'])} 资金费结算周期由 {prev_iv}h 变为 {cur_iv}h"
                )
            prev_iv = cur_iv

    # Real extreme cap/floor pins (never flagging neutral 0.005% on post-clamped coins)
    pin_hi_thr = max(CAP_PIN_MIN_ABS_PCT, 0.9 * eff_cap)
    pin_lo_thr = min(-CAP_PIN_MIN_ABS_PCT, 0.9 * eff_flr)
    pinned = [
        r
        for r in cy_rows
        if r["funding_pct"] is not None
        and (r["funding_pct"] >= pin_hi_thr or r["funding_pct"] <= pin_lo_thr)
    ]
    if pinned:
        ext_pin = max(pinned, key=lambda r: abs(float(r["funding_pct"])))
        ext_val = float(ext_pin["funding_pct"])
        ext_abs = abs(ext_val)
        first_bj = fmt_bj(pinned[0]["time"])
        if not wide_is_fallback and ext_abs > abs(eff_cap) + 1e-4:
            cap_s = fmt_cap(abs(eff_cap))
            dir_s = "最低" if ext_val < 0 else "最高"
            struct_events.append(
                f"资金费有 {len(pinned)} 根 5m 贴近极端上下限（结算上下限 ±{cap_s}，"
                f"首次 {first_bj}，预测资金费{dir_s} {fmt_fr(ext_val)}）"
            )
        else:
            shown_cap = max(abs(eff_cap), ext_abs)
            cap_s = fmt_cap(shown_cap)
            if wide_is_fallback and ext_abs < FALLBACK_EXTREME_CAP_PCT:
                cap_lbl = f"参考值 ±{cap_s}"
            else:
                cap_lbl = f"±{cap_s}"
            struct_events.append(
                f"资金费有 {len(pinned)} 根 5m 贴近极端上下限（{cap_lbl}，"
                f"首次 {first_bj}，最极端 {fmt_fr(ext_val)}）"
            )
    if narrow_cap_clamp and narrow_since is not None:
        cap_s = fmt_cap(abs(cap_pct))
        if narrow_transition_observed:
            ev = f"资金费上下限自 {fmt_bj(narrow_since)} 起被收窄至 ±{cap_s}"
        else:
            ev = f"当前合约资金费上下限被收窄至 ±{cap_s}"
        struct_events.append(ev)
    if seg_info.get("cap_exceeded") and len(legs) >= 20:
        struct_events.append(f"本周期波动极大，共 {len(legs)} 段")

    # 4) Overview (start -> peak, peak -> end)
    peak_row = cy_rows[peak_idx]
    up_slice = cy_rows[: peak_idx + 1]
    dn_slice = cy_rows[peak_idx + 1 :]
    ou = compute_leg_stats(
        up_slice,
        _state_at(-1),
        float(cy_rows[0]["open"]),
        float(peak_row["high"]),
        total_cycle_vol=total_vol,
        base_vol_5m=base_vol_5m,
        base_ats=base_ats,
    )
    od = (
        compute_leg_stats(
            dn_slice,
            peak_row,
            float(peak_row["high"]),
            float(cy_rows[-1]["close"]),
            total_cycle_vol=total_vol,
            base_vol_5m=base_vol_5m,
            base_ats=base_ats,
        )
        if dn_slice
        else None
    )

    # 5) Library comparison (4 price/duration + 5 microstructure percentiles)
    cycle_micro = _compute_cycle_micro_metrics(pre7, cy_rows)
    lib_comp = compute_library_percentiles(cycle, library_rows, cycle_micro=cycle_micro)

    # 6) Pre-start 24h (compared to 7d baseline, never self-referential)
    pre24_summary: dict[str, Any] | None = None
    if len(pre24) > 2:
        prior_to_24 = [r for r in pre7 if r["time"] < pre24[0]["time"]]
        if prior_to_24:
            pre24_s0 = prior_to_24[-1]
            pre24_bars = pre24
        else:
            pre24_s0 = pre24[0]
            pre24_bars = pre24[1:]
        st_pre = compute_leg_stats(
            pre24_bars,
            pre24_s0,
            float(pre24[0]["open"]),
            float(pre24[-1]["close"]),
            total_cycle_vol=total_vol,
            base_vol_5m=base_vol_5m,
            base_ats=base_ats,
        )
        bb_pre = _book_baseline_6h(rows, st_pre["t0"])
        b_p, s_p, n_p, t_p, q_p = judge_leg(
            st_pre,
            has_spot_pair=has_spot_pair,
            cap_pct=cap_pct,
            floor_pct=floor_pct,
            narrow_since=narrow_since,
            wide_cap_pct=eff_cap,
            wide_floor_pct=eff_flr,
            wide_is_fallback=wide_is_fallback,
            book_baseline=bb_pre,
            emit_volume_callout=True,
        )
        pre24_summary = {**st_pre, "B": b_p, "S": s_p, "N": n_p, "tags": t_p, "Q": q_p}

    # 7) Key 5m bars & Top check
    key_bars = select_key_5m_bars(
        cy_rows, base_vol_5m=base_vol_5m, base_ats=base_ats, limit=8
    )
    top_check = compute_top_check(
        cy_rows,
        pre7,
        rows,
        peak_idx=peak_idx,
        total_cycle_vol=total_vol,
        base_vol_5m=base_vol_5m,
        base_ats=base_ats,
        has_spot_pair=has_spot_pair,
        cap_pct=cap_pct,
        floor_pct=floor_pct,
        narrow_since=narrow_since,
        wide_cap_pct=eff_cap,
        wide_floor_pct=eff_flr,
        wide_is_fallback=wide_is_fallback,
    )

    # 8) Post-cycle (end -> latest)
    post_summary: dict[str, Any] | None = None
    if len(post_rows) >= 2:
        post_s0 = cy_rows[-1]
        post_summary = compute_leg_stats(
            post_rows,
            post_s0,
            float(post_s0["close"]),
            float(post_rows[-1]["close"]),
            total_cycle_vol=total_vol,
            base_vol_5m=base_vol_5m,
            base_ats=base_ats,
        )

    # 9) Questions for AI (group identical consecutive leg questions into ranges)
    questions = _group_leg_questions(legs)

    # 10) Render Chinese Markdown report (Beijing time, signal-only, zero boilerplate)
    lines: list[str] = []
    add = lines.append
    add(f"# {coin} 周期 {cid} · 程序版报告（5 分钟数据）")
    add(
        "时间为北京时间。数字全部由程序从币安 5 分钟特征算出；"
        "持仓量按币的个数计；爆仓是交易所限频推送，仅代表下限。"
        "规则无法判定的疑点列在文末「交给 AI 的疑点」。"
    )
    add("")
    add("## 数据缺口")
    if gap_notes:
        for g in gap_notes:
            add(f"- {g}")
    else:
        add("- 本周期全数据家族完整（不含站外现货与新闻）。")

    add("\n## 固定事件")
    if struct_events:
        for ev in struct_events:
            add(f"- {ev}")
    else:
        add("- 无显著结构事件。")

    add("\n## 一句话")
    ou_perp_s = (
        f"合约主动净买 {fmt_signed_money(ou['delta'])}（占成交 {fmt_pct(ou['dr'])}）"
        if ou.get("perp_ok", 1.0) > 0.0 and ou["delta"] is not None
        else "合约成交未采集"
    )
    ov_parts = [
        f"{fmt_bj(start)} 从 {fmt_price(ou['p0'])} 起涨，"
        f"{fmt_bj(peak_row['time'])} 摸到最高 {fmt_price(ou['p1'])}"
        f"（{fmt_pct(ou['pct'])}，用时 {ou['hours']:.1f} 小时）；"
        f"上涨期间持仓 {fmt_pct(ou['doi'])}，{ou_perp_s}"
    ]
    if ou["spot_ok"] > 0.8 and ou["share"] is not None:
        ov_parts.append(
            f"，币安现货主动净买 {fmt_signed_money(ou['sdelta'])}"
            f"（现货占成交 {ou['share']:.0f}%）"
        )
    elif ou["spot_ok"] > 0.8:
        ou_sd = fmt_signed_money(ou["sdelta"])
        ov_parts.append(f"，币安现货主动净买 {ou_sd}（现货占比无法判断）")
    if od is not None:
        od_perp_s = (
            f"合约主动净买 {fmt_signed_money(od['delta'])}"
            if od.get("perp_ok", 1.0) > 0.0 and od["delta"] is not None
            else "合约成交未采集"
        )
        ov_parts.append(
            f"。见顶后到 {fmt_bj(od['t1'])} 收在 {fmt_price(od['p1'])}"
            f"（距最高 {fmt_pct(od['pct'])}，最低 {fmt_price(od['lo'])} 在 "
            f"{fmt_bj(od['lo_t'])}），持仓 {fmt_pct(od['doi'])}，{od_perp_s}"
        )
        if od["spot_ok"] > 0.8 and od["share"] is not None:
            ov_parts.append(
                f"，币安现货主动净买 {fmt_signed_money(od['sdelta'])}"
                f"（现货占成交 {od['share']:.0f}%）"
            )
        elif od["spot_ok"] > 0.8:
            od_sd = fmt_signed_money(od["sdelta"])
            ov_parts.append(f"，币安现货主动净买 {od_sd}（现货占比无法判断）")
    add("".join(ov_parts) + "。")

    add("\n## 和特征库比")
    lc_bits = [
        m["text"] for m in lib_comp["metrics"].values() if m.get("text") is not None
    ]
    if lc_bits:
        add(f"和特征库 {lib_comp['reviewed_count']} 个已审核周期比：")
        for bit in lc_bits:
            add(f"- {bit}")
    else:
        add(f"特征库样本 {lib_comp['reviewed_count']} 个，暂无可比指标。")

    add("\n## 起涨前 24 小时")
    if pre24_summary is not None:
        p24 = pre24_summary
        spot_bit = (
            f"，币安现货主动净买 {fmt_signed_money(p24['sdelta'])}"
            if p24["spot_ok"] > 0.8
            else ""
        )
        p24_perp_s = (
            f"成交 {fmt_money(p24['vol'])}，"
            f"合约主动净买 {fmt_signed_money(p24['delta'])}"
            if p24.get("perp_ok", 1.0) > 0.0 and p24["vol"] is not None
            else "合约成交未采集"
        )
        p24_oi_t = (
            f"（最高在 {fmt_bj(p24['oi_max_t'])}、最低在 {fmt_bj(p24['oi_min_t'])}）"
            if p24.get("oi_max_t") is not None and p24.get("oi_min_t") is not None
            else ""
        )
        p24_vol1h = (
            f"，峰值小时成交 {fmt_money(p24['vol_peak_1h'])}"
            f"（{fmt_bj(p24['vol_peak_1h_t'])}）"
            if p24.get("vol_peak_1h") is not None
            and p24.get("vol_peak_1h_t") is not None
            else ""
        )
        add(
            f"{fmt_bj(p24['t0'])}–{fmt_bj(p24['t1'])}："
            f"价格 {fmt_price(p24['p0'])}→{fmt_price(p24['p1'])}"
            f"（{fmt_pct(p24['pct'])}，最高 {fmt_price(p24['hi'])}"
            f"（{fmt_bj(p24['hi_t'])}）、最低 {fmt_price(p24['lo'])}"
            f"（{fmt_bj(p24['lo_t'])}）），"
            f"持仓 {fmt_pct(p24['doi'])}{p24_oi_t}，"
            f"{p24_perp_s}{p24_vol1h}，"
            f"资金费 {fmt_fr(p24['fr1'])}{spot_bit}。"
        )
        for line in [*p24["B"], *p24["S"], *p24["N"]]:
            add(f"- {line}")
    else:
        add("- 起涨前 24 小时 5 分钟数据不足。")

    add(
        f"\n## 逐段走势（顶点固定为分界；上涨段按 {th_r * 100:.1f}%、"
        f"下跌段按 {th_f * 100:.1f}% 反向波动切段，半开区间无重复计数）"
    )
    add(
        "| 段 | 时间 | 价格 | 持仓（币） | 成交（倍数）/ 合约净买 | "
        "现货净买（占比） | 资金费 | 基差均值 |"
    )
    add("|---|---|---|---|---|---|---|---|")
    for leg in legs:
        vx_s = f"（{leg['vx']:.1f}x）" if leg["vx"] is not None else ""
        if leg.get("perp_ok", 1.0) > 0.0 and leg["vol"] is not None:
            perp_cell = (
                f"{fmt_money(leg['vol'])}{vx_s} / "
                f"{fmt_signed_money(leg['delta'])}（{fmt_pct(leg['dr'])}）"
            )
        else:
            perp_cell = "未采集"
        if leg["spot_ok"] > 0.8 and leg["share"] is not None:
            spot_cell = f"{fmt_signed_money(leg['sdelta'])}（{leg['share']:.0f}%）"
        elif leg["spot_ok"] > 0.8:
            spot_cell = f"{fmt_signed_money(leg['sdelta'])}（占比无法判断）"
        else:
            spot_cell = "—"
        bavg_s = f"{leg['bavg']:+.0f}bp" if leg["bavg"] is not None else "—"
        add(
            f"| {leg['id']} {leg['name']} "
            f"| {fmt_bj(leg['t0'])}–{fmt_bj(leg['t1'])}（{leg['hours']:.1f}h） "
            f"| {fmt_price(leg['p0'])}→{fmt_price(leg['p1'])}"
            f"（{fmt_pct(leg['pct'])}） "
            f"| {fmt_pct(leg['doi'])} "
            f"| {perp_cell} "
            f"| {spot_cell} "
            f"| {fmt_fr(leg['fr0'])}→{fmt_fr(leg['fr1'])} "
            f"| {bavg_s} |"
        )

    add("\n## 每一段谁在买谁在卖")
    for leg in legs:
        oi_ext = ""
        if leg["oi_max"] is not None and leg["oi_min"] is not None:
            oi_ext = (
                f"；段内持仓最高 {fmt_money(leg['oi_max'])} 币"
                f"（{fmt_bj(leg['oi_max_t'])}）、"
                f"最低 {fmt_money(leg['oi_min'])} 币（{fmt_bj(leg['oi_min_t'])}）"
            )
        div_th = float(leg.get("phase_th") or th_f) / 2.0
        ep_hi = max(float(leg["p0"]), float(leg["p1"]))
        ep_lo = min(float(leg["p0"]), float(leg["p1"]))
        hi_v = float(leg["hi"])
        lo_v = float(leg["lo"])
        intra_range = (hi_v / lo_v - 1.0) if lo_v > 0 else 0.0
        abs_move = abs(float(leg.get("pct") or 0.0)) / 100.0
        show_both_ext = intra_range > 0.0 and intra_range > 1.5 * abs_move
        px_ext_parts: list[str] = []
        if show_both_ext or (ep_hi > 0 and (hi_v / ep_hi - 1.0) >= div_th):
            hi_s = fmt_price(hi_v)
            px_ext_parts.append(f"段内最高 {hi_s}（{fmt_bj(leg['hi_t'])}）")
        if show_both_ext or (ep_lo > 0 and (1.0 - lo_v / ep_lo) >= div_th):
            lo_s = fmt_price(lo_v)
            px_ext_parts.append(f"段内最低 {lo_s}（{fmt_bj(leg['lo_t'])}）")
        px_ext = ("；" + "、".join(px_ext_parts)) if px_ext_parts else ""
        add(
            f"\n**{leg['id']} {leg['name']}** "
            f"{fmt_bj(leg['t0'])}–{fmt_bj(leg['t1'])}，"
            f"{fmt_price(leg['p0'])}→{fmt_price(leg['p1'])}"
            f"（{fmt_pct(leg['pct'])}）{px_ext}{oi_ext}"
        )
        if leg["B"]:
            add("- 买方：" + "；".join(leg["B"]))
        if leg["S"]:
            add("- 卖方：" + "；".join(leg["S"]))
        for n_line in leg["N"]:
            add(f"- {n_line}")
        if _should_show_acc_extremes(leg):
            add(
                f"- 段内全市场账户多空比最低 {fmt_ratio(leg.get('acc_min'))}"
                f"（{fmt_bj(leg.get('acc_min_t'))}）、"
                f"最高 {fmt_ratio(leg.get('acc_max'))}"
                f"（{fmt_bj(leg.get('acc_max_t'))}）"
            )
        if (
            float(leg.get("hours") or 0.0) >= LONG_LEG_DETAIL_HOURS
            and leg.get("vol_peak_1h") is not None
        ):
            add(
                f"- 段内峰值小时成交 {fmt_money(leg['vol_peak_1h'])}"
                f"（{fmt_bj(leg.get('vol_peak_1h_t'))}）"
            )
        if leg["liq_ok"] > 0.0 and (leg["lliq"] + leg["sliq"]) > 0:
            cov_s = (
                f"（仅覆盖 {fmt_bj(leg['liq_first_t'])} 起）"
                if leg["liq_ok"] < 1.0 and leg.get("liq_first_t") is not None
                else ""
            )
            liq_pk_s = (
                f"，峰值 5m 在 {fmt_bj(leg['liq_peak_t'])}"
                if (leg["lliq"] + leg["sliq"]) >= 10_000.0
                and leg.get("liq_peak_t") is not None
                else ""
            )
            add(
                f"- 爆仓记录{cov_s}：多单 {fmt_money(leg['lliq'])}、"
                f"空单 {fmt_money(leg['sliq'])}，"
                f"单笔最大 {fmt_money(leg['liq_max_single'])}{liq_pk_s}（下限）"
            )

    add("\n## 关键 5 分钟")
    kb_hdr = "| 时间 | 涨跌 | 成交（倍数） | 合约净买 | "
    add(kb_hdr + "持仓 | 现货净买 | 爆仓 多/空 | 判断 |")
    add("|---|---|---|---|---|---|---|---|")
    for kb in key_bars:
        vx_s = f"（{kb['vx']:.0f}x）" if kb["vx"] is not None else ""
        vol_s = (
            f"{fmt_money(kb['vol'])}{vx_s}"
            if kb.get("perp_ok", True) and kb["vol"] is not None
            else "未采集"
        )
        d_s = (
            fmt_signed_money(kb["delta"])
            if kb.get("perp_ok", True) and kb["delta"] is not None
            else "未采集"
        )
        sp_s = fmt_signed_money(kb["spot_delta"]) if kb["spot_ok"] else "—"
        lq_s = (
            f"{fmt_money(kb['lliq'])}/{fmt_money(kb['sliq'])}"
            if kb["liq_ok"]
            else "未采集"
        )
        add(
            f"| {kb['time_bj']} | {fmt_pct(kb['ret_pct'])} "
            f"| {vol_s} "
            f"| {d_s} "
            f"| {fmt_pct(kb['doi5_pct'])} | {sp_s} | {lq_s} | {kb['label']} |"
        )

    add("\n## 见顶前后")
    ratio = top_check["ratio"]
    if ratio is None:
        pk2_v = fmt_money(top_check["peak_2h_vol"])
        pk2_end = top_check["peak_2h_end_bj"]
        pk2_s = (
            f"{pk2_v}（截至 {pk2_end}）"
            if top_check["peak_2h_vol"] is not None
            else "未采集"
        )
        add(
            f"上涨期间 2 小时成交额最高 {pk2_s}，"
            f"见顶前 2 小时（锚定顶点 {top_check['peak_time_bj']}）"
            "合约成交未采集，无法判断是否缩量新高。"
        )
    else:
        ratio_s = f"{ratio:.2f}"
        low_vol_s = (
            "，属于缩量新高。"
            if top_check["is_low_vol_high"]
            else "，不算缩量新高（比值 ≥ 0.5）。"
        )
        add(
            f"上涨期间 2 小时成交额最高 {fmt_money(top_check['peak_2h_vol'])}"
            f"（截至 {top_check['peak_2h_end_bj']}），"
            f"见顶前 2 小时（锚定顶点 {top_check['peak_time_bj']}）"
            f"成交 {fmt_money(top_check['top_2h_vol'])}，比值 {ratio_s}{low_vol_s}"
        )
    for label, side_obj in (
        ("见顶前 3 小时", top_check["pre_3h"]),
        ("见顶后 3 小时", top_check["post_3h"]),
    ):
        if side_obj is None:
            continue
        side_perp_s = (
            f"合约主动净买 {fmt_signed_money(side_obj['delta'])}"
            f"（{fmt_pct(side_obj['dr'])}）"
            if side_obj.get("perp_ok", 1.0) > 0.0 and side_obj["delta"] is not None
            else "合约成交未采集"
        )
        add(
            f"\n{label}（{fmt_bj(side_obj['t0'])}–{fmt_bj(side_obj['t1'])}）："
            f"{fmt_price(side_obj['p0'])}→{fmt_price(side_obj['p1'])}"
            f"（{fmt_pct(side_obj['pct'])}），持仓 {fmt_pct(side_obj['doi'])}，"
            f"{side_perp_s}，"
            f"资金费最高 {fmt_fr(side_obj['fr_max'])}，"
            f"全市场账户多空比 {fmt_ratio(side_obj['acc1'])}，"
            f"大户持仓比 {fmt_ratio(side_obj['tpos1'])}"
        )
        for line in [*side_obj["B"], *side_obj["S"], *side_obj["N"]]:
            add(f"- {line}")
    if top_check["long_crowding_exhaustion"]:
        add(
            f"- 多头拥挤衰竭：顶前 1 小时资金费最高 {fmt_fr(top_check['fr_top_max'])}，"
            f"全市场账户多空比 {fmt_ratio(top_check['acc_top'])} 高于起涨前 7 天中位 "
            f"{fmt_ratio(top_check['acc_pre7_med'])} 的 1.1 倍，且缩量新高"
        )

    add("\n## 周期结束后到现在")
    if post_summary is not None:
        ps = post_summary
        vs_start = pct_change(float(cy_rows[0]["open"]), ps["p1"])
        vs_peak = pct_change(float(peak_row["high"]), ps["p1"])
        bavg_p = f"{ps['bavg']:+.0f}bp" if ps["bavg"] is not None else "—"
        prem_bit = (
            f"，合约相对币安现货 {fmt_pct(ps['prem1'])}"
            if ps["spot_ok"] > 0.8 and ps["prem1"] is not None
            else ""
        )
        ps_perp_s = (
            f"合约主动净买 {fmt_signed_money(ps['delta'])}"
            if ps.get("perp_ok", 1.0) > 0.0 and ps["delta"] is not None
            else "合约成交未采集"
        )
        add(
            f"{fmt_bj(ps['t0'])}–{fmt_bj(ps['t1'])}："
            f"价格 {fmt_price(ps['p0'])}→{fmt_price(ps['p1'])}"
            f"（{fmt_pct(ps['pct'])}；比起涨 {fmt_pct(vs_start)}，"
            f"比顶点 {fmt_pct(vs_peak)}），"
            f"持仓 {fmt_pct(ps['doi'])}，"
            f"{ps_perp_s}，"
            f"资金费 {fmt_fr(ps['fr1'])}，"
            f"全市场账户多空比 {fmt_ratio(ps['acc1'])}，"
            f"大户账户多空比 {fmt_ratio(ps['tacc1'])}，"
            f"大户持仓比 {fmt_ratio(ps['tpos1'])}，"
            f"基差均值 {bavg_p}{prem_bit}。"
        )
    elif end is None:
        add("- 周期仍在进行中。")
    else:
        add("- 周期结束后暂无新增 5 分钟数据。")

    add("\n## 交给 AI 的疑点")
    if questions:
        for q in questions:
            add(f"- {q}")
    else:
        add("- 无")

    report_md = "\n".join(lines) + "\n"

    # 11) Compact AI input (~2-3k tokens, no redundant copy of report_md)
    def _compact_side(side_obj: Mapping[str, Any] | None) -> dict[str, Any] | None:
        if side_obj is None:
            return None
        return {
            "time": f"{fmt_bj(side_obj['t0'])}–{fmt_bj(side_obj['t1'])}",
            "pct": _round_opt(side_obj["pct"], 1),
            "doi_pct": _round_opt(side_obj["doi"], 1),
            "delta_m": _scale_opt(side_obj["delta"], 1e6, 2),
            "dr_pct": _round_opt(side_obj["dr"], 1),
            "fr_max": _round_opt(side_obj["fr_max"], 4),
            "tags": list(side_obj["tags"]),
        }

    compact_lib: dict[str, Any] = {"n": lib_comp["reviewed_count"]}
    for mk, mv in lib_comp["metrics"].items():
        if mv.get("value") is not None or mv.get("percentile") is not None:
            compact_lib[mk] = [mv.get("value"), mv.get("percentile")]

    ai_input: dict[str, Any] = {
        "cycle_id": cid,
        "symbol": symbol,
        "coin": coin,
        "window_bj": (
            f"{fmt_bj(cy_rows[0]['time'])}–{fmt_bj(cy_rows[-1]['time'] + FIVE_MINUTES)}"
        ),
        "data_gaps": gap_notes,
        "structural_events": struct_events,
        "overview": {
            "rise": {
                k: v
                for k, v in {
                    "t": f"{fmt_bj(start)}–{fmt_bj(peak_row['time'])}",
                    "p": [fmt_price(ou["p0"]), fmt_price(ou["p1"])],
                    "pct": _round_opt(ou["pct"], 1),
                    "h": _round_opt(ou["hours"], 1),
                    "doi": _round_opt(ou["doi"], 1),
                    "vol_m": _scale_opt(ou["vol"], 1e6, 2),
                    "d_m": _scale_opt(ou["delta"], 1e6, 2),
                    "dr": _round_opt(ou["dr"], 1),
                    "sd_m": (
                        _scale_opt(ou["sdelta"], 1e6, 2)
                        if ou["spot_ok"] > 0.8
                        else None
                    ),
                    "sp_sh": (
                        _round_opt(ou["share"], 1) if ou["spot_ok"] > 0.8 else None
                    ),
                }.items()
                if v is not None
            },
            "fall": (
                {
                    k: v
                    for k, v in {
                        "t": f"{fmt_bj(peak_row['time'])}–{fmt_bj(od['t1'])}",
                        "p": [fmt_price(od["p0"]), fmt_price(od["p1"])],
                        "pct": _round_opt(od["pct"], 1),
                        "lo": [fmt_price(od["lo"]), fmt_bj(od["lo_t"])],
                        "doi": _round_opt(od["doi"], 1),
                        "vol_m": _scale_opt(od["vol"], 1e6, 2),
                        "d_m": _scale_opt(od["delta"], 1e6, 2),
                        "dr": _round_opt(od["dr"], 1),
                        "sd_m": (
                            _scale_opt(od["sdelta"], 1e6, 2)
                            if od["spot_ok"] > 0.8
                            else None
                        ),
                    }.items()
                    if v is not None
                }
                if od is not None
                else None
            ),
        },
        "lib": compact_lib,
        "legs": [_compact_leg_for_ai(leg["id"], leg) for leg in legs],
        "key_bars": [
            {
                k: v
                for k, v in {
                    "t": kb["time_bj"],
                    "ret": kb["ret_pct"],
                    "vol_m": _scale_opt(kb["vol"], 1e6, 2),
                    "vx": kb["vx"],
                    "d_k": _scale_opt(kb["delta"], 1e3, 1),
                    "doi5": kb["doi5_pct"],
                }.items()
                if v is not None
            }
            for kb in key_bars
        ],
        "top_check": {
            "peak_t": top_check["peak_time_bj"],
            "peak_2h_m": _scale_opt(top_check["peak_2h_vol"], 1e6, 2),
            "peak_2h_end": top_check["peak_2h_end_bj"],
            "top_2h_m": _scale_opt(top_check["top_2h_vol"], 1e6, 2),
            "ratio": top_check["ratio"],
            "low_vol_high": top_check["is_low_vol_high"],
            "crowding": top_check["long_crowding_exhaustion"],
            "pre_3h": _compact_side(top_check["pre_3h"]),
            "post_3h": _compact_side(top_check["post_3h"]),
        },
        "post_cycle": (
            {
                "t": f"{fmt_bj(post_summary['t0'])}–{fmt_bj(post_summary['t1'])}",
                "p1": fmt_price(post_summary["p1"]),
                "pct": _round_opt(post_summary["pct"], 1),
                "doi": _round_opt(post_summary["doi"], 1),
                "d_m": _scale_opt(post_summary["delta"], 1e6, 2),
                "fr1": _round_opt(post_summary["fr1"], 4),
            }
            if post_summary is not None
            else None
        ),
        "questions": questions,
    }

    return {
        "cycle_id": cid,
        "symbol": symbol,
        "coin": coin,
        "report_md": report_md,
        "ai_input": ai_input,
        "legs": legs,
        "overview": {"rise": ou, "fall": od},
        "top_check": top_check,
        "data_gaps": data_gaps,
        "structural_events": struct_events,
        "library_comparison": lib_comp,
        "key_bars": key_bars,
        "questions": questions,
        "meta": {
            "cycle_start_at": start,
            "cycle_end_at": end,
            "peak_at": peak_row["time"],
            "th_rise": th_r,
            "th_fall": th_f,
            "cap_pct": cap_pct,
            "floor_pct": floor_pct,
            "wide_cap_pct": eff_cap,
            "wide_floor_pct": eff_flr,
            "narrow_cap_clamp": narrow_cap_clamp,
            "narrow_since": narrow_since,
            "has_spot_pair": has_spot_pair,
            "pre24": pre24_summary,
            "post_summary": post_summary,
        },
    }


# ---------------- Deterministic code_lint (advisor §4) ----------------

_TS_RE = re.compile(
    r"(?<![A-Za-z0-9_])\d{2}-\d{2}\s+\d{2}:\d{2}(?![A-Za-z0-9_])"
    r"|(?<![A-Za-z0-9_])\d{2}-\d{2}(?![A-Za-z0-9_])"
    r"|(?<![A-Za-z0-9_])\d{1,2}:\d{2}(?![A-Za-z0-9_])"
)
_STRUCTURAL_RE = re.compile(
    r"(?<![\d.])(?:"
    r"(?<![A-Za-z0-9_])L\d+(?![A-Za-z0-9_])"
    r"|第\s*\d+\s*(?:段|根|次|小时|天)"
    r"|(?<![A-Za-z0-9_])(?:(?:5|10|25)\s*bps?|1h|2h|3h|4h|6h|8h|12h|24h|7d)"
    r"(?![A-Za-z0-9_])"
    r"|前?\s*10\s*档"
    r"|5\s*分钟|2\s*小时|3\s*小时|6\s*小时|24\s*小时|7\s*天"
    r"|0\.005%|0\.01%"
    r"|(?<![A-Za-z0-9_])0\.5(?![A-Za-z0-9_])"
    r"|1%|1\.1\s*倍"
    r")(?![\d.])",
    re.IGNORECASE,
)
_NUM_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_])([+-]?\d+(?:\.\d+)?)"
    r"\s*(%|万|亿|k|K|m|M|x|倍|bp|bps)?(?![A-Za-z0-9_])"
)


def _extract_report_numbers(
    report_md: str,
    ai_input: Mapping[str, Any] | None,
) -> list[float]:
    nums: set[float] = set()

    def _add(v: float) -> None:
        if math.isfinite(v):
            nums.add(v)
            nums.add(abs(v))

    cleaned = _TS_RE.sub(" ", report_md)
    for m in _NUM_TOKEN_RE.finditer(cleaned):
        raw_s, unit = m.group(1), (m.group(2) or "").lower()
        try:
            v = float(raw_s)
        except ValueError:
            continue
        _add(v)
        if unit == "m":
            _add(v * 1000.0)
            _add(v * 100.0)  # 万
        elif unit == "k":
            _add(v / 1000.0)
            _add(v / 10.0)  # 万

    def _walk(obj: Any) -> None:
        if isinstance(obj, bool) or obj is None:
            return
        if isinstance(obj, (int, float)):
            _add(float(obj))
            return
        if isinstance(obj, Mapping):
            for k, v in obj.items():
                if k in ("cycle_id",):
                    continue
                _walk(v)
        elif isinstance(obj, (list, tuple)):
            for item in obj:
                _walk(item)

    if ai_input is not None:
        _walk(ai_input)
    return sorted(nums)


def _num_matches_allowed(
    val: float,
    raw_s: str,
    unit: str,
    allowed: Sequence[float],
) -> bool:
    decimals = len(raw_s.split(".", 1)[1]) if "." in raw_s else 0
    abs_tol = 0.55 * (10.0 ** (-decimals))
    cands = [val, abs(val)]
    u = unit.lower()
    if u == "万":
        cands.extend([val * 10.0, val / 100.0])
    elif u == "亿":
        cands.append(val * 100.0)
    elif u == "k":
        cands.extend([val / 10.0, val / 1000.0])
    elif u == "m":
        cands.extend([val * 1000.0, val * 100.0])

    for cand in cands:
        tol = max(abs_tol, abs(cand) * 0.015)
        for ref in allowed:
            if abs(ref - cand) <= tol:
                return True
    return False


def code_lint(
    report: Mapping[str, Any] | str,
    ai_output: Any,
    *,
    max_synthesis_chars: int = MAX_SYNTHESIS_CHARS,
) -> list[dict[str, str]]:
    """Zero-token deterministic verifier for AI synthesis/tags (doc 91 §4)."""
    faults: list[dict[str, str]] = []
    if not isinstance(ai_output, Mapping):
        return [
            {
                "category": "schema",
                "location": "ai_output",
                "detail": "AI 输出必须是 JSON 对象",
            }
        ]

    if isinstance(report, str):
        report_md = report
        ai_input: Mapping[str, Any] | None = None
        overview: Mapping[str, Any] = {}
        top_check: Mapping[str, Any] = {}
        legs: Sequence[Mapping[str, Any]] = ()
    else:
        report_md = str(report.get("report_md") or "")
        ai_input = report.get("ai_input")
        lint_ctx = report.get("lint_ctx")
        ctx_src = lint_ctx if isinstance(lint_ctx, Mapping) else {}
        overview = (
            report.get("overview")
            if isinstance(report.get("overview"), Mapping)
            else (ctx_src.get("overview") or {})
        )
        top_check = (
            report.get("top_check")
            if isinstance(report.get("top_check"), Mapping)
            else (ctx_src.get("top_check") or {})
        )
        legs = (
            report.get("legs")
            if isinstance(report.get("legs"), Sequence)
            and not isinstance(report.get("legs"), (str, bytes))
            else (ctx_src.get("legs") or ())
        )

    # 1) Required top-level fields & schema
    for field in ("audit_flags", "synthesis", "hypotheses", "tags"):
        if field not in ai_output:
            faults.append(
                {
                    "category": "schema",
                    "location": field,
                    "detail": f"缺少必填字段 {field}",
                }
            )
    if faults:
        return faults

    synthesis = ai_output.get("synthesis")
    if not isinstance(synthesis, str) or not synthesis.strip():
        faults.append(
            {
                "category": "schema",
                "location": "synthesis",
                "detail": "synthesis（综合判断）不能为空",
            }
        )
    elif len(synthesis.strip()) > max_synthesis_chars:
        faults.append(
            {
                "category": "length",
                "location": "synthesis",
                "detail": (
                    f"synthesis 长度 {len(synthesis.strip())} 超过上限 "
                    f"{max_synthesis_chars} 字"
                ),
            }
        )

    hypotheses = ai_output.get("hypotheses")
    if not isinstance(hypotheses, list) or any(
        not isinstance(h, str) or not h.strip() for h in hypotheses
    ):
        faults.append(
            {
                "category": "schema",
                "location": "hypotheses",
                "detail": "hypotheses 必须是非空字符串数组",
            }
        )
    elif len(hypotheses) > 3:
        faults.append(
            {
                "category": "schema",
                "location": "hypotheses",
                "detail": f"hypotheses 最多 3 条（实际 {len(hypotheses)} 条）",
            }
        )

    audit_flags = ai_output.get("audit_flags")
    if not isinstance(audit_flags, list):
        faults.append(
            {
                "category": "schema",
                "location": "audit_flags",
                "detail": "audit_flags 必须是数组",
            }
        )
    else:
        for idx, flag in enumerate(audit_flags):
            if not isinstance(flag, Mapping):
                faults.append(
                    {
                        "category": "schema",
                        "location": f"audit_flags[{idx}]",
                        "detail": "audit_flags 项必须是对象",
                    }
                )
                continue
            itype = flag.get("issue_type")
            if itype not in AUDIT_ISSUE_TYPES:
                faults.append(
                    {
                        "category": "schema",
                        "location": f"audit_flags[{idx}].issue_type",
                        "detail": f"无效 issue_type {itype!r}",
                    }
                )
            for req_k in ("leg_id", "reason"):
                val = flag.get(req_k)
                if not isinstance(val, str) or not val.strip():
                    faults.append(
                        {
                            "category": "schema",
                            "location": f"audit_flags[{idx}].{req_k}",
                            "detail": f"{req_k} 不能为空",
                        }
                    )

    # 2) Verbatim timestamp + number verification + banned phrases
    allowed_nums = _extract_report_numbers(report_md, ai_input)
    text_items: list[tuple[str, str]] = []
    if isinstance(synthesis, str) and synthesis.strip():
        text_items.append(("synthesis", synthesis))
    if isinstance(hypotheses, list):
        for idx, h in enumerate(hypotheses):
            if isinstance(h, str) and h.strip():
                text_items.append((f"hypotheses[{idx}]", h))

    for loc, txt in text_items:
        for phrase, cat in BANNED_PHRASES:
            if phrase in txt:
                faults.append(
                    {
                        "category": cat,
                        "location": loc,
                        "detail": f"包含禁用表述「{phrase}」",
                    }
                )
        # Check "缩量新高" consistency with top_check.ratio (displayed 2dp precision)
        ratio = top_check.get("ratio")
        if ratio is not None and round(float(ratio), 2) >= 0.50 and "缩量新高" in txt:
            if (
                "不算缩量新高" not in txt
                and "非缩量新高" not in txt
                and "不是缩量新高" not in txt
            ):
                faults.append(
                    {
                        "category": "volume_contradiction",
                        "location": loc,
                        "detail": f"2h 成交比值 {ratio:.2f} >= 0.5，不得写「缩量新高」",
                    }
                )
        # Every timestamp cited by AI must appear verbatim in report_md
        for m_ts in _TS_RE.finditer(txt):
            ts_tok = m_ts.group(0)
            if ts_tok not in report_md:
                faults.append(
                    {
                        "category": "timestamp_mismatch",
                        "location": loc,
                        "detail": f"时间「{ts_tok}」未出现在程序版报告中",
                    }
                )
        # Every number cited by AI must match a number in program report / ai_input
        cleaned = _TS_RE.sub(" ", txt)
        cleaned = _STRUCTURAL_RE.sub(" ", cleaned)
        bad_nums: list[str] = []
        for m_num in _NUM_TOKEN_RE.finditer(cleaned):
            raw_s, unit = m_num.group(1), m_num.group(2) or ""
            try:
                val = float(raw_s)
            except ValueError:
                continue
            if not _num_matches_allowed(val, raw_s, unit, allowed_nums):
                bad_nums.append(f"{raw_s}{unit}")
        if bad_nums:
            faults.append(
                {
                    "category": "number_mismatch",
                    "location": loc,
                    "detail": (
                        "以下数字未出现在程序版报告中：" + ", ".join(bad_nums[:6])
                    ),
                }
            )

    if isinstance(audit_flags, list):
        for idx, flag in enumerate(audit_flags):
            if isinstance(flag, Mapping) and isinstance(flag.get("reason"), str):
                for phrase, cat in BANNED_PHRASES:
                    if phrase in flag["reason"]:
                        faults.append(
                            {
                                "category": cat,
                                "location": f"audit_flags[{idx}].reason",
                                "detail": f"包含禁用表述「{phrase}」",
                            }
                        )

    # 3) Tag vocabulary + deterministic data rules
    tags = ai_output.get("tags")
    if not isinstance(tags, Mapping):
        faults.append(
            {"category": "schema", "location": "tags", "detail": "tags 必须是对象"}
        )
        return faults

    for key, vocab in (
        ("rise_driver", RISE_DRIVER_TAGS),
        ("top_signal", TOP_SIGNAL_TAGS),
        ("fall_driver", FALL_DRIVER_TAGS),
    ):
        vals = tags.get(key)
        if not isinstance(vals, list):
            faults.append(
                {
                    "category": "schema",
                    "location": f"tags.{key}",
                    "detail": f"{key} 必须是数组",
                }
            )
            continue
        if len(vals) > 2:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": f"tags.{key}",
                    "detail": f"{key} 最多选 2 个标签（实际 {len(vals)} 个）",
                }
            )
        for t in vals:
            if t not in vocab:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": f"tags.{key}",
                        "detail": f"无效标签 {t!r}",
                    }
                )
    cp = tags.get("crowd_pattern")
    if cp not in CROWD_PATTERN_TAGS:
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": f"无效 crowd_pattern 标签 {cp!r}",
            }
        )

    # Hard tag rules against structured program report metrics
    rise_ov = overview.get("rise") if isinstance(overview, Mapping) else None
    fall_ov = overview.get("fall") if isinstance(overview, Mapping) else None
    rise_tags = tags.get("rise_driver") or []
    top_tags = tags.get("top_signal") or []
    fall_tags = tags.get("fall_driver") or []

    if isinstance(rise_ov, Mapping):
        rise_delta = _finite(rise_ov.get("delta"))
        rise_vol = float(rise_ov.get("vol") or 0.0)
        rise_has_liq = float(rise_ov.get("liq_ok") or 0.0) > 0.0
        rise_has_book = float(rise_ov.get("book_ok") or 0.0) > 0.0
        rise_sliq_pct = (
            float(rise_ov.get("sliq") or 0.0) / rise_vol * 100.0
            if rise_has_liq and rise_vol > 0
            else 0.0
        )

        if (
            "active_chase_buy" in rise_tags
            and rise_delta is not None
            and rise_delta <= 0
        ):
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.rise_driver",
                    "detail": (
                        f"上涨期合约主动净买 {fmt_signed_money(rise_delta)} <= 0，"
                        "禁止选用 active_chase_buy"
                    ),
                }
            )
        for sq_tag in ("short_squeeze", "hybrid_buy_squeeze"):
            if sq_tag not in rise_tags:
                continue
            if not rise_has_liq:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.rise_driver",
                        "detail": f"上涨期无爆仓数据，禁止选用 {sq_tag}",
                    }
                )
            elif sq_tag == "short_squeeze" and round(rise_sliq_pct, 2) < LIQ_SHOCK_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.rise_driver",
                        "detail": (
                            f"上涨期空爆占成交 {rise_sliq_pct:.2f}% < 1%，"
                            "禁止选用 short_squeeze"
                        ),
                    }
                )
        if "thin_book_spike" in rise_tags and not rise_has_book:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.rise_driver",
                    "detail": "上涨期无盘口深度数据，禁止选用 thin_book_spike",
                }
            )

        if "short_capitulation" in top_tags:
            pre3 = top_check.get("pre_3h") if isinstance(top_check, Mapping) else None
            pre3_liq = isinstance(pre3, Mapping) and float(pre3.get("liq_ok") or 0) > 0
            pre3_pct = (
                float(pre3["sliq"]) / float(pre3["vol"]) * 100.0
                if pre3_liq and float(pre3.get("vol") or 0) > 0
                else 0.0
            )
            if not (rise_has_liq or pre3_liq):
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.top_signal",
                        "detail": "见顶段无爆仓数据，禁止选用 short_capitulation",
                    }
                )
            elif round(max(rise_sliq_pct, pre3_pct), 2) < LIQ_SHOCK_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.top_signal",
                        "detail": (
                            f"见顶段空爆占成交 {max(rise_sliq_pct, pre3_pct):.2f}% "
                            "< 1%，禁止选用 short_capitulation"
                        ),
                    }
                )

        if "long_crowding_exhaustion" in top_tags:
            fr_candidates = [
                float(x)
                for x in (
                    rise_ov.get("fr_max"),
                    top_check.get("fr_top_max")
                    if isinstance(top_check, Mapping)
                    else None,
                    *(leg.get("fr_max") for leg in legs),
                )
                if x is not None and math.isfinite(float(x))
            ]
            max_fr = max(fr_candidates) if fr_candidates else None
            nu_ref = neutral_funding_pct(rise_ov.get("ih1"))
            if max_fr is None or round(max_fr, 4) <= round(nu_ref, 4):
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.top_signal",
                        "detail": (
                            f"最高资金费率 {fmt_fr(max_fr)} 未超过中性值 "
                            f"{fmt_fr(nu_ref)}，禁止选用 long_crowding_exhaustion"
                        ),
                    }
                )

    if isinstance(fall_ov, Mapping):
        fall_vol = float(fall_ov.get("vol") or 0.0)
        fall_has_liq = float(fall_ov.get("liq_ok") or 0.0) > 0.0
        fall_lliq_pct = (
            float(fall_ov.get("lliq") or 0.0) / fall_vol * 100.0
            if fall_has_liq and fall_vol > 0
            else 0.0
        )
        for fl_tag in ("long_liq_cascade", "squeeze_bounce_bleed"):
            if fl_tag not in fall_tags:
                continue
            if not fall_has_liq:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.fall_driver",
                        "detail": f"下跌期无爆仓数据，禁止选用 {fl_tag}",
                    }
                )
            elif (
                fl_tag == "long_liq_cascade" and round(fall_lliq_pct, 2) < LIQ_SHOCK_PCT
            ):
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.fall_driver",
                        "detail": (
                            f"下跌期多爆占成交 {fall_lliq_pct:.2f}% < 1%，"
                            "禁止选用 long_liq_cascade"
                        ),
                    }
                )

    return faults


# ---------------- Read-only DB loader & CLI ----------------


async def _fetch_readonly(
    conn: Any,
    sql: str,
    *args: Any,
) -> list[dict[str, Any]]:
    async with conn.transaction(readonly=True):
        await conn.execute(QUERY_STATEMENT_TIMEOUT_SQL)
        rows = await conn.fetch(sql, *args)
    return [dict(r) for r in rows]


async def _fetchrow_readonly(
    conn: Any,
    sql: str,
    *args: Any,
) -> dict[str, Any] | None:
    async with conn.transaction(readonly=True):
        await conn.execute(QUERY_STATEMENT_TIMEOUT_SQL)
        row = await conn.fetchrow(sql, *args)
    return dict(row) if row is not None else None


async def build_program_report_from_db(
    conn: Any,
    cycle_id: int,
    *,
    now: datetime | None = None,
    library_rows: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Read-only DB loader + pure 5m program report builder for one cycle."""
    as_of = _as_utc(now) if now is not None else datetime.now(UTC)
    cycle = await _fetchrow_readonly(conn, CYCLE_BY_ID_SQL, int(cycle_id))
    if cycle is None:
        raise ValueError(f"Cycle {cycle_id} not found in bn.library_cycles")

    symbol = str(cycle["symbol"])
    start_at = _as_utc(cycle["start_at"])
    win_start = start_at - timedelta(days=7)

    f5_rows = await _fetch_readonly(
        conn, FEATURES_5M_WINDOW_SQL, symbol, win_start, as_of
    )
    meta = await _fetchrow_readonly(conn, SYMBOL_META_SQL, symbol)
    funding_settlements: list[dict[str, Any]] = []
    if meta is not None:
        cap_raw = _finite(meta.get("funding_cap"))
        floor_raw = _finite(meta.get("funding_floor"))
        cap_pct_m = cap_raw * 100.0 if cap_raw is not None else 2.0
        floor_pct_m = floor_raw * 100.0 if floor_raw is not None else -cap_pct_m
        if _effective_cap_floor(cap_pct_m, floor_pct_m)[2]:
            funding_settlements = await _fetch_readonly(
                conn, FUNDING_SETTLEMENTS_SQL, symbol, win_start, as_of
            )
    cohort = (
        list(library_rows)
        if library_rows is not None
        else await _fetch_readonly(conn, LIBRARY_COHORT_SQL)
    )
    return generate_program_report(
        cycle,
        f5_rows,
        symbol_meta=meta,
        library_rows=cohort,
        funding_settlements=funding_settlements,
        now=as_of,
    )


def write_program_report_files(
    result: Mapping[str, Any],
    out_dir: Path | str,
) -> tuple[Path, Path]:
    """Write report_<id>.md and ai_input_<id>.json into out_dir."""
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    cid = int(result["cycle_id"])
    md_path = out_path / f"report_{cid}.md"
    json_path = out_path / f"ai_input_{cid}.json"
    md_path.write_text(str(result["report_md"]), encoding="utf-8")
    json_path.write_text(
        json.dumps(result["ai_input"], ensure_ascii=False, separators=(",", ":"))
        + "\n",
        encoding="utf-8",
    )
    return md_path, json_path


def parse_cycle_id_args(raw_ids: Sequence[str]) -> list[int]:
    ids: list[int] = []
    for token in raw_ids:
        for part in str(token).split(","):
            s = part.strip()
            if s:
                ids.append(int(s))
    return ids


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m backend.library.cycle_program_report",
        description=(
            "Read-only 5m program-written cycle report sample generator "
            "(no AI calls, no DB writes)."
        ),
    )
    parser.add_argument(
        "--cycle-ids",
        nargs="+",
        required=True,
        help="Cycle IDs to render (space- or comma-separated, e.g. 525 516 515)",
    )
    parser.add_argument(
        "--out-dir",
        default="/tmp/program_reports",
        help="Output directory for report_<id>.md and ai_input_<id>.json",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="Optional Postgres DSN (defaults to DATABASE_URL or app settings)",
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    cycle_ids = parse_cycle_id_args(args.cycle_ids)
    dsn = args.dsn or os.environ.get("DATABASE_URL") or get_settings().database_url
    conn = await asyncpg.connect(
        dsn,
        server_settings={
            "application_name": "cycle_program_report",
            "search_path": "bn,public",
            "default_transaction_read_only": "on",
        },
    )
    try:
        cohort = await _fetch_readonly(conn, LIBRARY_COHORT_SQL)
        for cid in cycle_ids:
            res = await build_program_report_from_db(conn, cid, library_rows=cohort)
            md_path, json_path = write_program_report_files(res, args.out_dir)
            print(
                json.dumps(
                    {
                        "cycle_id": cid,
                        "symbol": res["symbol"],
                        "legs": len(res["legs"]),
                        "questions": len(res["questions"]),
                        "report_md": str(md_path),
                        "report_md_bytes": md_path.stat().st_size,
                        "ai_input_json": str(json_path),
                        "ai_input_bytes": json_path.stat().st_size,
                    },
                    ensure_ascii=False,
                )
            )
    finally:
        await conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

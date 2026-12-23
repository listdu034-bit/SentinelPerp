"""Single-source-of-truth rule registry and read model for /library?tab=rules."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from backend.opportunities.cycle_watch import EXCLUDED_SYMBOLS
from backend.opportunities.cycle_watch_read import (
    PAPER_SHORT_MIN_N,
    PAPER_SHORT_REVIEW_DATE,
    read_paper_short_summary,
    read_rockets,
)
from backend.opportunities.slots import X2_REVIEW_DATE, X2_SAMPLE_MIN_N

LIBRARY_RULES_CACHE_KEY = "api:library:cycles:rules:v2"
LIBRARY_RULES_CACHE_TTL = 60

RULES_BANNER = "规则处于前瞻验证期，仅用于特征库结构观察与统计，实盘自动交易未开启"
RULES_BANNER_LIVE_ON = "规则处于前瞻验证期，仅用于特征库结构观察与统计"
SLOT_X2_ARCHIVED_AT = "2026-12-18"
SLOT_X2_ARCHIVE_NOTE = "历史前瞻槽位记录已停用，仅保留实时事件统计"
HINDSIGHT_BADGE = "事后归类 · 仅看结构，非下单依据"
FORWARD_BADGE = "前瞻实测 · 2026-12-16 起"
SAMPLE_INSUFFICIENT_BADGE = "样本不足"
ROCKET_REVIEW_DATE = "2027-02"
FORWARD_MIN_N = 30
RULES_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
LIVE_BOT_TABLE_SQL = "SELECT to_regclass('trade_bot_settings') IS NOT NULL"
LIVE_BOT_ENABLED_SQL = """
SELECT jev_enabled
FROM trade_bot_settings
WHERE exchange = 'okx' AND env = 'live'
"""

DENOMINATORS_SQL = """
SELECT count(*) FILTER (WHERE st_type_basis = 'full') AS st_full,
       count(*) FILTER (WHERE st_type_basis = 'insufficient') AS st_insufficient,
       count(*) FILTER (WHERE st_type_basis IS NULL) AS st_unlabeled,
       count(*) FILTER (WHERE fall_type IS NOT NULL) AS fall_labeled,
       count(*) FILTER (WHERE fall_type IS NULL) AS fall_unlabeled
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND symbol <> ALL($1::text[])
"""

RISE_STATS_SQL = """
SELECT rise_type AS type,
       count(*) AS n,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) AS median_hours_up,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down) AS median_hours_down,
       100.0 * count(*) FILTER (WHERE end_reason = 'round_trip')
           / nullif(count(*), 0) AS round_trip_pct
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND symbol <> ALL($1::text[])
  AND st_type_basis = 'full'
  AND rise_type IS NOT NULL
GROUP BY rise_type
"""

TOP_STATS_SQL = """
SELECT top_type AS type,
       count(*) AS n,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) AS median_hours_up,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down) AS median_hours_down,
       100.0 * count(*) FILTER (WHERE end_reason = 'round_trip')
           / nullif(count(*), 0) AS round_trip_pct
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND symbol <> ALL($1::text[])
  AND st_type_basis = 'full'
  AND top_type IS NOT NULL
GROUP BY top_type
"""

FALL_STATS_SQL = """
SELECT fall_type AS type,
       count(*) AS n,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) AS median_rise_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) AS median_fall_pct,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) AS median_hours_up,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down) AS median_hours_down,
       100.0 * count(*) FILTER (WHERE end_reason = 'round_trip')
           / nullif(count(*), 0) AS round_trip_pct
FROM library_cycles
WHERE direction = 'up'
  AND status = 'complete'
  AND symbol <> ALL($1::text[])
  AND fall_type IS NOT NULL
GROUP BY fall_type
"""

TYPE_EVENTS_FORWARD_SQL = """
SELECT kind,
       type,
       count(*) AS total,
       count(*) FILTER (WHERE filled_at IS NULL) AS pending,
       count(*) FILTER (WHERE NOT censored AND ret_24h IS NOT NULL) AS n_24h,
       avg(ret_24h) FILTER (
           WHERE NOT censored AND ret_24h IS NOT NULL
       ) AS mean_ret_24h,
       count(*) FILTER (WHERE NOT censored AND ret_72h IS NOT NULL) AS n_72h,
       avg(ret_72h) FILTER (
           WHERE NOT censored AND ret_72h IS NOT NULL
       ) AS mean_ret_72h,
       count(*) FILTER (
           WHERE NOT censored AND new_high_72h IS NOT NULL
       ) AS n_new_high_72h,
       avg(CASE WHEN new_high_72h THEN 1.0 ELSE 0.0 END) FILTER (
           WHERE NOT censored AND new_high_72h IS NOT NULL
       ) AS new_high_72h_rate
FROM cycle_type_events
GROUP BY kind, type
"""

SLOT_X2_BY_SOURCE_SQL = """
SELECT rule_sources, x2_exit_reason, x2_net, x2_alt_net, x2_filled_at
FROM pick_slot_events
WHERE direction = 'long'
  AND coalesce(x2_exit_reason, '') <> 'pre_deploy'
"""

RISE_RULES: tuple[dict[str, Any], ...] = (
    {
        "key": "s1_slow",
        "code": "S1",
        "label": "S1 慢逼空",
        "condition": (
            "拉升 > 6h + 资金费负压（均值 < −0.05% 或单小时 ≤ −0.10%）"
            "+ 散户多空比低点 < 1.0 + 币本位 OI ≥ +30% + 空头爆仓 > 多头爆仓"
        ),
        "role_badge": "做多候选 Tier 1",
        "role_tone": "long",
        "role_detail": "同步写入实时涨法与逼空观察统计",
        "forward_kind": "slot_x2",
        "review_date": X2_REVIEW_DATE,
    },
    {
        "key": "s2_rocket",
        "code": "S2",
        "label": "S2 火箭拉升",
        "condition": (
            "拉升 ≤ 6h + 涨幅 ≥ +30% + 空头爆仓 > 多头爆仓"
            "+ 币本位 OI < +15% + 资金费负压或散户转空"
        ),
        "role_badge": "火箭回落纸面空",
        "role_tone": "paper",
        "role_detail": "停顿 3h 后由 rocket_fade 做纸面回落前瞻跟踪",
        "forward_kind": "rocket_fade",
        "review_date": ROCKET_REVIEW_DATE,
    },
    {
        "key": "s3_retail_long",
        "code": "S3",
        "label": "S3 负费率·散户偏多",
        "condition": (
            "资金费负压（均值 < −0.05% 或单小时 ≤ −0.10%）"
            "+ 期间散户多空比始终 ≥ 1.0（非火箭）"
        ),
        "role_badge": "已排除 · 对照",
        "role_tone": "excluded",
        "role_detail": "仅作 S1 慢逼空的纸面负面对照组",
        "forward_kind": "type_event",
        "review_date": X2_REVIEW_DATE,
    },
    {
        "key": "s4_build",
        "code": "S4",
        "label": "S4 加仓拉升",
        "condition": "无负费率挤压 + 拉升 > 6h + 币本位 OI ≥ +15%",
        "role_badge": "做多观察 Tier 2",
        "role_tone": "long",
        "role_detail": "全量记入实时涨法观察统计",
        "forward_kind": "slot_x2",
        "review_date": X2_REVIEW_DATE,
    },
    {
        "key": "s5_other",
        "code": "S5",
        "label": "S5 普通上涨",
        "condition": "完整特征口径下，不满足 S1–S4 的其余上涨周期",
        "role_badge": "兜底 · 非信号",
        "role_tone": "muted",
        "role_detail": "仅作特征库事后结构兜底，不产生实时事件",
        "forward_kind": "none",
        "review_date": None,
    },
)

TOP_RULES: tuple[dict[str, Any], ...] = (
    {
        "key": "t1_blowoff",
        "code": "T1",
        "label": "T1 爆空尖顶",
        "condition": (
            "高点小时成交额 ≥ 3 倍 7 日均量 + 空头爆仓 > 多头爆仓"
            "+ 6h 内收盘或低点跌至 ≤ 0.90 × 高点"
        ),
        "role_badge": "多单离场 + 禁入做多",
        "role_tone": "exit",
        "role_detail": "仅触发已持仓多单离场观察；不进纸面做空",
        "forward_kind": "top_rejected_short",
        "review_date": None,
        "forward_note": "做空回测未通过（仅作多单离场）",
    },
    {
        "key": "t2_post_short",
        "code": "T2",
        "label": "T2 顶后空头拥挤",
        "condition": (
            "高点后 ≥ 3h 且跌破 0.85 × 高点 + 顶后有效资金费 ≥ 30m 且均值 < −0.05%"
            "+ 币本位 OI ≥ −10%"
        ),
        "role_badge": "多单离场 + 纸面空（对照）",
        "role_tone": "paper",
        "role_detail": (
            "触发多单离场与禁入；同步进入纸面做空对照组（E1a + 逼空反抽 E1b）"
        ),
        "forward_kind": "paper_short_t2",
        "review_date": PAPER_SHORT_REVIEW_DATE,
    },
    {
        "key": "t3_platform",
        "code": "T3",
        "label": "T3 平台派发",
        "condition": (
            "高点非放量高潮 + 顶后 ≥ 12h 最低价守住 ≥ 0.90 × 高点"
            "+ 币本位 OI ≤ +10%（破 0.90 × 高点转「T3 平台破位」）"
        ),
        "role_badge": "平台警告 · 破位离场",
        "role_tone": "exit",
        "role_detail": "平台期仅作警告徽章，破位触发多单离场与 1h 禁入；不进纸面做空",
        "forward_kind": "top_rejected_short",
        "review_date": None,
        "forward_note": "做空回测未通过（仅作多单离场）",
    },
    {
        "key": "t4_long_crowd",
        "code": "T4",
        "label": "T4 多头拥挤回落",
        "condition": (
            "高点散户多空比 ≥ 1.2 + 高点资金费 ≥ 0"
            "+ 顶后严格多头爆仓 > 空头爆仓 + 回落至 ≤ 0.95 × 高点"
        ),
        "role_badge": "多单离场 + 做空候选 Tier 1",
        "role_tone": "paper",
        "role_detail": (
            "触发多单离场观察；同步进入纸面做空主轨道（E1a 48h / 限顶 20% 止损）"
        ),
        "forward_kind": "paper_short_t4",
        "review_date": PAPER_SHORT_REVIEW_DATE,
    },
    {
        "key": "t5_other",
        "code": "T5",
        "label": "T5 其他/混合见顶",
        "condition": "完整特征口径下，不满足 T1–T4 的其余见顶结构",
        "role_badge": "兜底 · 非信号",
        "role_tone": "muted",
        "role_detail": "仅作特征库事后结构兜底，不产生实时见顶事件也不作离场或做空依据",
        "forward_kind": "none",
        "review_date": None,
    },
)

FALL_RULES: tuple[dict[str, Any], ...] = (
    {
        "key": "f1_waterfall",
        "code": "F1",
        "label": "F1 一泻到底",
        "condition": "跌幅 ≥ 30% + 下跌用时 ≤ 24h + 期间无 ≥ 8% 反弹",
        "role_badge": "事后形态 · 仅标注",
        "role_tone": "muted",
        "role_detail": "仅在周期完成后用于下跌路径归类，不参与实时决策",
        "forward_kind": "none",
        "review_date": None,
    },
    {
        "key": "f2_stairstep",
        "code": "F2",
        "label": "F2 阶梯阴跌",
        "condition": "跌幅 ≥ 25% +（下跌用时 > 24h 或期间出现非逼空反弹）",
        "role_badge": "事后形态 · 仅标注",
        "role_tone": "muted",
        "role_detail": "仅在周期完成后用于下跌路径归类，不参与实时决策",
        "forward_kind": "none",
        "review_date": None,
    },
    {
        "key": "f3_squeeze_bounce",
        "code": "F3",
        "label": "F3 逼空反抽",
        "condition": (
            "完整特征口径下，下跌途中出现 ≥ 15% 的空头挤压反弹"
            "（空头爆仓 > 多头爆仓且负费率或散户转空）"
        ),
        "role_badge": "事后形态 · 仅标注",
        "role_tone": "muted",
        "role_detail": "仅在周期完成后用于识别下跌途中的轧空反抽风险",
        "forward_kind": "none",
        "review_date": None,
    },
    {
        "key": "f4_sideways",
        "code": "F4",
        "label": "F4 浅跌横盘",
        "condition": "跌幅 < 25% + 下跌用时 ≥ 48h",
        "role_badge": "事后形态 · 仅标注",
        "role_tone": "muted",
        "role_detail": "仅在周期完成后用于下跌路径归类，不参与实时决策",
        "forward_kind": "none",
        "review_date": None,
    },
    {
        "key": "f5_other",
        "code": "F5",
        "label": "F5 快浅回调",
        "condition": "不满足 F1–F4 的短时浅幅回调周期",
        "role_badge": "事后形态 · 仅标注",
        "role_tone": "muted",
        "role_detail": "仅在周期完成后用于下跌路径归类，不参与实时决策",
        "forward_kind": "none",
        "review_date": None,
    },
)


def _float_or_none(value: Any, digits: int | None = None) -> float | None:
    if value is None:
        return None
    val = float(value)
    return round(val, digits) if digits is not None else val


def _mean(values: Sequence[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _parse_sources(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
        return [str(item) for item in parsed] if isinstance(parsed, list) else []
    if isinstance(raw, Sequence):
        return [str(item) for item in raw]
    return []


def summarize_slot_x2_by_source(
    rows: Sequence[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Aggregate post-deploy Slot X2 outcomes per rise source (s1_slow/s4_build)."""
    out: dict[str, dict[str, Any]] = {}
    for source in ("s1_slow", "s4_build"):
        nets: list[float] = []
        excesses: list[float] = []
        pending = 0
        censored = 0
        for row in rows:
            if row.get("x2_exit_reason") == "pre_deploy":
                continue
            if source not in _parse_sources(row.get("rule_sources")):
                continue
            if row.get("x2_filled_at") is None:
                pending += 1
                continue
            reason = row.get("x2_exit_reason")
            net_val = row.get("x2_net")
            if reason == "censored" or net_val is None:
                censored += 1
                continue
            net = float(net_val)
            nets.append(net)
            alt = row.get("x2_alt_net")
            if alt is not None:
                excesses.append(net - float(alt))
        n = len(nets)
        insufficient = n < X2_SAMPLE_MIN_N
        out[source] = {
            "n": n,
            "pending": pending,
            "censored": censored,
            "win_rate": sum(v > 0 for v in nets) / n if n > 0 else None,
            "mean_net": _mean(nets),
            "mean_excess": _mean(excesses),
            "min_n": X2_SAMPLE_MIN_N,
            "sample_insufficient": insufficient,
            "badge": SAMPLE_INSUFFICIENT_BADGE if insufficient else None,
            "review_date": X2_REVIEW_DATE,
            "archived": True,
            "archived_at": SLOT_X2_ARCHIVED_AT,
        }
    return out


def _format_hindsight(
    row: Mapping[str, Any] | None, denominator: int
) -> dict[str, Any]:
    n = int(row["n"]) if row is not None and row.get("n") is not None else 0
    share_pct = round(100.0 * n / denominator, 1) if denominator > 0 else None
    return {
        "n": n,
        "share_pct": share_pct,
        "median_rise_pct": _float_or_none(
            row.get("median_rise_pct") if row else None, 1
        ),
        "median_fall_pct": _float_or_none(
            row.get("median_fall_pct") if row else None, 1
        ),
        "median_hours_up": _float_or_none(
            row.get("median_hours_up") if row else None, 1
        ),
        "median_hours_down": _float_or_none(
            row.get("median_hours_down") if row else None, 1
        ),
        "round_trip_pct": _float_or_none(row.get("round_trip_pct") if row else None, 1),
    }


def _format_type_events(row: Mapping[str, Any] | None) -> dict[str, Any]:
    if row is None:
        return {
            "total": 0,
            "pending": 0,
            "n_24h": 0,
            "mean_ret_24h": None,
            "n_72h": 0,
            "mean_ret_72h": None,
            "n_new_high_72h": 0,
            "new_high_72h_rate": None,
            "sample_insufficient": True,
        }
    n_24h = int(row.get("n_24h") or 0)
    n_72h = int(row.get("n_72h") or 0)
    n_nh = int(row.get("n_new_high_72h") or 0)
    return {
        "total": int(row.get("total") or 0),
        "pending": int(row.get("pending") or 0),
        "n_24h": n_24h,
        "mean_ret_24h": _float_or_none(row.get("mean_ret_24h")),
        "n_72h": n_72h,
        "mean_ret_72h": _float_or_none(row.get("mean_ret_72h")),
        "n_new_high_72h": n_nh,
        "new_high_72h_rate": _float_or_none(row.get("new_high_72h_rate")),
        "sample_insufficient": max(n_24h, n_72h, n_nh) < FORWARD_MIN_N,
    }


def _build_forward_block(
    spec: Mapping[str, Any],
    *,
    kind: str,
    type_events_map: Mapping[tuple[str, str], Mapping[str, Any]],
    slot_x2_map: Mapping[str, dict[str, Any]],
    paper_short_groups: Mapping[str, dict[str, Any]],
    rocket_tally: dict[str, Any],
) -> dict[str, Any]:
    fwd_kind = spec["forward_kind"]
    key = spec["key"]
    te = _format_type_events(type_events_map.get((kind, key)))

    if fwd_kind == "none":
        return {
            "kind": "none",
            "available": False,
            "review_date": None,
            "min_n": FORWARD_MIN_N,
            "sample_insufficient": False,
            "note": "仅作事后结构归类，无前瞻下单轨道",
        }

    if fwd_kind == "slot_x2":
        x2 = slot_x2_map[key]
        return {
            "kind": "slot_x2",
            "available": True,
            "archived": True,
            "archived_at": SLOT_X2_ARCHIVED_AT,
            "review_date": x2["review_date"],
            "min_n": x2["min_n"],
            "sample_insufficient": x2["sample_insufficient"],
            "slot_x2": x2,
            "type_events": te,
            "note": SLOT_X2_ARCHIVE_NOTE,
        }

    if fwd_kind == "rocket_fade":
        scored = int(rocket_tally.get("scored") or 0)
        return {
            "kind": "rocket_fade",
            "available": True,
            "review_date": ROCKET_REVIEW_DATE,
            "min_n": FORWARD_MIN_N,
            "sample_insufficient": scored < FORWARD_MIN_N,
            "rocket": rocket_tally,
            "type_events": te,
            "note": None,
        }

    if fwd_kind == "type_event":
        return {
            "kind": "type_event",
            "available": True,
            "review_date": spec["review_date"],
            "min_n": FORWARD_MIN_N,
            "sample_insufficient": te["n_24h"] < FORWARD_MIN_N,
            "type_events": te,
            "note": "仅作实时事件对照跟踪",
        }

    if fwd_kind == "paper_short_t4":
        grp = paper_short_groups["t4"]
        return {
            "kind": "paper_short",
            "available": True,
            "review_date": PAPER_SHORT_REVIEW_DATE,
            "min_n": PAPER_SHORT_MIN_N,
            "sample_insufficient": grp["sample_insufficient"],
            "paper_short": [grp],
            "type_events": te,
            "note": None,
        }

    if fwd_kind == "paper_short_t2":
        g_e1a = paper_short_groups["t2_e1a"]
        g_e1b = paper_short_groups["t2_e1b"]
        return {
            "kind": "paper_short",
            "available": True,
            "review_date": PAPER_SHORT_REVIEW_DATE,
            "min_n": PAPER_SHORT_MIN_N,
            "sample_insufficient": (
                g_e1a["sample_insufficient"] and g_e1b["sample_insufficient"]
            ),
            "paper_short": [g_e1a, g_e1b],
            "type_events": te,
            "note": None,
        }

    # top_rejected_short (T1 / T3)
    return {
        "kind": "top_rejected_short",
        "available": True,
        "review_date": None,
        "min_n": FORWARD_MIN_N,
        "sample_insufficient": max(te["n_24h"], te["n_new_high_72h"]) < FORWARD_MIN_N,
        "type_events": te,
        "note": spec.get("forward_note") or "做空回测未通过（仅作多单离场）",
    }


def build_rules_payload(
    *,
    denominators_row: Mapping[str, Any] | None,
    rise_stats_rows: Sequence[Mapping[str, Any]],
    top_stats_rows: Sequence[Mapping[str, Any]],
    fall_stats_rows: Sequence[Mapping[str, Any]],
    type_event_rows: Sequence[Mapping[str, Any]],
    slot_x2_rows: Sequence[Mapping[str, Any]],
    paper_short_summary: Any,
    rocket_tally: Any,
    as_of: datetime,
    live_auto_enabled: bool = False,
) -> dict[str, Any]:
    """Assemble the /api/library/cycles/rules JSON-serializable payload."""
    den = denominators_row or {}
    st_full = int(den.get("st_full") or 0)
    st_insufficient = int(den.get("st_insufficient") or 0)
    st_unlabeled = int(den.get("st_unlabeled") or 0)
    fall_labeled = int(den.get("fall_labeled") or 0)
    fall_unlabeled = int(den.get("fall_unlabeled") or 0)

    rise_by_type = {row["type"]: row for row in rise_stats_rows}
    top_by_type = {row["type"]: row for row in top_stats_rows}
    fall_by_type = {row["type"]: row for row in fall_stats_rows}
    te_map = {(row["kind"], row["type"]): row for row in type_event_rows}
    slot_x2_map = summarize_slot_x2_by_source(slot_x2_rows)

    paper_groups = {
        group.key: group.model_dump(mode="json") for group in paper_short_summary.groups
    }
    rocket_dict = rocket_tally.model_dump(mode="json")

    def build_cards(
        specs: tuple[dict[str, Any], ...],
        *,
        kind: str,
        filter_param: str,
        stats_map: Mapping[str, Mapping[str, Any]],
        denom: int,
    ) -> list[dict[str, Any]]:
        cards: list[dict[str, Any]] = []
        for spec in specs:
            key = spec["key"]
            cards.append(
                {
                    "key": key,
                    "code": spec["code"],
                    "label": spec["label"],
                    "condition": spec["condition"],
                    "role_badge": spec["role_badge"],
                    "role_tone": spec["role_tone"],
                    "role_detail": spec["role_detail"],
                    "filter_param": filter_param,
                    "filter_value": key,
                    "hindsight": _format_hindsight(stats_map.get(key), denom),
                    "forward": _build_forward_block(
                        spec,
                        kind=kind,
                        type_events_map=te_map,
                        slot_x2_map=slot_x2_map,
                        paper_short_groups=paper_groups,
                        rocket_tally=rocket_dict,
                    ),
                }
            )
        return cards

    return {
        "as_of": as_of.isoformat(),
        "banner": RULES_BANNER_LIVE_ON if live_auto_enabled else RULES_BANNER,
        "live_auto_enabled": live_auto_enabled,
        "badges": {
            "hindsight": HINDSIGHT_BADGE,
            "forward": FORWARD_BADGE,
            "sample_insufficient": SAMPLE_INSUFFICIENT_BADGE,
        },
        "denominators": {
            "st_full": st_full,
            "st_insufficient": st_insufficient,
            "st_unlabeled": st_unlabeled,
            "fall_labeled": fall_labeled,
            "fall_unlabeled": fall_unlabeled,
            "excludes_majors": True,
            "excluded_symbols": list(EXCLUDED_SYMBOLS),
        },
        "sections": [
            {
                "id": "rise",
                "title": "涨法 · S1–S5",
                "subtitle": (
                    "拉升段（起点 → 最高点）特征归类；优先级 S2 > S1 > S3 > S4 > S5"
                ),
                "filter_param": "rise_type",
                "denominator": st_full,
                "excluded_insufficient": st_insufficient,
                "rules": build_cards(
                    RISE_RULES,
                    kind="rise",
                    filter_param="rise_type",
                    stats_map=rise_by_type,
                    denom=st_full,
                ),
            },
            {
                "id": "top",
                "title": "见顶 · T1–T5",
                "subtitle": "高点与顶后 24h 特征归类；优先级 T1 > T2 > T3 > T4 > T5",
                "filter_param": "top_type",
                "denominator": st_full,
                "excluded_insufficient": st_insufficient,
                "rules": build_cards(
                    TOP_RULES,
                    kind="top",
                    filter_param="top_type",
                    stats_map=top_by_type,
                    denom=st_full,
                ),
            },
            {
                "id": "fall",
                "title": "下跌 · F1–F5",
                "subtitle": "下跌段（最高点 → 周期低点）事后路径形态归类",
                "filter_param": "fall_type",
                "denominator": fall_labeled,
                "excluded_insufficient": fall_unlabeled,
                "rules": build_cards(
                    FALL_RULES,
                    kind="fall",
                    filter_param="fall_type",
                    stats_map=fall_by_type,
                    denom=fall_labeled,
                ),
            },
        ],
    }


async def _read_live_auto_enabled(db: Any) -> bool:
    """Read OKX live auto-bot state, failing soft to False if table is absent."""
    try:
        if not await db.fetchval(LIVE_BOT_TABLE_SQL):
            return False
        live_row = await db.fetchrow(LIVE_BOT_ENABLED_SQL)
    except Exception:
        return False
    return bool(live_row and dict(live_row).get("jev_enabled"))


_BINANCE_NOT_USER_FLAGGED_SQL = """
  AND NOT EXISTS (
      SELECT 1 FROM library_cycle_feedback f
      WHERE f.cycle_id = library_cycles.id
        AND f.source = 'user'
        AND f.resolved_at IS NULL
  )"""


def _with_binance_feedback_filter(sql: str, *, venue: str) -> str:
    if venue != "binance":
        return sql
    if "GROUP BY" in sql:
        head, tail = sql.split("GROUP BY", 1)
        return f"{head.rstrip()}{_BINANCE_NOT_USER_FLAGGED_SQL}\nGROUP BY{tail}"
    return f"{sql.rstrip()}{_BINANCE_NOT_USER_FLAGGED_SQL}\n"


async def read_library_rules(
    db: Any, *, now: datetime | None = None, venue: str = "okx"
) -> dict[str, Any]:
    """Read hindsight library stats and live forward evidence (4s readonly tx)."""
    as_of = now or datetime.now(timezone.utc)
    excluded = list(EXCLUDED_SYMBOLS)
    async with db.transaction(readonly=True):
        await db.execute(RULES_TIMEOUT_SQL)
        denominators_row = await db.fetchrow(
            _with_binance_feedback_filter(DENOMINATORS_SQL, venue=venue), excluded
        )
        rise_stats = await db.fetch(
            _with_binance_feedback_filter(RISE_STATS_SQL, venue=venue), excluded
        )
        top_stats = await db.fetch(
            _with_binance_feedback_filter(TOP_STATS_SQL, venue=venue), excluded
        )
        fall_stats = await db.fetch(
            _with_binance_feedback_filter(FALL_STATS_SQL, venue=venue), excluded
        )
        type_events = await db.fetch(TYPE_EVENTS_FORWARD_SQL)
        # pick_slot_events stays removed; skip slot_x2 query.
        slot_x2_rows: list[Any] = []
        live_auto_enabled = await _read_live_auto_enabled(db)
        paper_short_summary = await read_paper_short_summary(db)
        _rockets, rocket_tally, _blocked = await read_rockets(db, as_of)
    return build_rules_payload(
        denominators_row=dict(denominators_row) if denominators_row else None,
        rise_stats_rows=[dict(r) for r in rise_stats],
        top_stats_rows=[dict(r) for r in top_stats],
        fall_stats_rows=[dict(r) for r in fall_stats],
        type_event_rows=[dict(r) for r in type_events],
        slot_x2_rows=[dict(r) for r in slot_x2_rows],
        paper_short_summary=paper_short_summary,
        rocket_tally=rocket_tally,
        as_of=as_of,
        live_auto_enabled=live_auto_enabled,
    )

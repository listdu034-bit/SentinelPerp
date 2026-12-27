"""Read model for /library?tab=rules (formal Binance long rules R1, R2, R3)."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

LIBRARY_RULES_CACHE_KEY = "api:library:cycles:rules:v4"
LIBRARY_RULES_CACHE_TTL = 60

FORWARD_BADGE = "前瞻实测 · 2026-12-24 起"
R3_FORWARD_BADGE = "前瞻实测 · 2026-12-27 起"
SAMPLE_INSUFFICIENT_BADGE = "样本不足"
REVIEW_DATE = "2027-01-25"
R3_REVIEW_DATE = "2027-02-10"
R1_MIN_N = 30
R2_MIN_N = 25
R3_MIN_N = 40

RULES_TIMEOUT_SQL = "SET LOCAL statement_timeout = '4s'"
RULE_EVENTS_TABLE_SQL = "SELECT to_regclass('shadow_signal_events') IS NOT NULL"
LIVE_PRICE_LOOKBACK = timedelta(minutes=30)

RULE_SUMMARY_SQL = """
SELECT
    signal,
    signal_group,
    count(*)::int AS trigger_count,
    count(DISTINCT symbol)::int AS coins,
    count(DISTINCT (t AT TIME ZONE 'UTC')::date)::int AS days,
    count(*) FILTER (WHERE outcome_done_at IS NULL)::int AS pending,
    count(*) FILTER (WHERE coalesce(tot24h, p24h) IS NOT NULL)::int AS n_24h,
    avg(coalesce(tot24h, p24h)) AS mean_24h,
    count(*) FILTER (WHERE coalesce(tot48h, p48h) IS NOT NULL)::int AS n_48h,
    avg(coalesce(tot48h, p48h)) AS mean_48h,
    count(*) FILTER (WHERE coalesce(tot72h, p72h) IS NOT NULL)::int AS n_72h,
    avg(coalesce(tot72h, p72h)) AS mean_72h,
    count(*) FILTER (WHERE dn10_48h IS NOT NULL)::int AS n_dn10,
    avg(CASE WHEN dn10_48h THEN 1.0 ELSE 0.0 END)
        FILTER (WHERE dn10_48h IS NOT NULL) AS dn10_48h_rate,
    avg(CASE WHEN missed_up10_48h THEN 1.0 ELSE 0.0 END)
        FILTER (WHERE missed_up10_48h IS NOT NULL) AS missed_up10_48h_rate,
    avg(tot48h) FILTER (WHERE tot48h IS NOT NULL) AS mean_tot48h,
    avg(exit_now_tot) FILTER (WHERE exit_now_tot IS NOT NULL) AS mean_exit_now_tot,
    avg(exit_trail8_tot)
        FILTER (WHERE exit_trail8_tot IS NOT NULL) AS mean_exit_trail8_tot,
    avg(exit_trail15_tot)
        FILTER (WHERE exit_trail15_tot IS NOT NULL) AS mean_exit_trail15_tot,
    count(*) FILTER (
        WHERE (snapshot->>'version_a')::boolean IS TRUE
    )::int AS version_a_count,
    count(*) FILTER (
        WHERE coalesce((snapshot->>'version_a')::boolean, FALSE) IS FALSE
    )::int AS version_b_count
FROM shadow_signal_events
WHERE (
    (signal = 'A' AND side = 1 AND signal_group IN ('short_keg', 'normal'))
    OR (signal = 'B' AND signal_group IN ('crowded', 'control'))
    OR (signal = 'C' AND side = 1 AND signal_group = 'premium_flip')
)
GROUP BY signal, signal_group
"""

R1_PAIRED_SUMMARY_SQL = """
SELECT
    count(*) FILTER (WHERE paired_done_at IS NOT NULL)::int AS closed_n,
    count(*) FILTER (WHERE paired_done_at IS NULL)::int AS open_n,
    avg(CASE WHEN paired_net > 0 THEN 1.0 ELSE 0.0 END)
        FILTER (WHERE paired_done_at IS NOT NULL AND paired_net IS NOT NULL)
        AS win_rate,
    avg(paired_ret) FILTER (WHERE paired_done_at IS NOT NULL) AS mean_ret,
    avg(paired_carry) FILTER (WHERE paired_done_at IS NOT NULL) AS mean_carry,
    avg(paired_net) FILTER (WHERE paired_done_at IS NOT NULL) AS mean_net,
    avg(paired_hold_minutes / 60.0)
        FILTER (WHERE paired_done_at IS NOT NULL) AS mean_hold_hours,
    count(*) FILTER (WHERE paired_exit_reason = 'r2_exit')::int AS exit_r2,
    count(*) FILTER (WHERE paired_exit_reason = 'trail15')::int AS exit_trail15,
    count(*) FILTER (WHERE paired_exit_reason = 'timeout_72h')::int AS exit_timeout
FROM shadow_signal_events
WHERE signal = 'A'
  AND signal_group = 'short_keg'
  AND side = 1
"""

RECENT_R1_TRIGGERS_SQL = """
SELECT symbol, t, price_c, entry_price, p24h, p48h, p72h,
       paired_entry_price, paired_exit_reason, paired_hold_minutes,
       paired_ret, paired_carry, paired_net, paired_done_at
FROM shadow_signal_events
WHERE signal = 'A'
  AND signal_group = 'short_keg'
  AND side = 1
ORDER BY t DESC, id DESC
LIMIT 10
"""

RECENT_R2_TRIGGERS_SQL = """
SELECT symbol, t, price_c, entry_price, p24h, p48h, p72h, tot48h,
       dn10_48h, outcome_done_at
FROM shadow_signal_events
WHERE signal = 'B'
  AND signal_group = 'crowded'
ORDER BY t DESC, id DESC
LIMIT 10
"""

RECENT_R3_TRIGGERS_SQL = """
SELECT symbol, t, price_c, snapshot
FROM shadow_signal_events
WHERE signal = 'C'
  AND signal_group = 'premium_flip'
  AND side = 1
ORDER BY t DESC, id DESC
LIMIT 10
"""

LATEST_PRICES_SQL = """
SELECT DISTINCT ON (symbol) symbol, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2::timestamptz
  AND time <= $3::timestamptz
  AND price_close > 0
  AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""

R1_SPEC: Mapping[str, Any] = {
    "key": "r1_short_keg_ignition",
    "code": "R1",
    "label": "R1 空头拥挤点火",
    "role_badge": "做多进场",
    "role_tone": "long",
    "condition": (
        "15 分钟涨幅首次 ≥ +3%，且起涨前 15 分钟处于空头拥挤"
        "（小时资金费 < −0.5 bps/h + 散户多空比 7 日分位 ≤ 20% + 24h 币本位 OI > +3%）"
    ),
    "role_detail": (
        "每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；"
        "每笔 R1 自动配对 1 笔纸面多单（t+2m 开盘入场，"
        "先到 R2 下一分钟开盘 / 15% 移动止损 / 72h 离场）"
    ),
    "pass_rule": (
        "2027-01-25 复查：n ≥ 30、≥ 15 币、≥ 10 天；纯价格毛收益 > 0；"
        "含资金费扣费净收益跑赢同日普通拉升对照（95% 按日自助法 CI > 0）"
    ),
    "min_n": R1_MIN_N,
    "control_label": "普通拉升对照",
}

R2_SPEC: Mapping[str, Any] = {
    "key": "r2_squeeze_exhaustion",
    "code": "R2",
    "label": "R2 高位杀空结束",
    "role_badge": "做多离场 / 别追高",
    "role_tone": "exit",
    "condition": (
        "30 日价格分位 ≥ 85% + 7 日涨幅 > +30% "
        "+ 散户多空比 7 日分位 ≤ 20% + 小时资金费 < 0"
    ),
    "role_detail": (
        "每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表）；"
        "触发时提示高位不追高，并作为已持仓多单及 R1 配对多单的离场信号"
    ),
    "pass_rule": (
        "2027-01-25 复查：n ≥ 25、≥ 15 币、≥ 10 天；48h 多头总收益（含资金费）"
        "低于对照组 ≤ −5 pp 且 95% CI 上界 < 0、绝对 48h < −3%、48h 跌 10% 率 ≥ 65%；"
        "仅当立即离场或 8% 移动止损 CI > 0 跑赢 15% 移动止损时启用主动离场"
    ),
    "min_n": R2_MIN_N,
    "control_label": "高位非拥挤对照",
}

R3_SPEC: Mapping[str, Any] = {
    "key": "r3_premium_flip",
    "code": "R3",
    "label": "R3 上涨中散户转空+新空单（溢价）",
    "role_badge": "做多记录 · 仅观察",
    "role_tone": "r3",
    "condition": (
        "15 分钟收盘较近 6 小时最低点（至少 1 小时前）涨幅 ≥ +10%，"
        "期间散户多空比下降 ≥ 15% 且币本位持仓量上升 ≥ +3%，"
        "同时当前资金费 > 0 且合约溢价（基差 > 0）"
    ),
    "role_detail": (
        "每币 24h 最多触发 1 次（排除 BTC / ETH 与观察列表，按突破起算冷却）；"
        "不设成交额门槛，按 24h 成交额 ≥ $2M 标记 A版 / B版"
    ),
    "note": "离场：动态离场设计中，暂只记录",
    "pass_rule": (
        "2027-02-10 复查（上线后 45 天）：n ≥ 40；同步对比 A版（24h 成交额 ≥ $2M）"
        "与 B版（不限成交额），动态离场方案另行设计"
    ),
    "min_n": R3_MIN_N,
    "forward_badge": R3_FORWARD_BADGE,
    "review_date": R3_REVIEW_DATE,
    "control_label": None,
}


def _finite(value: Any, digits: int | None = None) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, digits) if digits is not None else num


def _iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.astimezone(timezone.utc).isoformat()


def _horizon_bucket(
    main_row: Mapping[str, Any] | None,
    ctrl_row: Mapping[str, Any] | None,
    suffix: str,
) -> dict[str, Any]:
    n_key = f"n_{suffix}"
    mean_key = f"mean_{suffix}"
    n_val = int(main_row.get(n_key) or 0) if main_row else 0
    mean_val = _finite(main_row.get(mean_key)) if main_row else None
    ctrl_n = int(ctrl_row.get(n_key) or 0) if ctrl_row else 0
    ctrl_mean = _finite(ctrl_row.get(mean_key)) if ctrl_row else None
    diff = (
        (mean_val - ctrl_mean)
        if (mean_val is not None and ctrl_mean is not None)
        else None
    )
    return {
        "n": n_val,
        "mean_ret": mean_val,
        "control_n": ctrl_n,
        "control_mean_ret": ctrl_mean,
        "diff": diff,
    }


def _live_return(
    row: Mapping[str, Any],
    live_prices: Mapping[str, float],
    *,
    prefer_paired_entry: bool = False,
) -> float | None:
    cur = live_prices.get(str(row["symbol"]))
    if cur is None or cur <= 0:
        return None
    candidates = (
        (row.get("paired_entry_price"), row.get("entry_price"), row.get("price_c"))
        if prefer_paired_entry
        else (row.get("entry_price"), row.get("price_c"))
    )
    for raw_base in candidates:
        base = _finite(raw_base)
        if base is not None and base > 0:
            return cur / base - 1.0
    return None


def _format_r1_recent(
    rows: Sequence[Mapping[str, Any]],
    live_prices: Mapping[str, float],
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for row in rows:
        done = row.get("paired_done_at") is not None
        if done:
            status = "closed"
            outcome_ret = _finite(row.get("paired_net"))
            if outcome_ret is None:
                outcome_ret = _finite(row.get("paired_ret"))
            hold_mins = row.get("paired_hold_minutes")
            hold_hours = (
                round(float(hold_mins) / 60.0, 1) if hold_mins is not None else None
            )
        else:
            status = "open" if row.get("paired_entry_price") is not None else "pending"
            outcome_ret = _live_return(row, live_prices, prefer_paired_entry=True)
            if outcome_ret is None:
                outcome_ret = _finite(row.get("p24h"))
            hold_hours = None
        items.append(
            {
                "symbol": str(row["symbol"]),
                "t": _iso(row["t"]),
                "status": status,
                "exit_reason": row.get("paired_exit_reason"),
                "outcome_ret": outcome_ret,
                "hold_hours": hold_hours,
                "dn10_48h": None,
                "p24h": _finite(row.get("p24h")),
                "p48h": _finite(row.get("p48h")),
                "p72h": _finite(row.get("p72h")),
            }
        )
    return items


def _format_r2_recent(
    rows: Sequence[Mapping[str, Any]],
    live_prices: Mapping[str, float],
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for row in rows:
        done = row.get("outcome_done_at") is not None
        if done:
            status = "closed"
            outcome_ret = _finite(row.get("tot48h"))
            if outcome_ret is None:
                outcome_ret = _finite(row.get("p48h"))
        else:
            status = "pending"
            outcome_ret = _live_return(row, live_prices)
        items.append(
            {
                "symbol": str(row["symbol"]),
                "t": _iso(row["t"]),
                "status": status,
                "exit_reason": None,
                "outcome_ret": outcome_ret,
                "hold_hours": None,
                "dn10_48h": (
                    bool(row["dn10_48h"]) if row.get("dn10_48h") is not None else None
                ),
                "p24h": _finite(row.get("p24h")),
                "p48h": _finite(row.get("p48h")),
                "p72h": _finite(row.get("p72h")),
            }
        )
    return items


def _parse_snapshot_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    return {}


def _format_r3_recent(
    rows: Sequence[Mapping[str, Any]],
    live_prices: Mapping[str, float],
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for row in rows:
        snap = _parse_snapshot_dict(row.get("snapshot"))
        raw_va = snap.get("version_a")
        version_a = bool(raw_va) if isinstance(raw_va, bool) else None
        items.append(
            {
                "symbol": str(row["symbol"]),
                "t": _iso(row["t"]),
                "status": "pending",
                "exit_reason": None,
                "outcome_ret": _live_return(row, live_prices),
                "hold_hours": None,
                "dn10_48h": None,
                "p24h": None,
                "p48h": None,
                "p72h": None,
                "version_a": version_a,
            }
        )
    return items


def build_rules_payload(
    *,
    summary_rows: Sequence[Mapping[str, Any]],
    paired_row: Mapping[str, Any] | None,
    r1_recent_rows: Sequence[Mapping[str, Any]],
    r2_recent_rows: Sequence[Mapping[str, Any]],
    r3_recent_rows: Sequence[Mapping[str, Any]] = (),
    live_prices: Mapping[str, float] | None = None,
    as_of: datetime,
) -> dict[str, Any]:
    """Assemble the /api/library/cycles/rules JSON payload with R1, R2, and R3."""
    prices = live_prices or {}
    by_key = {(str(r["signal"]), str(r["signal_group"])): r for r in summary_rows}

    r1_row = by_key.get(("A", "short_keg"))
    r1_ctrl = by_key.get(("A", "normal"))
    r2_row = by_key.get(("B", "crowded"))
    r2_ctrl = by_key.get(("B", "control"))
    r3_row = by_key.get(("C", "premium_flip"))

    r1_count = int(r1_row["trigger_count"]) if r1_row else 0
    r1_insufficient = r1_count < R1_MIN_N

    pr = paired_row or {}
    r1_paired = {
        "n": int(pr.get("closed_n") or 0),
        "open": int(pr.get("open_n") or 0),
        "win_rate": _finite(pr.get("win_rate")),
        "mean_ret": _finite(pr.get("mean_ret")),
        "mean_carry": _finite(pr.get("mean_carry")),
        "mean_net": _finite(pr.get("mean_net")),
        "mean_hold_hours": _finite(pr.get("mean_hold_hours"), 1),
        "exit_reasons": {
            "r2_exit": int(pr.get("exit_r2") or 0),
            "trail15": int(pr.get("exit_trail15") or 0),
            "timeout_72h": int(pr.get("exit_timeout") or 0),
        },
    }

    r1_card = {
        "key": R1_SPEC["key"],
        "code": R1_SPEC["code"],
        "label": R1_SPEC["label"],
        "role_badge": R1_SPEC["role_badge"],
        "role_tone": R1_SPEC["role_tone"],
        "condition": R1_SPEC["condition"],
        "role_detail": R1_SPEC["role_detail"],
        "pass_rule": R1_SPEC["pass_rule"],
        "forward_badge": FORWARD_BADGE,
        "review_date": REVIEW_DATE,
        "min_n": R1_MIN_N,
        "sample_insufficient": r1_insufficient,
        "sample_badge": SAMPLE_INSUFFICIENT_BADGE if r1_insufficient else None,
        "triggers": {
            "count": r1_count,
            "coins": int(r1_row["coins"]) if r1_row else 0,
            "days": int(r1_row["days"]) if r1_row else 0,
            "pending": int(r1_row["pending"]) if r1_row else 0,
        },
        "horizon_vs_control": {
            "control_label": R1_SPEC["control_label"],
            "h24": _horizon_bucket(r1_row, r1_ctrl, "24h"),
            "h48": _horizon_bucket(r1_row, r1_ctrl, "48h"),
            "h72": _horizon_bucket(r1_row, r1_ctrl, "72h"),
        },
        "paired_trade": r1_paired,
        "exit_metrics": None,
        "recent_triggers": _format_r1_recent(r1_recent_rows, prices),
    }

    r2_count = int(r2_row["trigger_count"]) if r2_row else 0
    r2_insufficient = r2_count < R2_MIN_N
    r2_exit_metrics = {
        "n_48h": int(r2_row["n_dn10"]) if r2_row else 0,
        "dn10_48h_rate": _finite(r2_row.get("dn10_48h_rate")) if r2_row else None,
        "missed_up10_48h_rate": (
            _finite(r2_row.get("missed_up10_48h_rate")) if r2_row else None
        ),
        "mean_tot48h": _finite(r2_row.get("mean_tot48h")) if r2_row else None,
        "control_mean_tot48h": (
            _finite(r2_ctrl.get("mean_tot48h")) if r2_ctrl else None
        ),
        "exit_now_tot": _finite(r2_row.get("mean_exit_now_tot")) if r2_row else None,
        "exit_trail8_tot": (
            _finite(r2_row.get("mean_exit_trail8_tot")) if r2_row else None
        ),
        "exit_trail15_tot": (
            _finite(r2_row.get("mean_exit_trail15_tot")) if r2_row else None
        ),
    }

    r2_card = {
        "key": R2_SPEC["key"],
        "code": R2_SPEC["code"],
        "label": R2_SPEC["label"],
        "role_badge": R2_SPEC["role_badge"],
        "role_tone": R2_SPEC["role_tone"],
        "condition": R2_SPEC["condition"],
        "role_detail": R2_SPEC["role_detail"],
        "pass_rule": R2_SPEC["pass_rule"],
        "forward_badge": FORWARD_BADGE,
        "review_date": REVIEW_DATE,
        "min_n": R2_MIN_N,
        "sample_insufficient": r2_insufficient,
        "sample_badge": SAMPLE_INSUFFICIENT_BADGE if r2_insufficient else None,
        "triggers": {
            "count": r2_count,
            "coins": int(r2_row["coins"]) if r2_row else 0,
            "days": int(r2_row["days"]) if r2_row else 0,
            "pending": int(r2_row["pending"]) if r2_row else 0,
        },
        "horizon_vs_control": {
            "control_label": R2_SPEC["control_label"],
            "h24": _horizon_bucket(r2_row, r2_ctrl, "24h"),
            "h48": _horizon_bucket(r2_row, r2_ctrl, "48h"),
            "h72": _horizon_bucket(r2_row, r2_ctrl, "72h"),
        },
        "paired_trade": None,
        "exit_metrics": r2_exit_metrics,
        "recent_triggers": _format_r2_recent(r2_recent_rows, prices),
    }

    r3_count = int(r3_row["trigger_count"]) if r3_row else 0
    r3_insufficient = r3_count < R3_MIN_N
    r3_card = {
        "key": R3_SPEC["key"],
        "code": R3_SPEC["code"],
        "label": R3_SPEC["label"],
        "role_badge": R3_SPEC["role_badge"],
        "role_tone": R3_SPEC["role_tone"],
        "condition": R3_SPEC["condition"],
        "role_detail": R3_SPEC["role_detail"],
        "note": R3_SPEC["note"],
        "pass_rule": R3_SPEC["pass_rule"],
        "forward_badge": R3_SPEC["forward_badge"],
        "review_date": R3_SPEC["review_date"],
        "min_n": R3_MIN_N,
        "sample_insufficient": r3_insufficient,
        "sample_badge": SAMPLE_INSUFFICIENT_BADGE if r3_insufficient else None,
        "triggers": {
            "count": r3_count,
            "coins": int(r3_row["coins"]) if r3_row else 0,
            "days": int(r3_row["days"]) if r3_row else 0,
            "pending": r3_count,
        },
        "version_counts": {
            "a": int(r3_row.get("version_a_count") or 0) if r3_row else 0,
            "b": int(r3_row.get("version_b_count") or 0) if r3_row else 0,
        },
        "horizon_vs_control": None,
        "paired_trade": None,
        "exit_metrics": None,
        "recent_triggers": _format_r3_recent(r3_recent_rows, prices),
    }

    return {
        "as_of": as_of.isoformat(),
        "badges": {
            "forward": FORWARD_BADGE,
            "sample_insufficient": SAMPLE_INSUFFICIENT_BADGE,
        },
        "review_date": REVIEW_DATE,
        "rules": [r1_card, r2_card, r3_card],
    }


async def read_library_rules(
    db: Any, *, now: datetime | None = None, venue: str = "okx"
) -> dict[str, Any]:
    """Read live R1 / R2 / R3 rule evidence from shadow_signal_events (4s readonly)."""
    del venue
    as_of = now or datetime.now(timezone.utc)
    async with db.transaction(readonly=True):
        await db.execute(RULES_TIMEOUT_SQL)
        has_table = await db.fetchval(RULE_EVENTS_TABLE_SQL)
        if not has_table:
            return build_rules_payload(
                summary_rows=(),
                paired_row=None,
                r1_recent_rows=(),
                r2_recent_rows=(),
                r3_recent_rows=(),
                live_prices={},
                as_of=as_of,
            )
        summary_rows = await db.fetch(RULE_SUMMARY_SQL)
        paired_row = await db.fetchrow(R1_PAIRED_SUMMARY_SQL)
        r1_recent = await db.fetch(RECENT_R1_TRIGGERS_SQL)
        r2_recent = await db.fetch(RECENT_R2_TRIGGERS_SQL)
        r3_recent = await db.fetch(RECENT_R3_TRIGGERS_SQL)

        pending_syms = sorted(
            {str(r["symbol"]) for r in r1_recent if r.get("paired_done_at") is None}
            | {str(r["symbol"]) for r in r2_recent if r.get("outcome_done_at") is None}
            | {str(r["symbol"]) for r in r3_recent}
        )
        live_prices: dict[str, float] = {}
        if pending_syms:
            price_rows = await db.fetch(
                LATEST_PRICES_SQL,
                pending_syms,
                as_of - LIVE_PRICE_LOOKBACK,
                as_of,
            )
            for pr in price_rows:
                px = _finite(pr["price_close"])
                if px is not None and px > 0:
                    live_prices[str(pr["symbol"])] = px

    return build_rules_payload(
        summary_rows=[dict(r) for r in summary_rows],
        paired_row=dict(paired_row) if paired_row else None,
        r1_recent_rows=[dict(r) for r in r1_recent],
        r2_recent_rows=[dict(r) for r in r2_recent],
        r3_recent_rows=[dict(r) for r in r3_recent],
        live_prices=live_prices,
        as_of=as_of,
    )

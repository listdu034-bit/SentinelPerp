"""Read-only API queries, models, and V8 scorecard for failed-rebound short picks."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from math import isfinite
from statistics import median
from typing import Any, Literal

import asyncpg
from fastapi import HTTPException
from pydantic import BaseModel, Field

from backend.config.settings import venue_cache_key
from backend.library_match.constants import V8_FEE_ROUND_TRIP_PCT, V8_RULE_VERSION
from backend.library_match.v8_text import build_v8_entry_reason_text

log = logging.getLogger(__name__)

DESK_PICKS_CACHE_KEY = "api:desk:picks:v8"
DESK_PICK_DETAIL_CACHE_PREFIX = "api:desk:picks:detail:v8:"
DESK_PICKS_CACHE_TTL = 10
PICKS_STALE_AFTER_SECONDS = 12 * 60
LATEST_5M_CLOSE_LOOKBACK = timedelta(hours=2)
PICKS_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '2s'"
PICKS_QUERY_TIMEOUT = 2
RECENT_CLOSED_LIMIT = 12
NEAR_MISS_LIMIT = 8
NO_STORE_HEADERS = {"Cache-Control": "no-store"}


def _error(code: int, message: str) -> HTTPException:
    return HTTPException(code, message, headers=NO_STORE_HEADERS)


V8_TABLES_EXIST_SQL = """
SELECT to_regclass('bn.v8_scans') IS NOT NULL
   AND to_regclass('bn.v8_trades') IS NOT NULL
"""

FEATURES_5M_EXISTS_SQL = "SELECT to_regclass('bn.market_features_5m') IS NOT NULL"

LATEST_V8_SCAN_SQL = """
SELECT bar_time, decided_at, rule_version, code_commit, status,
       coins, prefiltered, entries, reason_counts, near_misses,
       duration_ms, error
FROM bn.v8_scans
ORDER BY bar_time DESC
LIMIT 1
"""

_TRADE_COLUMNS = """
    id, symbol, rule_version, code_commit, state,
    decision_bar, decided_at, decision_close,
    entry_bar, entry_price, cancel_reason,
    high_48h, high_48h_bar, low_72h, low_72h_bar,
    pump_ratio, weak_k_bar, rebound_high, rebound_gap_pct,
    shadow_rebound_high, entry_features,
    last_checked_bar, last_price, max_close_held, min_close_held,
    last_unknown_reasons,
    exit_signal_bar, exit_reason, exit_late,
    exit_bar, exit_price, exit_delay_bars, hold_minutes,
    gross_return_pct, fee_pct, funding_pct, funding_resolved,
    funding_settlements, net_return_pct,
    market_median_ratio, market_coin_count,
    market_short_return_pct, excess_return_pct,
    shadow_state, shadow_exit_signal_bar, shadow_exit_reason,
    shadow_exit_bar, shadow_exit_price,
    shadow_gross_return_pct, shadow_net_return_pct,
    entry_cycle_id, entry_cycle_status, entry_cycle_phase,
    cycle_id, cycle_status, cycle_phase,
    created_at, updated_at
"""

OPEN_V8_TRADES_SQL = f"""
SELECT {_TRADE_COLUMNS}
FROM bn.v8_trades
WHERE state IN ('pending_entry', 'open', 'pending_exit')
ORDER BY decision_bar DESC, id DESC
"""

RECENT_CLOSED_V8_TRADES_SQL = f"""
SELECT {_TRADE_COLUMNS}
FROM bn.v8_trades
WHERE state IN ('closed', 'cancelled')
ORDER BY coalesce(exit_bar, updated_at) DESC, id DESC
LIMIT {RECENT_CLOSED_LIMIT}
"""

SCORECARD_V8_TRADES_SQL = """
SELECT id, symbol, rule_version, state, exit_bar,
       funding_resolved, net_return_pct, excess_return_pct,
       entry_features
FROM bn.v8_trades
WHERE rule_version = 8
  AND state = 'closed'
ORDER BY exit_bar ASC, symbol ASC, id ASC
"""

V8_TRADE_BY_ID_SQL = f"""
SELECT {_TRADE_COLUMNS}
FROM bn.v8_trades
WHERE id = $1
"""

LATEST_5M_CLOSE_SQL = """
SELECT DISTINCT ON (symbol) symbol, close, time
FROM bn.market_features_5m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND close IS NOT NULL
  AND close > 0
ORDER BY symbol, time DESC
"""

ScanStatus = Literal["ok", "late", "failed", "not_scanned"]
DeskPicksStatus = Literal["ok", "empty", "late", "failed", "stale", "never_ran"]
TradeState = Literal["pending_entry", "open", "pending_exit", "closed", "cancelled"]
ExitReasonV8 = Literal["take_profit", "rebound_broken"]
CheckpointStatus = Literal["pending", "passed", "failed"]
OkxStatus = Literal["ok", "not_on_okx", "unknown"]

NEAR_MISS_REASON_LABELS: dict[str, str] = {
    "history_gap": "72 小时历史有缺口",
    "pump_below_190": "三天涨幅还不到 90%",
    "low_not_before_high": "低点不在高点之前",
    "not_off_high_5pct": "还没离高点回落 5%",
    "weak_price_not_down": "现价还没低于 1 小时前",
    "weak_not_1h_low": "还没创 1 小时新低",
    "weak_delta_not_neg": "当前 5 分钟还没净卖",
    "weak_delta_1h_not_neg": "近 1 小时还没净卖",
    "weak_oi_drop_insufficient": "1 小时持仓降幅还不够",
    "oi_not_below_24h": "持仓还没低于昨天",
    "high_within_12h": "12 小时内刚创新高",
    "no_prior_weak": "前 24 小时里还没出现转弱",
    "no_rebound_buying": "转弱后还没出现反弹买盘",
    "same_pump_no_reset": "同一波行情还没重置",
    "already_short": "这个币已在空单里",
    "missing_close_t": "缺当前价格",
    "missing_close_1h": "缺近 1 小时价格",
    "missing_delta_t": "缺当前主动买卖",
    "missing_delta_1h": "缺近 1 小时主动买卖",
    "missing_oi_t": "缺当前持仓",
    "missing_oi_b": "缺当前持仓",
    "missing_oi_t_12": "缺 1 小时前持仓",
    "missing_oi_24h": "缺昨天持仓",
}


class V8ScanSummary(BaseModel):
    bar_time: datetime
    decided_at: datetime
    rule_version: int = V8_RULE_VERSION
    code_commit: str | None = None
    status: ScanStatus
    coins: int
    prefiltered: int = 0
    entries: int = 0
    reason_counts: dict[str, int] = {}
    duration_ms: int | None = None
    error: str | None = None


class V8NearMissItem(BaseModel):
    symbol: str
    pump_ratio: float | None = None
    rise_pct: float | None = None
    off_high_pct: float | None = None
    oi_24h_pct: float | None = None
    oi_1h_pct: float | None = None
    close: float | None = None
    high_48h: float | None = None
    failed_conditions: list[str] = []
    primary_reason: str | None = None
    missing_text: str
    okx_status: OkxStatus = "unknown"
    okx_symbol: str | None = None
    okx_price_mult: int | None = None


class V8FundingSettlementItem(BaseModel):
    time: str
    rate: float
    pct: float
    source: str = "bn_funding:Regular"


class V8TradeSummary(BaseModel):
    id: int
    symbol: str
    side: Literal["short"] = "short"
    rule_version: int = V8_RULE_VERSION
    code_commit: str | None = None
    state: TradeState
    decision_bar: datetime
    decided_at: datetime
    decision_close: float | None = None
    entry_bar: datetime | None = None
    entry_price: float | None = None
    cancel_reason: str | None = None
    high_48h: float
    high_48h_bar: datetime
    low_72h: float
    low_72h_bar: datetime
    pump_ratio: float
    weak_k_bar: datetime
    rebound_high: float
    rebound_gap_pct: float | None = None
    shadow_rebound_high: float
    reason_text: str
    story_words: list[str] = []
    okx_status: OkxStatus = "unknown"
    okx_symbol: str | None = None
    okx_price_mult: int | None = None
    entry_features: dict[str, Any] = {}
    last_checked_bar: datetime | None = None
    last_price: float | None = None
    latest_close: float | None = None
    latest_close_bar: datetime | None = None
    max_close_held: float | None = None
    min_close_held: float | None = None
    last_unknown_reasons: list[str] = []
    live_return_pct: float | None = None
    result_pct: float | None = None
    exit_signal_bar: datetime | None = None
    exit_reason: ExitReasonV8 | None = None
    exit_late: bool = False
    exit_bar: datetime | None = None
    exit_price: float | None = None
    exit_delay_bars: int = 0
    hold_minutes: int | None = None
    gross_return_pct: float | None = None
    fee_pct: float = V8_FEE_ROUND_TRIP_PCT
    funding_pct: float | None = None
    funding_resolved: bool = False
    funding_settlements: list[V8FundingSettlementItem] = []
    net_return_pct: float | None = None
    market_median_ratio: float | None = None
    market_coin_count: int | None = None
    market_short_return_pct: float | None = None
    excess_return_pct: float | None = None
    shadow_state: str = "pending"
    shadow_exit_signal_bar: datetime | None = None
    shadow_exit_reason: ExitReasonV8 | None = None
    shadow_exit_bar: datetime | None = None
    shadow_exit_price: float | None = None
    shadow_gross_return_pct: float | None = None
    shadow_net_return_pct: float | None = None
    entry_cycle_id: int | None = None
    entry_cycle_status: str | None = None
    entry_cycle_phase: str | None = None
    cycle_id: int | None = None
    cycle_status: str | None = None
    cycle_phase: str | None = None
    created_at: datetime
    updated_at: datetime


class V8CheckpointItem(BaseModel):
    target: Literal[25, 50, 100]
    status: CheckpointStatus
    label: str
    sample_count: int
    win_rate_pct: float | None = None
    mean_net_pct: float | None = None
    mean_without_best3_pct: float | None = None
    excess_over_market_pct: float | None = None
    big_losses_over_30_count: int = 0
    reasons: list[str] = []


class V8OkxOnlyScorecard(BaseModel):
    trades: int = 0
    win_rate_pct: float | None = None
    mean_net_pct: float | None = None
    mean_without_best3_pct: float | None = None
    worst_pct: float | None = None


class V8Scorecard(BaseModel):
    rule_version: int = V8_RULE_VERSION
    trades: int = 0
    unresolved_funding_count: int = 0
    wins: int = 0
    losses: int = 0
    win_rate_pct: float | None = None
    mean_net_pct: float | None = None
    mean_without_best3_pct: float | None = None
    median_loss_pct: float | None = None
    worst_pct: float | None = None
    excess_over_market_pct: float | None = None
    checkpoint_failed: bool = False
    verdict_label: str = "样本积累中"
    checkpoints: list[V8CheckpointItem] = []
    okx_only: V8OkxOnlyScorecard = Field(default_factory=V8OkxOnlyScorecard)


class DeskPicksResponse(BaseModel):
    as_of: datetime
    rule_version: int = V8_RULE_VERSION
    status: DeskPicksStatus
    stale: bool = False
    scan_age_seconds: int | None = None
    scan_age_minutes: int | None = None
    latest_scan: V8ScanSummary | None = None
    open_trades: list[V8TradeSummary] = []
    recent_closed: list[V8TradeSummary] = []
    near_misses: list[V8NearMissItem] = []
    scorecard: V8Scorecard


class DeskPickDetailResponse(BaseModel):
    trade: V8TradeSummary


def _finite(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if isfinite(f) else None


def _decode_json(val: Any, default: Any) -> Any:
    if val is None:
        return default
    if isinstance(val, str):
        try:
            return json.loads(val)
        except ValueError:
            return default
    return val


def _row_get(row: Mapping[str, Any], key: str, default: Any = None) -> Any:
    try:
        val = row[key]
    except (KeyError, IndexError, TypeError):
        return default
    return default if val is None else val


def _parse_okx_status(raw: Any) -> OkxStatus:
    if raw in ("ok", "not_on_okx", "unknown"):
        return raw  # type: ignore[return-value]
    return "unknown"


def _parse_okx_symbol(raw: Any) -> str | None:
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _parse_okx_mult(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    try:
        iv = int(raw)
    except (TypeError, ValueError):
        return None
    return iv if iv > 0 and float(raw) == float(iv) else None


def _row_okx_status(row: Mapping[str, Any]) -> OkxStatus:
    feats_raw = _decode_json(_row_get(row, "entry_features", {}), {})
    if isinstance(feats_raw, dict) and "okx_status" in feats_raw:
        return _parse_okx_status(feats_raw.get("okx_status"))
    return _parse_okx_status(_row_get(row, "okx_status"))


def format_near_miss_reasons(failed_conditions: Sequence[str]) -> str:
    """Translate V8 failed condition codes into short plain-Chinese text."""
    labels: list[str] = []
    for code in failed_conditions:
        lbl = NEAR_MISS_REASON_LABELS.get(str(code))
        if lbl and lbl not in labels:
            labels.append(lbl)
    if not labels:
        return "条件未全部满足"
    return "差：" + "、".join(labels)


def _parse_near_misses(raw: Any) -> list[V8NearMissItem]:
    items = _decode_json(raw, [])
    if not isinstance(items, list):
        return []
    out: list[V8NearMissItem] = []
    for entry in items[:NEAR_MISS_LIMIT]:
        if not isinstance(entry, dict) or not entry.get("symbol"):
            continue
        failed_raw = entry.get("failed_conditions") or []
        failed = (
            [str(x) for x in failed_raw if x] if isinstance(failed_raw, list) else []
        )
        primary = entry.get("primary_reason")
        if not failed and primary:
            failed = [str(primary)]
        out.append(
            V8NearMissItem(
                symbol=str(entry["symbol"]),
                pump_ratio=_finite(entry.get("pump_ratio")),
                rise_pct=_finite(entry.get("rise_pct")),
                off_high_pct=_finite(entry.get("off_high_pct")),
                oi_24h_pct=_finite(entry.get("oi_24h_pct")),
                oi_1h_pct=_finite(entry.get("oi_1h_pct")),
                close=_finite(entry.get("close")),
                high_48h=_finite(entry.get("high_48h")),
                failed_conditions=failed,
                primary_reason=str(primary) if primary else None,
                missing_text=format_near_miss_reasons(failed),
                okx_status=_parse_okx_status(entry.get("okx_status")),
                okx_symbol=_parse_okx_symbol(entry.get("okx_symbol")),
                okx_price_mult=_parse_okx_mult(entry.get("okx_price_mult")),
            )
        )
    return out


def _compute_subset_metrics(
    subset: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    n = len(subset)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "win_rate_pct": None,
            "mean_net_pct": None,
            "mean_without_best3_pct": None,
            "median_loss_pct": None,
            "worst_pct": None,
            "excess_over_market_pct": None,
            "big_losses_over_30_count": 0,
        }
    nets = [float(r["net_return_pct"]) for r in subset]
    wins = sum(1 for x in nets if x > 0.0)
    losses = n - wins
    neg_losses = [x for x in nets if x < 0.0]
    win_rate_pct = round(wins / n * 100.0, 2)
    mean_net_pct = round(sum(nets) / n, 4)
    if n > 3:
        trimmed = sorted(nets)[:-3]
        mean_wo3 = round(sum(trimmed) / len(trimmed), 4)
    else:
        mean_wo3 = None
    med_loss = round(float(median(neg_losses)), 4) if neg_losses else None
    worst = round(min(nets), 4)
    excess_vals = [
        float(r["excess_return_pct"])
        for r in subset
        if _finite(r.get("excess_return_pct")) is not None
    ]
    excess_mean = round(sum(excess_vals) / len(excess_vals), 4) if excess_vals else None
    big_losses = sum(1 for x in nets if x < -30.0)
    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "win_rate_pct": win_rate_pct,
        "mean_net_pct": mean_net_pct,
        "mean_without_best3_pct": mean_wo3,
        "median_loss_pct": med_loss,
        "worst_pct": worst,
        "excess_over_market_pct": excess_mean,
        "big_losses_over_30_count": big_losses,
    }


def _exit_sort_key(row: Mapping[str, Any]) -> tuple[datetime, str, int]:
    eb = row.get("exit_bar")
    if isinstance(eb, datetime):
        eb_dt = eb.astimezone(timezone.utc)
    else:
        eb_dt = datetime.max.replace(tzinfo=timezone.utc)
    return (eb_dt, str(row.get("symbol") or ""), int(row.get("id") or 0))


def compute_v8_scorecard(rows: Sequence[Mapping[str, Any]]) -> V8Scorecard:
    """Compute V8 scorecard and 25/50/100 checkpoints per spec & Review 2.

    - Overall figures count ``rule_version == 8`` closed trades with
      ``funding_resolved == True`` and finite ``net_return_pct``.
    - Unresolved closed trades are counted in ``unresolved_funding_count`` and
      excluded from overall figures until resolved.
    - Equal weight per trade; win = ``net > 0`` (zero is not a win); loss stats
      are negative numbers.
    - Checkpoints take strictly the first 25, 50, 100 CLOSED trades ordered by
      ``(exit_bar ASC, symbol ASC)``. While any trade inside that fixed slice
      still waits for funding, the checkpoint stays ``pending`` with label
      ``"等资金费"``. Once all trades in that slice resolve, the result is final.
    """
    closed_v8 = [
        r
        for r in rows
        if int(_row_get(r, "rule_version", 0)) == V8_RULE_VERSION
        and str(_row_get(r, "state", "")) == "closed"
    ]
    closed_v8.sort(key=_exit_sort_key)

    def _is_resolved(r: Mapping[str, Any]) -> bool:
        return (
            bool(r.get("funding_resolved"))
            and _finite(r.get("net_return_pct")) is not None
        )

    resolved = [r for r in closed_v8 if _is_resolved(r)]
    unresolved = len(closed_v8) - len(resolved)

    overall = _compute_subset_metrics(resolved)
    okx_resolved = [r for r in resolved if _row_okx_status(r) == "ok"]
    okx_metrics = _compute_subset_metrics(okx_resolved)
    n_closed = len(closed_v8)
    n_res = overall["n"]

    checkpoints: list[V8CheckpointItem] = []

    # Checkpoint 25
    if n_closed < 25:
        checkpoints.append(
            V8CheckpointItem(
                target=25,
                status="pending",
                label=f"{n_closed}/25",
                sample_count=n_closed,
            )
        )
    elif not all(_is_resolved(r) for r in closed_v8[:25]):
        checkpoints.append(
            V8CheckpointItem(
                target=25,
                status="pending",
                label="等资金费",
                sample_count=25,
            )
        )
    else:
        m25 = _compute_subset_metrics(closed_v8[:25])
        reasons_25: list[str] = []
        if m25["win_rate_pct"] < 50.0:
            reasons_25.append("胜率低于 50%")
        if m25["mean_net_pct"] < -2.0:
            reasons_25.append("平均亏超过 2%")
        if m25["big_losses_over_30_count"] > 1:
            reasons_25.append("超 1 笔亏损大于 30%")
        failed_25 = bool(reasons_25)
        checkpoints.append(
            V8CheckpointItem(
                target=25,
                status="failed" if failed_25 else "passed",
                label="不合格" if failed_25 else "通过",
                sample_count=25,
                win_rate_pct=m25["win_rate_pct"],
                mean_net_pct=m25["mean_net_pct"],
                mean_without_best3_pct=m25["mean_without_best3_pct"],
                excess_over_market_pct=m25["excess_over_market_pct"],
                big_losses_over_30_count=m25["big_losses_over_30_count"],
                reasons=reasons_25,
            )
        )

    # Checkpoint 50
    if n_closed < 50:
        checkpoints.append(
            V8CheckpointItem(
                target=50,
                status="pending",
                label=f"{n_closed}/50",
                sample_count=n_closed,
            )
        )
    elif not all(_is_resolved(r) for r in closed_v8[:50]):
        checkpoints.append(
            V8CheckpointItem(
                target=50,
                status="pending",
                label="等资金费",
                sample_count=50,
            )
        )
    else:
        m50 = _compute_subset_metrics(closed_v8[:50])
        reasons_50: list[str] = []
        if m50["win_rate_pct"] < 60.0:
            reasons_50.append("胜率低于 60%")
        if m50["mean_net_pct"] <= 0.0:
            reasons_50.append("平均不赚钱")
        if (
            m50["mean_without_best3_pct"] is None
            or m50["mean_without_best3_pct"] < -0.5
        ):
            reasons_50.append("去掉最好 3 笔后平均亏超过 0.5%")
        if (
            m50["excess_over_market_pct"] is None
            or m50["excess_over_market_pct"] <= 0.0
        ):
            reasons_50.append("没比空大盘强")
        failed_50 = bool(reasons_50)
        checkpoints.append(
            V8CheckpointItem(
                target=50,
                status="failed" if failed_50 else "passed",
                label="不合格" if failed_50 else "通过",
                sample_count=50,
                win_rate_pct=m50["win_rate_pct"],
                mean_net_pct=m50["mean_net_pct"],
                mean_without_best3_pct=m50["mean_without_best3_pct"],
                excess_over_market_pct=m50["excess_over_market_pct"],
                big_losses_over_30_count=m50["big_losses_over_30_count"],
                reasons=reasons_50,
            )
        )

    # Checkpoint 100
    if n_closed < 100:
        checkpoints.append(
            V8CheckpointItem(
                target=100,
                status="pending",
                label=f"{n_closed}/100",
                sample_count=n_closed,
            )
        )
    elif not all(_is_resolved(r) for r in closed_v8[:100]):
        checkpoints.append(
            V8CheckpointItem(
                target=100,
                status="pending",
                label="等资金费",
                sample_count=100,
            )
        )
    else:
        m100 = _compute_subset_metrics(closed_v8[:100])
        reasons_100: list[str] = []
        if m100["mean_net_pct"] <= 0.0:
            reasons_100.append("平均不赚钱")
        if (
            m100["mean_without_best3_pct"] is None
            or m100["mean_without_best3_pct"] <= 0.0
        ):
            reasons_100.append("去掉最好 3 笔后平均不赚钱")
        if (
            m100["excess_over_market_pct"] is None
            or m100["excess_over_market_pct"] <= 0.0
        ):
            reasons_100.append("没比空大盘强")
        failed_100 = bool(reasons_100)
        checkpoints.append(
            V8CheckpointItem(
                target=100,
                status="failed" if failed_100 else "passed",
                label="不合格" if failed_100 else "通过",
                sample_count=100,
                win_rate_pct=m100["win_rate_pct"],
                mean_net_pct=m100["mean_net_pct"],
                mean_without_best3_pct=m100["mean_without_best3_pct"],
                excess_over_market_pct=m100["excess_over_market_pct"],
                big_losses_over_30_count=m100["big_losses_over_30_count"],
                reasons=reasons_100,
            )
        )

    any_failed = any(cp.status == "failed" for cp in checkpoints)
    if any_failed:
        verdict = "不合格"
    elif n_closed < 25 or checkpoints[0].status == "pending":
        verdict = "样本积累中"
    else:
        verdict = "正常记录中"

    return V8Scorecard(
        rule_version=V8_RULE_VERSION,
        trades=n_res,
        unresolved_funding_count=unresolved,
        wins=overall["wins"],
        losses=overall["losses"],
        win_rate_pct=overall["win_rate_pct"],
        mean_net_pct=overall["mean_net_pct"],
        mean_without_best3_pct=overall["mean_without_best3_pct"],
        median_loss_pct=overall["median_loss_pct"],
        worst_pct=overall["worst_pct"],
        excess_over_market_pct=overall["excess_over_market_pct"],
        checkpoint_failed=any_failed,
        verdict_label=verdict,
        checkpoints=checkpoints,
        okx_only=V8OkxOnlyScorecard(
            trades=okx_metrics["n"],
            win_rate_pct=okx_metrics["win_rate_pct"],
            mean_net_pct=okx_metrics["mean_net_pct"],
            mean_without_best3_pct=okx_metrics["mean_without_best3_pct"],
            worst_pct=okx_metrics["worst_pct"],
        ),
    )


def _build_trade_summary(
    row: Mapping[str, Any],
    latest_closes: Mapping[str, tuple[float, datetime]],
) -> V8TradeSummary:
    sym = str(row["symbol"])
    state = str(row["state"])
    feats_raw = _decode_json(_row_get(row, "entry_features", {}), {})
    feats = feats_raw if isinstance(feats_raw, dict) else {}

    pump_ratio = float(row["pump_ratio"])
    rise_pct = _finite(feats.get("rise_pct"))
    if rise_pct is None:
        rise_pct = round((pump_ratio - 1.0) * 100.0, 2)
    oi_24h_pct = _finite(feats.get("oi_24h_pct"))
    reason_text = str(feats.get("reason_text") or "").strip()
    if not reason_text:
        reason_text = build_v8_entry_reason_text(
            rise_pct=rise_pct, oi_24h_pct=oi_24h_pct
        )
    story_raw = feats.get("story_words") or []
    story_words = (
        [str(x) for x in story_raw if x] if isinstance(story_raw, list) else []
    )

    latest_info = latest_closes.get(sym)
    latest_close = (
        latest_info[0]
        if latest_info is not None
        else _finite(_row_get(row, "last_price"))
    )
    latest_close_bar = (
        latest_info[1] if latest_info is not None else _row_get(row, "last_checked_bar")
    )

    entry_price = _finite(_row_get(row, "entry_price"))
    fee_pct = _finite(_row_get(row, "fee_pct"))
    if fee_pct is None:
        fee_pct = V8_FEE_ROUND_TRIP_PCT

    live_ret: float | None = None
    if (
        state in ("open", "pending_exit")
        and entry_price is not None
        and entry_price > 0.0
        and latest_close is not None
        and latest_close > 0.0
    ):
        live_ret = round((1.0 - latest_close / entry_price) * 100.0 - fee_pct, 2)

    gross_ret = _finite(_row_get(row, "gross_return_pct"))
    net_ret = _finite(_row_get(row, "net_return_pct"))
    funding_resolved = bool(_row_get(row, "funding_resolved", False))
    if state == "closed":
        if funding_resolved and net_ret is not None:
            result_pct: float | None = round(net_ret, 2)
        elif gross_ret is not None:
            result_pct = round(gross_ret - fee_pct, 2)
        else:
            result_pct = None
    elif state in ("open", "pending_exit"):
        result_pct = live_ret
    else:
        result_pct = None

    settle_raw = _decode_json(_row_get(row, "funding_settlements", []), [])
    settlements: list[V8FundingSettlementItem] = []
    if isinstance(settle_raw, list):
        for s in settle_raw:
            if not isinstance(s, dict):
                continue
            rate_v = _finite(s.get("rate"))
            pct_v = _finite(s.get("pct"))
            if s.get("time") and rate_v is not None and pct_v is not None:
                settlements.append(
                    V8FundingSettlementItem(
                        time=str(s["time"]),
                        rate=rate_v,
                        pct=pct_v,
                        source=str(s.get("source") or "bn_funding:Regular"),
                    )
                )

    unk_raw = _decode_json(_row_get(row, "last_unknown_reasons", []), [])
    last_unk = [str(x) for x in unk_raw if x] if isinstance(unk_raw, list) else []

    return V8TradeSummary(
        id=int(row["id"]),
        symbol=sym,
        side="short",
        rule_version=int(_row_get(row, "rule_version", V8_RULE_VERSION)),
        code_commit=_row_get(row, "code_commit"),
        state=state,  # type: ignore[arg-type]
        decision_bar=row["decision_bar"],
        decided_at=row["decided_at"],
        decision_close=_finite(_row_get(row, "decision_close")),
        entry_bar=_row_get(row, "entry_bar"),
        entry_price=entry_price,
        cancel_reason=_row_get(row, "cancel_reason"),
        high_48h=float(row["high_48h"]),
        high_48h_bar=row["high_48h_bar"],
        low_72h=float(row["low_72h"]),
        low_72h_bar=row["low_72h_bar"],
        pump_ratio=pump_ratio,
        weak_k_bar=row["weak_k_bar"],
        rebound_high=float(row["rebound_high"]),
        rebound_gap_pct=_finite(_row_get(row, "rebound_gap_pct")),
        shadow_rebound_high=float(row["shadow_rebound_high"]),
        reason_text=reason_text,
        story_words=story_words,
        okx_status=_parse_okx_status(feats.get("okx_status")),
        okx_symbol=_parse_okx_symbol(feats.get("okx_symbol")),
        okx_price_mult=_parse_okx_mult(feats.get("okx_price_mult")),
        entry_features=feats,
        last_checked_bar=_row_get(row, "last_checked_bar"),
        last_price=_finite(_row_get(row, "last_price")),
        latest_close=latest_close,
        latest_close_bar=latest_close_bar,
        max_close_held=_finite(_row_get(row, "max_close_held")),
        min_close_held=_finite(_row_get(row, "min_close_held")),
        last_unknown_reasons=last_unk,
        live_return_pct=live_ret,
        result_pct=result_pct,
        exit_signal_bar=_row_get(row, "exit_signal_bar"),
        exit_reason=_row_get(row, "exit_reason"),
        exit_late=bool(_row_get(row, "exit_late", False)),
        exit_bar=_row_get(row, "exit_bar"),
        exit_price=_finite(_row_get(row, "exit_price")),
        exit_delay_bars=int(_row_get(row, "exit_delay_bars", 0)),
        hold_minutes=(
            int(row["hold_minutes"])
            if _row_get(row, "hold_minutes") is not None
            else None
        ),
        gross_return_pct=gross_ret,
        fee_pct=fee_pct,
        funding_pct=_finite(_row_get(row, "funding_pct")),
        funding_resolved=funding_resolved,
        funding_settlements=settlements,
        net_return_pct=net_ret,
        market_median_ratio=_finite(_row_get(row, "market_median_ratio")),
        market_coin_count=(
            int(row["market_coin_count"])
            if _row_get(row, "market_coin_count") is not None
            else None
        ),
        market_short_return_pct=_finite(_row_get(row, "market_short_return_pct")),
        excess_return_pct=_finite(_row_get(row, "excess_return_pct")),
        shadow_state=str(_row_get(row, "shadow_state", "pending")),
        shadow_exit_signal_bar=_row_get(row, "shadow_exit_signal_bar"),
        shadow_exit_reason=_row_get(row, "shadow_exit_reason"),
        shadow_exit_bar=_row_get(row, "shadow_exit_bar"),
        shadow_exit_price=_finite(_row_get(row, "shadow_exit_price")),
        shadow_gross_return_pct=_finite(_row_get(row, "shadow_gross_return_pct")),
        shadow_net_return_pct=_finite(_row_get(row, "shadow_net_return_pct")),
        entry_cycle_id=(
            int(row["entry_cycle_id"])
            if _row_get(row, "entry_cycle_id") is not None
            else None
        ),
        entry_cycle_status=_row_get(row, "entry_cycle_status"),
        entry_cycle_phase=_row_get(row, "entry_cycle_phase"),
        cycle_id=(
            int(row["cycle_id"]) if _row_get(row, "cycle_id") is not None else None
        ),
        cycle_status=_row_get(row, "cycle_status"),
        cycle_phase=_row_get(row, "cycle_phase"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


async def _fetch_latest_5m_closes(
    db: Any, symbols: Sequence[str], *, now: datetime
) -> dict[str, tuple[float, datetime]]:
    unique_syms = sorted(set(symbols))
    if not unique_syms:
        return {}
    has_5m = await db.fetchval(FEATURES_5M_EXISTS_SQL, timeout=PICKS_QUERY_TIMEOUT)
    if not has_5m:
        return {}
    since = now - LATEST_5M_CLOSE_LOOKBACK
    rows = await db.fetch(
        LATEST_5M_CLOSE_SQL, unique_syms, since, timeout=PICKS_QUERY_TIMEOUT
    )
    out: dict[str, tuple[float, datetime]] = {}
    for row in rows:
        px = _finite(row["close"])
        if px is not None and px > 0:
            out[str(row["symbol"])] = (px, row["time"])
    return out


async def _redis_get(redis: Any, key: str) -> str | None:
    if redis is None:
        return None
    try:
        return await redis.get(key)
    except Exception:
        log.warning("desk_picks redis get failed for %s", key, exc_info=True)
        return None


async def _redis_set(redis: Any, key: str, value: str, ex: int) -> None:
    if redis is None:
        return
    try:
        await redis.set(key, value, ex=ex)
    except Exception:
        log.warning("desk_picks redis set failed for %s", key, exc_info=True)


async def read_desk_picks(
    db: Any,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPicksResponse:
    """Read latest V8 short scan, open/closed shorts, near misses & scorecard."""
    cache_key = venue_cache_key(DESK_PICKS_CACHE_KEY, venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPicksResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                V8_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            scan_row = await db.fetchrow(
                LATEST_V8_SCAN_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            open_rows = await db.fetch(OPEN_V8_TRADES_SQL, timeout=PICKS_QUERY_TIMEOUT)
            closed_rows = await db.fetch(
                RECENT_CLOSED_V8_TRADES_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            score_rows = await db.fetch(
                SCORECARD_V8_TRADES_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            all_syms = [str(r["symbol"]) for r in open_rows] + [
                str(r["symbol"]) for r in closed_rows
            ]
            latest_closes = await _fetch_latest_5m_closes(db, all_syms, now=as_of)

            scorecard = compute_v8_scorecard(score_rows)
            open_trades = [_build_trade_summary(r, latest_closes) for r in open_rows]
            recent_closed = [
                _build_trade_summary(r, latest_closes) for r in closed_rows
            ]

            if scan_row is None:
                result = DeskPicksResponse(
                    as_of=as_of,
                    rule_version=V8_RULE_VERSION,
                    status="never_ran",
                    stale=False,
                    scan_age_seconds=None,
                    scan_age_minutes=None,
                    latest_scan=None,
                    open_trades=open_trades,
                    recent_closed=recent_closed,
                    near_misses=[],
                    scorecard=scorecard,
                )
            else:
                rc_raw = _decode_json(_row_get(scan_row, "reason_counts", {}), {})
                reason_counts = (
                    {str(k): int(v) for k, v in rc_raw.items()}
                    if isinstance(rc_raw, dict)
                    else {}
                )
                raw_dur = _row_get(scan_row, "duration_ms")
                latest_scan = V8ScanSummary(
                    bar_time=scan_row["bar_time"],
                    decided_at=scan_row["decided_at"],
                    rule_version=int(
                        _row_get(scan_row, "rule_version", V8_RULE_VERSION)
                    ),
                    code_commit=_row_get(scan_row, "code_commit"),
                    status=scan_row["status"],
                    coins=int(scan_row["coins"]),
                    prefiltered=int(_row_get(scan_row, "prefiltered", 0)),
                    entries=int(_row_get(scan_row, "entries", 0)),
                    reason_counts=reason_counts,
                    duration_ms=int(raw_dur) if raw_dur is not None else None,
                    error=_row_get(scan_row, "error"),
                )

                decided_at = latest_scan.decided_at.astimezone(timezone.utc)
                age_seconds = max(0, int((as_of - decided_at).total_seconds()))
                age_minutes = age_seconds // 60
                is_stale = age_seconds > PICKS_STALE_AFTER_SECONDS
                near_misses = _parse_near_misses(_row_get(scan_row, "near_misses", []))

                if is_stale:
                    status: DeskPicksStatus = "stale"
                elif latest_scan.status == "failed":
                    status = "failed"
                elif latest_scan.status in ("late", "not_scanned"):
                    status = "late"
                elif latest_scan.entries == 0 and not open_trades:
                    status = "empty"
                else:
                    status = "ok"

                result = DeskPicksResponse(
                    as_of=as_of,
                    rule_version=V8_RULE_VERSION,
                    status=status,
                    stale=is_stale,
                    scan_age_seconds=age_seconds,
                    scan_age_minutes=age_minutes,
                    latest_scan=latest_scan,
                    open_trades=open_trades,
                    recent_closed=recent_closed,
                    near_misses=near_misses,
                    scorecard=scorecard,
                )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "实时选币读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read V8 picks", exc_info=True)
        raise _error(503, "实时选币数据暂不可用") from None

    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result


async def read_desk_pick_detail(
    db: Any,
    pick_id: int,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPickDetailResponse:
    """Read one V8 trade's full recorded details, funding settlements & shadow exit."""
    if pick_id <= 0:
        raise _error(404, "未找到该选币记录")

    cache_key = venue_cache_key(f"{DESK_PICK_DETAIL_CACHE_PREFIX}{pick_id}", venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPickDetailResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                V8_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            row = await db.fetchrow(
                V8_TRADE_BY_ID_SQL, pick_id, timeout=PICKS_QUERY_TIMEOUT
            )
            if row is None:
                raise _error(404, "未找到该选币记录")

            latest_closes = await _fetch_latest_5m_closes(
                db, [str(row["symbol"])], now=as_of
            )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "选币详情读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read V8 trade detail id=%s", pick_id, exc_info=True)
        raise _error(503, "选币详情暂不可用") from None

    summary = _build_trade_summary(row, latest_closes)
    result = DeskPickDetailResponse(trade=summary)
    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result

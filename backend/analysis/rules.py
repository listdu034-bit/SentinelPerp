"""Deterministic rules. Providers never participate in these conclusions."""

import math
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

RULES_VERSION = "v1"
QUAD_BAND_24H = 3.0
QUAD_BAND_1H = 1.0
CROWD_OI_MIN = 12.0
CROWD_PRICE_MAX = 3.0
CROWD_FUNDING_PCT_MIN = 90.0
DIVERGE_PRICE = 3.0
DIVERGE_RATIO = 0.05
Verdict = Literal["TRIGGERED", "NOT_TRIGGERED", "INSUFFICIENT"]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Condition(StrictModel):
    key: str
    label: str
    value: float | None
    status: str
    op: str
    threshold: float | None
    ok: bool | None


class Classification(StrictModel):
    label: str | None
    conditions: list[Condition]


class RuleExtra(StrictModel):
    quadrant_1h: Classification


class RuleResult(StrictModel):
    id: str
    name: str
    verdict: Verdict
    label: str | None
    summary_inputs: dict[str, Any]
    conditions: list[Condition]
    extra: RuleExtra | None = None


def conjunction(conditions) -> Verdict:
    if any(c.ok is False for c in conditions):
        return "NOT_TRIGGERED"
    if any(c.ok is None for c in conditions):
        return "INSUFFICIENT"
    return "TRIGGERED"


def condition(row, key, label, op, threshold):
    value = getattr(row, key, None)
    status = getattr(row, key + "_status", "MISSING") or "NULL"
    if status == "VALID" and (value is None or not math.isfinite(value)):
        status = "INVALID"
    valid = status == "VALID"
    operations = {
        ">=": lambda v: v >= threshold,
        "<": lambda v: v < threshold,
        "abs>=": lambda v: abs(v) >= threshold,
    }
    return Condition(
        key=key,
        label=label,
        value=value if valid else None,
        status=status,
        op=op,
        threshold=threshold,
        ok=operations[op](value) if valid else None,
    )


def quadrant(row, suffix, band):
    conditions = [
        condition(row, f"price_change_pct_{suffix}", "价格变化", "abs>=", band),
        condition(row, f"oi_change_pct_{suffix}", "持仓变化", "abs>=", band),
    ]
    verdict = conjunction(conditions)
    label = None
    if all(c.status == "VALID" for c in conditions):
        if verdict == "NOT_TRIGGERED":
            label = "neutral"
        else:
            label = "P" + ("+" if conditions[0].value > 0 else "-")
            label += "O" + ("+" if conditions[1].value > 0 else "-")
    return Classification(label=label, conditions=conditions)


def evaluate(row) -> list[RuleResult]:
    main = quadrant(row, "24h", QUAD_BAND_24H)
    short = quadrant(row, "1h", QUAD_BAND_1H)
    first = RuleResult(
        id="quadrant",
        name="价格与持仓四象限",
        verdict=conjunction(main.conditions),
        label=main.label,
        summary_inputs={c.key: c.value for c in main.conditions},
        conditions=main.conditions,
        extra=RuleExtra(quadrant_1h=short),
    )
    crowd = [
        condition(row, "oi_change_pct_24h", "持仓变化", ">=", CROWD_OI_MIN),
        condition(row, "price_change_pct_24h", "价格变化", "<", CROWD_PRICE_MAX),
        condition(
            row, "funding_percentile_7d", "资金费率分位", ">=", CROWD_FUNDING_PCT_MIN
        ),
    ]
    second = RuleResult(
        id="crowded_longs",
        name="多头拥挤",
        verdict=conjunction(crowd),
        label=None,
        summary_inputs={c.key: c.value for c in crowd},
        conditions=crowd,
    )
    trade = getattr(row, "trade_status_24h", "MISSING") or "NULL"
    reference_trade = trade == "NOT_COLLECTED"
    volume = getattr(row, "volume_usd_24h", None)
    delta = getattr(row, "delta_usd_24h", None)
    no_flow = trade in {"VALID", "ZERO"} and volume == 0
    valid = trade == "VALID" and volume is not None and volume > 0
    valid = valid and math.isfinite(volume) and delta is not None
    valid = valid and math.isfinite(delta)
    ratio = delta / volume if valid else None
    if ratio is not None and not math.isfinite(ratio):
        valid, ratio = False, None
    status = "ZERO" if no_flow else "VALID" if valid else trade
    if status in {"VALID", "ZERO"} and not (valid or no_flow):
        status = "INVALID"
    branches = []
    for up in (True, False):
        price = condition(row, "price_change_pct_24h", "价格变化", ">=", DIVERGE_PRICE)
        if not up:
            price.op, price.threshold = "<=", -DIVERGE_PRICE
            if price.ok is not None:
                price.ok = price.value <= -DIVERGE_PRICE
        flow = Condition(
            key="flow_ratio_up" if up else "flow_ratio_down",
            label="净主动额 / 成交额",
            value=0.0 if no_flow else ratio,
            status=status,
            op="<=" if up else ">=",
            threshold=-DIVERGE_RATIO if up else DIVERGE_RATIO,
            ok=(
                False
                if no_flow
                else (ratio <= -DIVERGE_RATIO if up else ratio >= DIVERGE_RATIO)
                if valid
                else None
            ),
        )
        branches.append([price, flow])
    verdicts = [conjunction(branch) for branch in branches]
    verdict = (
        "TRIGGERED"
        if "TRIGGERED" in verdicts
        else "NOT_TRIGGERED"
        if all(v == "NOT_TRIGGERED" for v in verdicts)
        else "INSUFFICIENT"
    )
    volume_valid = trade in {"VALID", "ZERO"} and volume is not None
    volume_valid = volume_valid and math.isfinite(volume) and volume >= 0
    volume_status = "ZERO" if volume == 0 else "VALID"
    if not volume_valid:
        volume_status = trade if trade != "VALID" else "INVALID"
    info = Condition(
        key="volume_usd_24h",
        label="参考币不采集成交" if reference_trade else "成交额",
        value=volume if volume_valid else None,
        status=volume_status,
        op="info",
        threshold=None,
        ok=True if volume_valid else None,
    )
    third = RuleResult(
        id="flow_divergence",
        name="价格与主动成交背离",
        verdict="INSUFFICIENT" if reference_trade else verdict,
        label=(
            "上涨但卖方主导"
            if verdicts[0] == "TRIGGERED"
            else "下跌但买方主导"
            if verdicts[1] == "TRIGGERED"
            else None
        ),
        summary_inputs={
            "ratio": ratio,
            "no_flow": no_flow,
            "delta_usd_24h": delta if valid or no_flow else None,
            "volume_usd_24h": volume if volume_valid else None,
            "trade_status_24h": trade,
        },
        conditions=[*branches[0], *branches[1], info],
    )
    if reference_trade:
        third.summary_inputs["reason"] = "参考币不采集成交"
    return [first, second, third]

"""Display-only model input; raw precision never reaches the explanation prompt."""

VALID_OUTCOMES = {"VALID", "ZERO", "OBSERVED", "NONE_OBSERVED"}
MEANINGS = {
    "P+O+": "新多入场：价格上涨且持仓增加，新增多头参与上涨。",
    "P+O-": "空头回补：价格上涨但持仓减少，上涨主要来自空头平仓，而非新多头。",
    "P-O+": "新空入场：价格下跌且持仓增加，新增空头参与下跌。",
    "P-O-": "多头离场：价格下跌且持仓减少，多头平仓推动下跌。",
    "neutral": "中性：价格或持仓变化低于阈值，未形成明确的四象限信号。",
    "上涨但卖方主导": "价格上涨，但主动卖出多于主动买入。",
    "下跌但买方主导": "价格下跌，但主动买入多于主动卖出。",
    "crowded_longs": "多头拥挤：持仓增长、价格涨幅有限且资金费率分位偏高。",
}


def percent(value):
    return ("+" if value >= 0 else "−") + f"{abs(value):.2f}%"


def money(value):
    sign = "−" if value < 0 else ""
    amount = abs(value)
    for scale, suffix, digits in ((1e9, "B", 2), (1e6, "M", 2), (1e3, "K", 1)):
        if amount >= scale:
            return f"{sign}${amount / scale:.{digits}f}{suffix}"
    return f"{sign}${amount:.2f}"


def display(key, value):
    if value is None:
        return "—"
    if "flow_ratio" in key or key == "ratio":
        return percent(value * 100)
    if "pct" in key:
        return percent(value)
    if "usd" in key:
        return money(value)
    return f"{value:.2f}"


def condition_view(condition):
    key = condition["key"]
    status = condition["status"]
    threshold = condition["threshold"]
    return {
        "label": condition["label"],
        "value_display": (
            display(key, condition["value"]) if status in VALID_OUTCOMES else "—"
        ),
        "status": status,
        "op_display": {"abs>=": "|Δ| ≥", ">=": "≥", "<=": "≤", "info": "—"}.get(
            condition["op"], condition["op"]
        ),
        "threshold_display": display(key, threshold),
        "ok": condition["ok"],
    }


def model_view(snapshot):
    rules = []
    for rule in snapshot["rules"]:
        result = {key: rule[key] for key in ("id", "name", "verdict", "label")}
        result["meaning"] = (
            MEANINGS.get(rule["label"] or rule["id"], "")
            if rule["verdict"] == "TRIGGERED"
            else ""
        )
        result["conditions"] = [condition_view(c) for c in rule["conditions"]]
        result["summary_inputs"] = {
            key: display(key, value)
            if isinstance(value, (float, int)) and not isinstance(value, bool)
            else value
            for key, value in rule["summary_inputs"].items()
        }
        extra = rule.get("extra")
        if extra:
            quadrant = extra["quadrant_1h"]
            result["quadrant_1h"] = {
                "label": quadrant["label"],
                "conditions": [condition_view(c) for c in quadrant["conditions"]],
            }
        rules.append(result)
    series = snapshot["series"]
    prices = [p["price_close"] for p in series if p["price_close"] is not None]
    oi = [p["oi_usd"] for p in series if p["oi_usd"] is not None]
    deltas = [p["delta_usd"] for p in series if p["delta_usd"] is not None]
    quality = snapshot["quality"]
    sources = {}
    for source, counts in quality["sources"].items():
        statuses = {
            s: n
            for s, n in counts["statuses"].items()
            if s not in VALID_OUTCOMES and s != "NOT_COLLECTED" and n
        }
        non_valid = sum(statuses.values())
        if non_valid:
            sources[source] = {"non_valid": non_valid, "statuses": statuses}
    return {
        "symbol": snapshot["symbol"],
        "time": snapshot["time"],
        "rules_version": snapshot["rules_version"],
        "fingerprint": snapshot["fingerprint"],
        "rules": rules,
        "series": {
            "first_price": f"{prices[0]:.6g}" if prices else "—",
            "last_price": f"{prices[-1]:.6g}" if prices else "—",
            "oi_change": percent((oi[-1] / oi[0] - 1) * 100)
            if oi and oi[0] != 0
            else "—",
            "summed_delta": money(sum(deltas)) if deltas else "—",
            "delta_hours_missing": len(series) - len(deltas),
        },
        "quality": {
            "non_final_rows": quality["rows"] - quality["final_rows"],
            "missing_rows": quality["missing_rows"],
            "sources": sources,
            "non_valid_minutes": [
                m
                for m in quality["non_valid_minutes"]
                if m["status"] not in VALID_OUTCOMES and m["status"] != "NOT_COLLECTED"
            ],
        },
    }

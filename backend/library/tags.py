"""Versioned case tags. Every number comes from the digest; nothing is inferred.

Changing a threshold requires a new ``TAGS_VERSION``. Fingerprints include that
version, so stored analyses become stale instead of being silently re-labeled.
"""

TAGS_VERSION = "case-tags-v1"

# funding_rate is a fraction: 0.0001 is 0.01%, so 0.05% is 0.0005.
OI_PRE_MIN = 0.10
OI_RISE_MIN = 0.30
OI_COVER_MAX = -0.10
FUNDING_HIGH = 0.0005
DELTA_OF_VOLUME = 0.01
VOL_RATIO_MIN = 2.0
BASIS_PRE_MAX = -5.0
LIQ_MULTIPLE = 3.0
LIQ_LONG_MIN_USD = 10_000.0
INDEPENDENT_RISE_MIN = 0.15
FOLLOW_MOVE_MIN = 0.03


def _index(digest):
    found = {}
    for phase in digest.get("phases", {}).values():
        for item in phase.get("metrics", []):
            found[item["id"]] = item["value"]
    for ctx in digest.get("context", {}).values():
        for phase in ctx.get("phases", {}).values():
            for item in phase.get("metrics", []):
                found[item["id"]] = item["value"]
    return found


def _number(values, identifier):
    value = values.get(identifier)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def _fired(label, rule, metrics):
    return {"tag": label, "rule": rule, "metrics": list(metrics)}


def _same_sign(left, right):
    return (left > 0 and right > 0) or (left < 0 and right < 0)


def match_tags(digest):
    """Tags that fire, in rule order. Each one records the metric ids it used."""
    values = _index(digest)
    pre_oi = _number(values, "pre.oi")
    rise_oi = _number(values, "rise.oi")
    rise_price = _number(values, "rise.price")
    fall_price = _number(values, "fall.price")
    funding_max = _number(values, "rise.funding_max")
    funding_avg = _number(values, "fall.funding_avg")
    delta = _number(values, "rise.delta")
    rise_volume = digest.get("phases", {}).get("rise", {}).get("volume_usd")
    rise_ratio = _number(values, "rise.vol_ratio")
    fall_ratio = _number(values, "fall.vol_ratio")
    basis = _number(values, "pre.basis_avg")
    long_usd = _number(values, "fall.liq_long")
    short_usd = _number(values, "fall.liq_short")
    btc_rise = _number(values, "btc.rise.price")
    btc_fall = _number(values, "btc.fall.price")
    tags = []
    if pre_oi is not None and pre_oi >= OI_PRE_MIN:
        tags.append(_fired("起涨前持仓先增", "起涨前持仓 ≥ +10%", ["pre.oi"]))
    if rise_oi is not None and rise_oi >= OI_RISE_MIN:
        tags.append(_fired("持仓随涨大增", "上涨期持仓 ≥ +30%", ["rise.oi"]))
    if (
        rise_price is not None
        and rise_oi is not None
        and rise_price > 0
        and rise_oi <= OI_COVER_MAX
    ):
        tags.append(
            _fired("空头回补上涨", "上涨且持仓 ≤ −10%", ["rise.price", "rise.oi"])
        )
    if funding_max is not None and funding_max >= FUNDING_HIGH:
        tags.append(
            _fired("上涨期资金费走高", "上涨期资金费最高 ≥ 0.05%", ["rise.funding_max"])
        )
    if funding_avg is not None and funding_avg < 0:
        tags.append(
            _fired("回落期资金费转负", "回落期资金费均值 < 0", ["fall.funding_avg"])
        )
    if (
        delta is not None
        and isinstance(rise_volume, (int, float))
        and rise_volume > 0
        and abs(delta) >= DELTA_OF_VOLUME * rise_volume
    ):
        if delta > 0:
            tags.append(
                _fired(
                    "上涨期主动买入偏多",
                    "上涨期主动买差 ≥ 成交额的 1%",
                    ["rise.delta", "rise.vol_per_hour"],
                )
            )
        elif delta < 0:
            tags.append(
                _fired(
                    "上涨期主动卖出偏多",
                    "上涨期主动卖差 ≥ 成交额的 1%",
                    ["rise.delta", "rise.vol_per_hour"],
                )
            )
    if rise_ratio is not None and rise_ratio >= VOL_RATIO_MIN:
        tags.append(
            _fired("上涨放量", "上涨期每小时成交额 ≥ 起涨前的 2 倍", ["rise.vol_ratio"])
        )
    if fall_ratio is not None and fall_ratio >= VOL_RATIO_MIN:
        tags.append(
            _fired("回落放量", "回落期每小时成交额 ≥ 起涨前的 2 倍", ["fall.vol_ratio"])
        )
    if basis is not None and basis <= BASIS_PRE_MAX:
        tags.append(_fired("起涨前贴水", "起涨前基差均值 ≤ −5 bps", ["pre.basis_avg"]))
    if (
        long_usd is not None
        and short_usd is not None
        and long_usd >= LIQ_MULTIPLE * short_usd
        and long_usd >= LIQ_LONG_MIN_USD
    ):
        tags.append(
            _fired(
                "多头爆仓集中",
                "回落期多头爆仓 ≥ 空头的 3 倍且 ≥ $10K",
                ["fall.liq_long", "fall.liq_short"],
            )
        )
    if (
        rise_price is not None
        and btc_rise is not None
        and rise_price >= INDEPENDENT_RISE_MIN
        and btc_rise <= 0
    ):
        tags.append(
            _fired(
                "独立于大盘",
                "上涨 ≥ +15% 且 BTC 上涨 ≤ 0",
                ["rise.price", "btc.rise.price"],
            )
        )
    if (
        None not in (rise_price, fall_price, btc_rise, btc_fall)
        and _same_sign(rise_price, btc_rise)
        and _same_sign(fall_price, btc_fall)
        and abs(btc_rise) >= FOLLOW_MOVE_MIN
        and abs(btc_fall) >= FOLLOW_MOVE_MIN
    ):
        tags.append(
            _fired(
                "跟随大盘",
                "涨跌方向与 BTC 相同，且 BTC 涨跌绝对值在上涨和回落都 ≥ 3%",
                ["rise.price", "fall.price", "btc.rise.price", "btc.fall.price"],
            )
        )
    return tags

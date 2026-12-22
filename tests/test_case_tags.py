"""Each case-tags-v1 rule at, above and below its threshold."""

from backend.library.tags import (
    BASIS_PRE_MAX,
    DELTA_OF_VOLUME,
    FOLLOW_MOVE_MIN,
    FUNDING_HIGH,
    INDEPENDENT_RISE_MIN,
    LIQ_LONG_MIN_USD,
    OI_COVER_MAX,
    OI_PRE_MIN,
    OI_RISE_MIN,
    TAGS_VERSION,
    VOL_RATIO_MIN,
    match_tags,
)


def digest(values, volume=None):
    phases = {
        name: {"metrics": [], "volume_usd": None}
        for name in ("pre", "rise", "fall", "launch")
    }
    phases["rise"]["volume_usd"] = volume
    context = {
        "btc": {
            "symbol": "BTC-USDT-SWAP",
            "phases": {name: {"metrics": []} for name in phases},
        }
    }
    for identifier, value in values.items():
        item = {"id": identifier, "value": value, "display": "x"}
        if identifier.startswith("btc."):
            _, phase, _name = identifier.split(".")
            context["btc"]["phases"][phase]["metrics"].append(item)
        else:
            phase, _name = identifier.split(".")
            phases[phase]["metrics"].append(item)
    return {"phases": phases, "context": context}


def names(values, volume=None):
    return [item["tag"] for item in match_tags(digest(values, volume))]


def test_version_is_the_v1_string():
    assert TAGS_VERSION == "case-tags-v1"


def test_each_rule_at_above_and_below_its_threshold():
    expectations = [
        ("pre oi at", {"pre.oi": OI_PRE_MIN}, None, ["起涨前持仓先增"]),
        ("pre oi above", {"pre.oi": OI_PRE_MIN + 0.01}, None, ["起涨前持仓先增"]),
        ("pre oi below", {"pre.oi": OI_PRE_MIN - 0.001}, None, []),
        ("pre oi missing", {}, None, []),
        ("rise oi at", {"rise.oi": OI_RISE_MIN}, None, ["持仓随涨大增"]),
        ("rise oi below", {"rise.oi": OI_RISE_MIN - 0.001}, None, []),
        (
            "short cover at",
            {"rise.price": 0.01, "rise.oi": OI_COVER_MAX},
            None,
            ["空头回补上涨"],
        ),
        (
            "short cover oi above the cut",
            {"rise.price": 0.01, "rise.oi": OI_COVER_MAX + 0.001},
            None,
            [],
        ),
        (
            "short cover flat price",
            {"rise.price": 0, "rise.oi": OI_COVER_MAX},
            None,
            [],
        ),
        (
            "funding at",
            {"rise.funding_max": FUNDING_HIGH},
            None,
            ["上涨期资金费走高"],
        ),
        (
            "funding below",
            {"rise.funding_max": FUNDING_HIGH - 0.0000001},
            None,
            [],
        ),
        ("funding fall at zero", {"fall.funding_avg": 0}, None, []),
        (
            "funding fall negative",
            {"fall.funding_avg": -0.0000001},
            None,
            ["回落期资金费转负"],
        ),
        (
            "delta buy at",
            {"rise.delta": DELTA_OF_VOLUME * 1000},
            1000,
            ["上涨期主动买入偏多"],
        ),
        (
            "delta buy below",
            {"rise.delta": DELTA_OF_VOLUME * 1000 - 0.01},
            1000,
            [],
        ),
        (
            "delta sell at",
            {"rise.delta": -DELTA_OF_VOLUME * 1000},
            1000,
            ["上涨期主动卖出偏多"],
        ),
        ("delta zero volume", {"rise.delta": 10}, 0, []),
        ("delta missing volume", {"rise.delta": 10}, None, []),
        ("rise volume at", {"rise.vol_ratio": VOL_RATIO_MIN}, None, ["上涨放量"]),
        ("rise volume below", {"rise.vol_ratio": VOL_RATIO_MIN - 0.01}, None, []),
        (
            "fall volume above",
            {"fall.vol_ratio": VOL_RATIO_MIN + 1},
            None,
            ["回落放量"],
        ),
        ("basis at", {"pre.basis_avg": BASIS_PRE_MAX}, None, ["起涨前贴水"]),
        ("basis above", {"pre.basis_avg": BASIS_PRE_MAX + 0.01}, None, []),
        (
            "liq at the multiple and the floor",
            {"fall.liq_long": LIQ_LONG_MIN_USD, "fall.liq_short": 0},
            None,
            ["多头爆仓集中"],
        ),
        (
            "liq below the multiple",
            {"fall.liq_long": 30_000, "fall.liq_short": 10_001},
            None,
            [],
        ),
        (
            "liq below the dollar floor",
            {"fall.liq_long": LIQ_LONG_MIN_USD - 1, "fall.liq_short": 0},
            None,
            [],
        ),
        ("liq short missing", {"fall.liq_long": 50_000}, None, []),
        (
            "independent at",
            {"rise.price": INDEPENDENT_RISE_MIN, "btc.rise.price": 0},
            None,
            ["独立于大盘"],
        ),
        (
            "independent price below",
            {"rise.price": INDEPENDENT_RISE_MIN - 0.001, "btc.rise.price": -0.1},
            None,
            [],
        ),
        (
            "independent btc up",
            {"rise.price": 0.2, "btc.rise.price": 0.001},
            None,
            [],
        ),
        (
            "follow at",
            {
                "rise.price": 0.01,
                "fall.price": -0.01,
                "btc.rise.price": FOLLOW_MOVE_MIN,
                "btc.fall.price": -FOLLOW_MOVE_MIN,
            },
            None,
            ["跟随大盘"],
        ),
        (
            "follow btc too small",
            {
                "rise.price": 0.04,
                "fall.price": -0.04,
                "btc.rise.price": FOLLOW_MOVE_MIN - 0.001,
                "btc.fall.price": -0.04,
            },
            None,
            [],
        ),
        (
            "follow opposite sign",
            {
                "rise.price": -0.04,
                "fall.price": -0.04,
                "btc.rise.price": 0.04,
                "btc.fall.price": -0.04,
            },
            None,
            [],
        ),
    ]
    for name, values, volume, expected in expectations:
        assert names(values, volume) == expected, name


def test_fired_tags_record_metric_ids_and_do_not_treat_null_as_zero():
    fired = match_tags(
        digest(
            {
                "rise.oi": None,
                "pre.oi": 0.2,
                "rise.price": 0.2,
                "btc.rise.price": -0.01,
            }
        )
    )
    by_name = {item["tag"]: item for item in fired}
    assert "持仓随涨大增" not in by_name
    assert by_name["起涨前持仓先增"]["metrics"] == ["pre.oi"]
    assert by_name["独立于大盘"]["metrics"] == ["rise.price", "btc.rise.price"]
    assert "rule" in by_name["独立于大盘"]

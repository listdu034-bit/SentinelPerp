"""Pure rules, thresholds, Kleene logic and production observations."""

import pytest
from test_rolling_features import SYMBOL, T

from backend.analysis.rules import evaluate
from backend.features.rolling import RollingFeature


def feature(**updates):
    row = RollingFeature(
        symbol=SYMBOL,
        time=T,
        is_final=True,
        price_change_pct_24h=4,
        price_change_pct_24h_status="VALID",
        oi_change_pct_24h=13,
        oi_change_pct_24h_status="VALID",
        price_change_pct_1h=2,
        price_change_pct_1h_status="VALID",
        oi_change_pct_1h=2,
        oi_change_pct_1h_status="VALID",
        funding_percentile_7d=95,
        funding_percentile_7d_status="VALID",
        trade_status_24h="VALID",
        delta_usd_24h=-10,
        volume_usd_24h=100,
    )
    return row.model_copy(update=updates)


def test_production_blur_and_aztec():
    blur = evaluate(
        feature(
            price_change_pct_24h=6.944,
            oi_change_pct_24h=-6.5357,
            price_change_pct_1h=-0.6914,
            oi_change_pct_1h=0.1628,
            delta_usd_24h=-137148.34,
            volume_usd_24h=2524657.98,
            funding_percentile_7d=None,
            funding_percentile_7d_status="INSUFFICIENT_HISTORY",
        )
    )
    assert [r.verdict for r in blur] == ["TRIGGERED", "NOT_TRIGGERED", "TRIGGERED"]
    assert blur[0].label == "P+O-"
    assert blur[0].extra.quadrant_1h.label == "neutral"
    assert blur[2].label == "上涨但卖方主导"
    aztec = evaluate(
        feature(
            oi_change_pct_24h=14.4699,
            price_change_pct_24h=2.2158,
            funding_percentile_7d=None,
            funding_percentile_7d_status="INSUFFICIENT_HISTORY",
        )
    )
    assert aztec[1].verdict == "INSUFFICIENT"


@pytest.mark.parametrize(
    "price,oi,label,verdict",
    [
        (3, 3, "P+O+", "TRIGGERED"),
        (3, -3, "P+O-", "TRIGGERED"),
        (-3, 3, "P-O+", "TRIGGERED"),
        (-3, -3, "P-O-", "TRIGGERED"),
        (2.999, 3, "neutral", "NOT_TRIGGERED"),
        (3, 2.999, "neutral", "NOT_TRIGGERED"),
        (0, 3, "neutral", "NOT_TRIGGERED"),
        (3, 0, "neutral", "NOT_TRIGGERED"),
    ],
)
def test_quadrant_thresholds(price, oi, label, verdict):
    result = evaluate(feature(price_change_pct_24h=price, oi_change_pct_24h=oi))[0]
    assert (result.label, result.verdict) == (label, verdict)


@pytest.mark.parametrize(
    "updates,verdict",
    [
        (
            {
                "price_change_pct_24h": 2.999,
                "oi_change_pct_24h": 12,
                "funding_percentile_7d": 90,
            },
            "TRIGGERED",
        ),
        ({"price_change_pct_24h": 3}, "NOT_TRIGGERED"),
        ({"price_change_pct_24h": 2, "oi_change_pct_24h": 11.999}, "NOT_TRIGGERED"),
        ({"price_change_pct_24h": 2, "funding_percentile_7d": 89.999}, "NOT_TRIGGERED"),
        (
            {
                "price_change_pct_24h": 2,
                "funding_percentile_7d": None,
                "funding_percentile_7d_status": "INSUFFICIENT_HISTORY",
            },
            "INSUFFICIENT",
        ),
        ({"oi_change_pct_24h_status": "ENDPOINT_STALE"}, "NOT_TRIGGERED"),
        (
            {"price_change_pct_24h": 2, "oi_change_pct_24h_status": "ENDPOINT_STALE"},
            "INSUFFICIENT",
        ),
    ],
)
def test_crowding_kleene(updates, verdict):
    assert evaluate(feature(**updates))[1].verdict == verdict


@pytest.mark.parametrize(
    "price,delta,volume,trade,verdict,label",
    [
        (3, -5, 100, "VALID", "TRIGGERED", "上涨但卖方主导"),
        (-3, 5, 100, "VALID", "TRIGGERED", "下跌但买方主导"),
        (3, -4.999, 100, "VALID", "NOT_TRIGGERED", None),
        (-3, 4.999, 100, "VALID", "NOT_TRIGGERED", None),
        (2.999, -5, 100, "VALID", "NOT_TRIGGERED", None),
        (3, 0, 0, "VALID", "NOT_TRIGGERED", None),
        (3, None, 0, "ZERO", "NOT_TRIGGERED", None),
        (3, None, None, "INCOMPLETE", "INSUFFICIENT", None),
        (3, None, 0, "MISSING", "INSUFFICIENT", None),
        (0, None, None, "MISSING", "NOT_TRIGGERED", None),
        (3, -10, 100, "STALE", "INSUFFICIENT", None),
    ],
)
def test_flow_or_of_ands(price, delta, volume, trade, verdict, label):
    result = evaluate(
        feature(
            price_change_pct_24h=price,
            delta_usd_24h=delta,
            volume_usd_24h=volume,
            trade_status_24h=trade,
        )
    )[2]
    assert (result.verdict, result.label) == (verdict, label)
    if volume == 0 and trade in {"VALID", "ZERO"}:
        assert result.summary_inputs["ratio"] is None
        assert result.summary_inputs["no_flow"] is True
        assert result.summary_inputs["volume_usd_24h"] == 0
        for flow in (result.conditions[1], result.conditions[3]):
            assert flow.status == "ZERO" and flow.value == 0.0
            assert flow.ok is False
        assert result.conditions[-1].status == "ZERO"
        assert result.conditions[-1].value == 0.0
        assert result.conditions[-1].ok is True
    assert result.conditions[-1].op == "info"


@pytest.mark.parametrize("status", ["ENDPOINT_MISSING", "ENDPOINT_STALE", None])
def test_unknown_and_valid_false_keep_distinct(status):
    result = evaluate(feature(oi_change_pct_24h_status=status))[0]
    assert result.verdict == "INSUFFICIENT"
    assert result.conditions[1].value is None
    assert result.conditions[1].ok is None
    # A known false condition is decisive even when the other input is unknown.
    result = evaluate(
        feature(
            price_change_pct_24h=0,
            oi_change_pct_24h_status=status,
        )
    )[0]
    assert result.verdict == "NOT_TRIGGERED" and result.label is None


def test_one_hour_band_and_unknown_do_not_affect_main_verdict():
    result = evaluate(feature(price_change_pct_1h=1, oi_change_pct_1h=-1))[0]
    assert result.extra.quadrant_1h.label == "P+O-"
    result = evaluate(feature(oi_change_pct_1h_status="ENDPOINT_MISSING"))[0]
    assert result.extra.quadrant_1h.label is None
    assert result.verdict == "TRIGGERED"


def test_all_conditions_obey_validity_contract():
    for row in (
        feature(),
        feature(funding_percentile_7d_status=None),
        feature(volume_usd_24h=0, delta_usd_24h=0),
    ):
        for rule in evaluate(row):
            for c in rule.conditions:
                assert (c.ok is None) == (c.status not in {"VALID", "ZERO"})


@pytest.mark.parametrize(
    "updates",
    [
        {"volume_usd_24h": None},
        {"delta_usd_24h": None},
        {"volume_usd_24h": -1},
        {"volume_usd_24h": 1e-308, "delta_usd_24h": 1e308},
    ],
)
def test_valid_trade_with_invalid_numeric_input_is_not_invented(updates):
    result = evaluate(feature(**updates))[2]
    ratio = result.conditions[1]
    assert ratio.status == "INVALID" and ratio.value is None and ratio.ok is None
    assert result.verdict == "INSUFFICIENT"

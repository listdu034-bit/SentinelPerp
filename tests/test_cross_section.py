"""Sparse endpoint computation, aggregate combination and input finality."""

from datetime import timedelta

import pytest
from pydantic import ValidationError
from test_rolling_features import T, minute

from backend.features.cross_section import (
    CrossSectionFeature,
    aggregate_query,
    cross_section,
    read_bounds,
    settle_from,
)
from backend.features.rolling import ENDPOINTS, LIQUIDATIONS, TRADES, rolling

DEFAULT = (15, 60, 360, 1440, 4320)


def dump(rows, windows=DEFAULT, now=T + timedelta(hours=2), aggregates=()):
    return [
        row.model_dump(exclude_unset=True)
        for row in cross_section(aggregates, rows, windows, T, now)
    ]


def test_missing_current_symbol_union_and_empty():
    result = dump(
        [minute(-15, symbol="B"), minute(-4320, symbol="A")],
        aggregates=[
            dict(
                symbol="C",
                all_final=True,
                unsettled_present=0,
                **{
                    f"{g}_valid_minutes_{w}": 0
                    for g in ("trade", "liq")
                    for w in ("15m", "1h", "6h", "24h", "72h")
                },
            )
        ],
    )
    assert [r["symbol"] for r in result] == ["A", "B", "C"]
    for row in result:
        assert row["price_change_pct_72h_status"] == "ENDPOINT_MISSING"
        assert row["trade_status_15m"] == "MISSING"
        assert row["is_final"]
    assert dump([]) == []


@pytest.mark.parametrize("offset", [-360, -15, 0, -4320, -1440, -720])
def test_each_provisional_endpoint_affects_finality(offset):
    assert not dump([minute(offset, is_final=False)])[0]["is_final"]


def test_aggregate_finality_and_recent_hole_count():
    summary = dict(
        symbol="BTC-USDT-SWAP",
        all_final=True,
        unsettled_present=0,
        trade_valid_minutes_15m=0,
        liq_valid_minutes_15m=0,
    )
    assert dump([minute(0)], (15,), aggregates=[summary])[0]["is_final"]
    assert not dump([minute(0)], (15,), aggregates=[summary | {"all_final": False}])[0][
        "is_final"
    ]
    # At now=T+59min minutes T-1 and T are both unsettled.
    now = T + timedelta(minutes=59)
    assert not dump([minute(0)], (15,), now, aggregates=[summary])[0]["is_final"]
    assert dump(
        [minute(0)], (15,), now, aggregates=[summary | {"unsettled_present": 2}]
    )[0]["is_final"]
    assert settle_from(T + timedelta(minutes=60)) == T
    assert settle_from(T + timedelta(minutes=60, microseconds=-1)) == T - timedelta(
        minutes=1
    )
    assert not dump([minute(-4320)], (4320,), T)[0]["is_final"]
    assert dump([minute(-4320)], (4320,))[0]["is_final"]


def test_long_middle_provisional_is_now_an_input():
    rows = [minute(-2000, is_final=False), minute(0)]
    assert not dump(
        rows,
        aggregates=[
            dict(
                symbol=rows[0]["symbol"],
                all_final=False,
                unsettled_present=0,
                **{
                    f"{g}_valid_minutes_{w}": 0
                    for g in ("trade", "liq")
                    for w in ("15m", "1h", "6h", "24h", "72h")
                },
            )
        ],
    )[0]["is_final"]
    assert not rolling(rows, DEFAULT, T, T, T + timedelta(hours=2))[0].is_final


@pytest.mark.parametrize("windows", [(15,), (1440, 4320), DEFAULT])
def test_fields_and_closed_schema(windows):
    row = dump([minute(0)], windows)[0]
    for w, label in (
        (15, "15m"),
        (60, "1h"),
        (360, "6h"),
        (1440, "24h"),
        (4320, "72h"),
    ):
        for metric in ENDPOINTS:
            assert (f"{metric}_{label}" in row) == (w in windows)
        assert (f"delta_usd_{label}" in row) == (w in windows)
    assert ("oi_acceleration_24h" in row) == (1440 in windows)
    fields = CrossSectionFeature.model_json_schema()["properties"]
    assert not any("funding" in key for key in fields)
    assert all(
        f"{metric}_{label}" in fields
        for metric in (*TRADES, *LIQUIDATIONS)
        for label in ("24h", "72h")
    )
    with pytest.raises(ValidationError):
        CrossSectionFeature(**row, funding_percentile_7d=50)
    with pytest.raises(ValidationError):
        CrossSectionFeature(**(row | {"price_change_pct_15m": float("inf")}))


def test_validation_queries_and_no_lookahead():
    row = minute(0)
    assert dump([row, minute(1, is_final=False)]) == dump([row])
    for rows in (
        [row, row],
        [minute(0, time=T + timedelta(seconds=1))],
        [minute(0, time=T.replace(tzinfo=None))],
    ):
        with pytest.raises(ValueError):
            dump(rows)
    assert "market_features_status_1h" in aggregate_query((1440, 4320))
    with pytest.raises(ValueError):
        aggregate_query((16,))
    lower, points = read_bounds(T, DEFAULT)
    assert lower == T - timedelta(minutes=4320)
    assert points == [
        T - timedelta(minutes=i) for i in (4320, 1440, 720, 360, 60, 15, 0)
    ]

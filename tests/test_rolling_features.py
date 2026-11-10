"""Exact minute boundaries, reliability and endpoint precedence for read-time rolls."""

import random
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from backend.features.rolling import (
    ENDPOINTS,
    LIQUIDATIONS,
    TRADES,
    RollingFeature,
    rolling,
)

T = datetime(2026, 11, 9, tzinfo=timezone.utc)
SYMBOL = "BTC-USDT-SWAP"


def minute(offset, **changes):
    return (
        dict(
            time=T + timedelta(minutes=offset),
            symbol=SYMBOL,
            is_final=True,
            trade_status="VALID",
            liq_status="OBSERVED",
            book_status="VALID",
            oi_status="VALID",
            price_close=100 + offset,
            oi=200 + offset,
            bid_depth_10bps_usd=300 + offset,
            ask_depth_10bps_usd=400 + offset,
        )
        | dict.fromkeys((*TRADES, *LIQUIDATIONS), 2.0)
        | changes
    )


def history(w=15):
    return [minute(i) for i in range(-w, 1)]


def compute(rows, windows=(15,)):
    return rolling(rows, windows, T, T)[0].model_dump(exclude_unset=True)


def test_exact_boundary_oldest_endpoint_and_no_lookahead():
    rows = history()
    rows[0].update(delta_usd=999999, trade_status="PARTIAL")
    result = compute(rows)
    assert result["delta_usd_15m"] == 30
    assert result["trade_valid_minutes_15m"] == 15
    assert result["price_change_pct_15m"] == pytest.approx((100 / 85 - 1) * 100)
    # start-maxW is read for the pair, excluded from every sum.
    assert compute(rows[1:])["price_change_pct_15m_status"] == "ENDPOINT_MISSING"
    assert compute(rows + [minute(1, delta_usd=1e20, is_final=False)]) == result
    assert compute(list(reversed(rows))) == result


@pytest.mark.parametrize("state", ["MISSING", "PARTIAL", "INVALID", None, "ABSENT"])
def test_incomplete_trade_group(state):
    rows = history()
    if state == "ABSENT":
        del rows[4]
    else:
        rows[4]["trade_status"] = state
    value = compute(rows)
    assert value["trade_status_15m"] == "INCOMPLETE"
    assert value["trade_valid_minutes_15m"] == 14
    for key in TRADES:
        assert value[f"{key}_15m"] is None
    assert value["liq_valid_minutes_15m"] == (14 if state == "ABSENT" else 15)


def test_zero_missing_short_history_and_null_values():
    rows = history()
    for row in rows:
        row.update(trade_status="ZERO", liq_status="NONE_OBSERVED")
        row.update(dict.fromkeys((*TRADES, *LIQUIDATIONS), None))
    value = compute(rows)
    for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
        assert value[f"{group}_status_15m"] == "VALID"
        assert value[f"{group}_valid_minutes_15m"] == 15
        assert all(value[f"{key}_15m"] == 0 for key in metrics)
    rows[2]["liq_status"] = None
    assert compute(rows)["liq_valid_minutes_15m"] == 14
    assert compute(rows)["long_liq_usd_15m"] is None
    short = compute([minute(0)])
    assert short["trade_valid_minutes_15m"] == 1
    assert short["trade_status_15m"] == "INCOMPLETE"
    empty = compute([])
    assert empty["trade_status_15m"] == "MISSING"
    assert not empty["is_final"]
    broken = history()
    broken[1]["volume_usd"] = None
    assert compute(broken)["trade_valid_minutes_15m"] == 14


@pytest.mark.parametrize("metric", ENDPOINTS)
def test_endpoint_status_precedence(metric):
    field, status_key = ENDPOINTS[metric]
    value_key = metric + "_15m"
    status = value_key + "_status"
    rows = history()
    assert compute(rows)[status] == "VALID"
    rows[0][field] = 0
    assert compute(rows)[status] == "ZERO_BASE"
    assert compute(rows)[value_key] is None
    rows[0][field] = None
    assert compute(rows)[status] == "ENDPOINT_INVALID"
    if status_key:
        rows[0].update({field: 0, status_key: None})
        rows[-1][status_key] = "STALE"
        assert compute(rows)[status] == "ENDPOINT_STALE"
        assert compute(rows[1:])[status] == "ENDPOINT_MISSING"
        rows[-1][status_key] = "VALID"
        for invalid in (None, "INVALID", "MISSING"):
            rows[0][status_key] = invalid
            assert compute(rows)[status] == "ENDPOINT_INVALID"
    assert compute(rows[1:])[status] == "ENDPOINT_MISSING"


def test_depth_uses_book_status_not_top10_or_band_status():
    rows = history()
    rows[-1].update(
        bid_depth_10=1e20, obi_10bps_status="UNCOVERED", bid_depth_10bps_usd=570
    )
    value = compute(rows)
    assert value["bid_depth_10bps_change_pct_15m"] == 100
    rows[-1]["book_status"] = "STALE"
    assert compute(rows)["bid_depth_10bps_change_pct_15m_status"] == "ENDPOINT_STALE"


@pytest.mark.parametrize("side", ["bid", "ask"])
@pytest.mark.parametrize("index", [0, -1])
def test_valid_book_with_uncovered_null_depth_has_invalid_endpoint(side, index):
    rows = history()
    rows[index].update(
        book_status="VALID",
        obi_10bps_status="UNCOVERED",
        **{f"{side}_depth_10bps_usd": None},
    )
    value = compute(rows)
    key = f"{side}_depth_10bps_change_pct_15m"
    assert value[key] is None
    assert value[key + "_status"] == "ENDPOINT_INVALID"
    other_side = "ask" if side == "bid" else "bid"
    assert value[f"{other_side}_depth_10bps_change_pct_15m_status"] == "VALID"


@pytest.mark.parametrize("offset", [-15, -10, 0])
def test_provisional_window_or_endpoint(offset):
    rows = history()
    rows[offset + 15]["is_final"] = False
    assert not compute(rows)["is_final"]
    # Missing oldest endpoint also prevents finality, even with complete sums.
    assert not compute(history()[1:])["is_final"]


def test_precision_order_independence_and_requested_windows():
    rows = history(4320)
    for row in rows:
        row["delta_usd"] = 0.1
    rows[-3]["delta_usd"] = 1e16
    rows[-2]["delta_usd"] = -1e16
    value = compute(rows, (15, 60, 360, 1440, 4320))
    assert value["delta_usd_72h"] == 431.8
    random.Random(7).shuffle(rows)
    assert compute(rows, (4320, 1440, 360, 60, 15)) == value
    assert "delta_usd_1h" not in compute(history())


def test_input_validation_and_closed_response_contract():
    with pytest.raises(ValidationError):
        RollingFeature(time=T, symbol=SYMBOL, is_final=False, invented=1)
    for windows in ((), (14,), (15.0,)):
        with pytest.raises(ValueError):
            compute(history(), windows)
    with pytest.raises(ValueError, match="Duplicate"):
        compute(history() + [minute(0)])
    with pytest.raises(ValueError, match="one symbol"):
        compute(history() + [minute(-16, symbol="ETH-USDT-SWAP")], (60,))
    for start, end in ((T, T - timedelta(minutes=1)), (T, T + timedelta(days=2))):
        with pytest.raises(ValueError):
            rolling([], (15,), start, end)
    with pytest.raises(ValueError, match="minute-aligned"):
        rolling([], (15,), T, T + timedelta(seconds=1))
    with pytest.raises(ValueError, match="timezone"):
        rolling([], (15,), T.replace(tzinfo=None), T)

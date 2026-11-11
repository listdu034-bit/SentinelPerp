"""Reliability boundaries: absence, real zero, observed bad data and true source age."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.features.calculator import calculate_features, trade_source_status
from backend.features.models import MarketFeature1Min

MINUTE = datetime(2026, 11, 7, 6, 8, tzinfo=timezone.utc)
END = MINUTE + timedelta(minutes=1)


def complete_sources():
    return dict(
        candles=[dict(time=MINUTE, open=100, high=101, low=99, close=100, volume=10)],
        trades=dict(
            time=END - timedelta(seconds=1),
            trade_count=2,
            quantity=10,
            buy_notional=600,
            sell_notional=400,
        ),
        cvd=3000,
        oi=dict(time=END - timedelta(seconds=10), open_interest=100),
        funding=dict(time=END - timedelta(seconds=50), funding_rate=0.001),
        book=dict(
            time=END - timedelta(microseconds=1),
            book_timestamp=END - timedelta(seconds=24),
            bids=[[99, 1]],
            asks=[[101, 1]],
        ),
        liquidations=dict(time=None, liq_count=0),
    )


@pytest.mark.parametrize(
    "volume,quantity,count,expected",
    [
        (None, 10, 1, "UNKNOWN"),
        (None, 0, 0, "UNKNOWN"),
        (0, 0, 0, "ZERO"),
        (1, 0, 0, "MISSING"),
        (10, 9, 1, "PARTIAL"),
        (10, 10, 1, "VALID"),
        (10, 11, 1, "INVALID"),
        (0, "0.000000001", 1, "INVALID"),
        ("0.000000001", 0, 0, "MISSING"),
        (1, "1.00000001", 1, "VALID"),
        (1, "1.000000011", 1, "INVALID"),
        (1, "0.99999999", 1, "VALID"),
        (1, "0.999999989", 1, "PARTIAL"),
        ("1000000000", "1000000001", 1, "VALID"),
        ("1000000000", "1000000001.01", 1, "INVALID"),
    ],
)
def test_trade_boundaries(volume, quantity, count, expected):
    candle = None if volume is None else {"volume": Decimal(str(volume))}
    assert (
        trade_source_status(candle, dict(quantity=quantity, trade_count=count))
        == expected
    )


def test_zero_keeps_daily_cvd_and_ratios_undefined():
    s = complete_sources()
    s["candles"][0]["volume"] = 0
    s["trades"] = dict(time=None, trade_count=0, quantity=0)
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 0.01)
    assert r.trade_status == "ZERO" and r.trade_count == 0
    assert r.buy_volume_usd == r.sell_volume_usd == r.delta_usd == r.volume_usd == 0
    assert r.cvd == 30
    assert r.buy_sell_ratio is r.avg_trade_size_usd is r.oi_volume_ratio is None
    assert r.coverage == r.quality == 1 and r.source_flags == 31
    assert r.liq_status == "NONE_OBSERVED" and r.liq_count is None


@pytest.mark.parametrize("key,threshold", [("book", 30), ("oi", 60), ("funding", 120)])
@pytest.mark.parametrize(
    "offset,status", [(-0.001, "VALID"), (0, "VALID"), (0.001, "STALE")]
)
def test_source_age_boundaries(key, threshold, offset, status):
    s = complete_sources()
    stamp = END - timedelta(seconds=threshold + offset)
    s[key]["book_timestamp" if key == "book" else "time"] = stamp
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert getattr(r, key + "_status") == status and getattr(r, key + "_time") == stamp
    if status == "STALE":
        assert r.coverage == 0.8 and r.quality == 0.8
        if key == "book":
            assert r.obi == -0.01 and r.age_seconds == 50
        if key == "oi":
            assert r.oi is r.oi_delta is r.oi_change_pct is None
        if key == "funding":
            assert r.funding_rate is r.funding_trend is None


def test_legacy_book_uses_time_and_missing_differs_from_stale():
    s = complete_sources()
    s["book"].pop("book_timestamp")
    s["book"]["time"] = MINUTE
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.book_status == "STALE" and r.book_time == MINUTE and r.obi == -0.01
    s["book"] = s["oi"] = s["funding"] = None
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.book_status == r.oi_status == r.funding_status == "MISSING"
    assert r.book_time is r.oi_time is r.funding_time is None
    assert r.oi is r.oi_delta is r.oi_change_pct is None


def test_bad_0608_minute_is_not_scored_as_complete_before_trade_repair():
    s = complete_sources()
    good = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    s["trades"].update(quantity=6, buy_notional=200, sell_notional=400)
    bad = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert good.quality == 1 and bad.trade_status == "PARTIAL" and bad.quality == 0.8
    assert bad.delta_usd == -200 and bad.trade_count == 2
    assert bad.source_flags == 29 and bad.coverage == 0.8
    s["trades"] = dict(time=None, trade_count=0, quantity=0)
    missing = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert missing.trade_status == "MISSING" and missing.trade_count is None
    assert missing.delta_usd is missing.volume_usd is missing.cvd is None


def test_unknown_invalid_keep_observed_values_liq_not_coverage():
    s = complete_sources()
    s["candles"] = []
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.trade_status == "UNKNOWN" and r.delta_usd == 200 and r.coverage == 0.6
    s = complete_sources()
    s["trades"]["quantity"] = 11
    s["liquidations"] = dict(
        time=MINUTE, liq_count=1, long_notional=10, short_notional=0
    )
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.trade_status == "INVALID" and r.trade_count == 2 and r.delta_usd == 200
    assert r.liq_status == "OBSERVED" and r.source_flags == 61 and r.coverage == 0.8


def test_old_api_rows_default_to_not_evaluated():
    r = MarketFeature1Min(
        time=MINUTE,
        symbol="BTC-USDT-SWAP",
        coverage=0.7,
        quality=0.8,
        age_seconds=1,
        source_flags=31,
    )
    assert r.trade_status is r.oi_status is r.funding_status is r.book_status is None
    assert r.liq_status is None


def test_0608_real_legacy_book_age_and_pre_repair_partial_scenario():
    # Real production book: 06:08:01.701 (legacy NULL ts), close 06:09.
    # The original missing-trade set is unavailable after repair; emulate a gap.
    s = complete_sources()
    s["book"]["book_timestamp"] = None
    s["book"]["time"] = MINUTE + timedelta(seconds=1.701)
    s["trades"]["quantity"] = 6
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.trade_status == "PARTIAL" and r.book_status == "STALE"
    assert r.quality == 0.6 and r.age_seconds == 58
    s["trades"]["quantity"] = 10
    r = calculate_features("BTC-USDT-SWAP", MINUTE, s, 1)
    assert r.trade_status == "VALID" and r.quality == 0.8

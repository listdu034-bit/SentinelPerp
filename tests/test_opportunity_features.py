"""Feature definitions, eligibility, and cross-sectional ranks."""

from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from backend.opportunities.features import (
    ALREADY_MOVING_RETURN,
    BTC_SYMBOL,
    EXTRA_FEATURES,
    FEATURE_NAMES,
    build,
)
from backend.storage.collection_modes import reference

UTC = timezone.utc
START = datetime(2026, 11, 1, tzinfo=UTC)


def _hours(count, start=START):
    return [start + timedelta(hours=offset) for offset in range(count)]


def _row(hour, symbol, **values):
    row = {
        "hour": hour,
        "symbol": symbol,
        "close": 100.0,
        "high": 101.0,
        "low": 99.0,
        "volume_usd": 10.0,
        "trade_volume_usd": 8.0,
        "delta_usd": 1.0,
        "oi_usd": 1000.0,
        "funding_avg": 0.001,
        "basis_avg": 1.0,
        "obi_10bps_avg": 0.1,
        "long_liq_usd": 1.0,
        "short_liq_usd": 1.0,
        "account_ls_last": 1.0,
        "top_account_ls_last": 1.0,
    }
    row.update(values)
    return row


def _flat(symbol, count, **values):
    return [_row(hour, symbol, **values) for hour in _hours(count)]


def _at(frame, hour, symbol):
    return frame.loc[(pd.Timestamp(hour), symbol)]


def test_drawdowns_use_complete_trailing_highs_without_changing_model_features():
    symbol = "SOL-USDT-SWAP"
    hours = _hours(75)
    rows = [_row(hour, symbol, high=100) for hour in hours]
    rows[2]["high"] = None
    rows[3]["high"] = 200
    rows[73]["high"] = 125
    rows[74]["high"] = 150
    frame = build(rows, [])
    assert np.isnan(_at(frame, hours[23], symbol)["dd_high24"])
    assert _at(frame, hours[26], symbol)["dd_high24"] == pytest.approx(-0.5)
    assert np.isnan(_at(frame, hours[73], symbol)["dd_high72"])
    assert _at(frame, hours[73], symbol)["dd_high24"] == pytest.approx(-0.2)
    assert _at(frame, hours[74], symbol)["dd_high24"] == pytest.approx(100 / 150 - 1)
    assert _at(frame, hours[74], symbol)["dd_high72"] == pytest.approx(-0.5)
    assert not set(EXTRA_FEATURES).intersection(FEATURE_NAMES)
    assert [name for name in frame if name.startswith("rank_")] == [
        f"rank_{name}" for name in FEATURE_NAMES
    ]


def test_each_definition_on_a_flat_panel_and_a_step():
    hours = _hours(200)
    rows = _flat("SOL-USDT-SWAP", 200)
    rows += _flat(BTC_SYMBOL, 200, close=50.0, high=55.0, low=45.0)
    frame = build(rows, [])
    last = hours[-1]
    got = _at(frame, last, "SOL-USDT-SWAP")
    assert got["r1"] == pytest.approx(0)
    assert got["r6"] == pytest.approx(0)
    assert got["r24"] == pytest.approx(0)
    assert got["r72"] == pytest.approx(0)
    assert got["oi6"] == pytest.approx(0)
    assert got["oi24"] == pytest.approx(0)
    assert got["oi6_minus_r6"] == pytest.approx(0)
    assert got["fund24"] == pytest.approx(0.001)
    assert got["fund_last"] == pytest.approx(0.001)
    assert got["vratio6"] == pytest.approx(1)
    assert got["vratio24_7d"] == pytest.approx(1)
    ratio = build(_volume_panel(), [])
    assert _at(ratio, hours[23], "SOL-USDT-SWAP")["vratio6"] == pytest.approx(2)
    week = build(_week_panel(), [])
    assert _at(week, hours[167], "SOL-USDT-SWAP")["vratio24_7d"] == pytest.approx(2)
    sparse = build(_sparse_week_panel(present=72), [])
    assert _at(sparse, hours[167], "SOL-USDT-SWAP")["vratio24_7d"] == pytest.approx(2)
    missing = build(_sparse_week_panel(present=71), [])
    assert np.isnan(_at(missing, hours[167], "SOL-USDT-SWAP")["vratio24_7d"])
    assert got["dnorm6"] == pytest.approx(6 / 48)
    assert got["dnorm24"] == pytest.approx(24 / 192)
    assert got["basis6"] == pytest.approx(1)
    assert got["basis24"] == pytest.approx(1)
    assert got["obi6"] == pytest.approx(0.1)
    assert got["liq_short_share24"] == pytest.approx(0.5)
    assert got["liq24_over_vol"] == pytest.approx(48 / 240)
    assert got["ls_chg24"] == pytest.approx(0)
    assert got["tls_chg24"] == pytest.approx(0)
    btc = _at(frame, last, BTC_SYMBOL)
    assert got["excess24"] == pytest.approx(got["r24"] - btc["r24"])
    assert got["range24"] == pytest.approx(101 / 99 - 1)
    assert got["dist_low72"] == pytest.approx(100 / 99 - 1)
    assert got["log_vol24"] == pytest.approx(np.log10(240))


def _volume_panel():
    hours = _hours(24)
    rows = []
    for hour in hours[:18]:
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=1.0))
    for hour in hours[18:]:
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=2.0))
    return rows


def _week_panel():
    hours = _hours(168)
    rows = []
    for hour in hours[:144]:
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=2.0))
    for hour in hours[144:]:
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=4.0))
    return rows


def _sparse_week_panel(present):
    hours = _hours(168)
    rows = []
    for offset, hour in enumerate(hours[:144]):
        volume = 2.0 if offset < present else None
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=volume))
    for hour in hours[144:]:
        rows.append(_row(hour, "SOL-USDT-SWAP", volume_usd=4.0))
    return rows


def test_returns_funding_and_ratio_changes_use_only_past_buckets():
    hours = _hours(80)
    rows = []
    for offset, hour in enumerate(hours):
        close = 100.0 if offset < 50 else 110.0
        oi = 1000.0 if offset < 40 else 1100.0
        rows.append(_row(hour, "SOL-USDT-SWAP", close=close, oi_usd=oi))
    frame = build(rows, [])
    now = hours[60]
    got = _at(frame, now, "SOL-USDT-SWAP")
    assert got["r1"] == pytest.approx(0)
    assert got["r6"] == pytest.approx(0)
    assert got["r24"] == pytest.approx(110 / 100 - 1)
    assert got["oi6"] == pytest.approx(0)
    assert got["oi24"] == pytest.approx(1100 / 1000 - 1)
    assert got["oi6_minus_r6"] == pytest.approx(got["oi6"] - got["r6"])
    # 12 of the last 24 funding observations.
    partial = []
    for offset, hour in enumerate(hours[:24]):
        funding = 0.002 if offset < 12 else None
        partial.append(_row(hour, "SOL-USDT-SWAP", funding_avg=funding))
    funded = _at(build(partial, []), hours[23], "SOL-USDT-SWAP")
    assert funded["fund24"] == pytest.approx(0.002)
    assert funded["fund_last"] is None or np.isnan(funded["fund_last"])
    too_few = []
    for offset, hour in enumerate(hours[:24]):
        funding = 0.002 if offset < 11 else None
        too_few.append(_row(hour, "SOL-USDT-SWAP", funding_avg=funding))
    assert np.isnan(_at(build(too_few, []), hours[23], "SOL-USDT-SWAP")["fund24"])


def test_long_short_change_forward_fills_at_most_three_hours():
    hours = _hours(30)
    rows = [_row(hour, "SOL-USDT-SWAP", account_ls_last=2.0) for hour in hours]
    rows.append(_row(hours[0], "SOL-USDT-SWAP", account_ls_last=1.0))
    for hour in hours[1:4]:
        rows.append(_row(hour, "SOL-USDT-SWAP", account_ls_last=None))
    got = _at(build(rows, []), hours[24], "SOL-USDT-SWAP")
    assert got["ls_chg24"] == pytest.approx(2 / 1 - 1)
    gap = [_row(hours[0], "SOL-USDT-SWAP", close=10.0)]
    for hour in hours[1:5]:
        gap.append(_row(hour, "SOL-USDT-SWAP", close=None))
    filled = build(gap, [])
    assert _at(filled, hours[3], "SOL-USDT-SWAP")["r1"] == pytest.approx(0)
    assert np.isnan(_at(filled, hours[4], "SOL-USDT-SWAP")["close"]) or np.isnan(
        _at(filled, hours[4], "SOL-USDT-SWAP")["r1"]
    )
    assert np.isnan(_at(filled, hours[4], "SOL-USDT-SWAP")["r1"])


def test_missing_inputs_and_zero_denominators_are_nan_not_inf():
    hours = _hours(30)
    rows = [
        _row(hour, "SOL-USDT-SWAP", close=0.0 if hour == hours[9] else 10.0)
        for hour in hours
    ]
    got = _at(build(rows, []), hours[10], "SOL-USDT-SWAP")
    assert np.isnan(got["r1"])
    assert not np.isinf(got[list(FEATURE_NAMES)].to_numpy(dtype=float)).any()
    zeros = [
        _row(hour, "SOL-USDT-SWAP", volume_usd=0.0, trade_volume_usd=0.0)
        for hour in hours
    ]
    silent = _at(build(zeros, []), hours[-1], "SOL-USDT-SWAP")
    assert np.isnan(silent["vratio6"])
    assert np.isnan(silent["dnorm6"])
    assert np.isnan(silent["log_vol24"])
    liquid = [
        _row(hour, "SOL-USDT-SWAP", long_liq_usd=0.0, short_liq_usd=0.0)
        for hour in hours
    ]
    assert np.isnan(
        _at(build(liquid, []), hours[-1], "SOL-USDT-SWAP")["liq_short_share24"]
    )
    values = build(rows, []).loc[:, list(FEATURE_NAMES)].to_numpy(dtype=float)
    assert not np.isinf(values).any()


def test_future_bucket_does_not_change_features_at_t():
    rows = _flat("SOL-USDT-SWAP", 80)
    hour = _hours(80)[60]
    before = build(rows, [])
    changed = [
        row
        if row["hour"] != hour + timedelta(hours=1)
        else _row(
            row["hour"],
            row["symbol"],
            close=999.0,
            high=1000.0,
            low=1.0,
            volume_usd=1_000_000.0,
            oi_usd=5.0,
            funding_avg=9.0,
            delta_usd=-50.0,
            long_liq_usd=80.0,
            short_liq_usd=1.0,
        )
        for row in rows
    ]
    after = build(changed, [])
    left = before.xs(pd.Timestamp(hour), level="hour")
    right = after.xs(pd.Timestamp(hour), level="hour")
    left_values = left[list(FEATURE_NAMES)].to_numpy(dtype=float)
    right_values = right[list(FEATURE_NAMES)].to_numpy(dtype=float)
    assert np.allclose(left_values, right_values, equal_nan=True)
    later = hour + timedelta(hours=1)
    assert _at(before, later, "SOL-USDT-SWAP")["r1"] != pytest.approx(
        _at(after, later, "SOL-USDT-SWAP")["r1"]
    )


def test_eligibility_already_moving_and_ranks():
    hours = _hours(40)
    specs = {
        "A": 100.0,
        "C": 105.0,
        "B": 110.0,
        "HOT": 130.0,
    }
    rows = []
    for symbol, last_close in specs.items():
        for offset, hour in enumerate(hours):
            close = 100.0 if offset < 24 else last_close
            funding = None if symbol == "A" else 0.001
            rows.append(_row(hour, symbol, close=close, funding_avg=funding))
    for hour in hours:
        rows.append(_row(hour, BTC_SYMBOL, close=110.0 if hour >= hours[24] else 100.0))
    modes = [
        {
            "symbol": BTC_SYMBOL,
            "mode": "reference",
            "valid_from": START,
            "valid_to": None,
        }
    ]
    frame = build(rows, modes)
    hour = hours[-1]
    a = _at(frame, hour, "A")
    b = _at(frame, hour, "B")
    c = _at(frame, hour, "C")
    hot = _at(frame, hour, "HOT")
    btc = _at(frame, hour, BTC_SYMBOL)
    assert a["eligible"] and c["eligible"] and b["eligible"]
    assert hot["eligible"] and hot["already_moving"]
    assert not btc["eligible"]
    assert btc["reference"]
    assert hot["r24"] >= ALREADY_MOVING_RETURN
    assert not a["already_moving"]
    assert a["rank_r24"] == pytest.approx(1 / 3)
    assert c["rank_r24"] == pytest.approx(2 / 3)
    assert b["rank_r24"] == pytest.approx(1)
    assert np.isnan(hot["rank_r24"])
    assert np.isnan(btc["rank_r24"])
    assert a["rank_fund24"] == pytest.approx(0.5)
    assert b["excess24"] == pytest.approx(b["r24"] - btc["r24"])
    # A symbol missing vratio6 is not eligible and does not take a rank.
    quiet = []
    for offset, stamp in enumerate(hours):
        volume = None if offset == len(hours) - 1 else 10.0
        quiet.append(_row(stamp, "A", volume_usd=volume))
        quiet.append(_row(stamp, "B", close=110.0 if offset >= 24 else 100.0))
    ranked = build(quiet, [])
    assert not _at(ranked, hour, "A")["eligible"]
    assert np.isnan(_at(ranked, hour, "A")["rank_r24"])
    assert _at(ranked, hour, "B")["rank_r24"] == pytest.approx(1)


def test_reference_intervals_are_applied_once_per_symbol():
    hours = _hours(6)
    rows = []
    for symbol in ("SOL-USDT-SWAP", "ETH-USDT-SWAP"):
        rows.extend(_row(hour, symbol) for hour in hours)
    modes = [
        {
            "symbol": "SOL-USDT-SWAP",
            "mode": "reference",
            "valid_from": hours[2],
            "valid_to": hours[4],
        },
        {
            "symbol": "SOL-USDT-SWAP",
            "mode": "reference",
            "valid_from": hours[5],
            "valid_to": None,
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "mode": "reference",
            "valid_from": hours[0],
            "valid_to": None,
        },
    ]
    frame = build(rows, modes)
    for symbol in ("SOL-USDT-SWAP", "ETH-USDT-SWAP"):
        for hour in hours:
            assert _at(frame, hour, symbol)["reference"] == reference(
                modes, symbol, hour
            )
    assert not _at(frame, hours[1], "SOL-USDT-SWAP")["reference"]
    assert _at(frame, hours[2], "SOL-USDT-SWAP")["reference"]
    assert not _at(frame, hours[4], "SOL-USDT-SWAP")["reference"]
    assert _at(frame, hours[5], "SOL-USDT-SWAP")["reference"]


def test_build_keeps_column_order_index_order_and_nans():
    """Ragged hours stay in (hour, symbol) order and absent hours stay out."""
    hours = _hours(4)
    shifted = datetime(2026, 11, 1, 2, tzinfo=timezone(timedelta(hours=2)))
    rows = [
        _row(hours[0], "SOL-USDT-SWAP", close=100.0, funding_avg=0.001),
        _row(shifted, "SOL-USDT-SWAP", close=999.0, funding_avg=0.001),
        _row(hours[1], "SOL-USDT-SWAP", close=110.0, funding_avg="nope"),
        _row(hours[3], "SOL-USDT-SWAP", close=130.0, funding_avg=0.002),
        _row(hours[0], "ETH-USDT-SWAP", close=1.0),
        _row(hours[0], "ETH-USDT-SWAP", close=7.0),
        _row(hours[0], BTC_SYMBOL, close=50.0),
        _row(hours[3], BTC_SYMBOL, close=55.0),
    ]
    modes = [
        {
            "symbol": BTC_SYMBOL,
            "mode": "reference",
            "valid_from": hours[0],
            "valid_to": hours[3],
        }
    ]
    frame = build(rows, modes)
    assert list(frame.columns) == [
        *FEATURE_NAMES,
        *EXTRA_FEATURES,
        "close",
        "high",
        "low",
        "reference",
        "eligible",
        "already_moving",
        *(f"rank_{name}" for name in FEATURE_NAMES),
    ]
    assert list(frame.index) == [
        (pd.Timestamp(hours[0]), BTC_SYMBOL),
        (pd.Timestamp(hours[0]), "ETH-USDT-SWAP"),
        (pd.Timestamp(hours[0]), "SOL-USDT-SWAP"),
        (pd.Timestamp(hours[1]), "SOL-USDT-SWAP"),
        (pd.Timestamp(hours[3]), BTC_SYMBOL),
        (pd.Timestamp(hours[3]), "SOL-USDT-SWAP"),
    ]
    assert frame.index.is_monotonic_increasing
    assert hours[2] not in set(frame.index.get_level_values("hour"))
    assert _at(frame, hours[0], "ETH-USDT-SWAP")["close"] == 7
    assert _at(frame, hours[0], "SOL-USDT-SWAP")["close"] == 999
    sol0 = _at(frame, hours[0], "SOL-USDT-SWAP")
    sol1 = _at(frame, hours[1], "SOL-USDT-SWAP")
    assert np.isnan(sol0["r1"]) and np.isnan(sol0["r72"])
    assert sol1["r1"] == pytest.approx(110 / 999 - 1)
    assert np.isnan(sol1["fund_last"])
    assert sol0["fund_last"] == pytest.approx(0.001)
    assert bool(_at(frame, hours[0], BTC_SYMBOL)["reference"])
    assert not bool(_at(frame, hours[3], BTC_SYMBOL)["reference"])
    assert not bool(frame["eligible"].any())
    assert frame["rank_r1"].isna().all()


def test_naive_and_off_hour_stamps_still_fail():
    with pytest.raises(ValueError, match="timezone-aware"):
        build([_row(datetime(2026, 11, 1), "SOL-USDT-SWAP")], [])
    with pytest.raises(ValueError, match="hour boundary"):
        build(
            [_row(datetime(2026, 11, 1, 0, 30, tzinfo=UTC), "SOL-USDT-SWAP")],
            [],
        )


def test_exact_twenty_percent_is_already_moving():
    hours = _hours(30)
    rows = []
    for offset, hour in enumerate(hours):
        close = 120.0 if offset >= 24 else 100.0
        rows.append(_row(hour, "SOL-USDT-SWAP", close=close))
    got = _at(build(rows, []), hours[-1], "SOL-USDT-SWAP")
    assert got["r24"] == pytest.approx(0.2)
    assert got["already_moving"]
    assert np.isnan(got["rank_r24"])


def test_excess24_uses_btc_close_when_other_btc_columns_are_null():
    hours = _hours(30)
    absent = {
        "high": None,
        "low": None,
        "volume_usd": None,
        "trade_volume_usd": None,
        "delta_usd": None,
        "oi_usd": None,
        "funding_avg": None,
        "basis_avg": None,
        "obi_10bps_avg": None,
        "long_liq_usd": None,
        "short_liq_usd": None,
        "account_ls_last": None,
        "top_account_ls_last": None,
    }
    rows = []
    for offset, hour in enumerate(hours):
        rows.append(_row(hour, "SOL-USDT-SWAP", close=100 + offset, **absent))
        rows.append(_row(hour, BTC_SYMBOL, close=50 + offset, **absent))
    frame = build(
        rows,
        [
            {
                "symbol": BTC_SYMBOL,
                "mode": "candles_only",
                "valid_from": START,
                "valid_to": None,
            }
        ],
    )
    last = hours[-1]
    sol = _at(frame, last, "SOL-USDT-SWAP")
    btc = _at(frame, last, BTC_SYMBOL)
    assert np.isfinite(sol["excess24"])
    assert sol["excess24"] == pytest.approx(sol["r24"] - btc["r24"])
    assert bool(btc["reference"])
    assert not bool(btc["eligible"])

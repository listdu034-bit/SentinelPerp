"""Next-24h labels, including the same-bucket up_first tie."""

from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from backend.opportunities.labels import compute_labels, window_complete

UTC = timezone.utc
START = datetime(2026, 11, 1, tzinfo=UTC)


def _row(hour, symbol="SOL-USDT-SWAP", close=100.0, high=101.0, low=99.0):
    return {
        "hour": hour,
        "symbol": symbol,
        "close": close,
        "high": high,
        "low": low,
    }


def _panel(future, close=100.0, symbol="SOL-USDT-SWAP"):
    rows = [_row(START, symbol, close=close, high=close, low=close)]
    for offset, (high, low) in enumerate(future, start=1):
        rows.append(
            _row(
                START + timedelta(hours=offset),
                symbol,
                close=close,
                high=high,
                low=low,
            )
        )
    return rows


def _label(future, **kwargs):
    frame = compute_labels(_panel(future, **kwargs))
    return frame.loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]


def _flat(count, high=101.0, low=99.0):
    return [(high, low)] * count


def test_up_down_and_up_first_including_the_same_bucket():
    quiet = _label(_flat(24))
    assert quiet["max_up"] == pytest.approx(0.01)
    assert quiet["max_down"] == pytest.approx(-0.01)
    assert quiet["up20"] == pytest.approx(0)
    assert quiet["down20"] == pytest.approx(0)
    assert quiet["up_first"] == pytest.approx(0)

    up_then_down = _flat(24)
    up_then_down[1] = (130.0, 95.0)
    up_then_down[9] = (101.0, 80.0)
    first = _label(up_then_down)
    assert first["up20"] == pytest.approx(1)
    assert first["down20"] == pytest.approx(1)
    assert first["max_up"] == pytest.approx(0.3)
    assert first["max_down"] == pytest.approx(-0.2)
    assert first["up_first"] == pytest.approx(1)

    down_then_up = _flat(24)
    down_then_up[1] = (101.0, 89.0)
    down_then_up[9] = (130.0, 99.0)
    assert _label(down_then_up)["up_first"] == pytest.approx(0)

    tied = _flat(24)
    tied[0] = (130.0, 80.0)
    same = _label(tied)
    assert same["up20"] == pytest.approx(1)
    assert same["down20"] == pytest.approx(1)
    assert same["up_first"] == pytest.approx(0)


def test_exact_twenty_percent_counts_and_the_current_bar_does_not():
    future = _flat(24, high=100.0, low=100.0)
    future[3] = (120.0, 100.0)
    got = _label(future)
    assert got["up20"] == pytest.approx(1)
    assert got["max_up"] == pytest.approx(0.2)
    # The prediction hour's own high is ignored.
    rows = _panel(_flat(24, high=101.0, low=99.0))
    rows[0]["high"] = 500.0
    rows[0]["low"] = 10.0
    label = compute_labels(rows).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]
    assert label["max_up"] == pytest.approx(0.01)
    assert label["max_down"] == pytest.approx(-0.01)
    # Hour 25 is outside the window.
    rows.append(_row(START + timedelta(hours=25), high=400.0, low=10.0))
    later = compute_labels(rows).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]
    assert later["max_up"] == pytest.approx(0.01)


def test_labels_need_twenty_buckets_and_a_real_close():
    assert np.isnan(_label(_flat(19))["up20"])
    assert np.isnan(_label(_flat(19))["up_first"])
    # 19 buckets inside an input that does reach T+24h.
    rows = _panel(_flat(24))
    dropped = {START + timedelta(hours=hour) for hour in (2, 4, 6, 8, 10)}
    thin = [row for row in rows if row["hour"] not in dropped]
    assert len([row for row in thin if row["hour"] > START]) == 19
    assert np.isnan(
        compute_labels(thin).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]["up20"]
    )
    # 20 buckets inside that same horizon.
    dropped = {START + timedelta(hours=hour) for hour in (2, 4, 6, 8)}
    wide = [row for row in rows if row["hour"] not in dropped]
    assert len([row for row in wide if row["hour"] > START]) == 20
    got = compute_labels(wide).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]
    assert got["up20"] == pytest.approx(0)
    assert got["down20"] == pytest.approx(0)
    # A hole inside the window still leaves 23 buckets.
    future = _flat(24)
    rows = _panel(future)
    hole = START + timedelta(hours=5)
    rows = [row for row in rows if row["hour"] != hole]
    label = compute_labels(rows).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]
    assert label["up20"] == pytest.approx(0)
    assert len([row for row in rows if row["hour"] > START]) == 23

    for close in (0.0, None):
        rows = _panel(_flat(24), close=100.0)
        rows[0]["close"] = close
        label = compute_labels(rows).loc[(pd.Timestamp(START), "SOL-USDT-SWAP")]
        assert np.isnan(label["max_up"])
        assert np.isnan(label["up20"])
        assert np.isnan(label["up_first"])


def test_up_first_is_vectorised_across_symbols():
    future_up = _flat(24)
    future_up[2] = (130.0, 99.0)
    future_down = _flat(24)
    future_down[2] = (101.0, 80.0)
    rows = _panel(future_up, symbol="UP-USDT-SWAP")
    rows += _panel(future_down, symbol="DN-USDT-SWAP")
    frame = compute_labels(rows)
    hour = pd.Timestamp(START)
    assert frame.loc[(hour, "UP-USDT-SWAP"), "up_first"] == pytest.approx(1)
    assert frame.loc[(hour, "DN-USDT-SWAP"), "up_first"] == pytest.approx(0)


def test_a_window_cut_off_by_the_input_horizon_has_no_label():
    # 22 future buckets is above the 20-bucket minimum, and the input ends
    # 22h after T, so T+24h is still outside the data.
    got = _label(_flat(22))
    assert np.isnan(got["max_up"])
    assert np.isnan(got["up20"])
    assert np.isnan(got["up_first"])


def test_labels_follow_present_rows_in_hour_symbol_order():
    rows = []
    last = 30
    for offset in range(last + 1):
        hour = START + timedelta(hours=offset)
        rows.append(_row(hour, "SOL-USDT-SWAP"))
        if offset % 2 == 0:
            rows.append(_row(hour, "ETH-USDT-SWAP", close=1.0))
    rows.append(_row(START, "ETH-USDT-SWAP", close=4.0))
    frame = compute_labels(rows)
    expected = []
    for offset in range(last + 1):
        hour = pd.Timestamp(START + timedelta(hours=offset))
        if offset % 2 == 0:
            expected.append((hour, "ETH-USDT-SWAP"))
        expected.append((hour, "SOL-USDT-SWAP"))
    assert list(frame.columns) == [
        "max_up",
        "max_down",
        "up20",
        "down20",
        "up_first",
    ]
    assert list(frame.index) == expected
    assert frame.index.is_monotonic_increasing
    eth = frame.xs("ETH-USDT-SWAP", level="symbol")
    assert list(eth.index) == [
        pd.Timestamp(START + timedelta(hours=offset))
        for offset in range(0, last + 1, 2)
    ]
    assert eth["max_up"].isna().all()
    sol = frame.xs("SOL-USDT-SWAP", level="symbol")
    for hour in sol.index:
        labelled = bool(hour + pd.Timedelta(hours=24) <= sol.index[-1])
        if labelled:
            assert sol.loc[hour, "max_up"] == pytest.approx(0.01)
            assert not pd.isna(sol.loc[hour, "up20"])
        else:
            assert np.isnan(sol.loc[hour, "max_up"])
            assert np.isnan(sol.loc[hour, "up20"])


def test_outcome_window_completes_twenty_five_hours_later():
    now = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
    boundary = datetime(2026, 12, 6, 13, tzinfo=UTC)
    ready = datetime(2026, 12, 5, 12, tzinfo=UTC)
    early = datetime(2026, 12, 5, 13, tzinfo=UTC)
    assert window_complete(ready, boundary)
    assert not window_complete(early, boundary)
    assert ready + timedelta(hours=25) == boundary
    assert not window_complete(ready, boundary - timedelta(hours=1))
    with pytest.raises(ValueError):
        window_complete(ready.replace(tzinfo=None), boundary)
    assert now > boundary

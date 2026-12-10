"""Standard bracket outcomes on sparse hourly bars."""

import numpy as np
import pandas as pd
import pytest

from backend.library.bracket import COST, HOLD, SL, TP, outcomes

T = pd.Timestamp("2026-11-05T00:00:00Z")


def frame(rows):
    return pd.DataFrame(
        rows, columns=["hour", "symbol", "close", "high", "low"]
    ).set_index(["hour", "symbol"])


@pytest.mark.parametrize(
    "direction,high,low,close,kind,ret",
    [
        (1, 111, 98, 100, "tp", TP - COST),
        (-1, 102, 89, 100, "tp", TP - COST),
        (1, 102, 94, 100, "sl", -SL - COST),
        (-1, 106, 98, 100, "sl", -SL - COST),
        (1, 111, 94, 100, "sl", -SL - COST),
        (-1, 106, 89, 100, "sl", -SL - COST),
        (1, 102, 98, 102, "time", 0.02 - COST),
        (-1, 102, 98, 98, "time", 0.02 - COST),
        (1, 102, 98, np.nan, "", np.nan),
        (1, 112, np.nan, 102, "time", 0.02 - COST),
    ],
)
def test_bracket_at_exact_horizon(direction, high, low, close, kind, ret):
    prices = frame(
        [
            (T, "A", 100, 200, 1),
            (T + pd.Timedelta(hours=2), "A", 100, np.nan, 1),
            (T + pd.Timedelta(hours=48), "A", close, high, low),
            (T + pd.Timedelta(hours=49), "A", 100, 200, 1),
        ]
    )
    kinds, returns = outcomes(prices, direction)
    assert kinds[0] == kind
    assert returns[0] == pytest.approx(ret, nan_ok=True)


def test_stop_before_later_take_profit_wins():
    prices = frame(
        [
            (T, "A", 100, 100, 100),
            (T + pd.Timedelta(hours=1), "A", 99, 102, 94),
            (T + pd.Timedelta(hours=2), "A", 110, 114, 98),
        ]
    )
    kinds, returns = outcomes(prices, 1)
    assert kinds[0] == "sl"
    assert returns[0] == pytest.approx(-SL - COST)


def reference(prices, hour, symbol, direction):
    entry = prices.loc[(hour, symbol), "close"]
    if not np.isfinite(entry):
        return "", np.nan
    final = hour + pd.Timedelta(hours=HOLD)
    for offset in range(1, HOLD + 1):
        bar = (hour + pd.Timedelta(hours=offset), symbol)
        if bar not in prices.index:
            continue
        high, low = prices.loc[bar, ["high", "low"]]
        if not np.isfinite([high, low]).all():
            continue
        favorable, adverse = (high, low) if direction == 1 else (low, high)
        if direction * (adverse - entry) <= -SL * entry:
            return "sl", -SL - COST
        if direction * (favorable - entry) >= TP * entry:
            return "tp", TP - COST
    if (final, symbol) in prices.index:
        close = prices.loc[(final, symbol), "close"]
        if np.isfinite(close):
            return "time", direction * (close / entry - 1) - COST
    return "", np.nan


@pytest.mark.parametrize("direction", [1, -1])
def test_vectorized_bracket_matches_sparse_reference(direction):
    rng = np.random.default_rng(67)
    rows = []
    for symbol in ("A", "B", "C"):
        closes = 100 * np.exp(rng.normal(0, 0.008, 100).cumsum())
        for offset, close in enumerate(closes):
            if rng.random() < 0.07:
                continue
            high = close * (1 + rng.uniform(0, 0.04))
            low = close * (1 - rng.uniform(0, 0.04))
            rows.append(
                (
                    T + pd.Timedelta(hours=offset),
                    symbol,
                    close if rng.random() > 0.05 else np.nan,
                    high if rng.random() > 0.05 else np.nan,
                    low,
                )
            )
    rng.shuffle(rows)
    prices = frame(rows)
    kinds, returns = outcomes(prices, direction)
    expected_kinds, expected_returns = zip(
        *(reference(prices, hour, symbol, direction) for hour, symbol in prices.index),
        strict=True,
    )
    assert kinds.tolist() == list(expected_kinds)
    np.testing.assert_allclose(returns, expected_returns)

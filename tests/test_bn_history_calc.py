"""Unit tests for S6 calculate_features NumPy volatility, speed, and oi_max_age."""

from __future__ import annotations

import math
import random
import struct
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import perf_counter

import numpy as np
import pandas as pd

from backend.features import calculator
from backend.features.calculator import (
    OI_MAX_AGE_SECONDS,
    _candle_volatility,
    calculate_features,
)

T0 = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


def _legacy_pandas_volatility(candles: list[dict]) -> float | None:
    """Exact pre-S6 pandas formula from backend/features/calculator.py."""
    frame = pd.DataFrame(candles).sort_values("time")
    closes = frame["close"].astype(float)
    contiguous = frame["time"].diff().iloc[1:] == timedelta(minutes=1)
    returns = np.log(closes).diff().dropna()
    return (
        float(returns.std(ddof=0)) * 100
        if len(returns) >= 2 and contiguous.all()
        else None
    )


def _assert_bit_identical(actual: float | None, expected: float | None, ctx: str = ""):
    if expected is None:
        assert actual is None, f"expected None, got {actual!r} ({ctx})"
        return
    assert actual is not None, f"expected {expected!r}, got None ({ctx})"
    assert struct.pack("!d", actual) == struct.pack("!d", expected), (
        f"bit mismatch ({ctx}): actual={actual!r} ({actual.hex()}) "
        f"!= expected={expected!r} ({expected.hex()})"
    )


def _candle(
    minute: datetime, close: float | Decimal, open_: float | None = None
) -> dict:
    c_float = float(close)
    o = c_float if open_ is None else open_
    return {
        "time": minute,
        "open": o,
        "high": max(o, c_float),
        "low": min(o, c_float),
        "close": close,
        "volume": Decimal("10"),
    }


def _full_sources(minute: datetime, candles: list[dict], oi_age_s: int = 10) -> dict:
    end = minute + timedelta(minutes=1)
    last_close = float(candles[-1]["close"]) if candles else 100.0
    return {
        "candles": candles,
        "trades": {
            "time": minute,
            "trade_count": 42,
            "quantity": Decimal("10"),
            "buy_notional": Decimal("600"),
            "sell_notional": Decimal("400"),
        },
        "cvd": Decimal("200"),
        "oi": {
            "time": end - timedelta(seconds=oi_age_s),
            "open_interest": Decimal("50000"),
        },
        "previous_oi": None,
        "funding": {
            "time": end - timedelta(seconds=10),
            "funding_rate": Decimal("0.0001"),
        },
        "previous_funding": None,
        "book": None,
        "liquidations": None,
        "long_short": {
            "all_accounts": {
                "time": end - timedelta(seconds=120),
                "ratio": Decimal("1.15"),
            },
            "top_positions": {
                "time": end - timedelta(seconds=120),
                "ratio": Decimal("1.25"),
            },
        },
        "basis": {
            "mark": {"close": Decimal(f"{last_close:.12g}"), "revised": False},
            "index": {
                "close": Decimal(f"{last_close * 0.9999:.12g}"),
                "revised": False,
            },
        },
    }


def test_volatility_bit_identical_over_10000_random_cases():
    """Verify >= 10,000 randomized cases are bit-for-bit identical to legacy pandas."""
    rng = random.Random(20261221)
    n_cases = 10_000
    scales = (1e-8, 1e-4, 1.0, 1e2, 1e5, 1e9)

    for case_idx in range(n_cases):
        length = rng.randint(1, 60)
        mode = case_idx % 10
        base_price = rng.choice(scales) * rng.uniform(0.5, 5.0)
        use_decimal = case_idx % 3 == 0

        times = [T0 - timedelta(minutes=length - 1 - i) for i in range(length)]

        # Inject gaps, duplicate timestamps, or shuffled order
        if mode == 1 and length >= 3:
            # Gap of 1..5 extra minutes in the middle
            gap_pos = rng.randint(1, length - 1)
            gap_mins = rng.randint(1, 5)
            times = [
                t + (timedelta(minutes=gap_mins) if idx >= gap_pos else timedelta(0))
                for idx, t in enumerate(times)
            ]
        elif mode == 2 and length >= 3:
            # Duplicate timestamp
            dup_pos = rng.randint(1, length - 1)
            times[dup_pos] = times[dup_pos - 1]

        prices: list[float | Decimal] = []
        if mode == 3:
            # Constant prices (exact zero volatility)
            val = Decimal(f"{base_price:.12g}") if use_decimal else base_price
            prices = [val] * length
        elif mode == 4:
            # Extreme spikes / huge dynamic range
            p = base_price
            for _ in range(length):
                p = max(1e-12, p * math.exp(rng.gauss(0, 0.35)))
                prices.append(Decimal(f"{p:.12g}") if use_decimal else p)
        else:
            # Typical random walk across diverse price scales
            p = base_price
            sigma = rng.uniform(1e-6, 0.05)
            for _ in range(length):
                p = max(1e-12, p * math.exp(rng.gauss(0, sigma)))
                prices.append(Decimal(f"{p:.12g}") if use_decimal else p)

        if case_idx < 500:
            candles = [_candle(t, p) for t, p in zip(times, prices)]
        else:
            candles = [{"time": t, "close": p} for t, p in zip(times, prices)]
        target_minute = times[-1]

        if mode in (5, 6):
            rng.shuffle(candles)

        expected = _legacy_pandas_volatility(candles)
        # Test _candle_volatility on all 10,000 cases and full calculate_features on 500
        actual = _candle_volatility(candles)
        _assert_bit_identical(
            actual, expected, f"case={case_idx} mode={mode} n={length}"
        )

        if case_idx < 500:
            feat = calculate_features(
                "BTC-USDT-SWAP", target_minute, _full_sources(target_minute, candles), 1
            )
            _assert_bit_identical(
                feat.volatility,
                expected,
                f"calculate_features case={case_idx} mode={mode} n={length}",
            )


def test_volatility_edge_cases():
    """Edge cases: 1-3 candles, unsorted, gap, duplicate, constant, Decimals."""
    # 1 candle -> None
    c1 = [_candle(T0, Decimal("100.5"))]
    _assert_bit_identical(
        calculate_features("BTC-USDT-SWAP", T0, _full_sources(T0, c1), 1).volatility,
        None,
        "1 candle",
    )

    # 2 candles -> None (only 1 log return)
    c2 = [
        _candle(T0 - timedelta(minutes=1), Decimal("100")),
        _candle(T0, Decimal("101")),
    ]
    _assert_bit_identical(
        calculate_features("BTC-USDT-SWAP", T0, _full_sources(T0, c2), 1).volatility,
        None,
        "2 candles",
    )

    # 3 candles -> valid volatility, bit-identical to pandas
    c3 = [
        _candle(T0 - timedelta(minutes=2), Decimal("100.00")),
        _candle(T0 - timedelta(minutes=1), Decimal("101.25")),
        _candle(T0, Decimal("99.75")),
    ]
    _assert_bit_identical(
        calculate_features("BTC-USDT-SWAP", T0, _full_sources(T0, c3), 1).volatility,
        _legacy_pandas_volatility(c3),
        "3 candles",
    )

    # Unsorted 3 candles -> same bit-identical result
    c3_rev = list(reversed(c3))
    _assert_bit_identical(
        calculate_features(
            "BTC-USDT-SWAP", T0, _full_sources(T0, c3_rev), 1
        ).volatility,
        _legacy_pandas_volatility(c3_rev),
        "3 reversed candles",
    )

    # Gap -> None
    c_gap = [
        _candle(T0 - timedelta(minutes=3), Decimal("100")),
        _candle(T0 - timedelta(minutes=1), Decimal("101")),
        _candle(T0, Decimal("102")),
    ]
    _assert_bit_identical(
        calculate_features("BTC-USDT-SWAP", T0, _full_sources(T0, c_gap), 1).volatility,
        None,
        "gap",
    )

    # Duplicate timestamp -> None
    c_dup = [
        _candle(T0 - timedelta(minutes=1), Decimal("100")),
        _candle(T0 - timedelta(minutes=1), Decimal("101")),
        _candle(T0, Decimal("102")),
    ]
    _assert_bit_identical(
        calculate_features("BTC-USDT-SWAP", T0, _full_sources(T0, c_dup), 1).volatility,
        None,
        "duplicate",
    )

    # Constant prices -> 0.0
    c_const = [
        _candle(T0 - timedelta(minutes=i), Decimal("42000.12345678"))
        for i in range(9, -1, -1)
    ]
    vol_const = calculate_features(
        "BTC-USDT-SWAP", T0, _full_sources(T0, c_const), 1
    ).volatility
    _assert_bit_identical(vol_const, 0.0, "constant")


def test_oi_max_age_default_unchanged_and_override():
    """Default oi_max_age=60s unchanged; 360s accepts 300s/360s and marks 361s STALE."""
    assert OI_MAX_AGE_SECONDS == 60
    candles = [
        _candle(T0 - timedelta(minutes=i), Decimal(str(100 + i * 0.1)))
        for i in range(5, -1, -1)
    ]

    # 60s: default VALID; 61s: default STALE (bit-identical to explicit oi_max_age=60)
    src_60 = _full_sources(T0, candles, oi_age_s=60)
    src_61 = _full_sources(T0, candles, oi_age_s=61)
    f_default_60 = calculate_features("BTC-USDT-SWAP", T0, src_60, 1)
    f_explicit_60 = calculate_features("BTC-USDT-SWAP", T0, src_60, 1, oi_max_age=60)
    assert f_default_60 == f_explicit_60
    assert f_default_60.oi_status == "VALID"
    assert f_default_60.oi == 50000.0

    f_default_61 = calculate_features("BTC-USDT-SWAP", T0, src_61, 1)
    f_explicit_61 = calculate_features("BTC-USDT-SWAP", T0, src_61, 1, oi_max_age=60)
    assert f_default_61 == f_explicit_61
    assert f_default_61.oi_status == "STALE"
    assert f_default_61.oi is None

    # Archive oi_max_age=360: accepts 300s and 360s, marks 361s STALE
    f_300 = calculate_features(
        "BTC-USDT-SWAP", T0, _full_sources(T0, candles, oi_age_s=300), 1, oi_max_age=360
    )
    assert f_300.oi_status == "VALID"
    assert f_300.oi == 50000.0

    f_360 = calculate_features(
        "BTC-USDT-SWAP", T0, _full_sources(T0, candles, oi_age_s=360), 1, oi_max_age=360
    )
    assert f_360.oi_status == "VALID"
    assert f_360.oi == 50000.0

    f_361 = calculate_features(
        "BTC-USDT-SWAP", T0, _full_sources(T0, candles, oi_age_s=361), 1, oi_max_age=360
    )
    assert f_361.oi_status == "STALE"
    assert f_361.oi is None


def test_calculate_features_speed_under_1ms():
    """200 realistic 60-candle calls must average well under 1.0 ms/call."""
    rng = random.Random(123)
    samples = []
    for i in range(200):
        m = T0 + timedelta(minutes=i)
        p = 100.0
        candles = []
        for j in range(60):
            t = m - timedelta(minutes=59 - j)
            o = p
            c = max(0.0001, o * math.exp(rng.gauss(0, 0.002)))
            candles.append(_candle(t, Decimal(f"{c:.8f}"), open_=o))
            p = c
        samples.append((m, _full_sources(m, candles)))

    # Warmup
    calculate_features("BTC-USDT-SWAP", samples[0][0], samples[0][1], 1)

    start = perf_counter()
    for m, src in samples:
        feat = calculate_features("BTC-USDT-SWAP", m, src, 1, oi_max_age=360)
        assert feat.volatility is not None
    avg_ms = (perf_counter() - start) * 1000 / len(samples)
    print(f"\nAFTER avg ms/call (200 calls): {avg_ms:.4f} ms")
    assert avg_ms < 1.0, f"calculate_features too slow: {avg_ms:.4f} ms/call >= 1.0 ms"


def test_calculator_has_no_pandas_dependency():
    assert "pd" not in vars(calculator)
    assert "pandas" not in vars(calculator)

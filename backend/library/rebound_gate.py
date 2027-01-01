"""Pure-stdlib causal rebound-gate rule shared by cycle persistence and live picks."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

REBOUND_LOOKBACK = timedelta(days=7)
REBOUND_MIN_PRIOR_BARS = 72


def _finite_pos(value: Any) -> bool:
    if value is None:
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num) and num > 0


def compute_rebound_gate(
    start_at: datetime,
    extreme_at: datetime,
    bars: Sequence[Mapping[str, Any]],
    *,
    prior_high_close: float | None = None,
    breakout_at: datetime | None = None,
    recompute_prior: bool = False,
) -> tuple[float | None, datetime | None]:
    """Compute causal (prior_high_close, breakout_at) matching _check_rebound_rule.

    - prior_high_close: max finite positive hourly close in [start_at - 7d, start_at),
      or None when fewer than 72 valid hourly bars exist in that window (new listing).
    - breakout_at: earliest finalized hourly bar in [start_at, extreme_at] whose close
      is strictly greater than prior_high_close, or None until then (or new listings).
    """
    if recompute_prior:
        prior_lo = start_at - REBOUND_LOOKBACK
        prior_closes = [
            float(bar["close"])
            for bar in bars
            if prior_lo <= bar["hour"] < start_at and _finite_pos(bar["close"])
        ]
        prior_hi = (
            None if len(prior_closes) < REBOUND_MIN_PRIOR_BARS else max(prior_closes)
        )
    else:
        prior_hi = float(prior_high_close) if prior_high_close is not None else None

    if prior_hi is None:
        return None, None

    if (
        not recompute_prior
        and breakout_at is not None
        and start_at <= breakout_at <= extreme_at
    ):
        return prior_hi, breakout_at

    rise_bars = [
        bar
        for bar in bars
        if start_at <= bar["hour"] <= extreme_at and _finite_pos(bar["close"])
    ]
    rise_bars.sort(key=lambda bar: bar["hour"])
    for bar in rise_bars:
        if float(bar["close"]) > prior_hi:
            return prior_hi, bar["hour"]
    return prior_hi, None


def is_rebound_gated_out(cycle: Mapping[str, Any], *, venue: str = "okx") -> bool:
    """True when a Binance cycle has a prior 7d high close and has not broken out."""
    if venue != "binance":
        return False
    prior_hi = cycle["prior_high_close"] if "prior_high_close" in cycle else None
    breakout_at = cycle["breakout_at"] if "breakout_at" in cycle else None
    return prior_hi is not None and breakout_at is None

"""Labels for a prediction at hour T, from buckets T+1 through T+24.

The same function fills live outcomes and the walk-forward backtest. A label
exists only when the input reaches T+24h, at least 20 of those 24 buckets
exist, and close_T is a non-zero finite price. A hole inside that horizon is
allowed. A bucket past the last input hour is not a hole: the window is still
open. up_first is true only when a +20% high arrives in a strictly earlier
bucket than a -10% low. The same bucket is not up_first.
"""

from datetime import timedelta

import numpy as np
import pandas as pd

from backend.opportunities.features import (
    THRESHOLD_EPS,
    at_least,
    at_most,
    panels_from_rows,
)

LABEL_HOURS = 24
MIN_BUCKETS = 20
UP_MOVE = 0.20
DOWN_MOVE = -0.20
UP_FIRST_DROP = -0.10
OUTCOME_LAG = timedelta(hours=LABEL_HOURS + 1)


def window_complete(hour, complete_through):
    """True once the bucket that starts at hour+24h has ended.

    That bucket ends at hour + 25h, so the window is complete when
    ``hour + 25h <= complete_through``. ``complete_through`` is the start of
    the hour that is still open.
    """
    if hour.tzinfo is None or complete_through.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    return hour + OUTCOME_LAG <= complete_through


def _stack(frame):
    stacked = frame.stack(future_stack=True)
    stacked.index.names = ["hour", "symbol"]
    return stacked


def _up_first(high, low, close, ready):
    high_v = high.to_numpy(dtype=float)
    low_v = low.to_numpy(dtype=float)
    close_v = close.to_numpy(dtype=float)
    ready_v = ready.to_numpy(dtype=bool)
    n_time, n_symbol = close_v.shape
    out = np.full((n_time, n_symbol), np.nan)
    up_level = UP_MOVE - THRESHOLD_EPS
    down_level = UP_FIRST_DROP + THRESHOLD_EPS
    for index in range(n_time - 1):
        if not ready_v[index].any():
            continue
        start = index + 1
        stop = min(n_time, index + 1 + LABEL_HOURS)
        width = stop - start
        with np.errstate(divide="ignore", invalid="ignore"):
            highs = high_v[start:stop] / close_v[index] - 1
            lows = low_v[start:stop] / close_v[index] - 1
        steps = np.arange(width)[:, None]
        hit_up = np.where(np.isfinite(highs) & (highs >= up_level), steps, 99).min(
            axis=0
        )
        hit_down = np.where(np.isfinite(lows) & (lows <= down_level), steps, 99).min(
            axis=0
        )
        values = (hit_up < hit_down).astype(float)
        values[~ready_v[index]] = np.nan
        out[index] = values
    return pd.DataFrame(out, index=close.index, columns=close.columns)


def _empty():
    index = pd.MultiIndex.from_arrays([[], []], names=["hour", "symbol"])
    return pd.DataFrame(
        columns=["max_up", "max_down", "up20", "down20", "up_first"], index=index
    )


def compute_labels(rows):
    """max_up, max_down, up20, down20, and up_first for each stored hour.

    The input horizon is the last hour present in ``rows``. Hour T is labelled
    only when that horizon includes T+24h.
    """
    panels = panels_from_rows(rows, ("close", "high", "low"))
    close = panels["close"]
    if close.empty:
        return _empty()
    present = panels["present"]
    counted = present.notna().astype(float)
    forward_n = counted[::-1].rolling(LABEL_HOURS, min_periods=1).sum()[::-1].shift(-1)
    forward_high = (
        panels["high"][::-1].rolling(LABEL_HOURS, min_periods=1).max()[::-1].shift(-1)
    )
    forward_low = (
        panels["low"][::-1].rolling(LABEL_HOURS, min_periods=1).min()[::-1].shift(-1)
    )
    covered = np.asarray(
        close.index + pd.Timedelta(hours=LABEL_HOURS) <= close.index[-1]
    )
    ready = (forward_n >= MIN_BUCKETS) & np.isfinite(close) & (close != 0)
    ready = ready & covered[:, None]
    with np.errstate(divide="ignore", invalid="ignore"):
        max_up = _finite_where(forward_high / close - 1, ready)
        max_down = _finite_where(forward_low / close - 1, ready)
    up20 = at_least(max_up, UP_MOVE).where(max_up.notna())
    down20 = at_most(max_down, DOWN_MOVE).where(max_down.notna())
    first = _up_first(panels["high"], panels["low"], close, ready)
    frame = pd.DataFrame(
        {
            "max_up": _stack(max_up),
            "max_down": _stack(max_down),
            "up20": _stack(up20),
            "down20": _stack(down20),
            "up_first": _stack(first),
        }
    )
    return frame.loc[_stack(present).notna()].sort_index()


def _finite_where(frame, ready):
    with np.errstate(divide="ignore", invalid="ignore"):
        finite = frame.where(np.isfinite(frame))
    return finite.where(ready)

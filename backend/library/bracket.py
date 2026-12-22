"""Standard bracket outcomes aligned to a unique (hour, symbol) frame."""

import numpy as np
import pandas as pd

TP = 0.10
SL = 0.05
HOLD = 48
COST = 0.003
DIRECTION = {"long": 1, "short": -1}


def outcomes(frame, direction, entries=None):
    """Return kind and net return arrays, using exact future clock hours.

    An unresolved trade has an empty kind and NaN return. If supplied,
    entries is a boolean mask restricting which rows are evaluated.
    """
    kind = np.full(len(frame), "", dtype="<U4")
    ret = np.full(len(frame), np.nan)
    if frame.empty:
        return kind, ret

    close = frame["close"].to_numpy(dtype=float)
    high = frame["high"].to_numpy(dtype=float)
    low = frame["low"].to_numpy(dtype=float)
    active = np.isfinite(close) & (close > 0)
    if entries is not None:
        active &= entries
    pending = np.flatnonzero(active)
    hours = frame.index.get_level_values("hour")
    symbols = frame.index.get_level_values("symbol")
    target = close * (1 + direction * TP)
    stop = close * (1 - direction * SL)
    for offset in range(1, HOLD + 1):
        if not len(pending):
            break
        keys = pd.MultiIndex.from_arrays(
            [hours[pending] + pd.Timedelta(hours=offset), symbols[pending]]
        )
        future = frame.index.get_indexer(keys)
        found = future >= 0
        origin, bar = pending[found], future[found]
        valid = np.isfinite(high[bar]) & np.isfinite(low[bar])
        if direction == 1:
            sl, tp = low[bar] <= stop[origin], high[bar] >= target[origin]
        else:
            sl, tp = high[bar] >= stop[origin], low[bar] <= target[origin]
        sl &= valid
        tp &= valid & ~sl
        kind[origin[sl]], ret[origin[sl]] = "sl", -SL - COST
        kind[origin[tp]], ret[origin[tp]] = "tp", TP - COST
        if offset == HOLD:
            timed = ~(sl | tp) & np.isfinite(close[bar])
            rows = origin[timed]
            kind[rows] = "time"
            ret[rows] = direction * (close[bar[timed]] / close[rows] - 1) - COST
        pending = pending[kind[pending] == ""]
    return kind, ret

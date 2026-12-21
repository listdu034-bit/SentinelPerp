"""Shared opportunity scoring primitives and SQL helpers.

Holds direction/return types, numeric/time utilities, avoid-hint predicate,
and final-1m outcome helpers shared by slots, chooser, exit_signals, and
case_anchors after retiring the legacy coin_picks agent.
"""

from datetime import datetime, timedelta
from math import isfinite
from typing import Literal

EXCLUDED_SYMBOLS = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})

MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
H1 = HOUR
H4 = 4 * HOUR
H24 = 24 * HOUR
H48 = 48 * HOUR

SHORT_MIN_FUNDING_RATE = -0.0005
AVOID_MAX_FUNDING_RATE = -0.0010
AVOID_MIN_RETAIL_LS = 1.2

FILL_SLACK = 10 * MINUTE
ENTRY_MISSING_GRACE = 15 * MINUTE
PROBE_WINDOW = 5 * MINUTE
TP_RETURN = 0.10
SL_RETURN = -0.05
MIN_COVERAGE_RATIO = 0.95

Direction = Literal["long", "short"]
FirstTouch = Literal["tp10", "sl5", "both", "none"]

ENTRY_PRICES_SQL = """
SELECT symbol, time, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time = ANY($2::timestamptz[])
  AND time >= $3 AND time <= $4
  AND is_final
  AND price_close > 0 AND price_close < 'Infinity'
"""

FINAL_PATHS_SQL = """
SELECT symbol, time, price_high, price_low, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time > $2 AND time <= $3
  AND is_final
ORDER BY symbol, time
"""


def finite(value) -> float | None:
    if value is None:
        return None
    num = float(value)
    return num if isfinite(num) else None


def positive(value) -> bool:
    num = finite(value)
    return num is not None and num > 0


def floor_minute(stamp: datetime) -> datetime:
    return stamp.replace(second=0, microsecond=0)


def is_hint_avoid(
    symbol: str,
    *,
    is_past_top: bool,
    funding: float | None,
    ls: float | None,
) -> bool:
    """Same rule as desk.is_hint_avoid: past_top + funding <= -0.10% + ls >= 1.2."""
    if symbol in EXCLUDED_SYMBOLS or not is_past_top:
        return False
    f_val = finite(funding)
    ls_val = finite(ls)
    if f_val is None or ls_val is None:
        return False
    return f_val <= AVOID_MAX_FUNDING_RATE and ls_val >= AVOID_MIN_RETAIL_LS


def _latest_valid_close(path: list[dict], target: datetime) -> float | None:
    lo = target - PROBE_WINDOW
    best = None
    for row in path:
        stamp = row["time"]
        if lo <= stamp <= target and positive(row.get("price_close")):
            best = float(row["price_close"])
    return best


def compute_outcomes(
    direction: Direction,
    entry_price: float,
    entry_bar_time: datetime,
    rows: list[dict],
    now: datetime,
) -> dict:
    """Compute progressive gross returns, 24h MFE/MAE, and 48h first_touch."""
    sign = 1.0 if direction == "long" else -1.0
    end_48h = entry_bar_time + H48
    path = sorted(
        (r for r in rows if entry_bar_time < r["time"] <= end_48h),
        key=lambda r: r["time"],
    )

    def horizon_return(horizon: timedelta) -> tuple[float | None, bool]:
        if now < entry_bar_time + horizon + FILL_SLACK:
            return None, False
        target = entry_bar_time + horizon
        sub = [r for r in path if r["time"] <= target]
        expected = int(horizon // MINUTE)
        valid = sum(1 for r in sub if positive(r.get("price_close")))
        close = _latest_valid_close(sub, target)
        if close is None or valid / expected < MIN_COVERAGE_RATIO:
            return None, True
        return sign * (close / entry_price - 1.0), False

    ret_1h, _c1 = horizon_return(H1)
    ret_4h, _c4 = horizon_return(H4)
    ret_24h, c24 = horizon_return(H24)

    mfe_24h = None
    mae_24h = None
    mfe_censored = False
    if now >= entry_bar_time + H24 + FILL_SLACK:
        sub24 = [r for r in path if r["time"] <= entry_bar_time + H24]
        expected_24 = int(H24 // MINUTE)
        valid_hl = [
            r
            for r in sub24
            if positive(r.get("price_high")) and positive(r.get("price_low"))
        ]
        if len(valid_hl) / expected_24 < MIN_COVERAGE_RATIO:
            mfe_censored = True
        else:
            max_hi = max(float(r["price_high"]) for r in valid_hl)
            min_lo = min(float(r["price_low"]) for r in valid_hl)
            if direction == "long":
                mfe_24h = max(0.0, max_hi / entry_price - 1.0)
                mae_24h = min(0.0, min_lo / entry_price - 1.0)
            else:
                mfe_24h = max(0.0, 1.0 - min_lo / entry_price)
                mae_24h = min(0.0, 1.0 - max_hi / entry_price)

    first_touch: FirstTouch | None = None
    ft_censored = False
    done_48h = now >= entry_bar_time + H48 + FILL_SLACK
    if done_48h:
        if direction == "long":
            tp_px = entry_price * (1.0 + TP_RETURN)
            sl_px = entry_price * (1.0 + SL_RETURN)
        else:
            tp_px = entry_price * (1.0 - TP_RETURN)
            sl_px = entry_price * (1.0 - SL_RETURN)

        hit_bar = None
        hit_kind: FirstTouch | None = None
        for row in path:
            hi = finite(row.get("price_high"))
            lo = finite(row.get("price_low"))
            if direction == "long":
                tp_hit = hi is not None and hi >= tp_px
                sl_hit = lo is not None and lo <= sl_px
            else:
                tp_hit = lo is not None and lo <= tp_px
                sl_hit = hi is not None and hi >= sl_px
            if tp_hit or sl_hit:
                hit_bar = row
                if tp_hit and sl_hit:
                    hit_kind = "both"
                elif tp_hit:
                    hit_kind = "tp10"
                else:
                    hit_kind = "sl5"
                break

        if hit_bar is not None:
            expected = max(1, int((hit_bar["time"] - entry_bar_time) // MINUTE))
            valid = sum(
                1
                for r in path
                if r["time"] <= hit_bar["time"]
                and positive(r.get("price_high"))
                and positive(r.get("price_low"))
            )
            if valid / expected < MIN_COVERAGE_RATIO:
                ft_censored = True
            else:
                first_touch = hit_kind
        else:
            expected = int(H48 // MINUTE)
            valid = sum(
                1
                for r in path
                if positive(r.get("price_high")) and positive(r.get("price_low"))
            )
            if valid / expected < MIN_COVERAGE_RATIO:
                ft_censored = True
            else:
                first_touch = "none"

    return {
        "ret_1h": ret_1h,
        "ret_4h": ret_4h,
        "ret_24h": ret_24h,
        "mfe_24h": mfe_24h,
        "mae_24h": mae_24h,
        "first_touch": first_touch,
        "censored": c24 or mfe_censored or ft_censored,
        "done_48h": done_48h,
    }

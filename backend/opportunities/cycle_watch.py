"""Paper observers for active squeeze danger and rocket fade short signals.

Paper only: never places orders and never imports trading or demo modules.
All thresholds are pre-registered named constants.
"""

import json
import random
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Literal

from backend.features.hourly import floor_hour
from backend.opportunities.reference_high import (
    latest_published_hour,
    read_open_cycle_highs,
    running_high_from_bars,
)

LOCK = 420225
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)

EXCLUDED_SYMBOLS = ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
HOURLY_PUBLISH_DELAY = HOUR + 13 * MINUTE

# A. squeeze_danger (defensive tag) — rule v3 from 2026-12-16 (decision 22):
# Mutually exclusive by current phase:
# - 'pump': near high (<= 3h since running-high hour OR price >= 0.85 * running_high),
#   active when funding_sq (weighted < -5 bps OR min hourly <= -10 bps) OR S2 rocket;
#   classified causally over [start_at, now] into s2_rocket -> s1_slow ->
#   s3_retail_long -> NULL (defensive fallback).
# - 'fall' (descriptive, not pre-registered): past high, avg funding over
#   (high_hour, floor_hour(now)] with >= 30 VALID funding minutes < -5 bps.
SQUEEZE_RULE_VERSION = "v3"
SQUEEZE_FUNDING_BPS_THRESHOLD = -5.0
SQUEEZE_MIN_HOURLY_FUNDING_BPS = -10.0
SQUEEZE_NEAR_HIGH_HOURS = 3
SQUEEZE_NEAR_HIGH_FRACTION = 0.85
SQUEEZE_FALL_MIN_FUNDING_MINUTES = 30
SQUEEZE_FAST_MAX_HOURS = 6.0
SQUEEZE_S1_MAX_LS_MIN = 1.0
SQUEEZE_S1_MIN_OI_CHG_PCT = 30.0
SQUEEZE_S2_MIN_RISE_PCT = 30.0
SQUEEZE_S2_MAX_OI_CHG_PCT = 15.0
SQUEEZE_S3_MIN_LS_MIN = 1.0
SqueezeType = Literal["s1_slow", "s2_rocket", "s3_retail_long"]

# B. rocket_fade (paper short signal)
ROCKET_CANDIDATE_LOOKBACK = 8 * DAY
PRIMARY_PAUSE_HOURS = 3
PRIMARY_ANCHOR_START_DELAY = HOUR
BASE_PUMP_MULTIPLIER = 1.3
ROCKET_MAX_HOURS_UP = 3.0
ROCKET_MIN_RISE_PCT = 50.0
LIVE_INSERT_MIN_DELAY = 16 * MINUTE
LIVE_INSERT_MAX_DELAY = 30 * MINUTE
FILL_BAR_OFFSET = 17 * MINUTE
FILL_FALLBACK_END = 30 * MINUTE

# Pre-registered outcomes (short, 1x)
ROUND_TRIP_COST = 0.003
X1_STOP_PCT = 0.20
X1_HOLD = 72 * HOUR
X2_HOLD = 48 * HOUR
X2_RETURN_FLOOR = -0.95
MIN_COVERAGE_RATIO = 0.95
SCORE_DELAY_AFTER_HOLD = 5 * MINUTE
MAX_SCORE_PER_TICK = 2
FUNDING_SETTLE_HOURS = (0, 8, 16)
FUNDING_PROBE_WINDOW = 5 * MINUTE
RAND_PEER_COUNT = 10
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

CYCLE_WATERMARK_SQL = """
SELECT max(updated_at)
FROM library_cycles
WHERE direction = 'up'
  AND coalesce(end_reason, '') <> 'unverified'
  AND symbol <> ALL($1::text[])
"""

OPEN_CYCLES_SQL = """
SELECT id, symbol, start_at, start_price, trigger_at, base30
FROM library_cycles
WHERE direction = 'up'
  AND status = 'open'
  AND end_at IS NULL
  AND coalesce(end_reason, '') <> 'unverified'
  AND trigger_at <= $2
  AND symbol <> ALL($1::text[])
ORDER BY id
"""

ROCKET_CANDIDATES_SQL = """
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at, c.base30
FROM library_cycles c
WHERE c.direction = 'up'
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.symbol <> ALL($1::text[])
  AND c.trigger_at >= $2
  AND NOT EXISTS (
      SELECT 1 FROM cycle_watch_rocket r WHERE r.cycle_id = c.id
  )
ORDER BY c.trigger_at, c.id
"""

HOURLY_BARS_SQL = """
SELECT symbol, hour, high, close, oi_usd, funding_avg, funding_minutes,
       account_ls_last, basis_avg, short_liq_usd, long_liq_usd
FROM feature_hourly
WHERE symbol = ANY($1::text[]) AND hour >= $2 AND hour <= $3
ORDER BY symbol, hour
"""

SQUEEZE_MINUTE_BARS_SQL = """
SELECT symbol,
       date_trunc('hour', time, 'UTC') AS hour,
       max(coalesce(price_high, price_close)) FILTER (
           WHERE coalesce(price_high, price_close) > 0
             AND coalesce(price_high, price_close) < 'Infinity'
       ) AS high,
       (array_agg(price_close ORDER BY time DESC) FILTER (
           WHERE price_close > 0 AND price_close < 'Infinity'
       ))[1] AS close,
       (array_agg(oi_usd ORDER BY time DESC) FILTER (
           WHERE oi_status = 'VALID' AND oi_usd > 0 AND oi_usd < 'Infinity'
       ))[1] AS oi_usd,
       avg(funding_rate) FILTER (
           WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL
       ) AS funding_avg,
       (count(*) FILTER (
           WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL
       ))::integer AS funding_minutes,
       (array_agg(account_ls_ratio ORDER BY time ASC) FILTER (
           WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
       ))[1] AS account_ls_first,
       min(account_ls_ratio) FILTER (
           WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
       ) AS account_ls_min,
       (array_agg(account_ls_ratio ORDER BY time DESC) FILTER (
           WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
       ))[1] AS account_ls_last,
       avg(basis_mark_index_bps) FILTER (
           WHERE basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
       ) AS basis_avg,
       coalesce(sum(short_liq_usd), 0.0) AS short_liq_usd,
       coalesce(sum(long_liq_usd), 0.0) AS long_liq_usd
FROM market_features_1m
WHERE symbol = ANY($1::text[]) AND time >= $2 AND time <= $3
GROUP BY symbol, 2
ORDER BY symbol, 2
"""

ACTIVE_SQUEEZE_SQL = """
SELECT id, cycle_id, kind, symbol, on_at,
       funding_bps_last, retail_ls_last, basis_bps_last,
       squeeze_type, metrics
FROM cycle_watch_squeeze
WHERE off_at IS NULL
"""

INSERT_SQUEEZE_SQL = """
INSERT INTO cycle_watch_squeeze (
    cycle_id, kind, symbol, on_at, funding_bps_on, retail_ls_on, basis_bps_on,
    funding_bps_last, retail_ls_last, basis_bps_last,
    squeeze_type, metrics, updated_at
)
VALUES ($1,$2,$3,$4,$5,$6,$7,$5,$6,$7,$8,$9::jsonb,$4)
ON CONFLICT (cycle_id, kind, on_at) DO NOTHING
"""

UPDATE_SQUEEZE_SQL = """
UPDATE cycle_watch_squeeze
SET funding_bps_last = $2,
    retail_ls_last = $3,
    basis_bps_last = $4,
    squeeze_type = $5,
    metrics = $6::jsonb,
    updated_at = $7
WHERE id = $1 AND off_at IS NULL
"""

CLOSE_SQUEEZE_SQL = """
UPDATE cycle_watch_squeeze
SET off_at = $2,
    funding_bps_last = coalesce($3, funding_bps_last),
    retail_ls_last = coalesce($4, retail_ls_last),
    basis_bps_last = coalesce($5, basis_bps_last),
    updated_at = $2
WHERE id = $1 AND off_at IS NULL
"""

INSERT_ROCKET_SQL = """
INSERT INTO cycle_watch_rocket (
    cycle_id, symbol, anchor_at, start_at, start_price, running_high, high_hour,
    rise_pct, hours_up, base30, funding_bps, retail_ls, oi_change_pct,
    blocked, status, created_at
)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,'pending',$15)
ON CONFLICT (cycle_id) DO NOTHING
"""

PENDING_ROCKETS_SQL = """
SELECT id, cycle_id, symbol, anchor_at
FROM cycle_watch_rocket
WHERE status = 'pending'
ORDER BY anchor_at, id
"""

FILL_WINDOW_SQL = """
SELECT time, price_close
FROM market_features_1m
WHERE symbol = $1 AND time >= $2 AND time <= $3
  AND price_close > 0 AND price_close < 'Infinity'
ORDER BY time
"""

AVAILABLE_PEERS_SQL = """
SELECT DISTINCT symbol
FROM market_features_1m
WHERE time = $1 AND price_close > 0 AND price_close < 'Infinity'
"""

MARK_FILLED_SQL = """
UPDATE cycle_watch_rocket
SET fill_bar_time = $2,
    fill_at = $3,
    price = $4,
    rand_peers = $5,
    status = 'filled'
WHERE id = $1 AND status = 'pending'
"""

MARK_NO_FILL_SQL = """
UPDATE cycle_watch_rocket
SET status = 'no_fill'
WHERE id = $1 AND status = 'pending'
"""

MATURED_ROCKETS_SQL = """
SELECT id, cycle_id, symbol, fill_bar_time, fill_at, price, rand_peers
FROM cycle_watch_rocket
WHERE status = 'filled' AND fill_at <= $1
ORDER BY fill_at, id
LIMIT $2
"""

SCORE_MINUTES_SQL = """
SELECT symbol, time, price_high, price_low, price_close, funding_rate
FROM market_features_1m
WHERE symbol = ANY($1::text[]) AND time >= $2 AND time <= $3
ORDER BY symbol, time
"""

SAVE_SCORE_SQL = """
UPDATE cycle_watch_rocket
SET status = $2,
    x1_ret = $3,
    x1_exit_at = $4,
    x1_reason = $5,
    x1_censored = $6,
    x1_funding = $7,
    x1_funding_missing = $8,
    x2_ret = $9,
    x2_censored = $10,
    x2_funding = $11,
    x2_funding_missing = $12,
    max_up_72h = $13,
    max_down_72h = $14,
    rand_x1_ret = $15,
    rand_x2_ret = $16,
    rand_forced = $17,
    scored_at = $18
WHERE id = $1 AND status = 'filled'
"""


@dataclass(frozen=True)
class Anchor:
    time: datetime
    price: float
    running_high: float
    high_hour: datetime


def finite(value):
    return value is not None and isfinite(value)


def positive(value):
    return finite(value) and value > 0


def weighted_funding_bps(bars):
    num = 0.0
    den = 0.0
    for bar in bars:
        avg = bar.get("funding_avg")
        mins = bar.get("funding_minutes")
        if finite(avg) and finite(mins) and mins > 0:
            num += float(avg) * 10000.0 * float(mins)
            den += float(mins)
    return num / den if den > 0 else None


def latest_finite(bars, field):
    value = None
    for bar in bars:
        item = bar.get(field)
        if finite(item):
            value = float(item)
    return value


def coin_oi_change_pct(bars):
    first = None
    last = None
    for bar in bars:
        oi_usd = bar.get("oi_usd")
        close = bar.get("close")
        if positive(oi_usd) and positive(close):
            coins = float(oi_usd) / float(close)
            if first is None:
                first = coins
            last = coins
    if first is None or last is None or first <= 0:
        return None
    return (last / first - 1.0) * 100.0


def is_squeeze_danger(funding_bps):
    return finite(funding_bps) and float(funding_bps) < SQUEEZE_FUNDING_BPS_THRESHOLD


def min_hourly_funding_bps(bars):
    values = [
        float(bar["funding_avg"]) * 10000.0
        for bar in bars
        if finite(bar.get("funding_avg"))
        and finite(bar.get("funding_minutes"))
        and float(bar["funding_minutes"]) > 0
    ]
    return min(values) if values else None


def retail_ls_path(bars):
    """Return (ls_start, ls_min, ls_now) across chronological bars."""
    ls_start = None
    ls_min = None
    ls_now = None
    for bar in bars:
        first_v = bar.get("account_ls_first")
        last_v = bar.get("account_ls_last")
        min_v = bar.get("account_ls_min")
        start_cand = first_v if finite(first_v) else last_v
        if ls_start is None and finite(start_cand):
            ls_start = float(start_cand)
        cands = [float(v) for v in (first_v, min_v, last_v) if finite(v)]
        if cands:
            bar_min = min(cands)
            ls_min = bar_min if ls_min is None else min(ls_min, bar_min)
        if finite(last_v):
            ls_now = float(last_v)
    return ls_start, ls_min, ls_now


def sum_liquidations(bars):
    short_liq = 0.0
    long_liq = 0.0
    for bar in bars:
        s_val = bar.get("short_liq_usd")
        l_val = bar.get("long_liq_usd")
        if finite(s_val) and float(s_val) > 0:
            short_liq += float(s_val)
        if finite(l_val) and float(l_val) > 0:
            long_liq += float(l_val)
    return short_liq, long_liq


def _first_positive_close(bars):
    for bar in bars:
        close = bar.get("close")
        if positive(close):
            return float(close)
    return None


def classify_squeeze_type(
    *,
    hours_up: float | None,
    rise_pct: float | None,
    funding_bps: float | None,
    funding_sq: bool,
    ls_start: float | None,
    ls_min: float | None,
    ls_now: float | None,
    oi_chg_pct: float | None,
    liq_dom: bool,
) -> SqueezeType | None:
    """Causal S2 -> S1 -> S3 -> None classifier on [start_at, now] metrics."""
    if not finite(funding_bps):
        return None
    ls_dropped = finite(ls_start) and finite(ls_now) and float(ls_now) < float(ls_start)
    if (
        finite(hours_up)
        and float(hours_up) <= SQUEEZE_FAST_MAX_HOURS
        and finite(rise_pct)
        and float(rise_pct) >= SQUEEZE_S2_MIN_RISE_PCT
        and liq_dom
        and finite(oi_chg_pct)
        and float(oi_chg_pct) < SQUEEZE_S2_MAX_OI_CHG_PCT
        and (
            funding_sq
            or (finite(ls_min) and float(ls_min) < SQUEEZE_S1_MAX_LS_MIN)
            or ls_dropped
        )
    ):
        return "s2_rocket"
    if (
        finite(hours_up)
        and float(hours_up) > SQUEEZE_FAST_MAX_HOURS
        and funding_sq
        and finite(ls_min)
        and float(ls_min) < SQUEEZE_S1_MAX_LS_MIN
        and finite(oi_chg_pct)
        and float(oi_chg_pct) >= SQUEEZE_S1_MIN_OI_CHG_PCT
        and liq_dom
    ):
        return "s1_slow"
    if funding_sq and finite(ls_min) and float(ls_min) >= SQUEEZE_S3_MIN_LS_MIN:
        return "s3_retail_long"
    return None


def evaluate_squeeze_phase(
    hourly_bars, start_at, latest_pub, *, now=None, ref_high=None, start_price=None
):
    """Evaluate mutually exclusive 'pump' vs 'fall' squeeze state (rule v3)."""
    ref_hour = floor_hour(now) if now is not None else latest_pub
    window = sorted(
        (bar for bar in hourly_bars if start_at <= bar["hour"] <= ref_hour),
        key=lambda row: row["hour"],
    )
    if (
        ref_high is not None
        and positive(ref_high.high)
        and ref_high.high_at is not None
    ):
        running_high = float(ref_high.high)
        high_hour = floor_hour(ref_high.high_at)
    else:
        running_high, high_hour = running_high_from_bars(window)
    if running_high is None or high_hour is None:
        return {
            "near_high": True,
            "active_kind": None,
            "squeeze_type": None,
            "metrics": None,
            "funding_sq": False,
            "pump_funding_bps": None,
            "pump_funding_eff": None,
            "fall_funding_bps": None,
            "fall_funding_minutes": 0,
            "retail_ls": None,
            "basis_bps": None,
            "high_hour": None,
            "running_high": None,
        }
    cur_price = latest_finite(window, "close")
    near_by_time = (ref_hour - high_hour) <= SQUEEZE_NEAR_HIGH_HOURS * HOUR
    near_by_price = (
        positive(cur_price)
        and float(cur_price) >= SQUEEZE_NEAR_HIGH_FRACTION * running_high
    )
    near_high = near_by_time or near_by_price
    pump_bars = [bar for bar in window if bar["hour"] <= high_hour]
    fall_bars = [bar for bar in window if bar["hour"] > high_hour]
    pump_funding_bps = weighted_funding_bps(pump_bars)
    window_funding_bps = weighted_funding_bps(window)
    pump_funding_eff = (
        pump_funding_bps if finite(pump_funding_bps) else window_funding_bps
    )
    min_hr_funding = min_hourly_funding_bps(window)
    funding_sq = (
        is_squeeze_danger(pump_funding_bps)
        or is_squeeze_danger(window_funding_bps)
        or (
            min_hr_funding is not None
            and min_hr_funding <= SQUEEZE_MIN_HOURLY_FUNDING_BPS
        )
    )
    fall_funding_bps = weighted_funding_bps(fall_bars) if fall_bars else None
    fall_funding_minutes = sum(
        int(bar["funding_minutes"])
        for bar in fall_bars
        if finite(bar.get("funding_avg"))
        and finite(bar.get("funding_minutes"))
        and bar["funding_minutes"] > 0
    )
    metric_bars = pump_bars if near_high else (fall_bars or window)
    retail_ls = latest_finite(metric_bars, "account_ls_last")
    basis_bps = latest_finite(metric_bars, "basis_avg")

    squeeze_type: SqueezeType | None = None
    metrics: dict | None = None
    if near_high:
        hours_up = max(0.0, (high_hour - start_at).total_seconds() / 3600.0)
        start_px = (
            float(start_price)
            if positive(start_price)
            else _first_positive_close(window)
        )
        rise_pct = (
            (running_high / start_px - 1.0) * 100.0 if positive(start_px) else None
        )
        ls_start, ls_min, ls_now = retail_ls_path(window)
        oi_chg_pct = coin_oi_change_pct(window)
        short_liq, long_liq = sum_liquidations(window)
        liq_dom = short_liq > long_liq
        squeeze_type = classify_squeeze_type(
            hours_up=hours_up,
            rise_pct=rise_pct,
            funding_bps=pump_funding_eff,
            funding_sq=funding_sq,
            ls_start=ls_start,
            ls_min=ls_min,
            ls_now=ls_now,
            oi_chg_pct=oi_chg_pct,
            liq_dom=liq_dom,
        )
        if (funding_sq or squeeze_type == "s2_rocket") and finite(pump_funding_eff):
            active_kind = "pump"
            metrics = {
                "hours_up": round(hours_up, 2),
                "rise_pct": round(rise_pct, 2) if finite(rise_pct) else None,
                "oi_chg_pct": round(oi_chg_pct, 2) if finite(oi_chg_pct) else None,
                "pump_funding_bps": round(float(pump_funding_eff), 2),
                "min_hourly_funding_bps": (
                    round(min_hr_funding, 2) if finite(min_hr_funding) else None
                ),
                "ls_start": round(ls_start, 3) if finite(ls_start) else None,
                "ls_min": round(ls_min, 3) if finite(ls_min) else None,
                "ls_now": round(ls_now, 3) if finite(ls_now) else None,
                "short_liq_usd": round(short_liq, 2),
                "long_liq_usd": round(long_liq, 2),
                "liq_dom": liq_dom,
            }
        else:
            active_kind = None
            squeeze_type = None
    elif (
        fall_bars
        and fall_funding_minutes >= SQUEEZE_FALL_MIN_FUNDING_MINUTES
        and is_squeeze_danger(fall_funding_bps)
    ):
        active_kind = "fall"
    else:
        active_kind = None
    return {
        "near_high": near_high,
        "active_kind": active_kind,
        "squeeze_type": squeeze_type,
        "metrics": metrics,
        "funding_sq": funding_sq,
        "pump_funding_bps": pump_funding_bps,
        "pump_funding_eff": pump_funding_eff,
        "fall_funding_bps": fall_funding_bps,
        "fall_funding_minutes": fall_funding_minutes,
        "retail_ls": retail_ls,
        "basis_bps": basis_bps,
        "high_hour": high_hour,
        "running_high": running_high,
    }


def find_primary_anchor(hourly_bars, start_at, trigger_at, *, max_close=None):
    """First hour close T >= trigger_at + 1h where high was >= 3 closed hours ago."""
    running_high = None
    high_hour = None
    required = PRIMARY_PAUSE_HOURS * HOUR
    earliest_close = trigger_at + PRIMARY_ANCHOR_START_DELAY
    for bar in sorted(hourly_bars, key=lambda row: row["hour"]):
        hour = bar["hour"]
        if hour < start_at:
            continue
        close_time = hour + HOUR
        if max_close is not None and close_time > max_close:
            break
        high = bar.get("high")
        if positive(high) and (running_high is None or high > running_high):
            running_high = float(high)
            high_hour = hour
        if (
            close_time >= earliest_close
            and running_high is not None
            and high_hour is not None
            and hour - high_hour >= required
            and positive(bar.get("close"))
        ):
            return Anchor(
                time=close_time,
                price=float(bar["close"]),
                running_high=running_high,
                high_hour=high_hour,
            )
    return None


def in_live_insert_window(anchor_at, now):
    return anchor_at + LIVE_INSERT_MIN_DELAY <= now <= anchor_at + LIVE_INSERT_MAX_DELAY


def qualifies_rocket(base30, running_high, hours_up, rise_pct):
    if not (positive(base30) and positive(running_high)):
        return False
    if float(running_high) < BASE_PUMP_MULTIPLIER * float(base30):
        return False
    fast = float(hours_up) <= ROCKET_MAX_HOURS_UP
    big = float(rise_pct) >= ROCKET_MIN_RISE_PCT
    return fast or big


def compute_anchor_features(hourly_bars, start_at, start_price, anchor, base30):
    window = sorted(
        (
            bar
            for bar in hourly_bars
            if start_at <= bar["hour"] and bar["hour"] + HOUR <= anchor.time
        ),
        key=lambda row: row["hour"],
    )
    rise_pct = (anchor.running_high / float(start_price) - 1.0) * 100.0
    hours_up = (anchor.high_hour - start_at).total_seconds() / 3600.0
    return {
        "rise_pct": rise_pct,
        "hours_up": hours_up,
        "funding_bps": weighted_funding_bps(window),
        "retail_ls": latest_finite(window, "account_ls_last"),
        "basis_bps": latest_finite(window, "basis_avg"),
        "oi_change_pct": coin_oi_change_pct(window),
        "base30": float(base30) if positive(base30) else None,
    }


def resolve_fill(anchor_at, now, minute_bars):
    target_bar = anchor_at + FILL_BAR_OFFSET
    fallback_end = anchor_at + FILL_FALLBACK_END
    valid = sorted(
        (
            bar
            for bar in minute_bars
            if target_bar <= bar["time"] <= fallback_end
            and positive(bar.get("price_close"))
        ),
        key=lambda row: row["time"],
    )
    if valid and valid[0]["time"] == target_bar:
        return "filled", target_bar, target_bar + MINUTE, float(valid[0]["price_close"])
    if now < fallback_end:
        return "pending", None, None, None
    if valid:
        bar = valid[0]
        return "filled", bar["time"], bar["time"] + MINUTE, float(bar["price_close"])
    return "no_fill", None, None, None


def select_random_peers(cycle_id, signal_symbol, available_symbols):
    pool = sorted(
        {
            symbol
            for symbol in available_symbols
            if symbol != signal_symbol and symbol not in EXCLUDED_SYMBOLS
        }
    )
    if len(pool) <= RAND_PEER_COUNT:
        return pool
    rng = random.Random(f"rocket:{cycle_id}")
    return rng.sample(pool, RAND_PEER_COUNT)


def settlement_times(start_at, end_at):
    if end_at <= start_at:
        return []
    start_utc = start_at.astimezone(timezone.utc)
    end_utc = end_at.astimezone(timezone.utc)
    day = start_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    stamps = []
    while day <= end_utc:
        for hour in FUNDING_SETTLE_HOURS:
            stamp = day + timedelta(hours=hour)
            if start_utc < stamp <= end_utc:
                stamps.append(stamp)
        day += DAY
    return stamps


def sum_short_funding(rows, fill_at, exit_at):
    total = 0.0
    missing = 0
    for settle in settlement_times(fill_at, exit_at):
        lo = settle - FUNDING_PROBE_WINDOW
        rate = None
        best_time = None
        for row in rows:
            stamp = row["time"]
            if lo <= stamp <= settle and finite(row.get("funding_rate")):
                if best_time is None or stamp > best_time:
                    best_time = stamp
                    rate = float(row["funding_rate"])
        if rate is None:
            missing += 1
        else:
            total += rate
    return total, missing


def _latest_valid_close(path, end_bar, window=FUNDING_PROBE_WINDOW):
    lo = end_bar - window
    best = None
    for row in path:
        stamp = row["time"]
        if lo <= stamp <= end_bar and positive(row.get("price_close")):
            best = row
    return best


def _last_valid_close(path):
    best = None
    for row in path:
        if positive(row.get("price_close")):
            best = row
    return best


def score_path(entry_price, fill_bar_time, rows, *, peer=False):
    """Score x1 (SL 20% / 72h) and x2 (48h, floored -95%) strictly after fill bar."""
    fill_at = fill_bar_time + MINUTE
    x1_end_bar = fill_bar_time + X1_HOLD
    x2_end_bar = fill_bar_time + X2_HOLD
    path = sorted(
        (row for row in rows if fill_bar_time < row["time"] <= x1_end_bar),
        key=lambda row: row["time"],
    )
    highs = [float(r["price_high"]) for r in path if positive(r.get("price_high"))]
    lows = [float(r["price_low"]) for r in path if positive(r.get("price_low"))]
    max_up_72h = max(highs) / entry_price - 1.0 if highs else None
    max_down_72h = min(lows) / entry_price - 1.0 if lows else None

    stop_price = (1.0 + X1_STOP_PCT) * entry_price
    stop_bar = next(
        (
            row
            for row in path
            if positive(row.get("price_high"))
            and float(row["price_high"]) >= stop_price
        ),
        None,
    )
    forced = False

    if stop_bar is not None:
        x1_reason = "sl"
        x1_exit_at = stop_bar["time"] + MINUTE
        expected_x1 = max(1, int((stop_bar["time"] - fill_bar_time) // MINUTE))
        valid_x1 = sum(
            1
            for row in path
            if row["time"] <= stop_bar["time"]
            and positive(row.get("price_high"))
            and positive(row.get("price_close"))
        )
        cov_x1_ok = valid_x1 / expected_x1 >= MIN_COVERAGE_RATIO
        x1_funding, x1_funding_missing = sum_short_funding(rows, fill_at, x1_exit_at)
        raw_x1 = -X1_STOP_PCT - ROUND_TRIP_COST + x1_funding
        if peer:
            x1_censored = False
            x1_ret = raw_x1
            if not cov_x1_ok:
                forced = True
        else:
            x1_censored = not cov_x1_ok
            x1_ret = None if x1_censored else raw_x1
    else:
        x1_reason = "time"
        x1_exit_at = fill_at + X1_HOLD
        expected_x1 = int(X1_HOLD // MINUTE)
        valid_x1 = sum(1 for row in path if positive(row.get("price_close")))
        cov_x1_ok = valid_x1 / expected_x1 >= MIN_COVERAGE_RATIO
        end_bar_x1 = _latest_valid_close(path, x1_end_bar)
        if peer:
            if cov_x1_ok and end_bar_x1 is not None:
                exit_price = float(end_bar_x1["price_close"])
                exit_at = x1_exit_at
            else:
                forced = True
                fallback = _last_valid_close(path)
                if fallback is not None:
                    exit_price = float(fallback["price_close"])
                    exit_at = fallback["time"] + MINUTE
                else:
                    exit_price = entry_price
                    exit_at = fill_at
            x1_funding, x1_funding_missing = sum_short_funding(rows, fill_at, exit_at)
            x1_ret = -(exit_price / entry_price - 1.0) - ROUND_TRIP_COST + x1_funding
            x1_censored = False
        elif not cov_x1_ok or end_bar_x1 is None:
            x1_censored = True
            x1_ret = None
            x1_funding = None
            x1_funding_missing = None
        else:
            x1_censored = False
            exit_price = float(end_bar_x1["price_close"])
            x1_funding, x1_funding_missing = sum_short_funding(
                rows, fill_at, x1_exit_at
            )
            x1_ret = -(exit_price / entry_price - 1.0) - ROUND_TRIP_COST + x1_funding

    x2_path = [row for row in path if row["time"] <= x2_end_bar]
    expected_x2 = int(X2_HOLD // MINUTE)
    valid_x2 = sum(1 for row in x2_path if positive(row.get("price_close")))
    cov_x2_ok = valid_x2 / expected_x2 >= MIN_COVERAGE_RATIO
    end_bar_x2 = _latest_valid_close(x2_path, x2_end_bar)
    if peer:
        if cov_x2_ok and end_bar_x2 is not None:
            exit2_price = float(end_bar_x2["price_close"])
            exit2_at = fill_at + X2_HOLD
        else:
            forced = True
            fallback2 = _last_valid_close(x2_path)
            if fallback2 is not None:
                exit2_price = float(fallback2["price_close"])
                exit2_at = fallback2["time"] + MINUTE
            else:
                exit2_price = entry_price
                exit2_at = fill_at
        x2_funding, x2_funding_missing = sum_short_funding(rows, fill_at, exit2_at)
        x2_ret = max(
            X2_RETURN_FLOOR,
            -(exit2_price / entry_price - 1.0) - ROUND_TRIP_COST + x2_funding,
        )
        x2_censored = False
    elif not cov_x2_ok or end_bar_x2 is None:
        x2_censored = True
        x2_ret = None
        x2_funding = None
        x2_funding_missing = None
    else:
        x2_censored = False
        exit2_price = float(end_bar_x2["price_close"])
        x2_funding, x2_funding_missing = sum_short_funding(
            rows, fill_at, fill_at + X2_HOLD
        )
        x2_ret = max(
            X2_RETURN_FLOOR,
            -(exit2_price / entry_price - 1.0) - ROUND_TRIP_COST + x2_funding,
        )

    status = "censored" if (x1_censored and x2_censored) else "scored"
    return {
        "status": status,
        "x1_ret": x1_ret,
        "x1_exit_at": x1_exit_at,
        "x1_reason": x1_reason,
        "x1_censored": x1_censored,
        "x1_funding": x1_funding,
        "x1_funding_missing": x1_funding_missing,
        "x2_ret": x2_ret,
        "x2_censored": x2_censored,
        "x2_funding": x2_funding,
        "x2_funding_missing": x2_funding_missing,
        "max_up_72h": max_up_72h,
        "max_down_72h": max_down_72h,
        "forced": forced,
    }


def score_peers(peers, fill_bar_time, rows_by_symbol):
    x1_values = []
    x2_values = []
    forced_count = 0
    for peer in peers:
        peer_rows = rows_by_symbol.get(peer, ())
        entry_bar = next(
            (
                row
                for row in peer_rows
                if row["time"] == fill_bar_time and positive(row.get("price_close"))
            ),
            None,
        )
        if entry_bar is None:
            forced_count += 1
            continue
        outcome = score_path(
            float(entry_bar["price_close"]), fill_bar_time, peer_rows, peer=True
        )
        if outcome["forced"]:
            forced_count += 1
        if outcome["x1_ret"] is not None:
            x1_values.append(outcome["x1_ret"])
        if outcome["x2_ret"] is not None:
            x2_values.append(outcome["x2_ret"])
    mean_x1 = sum(x1_values) / len(x1_values) if x1_values else None
    mean_x2 = sum(x2_values) / len(x2_values) if x2_values else None
    return mean_x1, mean_x2, forced_count


async def _scan_squeeze(db, now, latest_pub):
    """Evaluate active pump/fall squeezes every minute with live minute overlay."""
    excluded = list(EXCLUDED_SYMBOLS)
    open_cycles = await db.fetch(OPEN_CYCLES_SQL, excluded, now)
    active_rows = await db.fetch(ACTIVE_SQUEEZE_SQL)
    active_by_key = {(row["cycle_id"], row["kind"]): row for row in active_rows}
    open_ids = {row["id"] for row in open_cycles}

    for (cycle_id, _kind), active in active_by_key.items():
        if cycle_id not in open_ids:
            await db.execute(CLOSE_SQUEEZE_SQL, active["id"], now, None, None, None)

    if not open_cycles:
        return

    symbols = sorted({row["symbol"] for row in open_cycles})
    min_start = min(row["start_at"] for row in open_cycles)
    bars_by_symbol = defaultdict(list)
    if min_start <= latest_pub:
        for row in await db.fetch(HOURLY_BARS_SQL, symbols, min_start, latest_pub):
            bars_by_symbol[row["symbol"]].append(row)

    # Strict partition: minute overlay covers ONLY unpublished hours >= latest_pub + 1h.
    overlay_start = max(min_start, latest_pub + HOUR)
    if overlay_start <= now:
        for row in await db.fetch(SQUEEZE_MINUTE_BARS_SQL, symbols, overlay_start, now):
            bars_by_symbol[row["symbol"]].append(row)

    # Shared rule v2.1 reference high (open cycle hourly + minute highs).
    cycle_highs = await read_open_cycle_highs(db, now, symbols=symbols, timeout=None)

    for cycle in open_cycles:
        result = evaluate_squeeze_phase(
            bars_by_symbol.get(cycle["symbol"], ()),
            cycle["start_at"],
            latest_pub,
            now=now,
            ref_high=cycle_highs.get(cycle["symbol"]),
            start_price=cycle["start_price"],
        )
        active_kind = result["active_kind"]
        retail_ls = result["retail_ls"]
        basis_bps = result["basis_bps"]
        funding_by_kind = {
            "pump": result["pump_funding_eff"],
            "fall": result["fall_funding_bps"],
        }
        type_by_kind = {"pump": result["squeeze_type"], "fall": None}
        metrics_by_kind = {
            "pump": (
                json.dumps(result["metrics"], ensure_ascii=False)
                if result["metrics"] is not None
                else None
            ),
            "fall": None,
        }
        for kind in ("pump", "fall"):
            active = active_by_key.get((cycle["id"], kind))
            funding_bps = funding_by_kind[kind]
            if active_kind == kind and funding_bps is not None:
                sq_type = type_by_kind[kind]
                metrics_json = metrics_by_kind[kind]
                if active is None:
                    await db.execute(
                        INSERT_SQUEEZE_SQL,
                        cycle["id"],
                        kind,
                        cycle["symbol"],
                        now,
                        funding_bps,
                        retail_ls,
                        basis_bps,
                        sq_type,
                        metrics_json,
                    )
                else:
                    await db.execute(
                        UPDATE_SQUEEZE_SQL,
                        active["id"],
                        funding_bps,
                        retail_ls,
                        basis_bps,
                        sq_type,
                        metrics_json,
                        now,
                    )
            elif active is not None:
                await db.execute(
                    CLOSE_SQUEEZE_SQL,
                    active["id"],
                    now,
                    funding_bps,
                    retail_ls,
                    basis_bps,
                )


async def _scan_hourly(db, now, latest_pub):
    """Evaluate pre-registered rocket_fade strictly on published hourly bars only."""
    excluded = list(EXCLUDED_SYMBOLS)
    candidates = await db.fetch(
        ROCKET_CANDIDATES_SQL, excluded, now - ROCKET_CANDIDATE_LOOKBACK
    )
    if not candidates:
        return

    symbols = sorted({row["symbol"] for row in candidates})
    min_start = min(row["start_at"] for row in candidates)
    bars_by_symbol = defaultdict(list)
    if min_start <= latest_pub:
        for row in await db.fetch(HOURLY_BARS_SQL, symbols, min_start, latest_pub):
            bars_by_symbol[row["symbol"]].append(row)

    max_close = latest_pub + HOUR
    for cycle in candidates:
        if not positive(cycle["start_price"]):
            continue
        anchor = find_primary_anchor(
            bars_by_symbol.get(cycle["symbol"], ()),
            cycle["start_at"],
            cycle["trigger_at"],
            max_close=max_close,
        )
        if anchor is None or not in_live_insert_window(anchor.time, now):
            continue
        feats = compute_anchor_features(
            bars_by_symbol.get(cycle["symbol"], ()),
            cycle["start_at"],
            cycle["start_price"],
            anchor,
            cycle["base30"],
        )
        if not qualifies_rocket(
            feats["base30"], anchor.running_high, feats["hours_up"], feats["rise_pct"]
        ):
            continue
        blocked = is_squeeze_danger(feats["funding_bps"])
        await db.execute(
            INSERT_ROCKET_SQL,
            cycle["id"],
            cycle["symbol"],
            anchor.time,
            cycle["start_at"],
            float(cycle["start_price"]),
            anchor.running_high,
            anchor.high_hour,
            feats["rise_pct"],
            feats["hours_up"],
            feats["base30"],
            feats["funding_bps"],
            feats["retail_ls"],
            feats["oi_change_pct"],
            blocked,
            now,
        )


async def _fill_pending(db, now):
    pending = await db.fetch(PENDING_ROCKETS_SQL)
    for row in pending:
        anchor_at = row["anchor_at"]
        target_bar = anchor_at + FILL_BAR_OFFSET
        fallback_end = anchor_at + FILL_FALLBACK_END
        bars = await db.fetch(FILL_WINDOW_SQL, row["symbol"], target_bar, fallback_end)
        status, fill_bar_time, fill_at, price = resolve_fill(anchor_at, now, bars)
        if status == "filled":
            avail = [
                item["symbol"]
                for item in await db.fetch(AVAILABLE_PEERS_SQL, fill_bar_time)
            ]
            peers = select_random_peers(row["cycle_id"], row["symbol"], avail)
            await db.execute(
                MARK_FILLED_SQL, row["id"], fill_bar_time, fill_at, price, peers
            )
        elif status == "no_fill":
            await db.execute(MARK_NO_FILL_SQL, row["id"])


async def _score_matured(db, now):
    cutoff = now - X1_HOLD - SCORE_DELAY_AFTER_HOLD
    matured = await db.fetch(MATURED_ROCKETS_SQL, cutoff, MAX_SCORE_PER_TICK)
    for row in matured:
        peers = list(row["rand_peers"] or ())
        symbols = sorted({row["symbol"], *peers})
        fill_bar_time = row["fill_bar_time"]
        minute_rows = await db.fetch(
            SCORE_MINUTES_SQL,
            symbols,
            fill_bar_time,
            fill_bar_time + X1_HOLD,
        )
        rows_by_symbol = defaultdict(list)
        for item in minute_rows:
            rows_by_symbol[item["symbol"]].append(item)
        outcome = score_path(
            float(row["price"]),
            fill_bar_time,
            rows_by_symbol.get(row["symbol"], ()),
            peer=False,
        )
        rand_x1, rand_x2, rand_forced = score_peers(
            peers, fill_bar_time, rows_by_symbol
        )
        await db.execute(
            SAVE_SCORE_SQL,
            row["id"],
            outcome["status"],
            outcome["x1_ret"],
            outcome["x1_exit_at"],
            outcome["x1_reason"],
            outcome["x1_censored"],
            outcome["x1_funding"],
            outcome["x1_funding_missing"],
            outcome["x2_ret"],
            outcome["x2_censored"],
            outcome["x2_funding"],
            outcome["x2_funding_missing"],
            outcome["max_up_72h"],
            outcome["max_down_72h"],
            rand_x1,
            rand_x2,
            rand_forced,
            now,
        )


def scan_slot(now):
    """Minute-of-hour slot forcing at least one scan per live-insert subwindow."""
    minute = now.astimezone(timezone.utc).minute
    if minute < 16:
        return 0
    if minute < 20:
        return 1
    if minute < 25:
        return 2
    if minute < 30:
        return 3
    return 4


async def run(db, now, *, state=None):
    """Run inside the scheduler's advisory-locked transaction."""
    await db.execute(STATEMENT_TIMEOUT_SQL)
    latest_pub = latest_published_hour(now)
    await _scan_squeeze(db, now, latest_pub)
    should_scan = True
    scan_key = None
    if state is not None:
        watermark = await db.fetchval(CYCLE_WATERMARK_SQL, list(EXCLUDED_SYMBOLS))
        scan_key = (latest_pub, watermark, scan_slot(now))
        if state.get("scan_key") == scan_key:
            should_scan = False
    if should_scan:
        await _scan_hourly(db, now, latest_pub)
        if state is not None:
            state["scan_key"] = scan_key
    await _fill_pending(db, now)
    await _score_matured(db, now)

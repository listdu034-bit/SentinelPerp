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

from backend.binance.features import is_pre_live_cycle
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
RISE_S4_MIN_OI_CHG_PCT = 15.0
SqueezeType = Literal["s1_slow", "s2_rocket", "s3_retail_long"]
RiseType = Literal["s1_slow", "s2_rocket", "s3_retail_long", "s4_build"]
TopType = Literal["t1_blowoff", "t2_post_short", "t3_platform", "t4_long_crowd"]
TOP_TYPE_PRECEDENCE: tuple[TopType, ...] = (
    "t1_blowoff",
    "t2_post_short",
    "t3_platform",
    "t4_long_crowd",
)

# Live provisional top types T1-T4 on open cycles after running high H at h_H
# (2026-12-16, decision 24). Reset on every new high; paper-measured only.
TOP_VOL_P0_LOOKBACK = 7 * DAY
TOP_VOL_P0_MIN_HOURS_BINANCE = 100
TOP_CLIMAX_VOL_MULT = 3.0
TOP_T1_MAX_HOURS = 6.0
TOP_T1_MAX_PRICE_RATIO = 0.90
TOP_T2_MIN_HOURS = 3.0
TOP_T2_MAX_PRICE_RATIO = 0.85
TOP_T2_MIN_OI_CHG_PCT = -10.0
TOP_T3_MIN_HOURS = 12.0
TOP_T3_MIN_LOW_RATIO = 0.90
TOP_T3_MAX_OI_CHG_PCT = 10.0
TOP_T4_MIN_HOURS = 1.0
TOP_T4_MIN_RETAIL_LS = 1.2
TOP_T4_MIN_FUNDING_BPS = 0.0
TOP_T4_MAX_PRICE_RATIO = 0.95

# Causal final-minute outcome fill for cycle_type_events
TYPE_OUTCOME_24H = 24 * HOUR
TYPE_OUTCOME_72H = 72 * HOUR
TYPE_OUTCOME_FINAL_DELAY = 10 * MINUTE
TYPE_OUTCOME_ENTRY_DEADLINE = 15 * MINUTE
TYPE_OUTCOME_MAX_PER_TICK = 5

# Forward paper short journal on cycle_type_events (2026-12-16, decision 27):
# T4 (primary) + T2 (secondary E1a + hourly E1b); no orders, never enters slots.
PAPER_SHORT_TYPES = ("t4_long_crowd", "t2_post_short")
PAPER_SHORT_HOLD = 48 * HOUR
PAPER_SHORT_MAX_STOP_PCT = 0.20
PAPER_SHORT_DUE_OFFSET = 49 * HOUR + 15 * MINUTE
PAPER_SHORT_MAX_PER_TICK = 2
PAPER_SHORT_E1B_BOUNCE_RATIO = 1.08
PAPER_SHORT_E1B_FUNDING_RATE = -0.0005
FORCE_CUSTOM_PLAN_SQL = "SET LOCAL plan_cache_mode = force_custom_plan"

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
  AND status <> 'superseded'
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

BINANCE_OPEN_CYCLES_SQL = """
SELECT id, symbol, start_at, start_price, trigger_at, base30
FROM library_cycles
WHERE direction = 'up'
  AND status = 'open'
  AND end_at IS NULL
  AND coalesce(end_reason, '') <> 'unverified'
  AND trigger_at <= $2
  AND symbol <> ALL($1::text[])
  AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)
ORDER BY id
"""

ROCKET_CANDIDATES_SQL = """
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at, c.base30
FROM library_cycles c
WHERE c.direction = 'up'
  AND c.status <> 'superseded'
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.symbol <> ALL($1::text[])
  AND c.trigger_at >= $2
  AND NOT EXISTS (
      SELECT 1 FROM cycle_watch_rocket r WHERE r.cycle_id = c.id
  )
ORDER BY c.trigger_at, c.id
"""

BINANCE_ROCKET_CANDIDATES_SQL = """
SELECT c.id, c.symbol, c.start_at, c.start_price, c.trigger_at, c.base30
FROM library_cycles c
WHERE c.direction = 'up'
  AND c.status <> 'superseded'
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND c.symbol <> ALL($1::text[])
  AND c.trigger_at >= $2
  AND (c.prior_high_close IS NULL OR c.breakout_at IS NOT NULL)
  AND NOT EXISTS (
      SELECT 1 FROM cycle_watch_rocket r WHERE r.cycle_id = c.id
  )
ORDER BY c.trigger_at, c.id
"""

HOURLY_BARS_SQL = """
SELECT symbol, hour, high, low, close, oi_usd, funding_avg, funding_minutes,
       account_ls_last, basis_avg, short_liq_usd, long_liq_usd, volume_usd
FROM feature_hourly
WHERE symbol = ANY($1::text[]) AND hour >= $2 AND hour <= $3
ORDER BY symbol, hour
"""

VOL_P0_BATCH_SQL = """
WITH targets AS (
    SELECT *
    FROM unnest($1::bigint[], $2::text[], $3::timestamptz[])
        AS t(cycle_id, symbol, start_at)
)
SELECT t.cycle_id,
       avg(f.volume_usd) FILTER (
           WHERE f.volume_usd IS NOT NULL
             AND f.volume_usd >= 0
             AND f.volume_usd < 'Infinity'
       ) AS vol_p0
FROM targets t
LEFT JOIN feature_hourly f
  ON f.symbol = t.symbol
 AND f.hour >= $4
 AND f.hour < $5
 AND f.hour >= t.start_at - interval '7 days'
 AND f.hour < t.start_at
GROUP BY t.cycle_id
"""

VOL_P0_BINANCE_BATCH_SQL = """
WITH targets AS (
    SELECT *
    FROM unnest($1::bigint[], $2::text[], $3::timestamptz[])
        AS t(cycle_id, symbol, start_at)
)
SELECT t.cycle_id,
       CASE WHEN count(*) FILTER (
           WHERE f.volume_usd IS NOT NULL
             AND f.volume_usd >= 0
             AND f.volume_usd < 'Infinity'
       ) >= 100
       THEN avg(f.volume_usd) FILTER (
           WHERE f.volume_usd IS NOT NULL
             AND f.volume_usd >= 0
             AND f.volume_usd < 'Infinity'
       ) END AS vol_p0
FROM targets t
LEFT JOIN feature_hourly f
  ON f.symbol = t.symbol
 AND f.hour >= $4
 AND f.hour < $5
 AND f.hour >= t.start_at - interval '7 days'
 AND f.hour < t.start_at
GROUP BY t.cycle_id
"""

SQUEEZE_MINUTE_BARS_SQL = """
SELECT symbol,
       date_trunc('hour', time, 'UTC') AS hour,
       max(coalesce(price_high, price_close)) FILTER (
           WHERE coalesce(price_high, price_close) > 0
             AND coalesce(price_high, price_close) < 'Infinity'
       ) AS high,
       min(coalesce(price_low, price_close)) FILTER (
           WHERE coalesce(price_low, price_close) > 0
             AND coalesce(price_low, price_close) < 'Infinity'
       ) AS low,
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
       coalesce(sum(long_liq_usd), 0.0) AS long_liq_usd,
       coalesce(sum(volume_usd) FILTER (
           WHERE volume_usd >= 0 AND volume_usd < 'Infinity'
       ), 0.0) AS volume_usd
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

ACTIVE_TYPE_EVENTS_SQL = """
SELECT id, cycle_id, symbol, kind, type, ref_high, ref_high_at
FROM cycle_type_events
WHERE cleared_at IS NULL
"""

INSERT_TYPE_EVENT_SQL = """
INSERT INTO cycle_type_events (
    symbol, cycle_id, kind, type, first_at, price_at,
    ref_high, ref_high_at, entry_bar_time, metrics
)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb)
ON CONFLICT DO NOTHING
"""

CLEAR_TYPE_EVENT_SQL = """
UPDATE cycle_type_events
SET cleared_at = $2,
    clear_reason = $3
WHERE id = $1 AND cleared_at IS NULL
"""

UNFILLED_TYPE_EVENTS_SQL = """
SELECT id, symbol, ref_high, entry_bar_time, entry_price,
       ret_24h, ret_72h, max_drop_24h, max_drop_72h, new_high_72h, censored
FROM cycle_type_events
WHERE filled_at IS NULL
  AND (
      (entry_price IS NULL AND entry_bar_time + interval '10 minutes' <= $1)
      OR (
          ret_24h IS NULL
          AND NOT censored
          AND entry_bar_time + interval '24 hours 10 minutes' <= $1
      )
      OR (entry_bar_time + interval '72 hours 10 minutes' <= $1)
  )
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
"""

TYPE_EVENT_ENTRY_SQL = """
SELECT symbol, time, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time = ANY($2::timestamptz[])
  AND time >= $3 AND time <= $4
  AND is_final
  AND price_close > 0 AND price_close < 'Infinity'
"""

TYPE_EVENT_PATHS_SQL = """
SELECT symbol, time, price_high, price_low, price_close
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time > $2 AND time <= $3
  AND is_final
ORDER BY symbol, time
"""

UPDATE_TYPE_EVENT_OUTCOME_SQL = """
UPDATE cycle_type_events
SET entry_price = $2,
    ret_24h = $3,
    ret_72h = $4,
    max_drop_24h = $5,
    max_drop_72h = $6,
    new_high_72h = $7,
    censored = $8,
    filled_at = $9
WHERE id = $1
"""

UNFILLED_PAPER_SHORT_SQL = """
SELECT id, symbol, type, ref_high, entry_bar_time, entry_price
FROM cycle_type_events
WHERE short_filled_at IS NULL
  AND kind = 'top'
  AND type IN ('t4_long_crowd', 't2_post_short')
  AND date_trunc('hour', entry_bar_time, 'UTC')
      + interval '49 hours 15 minutes' <= $1
ORDER BY entry_bar_time ASC, id ASC
LIMIT $2
"""

PAPER_SHORT_MINUTES_SQL = """
SELECT time, price_high, price_low, price_close,
       CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding_rate
FROM market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz - interval '5 minutes'
  AND time <= $3
  AND is_final
ORDER BY time
"""

PAPER_SHORT_ALT_HOURLY_SQL = """
SELECT symbol, hour, open, high, low, close, funding_avg
FROM feature_hourly
WHERE hour >= $1 AND hour <= $2
  AND symbol <> ALL($3::text[])
ORDER BY symbol, hour
"""

PAPER_SHORT_E1B_HOURLY_SQL = """
SELECT hour, open, high, low, close, funding_avg,
       account_ls_last, short_liq_usd, long_liq_usd
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2 AND hour <= $3
ORDER BY hour
"""

UPDATE_PAPER_SHORT_SQL = """
UPDATE cycle_type_events
SET entry_price = coalesce(entry_price, $2),
    short_filled_at = $3,
    short_exit_at = $4,
    short_exit_reason = $5,
    short_gross = $6,
    short_carry = $7,
    short_net = $8,
    short_censored = $9,
    short_alt_net = $10,
    short_e1b_net = $11,
    short_e1b_reason = $12
WHERE id = $1 AND short_filled_at IS NULL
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


def floor_minute(stamp: datetime) -> datetime:
    return stamp.astimezone(timezone.utc).replace(second=0, microsecond=0)


def finite(value):
    return value is not None and isfinite(value)


def positive(value):
    return finite(value) and value > 0


def coin_oi_at_bar(bar):
    if bar is None:
        return None
    oi_usd = bar.get("oi_usd")
    close = bar.get("close")
    if positive(oi_usd) and positive(close):
        return float(oi_usd) / float(close)
    return None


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


def classify_rise_type(
    *,
    squeeze_type: SqueezeType | None,
    funding_sq: bool,
    hours_up: float | None,
    oi_chg_pct: float | None,
) -> RiseType | None:
    """Extend S1-S3 squeeze types with S4 build-up (never creates a squeeze row)."""
    if squeeze_type is not None:
        return squeeze_type
    if (
        not funding_sq
        and finite(hours_up)
        and float(hours_up) > SQUEEZE_FAST_MAX_HOURS
        and finite(oi_chg_pct)
        and float(oi_chg_pct) >= RISE_S4_MIN_OI_CHG_PCT
    ):
        return "s4_build"
    return None


def classify_top_type(
    *,
    elapsed_h: float | None,
    running_high: float | None,
    cur_price: float | None,
    is_climax: bool,
    fall_funding_bps: float | None,
    fall_funding_minutes: int,
    oi_chg_from_h: float | None,
    min_low_since_h: float | None,
    ls_at_h: float | None,
    funding_at_h_bps: float | None,
    after_long_liq: float,
    after_short_liq: float,
    t3_allowed: bool = True,
) -> TopType | None:
    """Causal provisional top classifier with precedence T1 > T2 > T3 > T4."""
    if not (finite(elapsed_h) and positive(running_high) and positive(cur_price)):
        return None
    el = float(elapsed_h)
    high = float(running_high)
    price = float(cur_price)

    if (
        is_climax
        and 0.0 <= el <= TOP_T1_MAX_HOURS
        and price <= TOP_T1_MAX_PRICE_RATIO * high
    ):
        return "t1_blowoff"
    if (
        el >= TOP_T2_MIN_HOURS
        and price < TOP_T2_MAX_PRICE_RATIO * high
        and fall_funding_minutes >= SQUEEZE_FALL_MIN_FUNDING_MINUTES
        and is_squeeze_danger(fall_funding_bps)
        and finite(oi_chg_from_h)
        and float(oi_chg_from_h) >= TOP_T2_MIN_OI_CHG_PCT
    ):
        return "t2_post_short"
    if (
        t3_allowed
        and el >= TOP_T3_MIN_HOURS
        and not is_climax
        and positive(min_low_since_h)
        and float(min_low_since_h) >= TOP_T3_MIN_LOW_RATIO * high
        and price >= TOP_T3_MIN_LOW_RATIO * high
        and finite(oi_chg_from_h)
        and float(oi_chg_from_h) <= TOP_T3_MAX_OI_CHG_PCT
    ):
        return "t3_platform"
    if (
        el >= TOP_T4_MIN_HOURS
        and finite(ls_at_h)
        and float(ls_at_h) >= TOP_T4_MIN_RETAIL_LS
        and finite(funding_at_h_bps)
        and float(funding_at_h_bps) >= TOP_T4_MIN_FUNDING_BPS
        and after_long_liq > after_short_liq
        and price <= TOP_T4_MAX_PRICE_RATIO * high
    ):
        return "t4_long_crowd"
    return None


def evaluate_squeeze_phase(
    hourly_bars,
    start_at,
    latest_pub,
    *,
    now=None,
    ref_high=None,
    start_price=None,
    vol_p0=None,
    require_vol_p0_for_t3: bool = False,
):
    """Evaluate pump/fall squeeze, rise type S1-S4, and live top type T1-T4."""
    ref_hour = floor_hour(now) if now is not None else latest_pub
    eval_now = now if now is not None else ref_hour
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
            "rise_type": None,
            "rise_metrics": None,
            "top_type": None,
            "top_metrics": None,
            "t3_broke": False,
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
            "cur_price": None,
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
    rise_type: RiseType | None = None
    rise_metrics: dict | None = None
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
        joint_rise_metrics = {
            "hours_up": round(hours_up, 2),
            "rise_pct": round(rise_pct, 2) if finite(rise_pct) else None,
            "oi_chg_pct": round(oi_chg_pct, 2) if finite(oi_chg_pct) else None,
            "pump_funding_bps": (
                round(float(pump_funding_eff), 2) if finite(pump_funding_eff) else None
            ),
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
        if (funding_sq or squeeze_type == "s2_rocket") and finite(pump_funding_eff):
            active_kind = "pump"
            metrics = joint_rise_metrics
        else:
            active_kind = None
            squeeze_type = None
        rise_type = classify_rise_type(
            squeeze_type=squeeze_type,
            funding_sq=funding_sq,
            hours_up=hours_up,
            oi_chg_pct=oi_chg_pct,
        )
        if rise_type is not None:
            rise_metrics = joint_rise_metrics
    elif (
        fall_bars
        and fall_funding_minutes >= SQUEEZE_FALL_MIN_FUNDING_MINUTES
        and is_squeeze_danger(fall_funding_bps)
    ):
        active_kind = "fall"
    else:
        active_kind = None

    # Live provisional top types T1-T4 anchored to running high H at h_H.
    high_bar = next((bar for bar in window if bar["hour"] == high_hour), None)
    elapsed_h = (eval_now - high_hour).total_seconds() / 3600.0
    vol_h = (
        float(high_bar["volume_usd"])
        if high_bar is not None and positive(high_bar.get("volume_usd"))
        else None
    )
    vol_ratio = vol_h / float(vol_p0) if positive(vol_h) and positive(vol_p0) else None
    short_liq_h, long_liq_h = (
        sum_liquidations([high_bar]) if high_bar is not None else (0.0, 0.0)
    )
    is_climax = (
        vol_ratio is not None
        and vol_ratio >= TOP_CLIMAX_VOL_MULT
        and short_liq_h > long_liq_h
    )
    oi_h = coin_oi_at_bar(high_bar)
    oi_after_last = None
    for bar in fall_bars:
        coin_oi = coin_oi_at_bar(bar)
        if coin_oi is not None:
            oi_after_last = coin_oi
    oi_chg_from_h = (
        (oi_after_last / oi_h - 1.0) * 100.0
        if (oi_h is not None and oi_after_last is not None and oi_h > 0)
        else None
    )
    after_lows = []
    for bar in fall_bars:
        low_v = bar.get("low")
        if positive(low_v):
            after_lows.append(float(low_v))
        elif positive(bar.get("close")):
            after_lows.append(float(bar["close"]))
    min_low_since_h = min(after_lows) if after_lows else None
    t3_broke = (
        min_low_since_h is not None
        and min_low_since_h < TOP_T3_MIN_LOW_RATIO * running_high
    ) or (
        positive(cur_price) and float(cur_price) < TOP_T3_MIN_LOW_RATIO * running_high
    )
    ls_at_h = (
        float(high_bar["account_ls_last"])
        if high_bar is not None and finite(high_bar.get("account_ls_last"))
        else None
    )
    funding_at_h_bps = (
        float(high_bar["funding_avg"]) * 10000.0
        if high_bar is not None
        and finite(high_bar.get("funding_avg"))
        and finite(high_bar.get("funding_minutes"))
        and float(high_bar["funding_minutes"]) > 0
        else None
    )
    after_short_liq, after_long_liq = sum_liquidations(fall_bars)
    top_type = classify_top_type(
        elapsed_h=elapsed_h,
        running_high=running_high,
        cur_price=cur_price,
        is_climax=is_climax,
        fall_funding_bps=fall_funding_bps,
        fall_funding_minutes=fall_funding_minutes,
        oi_chg_from_h=oi_chg_from_h,
        min_low_since_h=min_low_since_h,
        ls_at_h=ls_at_h,
        funding_at_h_bps=funding_at_h_bps,
        after_long_liq=after_long_liq,
        after_short_liq=after_short_liq,
        t3_allowed=not require_vol_p0_for_t3 or positive(vol_p0),
    )
    top_metrics = (
        {
            "elapsed_h": round(elapsed_h, 2),
            "drawdown_pct": (
                round((float(cur_price) / running_high - 1.0) * 100.0, 2)
                if positive(cur_price)
                else None
            ),
            "vol_ratio": round(vol_ratio, 2) if finite(vol_ratio) else None,
            "short_liq_h_usd": round(short_liq_h, 2),
            "long_liq_h_usd": round(long_liq_h, 2),
            "is_climax": is_climax,
            "oi_chg_from_h_pct": (
                round(oi_chg_from_h, 2) if finite(oi_chg_from_h) else None
            ),
            "fall_funding_bps": (
                round(fall_funding_bps, 2) if finite(fall_funding_bps) else None
            ),
            "fall_funding_minutes": fall_funding_minutes,
            "min_low_ratio": (
                round(min_low_since_h / running_high, 4)
                if positive(min_low_since_h)
                else None
            ),
            "ls_at_h": round(ls_at_h, 3) if finite(ls_at_h) else None,
            "funding_at_h_bps": (
                round(funding_at_h_bps, 2) if finite(funding_at_h_bps) else None
            ),
            "after_short_liq_usd": round(after_short_liq, 2),
            "after_long_liq_usd": round(after_long_liq, 2),
        }
        if top_type is not None
        else None
    )
    return {
        "near_high": near_high,
        "active_kind": active_kind,
        "squeeze_type": squeeze_type,
        "rise_type": rise_type,
        "rise_metrics": rise_metrics,
        "top_type": top_type,
        "top_metrics": top_metrics,
        "t3_broke": t3_broke,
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
        "cur_price": cur_price,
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


def score_type_event_outcomes(entry_price, ref_high, entry_bar_time, rows, now):
    """Score causal 24h/72h final-minute outcomes strictly after entry_bar_time."""
    end_72h = entry_bar_time + TYPE_OUTCOME_72H
    path = sorted(
        (row for row in rows if entry_bar_time < row["time"] <= end_72h),
        key=lambda row: row["time"],
    )

    def _window(horizon: timedelta, *, check_new_high: bool = False):
        if now < entry_bar_time + horizon + TYPE_OUTCOME_FINAL_DELAY:
            return None, None, None, False
        target = entry_bar_time + horizon
        sub = [row for row in path if row["time"] <= target]
        expected = int(horizon // MINUTE)
        valid_close = sum(1 for row in sub if positive(row.get("price_close")))
        valid_hl = [
            row
            for row in sub
            if positive(row.get("price_high"))
            and positive(row.get("price_low"))
            and positive(row.get("price_close"))
        ]
        close_bar = _latest_valid_close(sub, target)
        if (
            close_bar is None
            or valid_close / expected < MIN_COVERAGE_RATIO
            or len(valid_hl) / expected < MIN_COVERAGE_RATIO
        ):
            return None, None, None, True
        ret = float(close_bar["price_close"]) / entry_price - 1.0
        min_low = min(float(row["price_low"]) for row in valid_hl)
        max_drop = min(0.0, min_low / entry_price - 1.0)
        new_high = (
            max(float(row["price_high"]) for row in valid_hl) > ref_high
            if check_new_high
            else None
        )
        return ret, max_drop, new_high, False

    ret_24h, max_drop_24h, _, c24 = _window(TYPE_OUTCOME_24H)
    ret_72h, max_drop_72h, new_high_72h, c72 = _window(
        TYPE_OUTCOME_72H, check_new_high=True
    )
    matured_72h = now >= entry_bar_time + TYPE_OUTCOME_72H + TYPE_OUTCOME_FINAL_DELAY
    return {
        "ret_24h": ret_24h,
        "ret_72h": ret_72h,
        "max_drop_24h": max_drop_24h,
        "max_drop_72h": max_drop_72h,
        "new_high_72h": new_high_72h,
        "censored": c24 or c72,
        "filled_at": now if matured_72h else None,
    }


def score_paper_short_e1a(entry_price, ref_high, entry_bar_time, minute_rows):
    """Score causal 1m paper short E1a: stop=min(ref_high, entry*1.20), 48h, no TP."""
    if not (positive(entry_price) and positive(ref_high)):
        return {
            "exit_at": None,
            "reason": "censored",
            "gross": None,
            "carry": None,
            "net": None,
            "censored": True,
        }
    entry = float(entry_price)
    high_cap = float(ref_high)
    if entry >= high_cap:
        return {
            "exit_at": None,
            "reason": "skipped_entry_ge_high",
            "gross": None,
            "carry": None,
            "net": None,
            "censored": False,
        }

    stop_price = min(high_cap, entry * (1.0 + PAPER_SHORT_MAX_STOP_PCT))
    fill_at = entry_bar_time + MINUTE
    end_bar = entry_bar_time + PAPER_SHORT_HOLD
    path = sorted(
        (row for row in minute_rows if entry_bar_time < row["time"] <= end_bar),
        key=lambda row: row["time"],
    )
    stop_bar = next(
        (
            row
            for row in path
            if positive(row.get("price_high"))
            and float(row["price_high"]) >= stop_price
        ),
        None,
    )
    if stop_bar is not None:
        exit_bar_time = stop_bar["time"]
        exit_at = exit_bar_time + MINUTE
        expected = max(1, int((exit_bar_time - entry_bar_time) // MINUTE))
        valid = sum(
            1
            for row in path
            if row["time"] <= exit_bar_time
            and positive(row.get("price_high"))
            and positive(row.get("price_close"))
        )
        if valid / expected < MIN_COVERAGE_RATIO:
            return {
                "exit_at": None,
                "reason": "censored",
                "gross": None,
                "carry": None,
                "net": None,
                "censored": True,
            }
        gross = 1.0 - stop_price / entry
        reason = "stop"
    else:
        exit_at = fill_at + PAPER_SHORT_HOLD
        expected = int(PAPER_SHORT_HOLD // MINUTE)
        valid = sum(1 for row in path if positive(row.get("price_close")))
        close_bar = _latest_valid_close(path, end_bar)
        if close_bar is None or valid / expected < MIN_COVERAGE_RATIO:
            return {
                "exit_at": None,
                "reason": "censored",
                "gross": None,
                "carry": None,
                "net": None,
                "censored": True,
            }
        gross = 1.0 - float(close_bar["price_close"]) / entry
        reason = "time"

    carry, _missing = sum_short_funding(minute_rows, fill_at, exit_at)
    return {
        "exit_at": exit_at,
        "reason": reason,
        "gross": gross,
        "carry": carry,
        "net": gross - ROUND_TRIP_COST + carry,
        "censored": False,
    }


def _pos_or(primary, fallback):
    if positive(primary):
        return float(primary)
    return float(fallback) if positive(fallback) else None


def score_paper_short_e1b_hourly(hourly_bars, start_hour, ref_high, *, entry_price):
    """Score T2 secondary E1b arm on clock-aligned hourly bars (27-fall.py)."""
    if not (positive(entry_price) and positive(ref_high)):
        return {"reason": "censored", "net": None}
    entry = float(entry_price)
    high_cap = float(ref_high)
    if entry >= high_cap:
        return {"reason": "skipped_entry_ge_high", "net": None}

    end_hour = start_hour + 47 * HOUR
    by_hour = {
        bar["hour"]: bar
        for bar in hourly_bars
        if start_hour <= bar["hour"] <= end_hour + HOUR
    }
    window = sorted(
        (bar for hour, bar in by_hour.items() if start_hour <= hour <= end_hour),
        key=lambda row: row["hour"],
    )
    if len(window) / 48.0 < MIN_COVERAGE_RATIO or end_hour not in by_hour:
        return {"reason": "censored", "net": None}

    stop_price = min(high_cap, entry * (1.0 + PAPER_SHORT_MAX_STOP_PCT))
    low_p = None
    sl_sum = 0.0
    ll_sum = 0.0
    ls_low = None
    gross = None
    reason = "time"
    exit_idx = len(window) - 1

    for idx, bar in enumerate(window):
        lo = _pos_or(bar.get("low"), bar.get("close"))
        hi = _pos_or(bar.get("high"), bar.get("close"))
        if lo is None or hi is None:
            continue
        if hi >= stop_price:
            gross = 1.0 - stop_price / entry
            reason = "stop"
            exit_idx = idx
            break
        if low_p is None or lo < low_p:
            low_p = lo
            sl_sum = 0.0
            ll_sum = 0.0
            raw_ls = bar.get("account_ls_last")
            ls_low = float(raw_ls) if finite(raw_ls) else None
        else:
            s_val = bar.get("short_liq_usd")
            l_val = bar.get("long_liq_usd")
            if finite(s_val) and float(s_val) > 0:
                sl_sum += float(s_val)
            if finite(l_val) and float(l_val) > 0:
                ll_sum += float(l_val)
            raw_ls = bar.get("account_ls_last")
            ls = float(raw_ls) if finite(raw_ls) else None
            f_avg = bar.get("funding_avg")
            fneg = finite(f_avg) and float(f_avg) < PAPER_SHORT_E1B_FUNDING_RATE
            lsdrop = ls is not None and ls_low is not None and ls < ls_low and ls < 1.0
            close_v = bar.get("close")
            if (
                positive(close_v)
                and float(close_v) >= PAPER_SHORT_E1B_BOUNCE_RATIO * low_p
                and sl_sum > ll_sum
                and (fneg or lsdrop)
            ):
                next_bar = by_hour.get(bar["hour"] + HOUR)
                next_px = None
                if next_bar is not None:
                    if positive(next_bar.get("open")):
                        next_px = float(next_bar["open"])
                    elif positive(next_bar.get("close")):
                        next_px = float(next_bar["close"])
                if next_px is not None:
                    gross = 1.0 - next_px / entry
                    reason = "squeeze_exit"
                    exit_idx = idx
                    break

    if gross is None:
        last_close = by_hour[end_hour].get("close")
        if not positive(last_close):
            return {"reason": "censored", "net": None}
        gross = 1.0 - float(last_close) / entry
        reason = "time"

    carry = (
        sum(
            float(bar["funding_avg"])
            for bar in window[: exit_idx + 1]
            if finite(bar.get("funding_avg"))
        )
        / 8.0
    )
    return {"reason": reason, "net": gross - ROUND_TRIP_COST + carry}


def compute_paper_short_alt_baseline(hourly_rows_by_symbol, start_hour):
    """Matched +20% SL / 48h alt short baseline from feature_hourly (27-confirm1m)."""
    end_hour = start_hour + 47 * HOUR
    nets = []
    for rows in hourly_rows_by_symbol.values():
        by_hour = {b["hour"]: b for b in rows if start_hour <= b["hour"] <= end_hour}
        if start_hour not in by_hour or end_hour not in by_hour:
            continue
        if len(by_hour) / 48.0 < MIN_COVERAGE_RATIO:
            continue
        window = [by_hour[h] for h in sorted(by_hour)]
        entry_raw = window[0].get("open")
        entry = float(entry_raw) if positive(entry_raw) else None
        if entry is None:
            continue
        stop_price = entry * (1.0 + PAPER_SHORT_MAX_STOP_PCT)
        gross = None
        exit_idx = len(window) - 1
        for idx, bar in enumerate(window):
            hi = _pos_or(bar.get("high"), bar.get("close"))
            if hi is not None and hi >= stop_price:
                gross = -PAPER_SHORT_MAX_STOP_PCT
                exit_idx = idx
                break
        if gross is None:
            last_close = window[-1].get("close")
            if not positive(last_close):
                continue
            gross = 1.0 - float(last_close) / entry
        carry = (
            sum(
                float(bar["funding_avg"])
                for bar in window[: exit_idx + 1]
                if finite(bar.get("funding_avg"))
            )
            / 8.0
        )
        nets.append(gross - ROUND_TRIP_COST + carry)
    return sum(nets) / len(nets) if nets else None


async def _load_vol_p0(db, open_cycles, state=None, *, venue: str = "okx"):
    """Return cached 7d pre-start avg hourly volume per open cycle_id."""
    cache = state.setdefault("vol_p0", {}) if state is not None else {}
    open_keys = {(row["id"], row["start_at"], venue) for row in open_cycles}
    for stale in [key for key in cache if key not in open_keys]:
        del cache[stale]
    missing = [
        row for row in open_cycles if (row["id"], row["start_at"], venue) not in cache
    ]
    if missing:
        sql = VOL_P0_BINANCE_BATCH_SQL if venue == "binance" else VOL_P0_BATCH_SQL
        starts = [row["start_at"] for row in missing]
        rows = await db.fetch(
            sql,
            [row["id"] for row in missing],
            [row["symbol"] for row in missing],
            starts,
            min(starts) - TOP_VOL_P0_LOOKBACK,
            max(starts),
        )
        fetched = {row["cycle_id"]: row["vol_p0"] for row in rows}
        for row in missing:
            val = fetched.get(row["id"])
            cache[(row["id"], row["start_at"], venue)] = (
                float(val) if positive(val) else None
            )
    return {
        row["id"]: cache.get((row["id"], row["start_at"], venue)) for row in open_cycles
    }


async def _scan_squeeze(db, now, latest_pub, *, state=None, venue: str = "okx"):
    """Evaluate active pump/fall squeezes, S1-S4 rise types, and T1-T4 top types."""
    excluded = list(EXCLUDED_SYMBOLS)
    open_cycles_sql = BINANCE_OPEN_CYCLES_SQL if venue == "binance" else OPEN_CYCLES_SQL
    open_cycles = [
        row
        for row in await db.fetch(open_cycles_sql, excluded, now)
        if not is_pre_live_cycle(row["start_at"], venue=venue)
    ]
    active_rows = await db.fetch(ACTIVE_SQUEEZE_SQL)
    active_events = await db.fetch(ACTIVE_TYPE_EVENTS_SQL)
    active_by_key = {(row["cycle_id"], row["kind"]): row for row in active_rows}
    open_ids = {row["id"] for row in open_cycles}

    for (cycle_id, _kind), active in active_by_key.items():
        if cycle_id not in open_ids:
            await db.execute(CLOSE_SQUEEZE_SQL, active["id"], now, None, None, None)

    events_by_cycle = defaultdict(list)
    for ev in active_events:
        if ev["cycle_id"] not in open_ids:
            await db.execute(CLEAR_TYPE_EVENT_SQL, ev["id"], now, "cycle_end")
        else:
            events_by_cycle[ev["cycle_id"]].append(ev)

    if not open_cycles:
        if state is not None and "vol_p0" in state:
            state["vol_p0"].clear()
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
    cycle_highs = await read_open_cycle_highs(
        db, now, symbols=symbols, timeout=None, venue=venue
    )
    vol_p0_by_cycle = await _load_vol_p0(db, open_cycles, state=state, venue=venue)
    entry_bar_time = floor_minute(now) + MINUTE

    for cycle in open_cycles:
        result = evaluate_squeeze_phase(
            bars_by_symbol.get(cycle["symbol"], ()),
            cycle["start_at"],
            latest_pub,
            now=now,
            ref_high=cycle_highs.get(cycle["symbol"]),
            start_price=cycle["start_price"],
            vol_p0=vol_p0_by_cycle.get(cycle["id"]),
            require_vol_p0_for_t3=(venue == "binance"),
        )
        active_kind = result["active_kind"]
        retail_ls = result["retail_ls"]
        basis_bps = result["basis_bps"]
        funding_by_kind = {
            "pump": result["pump_funding_eff"],
            "fall": result["fall_funding_bps"],
        }
        type_by_kind = {"pump": result["squeeze_type"], "fall": None}
        fall_metrics = (
            {"top_type": "t2_post_short", **result["top_metrics"]}
            if result["top_type"] == "t2_post_short"
            and result["top_metrics"] is not None
            else None
        )
        metrics_by_kind = {
            "pump": (
                json.dumps(result["metrics"], ensure_ascii=False)
                if result["metrics"] is not None
                else None
            ),
            "fall": (
                json.dumps(fall_metrics, ensure_ascii=False)
                if fall_metrics is not None
                else None
            ),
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

        running_high = result["running_high"]
        high_hour = result["high_hour"]
        cur_price = result["cur_price"]
        if running_high is None or high_hour is None:
            continue

        for ev in events_by_cycle.get(cycle["id"], ()):
            if ev["kind"] != "top":
                continue
            if high_hour > ev["ref_high_at"] or running_high > float(ev["ref_high"]):
                await db.execute(CLEAR_TYPE_EVENT_SQL, ev["id"], now, "new_high")
            elif ev["type"] == "t3_platform" and result["t3_broke"]:
                await db.execute(CLEAR_TYPE_EVENT_SQL, ev["id"], now, "broke")

        if not positive(cur_price):
            continue
        if result["rise_type"] is not None:
            rise_json = json.dumps(result["rise_metrics"] or {}, ensure_ascii=False)
            await db.execute(
                INSERT_TYPE_EVENT_SQL,
                cycle["symbol"],
                cycle["id"],
                "rise",
                result["rise_type"],
                now,
                float(cur_price),
                running_high,
                high_hour,
                entry_bar_time,
                rise_json,
            )
        if result["top_type"] is not None:
            top_json = json.dumps(result["top_metrics"] or {}, ensure_ascii=False)
            await db.execute(
                INSERT_TYPE_EVENT_SQL,
                cycle["symbol"],
                cycle["id"],
                "top",
                result["top_type"],
                now,
                float(cur_price),
                running_high,
                high_hour,
                entry_bar_time,
                top_json,
            )


async def _scan_hourly(db, now, latest_pub, *, venue: str = "okx"):
    """Evaluate pre-registered rocket_fade strictly on published hourly bars only."""
    excluded = list(EXCLUDED_SYMBOLS)
    rocket_sql = (
        BINANCE_ROCKET_CANDIDATES_SQL if venue == "binance" else ROCKET_CANDIDATES_SQL
    )
    candidates = [
        row
        for row in await db.fetch(rocket_sql, excluded, now - ROCKET_CANDIDATE_LOOKBACK)
        if not is_pre_live_cycle(row["start_at"], venue=venue)
    ]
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


async def _fill_cycle_type_outcomes(db, now):
    """Fill causal final-minute outcomes for cycle_type_events (LIMIT 5 / tick)."""
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    pending = await db.fetch(UNFILLED_TYPE_EVENTS_SQL, now, TYPE_OUTCOME_MAX_PER_TICK)
    if not pending:
        return

    need_entry = [row for row in pending if row["entry_price"] is None]
    entry_map: dict[tuple[str, datetime], float] = {}
    if need_entry:
        entry_times = sorted({row["entry_bar_time"] for row in need_entry})
        entry_rows = await db.fetch(
            TYPE_EVENT_ENTRY_SQL,
            sorted({row["symbol"] for row in need_entry}),
            entry_times,
            entry_times[0],
            entry_times[-1],
        )
        for item in entry_rows:
            entry_map[(item["symbol"], item["time"])] = float(item["price_close"])

    resolved = []
    need_paths = []
    for row in pending:
        entry_price = (
            float(row["entry_price"])
            if positive(row["entry_price"])
            else entry_map.get((row["symbol"], row["entry_bar_time"]))
        )
        resolved.append((row, entry_price))
        due_24h = row["entry_bar_time"] + TYPE_OUTCOME_24H + TYPE_OUTCOME_FINAL_DELAY
        if entry_price is not None and now >= due_24h:
            need_paths.append(row)

    paths_by_symbol = defaultdict(list)
    if need_paths:
        min_entry = min(row["entry_bar_time"] for row in need_paths)
        max_end = min(
            now, max(row["entry_bar_time"] + TYPE_OUTCOME_72H for row in need_paths)
        )
        path_rows = await db.fetch(
            TYPE_EVENT_PATHS_SQL,
            sorted({row["symbol"] for row in need_paths}),
            min_entry,
            max_end,
        )
        for item in path_rows:
            paths_by_symbol[item["symbol"]].append(item)

    for row, entry_price in resolved:
        entry_bar = row["entry_bar_time"]
        if entry_price is None:
            if now >= entry_bar + TYPE_OUTCOME_ENTRY_DEADLINE:
                await db.execute(
                    UPDATE_TYPE_EVENT_OUTCOME_SQL,
                    row["id"],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    True,
                    now,
                )
            continue

        if now < entry_bar + TYPE_OUTCOME_24H + TYPE_OUTCOME_FINAL_DELAY:
            if row["entry_price"] is None:
                await db.execute(
                    UPDATE_TYPE_EVENT_OUTCOME_SQL,
                    row["id"],
                    entry_price,
                    row["ret_24h"],
                    row["ret_72h"],
                    row["max_drop_24h"],
                    row["max_drop_72h"],
                    row["new_high_72h"],
                    bool(row["censored"]),
                    None,
                )
            continue

        scored = score_type_event_outcomes(
            entry_price,
            float(row["ref_high"]),
            entry_bar,
            paths_by_symbol.get(row["symbol"], ()),
            now,
        )
        await db.execute(
            UPDATE_TYPE_EVENT_OUTCOME_SQL,
            row["id"],
            entry_price,
            scored["ret_24h"],
            scored["ret_72h"],
            scored["max_drop_24h"],
            scored["max_drop_72h"],
            scored["new_high_72h"],
            scored["censored"],
            scored["filled_at"],
        )


async def _fill_paper_short_outcomes(db, now):
    """Fill forward paper short outcomes for due T4/T2 events (LIMIT 2 / tick)."""
    await db.execute(FORCE_CUSTOM_PLAN_SQL)
    pending = await db.fetch(UNFILLED_PAPER_SHORT_SQL, now, PAPER_SHORT_MAX_PER_TICK)
    if not pending:
        return 0

    need_entry = [row for row in pending if not positive(row["entry_price"])]
    entry_map: dict[tuple[str, datetime], float] = {}
    if need_entry:
        entry_times = sorted({row["entry_bar_time"] for row in need_entry})
        entry_rows = await db.fetch(
            TYPE_EVENT_ENTRY_SQL,
            sorted({row["symbol"] for row in need_entry}),
            entry_times,
            entry_times[0],
            entry_times[-1],
        )
        for item in entry_rows:
            entry_map[(item["symbol"], item["time"])] = float(item["price_close"])

    excluded = list(EXCLUDED_SYMBOLS)
    alt_cache: dict[datetime, float | None] = {}
    filled = 0

    for row in pending:
        entry_bar = row["entry_bar_time"]
        entry_price = (
            float(row["entry_price"])
            if positive(row["entry_price"])
            else entry_map.get((row["symbol"], entry_bar))
        )
        is_t2 = row["type"] == "t2_post_short"
        if not positive(entry_price):
            await db.execute(
                UPDATE_PAPER_SHORT_SQL,
                row["id"],
                None,
                now,
                None,
                "censored",
                None,
                None,
                None,
                True,
                None,
                None,
                "censored" if is_t2 else None,
            )
            filled += 1
            continue

        assert entry_price is not None
        ref_high = float(row["ref_high"])
        if entry_price >= ref_high:
            await db.execute(
                UPDATE_PAPER_SHORT_SQL,
                row["id"],
                entry_price,
                now,
                None,
                "skipped_entry_ge_high",
                None,
                None,
                None,
                False,
                None,
                None,
                "skipped_entry_ge_high" if is_t2 else None,
            )
            filled += 1
            continue

        minute_rows = await db.fetch(
            PAPER_SHORT_MINUTES_SQL,
            row["symbol"],
            entry_bar,
            entry_bar + PAPER_SHORT_HOLD,
        )
        e1a = score_paper_short_e1a(entry_price, ref_high, entry_bar, minute_rows)

        start_hour = floor_hour(entry_bar) + HOUR
        if start_hour not in alt_cache:
            alt_rows = await db.fetch(
                PAPER_SHORT_ALT_HOURLY_SQL,
                start_hour,
                start_hour + 47 * HOUR,
                excluded,
            )
            by_sym: dict[str, list] = defaultdict(list)
            for item in alt_rows:
                by_sym[item["symbol"]].append(item)
            alt_cache[start_hour] = compute_paper_short_alt_baseline(by_sym, start_hour)
        alt_net = alt_cache[start_hour]

        e1b_net = None
        e1b_reason = None
        if is_t2:
            e1b_rows = await db.fetch(
                PAPER_SHORT_E1B_HOURLY_SQL,
                row["symbol"],
                start_hour,
                start_hour + 48 * HOUR,
            )
            e1b = score_paper_short_e1b_hourly(
                e1b_rows, start_hour, ref_high, entry_price=entry_price
            )
            e1b_net = e1b["net"]
            e1b_reason = e1b["reason"]

        await db.execute(
            UPDATE_PAPER_SHORT_SQL,
            row["id"],
            entry_price,
            now,
            e1a["exit_at"],
            e1a["reason"],
            e1a["gross"],
            e1a["carry"],
            e1a["net"],
            e1a["censored"],
            alt_net,
            e1b_net,
            e1b_reason,
        )
        filled += 1
    return filled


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


async def run(db, now, *, state=None, venue: str = "okx"):
    """Run inside the scheduler's advisory-locked transaction."""
    await db.execute(STATEMENT_TIMEOUT_SQL)
    latest_pub = latest_published_hour(now)
    await _scan_squeeze(db, now, latest_pub, state=state, venue=venue)
    should_scan = True
    scan_key = None
    if state is not None:
        watermark = await db.fetchval(CYCLE_WATERMARK_SQL, list(EXCLUDED_SYMBOLS))
        scan_key = (latest_pub, watermark, scan_slot(now))
        if state.get("scan_key") == scan_key:
            should_scan = False
    if should_scan:
        await _scan_hourly(db, now, latest_pub, venue=venue)
        if state is not None:
            state["scan_key"] = scan_key
    await _fill_pending(db, now)
    await _score_matured(db, now)
    await _fill_cycle_type_outcomes(db, now)
    await _fill_paper_short_outcomes(db, now)

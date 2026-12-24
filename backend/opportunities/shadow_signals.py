"""Formal Binance long entry (R1) and long exit (R2) rules engine (docs 75 + 76).

Cadence & Architecture
----------------------
- Scheduled every minute on the Binance venue only (``minute='*/1'``,
  ``second=25`` in ``backend/features/runtime.py``) when ``shadow_signals_enabled``
  is true. Paper tracking only; no live orders.
- Universe (user amendment 12-24): active ``public.bn_symbols`` excluding ONLY
  base ``BTC``, ``ETH``, and coins in ``public.collection_modes`` with
  ``mode = 'candles_only'``. No ``$1M`` liquidity gate; every row stores
  ``dv7_usd`` plus ``liq_1m`` (``>= $1M``) and ``liq_5m`` (``>= $5M``) flags.
- State table ``bn.shadow_bars15`` stores compact 15-minute rollups of finalized
  1m rows from ``bn.market_features_1m`` (seeded once over 32 days, appended
  incrementally whenever a 15-min bar closes), so 500 coins x 30 days are never
  rescanned from the 1-minute hypertable.
- R1 (Signal A ``short_keg`` up push — 做多进场「空头拥挤点火」): evaluated in
  real time every minute on finalized 1m rows for the first minute where
  ``|r15(t)| >= 3%`` (not also at ``t - 1m``), measuring state at ``s = t - 15m``;
  deduped 1 per ``(symbol, side)`` per 24h. Control rows (``normal`` / ``long_keg``
  and down pushes) are stored for statistics only and never displayed as rules.
- R2 (Signal B ``crowded`` — 做多离场 / 别追高「高位杀空结束」): evaluated in
  real time every minute on finalized 1m rows (using live 1m close against 30d
  range and 7d close plus trailing 7d 15m ``accL_q`` and live ``frh``); deduped
  1 per ``(symbol, group)`` per 24h. Control rows (``control``) are stored for
  statistics only and never displayed as rules.
- Paired paper-long trade per R1 entry: entry ``open(t + 2m)``; exits at the
  first of (1) 15% trailing stop, (2) R2 firing on that coin (exit at open of
  next minute), or (3) 72h timeout; records exit reason, price return, discrete
  settlement carry, net return (after 0.3% fee), and hold duration.
- Outcome passes fill Signal A 24h outcomes (``t + 24h + 2m``), Signal A 48h/72h
  returns vs control (``t + 72h + 2m``), Signal B 72h outcomes (``t + 72h + 2m``),
  and R1 paired paper-long trades progressively every minute.

Query Plans / Index Notes (EXPLAIN verified in tests/test_shadow_signals.py)
----------------------------------------------------------------------------
- ``UPSERT_BARS15_SQL`` / ``RECENT_1M_SQL`` / ``OUTCOME_1M_SQL`` bound
  ``bn.market_features_1m`` by explicit ``time >= $lo AND time < $hi`` and
  ``symbol = ...`` (TimescaleDB chunk exclusion + ``idx_features_symbol_time``).
- ``LOAD_BARS15_SQL`` loads ``bn.shadow_bars15`` once per process start over
  32 days in symbol chunks (``PK (symbol, tb)``, ``statement_timeout = '30s'``),
  then incrementally appends only new bars (``tb > last_tb``) each 15-min mark.
  All state metrics are computed in memory with numpy (~20 ms across 500 coins)
  and cached per 15-min mark; normal ticks perform zero 30-day DB queries.
- ``PENDING_OUTCOMES_SQL`` uses partial index
  ``idx_shadow_signal_events_pending_outcome`` (``WHERE outcome_done_at IS NULL``).

Pre-Registered Pass Rules (review 2027-01-25; documentation only, no verdicts)
------------------------------------------------------------------------------
- Signal A: ``n >= 30`` ``short_keg`` up pushes, ``>= 15`` coins, ``>= 10`` days;
  price-only gross ``> 0``; true net (``ret + actual-hold carry - 0.3%``) beats
  same-day matched ``normal`` pushes with 95% calendar-day bootstrap CI ``> 0``.
- Signal B: ``n >= 25`` ``crowded`` episodes, ``>= 15`` coins, ``>= 10`` days;
  48h long total return (incl. received settlement carry) worse than matched
  ``control`` by ``<= -5 pp`` with 95% day-bootstrap CI upper ``< 0``, raw 48h
  ``< -3%``, ``dn10 >= 65%``. Active exit promotion only if (a) exit now or
  (b) tightened ``15% -> 8%`` trailing stop beats (c) plain ``15%`` trailing
  stop held 72h (all incl. carry) with 95% CI ``> 0``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import median
from time import monotonic
from typing import Any

import asyncpg
import numpy as np

from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import candles_only, index_by_symbol

log = logging.getLogger(__name__)

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
BAR15 = timedelta(minutes=15)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)

# Next reserved advisory lock after cycle_review.LOCK = 420231.
LOCK = 420232

EXCLUDED_BASES: frozenset[str] = frozenset({"BTC", "ETH"})
LIQ_FLAG_1M_USD = 1_000_000.0
LIQ_FLAG_5M_USD = 5_000_000.0

FFILL_PRICE_MINS = 5
FFILL_OIC_MINS = 10
FFILL_ACC_MINS = 10
FFILL_FRH_MINS = 600

MIN_ACC_SAMPLES_7D = 200
MIN_P30_BARS_20D = 1920  # 20 days * 96 15-min bars
MIN_RNG24_MINS = 1200
MIN_DV24_MINS = 1200
MIN_DV7_WINDOWS = 288  # 3 days * 96 15-min bars

PUSH_THRESHOLD = 0.03
PAIRED_TRAIL_PCT = 0.15
DEDUPE_WINDOW = timedelta(hours=24)
FEE_ROUND_TRIP = 0.003

SIGNAL_A_HORIZON_MINS = 1440  # 24h
SIGNAL_A_4H_MINS = 240
SIGNAL_B_HORIZON_MINS = 4320  # 72h
SIGNAL_B_48H_MINS = 2880
SIGNAL_B_24H_MINS = 1440
ENTRY_DELAY_MINS = 2

SEED_DAYS = 32
BARS15_LOAD_CHUNK_SYMBOLS = 100
DEFAULT_OUTCOME_BATCH = 50

_TRADE_VALID = frozenset({"VALID", "ZERO"})
_LIQ_VALID = frozenset({"OBSERVED", "NONE_OBSERVED", "VALID"})
_OBI_VALID = frozenset({"VALID", "ZERO"})

ACTIVE_SYMBOLS_SQL = """
SELECT symbol, funding_interval_hours, ratio_tier
FROM public.bn_symbols
WHERE status = 'active'
  AND upper(split_part(symbol, '-', 1)) <> ALL($1::text[])
ORDER BY symbol
"""

BN_CANDLES_ONLY_MODES_SQL = (
    MODES_QUERY.replace("FROM collection_modes", "FROM public.collection_modes")
    + " WHERE mode = 'candles_only'"
)

LATEST_FINAL_SQL = """
SELECT max(time)
FROM market_features_1m
WHERE time >= $1::timestamptz
  AND time <= $2::timestamptz
  AND is_final IS TRUE
"""

UPSERT_BARS15_SQL = """
INSERT INTO shadow_bars15 (
    symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
)
SELECT
    symbol,
    bucket AS tb,
    (array_agg(price_close ORDER BY time DESC)
        FILTER (WHERE price_close IS NOT NULL AND price_close > 0))[1] AS c,
    max(coalesce(price_high, price_close))
        FILTER (WHERE coalesce(price_high, price_close) > 0) AS h,
    min(coalesce(price_low, price_close))
        FILTER (WHERE coalesce(price_low, price_close) > 0) AS l,
    coalesce(
        sum(volume_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO')),
        0.0
    ) AS vol_usd,
    (array_agg(account_ls_ratio ORDER BY time DESC)
        FILTER (
            WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
        ))[1] AS acc,
    (array_agg(
        funding_rate / coalesce(nullif(funding_interval_hours, 0), 8.0) * 10000.0
        ORDER BY time DESC
    ) FILTER (
        WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL
    ))[1] AS frh,
    (array_agg(oi_usd / price_close ORDER BY time DESC)
        FILTER (
            WHERE oi_status = 'VALID'
              AND oi_usd IS NOT NULL AND oi_usd > 0
              AND price_close IS NOT NULL AND price_close > 0
        ))[1] AS oic,
    count(*)::smallint AS valid_mins
FROM (
    SELECT
        symbol,
        time_bucket(
            INTERVAL '15 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        time,
        price_close,
        price_high,
        price_low,
        volume_usd,
        trade_status,
        account_ls_ratio,
        account_ls_status,
        funding_rate,
        funding_status,
        funding_interval_hours,
        oi_usd,
        oi_status
    FROM market_features_1m
    WHERE is_final IS TRUE
      AND symbol = ANY($1::text[])
      AND time >= $2::timestamptz
      AND time < $3::timestamptz
) src
GROUP BY symbol, bucket
ON CONFLICT (symbol, tb) DO UPDATE
SET c = EXCLUDED.c,
    h = EXCLUDED.h,
    l = EXCLUDED.l,
    vol_usd = EXCLUDED.vol_usd,
    acc = EXCLUDED.acc,
    frh = EXCLUDED.frh,
    oic = EXCLUDED.oic,
    valid_mins = EXCLUDED.valid_mins
"""

LOAD_BARS15_SQL = """
SELECT symbol, tb, c, h, l, vol_usd, acc, frh, oic, valid_mins
FROM shadow_bars15
WHERE symbol = ANY($1::text[])
  AND tb > $2::timestamptz
  AND tb <= $3::timestamptz
ORDER BY symbol, tb ASC
"""

RECENT_1M_SQL = """
SELECT
    symbol, time,
    price_open, price_high, price_low, price_close,
    volume_usd, trade_status,
    oi_usd, oi_status,
    account_ls_ratio, account_ls_status,
    funding_rate, funding_status, funding_interval_hours,
    short_liq_usd, long_liq_usd, liq_status,
    obi_10bps, obi_10bps_status,
    bid_depth_10bps_usd, ask_depth_10bps_usd, book_status
FROM market_features_1m
WHERE is_final IS TRUE
  AND symbol = ANY($1::text[])
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
ORDER BY symbol, time ASC
"""

OUTCOME_1M_SQL = """
SELECT
    time,
    price_open, price_high, price_low, price_close,
    funding_rate, funding_status, funding_interval_hours
FROM market_features_1m
WHERE is_final IS TRUE
  AND symbol = $1
  AND time >= $2::timestamptz
  AND time <= $3::timestamptz
ORDER BY time ASC
"""

INSERT_EVENT_SQL = """
INSERT INTO shadow_signal_events (
    signal, signal_group, side, symbol, t,
    price_c, dv7_usd, liq_1m, liq_5m, rng24, frh, acc, acc_q, oi24,
    r15, p30, r7d, snapshot
) VALUES (
    $1, $2, $3, $4, $5::timestamptz,
    $6, $7, $8, $9, $10, $11, $12, $13, $14,
    $15, $16, $17, $18::jsonb
)
ON CONFLICT (signal, signal_group, side, symbol, t) DO NOTHING
RETURNING id
"""

PENDING_OUTCOMES_SQL = """
SELECT id, signal, signal_group, side, symbol, t, snapshot
FROM shadow_signal_events
WHERE outcome_done_at IS NULL
  AND (
      (signal = 'A' AND t + INTERVAL '24 hours 2 minutes' <= $1::timestamptz)
      OR (signal = 'B' AND t + INTERVAL '72 hours 2 minutes' <= $1::timestamptz)
  )
ORDER BY t ASC, id ASC
LIMIT $2
"""

PENDING_H72_SQL = """
SELECT id, side, symbol, t, snapshot
FROM shadow_signal_events
WHERE signal = 'A'
  AND side = 1
  AND horizon72_done_at IS NULL
  AND t + INTERVAL '72 hours 2 minutes' <= $1::timestamptz
ORDER BY t ASC, id ASC
LIMIT $2
"""

PENDING_PAIRED_SQL = """
SELECT id, symbol, t, snapshot, paired_entry_price
FROM shadow_signal_events
WHERE signal = 'A'
  AND signal_group = 'short_keg'
  AND side = 1
  AND paired_done_at IS NULL
  AND t + INTERVAL '2 minutes' <= $1::timestamptz
ORDER BY t ASC, id ASC
LIMIT $2
"""

R2_TIMES_SQL = """
SELECT symbol, t
FROM shadow_signal_events
WHERE signal = 'B'
  AND signal_group = 'crowded'
  AND symbol = ANY($1::text[])
  AND t > $2::timestamptz
  AND t <= $3::timestamptz
ORDER BY symbol, t ASC
"""

UPDATE_SIGNAL_A_OUTCOME_SQL = """
UPDATE shadow_signal_events
SET entry_price = $2,
    exit_minutes = $3,
    follow10 = $4,
    follow5_4h = $5,
    ret = $6,
    carry = $7,
    net = $8,
    p4h = $9,
    p24h = $10,
    carry24h = $11,
    tot24h = $12,
    outcome_meta = $13::jsonb,
    outcome_done_at = $14::timestamptz
WHERE id = $1
"""

UPDATE_SIGNAL_A_H72_SQL = """
UPDATE shadow_signal_events
SET entry_price = coalesce(entry_price, $2),
    p48h = $3,
    p72h = $4,
    carry48h = $5,
    carry72h = $6,
    tot48h = $7,
    tot72h = $8,
    horizon72_done_at = $9::timestamptz
WHERE id = $1
"""

UPDATE_SIGNAL_B_OUTCOME_SQL = """
UPDATE shadow_signal_events
SET entry_price = $2,
    p24h = $3,
    p48h = $4,
    p72h = $5,
    carry24h = $6,
    carry48h = $7,
    carry72h = $8,
    tot24h = $9,
    tot48h = $10,
    tot72h = $11,
    dn10_48h = $12,
    missed_up10_48h = $13,
    exit_now_tot = $14,
    exit_trail8_tot = $15,
    exit_trail15_tot = $16,
    outcome_meta = $17::jsonb,
    outcome_done_at = $18::timestamptz
WHERE id = $1
"""

UPDATE_PAIRED_CLOSED_SQL = """
UPDATE shadow_signal_events
SET paired_entry_price = $2,
    paired_exit_at = $3::timestamptz,
    paired_exit_price = $4,
    paired_exit_reason = $5,
    paired_hold_minutes = $6,
    paired_ret = $7,
    paired_carry = $8,
    paired_net = $9,
    paired_done_at = $10::timestamptz
WHERE id = $1
"""

UPDATE_PAIRED_ENTRY_SQL = """
UPDATE shadow_signal_events
SET paired_entry_price = $2
WHERE id = $1
  AND paired_entry_price IS NULL
"""


def _is_pool(db: Any) -> bool:
    return hasattr(db, "acquire") and callable(db.acquire)


@asynccontextmanager
async def _acquire(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def floor_15m(ts: datetime) -> datetime:
    u = _as_utc(ts)
    return u.replace(minute=(u.minute // 15) * 15, second=0, microsecond=0)


def _finite(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _finite_pos(val: Any) -> float | None:
    f = _finite(val)
    return f if (f is not None and f > 0.0) else None


# ---------------------------------------------------------------------------
# Pure feature & trigger computations (matching research scripts exactly)
# ---------------------------------------------------------------------------


def ffill_values(
    values: Sequence[float | None],
    limit: int,
    *,
    seed: float | None = None,
    seed_age: int = 0,
) -> list[float | None]:
    """Forward-fill ``None`` values up to ``limit`` steps (exact pandas ffill)."""
    out: list[float | None] = []
    last = seed
    missing_run = seed_age if seed is not None else limit + 1
    for v in values:
        if v is not None and math.isfinite(v):
            last = float(v)
            missing_run = 0
            out.append(last)
        else:
            missing_run += 1
            if last is not None and missing_run <= limit:
                out.append(last)
            else:
                out.append(None)
    return out


def compute_acc_rank_pct(
    trailing_accs: Sequence[float | None],
    current_acc: float | None,
    *,
    min_periods: int = MIN_ACC_SAMPLES_7D,
) -> float | None:
    """Exact ``rolling('7D', min_periods=200).rank(pct=True)`` average-tie rank."""
    if current_acc is None or not math.isfinite(current_acc):
        return None
    valid = [float(v) for v in trailing_accs if v is not None and math.isfinite(v)]
    if len(valid) < min_periods:
        return None
    less = sum(1 for v in valid if v < current_acc)
    eq = sum(1 for v in valid if v == current_acc)
    if eq == 0:
        return None
    return (less + (eq + 1) / 2.0) / len(valid)


def compute_acc_rank_from_counts(
    acc_cnt: int | None,
    acc_less: int | None,
    acc_eq: int | None,
    *,
    min_periods: int = MIN_ACC_SAMPLES_7D,
) -> float | None:
    if not acc_cnt or acc_cnt < min_periods or not acc_eq:
        return None
    return (int(acc_less or 0) + (int(acc_eq) + 1) / 2.0) / int(acc_cnt)


def compute_p30(
    current_c: float | None,
    min30: float | None,
    max30: float | None,
    cnt30: int | None,
    *,
    min_periods: int = MIN_P30_BARS_20D,
) -> float | None:
    if (
        current_c is None
        or min30 is None
        or max30 is None
        or not cnt30
        or cnt30 < min_periods
        or max30 <= min30
    ):
        return None
    return (current_c - min30) / (max30 - min30)


def compute_r7d(c_now: float | None, c_7d: float | None) -> float | None:
    if c_now is None or c_7d is None or c_7d <= 0:
        return None
    return c_now / c_7d - 1.0


def compute_oi24(oic_now: float | None, oic_24h: float | None) -> float | None:
    if oic_now is None or oic_24h is None or oic_24h <= 0:
        return None
    return oic_now / oic_24h - 1.0


def compute_rng24(
    hi24: float | None,
    lo24: float | None,
    c_now: float | None,
    mins24: int | None,
    *,
    min_mins: int = MIN_RNG24_MINS,
) -> float | None:
    if (
        hi24 is None
        or lo24 is None
        or c_now is None
        or c_now <= 0
        or not mins24
        or mins24 < min_mins
    ):
        return None
    return (hi24 - lo24) / c_now


def compute_dv7_from_bars15(
    vols_and_mins: Sequence[tuple[float, int]],
    *,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_windows: int = MIN_DV7_WINDOWS,
) -> float | None:
    """Compute causal median of trailing-7d rolling 24h volume sums on 15m bars."""
    n = len(vols_and_mins)
    if n < 96:
        return None
    dv24_vals: list[float] = []
    vol_sum = 0.0
    min_sum = 0
    for i, (v, m) in enumerate(vols_and_mins):
        vol_sum += v
        min_sum += m
        if i >= 96:
            old_v, old_m = vols_and_mins[i - 96]
            vol_sum -= old_v
            min_sum -= old_m
        # Only take windows inside the trailing 7 days (last 672 bars)
        if i >= max(0, n - 672) and min_sum >= min_dv24_mins:
            dv24_vals.append(vol_sum)
    if len(dv24_vals) < min_windows:
        return None
    return float(median(dv24_vals))


def classify_signal_a_group(
    frh: float | None,
    acc_q: float | None,
    oi24: float | None,
) -> str:
    """Classify Signal A state at ``s = t - 15m`` (matching cascade.py)."""
    if (
        frh is not None
        and acc_q is not None
        and oi24 is not None
        and math.isfinite(frh)
        and math.isfinite(acc_q)
        and math.isfinite(oi24)
    ):
        if frh < -0.5 and acc_q <= 0.20 and oi24 > 0.03:
            return "short_keg"
        if frh >= 0.5 and acc_q >= 0.85 and oi24 > 0.05:
            return "long_keg"
    return "normal"


def classify_signal_b_group(
    p30: float | None,
    r7d: float | None,
    acc_q: float | None,
    frh: float | None,
) -> str | None:
    """Classify Signal B at 15-min mark ``t`` (matching ctx.py + ctx_check.py)."""
    if any(v is None or not math.isfinite(v) for v in (p30, r7d, acc_q, frh)):
        return None
    assert p30 is not None and r7d is not None and acc_q is not None and frh is not None
    if not (p30 >= 0.85 and r7d > 0.30):
        return None
    crowd_short = acc_q <= 0.20 and frh < 0.0
    crowd_long = acc_q >= 0.80 and frh > 0.125
    if crowd_short:
        return "crowded"
    if not crowd_long:
        return "control"
    return None


def detect_signal_a_edges(
    r15_prev: float | None,
    r15_cur: float | None,
    *,
    threshold: float = PUSH_THRESHOLD,
) -> list[int]:
    """Return triggered sides (+1 / -1) where first-minute edge crosses threshold."""
    if r15_cur is None or not math.isfinite(r15_cur):
        return []
    sides: list[int] = []
    for side in (1, -1):
        cur_hit = side * r15_cur >= threshold
        prev_hit = (
            r15_prev is not None
            and math.isfinite(r15_prev)
            and side * r15_prev >= threshold
        )
        if cur_hit and not prev_hit:
            sides.append(side)
    return sides


def extract_1m_grid(
    rows: Sequence[Mapping[str, Any]],
    start_t: datetime,
    end_t: datetime,
    *,
    seed_frh: float | None = None,
) -> tuple[list[datetime], dict[str, list[float | None]]]:
    """Build status-gated, ffilled 1m arrays on contiguous grid ``[start_t, end_t]``."""
    by_ts = {_as_utc(r["time"]): r for r in rows}
    total_mins = int((end_t - start_t).total_seconds() // 60) + 1
    grid = [start_t + i * MINUTE for i in range(max(0, total_mins))]

    raw_c: list[float | None] = []
    raw_h: list[float | None] = []
    raw_l: list[float | None] = []
    raw_oic: list[float | None] = []
    raw_acc: list[float | None] = []
    raw_frh: list[float | None] = []

    for ts in grid:
        r = by_ts.get(ts)
        if r is None:
            raw_c.append(None)
            raw_h.append(None)
            raw_l.append(None)
            raw_oic.append(None)
            raw_acc.append(None)
            raw_frh.append(None)
            continue
        c = _finite_pos(r.get("price_close"))
        h = _finite_pos(r.get("price_high"))
        lo = _finite_pos(r.get("price_low"))
        oic = (
            _finite_pos(r.get("oi_usd")) / c
            if (
                r.get("oi_status") == "VALID"
                and _finite_pos(r.get("oi_usd")) is not None
                and c is not None
            )
            else None
        )
        acc = (
            _finite(r.get("account_ls_ratio"))
            if r.get("account_ls_status") == "VALID"
            else None
        )
        fr = (
            _finite(r.get("funding_rate"))
            if r.get("funding_status") == "VALID"
            else None
        )
        iv_raw = _finite_pos(r.get("funding_interval_hours"))
        iv = iv_raw if iv_raw is not None else 8.0
        frh = (fr / iv * 10000.0) if fr is not None else None

        raw_c.append(c)
        raw_h.append(h)
        raw_l.append(lo)
        raw_oic.append(oic)
        raw_acc.append(acc)
        raw_frh.append(frh)

    c_ff = ffill_values(raw_c, FFILL_PRICE_MINS)
    h_ff = [raw_h[i] if raw_h[i] is not None else c_ff[i] for i in range(len(grid))]
    l_ff = [raw_l[i] if raw_l[i] is not None else c_ff[i] for i in range(len(grid))]
    oic_ff = ffill_values(raw_oic, FFILL_OIC_MINS)
    acc_ff = ffill_values(raw_acc, FFILL_ACC_MINS)
    frh_ff = ffill_values(raw_frh, FFILL_FRH_MINS, seed=seed_frh, seed_age=0)
    return grid, {
        "c": c_ff,
        "h": h_ff,
        "l": l_ff,
        "oic": oic_ff,
        "acc": acc_ff,
        "frh": frh_ff,
    }


# ---------------------------------------------------------------------------
# Outcome calculations (Signal A & Signal B)
# ---------------------------------------------------------------------------


def _first_hit(
    arr: Sequence[float | None],
    threshold: float,
    *,
    above: bool,
) -> int:
    for idx, val in enumerate(arr):
        if val is None or not math.isfinite(val):
            continue
        if (val >= threshold) if above else (val <= threshold):
            return idx
    return 999_999


def compute_settlement_carry(
    rows_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
    exit_t: datetime,
    *,
    side: int,
    default_interval_hours: int = 8,
) -> tuple[float, int]:
    """Discrete Binance settlement funding carry over ``(entry_t, exit_t]``.

    Sign convention:
      - ``side = +1`` (long): receives ``-funding_rate`` (gains when funding < 0).
      - ``side = -1`` (short): receives ``+funding_rate`` (pays when funding < 0).
    """
    if exit_t <= entry_t:
        return 0.0, 0
    # First whole UTC hour strictly after entry_t
    cur = entry_t.replace(minute=0, second=0, microsecond=0)
    if cur <= entry_t:
        cur += HOUR

    total_carry = 0.0
    settlements = 0
    while cur <= exit_t:
        row = rows_by_ts.get(cur)
        iv = default_interval_hours
        fr: float | None = None
        for back in range(6):
            probe = rows_by_ts.get(cur - back * MINUTE)
            if probe is None:
                continue
            iv_cand = _finite_pos(probe.get("funding_interval_hours"))
            if iv_cand is not None:
                iv = max(1, int(round(iv_cand)))
            if probe.get("funding_status") == "VALID":
                fr_cand = _finite(probe.get("funding_rate"))
                if fr_cand is not None:
                    fr = fr_cand
                    break
        if row is not None:
            iv_exact = _finite_pos(row.get("funding_interval_hours"))
            if iv_exact is not None:
                iv = max(1, int(round(iv_exact)))
        if cur.hour % iv == 0 and fr is not None:
            total_carry += -side * fr
            settlements += 1
        cur += HOUR
    return total_carry, settlements


def _entry_price_at(
    rows_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
) -> float | None:
    row = rows_by_ts.get(entry_t)
    if row is None:
        return None
    op = _finite_pos(row.get("price_open"))
    return op if op is not None else _finite_pos(row.get("price_close"))


def _horizon_close(
    rows_by_ts: Mapping[datetime, Mapping[str, Any]],
    target_t: datetime,
) -> float | None:
    for back in range(FFILL_PRICE_MINS + 1):
        row = rows_by_ts.get(target_t - back * MINUTE)
        if row is not None:
            c = _finite_pos(row.get("price_close"))
            if c is not None:
                return c
    return None


def compute_signal_a_outcome(
    t: datetime,
    side: int,
    rows: Sequence[Mapping[str, Any]],
    *,
    default_interval_hours: int = 8,
) -> dict[str, Any] | None:
    """Evaluate Signal A outcome (entry = open of t+2m; TP10/SL5/24h; actual carry)."""
    t_utc = _as_utc(t)
    entry_t = t_utc + ENTRY_DELAY_MINS * MINUTE
    rows_by_ts = {_as_utc(r["time"]): r for r in rows}
    entry = _entry_price_at(rows_by_ts, entry_t)
    if entry is None:
        return None

    hh: list[float | None] = []
    ll: list[float | None] = []
    last_c: float | None = entry
    miss = 0
    for k in range(SIGNAL_A_HORIZON_MINS):
        r = rows_by_ts.get(entry_t + k * MINUTE)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h = _finite_pos(r.get("price_high")) if r is not None else None
        lo = _finite_pos(r.get("price_low")) if r is not None else None
        h_eff = h if h is not None else last_c
        l_eff = lo if lo is not None else last_c
        hh.append((h_eff / entry - 1.0) if h_eff is not None else None)
        ll.append((l_eff / entry - 1.0) if l_eff is not None else None)

    if side == 1:
        a10 = _first_hit(hh, 0.10, above=True)
        a5 = _first_hit(hh, 0.05, above=True)
        z5 = _first_hit(ll, -0.05, above=False)
    else:
        a10 = _first_hit(ll, -0.10, above=False)
        a5 = _first_hit(ll, -0.05, above=False)
        z5 = _first_hit(hh, 0.05, above=True)

    follow10 = a10 < z5
    follow5_4h = (a5 < z5) and (a5 < SIGNAL_A_4H_MINS)

    c4h = _horizon_close(rows_by_ts, entry_t + (SIGNAL_A_4H_MINS - 1) * MINUTE)
    c24h = _horizon_close(rows_by_ts, entry_t + (SIGNAL_A_HORIZON_MINS - 1) * MINUTE)
    p4h = side * (c4h / entry - 1.0) if c4h is not None else None
    p24h = side * (c24h / entry - 1.0) if c24h is not None else None

    if follow10:
        ret = 0.10
        exit_m = a10
    elif z5 < 999_999:
        ret = -0.05
        exit_m = z5
    else:
        ret = p24h
        exit_m = SIGNAL_A_HORIZON_MINS

    exit_t = entry_t + exit_m * MINUTE
    carry, settlements = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        exit_t,
        side=side,
        default_interval_hours=default_interval_hours,
    )
    carry24, _ = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_A_HORIZON_MINS * MINUTE,
        side=side,
        default_interval_hours=default_interval_hours,
    )
    tot24 = (p24h + carry24) if p24h is not None else None
    net = (ret + carry - FEE_ROUND_TRIP) if ret is not None else None
    return {
        "entry_price": entry,
        "exit_minutes": int(exit_m),
        "follow10": bool(follow10),
        "follow5_4h": bool(follow5_4h),
        "ret": ret,
        "carry": carry,
        "net": net,
        "p4h": p4h,
        "p24h": p24h,
        "carry24h": carry24,
        "tot24h": tot24,
        "outcome_meta": {
            "settlements": settlements,
            "hit_tp10": follow10,
            "hit_sl5": (not follow10) and (z5 < 999_999),
        },
    }


def compute_signal_a_horizon72(
    t: datetime,
    side: int,
    rows: Sequence[Mapping[str, Any]],
    *,
    default_interval_hours: int = 8,
) -> dict[str, Any] | None:
    """Evaluate 48h/72h price & total returns for Signal A (for R1 vs control)."""
    t_utc = _as_utc(t)
    entry_t = t_utc + ENTRY_DELAY_MINS * MINUTE
    rows_by_ts = {_as_utc(r["time"]): r for r in rows}
    entry = _entry_price_at(rows_by_ts, entry_t)
    if entry is None:
        return None

    c48 = _horizon_close(rows_by_ts, entry_t + (SIGNAL_B_48H_MINS - 1) * MINUTE)
    c72 = _horizon_close(rows_by_ts, entry_t + (SIGNAL_B_HORIZON_MINS - 1) * MINUTE)
    p48 = side * (c48 / entry - 1.0) if c48 is not None else None
    p72 = side * (c72 / entry - 1.0) if c72 is not None else None
    carry48, _ = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_B_48H_MINS * MINUTE,
        side=side,
        default_interval_hours=default_interval_hours,
    )
    carry72, _ = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_B_HORIZON_MINS * MINUTE,
        side=side,
        default_interval_hours=default_interval_hours,
    )
    tot48 = (p48 + carry48) if p48 is not None else None
    tot72 = (p72 + carry72) if p72 is not None else None
    return {
        "entry_price": entry,
        "p48h": p48,
        "p72h": p72,
        "carry48h": carry48,
        "carry72h": carry72,
        "tot48h": tot48,
        "tot72h": tot72,
    }


def compute_paired_long_trade(
    t: datetime,
    rows: Sequence[Mapping[str, Any]],
    *,
    r2_times: Sequence[datetime],
    latest_final: datetime,
    trail_pct: float = PAIRED_TRAIL_PCT,
    horizon_mins: int = SIGNAL_B_HORIZON_MINS,
    default_interval_hours: int = 8,
) -> dict[str, Any] | None:
    """Evaluate paired paper-long trade for an R1 trigger.

    Entry: ``open(t + 2m)``.
    Exit: earliest of:
      1. 15% trailing stop (conservative intrabar check vs prior peak),
      2. R2 firing on the same coin (exit at open of ``t_r2 + 1m``),
      3. 72h timeout (close at ``entry_t + 72h - 1m``).
    Returns ``{"done": False, "paired_entry_price": entry}`` while still holding.
    """
    t_utc = _as_utc(t)
    entry_t = t_utc + ENTRY_DELAY_MINS * MINUTE
    latest_utc = _as_utc(latest_final)
    rows_by_ts = {_as_utc(r["time"]): r for r in rows}
    entry = _entry_price_at(rows_by_ts, entry_t)
    if entry is None:
        return None

    timeout_t = entry_t + horizon_mins * MINUTE
    r2_exit_t: datetime | None = None
    for cand in sorted(_as_utc(ts) for ts in r2_times):
        if cand > t_utc and cand < timeout_t:
            r2_exit_t = max(entry_t, cand + MINUTE)
            break

    avail_mins = int((latest_utc - entry_t).total_seconds() // 60) + 1
    scan_mins = min(horizon_mins, max(0, avail_mins))

    peak = entry
    last_c: float | None = entry
    miss = 0
    for k in range(scan_mins):
        bar_t = entry_t + k * MINUTE
        r = rows_by_ts.get(bar_t)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h = _finite_pos(r.get("price_high")) if r is not None else None
        lo = _finite_pos(r.get("price_low")) if r is not None else None
        h_eff = h if h is not None else last_c
        l_eff = lo if lo is not None else last_c

        # 1) 15% trailing stop against peak established prior to bar_t
        stop_level = peak * (1.0 - trail_pct)
        if l_eff is not None and l_eff <= stop_level:
            ret = stop_level / entry - 1.0
            carry, _ = compute_settlement_carry(
                rows_by_ts,
                entry_t,
                bar_t,
                side=1,
                default_interval_hours=default_interval_hours,
            )
            return {
                "done": True,
                "paired_entry_price": entry,
                "paired_exit_at": bar_t,
                "paired_exit_price": stop_level,
                "paired_exit_reason": "trail15",
                "paired_hold_minutes": int(k),
                "paired_ret": ret,
                "paired_carry": carry,
                "paired_net": ret + carry - FEE_ROUND_TRIP,
            }

        # 2) R2 firing on the same coin -> exit at open of next minute
        if r2_exit_t is not None and bar_t == r2_exit_t:
            exit_px = _entry_price_at(rows_by_ts, bar_t)
            if exit_px is None:
                exit_px = last_c
            if exit_px is not None:
                ret = exit_px / entry - 1.0
                carry, _ = compute_settlement_carry(
                    rows_by_ts,
                    entry_t,
                    bar_t,
                    side=1,
                    default_interval_hours=default_interval_hours,
                )
                return {
                    "done": True,
                    "paired_entry_price": entry,
                    "paired_exit_at": bar_t,
                    "paired_exit_price": exit_px,
                    "paired_exit_reason": "r2_exit",
                    "paired_hold_minutes": int(k),
                    "paired_ret": ret,
                    "paired_carry": carry,
                    "paired_net": ret + carry - FEE_ROUND_TRIP,
                }

        if h_eff is not None and h_eff > peak:
            peak = h_eff

    # 3) 72h timeout once full horizon of final 1m bars exists
    if latest_utc >= timeout_t:
        end_c = _horizon_close(rows_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
        if end_c is None:
            return {"done": False, "paired_entry_price": entry}
        ret = end_c / entry - 1.0
        carry, _ = compute_settlement_carry(
            rows_by_ts,
            entry_t,
            timeout_t,
            side=1,
            default_interval_hours=default_interval_hours,
        )
        return {
            "done": True,
            "paired_entry_price": entry,
            "paired_exit_at": timeout_t,
            "paired_exit_price": end_c,
            "paired_exit_reason": "timeout_72h",
            "paired_hold_minutes": int(horizon_mins),
            "paired_ret": ret,
            "paired_carry": carry,
            "paired_net": ret + carry - FEE_ROUND_TRIP,
        }

    return {"done": False, "paired_entry_price": entry}


def simulate_long_trailing_stop(
    entry: float,
    entry_t: datetime,
    rows_by_ts: Mapping[datetime, Mapping[str, Any]],
    *,
    trail_pct: float,
    horizon_mins: int = SIGNAL_B_HORIZON_MINS,
    default_interval_hours: int = 8,
) -> tuple[float | None, int, bool]:
    """Simulate a long trailing stop from ``entry`` at ``entry_t`` (incl. carry).

    Uses conservative intrabar ordering: checks ``low <= peak * (1 - trail_pct)``
    against the peak established prior to this bar, then updates ``peak``.
    """
    peak = entry
    last_c: float | None = entry
    miss = 0
    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        r = rows_by_ts.get(bar_t)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h = _finite_pos(r.get("price_high")) if r is not None else None
        lo = _finite_pos(r.get("price_low")) if r is not None else None
        h_eff = h if h is not None else last_c
        l_eff = lo if lo is not None else last_c
        stop_level = peak * (1.0 - trail_pct)
        if l_eff is not None and l_eff <= stop_level:
            price_ret = stop_level / entry - 1.0
            carry, _ = compute_settlement_carry(
                rows_by_ts,
                entry_t,
                bar_t,
                side=1,
                default_interval_hours=default_interval_hours,
            )
            return price_ret + carry, k, True
        if h_eff is not None and h_eff > peak:
            peak = h_eff

    end_c = _horizon_close(rows_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None, horizon_mins, False
    price_ret = end_c / entry - 1.0
    carry, _ = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + horizon_mins * MINUTE,
        side=1,
        default_interval_hours=default_interval_hours,
    )
    return price_ret + carry, horizon_mins, False


def compute_signal_b_outcome(
    t: datetime,
    rows: Sequence[Mapping[str, Any]],
    *,
    default_interval_hours: int = 8,
) -> dict[str, Any] | None:
    """Evaluate Signal B outcomes (entry = open of t+2m; 24/48/72h + shadow exits)."""
    t_utc = _as_utc(t)
    entry_t = t_utc + ENTRY_DELAY_MINS * MINUTE
    rows_by_ts = {_as_utc(r["time"]): r for r in rows}
    entry = _entry_price_at(rows_by_ts, entry_t)
    if entry is None:
        return None

    c24 = _horizon_close(rows_by_ts, entry_t + (SIGNAL_B_24H_MINS - 1) * MINUTE)
    c48 = _horizon_close(rows_by_ts, entry_t + (SIGNAL_B_48H_MINS - 1) * MINUTE)
    c72 = _horizon_close(rows_by_ts, entry_t + (SIGNAL_B_HORIZON_MINS - 1) * MINUTE)
    p24 = (c24 / entry - 1.0) if c24 is not None else None
    p48 = (c48 / entry - 1.0) if c48 is not None else None
    p72 = (c72 / entry - 1.0) if c72 is not None else None

    carry24, s24 = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_B_24H_MINS * MINUTE,
        side=1,
        default_interval_hours=default_interval_hours,
    )
    carry48, s48 = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_B_48H_MINS * MINUTE,
        side=1,
        default_interval_hours=default_interval_hours,
    )
    carry72, s72 = compute_settlement_carry(
        rows_by_ts,
        entry_t,
        entry_t + SIGNAL_B_HORIZON_MINS * MINUTE,
        side=1,
        default_interval_hours=default_interval_hours,
    )
    tot24 = (p24 + carry24) if p24 is not None else None
    tot48 = (p48 + carry48) if p48 is not None else None
    tot72 = (p72 + carry72) if p72 is not None else None

    hh48: list[float | None] = []
    ll48: list[float | None] = []
    last_c: float | None = entry
    miss = 0
    for k in range(SIGNAL_B_48H_MINS):
        r = rows_by_ts.get(entry_t + k * MINUTE)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h = _finite_pos(r.get("price_high")) if r is not None else None
        lo = _finite_pos(r.get("price_low")) if r is not None else None
        h_eff = h if h is not None else last_c
        l_eff = lo if lo is not None else last_c
        hh48.append((h_eff / entry - 1.0) if h_eff is not None else None)
        ll48.append((l_eff / entry - 1.0) if l_eff is not None else None)

    up10_k = _first_hit(hh48, 0.10, above=True)
    dn10_k = _first_hit(ll48, -0.10, above=False)
    dn10_48h = dn10_k < 999_999
    missed_up10_48h = up10_k < dn10_k

    trail8_tot, trail8_m, trail8_hit = simulate_long_trailing_stop(
        entry,
        entry_t,
        rows_by_ts,
        trail_pct=0.08,
        horizon_mins=SIGNAL_B_HORIZON_MINS,
        default_interval_hours=default_interval_hours,
    )
    trail15_tot, trail15_m, trail15_hit = simulate_long_trailing_stop(
        entry,
        entry_t,
        rows_by_ts,
        trail_pct=0.15,
        horizon_mins=SIGNAL_B_HORIZON_MINS,
        default_interval_hours=default_interval_hours,
    )

    return {
        "entry_price": entry,
        "p24h": p24,
        "p48h": p48,
        "p72h": p72,
        "carry24h": carry24,
        "carry48h": carry48,
        "carry72h": carry72,
        "tot24h": tot24,
        "tot48h": tot48,
        "tot72h": tot72,
        "dn10_48h": bool(dn10_48h),
        "missed_up10_48h": bool(missed_up10_48h),
        "exit_now_tot": 0.0,
        "exit_trail8_tot": trail8_tot,
        "exit_trail15_tot": trail15_tot,
        "outcome_meta": {
            "settlements_24h": s24,
            "settlements_48h": s48,
            "settlements_72h": s72,
            "trail8_exit_min": trail8_m,
            "trail8_stopped": trail8_hit,
            "trail15_exit_min": trail15_m,
            "trail15_stopped": trail15_hit,
        },
    }


# ---------------------------------------------------------------------------
# Database orchestration: universe, state table seed/append, triggers, outcomes
# ---------------------------------------------------------------------------


async def load_active_universe(
    conn: Any,
    as_of: datetime,
) -> dict[str, dict[str, Any]]:
    """Active Binance coins excluding ONLY BTC, ETH, and candles_only modes."""
    sym_rows = await conn.fetch(ACTIVE_SYMBOLS_SQL, sorted(EXCLUDED_BASES))
    co_rows = await conn.fetch(BN_CANDLES_ONLY_MODES_SQL)
    co_by_sym = index_by_symbol(co_rows)
    universe: dict[str, dict[str, Any]] = {}
    for row in sym_rows:
        sym = str(row["symbol"])
        if candles_only(co_by_sym, sym, as_of):
            continue
        iv = row["funding_interval_hours"]
        universe[sym] = {
            "funding_interval_hours": int(iv) if iv is not None and iv > 0 else 8,
            "ratio_tier": str(row["ratio_tier"]),
        }
    return universe


async def sync_bars15(
    conn: Any,
    symbols: Sequence[str],
    end_mark: datetime,
    *,
    seed_days: int = SEED_DAYS,
) -> int:
    """Seed ``shadow_bars15`` day-by-day if empty, else append since last ``tb``."""
    if not symbols:
        return 0
    end_utc = floor_15m(end_mark)
    latest_tb = await conn.fetchval("SELECT max(tb) FROM shadow_bars15")
    earliest_allowed = end_utc - seed_days * DAY
    if latest_tb is None:
        start_utc = earliest_allowed
    else:
        next_tb = _as_utc(latest_tb) + BAR15
        start_utc = max(earliest_allowed, next_tb)

    if start_utc >= end_utc:
        return 0

    upserted_chunks = 0
    cur = start_utc
    while cur < end_utc:
        nxt = min(end_utc, cur + DAY)
        async with conn.transaction():
            await conn.execute("SET LOCAL statement_timeout = '30s'")
            await conn.execute(UPSERT_BARS15_SQL, list(symbols), cur, nxt)
        upserted_chunks += 1
        cur = nxt
    return upserted_chunks


def _build_point_snapshot(
    rows_by_ts: Mapping[datetime, Mapping[str, Any]],
    ts: datetime,
    sym_meta: Mapping[str, Any],
) -> dict[str, Any]:
    """Microstructure snapshot at timestamp ``ts`` (prior-15m liq sums + book/tier)."""
    s_liq_sum: float | None = None
    l_liq_sum: float | None = None
    has_liq_nc = False
    for m in range(15):
        r = rows_by_ts.get(ts - (m + 1) * MINUTE)
        if r is None:
            continue
        st = r.get("liq_status")
        if st == "NOT_COLLECTED":
            has_liq_nc = True
        elif st in _LIQ_VALID:
            s_val = _finite(r.get("short_liq_usd")) or 0.0
            l_val = _finite(r.get("long_liq_usd")) or 0.0
            s_liq_sum = (s_liq_sum or 0.0) + s_val
            l_liq_sum = (l_liq_sum or 0.0) + l_val
    if has_liq_nc:
        s_liq_sum = None
        l_liq_sum = None

    row = rows_by_ts.get(ts) or rows_by_ts.get(ts - MINUTE)
    obi = (
        _finite(row.get("obi_10bps"))
        if row is not None and row.get("obi_10bps_status") in _OBI_VALID
        else None
    )
    book_ok = row is not None and row.get("book_status") == "VALID"
    bid_depth = _finite(row.get("bid_depth_10bps_usd")) if book_ok else None
    ask_depth = _finite(row.get("ask_depth_10bps_usd")) if book_ok else None
    iv_row = _finite_pos(row.get("funding_interval_hours")) if row is not None else None
    iv = (
        int(round(iv_row)) if iv_row is not None else sym_meta["funding_interval_hours"]
    )

    return {
        "ts": ts.isoformat(),
        "short_liq_usd": s_liq_sum,
        "long_liq_usd": l_liq_sum,
        "obi_10bps": obi,
        "bid_depth_10bps_usd": bid_depth,
        "ask_depth_10bps_usd": ask_depth,
        "funding_interval_hours": iv,
        "ratio_tier": sym_meta["ratio_tier"],
    }


async def _load_live_states(
    conn: Any,
    symbols: Sequence[str],
    at_t: datetime,
) -> dict[str, dict[str, Any]]:
    """Load open library cycle & cycle_watch / cycle_type_events state at ``at_t``."""
    if not symbols:
        return {}
    syms = sorted(set(symbols))
    out: dict[str, dict[str, Any]] = {
        sym: {
            "open_cycle": None,
            "top_warning": None,
            "cycle_watch": {
                "squeeze_active": False,
                "rocket_active": False,
                "active_rise_types": [],
                "active_top_types": [],
            },
        }
        for sym in syms
    }

    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL statement_timeout = '5s'")
        open_cycles = await conn.fetch(
            """
            SELECT id, symbol, start_at, top_at, rise_type, top_type
            FROM library_cycles
            WHERE symbol = ANY($1::text[])
              AND direction = 'up'
              AND status = 'open'
              AND start_at <= $2::timestamptz
            ORDER BY trigger_at DESC, id DESC
            """,
            syms,
            at_t,
        )
        for r in open_cycles:
            sym = str(r["symbol"])
            if out[sym]["open_cycle"] is None:
                out[sym]["open_cycle"] = {
                    "cycle_id": int(r["id"]),
                    "start_at": _as_utc(r["start_at"]).isoformat(),
                    "top_at": (
                        _as_utc(r["top_at"]).isoformat()
                        if r["top_at"] is not None
                        else None
                    ),
                    "rise_type": r["rise_type"],
                    "top_type": r["top_type"],
                }

        squeeze_rows = await conn.fetch(
            """
            SELECT DISTINCT symbol
            FROM cycle_watch_squeeze
            WHERE symbol = ANY($1::text[])
              AND on_at <= $2::timestamptz
              AND (off_at IS NULL OR off_at > $2::timestamptz)
            """,
            syms,
            at_t,
        )
        for r in squeeze_rows:
            out[str(r["symbol"])]["cycle_watch"]["squeeze_active"] = True

        rocket_rows = await conn.fetch(
            """
            SELECT DISTINCT symbol
            FROM cycle_watch_rocket
            WHERE symbol = ANY($1::text[])
              AND anchor_at <= $2::timestamptz
              AND status IN ('pending', 'filled')
            """,
            syms,
            at_t,
        )
        for r in rocket_rows:
            out[str(r["symbol"])]["cycle_watch"]["rocket_active"] = True

        type_rows = await conn.fetch(
            """
            SELECT symbol, kind, type
            FROM cycle_type_events
            WHERE symbol = ANY($1::text[])
              AND first_at <= $2::timestamptz
              AND (cleared_at IS NULL OR cleared_at > $2::timestamptz)
            ORDER BY first_at ASC, id ASC
            """,
            syms,
            at_t,
        )
        for r in type_rows:
            cw = out[str(r["symbol"])]["cycle_watch"]
            if r["kind"] == "rise":
                if r["type"] not in cw["active_rise_types"]:
                    cw["active_rise_types"].append(str(r["type"]))
            elif r["kind"] == "top":
                if r["type"] not in cw["active_top_types"]:
                    cw["active_top_types"].append(str(r["type"]))
    return out


async def run_outcomes_pass(
    conn: Any,
    latest_final: datetime,
    *,
    limit: int = DEFAULT_OUTCOME_BATCH,
    now: datetime | None = None,
) -> int:
    """Fill outcomes for matured Signal A (24h & 72h) and Signal B (72h) rows."""
    done_at = _as_utc(now) if now is not None else datetime.now(UTC)
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL statement_timeout = '10s'")
        pending = await conn.fetch(PENDING_OUTCOMES_SQL, latest_final, limit)

    filled = 0
    for ev in pending:
        sig = str(ev["signal"])
        sym = str(ev["symbol"])
        ev_t = _as_utc(ev["t"])
        horizon = SIGNAL_A_HORIZON_MINS if sig == "A" else SIGNAL_B_HORIZON_MINS
        lo = ev_t
        hi = ev_t + (ENTRY_DELAY_MINS + horizon + 2) * MINUTE

        snap = (
            json.loads(ev["snapshot"])
            if isinstance(ev["snapshot"], str)
            else (dict(ev["snapshot"]) if isinstance(ev["snapshot"], Mapping) else {})
        )
        default_iv = int((snap.get("at_t") or {}).get("funding_interval_hours") or 8)

        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = '10s'")
            m_rows = await conn.fetch(OUTCOME_1M_SQL, sym, lo, hi)

        if sig == "A":
            res = compute_signal_a_outcome(
                ev_t,
                int(ev["side"]),
                m_rows,
                default_interval_hours=default_iv,
            )
            if res is None:
                continue
            await conn.execute(
                UPDATE_SIGNAL_A_OUTCOME_SQL,
                ev["id"],
                res["entry_price"],
                res["exit_minutes"],
                res["follow10"],
                res["follow5_4h"],
                res["ret"],
                res["carry"],
                res["net"],
                res["p4h"],
                res["p24h"],
                res["carry24h"],
                res["tot24h"],
                json.dumps(res["outcome_meta"], allow_nan=False),
                done_at,
            )
            filled += 1
        else:
            res = compute_signal_b_outcome(
                ev_t,
                m_rows,
                default_interval_hours=default_iv,
            )
            if res is None:
                continue
            await conn.execute(
                UPDATE_SIGNAL_B_OUTCOME_SQL,
                ev["id"],
                res["entry_price"],
                res["p24h"],
                res["p48h"],
                res["p72h"],
                res["carry24h"],
                res["carry48h"],
                res["carry72h"],
                res["tot24h"],
                res["tot48h"],
                res["tot72h"],
                res["dn10_48h"],
                res["missed_up10_48h"],
                res["exit_now_tot"],
                res["exit_trail8_tot"],
                res["exit_trail15_tot"],
                json.dumps(res["outcome_meta"], allow_nan=False),
                done_at,
            )
            filled += 1

    # Also backfill 48h/72h returns on matured Signal A up-pushes (R1 + normal control).
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL statement_timeout = '10s'")
        pending_h72 = await conn.fetch(PENDING_H72_SQL, latest_final, limit)

    for ev in pending_h72:
        sym = str(ev["symbol"])
        ev_t = _as_utc(ev["t"])
        lo = ev_t
        hi = ev_t + (ENTRY_DELAY_MINS + SIGNAL_B_HORIZON_MINS + 2) * MINUTE
        snap = (
            json.loads(ev["snapshot"])
            if isinstance(ev["snapshot"], str)
            else (dict(ev["snapshot"]) if isinstance(ev["snapshot"], Mapping) else {})
        )
        default_iv = int((snap.get("at_t") or {}).get("funding_interval_hours") or 8)
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = '10s'")
            m_rows = await conn.fetch(OUTCOME_1M_SQL, sym, lo, hi)
        h72 = compute_signal_a_horizon72(
            ev_t, int(ev["side"]), m_rows, default_interval_hours=default_iv
        )
        if h72 is None:
            continue
        await conn.execute(
            UPDATE_SIGNAL_A_H72_SQL,
            ev["id"],
            h72["entry_price"],
            h72["p48h"],
            h72["p72h"],
            h72["carry48h"],
            h72["carry72h"],
            h72["tot48h"],
            h72["tot72h"],
            done_at,
        )
        filled += 1

    return filled


async def run_paired_trades_pass(
    conn: Any,
    latest_final: datetime,
    *,
    limit: int = DEFAULT_OUTCOME_BATCH,
    now: datetime | None = None,
) -> int:
    """Evaluate open R1 paired paper-long trades (R2 exit / 15% trail / 72h)."""
    done_at = _as_utc(now) if now is not None else datetime.now(UTC)
    latest_utc = _as_utc(latest_final)
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL statement_timeout = '10s'")
        pending = await conn.fetch(PENDING_PAIRED_SQL, latest_utc, limit)
    if not pending:
        return 0

    syms = sorted({str(r["symbol"]) for r in pending})
    min_t = min(_as_utc(r["t"]) for r in pending)
    max_hi = min(
        latest_utc,
        max(_as_utc(r["t"]) for r in pending)
        + (ENTRY_DELAY_MINS + SIGNAL_B_HORIZON_MINS) * MINUTE,
    )
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL statement_timeout = '5s'")
        r2_rows = await conn.fetch(R2_TIMES_SQL, syms, min_t, max_hi)
    r2_by_sym: dict[str, list[datetime]] = {}
    for r in r2_rows:
        r2_by_sym.setdefault(str(r["symbol"]), []).append(_as_utc(r["t"]))

    closed = 0
    for ev in pending:
        sym = str(ev["symbol"])
        ev_t = _as_utc(ev["t"])
        entry_t = ev_t + ENTRY_DELAY_MINS * MINUTE
        hi = min(latest_utc, entry_t + (SIGNAL_B_HORIZON_MINS + 2) * MINUTE)
        snap = (
            json.loads(ev["snapshot"])
            if isinstance(ev["snapshot"], str)
            else (dict(ev["snapshot"]) if isinstance(ev["snapshot"], Mapping) else {})
        )
        default_iv = int((snap.get("at_t") or {}).get("funding_interval_hours") or 8)

        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = '10s'")
            m_rows = await conn.fetch(OUTCOME_1M_SQL, sym, entry_t, hi)

        res = compute_paired_long_trade(
            ev_t,
            m_rows,
            r2_times=r2_by_sym.get(sym, ()),
            latest_final=latest_utc,
            default_interval_hours=default_iv,
        )
        if res is None:
            continue
        if res["done"]:
            await conn.execute(
                UPDATE_PAIRED_CLOSED_SQL,
                ev["id"],
                res["paired_entry_price"],
                res["paired_exit_at"],
                res["paired_exit_price"],
                res["paired_exit_reason"],
                res["paired_hold_minutes"],
                res["paired_ret"],
                res["paired_carry"],
                res["paired_net"],
                done_at,
            )
            closed += 1
        elif ev["paired_entry_price"] is None:
            await conn.execute(
                UPDATE_PAIRED_ENTRY_SQL, ev["id"], res["paired_entry_price"]
            )
    return closed


# ---------------------------------------------------------------------------
# In-memory 15-min bars store (loaded once per process, appended incrementally)
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class Bars15Arrays:
    """Per-symbol sorted 15-min bar columns held in compact numpy arrays."""

    tb: np.ndarray  # int64 UTC epoch seconds (strictly ascending)
    c: np.ndarray  # float64 (NaN = NULL)
    h: np.ndarray  # float64
    lo: np.ndarray  # float64
    vol_usd: np.ndarray  # float64
    acc: np.ndarray  # float64
    frh: np.ndarray  # float64
    oic: np.ndarray  # float64
    valid_mins: np.ndarray  # int16


def _to_float_or_nan(val: Any) -> float:
    if val is None:
        return math.nan
    try:
        f = float(val)
    except (TypeError, ValueError):
        return math.nan
    return f if math.isfinite(f) else math.nan


def _rows_to_bars15_arrays(
    rows: Sequence[Mapping[str, Any]],
) -> dict[str, Bars15Arrays]:
    """Convert SQL rows sorted by ``(symbol, tb ASC)`` into per-symbol numpy arrays."""
    buckets: dict[str, list[list[Any]]] = {}
    for r in rows:
        sym = str(r["symbol"])
        cols = buckets.get(sym)
        if cols is None:
            cols = [[], [], [], [], [], [], [], [], []]
            buckets[sym] = cols
        cols[0].append(int(_as_utc(r["tb"]).timestamp()))
        cols[1].append(_to_float_or_nan(r["c"]))
        cols[2].append(_to_float_or_nan(r["h"]))
        cols[3].append(_to_float_or_nan(r["l"]))
        cols[4].append(_to_float_or_nan(r["vol_usd"]))
        cols[5].append(_to_float_or_nan(r["acc"]))
        cols[6].append(_to_float_or_nan(r["frh"]))
        cols[7].append(_to_float_or_nan(r["oic"]))
        cols[8].append(int(r["valid_mins"] or 0))

    out: dict[str, Bars15Arrays] = {}
    for sym, cols in buckets.items():
        tb_arr = np.asarray(cols[0], dtype=np.int64)
        order = np.argsort(tb_arr, kind="mergesort") if tb_arr.size > 1 else None
        if order is not None and not np.all(order == np.arange(tb_arr.size)):
            out[sym] = Bars15Arrays(
                tb=tb_arr[order],
                c=np.asarray(cols[1], dtype=np.float64)[order],
                h=np.asarray(cols[2], dtype=np.float64)[order],
                lo=np.asarray(cols[3], dtype=np.float64)[order],
                vol_usd=np.asarray(cols[4], dtype=np.float64)[order],
                acc=np.asarray(cols[5], dtype=np.float64)[order],
                frh=np.asarray(cols[6], dtype=np.float64)[order],
                oic=np.asarray(cols[7], dtype=np.float64)[order],
                valid_mins=np.asarray(cols[8], dtype=np.int16)[order],
            )
        else:
            out[sym] = Bars15Arrays(
                tb=tb_arr,
                c=np.asarray(cols[1], dtype=np.float64),
                h=np.asarray(cols[2], dtype=np.float64),
                lo=np.asarray(cols[3], dtype=np.float64),
                vol_usd=np.asarray(cols[4], dtype=np.float64),
                acc=np.asarray(cols[5], dtype=np.float64),
                frh=np.asarray(cols[6], dtype=np.float64),
                oic=np.asarray(cols[7], dtype=np.float64),
                valid_mins=np.asarray(cols[8], dtype=np.int16),
            )
    return out


def _prune_bars15(arr: Bars15Arrays, cutoff_sec: int) -> Bars15Arrays | None:
    """Drop bars with ``tb <= cutoff_sec``, copying so old buffers are released."""
    start = int(np.searchsorted(arr.tb, cutoff_sec, side="right"))
    if start == 0:
        return arr
    if start >= arr.tb.size:
        return None
    return Bars15Arrays(
        tb=arr.tb[start:].copy(),
        c=arr.c[start:].copy(),
        h=arr.h[start:].copy(),
        lo=arr.lo[start:].copy(),
        vol_usd=arr.vol_usd[start:].copy(),
        acc=arr.acc[start:].copy(),
        frh=arr.frh[start:].copy(),
        oic=arr.oic[start:].copy(),
        valid_mins=arr.valid_mins[start:].copy(),
    )


def _merge_bars15(
    old: Bars15Arrays, new: Bars15Arrays, cutoff_sec: int
) -> Bars15Arrays | None:
    """Merge ``new`` bars into ``old`` (prefer ``new`` on equal ``tb``) and prune."""
    if new.tb.size == 0:
        return _prune_bars15(old, cutoff_sec)
    if old.tb.size == 0:
        return _prune_bars15(new, cutoff_sec)

    # Fast path: strictly newer bars (normal 15-min incremental append)
    if new.tb[0] > old.tb[-1]:
        start = int(np.searchsorted(old.tb, cutoff_sec, side="right"))
        if start >= old.tb.size:
            return _prune_bars15(new, cutoff_sec)
        return Bars15Arrays(
            tb=np.concatenate((old.tb[start:], new.tb)),
            c=np.concatenate((old.c[start:], new.c)),
            h=np.concatenate((old.h[start:], new.h)),
            lo=np.concatenate((old.lo[start:], new.lo)),
            vol_usd=np.concatenate((old.vol_usd[start:], new.vol_usd)),
            acc=np.concatenate((old.acc[start:], new.acc)),
            frh=np.concatenate((old.frh[start:], new.frh)),
            oic=np.concatenate((old.oic[start:], new.oic)),
            valid_mins=np.concatenate((old.valid_mins[start:], new.valid_mins)),
        )

    # General path: overlapping timestamps (e.g. upserted bar)
    keep_old = (old.tb > cutoff_sec) & (~np.isin(old.tb, new.tb))
    keep_new = new.tb > cutoff_sec
    tb = np.concatenate((old.tb[keep_old], new.tb[keep_new]))
    if tb.size == 0:
        return None
    order = np.argsort(tb, kind="mergesort")
    return Bars15Arrays(
        tb=tb[order],
        c=np.concatenate((old.c[keep_old], new.c[keep_new]))[order],
        h=np.concatenate((old.h[keep_old], new.h[keep_new]))[order],
        lo=np.concatenate((old.lo[keep_old], new.lo[keep_new]))[order],
        vol_usd=np.concatenate((old.vol_usd[keep_old], new.vol_usd[keep_new]))[order],
        acc=np.concatenate((old.acc[keep_old], new.acc[keep_new]))[order],
        frh=np.concatenate((old.frh[keep_old], new.frh[keep_new]))[order],
        oic=np.concatenate((old.oic[keep_old], new.oic[keep_new]))[order],
        valid_mins=np.concatenate((old.valid_mins[keep_old], new.valid_mins[keep_new]))[
            order
        ],
    )


def _last_valid(arr: np.ndarray, start: int, end: int) -> float | None:
    for idx in range(end - 1, start - 1, -1):
        val = arr[idx]
        if not math.isnan(val):
            return float(val)
    return None


def compute_state_row_from_arrays(
    symbol: str,
    arr: Bars15Arrays,
    tb_now: datetime,
) -> dict[str, Any] | None:
    """Compute all 15-min state metrics for one symbol in numpy (exact SQL parity)."""
    tb = arr.tb
    if tb.size == 0:
        return None
    tb_sec = int(_as_utc(tb_now).timestamp())
    lo30 = tb_sec - 30 * 86400
    i30_start = int(np.searchsorted(tb, lo30, side="right"))
    i_end = int(np.searchsorted(tb, tb_sec, side="right"))
    if i30_start >= i_end:
        return None

    # 30-day min / max / count of close
    c30 = arr.c[i30_start:i_end]
    valid_c30 = c30[~np.isnan(c30)]
    cnt30 = int(valid_c30.size)
    min30 = float(valid_c30.min()) if cnt30 > 0 else None
    max30 = float(valid_c30.max()) if cnt30 > 0 else None

    # Latest non-null c / acc / oic within [tb_now - 15m, tb_now]
    i15 = int(np.searchsorted(tb, tb_sec - 900, side="left"))
    c_cur = _last_valid(arr.c, i15, i_end)
    acc_cur = _last_valid(arr.acc, i15, i_end)
    oic_cur = _last_valid(arr.oic, i15, i_end)

    # Latest non-null frh within [tb_now - 600m, tb_now]
    i600 = int(np.searchsorted(tb, tb_sec - 600 * 60, side="left"))
    frh_cur = _last_valid(arr.frh, i600, i_end)

    # Exact 7d-ago close (tb == tb_now - 7d)
    target_7d = tb_sec - 7 * 86400
    idx_7d = int(np.searchsorted(tb, target_7d, side="left"))
    c_7d = (
        float(arr.c[idx_7d])
        if (
            idx_7d < i_end and tb[idx_7d] == target_7d and not math.isnan(arr.c[idx_7d])
        )
        else None
    )

    # Latest non-null oic in [tb_now - 24h15m, tb_now - 24h]
    i_o24_s = int(np.searchsorted(tb, tb_sec - (24 * 3600 + 900), side="left"))
    i_o24_e = int(np.searchsorted(tb, tb_sec - 24 * 3600, side="right"))
    oic_24h = _last_valid(arr.oic, i_o24_s, i_o24_e)

    # Trailing 24h high / low / valid_mins (tb > tb_now - 24h)
    i24 = int(np.searchsorted(tb, tb_sec - 86400, side="right"))
    if i24 < i_end:
        h24 = arr.h[i24:i_end]
        vh24 = h24[~np.isnan(h24)]
        hi24 = float(vh24.max()) if vh24.size > 0 else None
        l24 = arr.lo[i24:i_end]
        vl24 = l24[~np.isnan(l24)]
        lo24 = float(vl24.min()) if vl24.size > 0 else None
        mins24 = int(arr.valid_mins[i24:i_end].sum())
    else:
        hi24 = None
        lo24 = None
        mins24 = 0

    # Trailing 7d account_ls percentile rank counts (tb > tb_now - 7d)
    lo7 = tb_sec - 7 * 86400
    i7 = int(np.searchsorted(tb, lo7, side="right"))
    acc7 = arr.acc[i7:i_end]
    valid_acc7 = acc7[~np.isnan(acc7)]
    acc_cnt = int(valid_acc7.size)
    if acc_cur is not None and acc_cnt > 0:
        acc_less = int(np.count_nonzero(valid_acc7 < acc_cur))
        acc_eq = int(np.count_nonzero(valid_acc7 == acc_cur))
    else:
        acc_less = 0
        acc_eq = 0

    # Trailing 7d median of rolling 24h volume sums (exact RANGE 23h45m PRECEDING)
    lo8 = tb_sec - 8 * 86400
    i8 = int(np.searchsorted(tb, lo8, side="right"))
    tb8 = tb[i8:i_end]
    m = tb8.size
    if m > 0:
        j7 = int(np.searchsorted(tb8, lo7, side="right"))
        if j7 < m:
            raw_v8 = arr.vol_usd[i8:i_end]
            vol8 = np.where(np.isnan(raw_v8), 0.0, raw_v8)
            mins8 = arr.valid_mins[i8:i_end].astype(np.int64)
            c_vol = np.empty(m + 1, dtype=np.float64)
            c_vol[0] = 0.0
            np.cumsum(vol8, out=c_vol[1:])
            c_mins = np.empty(m + 1, dtype=np.int64)
            c_mins[0] = 0
            np.cumsum(mins8, out=c_mins[1:])
            left = np.searchsorted(tb8, tb8[j7:] - 85500, side="left")
            right = np.arange(j7 + 1, m + 1)
            dv24 = c_vol[right] - c_vol[left]
            dv24_mins = c_mins[right] - c_mins[left]
            eligible = dv24[dv24_mins >= MIN_DV24_MINS]
            dv7_cnt = int(eligible.size)
            dv7_usd = float(np.median(eligible)) if dv7_cnt > 0 else None
        else:
            dv7_cnt = 0
            dv7_usd = None
    else:
        dv7_cnt = 0
        dv7_usd = None

    return {
        "symbol": symbol,
        "c_cur": c_cur,
        "acc_cur": acc_cur,
        "oic_cur": oic_cur,
        "frh_cur": frh_cur,
        "min30": min30,
        "max30": max30,
        "cnt30": cnt30,
        "c_7d": c_7d,
        "oic_24h": oic_24h,
        "hi24": hi24,
        "lo24": lo24,
        "mins24": mins24,
        "acc_cnt": acc_cnt,
        "acc_less": acc_less,
        "acc_eq": acc_eq,
        "dv7_usd": dv7_usd,
        "dv7_cnt": dv7_cnt,
    }


class Bars15Store:
    """In-memory 32-day 15-min bar store; loaded once, appended incrementally."""

    def __init__(self) -> None:
        self.loaded: bool = False
        self.loaded_symbols: set[str] = set()
        self.last_tb: datetime | None = None
        self.by_sym: dict[str, Bars15Arrays] = {}

    def clear(self) -> None:
        self.loaded = False
        self.loaded_symbols.clear()
        self.last_tb = None
        self.by_sym.clear()

    async def _fetch_chunked(
        self,
        conn: Any,
        symbols: Sequence[str],
        lo_tb: datetime,
        hi_tb: datetime,
        *,
        timeout: str = "30s",
        chunk_size: int = BARS15_LOAD_CHUNK_SYMBOLS,
    ) -> tuple[dict[str, Bars15Arrays], int, int]:
        merged: dict[str, Bars15Arrays] = {}
        total_rows = 0
        queries = 0
        syms_list = list(symbols)
        for i in range(0, len(syms_list), chunk_size):
            chunk = syms_list[i : i + chunk_size]
            async with conn.transaction(readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = '{timeout}'")
                rows = await conn.fetch(LOAD_BARS15_SQL, chunk, lo_tb, hi_tb)
            queries += 1
            total_rows += len(rows)
            if rows:
                merged.update(_rows_to_bars15_arrays(rows))
        return merged, total_rows, queries

    async def sync(
        self,
        conn: Any,
        symbols: Sequence[str],
        tb_now: datetime,
        *,
        retention_days: int = SEED_DAYS,
        force_refresh_latest: bool = False,
    ) -> dict[str, Any]:
        """Ensure ``by_sym`` covers ``(tb_now - retention_days, tb_now]``."""
        tb_utc = _as_utc(tb_now)
        cutoff_dt = tb_utc - retention_days * DAY
        cutoff_sec = int(cutoff_dt.timestamp())
        sym_set = set(symbols)

        # Cold start or backward time jump -> full 32d load once
        if not self.loaded or self.last_tb is None or tb_utc < self.last_tb:
            began = monotonic()
            loaded_map, total_rows, queries = await self._fetch_chunked(
                conn, sorted(sym_set), cutoff_dt, tb_utc, timeout="30s"
            )
            self.by_sym = loaded_map
            self.loaded_symbols = set(sym_set)
            self.last_tb = tb_utc
            self.loaded = True
            elapsed = monotonic() - began
            log.info(
                "long_rules_bars15_loaded symbols=%d rows=%d chunks=%d "
                "duration_seconds=%.3f",
                len(self.by_sym),
                total_rows,
                queries,
                elapsed,
            )
            return {
                "mode": "full",
                "rows": total_rows,
                "queries": queries,
                "duration_seconds": elapsed,
            }

        # Prune symbols no longer in active universe
        for removed in list(self.loaded_symbols - sym_set):
            self.by_sym.pop(removed, None)
            self.loaded_symbols.discard(removed)

        queries = 0
        total_rows = 0

        # Load newly listed / re-enabled symbols only
        added = sorted(sym_set - self.loaded_symbols)
        if added:
            added_map, added_rows, added_q = await self._fetch_chunked(
                conn, added, cutoff_dt, tb_utc, timeout="30s"
            )
            self.by_sym.update(added_map)
            self.loaded_symbols.update(added)
            total_rows += added_rows
            queries += added_q

        existing = sorted(sym_set - set(added))
        if existing and (tb_utc > self.last_tb or force_refresh_latest):
            lo_inc = self.last_tb if tb_utc > self.last_tb else (tb_utc - BAR15)
            async with conn.transaction(readonly=True):
                await conn.execute("SET LOCAL statement_timeout = '10s'")
                inc_rows = await conn.fetch(LOAD_BARS15_SQL, existing, lo_inc, tb_utc)
            queries += 1
            total_rows += len(inc_rows)
            inc_map = _rows_to_bars15_arrays(inc_rows) if inc_rows else {}
            for sym in existing:
                old_arr = self.by_sym.get(sym)
                new_arr = inc_map.get(sym)
                if new_arr is not None:
                    merged = (
                        _merge_bars15(old_arr, new_arr, cutoff_sec)
                        if old_arr is not None
                        else _prune_bars15(new_arr, cutoff_sec)
                    )
                elif old_arr is not None:
                    merged = _prune_bars15(old_arr, cutoff_sec)
                else:
                    merged = None
                if merged is None:
                    self.by_sym.pop(sym, None)
                else:
                    self.by_sym[sym] = merged
            self.last_tb = tb_utc
            return {"mode": "incremental", "rows": total_rows, "queries": queries}

        self.last_tb = tb_utc
        return {
            "mode": "incremental" if added else "noop",
            "rows": total_rows,
            "queries": queries,
        }

    def compute_state_rows(
        self, symbols: Sequence[str], tb_now: datetime
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for sym in symbols:
            arr = self.by_sym.get(sym)
            if arr is None:
                continue
            row = compute_state_row_from_arrays(sym, arr, tb_now)
            if row is not None:
                rows.append(row)
        return rows


# Module-level in-memory 15-min bar store + per-mark computed state cache.
_BARS15_STORE = Bars15Store()
_STATE_CACHE: dict[datetime, tuple[tuple[str, ...], dict[str, dict[str, Any]]]] = {}
_STATE_CACHE_MAX_MARKS = 2


def clear_state_cache() -> None:
    """Clear the in-memory 15-min bar store and per-mark state cache."""
    _BARS15_STORE.clear()
    _STATE_CACHE.clear()


def _build_state_by_sym(
    state_rows: Sequence[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    state_by_sym: dict[str, dict[str, Any]] = {}
    for r in state_rows:
        sym = str(r["symbol"])
        dv7 = _finite(r["dv7_usd"]) if (r["dv7_cnt"] or 0) >= MIN_DV7_WINDOWS else None
        c_cur = _finite_pos(r["c_cur"])
        c_7d = _finite_pos(r["c_7d"])
        min30 = _finite(r["min30"])
        max30 = _finite(r["max30"])
        cnt30 = int(r["cnt30"]) if r["cnt30"] is not None else 0
        acc_cur = _finite(r["acc_cur"])
        frh_cur = _finite(r["frh_cur"])
        oic_cur = _finite_pos(r["oic_cur"])
        oic_24h = _finite_pos(r["oic_24h"])
        acc_q = compute_acc_rank_from_counts(r["acc_cnt"], r["acc_less"], r["acc_eq"])
        p30 = compute_p30(c_cur, min30, max30, cnt30)
        r7d = compute_r7d(c_cur, c_7d)
        oi24 = compute_oi24(oic_cur, oic_24h)
        rng24 = compute_rng24(
            _finite(r["hi24"]),
            _finite(r["lo24"]),
            c_cur,
            r["mins24"],
        )
        state_by_sym[sym] = {
            "c": c_cur,
            "c_7d": c_7d,
            "min30": min30,
            "max30": max30,
            "cnt30": cnt30,
            "acc": acc_cur,
            "acc_q": acc_q,
            "frh": frh_cur,
            "oic": oic_cur,
            "oic_24h": oic_24h,
            "oi24": oi24,
            "p30": p30,
            "r7d": r7d,
            "rng24": rng24,
            "dv7_usd": dv7,
            "liq_1m": bool(dv7 is not None and dv7 >= LIQ_FLAG_1M_USD),
            "liq_5m": bool(dv7 is not None and dv7 >= LIQ_FLAG_5M_USD),
        }
    return state_by_sym


async def _load_state_by_sym(
    conn: Any,
    symbols: Sequence[str],
    mark: datetime,
    tb_now: datetime,
    *,
    force_refresh: bool = False,
) -> tuple[dict[str, dict[str, Any]], bool]:
    """Load 15-min state_by_sym from the in-memory numpy store + per-mark cache."""
    sym_key = tuple(symbols)
    if not force_refresh:
        cached = _STATE_CACHE.get(mark)
        if cached is not None and cached[0] == sym_key:
            return cached[1], True

    await _BARS15_STORE.sync(conn, symbols, tb_now, force_refresh_latest=force_refresh)
    state_rows = _BARS15_STORE.compute_state_rows(symbols, tb_now)
    state_by_sym = _build_state_by_sym(state_rows)

    _STATE_CACHE[mark] = (sym_key, state_by_sym)
    if len(_STATE_CACHE) > _STATE_CACHE_MAX_MARKS:
        for old_mark in sorted(_STATE_CACHE)[:-_STATE_CACHE_MAX_MARKS]:
            _STATE_CACHE.pop(old_mark, None)
    return state_by_sym, False


async def run_shadow_signals_tick(
    db: Any,
    *,
    now: datetime | None = None,
    seed_days: int = SEED_DAYS,
    outcome_batch_limit: int = DEFAULT_OUTCOME_BATCH,
) -> dict[str, Any]:
    """Run one real-time rules tick (sync bars15, check R1/R2 every min, outcomes)."""
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    async with _acquire(db) as lock_conn:
        if not await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK):
            return {
                "skipped": "locked",
                "bars15_chunks": 0,
                "signal_a_inserted": 0,
                "signal_b_inserted": 0,
                "outcomes_filled": 0,
                "paired_closed": 0,
                "state_cache_hit": False,
            }
        try:
            async with _acquire(db) as conn:
                async with conn.transaction(readonly=True):
                    await conn.execute("SET LOCAL statement_timeout = '5s'")
                    latest_final = await conn.fetchval(
                        LATEST_FINAL_SQL, now_utc - 6 * HOUR, now_utc
                    )
                if latest_final is None:
                    return {
                        "skipped": "no_final_rows",
                        "bars15_chunks": 0,
                        "signal_a_inserted": 0,
                        "signal_b_inserted": 0,
                        "outcomes_filled": 0,
                        "paired_closed": 0,
                        "state_cache_hit": False,
                    }
                latest_final_utc = _as_utc(latest_final)
                # Bar [mark - 15m, mark) is complete once mark - 1m is final.
                mark = floor_15m(latest_final_utc + MINUTE)
                tb_now = mark - BAR15

                universe = await load_active_universe(conn, latest_final_utc)
                symbols = sorted(universe)
                if not symbols:
                    return {
                        "mark": mark.isoformat(),
                        "latest_final": latest_final_utc.isoformat(),
                        "bars15_chunks": 0,
                        "signal_a_inserted": 0,
                        "signal_b_inserted": 0,
                        "outcomes_filled": 0,
                        "paired_closed": 0,
                        "state_cache_hit": False,
                    }

                bars15_chunks = await sync_bars15(
                    conn, symbols, mark, seed_days=seed_days
                )

                state_by_sym, state_cache_hit = await _load_state_by_sym(
                    conn,
                    symbols,
                    mark,
                    tb_now,
                    force_refresh=bars15_chunks > 0,
                )

                # Load finalized 1m rows over [scan_start_t - 30m, latest_final]
                # to evaluate R1 and R2 in real time every minute (plus at_s/at_t
                # microstructure snapshots).
                scan_start_t = latest_final_utc - timedelta(minutes=14)
                win_1m_lo = scan_start_t - timedelta(minutes=30)
                active_syms = sorted(state_by_sym)
                rows_1m_by_sym: dict[str, list[dict[str, Any]]] = {}
                if active_syms:
                    async with conn.transaction(readonly=True):
                        await conn.execute("SET LOCAL statement_timeout = '10s'")
                        recent_rows = await conn.fetch(
                            RECENT_1M_SQL,
                            active_syms,
                            win_1m_lo,
                            latest_final_utc + MINUTE,
                        )
                    for r in recent_rows:
                        rows_1m_by_sym.setdefault(str(r["symbol"]), []).append(dict(r))

                # Load recent 24h events for causal dedupe.
                async with conn.transaction(readonly=True):
                    await conn.execute("SET LOCAL statement_timeout = '5s'")
                    recent_ev_rows = await conn.fetch(
                        """
                        SELECT signal, signal_group, side, symbol, max(t) AS last_t
                        FROM shadow_signal_events
                        WHERE t >= $1::timestamptz AND t <= $2::timestamptz
                        GROUP BY signal, signal_group, side, symbol
                        """,
                        scan_start_t - DEDUPE_WINDOW,
                        latest_final_utc,
                    )
                last_a: dict[tuple[str, int], datetime] = {}
                last_b: dict[tuple[str, str], datetime] = {}
                for r in recent_ev_rows:
                    ts = _as_utc(r["last_t"])
                    if r["signal"] == "A":
                        key_a = (str(r["symbol"]), int(r["side"]))
                        if key_a not in last_a or ts > last_a[key_a]:
                            last_a[key_a] = ts
                    elif r["signal"] == "B":
                        key_b = (str(r["symbol"]), str(r["signal_group"]))
                        if key_b not in last_b or ts > last_b[key_b]:
                            last_b[key_b] = ts

                # Collect candidate R1/A and R2/B triggers across finalized 1m bars.
                pending_a: list[dict[str, Any]] = []
                pending_b: list[dict[str, Any]] = []

                for sym in active_syms:
                    st = state_by_sym[sym]
                    dv7 = st["dv7_usd"]
                    liq_1m = st["liq_1m"]
                    liq_5m = st["liq_5m"]
                    sym_1m = rows_1m_by_sym.get(sym)
                    if not sym_1m:
                        continue
                    grid, series = extract_1m_grid(
                        sym_1m,
                        win_1m_lo,
                        latest_final_utc,
                        seed_frh=st["frh"],
                    )
                    c_arr = series["c"]
                    frh_arr = series["frh"]
                    oic_arr = series["oic"]
                    acc_arr = series["acc"]

                    for idx, cur_t in enumerate(grid):
                        if cur_t < scan_start_t or idx < 16:
                            continue
                        c_cur = c_arr[idx]
                        frh_cur = frh_arr[idx]
                        acc_cur = acc_arr[idx]
                        lo30 = (
                            min(st["min30"], c_cur)
                            if (st["min30"] is not None and c_cur is not None)
                            else st["min30"]
                        )
                        hi30 = (
                            max(st["max30"], c_cur)
                            if (st["max30"] is not None and c_cur is not None)
                            else st["max30"]
                        )
                        p30_cur = compute_p30(c_cur, lo30, hi30, st["cnt30"])
                        r7d_cur = compute_r7d(c_cur, st["c_7d"])

                        # Signal B (R2 crowded + control) checked in real time every min
                        grp_b = classify_signal_b_group(
                            p30_cur, r7d_cur, st["acc_q"], frh_cur
                        )
                        if grp_b is not None:
                            prev_b = last_b.get((sym, grp_b))
                            if prev_b is None or cur_t - prev_b >= DEDUPE_WINDOW:
                                last_b[(sym, grp_b)] = cur_t
                                pending_b.append(
                                    {
                                        "signal": "B",
                                        "signal_group": grp_b,
                                        "side": 1,
                                        "symbol": sym,
                                        "t": cur_t,
                                        "price_c": c_cur,
                                        "dv7_usd": dv7,
                                        "liq_1m": liq_1m,
                                        "liq_5m": liq_5m,
                                        "rng24": st["rng24"],
                                        "frh": frh_cur,
                                        "acc": (
                                            acc_cur
                                            if acc_cur is not None
                                            else st["acc"]
                                        ),
                                        "acc_q": st["acc_q"],
                                        "oi24": st["oi24"],
                                        "r15": None,
                                        "p30": p30_cur,
                                        "r7d": r7d_cur,
                                    }
                                )

                        # Signal A (R1 short_keg + normal/long_keg controls)
                        c_s = c_arr[idx - 15]
                        c_prev = c_arr[idx - 1]
                        c_prev_s = c_arr[idx - 16]
                        r15_cur = (
                            (c_cur / c_s - 1.0)
                            if (c_cur is not None and c_s is not None and c_s > 0)
                            else None
                        )
                        r15_prev = (
                            (c_prev / c_prev_s - 1.0)
                            if (
                                c_prev is not None
                                and c_prev_s is not None
                                and c_prev_s > 0
                            )
                            else None
                        )
                        for side in detect_signal_a_edges(r15_prev, r15_cur):
                            prev_a = last_a.get((sym, side))
                            if prev_a is not None and cur_t - prev_a < DEDUPE_WINDOW:
                                continue
                            s_idx = idx - 15
                            frh_s = frh_arr[s_idx]
                            oic_s = oic_arr[s_idx]
                            acc_s = acc_arr[s_idx]
                            oi24_s = compute_oi24(oic_s, st["oic_24h"])
                            if oi24_s is None:
                                oi24_s = st["oi24"]
                            grp_a = classify_signal_a_group(frh_s, st["acc_q"], oi24_s)
                            last_a[(sym, side)] = cur_t
                            pending_a.append(
                                {
                                    "signal": "A",
                                    "signal_group": grp_a,
                                    "side": side,
                                    "symbol": sym,
                                    "t": cur_t,
                                    "price_c": c_cur,
                                    "dv7_usd": dv7,
                                    "liq_1m": liq_1m,
                                    "liq_5m": liq_5m,
                                    "rng24": st["rng24"],
                                    "frh": frh_s,
                                    "acc": acc_s if acc_s is not None else st["acc"],
                                    "acc_q": st["acc_q"],
                                    "oi24": oi24_s,
                                    "r15": r15_cur,
                                    "p30": p30_cur,
                                    "r7d": r7d_cur,
                                }
                            )

                all_pending = (*pending_a, *pending_b)
                triggered_syms = [e["symbol"] for e in all_pending]
                live_states = await _load_live_states(
                    conn, triggered_syms, latest_final_utc
                )

                signal_a_inserted = 0
                signal_b_inserted = 0
                for ev in all_pending:
                    sym = ev["symbol"]
                    ev_t = ev["t"]
                    sym_1m = rows_1m_by_sym.get(sym, ())
                    by_ts = {_as_utc(r["time"]): r for r in sym_1m}
                    snap = {
                        "at_s": _build_point_snapshot(
                            by_ts, ev_t - BAR15, universe[sym]
                        ),
                        "at_t": _build_point_snapshot(by_ts, ev_t, universe[sym]),
                        "live_state": live_states.get(sym),
                    }
                    inserted_id = await conn.fetchval(
                        INSERT_EVENT_SQL,
                        ev["signal"],
                        ev["signal_group"],
                        ev["side"],
                        sym,
                        ev_t,
                        ev["price_c"],
                        ev["dv7_usd"],
                        ev["liq_1m"],
                        ev["liq_5m"],
                        ev["rng24"],
                        ev["frh"],
                        ev["acc"],
                        ev["acc_q"],
                        ev["oi24"],
                        ev["r15"],
                        ev["p30"],
                        ev["r7d"],
                        json.dumps(snap, allow_nan=False),
                    )
                    if inserted_id is not None:
                        if ev["signal"] == "A":
                            signal_a_inserted += 1
                        else:
                            signal_b_inserted += 1

                outcomes_filled = await run_outcomes_pass(
                    conn,
                    latest_final_utc,
                    limit=outcome_batch_limit,
                    now=now_utc,
                )
                paired_closed = await run_paired_trades_pass(
                    conn,
                    latest_final_utc,
                    limit=outcome_batch_limit,
                    now=now_utc,
                )

                return {
                    "mark": mark.isoformat(),
                    "latest_final": latest_final_utc.isoformat(),
                    "bars15_chunks": bars15_chunks,
                    "signal_a_inserted": signal_a_inserted,
                    "signal_b_inserted": signal_b_inserted,
                    "outcomes_filled": outcomes_filled,
                    "paired_closed": paired_closed,
                    "state_cache_hit": state_cache_hit,
                }
        finally:
            await lock_conn.execute("SELECT pg_advisory_unlock($1)", LOCK)


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--seed-days",
        type=int,
        default=SEED_DAYS,
        help=(
            f"days of history to seed into shadow_bars15 when empty "
            f"(default {SEED_DAYS})"
        ),
    )
    parser.add_argument(
        "--outcome-limit",
        type=int,
        default=DEFAULT_OUTCOME_BATCH,
        help=(
            f"max matured outcomes to compute per tick "
            f"(default {DEFAULT_OUTCOME_BATCH})"
        ),
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=1,
        max_size=4,
        server_settings={
            "application_name": "shadow_signals",
            "search_path": "bn,public",
        },
    )
    try:
        summary = await run_shadow_signals_tick(
            pool,
            seed_days=args.seed_days,
            outcome_batch_limit=args.outcome_limit,
        )
        print(json.dumps(summary, indent=2, ensure_ascii=False))
    finally:
        await pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

"""Pre-registered offline research for cycle anchors, matching, and short replay.

Pure logic only: all market series and cycle records are supplied by the caller.
No database writes and no live trading changes.
"""

from bisect import bisect_left
from collections import Counter, deque
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from math import isclose, isfinite, log, sqrt
from random import Random
from statistics import median
from typing import Any

import numpy as np

from backend.features.hourly import HOUR, floor_hour
from backend.library.cycle_matches import FEATURES as SIX_FEATURES
from backend.library.cycle_matches import bucket_bounds, percentile
from backend.opportunities.top_watch import Episode
from backend.opportunities.top_watch import evaluate as evaluate_top_watch

MINUTE = timedelta(minutes=1)
DAY = 24 * HOUR

# Pre-registered constants (fixed before viewing results; look-ahead audited).
DATA_START = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)
GAP_START = datetime(2026, 11, 12, 9, 35, tzinfo=timezone.utc)
GAP_END = datetime(2026, 11, 14, 3, 36, tzinfo=timezone.utc)
HOLDOUT_SPLIT = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)

# Exact live-pipeline latency constants (aligned with runtime.py schedules):
# - feature_hourly writes at :12:10 -> usable when h + 1h + 13m <= t
# - cycles.run() starts at :16:00 -> cycle-dependent search starts trigger_at + 1h16m
# - minute feature row m lands ~m + 2.6m -> minute signal fills at bar m + 5m close
# - E2 fills at anchor close T + 18m (buffer past :16:00 cycles.run())
# - candidate pool requires anchor + 7d + 16m <= t
HOURLY_PUBLISH_DELAY = 13 * MINUTE
PRIMARY_ANCHOR_START_DELAY = HOUR
SIGNAL_START_DELAY = HOUR + 16 * MINUTE
MINUTE_FILL_DELAY = 5 * MINUTE
E2_FILL_DELAY = 18 * MINUTE
POOL_PUBLISH_DELAY = 16 * MINUTE

PRIMARY_PAUSE_HOURS = 3
SECONDARY_PULLBACK_PCT = 0.08
NEW_HIGH_THRESHOLD = 1.10
HORIZONS_HOURS = (72, 168)
POOL_HORIZON = 7 * DAY
POOL_MIN_SIZE = 20
MIN_SHARED_FEATURES = 4
DISTANCE_EPS = 1e-6

KNN_KS = (3, 5, 7, 10)
EXTENDED_FEATURES = (*SIX_FEATURES, "funding_bps", "basis_bps")
CYCLE_TYPES = ("squeeze", "new_money", "other")

ENTRY_SEARCH_WINDOW = 7 * DAY
E3_OI_RATIO = 0.95
E3_LS_LOOKBACK = 60 * MINUTE
HOLD_HOURS = 48
SL_PCT = 0.05
TP_PCT = 0.10
ROUND_TRIP_COST = 0.003
MIN_EXIT_COVERAGE = 0.95
F1_NEIGHBORS = 3
F1_SKIP_COUNT = 2
RANDOM_SHORT_PEERS = 10
EXCLUDED_PEER_SYMBOLS = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})

E1_LIVE_MATCH_TOLERANCE = 5 * MINUTE
E1_MIN_OVERLAP_RATE = 0.80
LATE_LIQ_THRESHOLD = 5 * MINUTE

BASE_FUNDING_INTERVAL_HOURS = 8
SENS_FUNDING_4H_HOURS = 4
SENS_FUNDING_2H_HOURS = 2
HIGH_NEG_FUNDING_BPS = -5.0

PASS_MIN_TRADES = 20
PASS_MIN_DAYS = 5
BONFERRONI_VARIANTS = 12
BONFERRONI_ALPHA = 0.05 / BONFERRONI_VARIANTS

SEED = 20261215
BOOTSTRAP_RESAMPLES = 2000
END_CLOSE_GRACE = 5 * MINUTE

ENTRY_KINDS = ("E1_top_watch", "E2_pause", "E3_chip_switch")
EXIT_KINDS = ("X1_bracket", "X2_time48h")
FILTER_KINDS = ("F0_none", "F1_library")
SPLITS = ("explore", "holdout")


@dataclass(frozen=True)
class Anchor:
    kind: str
    time: datetime
    price: float
    running_high: float
    high_hour: datetime


@dataclass(frozen=True)
class Outcome:
    horizon_hours: int
    max_further_rise: float
    new_high_10: bool
    max_fall: float
    end_return: float
    short_funding: float
    missing_settlements: int = 0
    short_funding_4h: float = 0.0
    short_funding_2h_neg: float = 0.0
    mean_funding_bps: float | None = None


@dataclass(frozen=True)
class AnchorObservation:
    cycle_id: int
    symbol: str
    start_at: datetime
    trigger_at: datetime
    anchor_kind: str
    anchor: Anchor | None
    anchor_status: str
    features: dict[str, float | None]
    cycle_type: str | None
    outcome_72h: Outcome | None
    status_72h: str
    outcome_7d: Outcome | None
    status_7d: str


@dataclass(frozen=True)
class EntrySignal:
    cycle_id: int
    symbol: str
    start_at: datetime
    trigger_at: datetime
    entry_kind: str
    signal_time: datetime
    fill_minute: datetime
    features_at_entry: dict[str, float | None]


@dataclass(frozen=True)
class TradeRecord:
    cycle_id: int
    symbol: str
    entry_kind: str
    exit_kind: str
    filter_kind: str
    split: str
    signal_time: datetime
    fill_minute: datetime
    entry_price: float
    exit_time: datetime
    exit_price: float
    exit_reason: str
    gross_return: float
    cost: float
    funding: float
    net_return: float
    pool_size: int
    small_pool: bool
    random_baseline_return: float | None = None
    funding_4h: float = 0.0
    net_return_4h: float | None = None
    funding_2h_neg: float = 0.0
    net_return_2h_neg: float | None = None
    mean_funding_bps: float | None = None


@dataclass(frozen=True)
class MatcherPrediction:
    cycle_id: int
    symbol: str
    anchor_time: datetime
    split: str
    pool_size: int
    actual_max_fall: float
    actual_new_high_10: bool
    baseline_max_fall: float
    baseline_new_high_10: float
    model_max_fall: dict[str, float | None]
    model_new_high_10: dict[str, float | None]


@dataclass(frozen=True)
class MatcherMetricRow:
    split: str
    model: str
    feature_set: str
    n: int
    mae: float | None
    baseline_mae: float | None
    mae_diff: float | None
    mae_diff_ci_low: float | None
    mae_diff_ci_high: float | None
    brier: float | None
    baseline_brier: float | None
    brier_diff: float | None
    brier_diff_ci_low: float | None
    brier_diff_ci_high: float | None


@dataclass(frozen=True)
class VariantSummary:
    entry_kind: str
    exit_kind: str
    filter_kind: str
    split: str
    n: int
    n_days: int
    mean: float | None
    mean_4h: float | None
    mean_2h_neg: float | None
    median: float | None
    win_rate: float | None
    ci_low: float | None
    ci_high: float | None
    ci80_low: float | None
    ci80_high: float | None
    excess_random_mean: float | None
    excess_ci_low: float | None
    excess_ci_high: float | None
    excess_ci80_low: float | None
    excess_ci80_high: float | None
    f1_f0_mean: float | None
    f1_f0_ci_low: float | None
    f1_f0_ci_high: float | None
    bonf_raw_ci_low: float | None
    bonf_excess_ci_low: float | None
    bonf_f1_f0_ci_low: float | None
    bonferroni_pass: bool
    share_sl: float | None
    share_tp: float | None
    share_time: float | None
    baseline_f0_mean: float | None
    baseline_random_mean: float | None
    small_pool_trades: int
    filtered_out: int
    passed: bool
    verdict: str


@dataclass(frozen=True)
class E1LiveAudit:
    overlap_start: datetime | None
    overlap_end: datetime | None
    n_live_all_market: int
    n_live: int
    n_replay: int
    n_matched: int
    precision: float | None
    recall: float | None
    ghost_share: float | None
    unreliable: bool
    return_split: dict[str, dict[str, dict[str, float | int | None]]]


@dataclass(frozen=True)
class LateLiquidationSummary:
    window_start: datetime | None
    window_end: datetime | None
    symbol_count: int
    total_events: int
    late_events: int
    late_event_share: float | None
    median_symbol_usd_late_share: float | None
    mean_symbol_usd_late_share: float | None


def finite(value: Any) -> bool:
    return value is not None and isinstance(value, (int, float)) and isfinite(value)


def positive(value: Any) -> bool:
    return finite(value) and value > 0


def _lte(left: float, right: float) -> bool:
    return left <= right or isclose(left, right, rel_tol=1e-12)


def _gte(left: float, right: float) -> bool:
    return left >= right or isclose(left, right, rel_tol=1e-12)


def split_label(at: datetime, *, split_at: datetime = HOLDOUT_SPLIT) -> str:
    return "explore" if at < split_at else "holdout"


def latest_available_hour(
    at: datetime,
    *,
    publish_delay: timedelta = HOURLY_PUBLISH_DELAY,
) -> datetime:
    """Latest feature_hourly bar open ``h`` satisfying h + 1h + 13m <= at."""
    return floor_hour(at - publish_delay) - HOUR


def touches_gap(
    start: datetime,
    end: datetime,
    *,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> bool:
    if end < start:
        return False
    return start <= gap_end and end >= gap_start


def windows_overlap(
    symbol_a: str,
    start_a: datetime,
    end_a: datetime,
    symbol_b: str,
    start_b: datetime,
    end_b: datetime,
) -> bool:
    return symbol_a == symbol_b and start_a <= end_b and start_b <= end_a


def coin_oi(row: Mapping[str, Any], *, bar_kind: str = "minute") -> float | None:
    """Open interest in coin units: oi_usd / price_close (minute) or oi_usd / close."""
    oi_usd = row.get("oi_usd")
    price = row.get("price_close") if bar_kind == "minute" else row.get("close")
    if positive(oi_usd) and positive(price):
        return float(oi_usd) / float(price)
    return None


def merge_minute_rows(
    primary_rows: Sequence[Mapping[str, Any]],
    fallback_rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Merge minute rows, deduplicated on (symbol, time) with primary priority."""
    by_key: dict[tuple[str, datetime], dict[str, Any]] = {}
    for row in fallback_rows:
        key = (str(row.get("symbol", "")), row["time"])
        by_key[key] = dict(row)
    for row in primary_rows:
        key = (str(row.get("symbol", "")), row["time"])
        by_key[key] = dict(row)
    return sorted(
        by_key.values(),
        key=lambda item: (item["time"], str(item.get("symbol", ""))),
    )


def find_primary_anchor(
    hourly_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
    trigger_at: datetime,
    *,
    max_close: datetime | None = None,
    pause_hours: int = PRIMARY_PAUSE_HOURS,
) -> Anchor | None:
    """First hour close T >= trigger_at + 1h where high was >= 3 closed hours ago.

    Hourly bar ``h`` covers ``[h, h + 1h)`` and closes at ``T = h + 1h``.
    Live ``cycles.run()`` publishes the cycle at ``T + 16m``; E2 fills at
    ``T + 18m``.
    """
    running_high: float | None = None
    high_hour: datetime | None = None
    required = pause_hours * HOUR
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
                kind="primary",
                time=close_time,
                price=float(bar["close"]),
                running_high=running_high,
                high_hour=high_hour,
            )
    return None


def find_secondary_anchor(
    minute_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
    trigger_at: datetime,
    *,
    max_time: datetime | None = None,
    pullback_pct: float = SECONDARY_PULLBACK_PCT,
) -> Anchor | None:
    """First minute >= trigger_at + 1h16m with close <= (1 - pullback_pct) * high."""
    running_high: float | None = None
    high_time: datetime | None = None
    keep_ratio = 1.0 - pullback_pct
    search_start = trigger_at + SIGNAL_START_DELAY
    for bar in sorted(minute_bars, key=lambda row: row["time"]):
        stamp = bar["time"]
        if stamp < start_at:
            continue
        if max_time is not None and stamp > max_time:
            break
        high = bar.get("price_high")
        if positive(high) and (running_high is None or high > running_high):
            running_high = float(high)
            high_time = stamp
        close = bar.get("price_close")
        if (
            stamp >= search_start
            and running_high is not None
            and high_time is not None
            and positive(close)
            and _lte(float(close), running_high * keep_ratio)
        ):
            return Anchor(
                kind="secondary",
                time=stamp,
                price=float(close),
                running_high=running_high,
                high_hour=floor_hour(high_time),
            )
    return None


def _pre_volume_per_hour(
    pre_hourly_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
) -> float | None:
    lo = start_at - 7 * DAY
    vol_sum = 0.0
    minute_sum = 0.0
    for bar in pre_hourly_bars:
        hour = bar["hour"]
        if not (lo <= hour < start_at):
            continue
        vol = bar.get("volume_usd")
        mins = bar.get("minutes", 60)
        if finite(vol) and positive(mins):
            vol_sum += float(vol)
            minute_sum += float(mins)
    if minute_sum <= 0:
        return None
    return vol_sum * 60.0 / minute_sum


def _weighted_average(pairs: Sequence[tuple[float, float]]) -> float | None:
    num = 0.0
    den = 0.0
    for value, weight in pairs:
        if finite(value) and positive(weight):
            num += value * weight
            den += weight
    return num / den if den > 0 else None


def compute_features_at(
    *,
    start_at: datetime,
    start_price: float | None,
    at: datetime,
    running_high: float | None,
    high_hour: datetime | None,
    pre_hourly_bars: Sequence[Mapping[str, Any]],
    window_bars: Sequence[Mapping[str, Any]],
    bar_kind: str = "minute",
    inclusive: bool = True,
) -> dict[str, float | None]:
    """Compute causal features over start_at .. at using strictly no rows after at.

    OI change is computed in coin units (oi_usd / price_close for minute rows,
    oi_usd / close for hourly rows) so price appreciation does not inflate OI.
    """
    if bar_kind not in ("minute", "hourly"):
        raise ValueError(f"Unsupported bar_kind: {bar_kind}")

    time_key = "time" if bar_kind == "minute" else "hour"
    filtered = []
    for bar in sorted(window_bars, key=lambda row: row[time_key]):
        stamp = bar[time_key]
        if stamp < start_at:
            continue
        if bar_kind == "hourly":
            # Hourly bar h closes at h + 1h; available at `at` iff h + 1h <= at.
            if stamp + HOUR > at:
                break
        else:
            if inclusive:
                if stamp > at:
                    break
            else:
                if stamp >= at:
                    break
        filtered.append(bar)

    rise_pct = (
        (float(running_high) / float(start_price) - 1.0) * 100.0
        if positive(running_high) and positive(start_price)
        else None
    )
    hours_up = (
        (high_hour - start_at).total_seconds() / 3600.0
        if high_hour is not None
        else None
    )

    vol_sum = 0.0
    vol_minutes = 0.0
    oi_values: list[float] = []
    retail_values: list[float] = []
    short_liq = 0.0
    long_liq = 0.0
    funding_pairs: list[tuple[float, float]] = []
    basis_pairs: list[tuple[float, float]] = []

    retail_key = "account_ls_ratio" if bar_kind == "minute" else "account_ls_last"
    funding_key = "funding_rate" if bar_kind == "minute" else "funding_avg"
    basis_key = "basis_mark_index_bps" if bar_kind == "minute" else "basis_avg"

    for bar in filtered:
        mins = 1.0 if bar_kind == "minute" else bar.get("minutes", 60)
        vol = bar.get("volume_usd")
        if finite(vol) and positive(mins):
            vol_sum += float(vol)
            vol_minutes += float(mins)

        c_oi = coin_oi(bar, bar_kind=bar_kind)
        if c_oi is not None:
            oi_values.append(c_oi)

        retail = bar.get(retail_key)
        if finite(retail):
            retail_values.append(float(retail))

        s_liq = bar.get("short_liq_usd")
        if finite(s_liq) and s_liq >= 0:
            short_liq += float(s_liq)
        l_liq = bar.get("long_liq_usd")
        if finite(l_liq) and l_liq >= 0:
            long_liq += float(l_liq)

        fund = bar.get(funding_key)
        f_weight = 1.0 if bar_kind == "minute" else bar.get("funding_minutes", 60)
        if finite(fund) and positive(f_weight):
            funding_pairs.append((float(fund) * 10000.0, float(f_weight)))

        basis = bar.get(basis_key)
        b_weight = 1.0 if bar_kind == "minute" else bar.get("basis_minutes", 60)
        if finite(basis) and positive(b_weight):
            basis_pairs.append((float(basis), float(b_weight)))

    pre_vph = _pre_volume_per_hour(pre_hourly_bars, start_at)
    win_vph = vol_sum * 60.0 / vol_minutes if vol_minutes > 0 else None
    volume_x_pre = (
        win_vph / pre_vph if win_vph is not None and positive(pre_vph) else None
    )

    oi_change_pct = (
        (oi_values[-1] / oi_values[0] - 1.0) * 100.0
        if oi_values and oi_values[0] > 0
        else None
    )
    retail_start = retail_values[0] if retail_values else None
    retail_end = retail_values[-1] if retail_values else None
    retail_change = (
        retail_end / retail_start - 1.0
        if retail_end is not None and retail_start is not None and retail_start > 0
        else None
    )
    liq_log_ratio = (
        log(short_liq + 1.0) - log(long_liq + 1.0)
        if filtered and min(short_liq, long_liq) >= 0
        else None
    )

    return {
        "rise_pct": rise_pct if finite(rise_pct) else None,
        "hours_up": hours_up if finite(hours_up) else None,
        "volume_x_pre": volume_x_pre if finite(volume_x_pre) else None,
        "oi_change_pct": oi_change_pct if finite(oi_change_pct) else None,
        "retail_change": retail_change if finite(retail_change) else None,
        "liquidation_log_ratio": liq_log_ratio if finite(liq_log_ratio) else None,
        "funding_bps": _weighted_average(funding_pairs),
        "basis_bps": _weighted_average(basis_pairs),
        "retail_start": retail_start,
        "retail_end": retail_end,
        "short_liq_usd": short_liq if filtered else None,
        "long_liq_usd": long_liq if filtered else None,
    }


def classify_cycle_type(feature_map: Mapping[str, float | None]) -> str:
    """Apply CYCLE_TYPE_SQL thresholds to features computed at the anchor."""
    retail_start = feature_map.get("retail_start")
    retail_end = feature_map.get("retail_end")
    short_liq = feature_map.get("short_liq_usd")
    long_liq = feature_map.get("long_liq_usd")
    oi_change = feature_map.get("oi_change_pct")
    if (
        finite(retail_start)
        and finite(retail_end)
        and retail_end < retail_start
        and finite(short_liq)
        and finite(long_liq)
        and short_liq > long_liq
    ):
        return "squeeze"
    if finite(oi_change) and oi_change >= 20.0:
        return "new_money"
    return "other"


def settlement_times(
    start: datetime,
    end: datetime,
    *,
    interval_hours: int = BASE_FUNDING_INTERVAL_HOURS,
) -> list[datetime]:
    """Return UTC settlements every interval_hours strictly in (start, end]."""
    if interval_hours <= 0 or 24 % interval_hours != 0:
        raise ValueError("interval_hours must divide 24")
    start_utc = start.astimezone(timezone.utc)
    end_utc = end.astimezone(timezone.utc)
    if end_utc <= start_utc:
        return []
    day_start = start_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    first_hour = ((start_utc.hour // interval_hours) + 1) * interval_hours
    cursor = day_start + timedelta(hours=first_hour)
    out: list[datetime] = []
    step = interval_hours * HOUR
    while cursor <= end_utc:
        out.append(cursor)
        cursor += step
    return out


def mean_funding_bps(
    start: datetime,
    end: datetime,
    minute_bars: Sequence[Mapping[str, Any]] = (),
    hourly_bars: Sequence[Mapping[str, Any]] = (),
) -> float | None:
    """Mean funding rate in bps over [start, end] (minutes, hourly fallback)."""
    minute_rates = [
        float(row["funding_rate"])
        for row in minute_bars
        if start <= row["time"] <= end and finite(row.get("funding_rate"))
    ]
    if minute_rates:
        return float(sum(minute_rates) / len(minute_rates) * 10000.0)
    lo_h = floor_hour(start)
    hi_h = floor_hour(end)
    hourly_rates = []
    for row in hourly_bars:
        if not (lo_h <= row["hour"] <= hi_h):
            continue
        rate = row.get("funding_avg")
        if not finite(rate):
            rate = row.get("funding_last")
        if finite(rate):
            hourly_rates.append(float(rate))
    if hourly_rates:
        return float(sum(hourly_rates) / len(hourly_rates) * 10000.0)
    return None


def sum_short_funding(
    start: datetime,
    end: datetime,
    minute_bars: Sequence[Mapping[str, Any]] = (),
    hourly_bars: Sequence[Mapping[str, Any]] = (),
    *,
    interval_hours: int = BASE_FUNDING_INTERVAL_HOURS,
) -> tuple[float, int]:
    """Sum funding_rate at UTC settlements every interval_hours in (start, end].

    Shorts receive positive funding and pay negative funding.
    """
    settlements = settlement_times(start, end, interval_hours=interval_hours)
    if not settlements:
        return 0.0, 0

    minute_funding: dict[datetime, float] = {}
    for row in minute_bars:
        rate = row.get("funding_rate")
        if finite(rate):
            minute_funding[row["time"]] = float(rate)

    hourly_funding: dict[datetime, float] = {}
    for row in hourly_bars:
        rate = row.get("funding_last")
        if not finite(rate):
            rate = row.get("funding_avg")
        if finite(rate):
            hourly_funding[row["hour"]] = float(rate)

    total = 0.0
    missing = 0
    for settle in settlements:
        found: float | None = None
        for offset in range(6):
            probe = settle - offset * MINUTE
            if probe in minute_funding:
                found = minute_funding[probe]
                break
        if found is None:
            for probe in (settle - HOUR, settle):
                if probe in hourly_funding:
                    found = hourly_funding[probe]
                    break
        if found is None:
            missing += 1
        else:
            total += found
    return total, missing


def compute_funding_variants(
    start: datetime,
    end: datetime,
    minute_bars: Sequence[Mapping[str, Any]] = (),
    hourly_bars: Sequence[Mapping[str, Any]] = (),
) -> tuple[float, int, float, float, float | None]:
    """Return (funding_8h, missing_8h, funding_4h, funding_2h_neg, mean_bps)."""
    f_8h, missing_8h = sum_short_funding(
        start,
        end,
        minute_bars=minute_bars,
        hourly_bars=hourly_bars,
        interval_hours=BASE_FUNDING_INTERVAL_HOURS,
    )
    f_4h, _ = sum_short_funding(
        start,
        end,
        minute_bars=minute_bars,
        hourly_bars=hourly_bars,
        interval_hours=SENS_FUNDING_4H_HOURS,
    )
    mean_bps = mean_funding_bps(
        start, end, minute_bars=minute_bars, hourly_bars=hourly_bars
    )
    if mean_bps is not None and mean_bps < HIGH_NEG_FUNDING_BPS:
        f_2h_neg, _ = sum_short_funding(
            start,
            end,
            minute_bars=minute_bars,
            hourly_bars=hourly_bars,
            interval_hours=SENS_FUNDING_2H_HOURS,
        )
    else:
        f_2h_neg = f_8h
    return f_8h, missing_8h, f_4h, f_2h_neg, mean_bps


def compute_outcome(
    *,
    anchor_time: datetime,
    anchor_price: float,
    running_high: float,
    horizon_hours: int,
    bars: Sequence[Mapping[str, Any]],
    bar_kind: str = "minute",
    inclusive_start: bool = True,
    minute_bars_for_funding: Sequence[Mapping[str, Any]] | None = None,
    hourly_bars_for_funding: Sequence[Mapping[str, Any]] = (),
    data_end: datetime | None = None,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> tuple[Outcome | None, str]:
    """Compute fixed-horizon outcome after anchor price P at anchor_time."""
    if not positive(anchor_price) or not positive(running_high):
        return None, "invalid_anchor"
    horizon_end = anchor_time + horizon_hours * HOUR
    if touches_gap(anchor_time, horizon_end, gap_start=gap_start, gap_end=gap_end):
        return None, "gap_skipped"
    if data_end is not None and horizon_end > data_end:
        return None, "censored"

    if bar_kind == "hourly":
        window = [
            bar
            for bar in sorted(bars, key=lambda row: row["hour"])
            if anchor_time <= bar["hour"] < horizon_end
        ]
        expected_last = horizon_end - HOUR
        highs = [float(b["high"]) for b in window if positive(b.get("high"))]
        lows = [float(b["low"]) for b in window if positive(b.get("low"))]
        close_candidates = [
            float(b["close"])
            for b in window
            if b["hour"] == expected_last and positive(b.get("close"))
        ]
        end_close = close_candidates[-1] if close_candidates else None
    elif bar_kind == "minute":
        if inclusive_start:
            window = [
                bar
                for bar in sorted(bars, key=lambda row: row["time"])
                if anchor_time <= bar["time"] < horizon_end
            ]
            target_last = horizon_end - MINUTE
        else:
            window = [
                bar
                for bar in sorted(bars, key=lambda row: row["time"])
                if anchor_time < bar["time"] <= horizon_end
            ]
            target_last = horizon_end
        highs = [
            float(b["price_high"]) for b in window if positive(b.get("price_high"))
        ]
        lows = [float(b["price_low"]) for b in window if positive(b.get("price_low"))]
        end_close = None
        for bar in reversed(window):
            if bar["time"] < target_last - END_CLOSE_GRACE:
                break
            if bar["time"] <= target_last and positive(bar.get("price_close")):
                end_close = float(bar["price_close"])
                break
    else:
        raise ValueError(f"Unsupported bar_kind: {bar_kind}")

    if not highs or not lows or end_close is None:
        return None, "censored"

    max_high = max(highs)
    min_low = min(lows)
    fund_minutes = (
        bars
        if (bar_kind == "minute" and minute_bars_for_funding is None)
        else (minute_bars_for_funding or ())
    )
    fund_hours = (
        bars
        if (bar_kind == "hourly" and not hourly_bars_for_funding)
        else hourly_bars_for_funding
    )
    f_8h, missing, f_4h, f_2h_neg, mean_bps = compute_funding_variants(
        anchor_time,
        horizon_end,
        minute_bars=fund_minutes,
        hourly_bars=fund_hours,
    )
    return (
        Outcome(
            horizon_hours=horizon_hours,
            max_further_rise=max_high / anchor_price - 1.0,
            new_high_10=_gte(max_high, NEW_HIGH_THRESHOLD * running_high),
            max_fall=min_low / anchor_price - 1.0,
            end_return=end_close / anchor_price - 1.0,
            short_funding=f_8h,
            missing_settlements=missing,
            short_funding_4h=f_4h,
            short_funding_2h_neg=f_2h_neg,
            mean_funding_bps=mean_bps,
        ),
        "ok",
    )


def evaluate_cycle_anchors(
    cycle: Mapping[str, Any],
    hourly_bars: Sequence[Mapping[str, Any]],
    minute_bars: Sequence[Mapping[str, Any]],
    *,
    data_end: datetime | None = None,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> tuple[AnchorObservation, AnchorObservation]:
    """Compute primary and secondary anchor observations for one cycle."""
    cycle_id = int(cycle["id"])
    symbol = str(cycle["symbol"])
    start_at = cycle["start_at"]
    start_price = cycle.get("start_price")
    trigger_at = cycle["trigger_at"]

    # Primary anchor (hourly)
    primary = find_primary_anchor(hourly_bars, start_at, trigger_at)
    if primary is None:
        p_status = (
            "gap_skipped"
            if touches_gap(start_at, trigger_at, gap_start=gap_start, gap_end=gap_end)
            else "never_reached"
        )
        primary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="primary",
            anchor=None,
            anchor_status=p_status,
            features={},
            cycle_type=None,
            outcome_72h=None,
            status_72h="no_anchor",
            outcome_7d=None,
            status_7d="no_anchor",
        )
    elif touches_gap(start_at, primary.time, gap_start=gap_start, gap_end=gap_end):
        primary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="primary",
            anchor=primary,
            anchor_status="gap_skipped",
            features={},
            cycle_type=None,
            outcome_72h=None,
            status_72h="gap_skipped",
            outcome_7d=None,
            status_7d="gap_skipped",
        )
    else:
        use_minutes = any(start_at <= row["time"] < primary.time for row in minute_bars)
        p_features = compute_features_at(
            start_at=start_at,
            start_price=start_price,
            at=primary.time,
            running_high=primary.running_high,
            high_hour=primary.high_hour,
            pre_hourly_bars=hourly_bars,
            window_bars=minute_bars if use_minutes else hourly_bars,
            bar_kind="minute" if use_minutes else "hourly",
            inclusive=False,
        )
        p_out_72h, p_st_72h = compute_outcome(
            anchor_time=primary.time,
            anchor_price=primary.price,
            running_high=primary.running_high,
            horizon_hours=72,
            bars=hourly_bars,
            bar_kind="hourly",
            minute_bars_for_funding=minute_bars,
            hourly_bars_for_funding=hourly_bars,
            data_end=data_end,
            gap_start=gap_start,
            gap_end=gap_end,
        )
        p_out_7d, p_st_7d = compute_outcome(
            anchor_time=primary.time,
            anchor_price=primary.price,
            running_high=primary.running_high,
            horizon_hours=168,
            bars=hourly_bars,
            bar_kind="hourly",
            minute_bars_for_funding=minute_bars,
            hourly_bars_for_funding=hourly_bars,
            data_end=data_end,
            gap_start=gap_start,
            gap_end=gap_end,
        )
        primary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="primary",
            anchor=primary,
            anchor_status="ok",
            features=p_features,
            cycle_type=classify_cycle_type(p_features),
            outcome_72h=p_out_72h,
            status_72h=p_st_72h,
            outcome_7d=p_out_7d,
            status_7d=p_st_7d,
        )

    # Secondary anchor (-8% on minutes, searched from trigger_at + 1h16m)
    secondary = find_secondary_anchor(minute_bars, start_at, trigger_at)
    if secondary is None:
        s_status = (
            "gap_skipped"
            if touches_gap(start_at, trigger_at, gap_start=gap_start, gap_end=gap_end)
            else "never_reached"
        )
        secondary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="secondary",
            anchor=None,
            anchor_status=s_status,
            features={},
            cycle_type=None,
            outcome_72h=None,
            status_72h="no_anchor",
            outcome_7d=None,
            status_7d="no_anchor",
        )
    elif touches_gap(start_at, secondary.time, gap_start=gap_start, gap_end=gap_end):
        secondary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="secondary",
            anchor=secondary,
            anchor_status="gap_skipped",
            features={},
            cycle_type=None,
            outcome_72h=None,
            status_72h="gap_skipped",
            outcome_7d=None,
            status_7d="gap_skipped",
        )
    else:
        s_features = compute_features_at(
            start_at=start_at,
            start_price=start_price,
            at=secondary.time,
            running_high=secondary.running_high,
            high_hour=secondary.high_hour,
            pre_hourly_bars=hourly_bars,
            window_bars=minute_bars,
            bar_kind="minute",
            inclusive=True,
        )
        s_out_72h, s_st_72h = compute_outcome(
            anchor_time=secondary.time,
            anchor_price=secondary.price,
            running_high=secondary.running_high,
            horizon_hours=72,
            bars=minute_bars,
            bar_kind="minute",
            inclusive_start=False,
            minute_bars_for_funding=minute_bars,
            hourly_bars_for_funding=hourly_bars,
            data_end=data_end,
            gap_start=gap_start,
            gap_end=gap_end,
        )
        s_out_7d, s_st_7d = compute_outcome(
            anchor_time=secondary.time,
            anchor_price=secondary.price,
            running_high=secondary.running_high,
            horizon_hours=168,
            bars=minute_bars,
            bar_kind="minute",
            inclusive_start=False,
            minute_bars_for_funding=minute_bars,
            hourly_bars_for_funding=hourly_bars,
            data_end=data_end,
            gap_start=gap_start,
            gap_end=gap_end,
        )
        secondary_obs = AnchorObservation(
            cycle_id=cycle_id,
            symbol=symbol,
            start_at=start_at,
            trigger_at=trigger_at,
            anchor_kind="secondary",
            anchor=secondary,
            anchor_status="ok",
            features=s_features,
            cycle_type=classify_cycle_type(s_features),
            outcome_72h=s_out_72h,
            status_72h=s_st_72h,
            outcome_7d=s_out_7d,
            status_7d=s_st_7d,
        )

    return primary_obs, secondary_obs


def _quantiles(values: Sequence[float]) -> tuple[float | None, ...]:
    if not values:
        return None, None, None
    p25, p50, p75 = np.percentile(np.asarray(values, dtype=float), [25, 50, 75])
    return float(p50), float(p25), float(p75)


def summarize_part_a(
    observations: Sequence[AnchorObservation],
    *,
    split_at: datetime = HOLDOUT_SPLIT,
) -> dict[str, Any]:
    """Aggregate Part A library stats overall, by split, by horizon, and by type."""
    counts: dict[str, dict[str, int]] = {}
    rows: list[dict[str, Any]] = []

    for anchor_kind in ("primary", "secondary"):
        subset = [obs for obs in observations if obs.anchor_kind == anchor_kind]
        counts[anchor_kind] = {
            "total": len(subset),
            "reached": sum(obs.anchor_status == "ok" for obs in subset),
            "never_reached": sum(
                obs.anchor_status == "never_reached" for obs in subset
            ),
            "anchor_gap_skipped": sum(
                obs.anchor_status == "gap_skipped" for obs in subset
            ),
            "n_72h": sum(obs.status_72h == "ok" for obs in subset),
            "gap_skipped_72h": sum(obs.status_72h == "gap_skipped" for obs in subset),
            "censored_72h": sum(obs.status_72h == "censored" for obs in subset),
            "n_7d": sum(obs.status_7d == "ok" for obs in subset),
            "gap_skipped_7d": sum(obs.status_7d == "gap_skipped" for obs in subset),
            "censored_7d": sum(obs.status_7d == "censored" for obs in subset),
        }
        valid_anchors = [
            obs for obs in subset if obs.anchor_status == "ok" and obs.anchor
        ]
        for split_name in ("all", "explore", "holdout"):
            split_obs = (
                valid_anchors
                if split_name == "all"
                else [
                    obs
                    for obs in valid_anchors
                    if split_label(obs.anchor.time, split_at=split_at) == split_name
                ]
            )
            for horizon_hours, field_name in ((72, "outcome_72h"), (168, "outcome_7d")):
                with_outcome = [
                    obs for obs in split_obs if getattr(obs, field_name) is not None
                ]
                for group in ("all", *CYCLE_TYPES):
                    group_obs = (
                        with_outcome
                        if group == "all"
                        else [obs for obs in with_outcome if obs.cycle_type == group]
                    )
                    outcomes = [getattr(obs, field_name) for obs in group_obs]
                    mfr_med, mfr_p25, mfr_p75 = _quantiles(
                        [o.max_further_rise for o in outcomes]
                    )
                    mf_med, mf_p25, mf_p75 = _quantiles([o.max_fall for o in outcomes])
                    er_med, er_p25, er_p75 = _quantiles(
                        [o.end_return for o in outcomes]
                    )
                    sf_med, sf_p25, sf_p75 = _quantiles(
                        [o.short_funding for o in outcomes]
                    )
                    sf4_med, _, _ = _quantiles([o.short_funding_4h for o in outcomes])
                    sf2_med, _, _ = _quantiles(
                        [o.short_funding_2h_neg for o in outcomes]
                    )
                    nh10_rate = (
                        sum(1 for o in outcomes if o.new_high_10) / len(outcomes)
                        if outcomes
                        else None
                    )
                    rows.append(
                        {
                            "anchor_kind": anchor_kind,
                            "split": split_name,
                            "horizon_hours": horizon_hours,
                            "cycle_type": group,
                            "n": len(outcomes),
                            "max_further_rise_median": mfr_med,
                            "max_further_rise_p25": mfr_p25,
                            "max_further_rise_p75": mfr_p75,
                            "new_high_10_rate": nh10_rate,
                            "max_fall_median": mf_med,
                            "max_fall_p25": mf_p25,
                            "max_fall_p75": mf_p75,
                            "end_return_median": er_med,
                            "end_return_p25": er_p25,
                            "end_return_p75": er_p75,
                            "short_funding_median": sf_med,
                            "short_funding_p25": sf_p25,
                            "short_funding_p75": sf_p75,
                            "short_funding_4h_median": sf4_med,
                            "short_funding_2h_neg_median": sf2_med,
                        }
                    )
    return {"counts": counts, "rows": rows}


def candidate_pool(
    *,
    target_cycle_id: int,
    target_symbol: str,
    target_start_at: datetime,
    at: datetime,
    primary_observations: Sequence[AnchorObservation],
    publish_delay: timedelta = POOL_PUBLISH_DELAY,
) -> list[AnchorObservation]:
    """Pool at time t: primary anchor + 7d + 16m <= t, valid 7d outcome, no overlap."""
    pool: list[AnchorObservation] = []
    for cand in primary_observations:
        if (
            cand.anchor_kind != "primary"
            or cand.anchor_status != "ok"
            or cand.anchor is None
            or cand.outcome_7d is None
            or cand.cycle_id == target_cycle_id
        ):
            continue
        cand_end = cand.anchor.time + POOL_HORIZON
        if cand_end + publish_delay > at:
            continue
        if windows_overlap(
            target_symbol,
            target_start_at,
            at,
            cand.symbol,
            cand.start_at,
            cand_end,
        ):
            continue
        pool.append(cand)
    return pool


def _feature_distributions(
    pool: Sequence[AnchorObservation],
    feature_names: Sequence[str],
) -> dict[str, list[float]]:
    return {
        name: sorted(
            float(obs.features[name]) for obs in pool if finite(obs.features.get(name))
        )
        for name in feature_names
    }


def _feature_ranks(
    vector: Mapping[str, float | None],
    distributions: Mapping[str, Sequence[float]],
    feature_names: Sequence[str],
) -> tuple[float | None, ...]:
    return tuple(
        percentile(vector.get(name), distributions[name]) for name in feature_names
    )


def rank_neighbors(
    target_features: Mapping[str, float | None],
    pool: Sequence[AnchorObservation],
    feature_names: Sequence[str] = SIX_FEATURES,
    *,
    min_shared: int = MIN_SHARED_FEATURES,
) -> list[tuple[float, AnchorObservation]]:
    """Rank pool cycles by percentile-rank RMS distance (same formula as live)."""
    distributions = _feature_distributions(pool, feature_names)
    ref = _feature_ranks(target_features, distributions, feature_names)
    ranked: list[tuple[float, int, AnchorObservation]] = []
    for cand in pool:
        coords = _feature_ranks(cand.features, distributions, feature_names)
        shared = [
            (a - b) ** 2
            for a, b in zip(ref, coords, strict=True)
            if a is not None and b is not None
        ]
        if len(shared) >= min_shared:
            dist = sqrt(sum(shared) / len(shared))
            ranked.append((dist, cand.cycle_id, cand))
    ranked.sort(key=lambda item: (item[0], item[1]))
    return [(dist, cand) for dist, _, cand in ranked]


def _predict_from_neighbors(
    neighbors: Sequence[tuple[float, AnchorObservation]],
    *,
    k: int,
    weighted: bool = False,
) -> tuple[float | None, float | None]:
    chosen = neighbors[:k]
    if not chosen:
        return None, None
    falls = [cand.outcome_7d.max_fall for _, cand in chosen]
    nh10s = [1.0 if cand.outcome_7d.new_high_10 else 0.0 for _, cand in chosen]
    if not weighted:
        return float(median(falls)), float(sum(nh10s) / len(nh10s))
    weights = [1.0 / (dist + DISTANCE_EPS) for dist, _ in chosen]
    total_w = sum(weights)
    pred_fall = sum(w * val for w, val in zip(weights, falls, strict=True)) / total_w
    pred_nh10 = sum(w * val for w, val in zip(weights, nh10s, strict=True)) / total_w
    return float(pred_fall), float(pred_nh10)


def bootstrap_mean_ci(
    values: Sequence[float],
    *,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
) -> tuple[float, float] | None:
    arr = np.asarray(values, dtype=float)
    if arr.size == 0:
        return None
    rng = np.random.default_rng(seed)
    indices = rng.integers(0, arr.size, size=(n_resamples, arr.size))
    means = arr[indices].mean(axis=1)
    lo, hi = np.percentile(means, [2.5, 97.5])
    return float(lo), float(hi)


def cluster_bootstrap_quantiles(
    day_values: Sequence[tuple[date, float]],
    percentiles: Sequence[float],
    *,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
) -> list[float] | None:
    """UTC-day cluster bootstrap: resample whole days, then pool all trades."""
    if not day_values:
        return None
    grouped: dict[date, list[float]] = {}
    for day, val in day_values:
        grouped.setdefault(day, []).append(float(val))
    days = sorted(grouped)
    sums = np.asarray([sum(grouped[d]) for d in days], dtype=float)
    counts = np.asarray([len(grouped[d]) for d in days], dtype=float)
    n_days = len(days)
    rng = np.random.default_rng(seed)
    indices = rng.integers(0, n_days, size=(n_resamples, n_days))
    pooled_means = sums[indices].sum(axis=1) / counts[indices].sum(axis=1)
    qs = np.percentile(pooled_means, percentiles)
    return [float(val) for val in qs]


def paired_f1_f0_cluster_quantiles(
    f0_day_values: Sequence[tuple[date, float]],
    f1_day_values: Sequence[tuple[date, float]],
    percentiles: Sequence[float],
    *,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
) -> list[float] | None:
    """Paired UTC-day cluster bootstrap of mean(F1) - mean(F0) over F0 days."""
    if not f0_day_values or not f1_day_values:
        return None
    g0: dict[date, list[float]] = {}
    for day, val in f0_day_values:
        g0.setdefault(day, []).append(float(val))
    g1: dict[date, list[float]] = {}
    for day, val in f1_day_values:
        g1.setdefault(day, []).append(float(val))
    days = sorted(g0)
    s0 = np.asarray([sum(g0[d]) for d in days], dtype=float)
    c0 = np.asarray([len(g0[d]) for d in days], dtype=float)
    s1 = np.asarray([sum(g1.get(d, ())) for d in days], dtype=float)
    c1 = np.asarray([len(g1.get(d, ())) for d in days], dtype=float)
    n_days = len(days)
    rng = np.random.default_rng(seed)
    indices = rng.integers(0, n_days, size=(n_resamples, n_days))
    c1_sum = c1[indices].sum(axis=1)
    valid = c1_sum > 0
    if not np.any(valid):
        return None
    valid_idx = indices[valid]
    f1_means = s1[valid_idx].sum(axis=1) / c1_sum[valid]
    f0_means = s0[valid_idx].sum(axis=1) / c0[valid_idx].sum(axis=1)
    diffs = f1_means - f0_means
    qs = np.percentile(diffs, percentiles)
    return [float(val) for val in qs]


def matcher_model_specs() -> list[tuple[str, str, int, bool]]:
    specs: list[tuple[str, str, int, bool]] = []
    for feat_label in ("six", "extended"):
        for k in KNN_KS:
            specs.append((f"{feat_label}_k{k}", feat_label, k, False))
        specs.append((f"{feat_label}_k7_weighted", feat_label, 7, True))
    return specs


def evaluate_part_b(
    primary_observations: Sequence[AnchorObservation],
    *,
    split_at: datetime = HOLDOUT_SPLIT,
    min_pool: int = POOL_MIN_SIZE,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
) -> dict[str, Any]:
    """Evaluate Part B causal kNN matcher vs rise-bucket baseline."""
    eligible = [
        obs
        for obs in primary_observations
        if obs.anchor_kind == "primary"
        and obs.anchor_status == "ok"
        and obs.anchor is not None
        and obs.outcome_7d is not None
    ]
    eligible.sort(key=lambda obs: (obs.anchor.time, obs.cycle_id))

    predictions: list[MatcherPrediction] = []
    skipped_small_pool = 0
    skipped_no_rise = 0
    specs = matcher_model_specs()

    for obs in eligible:
        pool = candidate_pool(
            target_cycle_id=obs.cycle_id,
            target_symbol=obs.symbol,
            target_start_at=obs.start_at,
            at=obs.anchor.time + POOL_PUBLISH_DELAY,
            primary_observations=eligible,
        )
        if len(pool) < min_pool:
            skipped_small_pool += 1
            continue
        rise_pct = obs.features.get("rise_pct")
        if not finite(rise_pct):
            skipped_no_rise += 1
            continue

        bucket_label = bucket_bounds(float(rise_pct))[0]
        bucket_pool = [
            cand
            for cand in pool
            if finite(cand.features.get("rise_pct"))
            and bucket_bounds(float(cand.features["rise_pct"]))[0] == bucket_label
        ]
        ref_pool = bucket_pool if bucket_pool else pool
        base_fall = float(median(cand.outcome_7d.max_fall for cand in ref_pool))
        base_nh10 = float(
            sum(1.0 for cand in ref_pool if cand.outcome_7d.new_high_10) / len(ref_pool)
        )

        ranked_by_set = {
            "six": rank_neighbors(obs.features, pool, SIX_FEATURES),
            "extended": rank_neighbors(obs.features, pool, EXTENDED_FEATURES),
        }
        model_fall: dict[str, float | None] = {}
        model_nh10: dict[str, float | None] = {}
        for name, feat_label, k, weighted in specs:
            pf, pn = _predict_from_neighbors(
                ranked_by_set[feat_label], k=k, weighted=weighted
            )
            model_fall[name] = pf
            model_nh10[name] = pn

        predictions.append(
            MatcherPrediction(
                cycle_id=obs.cycle_id,
                symbol=obs.symbol,
                anchor_time=obs.anchor.time,
                split=split_label(obs.anchor.time, split_at=split_at),
                pool_size=len(pool),
                actual_max_fall=obs.outcome_7d.max_fall,
                actual_new_high_10=obs.outcome_7d.new_high_10,
                baseline_max_fall=base_fall,
                baseline_new_high_10=base_nh10,
                model_max_fall=model_fall,
                model_new_high_10=model_nh10,
            )
        )

    metrics: list[MatcherMetricRow] = []
    for split_name in ("all", *SPLITS):
        subset = (
            predictions
            if split_name == "all"
            else [p for p in predictions if p.split == split_name]
        )
        for name, feat_label, _k, _weighted in specs:
            paired_fall = [
                (
                    abs(p.model_max_fall[name] - p.actual_max_fall),
                    abs(p.baseline_max_fall - p.actual_max_fall),
                )
                for p in subset
                if p.model_max_fall.get(name) is not None
            ]
            paired_nh10 = [
                (
                    (p.model_new_high_10[name] - (1.0 if p.actual_new_high_10 else 0.0))
                    ** 2,
                    (p.baseline_new_high_10 - (1.0 if p.actual_new_high_10 else 0.0))
                    ** 2,
                )
                for p in subset
                if p.model_new_high_10.get(name) is not None
            ]
            if paired_fall:
                m_ae = [pair[0] for pair in paired_fall]
                b_ae = [pair[1] for pair in paired_fall]
                diff_ae = [m - b for m, b in paired_fall]
                mae = float(sum(m_ae) / len(m_ae))
                base_mae = float(sum(b_ae) / len(b_ae))
                mae_diff = float(sum(diff_ae) / len(diff_ae))
                mae_ci = bootstrap_mean_ci(diff_ae, n_resamples=n_resamples, seed=seed)
            else:
                mae = base_mae = mae_diff = None
                mae_ci = None

            if paired_nh10:
                m_bs = [pair[0] for pair in paired_nh10]
                b_bs = [pair[1] for pair in paired_nh10]
                diff_bs = [m - b for m, b in paired_nh10]
                brier = float(sum(m_bs) / len(m_bs))
                base_brier = float(sum(b_bs) / len(b_bs))
                brier_diff = float(sum(diff_bs) / len(diff_bs))
                brier_ci = bootstrap_mean_ci(
                    diff_bs, n_resamples=n_resamples, seed=seed
                )
            else:
                brier = base_brier = brier_diff = None
                brier_ci = None

            metrics.append(
                MatcherMetricRow(
                    split=split_name,
                    model=name,
                    feature_set=feat_label,
                    n=len(paired_fall),
                    mae=mae,
                    baseline_mae=base_mae,
                    mae_diff=mae_diff,
                    mae_diff_ci_low=mae_ci[0] if mae_ci else None,
                    mae_diff_ci_high=mae_ci[1] if mae_ci else None,
                    brier=brier,
                    baseline_brier=base_brier,
                    brier_diff=brier_diff,
                    brier_diff_ci_low=brier_ci[0] if brier_ci else None,
                    brier_diff_ci_high=brier_ci[1] if brier_ci else None,
                )
            )

    return {
        "predictions": predictions,
        "metrics": metrics,
        "skipped_small_pool": skipped_small_pool,
        "skipped_no_rise": skipped_no_rise,
        "total_eligible": len(eligible),
    }


def _top_watch_hourly_context(
    sorted_hours: Sequence[datetime],
    sorted_hourly_rows: Sequence[Mapping[str, Any]],
    avail_end: datetime,
) -> tuple[float | None, float | None]:
    """Match top_watch HOURLY_SQL using only published hours (< avail_end)."""
    lo_vol = avail_end - 7 * DAY
    lo_low = avail_end - DAY
    i_start = bisect_left(sorted_hours, lo_vol)
    i_end = bisect_left(sorted_hours, avail_end)
    vols: list[float] = []
    lows: list[float] = []
    for idx in range(i_start, i_end):
        row = sorted_hourly_rows[idx]
        vol = row.get("volume_usd")
        if finite(vol) and vol >= 0:
            vols.append(float(vol))
        if sorted_hours[idx] >= lo_low:
            low = row.get("low")
            if positive(low):
                lows.append(float(low))
    hourly_volume = float(median(vols)) if len(vols) >= 120 else None
    low24 = min(lows) if lows else None
    return hourly_volume, low24


def find_e1_top_watch(
    minute_bars: Sequence[Mapping[str, Any]],
    hourly_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
    trigger_at: datetime,
    *,
    search_window: timedelta = ENTRY_SEARCH_WINDOW,
) -> datetime | None:
    """Replay top_watch.evaluate from trigger_at + 1h16m using published hours."""
    search_start = trigger_at + SIGNAL_START_DELAY
    search_end = search_start + search_window
    warmup_start = min(start_at, search_start - DAY)
    sorted_hourly = sorted(hourly_bars, key=lambda row: row["hour"])
    sorted_hours = [row["hour"] for row in sorted_hourly]
    sorted_minutes = sorted(minute_bars, key=lambda row: row["time"])

    win64: deque[Mapping[str, Any]] = deque()
    low_win: deque[tuple[datetime, float]] = deque()
    episode: Episode | None = None
    last_signal: datetime | None = None
    cached_avail_end: datetime | None = None
    cached_ctx: tuple[float | None, float | None] = (None, None)

    for row in sorted_minutes:
        stamp = row["time"]
        if stamp < warmup_start - 3 * HOUR:
            continue
        if stamp > search_end:
            break

        win64.append(row)
        cutoff64 = stamp - 64 * MINUTE
        while win64 and win64[0]["time"] < cutoff64:
            win64.popleft()

        bar_low = row.get("price_low")
        if positive(bar_low):
            low_win.append((stamp, float(bar_low)))

        # Only hourly bars satisfying h + 1h + 13m <= stamp are available.
        avail_end = latest_available_hour(stamp) + HOUR
        low_cutoff = avail_end - 2 * HOUR
        while low_win and low_win[0][0] < low_cutoff:
            low_win.popleft()

        if stamp < warmup_start:
            continue

        if avail_end != cached_avail_end:
            cached_avail_end = avail_end
            cached_ctx = _top_watch_hourly_context(
                sorted_hours, sorted_hourly, avail_end
            )
        hourly_volume, hourly_low24 = cached_ctx
        minute_low = min((val for _, val in low_win), default=None)
        low_candidates = [val for val in (hourly_low24, minute_low) if val is not None]
        history = {
            "hourly_volume": hourly_volume,
            "low24": min(low_candidates) if low_candidates else None,
        }
        episode, signal = evaluate_top_watch(list(win64), history, episode, last_signal)
        if signal is not None:
            last_signal = stamp
            if search_start <= stamp <= search_end:
                return stamp
    return None


def find_e3_chip_switch(
    minute_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
    trigger_at: datetime,
    *,
    search_window: timedelta = ENTRY_SEARCH_WINDOW,
) -> datetime | None:
    """First minute in [trigger_at + 1h16m, +7d] meeting coin-OI E3 rules."""
    search_start = trigger_at + SIGNAL_START_DELAY
    search_end = search_start + search_window
    ls_by_time: dict[datetime, float] = {}
    max_oi_coin: float | None = None
    running_high: float | None = None

    for row in sorted(minute_bars, key=lambda item: item["time"]):
        stamp = row["time"]
        if stamp > search_end:
            break
        ls_val = row.get("account_ls_ratio")
        if finite(ls_val):
            ls_by_time[stamp] = float(ls_val)
        if stamp < start_at:
            continue

        c_oi = coin_oi(row, bar_kind="minute")
        if c_oi is not None and (max_oi_coin is None or c_oi > max_oi_coin):
            max_oi_coin = c_oi
        high = row.get("price_high")
        if positive(high):
            high_f = float(high)
            if running_high is None or high_f > running_high:
                running_high = high_f

        if stamp < search_start:
            continue
        close = row.get("price_close")
        ls_prev = ls_by_time.get(stamp - E3_LS_LOOKBACK)
        if (
            c_oi is not None
            and max_oi_coin is not None
            and _lte(c_oi, max_oi_coin * E3_OI_RATIO)
            and finite(ls_val)
            and ls_prev is not None
            and float(ls_val) > ls_prev
            and positive(close)
            and running_high is not None
            and float(close) < running_high
        ):
            return stamp
    return None


def _running_high_minute_at(
    minute_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
    at: datetime,
) -> tuple[float | None, datetime | None]:
    running_high: float | None = None
    high_time: datetime | None = None
    for row in sorted(minute_bars, key=lambda item: item["time"]):
        stamp = row["time"]
        if stamp < start_at:
            continue
        if stamp > at:
            break
        high = row.get("price_high")
        if positive(high) and (running_high is None or float(high) > running_high):
            running_high = float(high)
            high_time = stamp
    return running_high, (floor_hour(high_time) if high_time is not None else None)


def find_cycle_entries(
    cycle: Mapping[str, Any],
    hourly_bars: Sequence[Mapping[str, Any]],
    minute_bars: Sequence[Mapping[str, Any]],
    primary_obs: AnchorObservation | None = None,
    *,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> tuple[dict[str, EntrySignal], Counter]:
    """Detect E1, E2, E3 first signals with live-aligned search and fill delays."""
    cycle_id = int(cycle["id"])
    symbol = str(cycle["symbol"])
    start_at = cycle["start_at"]
    start_price = cycle.get("start_price")
    trigger_at = cycle["trigger_at"]
    e2_search_start = trigger_at + PRIMARY_ANCHOR_START_DELAY
    e2_search_end = e2_search_start + ENTRY_SEARCH_WINDOW

    entries: dict[str, EntrySignal] = {}
    skips: Counter = Counter()

    # E1: top_watch (searched from trigger_at + 1h16m; fills at m + 5m close)
    e1_time = find_e1_top_watch(minute_bars, hourly_bars, start_at, trigger_at)
    if e1_time is not None:
        if touches_gap(start_at, e1_time, gap_start=gap_start, gap_end=gap_end):
            skips["E1_top_watch_entry_gap"] += 1
        else:
            r_high, h_hour = _running_high_minute_at(minute_bars, start_at, e1_time)
            feats = compute_features_at(
                start_at=start_at,
                start_price=start_price,
                at=e1_time,
                running_high=r_high,
                high_hour=h_hour,
                pre_hourly_bars=hourly_bars,
                window_bars=minute_bars,
                bar_kind="minute",
                inclusive=True,
            )
            entries["E1_top_watch"] = EntrySignal(
                cycle_id=cycle_id,
                symbol=symbol,
                start_at=start_at,
                trigger_at=trigger_at,
                entry_kind="E1_top_watch",
                signal_time=e1_time,
                fill_minute=e1_time + MINUTE_FILL_DELAY,
                features_at_entry=feats,
            )

    # E2: pause (primary anchor T; fills at T + 18m close)
    anchor = (
        primary_obs.anchor
        if primary_obs is not None and primary_obs.anchor_kind == "primary"
        else find_primary_anchor(hourly_bars, start_at, trigger_at)
    )
    if anchor is not None and e2_search_start <= anchor.time <= e2_search_end:
        if touches_gap(start_at, anchor.time, gap_start=gap_start, gap_end=gap_end):
            skips["E2_pause_entry_gap"] += 1
        else:
            if (
                primary_obs is not None
                and primary_obs.anchor_status == "ok"
                and primary_obs.features
            ):
                feats = primary_obs.features
            else:
                use_minutes = any(
                    start_at <= row["time"] < anchor.time for row in minute_bars
                )
                feats = compute_features_at(
                    start_at=start_at,
                    start_price=start_price,
                    at=anchor.time,
                    running_high=anchor.running_high,
                    high_hour=anchor.high_hour,
                    pre_hourly_bars=hourly_bars,
                    window_bars=minute_bars if use_minutes else hourly_bars,
                    bar_kind="minute" if use_minutes else "hourly",
                    inclusive=False,
                )
            # cycles.run() runs at :16; E2 fills at anchor close T + 18m.
            entries["E2_pause"] = EntrySignal(
                cycle_id=cycle_id,
                symbol=symbol,
                start_at=start_at,
                trigger_at=trigger_at,
                entry_kind="E2_pause",
                signal_time=anchor.time,
                fill_minute=anchor.time + E2_FILL_DELAY,
                features_at_entry=feats,
            )

    # E3: chip switch (searched from trigger_at + 1h16m; fills at m + 5m close)
    e3_time = find_e3_chip_switch(minute_bars, start_at, trigger_at)
    if e3_time is not None:
        if touches_gap(start_at, e3_time, gap_start=gap_start, gap_end=gap_end):
            skips["E3_chip_switch_entry_gap"] += 1
        else:
            r_high, h_hour = _running_high_minute_at(minute_bars, start_at, e3_time)
            feats = compute_features_at(
                start_at=start_at,
                start_price=start_price,
                at=e3_time,
                running_high=r_high,
                high_hour=h_hour,
                pre_hourly_bars=hourly_bars,
                window_bars=minute_bars,
                bar_kind="minute",
                inclusive=True,
            )
            entries["E3_chip_switch"] = EntrySignal(
                cycle_id=cycle_id,
                symbol=symbol,
                start_at=start_at,
                trigger_at=trigger_at,
                entry_kind="E3_chip_switch",
                signal_time=e3_time,
                fill_minute=e3_time + MINUTE_FILL_DELAY,
                features_at_entry=feats,
            )

    return entries, skips


def _valid_minute_count(bars: Sequence[Mapping[str, Any]]) -> int:
    return len(
        {
            bar["time"]
            for bar in bars
            if positive(bar.get("price_high"))
            and positive(bar.get("price_low"))
            and positive(bar.get("price_close"))
        }
    )


def simulate_short_exit(
    *,
    fill_minute: datetime,
    exit_kind: str,
    minute_bars: Sequence[Mapping[str, Any]],
    hourly_bars: Sequence[Mapping[str, Any]] = (),
    data_end: datetime | None = None,
    hold_hours: int = HOLD_HOURS,
    sl_pct: float = SL_PCT,
    tp_pct: float = TP_PCT,
    round_trip_cost: float = ROUND_TRIP_COST,
    min_coverage: float = MIN_EXIT_COVERAGE,
    allow_forced_last_close: bool = False,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> tuple[dict[str, Any] | None, str]:
    """Simulate a short entered at close of fill_minute under X1 or X2.

    Enforces >= 95% minute coverage on the exit path (returning
    ``censored_low_coverage`` otherwise), unless ``allow_forced_last_close`` is
    set for fixed random peers, which close at the last available price instead
    of dropping or redrawing.
    """
    if exit_kind not in EXIT_KINDS:
        raise ValueError(f"Unsupported exit_kind: {exit_kind}")
    deadline = fill_minute + hold_hours * HOUR
    if touches_gap(fill_minute, deadline, gap_start=gap_start, gap_end=gap_end):
        return None, "gap_skipped"
    if not allow_forced_last_close and data_end is not None and deadline > data_end:
        return None, "censored"

    sorted_bars = sorted(minute_bars, key=lambda row: row["time"])
    fill_bar = next((row for row in sorted_bars if row["time"] == fill_minute), None)
    if fill_bar is None or not positive(fill_bar.get("price_close")):
        return None, "no_fill_price"
    entry_price = float(fill_bar["price_close"])

    path = [row for row in sorted_bars if fill_minute < row["time"] <= deadline]
    exit_reason: str | None = None
    exit_price: float | None = None
    exit_time: datetime | None = None
    forced_last_close = False

    if exit_kind == "X1_bracket":
        sl_price = entry_price * (1.0 + sl_pct)
        tp_price = entry_price * (1.0 - tp_pct)
        for bar in path:
            # Stop checked first: if one bar hits both SL and TP, count the stop.
            high = bar.get("price_high")
            if positive(high) and _gte(float(high), sl_price):
                exit_reason = "sl"
                exit_price = sl_price
                exit_time = bar["time"]
                break
            low = bar.get("price_low")
            if positive(low) and _lte(float(low), tp_price):
                exit_reason = "tp"
                exit_price = tp_price
                exit_time = bar["time"]
                break

    if exit_reason in ("sl", "tp") and exit_time is not None:
        expected_mins = max(1, int((exit_time - fill_minute).total_seconds() // 60))
        covered_mins = _valid_minute_count(
            [bar for bar in path if bar["time"] <= exit_time]
        )
        if not _gte(covered_mins / expected_mins, min_coverage):
            if allow_forced_last_close:
                exit_reason = None
            else:
                return None, "censored_low_coverage"

    if exit_reason is None:
        expected_mins = hold_hours * 60
        covered_mins = _valid_minute_count(path)
        has_coverage = _gte(covered_mins / expected_mins, min_coverage)
        end_bar = None
        for bar in reversed(path):
            if bar["time"] < deadline - END_CLOSE_GRACE:
                break
            if positive(bar.get("price_close")):
                end_bar = bar
                break

        if end_bar is not None and has_coverage:
            exit_reason = "time"
            exit_price = float(end_bar["price_close"])
            exit_time = end_bar["time"]
        elif allow_forced_last_close:
            last_bar = next(
                (bar for bar in reversed(path) if positive(bar.get("price_close"))),
                None,
            )
            forced_last_close = True
            exit_reason = "forced_last_close"
            if last_bar is not None:
                exit_price = float(last_bar["price_close"])
                exit_time = last_bar["time"]
            else:
                exit_price = entry_price
                exit_time = fill_minute
        elif end_bar is not None:
            return None, "censored_low_coverage"
        else:
            return None, "censored"

    gross_return = (entry_price - exit_price) / entry_price
    f_8h, missing_8h, f_4h, f_2h_neg, mean_bps = compute_funding_variants(
        fill_minute,
        exit_time,
        minute_bars=sorted_bars,
        hourly_bars=hourly_bars,
    )
    net_return = gross_return - round_trip_cost + f_8h
    net_return_4h = gross_return - round_trip_cost + f_4h
    net_return_2h_neg = gross_return - round_trip_cost + f_2h_neg
    return (
        {
            "entry_price": entry_price,
            "exit_time": exit_time,
            "exit_price": exit_price,
            "exit_reason": exit_reason,
            "forced_last_close": forced_last_close,
            "gross_return": gross_return,
            "cost": round_trip_cost,
            "funding": f_8h,
            "net_return": net_return,
            "funding_4h": f_4h,
            "net_return_4h": net_return_4h,
            "funding_2h_neg": f_2h_neg,
            "net_return_2h_neg": net_return_2h_neg,
            "mean_funding_bps": mean_bps,
            "missing_settlements": missing_8h,
        },
        "ok",
    )


def apply_f1_library_filter(
    entry: EntrySignal,
    primary_observations: Sequence[AnchorObservation],
    *,
    min_pool: int = POOL_MIN_SIZE,
    k: int = F1_NEIGHBORS,
    skip_threshold: int = F1_SKIP_COUNT,
) -> tuple[bool, int, bool]:
    """Return (take_trade, pool_size, small_pool) for F1 library filter."""
    pool = candidate_pool(
        target_cycle_id=entry.cycle_id,
        target_symbol=entry.symbol,
        target_start_at=entry.start_at,
        at=entry.signal_time,
        primary_observations=primary_observations,
    )
    if len(pool) < min_pool:
        return True, len(pool), True
    neighbors = rank_neighbors(entry.features_at_entry, pool, SIX_FEATURES)[:k]
    second_waves = sum(1 for _, cand in neighbors if cand.outcome_7d.new_high_10)
    return second_waves < skip_threshold, len(pool), False


def draw_random_peers(
    trade_symbol: str,
    fill_minute: datetime,
    available_symbols: Sequence[str],
    *,
    count: int = RANDOM_SHORT_PEERS,
    seed: int = SEED,
    excluded: Collection[str] = EXCLUDED_PEER_SYMBOLS,
) -> list[str]:
    """Deterministically sample up to `count` other altcoin symbols."""
    candidates = {
        sym for sym in available_symbols if sym != trade_symbol and sym not in excluded
    }
    others = sorted(candidates)
    if not others:
        return []
    key = f"{seed}:{fill_minute.astimezone(timezone.utc).isoformat()}:{trade_symbol}"
    rng = Random(key)
    if len(others) <= count:
        rng.shuffle(others)
        return others
    return rng.sample(others, count)


def audit_e1_against_live(
    e1_entries: Sequence[EntrySignal],
    live_signals: Sequence[Mapping[str, Any]],
    e1_f0_trades: Sequence[TradeRecord],
    cycles: Sequence[Mapping[str, Any]] | None = None,
    *,
    tolerance: timedelta = E1_LIVE_MATCH_TOLERANCE,
    min_overlap: float = E1_MIN_OVERLAP_RATE,
) -> E1LiveAudit:
    """Compare replayed E1 vs live top_watch_signals (+-5m, same cycle scope).

    When ``cycles`` is supplied, each cycle contributes at most its FIRST live
    signal inside ``[trigger_at + 1h16m, trigger_at + 1h16m + 7d]`` that also
    falls within the live overlap window. The raw all-market live count is
    retained only as ``n_live_all_market``.
    """
    if not live_signals:
        return E1LiveAudit(
            overlap_start=None,
            overlap_end=None,
            n_live_all_market=0,
            n_live=0,
            n_replay=0,
            n_matched=0,
            precision=None,
            recall=None,
            ghost_share=None,
            unreliable=True,
            return_split={},
        )
    overlap_start = min(row["signal_at"] for row in live_signals)
    overlap_end = max(row["signal_at"] for row in live_signals)
    live_all_in_win = sorted(
        (
            row
            for row in live_signals
            if overlap_start <= row["signal_at"] <= overlap_end
        ),
        key=lambda row: (row["signal_at"], row["symbol"]),
    )
    if cycles is not None:
        live_by_sym: dict[str, list[Mapping[str, Any]]] = {}
        for row in live_all_in_win:
            live_by_sym.setdefault(str(row["symbol"]), []).append(row)
        live_in_scope: list[Mapping[str, Any]] = []
        for cycle in cycles:
            sym = str(cycle["symbol"])
            win_start = cycle["trigger_at"] + SIGNAL_START_DELAY
            win_end = win_start + ENTRY_SEARCH_WINDOW
            first_live = next(
                (
                    row
                    for row in live_by_sym.get(sym, ())
                    if win_start <= row["signal_at"] <= win_end
                ),
                None,
            )
            if first_live is not None:
                live_in_scope.append(first_live)
    else:
        live_in_scope = live_all_in_win

    replay_in_win = [
        entry
        for entry in e1_entries
        if entry.entry_kind == "E1_top_watch"
        and overlap_start <= entry.signal_time <= overlap_end
    ]

    candidate_pairs: list[tuple[timedelta, int, int]] = []
    for r_idx, entry in enumerate(replay_in_win):
        for l_idx, live in enumerate(live_in_scope):
            if entry.symbol != live["symbol"]:
                continue
            delta = abs(entry.signal_time - live["signal_at"])
            if delta <= tolerance:
                candidate_pairs.append((delta, r_idx, l_idx))
    candidate_pairs.sort(key=lambda item: (item[0], item[1], item[2]))

    used_r: set[int] = set()
    used_l: set[int] = set()
    for _, r_idx, l_idx in candidate_pairs:
        if r_idx in used_r or l_idx in used_l:
            continue
        used_r.add(r_idx)
        used_l.add(l_idx)

    matched_keys = {
        (replay_in_win[idx].cycle_id, replay_in_win[idx].signal_time) for idx in used_r
    }
    n_live = len(live_in_scope)
    n_replay = len(replay_in_win)
    n_matched = len(used_r)
    precision = n_matched / n_replay if n_replay > 0 else None
    recall = n_matched / n_live if n_live > 0 else None
    ghost_share = (n_replay - n_matched) / n_replay if n_replay > 0 else None
    unreliable = (
        precision is None
        or recall is None
        or precision < min_overlap
        or recall < min_overlap
    )

    return_split: dict[str, dict[str, dict[str, float | int | None]]] = {}
    for exit_kind in EXIT_KINDS:
        relevant = [
            trade
            for trade in e1_f0_trades
            if trade.entry_kind == "E1_top_watch"
            and trade.filter_kind == "F0_none"
            and trade.exit_kind == exit_kind
            and overlap_start <= trade.signal_time <= overlap_end
        ]
        matched_rets = [
            t.net_return
            for t in relevant
            if (t.cycle_id, t.signal_time) in matched_keys
        ]
        ghost_rets = [
            t.net_return
            for t in relevant
            if (t.cycle_id, t.signal_time) not in matched_keys
        ]
        exit_stats: dict[str, dict[str, float | int | None]] = {}
        for label, rets in (("matched", matched_rets), ("ghost", ghost_rets)):
            if rets:
                exit_stats[label] = {
                    "n": len(rets),
                    "mean": float(sum(rets) / len(rets)),
                    "median": float(median(rets)),
                    "win_rate": float(sum(1 for r in rets if r > 0) / len(rets)),
                }
            else:
                exit_stats[label] = {
                    "n": 0,
                    "mean": None,
                    "median": None,
                    "win_rate": None,
                }
        return_split[exit_kind] = exit_stats

    return E1LiveAudit(
        overlap_start=overlap_start,
        overlap_end=overlap_end,
        n_live_all_market=len(live_all_in_win),
        n_live=n_live,
        n_replay=n_replay,
        n_matched=n_matched,
        precision=precision,
        recall=recall,
        ghost_share=ghost_share,
        unreliable=unreliable,
        return_split=return_split,
    )


def summarize_late_liquidations(
    rows: Sequence[Mapping[str, Any]],
    *,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
) -> LateLiquidationSummary:
    """Summarize raw liquidation rows arriving > 5 min late (events & per-symbol USD).

    Per-symbol USD late share cancels ``contract_size`` identically within each
    symbol; cross-symbol contract-notional sums are intentionally omitted.
    """
    total_events = 0
    late_events = 0
    per_symbol_shares: list[float] = []

    for row in rows:
        t_ev = int(row.get("total_events") or 0)
        l_ev = int(row.get("late_events") or 0)
        t_not = float(row.get("total_notional") or 0.0)
        l_not = float(row.get("late_notional") or 0.0)
        total_events += t_ev
        late_events += l_ev
        if t_not > 0:
            per_symbol_shares.append(l_not / t_not)

    late_event_share = late_events / total_events if total_events > 0 else None
    med_sym = float(median(per_symbol_shares)) if per_symbol_shares else None
    mean_sym = (
        float(sum(per_symbol_shares) / len(per_symbol_shares))
        if per_symbol_shares
        else None
    )
    return LateLiquidationSummary(
        window_start=window_start,
        window_end=window_end,
        symbol_count=len(per_symbol_shares),
        total_events=total_events,
        late_events=late_events,
        late_event_share=late_event_share,
        median_symbol_usd_late_share=med_sym,
        mean_symbol_usd_late_share=mean_sym,
    )


def evaluate_holdout_verdict(
    *,
    n: int,
    n_days: int,
    mean_ret: float | None,
    raw_ci95_low: float | None,
    raw_ci80_low: float | None,
    excess_random_mean: float | None,
    excess_ci95_low: float | None,
    excess_ci80_low: float | None,
    is_filtered: bool,
    f1_f0_ci95_low: float | None = None,
) -> str:
    """Three-tier holdout verdict: PASS, INCONCLUSIVE, or FAIL.

    PASS: n >= 20 over >= 5 distinct UTC days, raw 95% cluster CI > 0, paired
    excess vs random 95% cluster CI > 0, and (for F1) paired F1-F0 95% CI > 0.
    F0 can PASS independently.
    INCONCLUSIVE: mean > 0, beats random on point estimate, and 80% cluster CI > 0.
    FAIL: otherwise.
    """
    if mean_ret is None or excess_random_mean is None:
        return "FAIL"
    passes_base = (
        n >= PASS_MIN_TRADES
        and n_days >= PASS_MIN_DAYS
        and mean_ret > 0.0
        and raw_ci95_low is not None
        and raw_ci95_low > 0.0
        and excess_random_mean > 0.0
        and excess_ci95_low is not None
        and excess_ci95_low > 0.0
    )
    if passes_base:
        if not is_filtered or (f1_f0_ci95_low is not None and f1_f0_ci95_low > 0.0):
            return "PASS"
    if (
        mean_ret > 0.0
        and excess_random_mean > 0.0
        and raw_ci80_low is not None
        and raw_ci80_low > 0.0
        and excess_ci80_low is not None
        and excess_ci80_low > 0.0
    ):
        return "INCONCLUSIVE"
    return "FAIL"


def _trade_utc_day(trade: TradeRecord) -> date:
    return trade.fill_minute.astimezone(timezone.utc).date()


def summarize_part_c(
    trades: Sequence[TradeRecord],
    *,
    filtered_out_counts: Mapping[tuple[str, str, str], int] | None = None,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
) -> list[VariantSummary]:
    """Build the complete 12-variant grid summary for explore and holdout splits."""
    filtered_out_counts = filtered_out_counts or {}
    grouped: dict[tuple[str, str, str, str], list[TradeRecord]] = {}
    for trade in trades:
        key = (trade.entry_kind, trade.exit_kind, trade.filter_kind, trade.split)
        grouped.setdefault(key, []).append(trade)

    f0_groups: dict[tuple[str, str, str], list[TradeRecord]] = {}
    f0_means: dict[tuple[str, str, str], float | None] = {}
    for entry_kind in ENTRY_KINDS:
        for exit_kind in EXIT_KINDS:
            for split_name in SPLITS:
                f0_trades = grouped.get(
                    (entry_kind, exit_kind, "F0_none", split_name), []
                )
                f0_groups[(entry_kind, exit_kind, split_name)] = f0_trades
                f0_means[(entry_kind, exit_kind, split_name)] = (
                    float(sum(t.net_return for t in f0_trades) / len(f0_trades))
                    if f0_trades
                    else None
                )

    bonf_pct_lo = 100.0 * (BONFERRONI_ALPHA / 2.0)
    ci_percentiles = [bonf_pct_lo, 2.5, 10.0, 90.0, 97.5]

    summaries: list[VariantSummary] = []
    for entry_kind in ENTRY_KINDS:
        for exit_kind in EXIT_KINDS:
            for filter_kind in FILTER_KINDS:
                for split_name in SPLITS:
                    subset = grouped.get(
                        (entry_kind, exit_kind, filter_kind, split_name), []
                    )
                    n = len(subset)
                    n_days = len({_trade_utc_day(t) for t in subset})
                    is_filtered = filter_kind == "F1_library"
                    f0_trades = f0_groups[(entry_kind, exit_kind, split_name)]
                    f0_mean = f0_means[(entry_kind, exit_kind, split_name)]

                    if n > 0:
                        rets = [t.net_return for t in subset]
                        rets_4h = [
                            t.net_return_4h
                            if t.net_return_4h is not None
                            else t.net_return
                            for t in subset
                        ]
                        rets_2h = [
                            t.net_return_2h_neg
                            if t.net_return_2h_neg is not None
                            else t.net_return
                            for t in subset
                        ]
                        mean_ret = float(sum(rets) / n)
                        mean_4h = float(sum(rets_4h) / n)
                        mean_2h_neg = float(sum(rets_2h) / n)
                        med_ret = float(median(rets))
                        win_rate = float(sum(1 for r in rets if r > 0) / n)
                        share_sl = sum(t.exit_reason == "sl" for t in subset) / n
                        share_tp = sum(t.exit_reason == "tp" for t in subset) / n
                        share_time = sum(t.exit_reason == "time" for t in subset) / n

                        raw_day_vals = [
                            (_trade_utc_day(t), t.net_return) for t in subset
                        ]
                        raw_qs = cluster_bootstrap_quantiles(
                            raw_day_vals,
                            ci_percentiles,
                            n_resamples=n_resamples,
                            seed=seed,
                        )
                        if raw_qs:
                            bonf_raw_lo, ci_low, ci80_low, ci80_high, ci_high = raw_qs
                        else:
                            bonf_raw_lo = ci_low = ci_high = None
                            ci80_low = ci80_high = None

                        paired_rand = [
                            (_trade_utc_day(t), t.net_return - t.random_baseline_return)
                            for t in subset
                            if t.random_baseline_return is not None
                        ]
                        rand_vals = [
                            t.random_baseline_return
                            for t in subset
                            if t.random_baseline_return is not None
                        ]
                        rand_mean = (
                            float(sum(rand_vals) / len(rand_vals))
                            if rand_vals
                            else None
                        )
                        if paired_rand:
                            excess_mean = float(
                                sum(val for _, val in paired_rand) / len(paired_rand)
                            )
                            ex_qs = cluster_bootstrap_quantiles(
                                paired_rand,
                                ci_percentiles,
                                n_resamples=n_resamples,
                                seed=seed,
                            )
                            if ex_qs:
                                b_ex, e95_lo, e80_lo, e80_hi, e95_hi = ex_qs
                                bonf_ex_lo = b_ex
                                ex_ci_lo, ex_ci_hi = e95_lo, e95_hi
                                ex_ci80_lo, ex_ci80_hi = e80_lo, e80_hi
                            else:
                                bonf_ex_lo = ex_ci_lo = ex_ci_hi = None
                                ex_ci80_lo = ex_ci80_hi = None
                        else:
                            excess_mean = None
                            bonf_ex_lo = ex_ci_lo = ex_ci_hi = None
                            ex_ci80_lo = ex_ci80_hi = None
                    else:
                        mean_ret = mean_4h = mean_2h_neg = med_ret = win_rate = None
                        ci_low = ci_high = ci80_low = ci80_high = None
                        bonf_raw_lo = None
                        share_sl = share_tp = share_time = None
                        rand_mean = excess_mean = None
                        bonf_ex_lo = ex_ci_lo = ex_ci_hi = None
                        ex_ci80_lo = ex_ci80_hi = None

                    if is_filtered and subset and f0_trades and f0_mean is not None:
                        f1_f0_mean = float(mean_ret - f0_mean)
                        f0_dv = [(_trade_utc_day(t), t.net_return) for t in f0_trades]
                        f1_dv = [(_trade_utc_day(t), t.net_return) for t in subset]
                        f_qs = paired_f1_f0_cluster_quantiles(
                            f0_dv,
                            f1_dv,
                            [bonf_pct_lo, 2.5, 97.5],
                            n_resamples=n_resamples,
                            seed=seed,
                        )
                        if f_qs:
                            bonf_f1_lo, f1_ci_lo, f1_ci_hi = f_qs
                        else:
                            bonf_f1_lo = f1_ci_lo = f1_ci_hi = None
                    else:
                        f1_f0_mean = None
                        bonf_f1_lo = f1_ci_lo = f1_ci_hi = None

                    small_pool_n = sum(1 for t in subset if t.small_pool)
                    filtered_n = filtered_out_counts.get(
                        (entry_kind, exit_kind, split_name), 0
                    )

                    if split_name == "holdout":
                        verdict = evaluate_holdout_verdict(
                            n=n,
                            n_days=n_days,
                            mean_ret=mean_ret,
                            raw_ci95_low=ci_low,
                            raw_ci80_low=ci80_low,
                            excess_random_mean=excess_mean,
                            excess_ci95_low=ex_ci_lo,
                            excess_ci80_low=ex_ci80_lo,
                            is_filtered=is_filtered,
                            f1_f0_ci95_low=f1_ci_lo,
                        )
                        passed = verdict == "PASS"
                        f1_bonf_ok = not is_filtered or (
                            bonf_f1_lo is not None and bonf_f1_lo > 0.0
                        )
                        bonf_ok = (
                            n >= PASS_MIN_TRADES
                            and n_days >= PASS_MIN_DAYS
                            and bonf_raw_lo is not None
                            and bonf_raw_lo > 0.0
                            and bonf_ex_lo is not None
                            and bonf_ex_lo > 0.0
                            and f1_bonf_ok
                        )
                    else:
                        verdict = "explore only"
                        passed = False
                        bonf_ok = False

                    summaries.append(
                        VariantSummary(
                            entry_kind=entry_kind,
                            exit_kind=exit_kind,
                            filter_kind=filter_kind,
                            split=split_name,
                            n=n,
                            n_days=n_days,
                            mean=mean_ret,
                            mean_4h=mean_4h,
                            mean_2h_neg=mean_2h_neg,
                            median=med_ret,
                            win_rate=win_rate,
                            ci_low=ci_low,
                            ci_high=ci_high,
                            ci80_low=ci80_low,
                            ci80_high=ci80_high,
                            excess_random_mean=excess_mean,
                            excess_ci_low=ex_ci_lo,
                            excess_ci_high=ex_ci_hi,
                            excess_ci80_low=ex_ci80_lo,
                            excess_ci80_high=ex_ci80_hi,
                            f1_f0_mean=f1_f0_mean,
                            f1_f0_ci_low=f1_ci_lo,
                            f1_f0_ci_high=f1_ci_hi,
                            bonf_raw_ci_low=bonf_raw_lo,
                            bonf_excess_ci_low=bonf_ex_lo,
                            bonf_f1_f0_ci_low=bonf_f1_lo,
                            bonferroni_pass=bonf_ok,
                            share_sl=share_sl,
                            share_tp=share_tp,
                            share_time=share_time,
                            baseline_f0_mean=f0_mean,
                            baseline_random_mean=rand_mean,
                            small_pool_trades=small_pool_n,
                            filtered_out=filtered_n if is_filtered else 0,
                            passed=passed,
                            verdict=verdict,
                        )
                    )
    return summaries


def build_part_c_grid(
    entries_by_cycle: Sequence[Mapping[str, EntrySignal]],
    minute_bars_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]],
    hourly_bars_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]],
    primary_observations: Sequence[AnchorObservation],
    *,
    data_end: datetime | None = None,
    split_at: datetime = HOLDOUT_SPLIT,
    min_pool: int = POOL_MIN_SIZE,
    peer_count: int = RANDOM_SHORT_PEERS,
    min_coverage: float = MIN_EXIT_COVERAGE,
    n_resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = SEED,
    gap_start: datetime = GAP_START,
    gap_end: datetime = GAP_END,
) -> dict[str, Any]:
    """Run all 12 Part C variants in memory on caller-supplied symbol series."""
    all_symbols = sorted(minute_bars_by_symbol)
    symbol_minutes_index: dict[str, set[datetime]] = {
        sym: {row["time"] for row in rows if positive(row.get("price_close"))}
        for sym, rows in minute_bars_by_symbol.items()
    }
    sim_cache: dict[
        tuple[str, datetime, str, bool], tuple[dict[str, Any] | None, str]
    ] = {}
    fixed_peers_cache: dict[tuple[str, datetime], list[str]] = {}

    def sim_symbol(
        symbol: str,
        fill_minute: datetime,
        exit_kind: str,
        *,
        allow_forced: bool = False,
    ):
        key = (symbol, fill_minute, exit_kind, allow_forced)
        if key not in sim_cache:
            sim_cache[key] = simulate_short_exit(
                fill_minute=fill_minute,
                exit_kind=exit_kind,
                minute_bars=minute_bars_by_symbol.get(symbol, ()),
                hourly_bars=hourly_bars_by_symbol.get(symbol, ()),
                data_end=data_end,
                min_coverage=min_coverage,
                allow_forced_last_close=allow_forced,
                gap_start=gap_start,
                gap_end=gap_end,
            )
        return sim_cache[key]

    trades: list[TradeRecord] = []
    filtered_out: Counter = Counter()
    skips: Counter = Counter()
    peer_forced_last_close = 0

    for cycle_entries in entries_by_cycle:
        for entry_kind in ENTRY_KINDS:
            entry = cycle_entries.get(entry_kind)
            if entry is None:
                continue
            split_name = split_label(entry.fill_minute, split_at=split_at)
            take_f1, pool_size, small_pool = apply_f1_library_filter(
                entry,
                primary_observations,
                min_pool=min_pool,
            )
            peer_key = (entry.symbol, entry.fill_minute)
            if peer_key not in fixed_peers_cache:
                eligible_peers = [
                    sym
                    for sym in all_symbols
                    if sym != entry.symbol
                    and sym not in EXCLUDED_PEER_SYMBOLS
                    and entry.fill_minute in symbol_minutes_index[sym]
                ]
                fixed_peers_cache[peer_key] = draw_random_peers(
                    entry.symbol,
                    entry.fill_minute,
                    eligible_peers,
                    count=peer_count,
                    seed=seed,
                )
            peers = fixed_peers_cache[peer_key]

            for exit_kind in EXIT_KINDS:
                sim, status = sim_symbol(
                    entry.symbol, entry.fill_minute, exit_kind, allow_forced=False
                )
                if sim is None:
                    skips[f"{entry_kind}_{exit_kind}_{status}"] += 1
                    continue

                peer_rets = []
                for peer in peers:
                    peer_sim, _ = sim_symbol(
                        peer, entry.fill_minute, exit_kind, allow_forced=True
                    )
                    if peer_sim is not None:
                        peer_rets.append(peer_sim["net_return"])
                        if peer_sim.get("forced_last_close"):
                            peer_forced_last_close += 1
                rand_ret = float(sum(peer_rets) / len(peer_rets)) if peer_rets else None

                for filter_kind in FILTER_KINDS:
                    if filter_kind == "F1_library" and not take_f1:
                        filtered_out[(entry_kind, exit_kind, split_name)] += 1
                        continue
                    is_small_pool = small_pool if filter_kind == "F1_library" else False
                    trades.append(
                        TradeRecord(
                            cycle_id=entry.cycle_id,
                            symbol=entry.symbol,
                            entry_kind=entry_kind,
                            exit_kind=exit_kind,
                            filter_kind=filter_kind,
                            split=split_name,
                            signal_time=entry.signal_time,
                            fill_minute=entry.fill_minute,
                            entry_price=sim["entry_price"],
                            exit_time=sim["exit_time"],
                            exit_price=sim["exit_price"],
                            exit_reason=sim["exit_reason"],
                            gross_return=sim["gross_return"],
                            cost=sim["cost"],
                            funding=sim["funding"],
                            net_return=sim["net_return"],
                            pool_size=pool_size,
                            small_pool=is_small_pool,
                            random_baseline_return=rand_ret,
                            funding_4h=sim["funding_4h"],
                            net_return_4h=sim["net_return_4h"],
                            funding_2h_neg=sim["funding_2h_neg"],
                            net_return_2h_neg=sim["net_return_2h_neg"],
                            mean_funding_bps=sim["mean_funding_bps"],
                        )
                    )

    summaries = summarize_part_c(
        trades,
        filtered_out_counts=filtered_out,
        n_resamples=n_resamples,
        seed=seed,
    )
    return {
        "trades": trades,
        "summaries": summaries,
        "skips": skips,
        "filtered_out": filtered_out,
        "peer_forced_last_close": peer_forced_last_close,
    }


def _fmt_pct(value: float | None, *, signed: bool = False) -> str:
    if value is None or not finite(value):
        return "—"
    prefix = "+" if signed and value > 0 else ""
    return f"{prefix}{value * 100:.2f}%"


def _fmt_num(value: float | None, digits: int = 4) -> str:
    if value is None or not finite(value):
        return "—"
    return f"{value:.{digits}f}"


def _fmt_ci(lo: float | None, hi: float | None, *, pct: bool = True) -> str:
    if lo is None or hi is None:
        return "—"
    if pct:
        return f"[{_fmt_pct(lo, signed=True)}, {_fmt_pct(hi, signed=True)}]"
    return f"[{lo:+.4f}, {hi:+.4f}]"


def render_report(
    *,
    part_a: Mapping[str, Any],
    part_b: Mapping[str, Any],
    part_c_summaries: Sequence[VariantSummary],
    part_c_skips: Mapping[str, int],
    total_cycles: int,
    symbol_count: int,
    data_start: datetime = DATA_START,
    data_end: datetime | None = None,
    peer_forced_last_close: int = 0,
    e1_audit: E1LiveAudit | None = None,
    late_liq: LateLiquidationSummary | None = None,
) -> str:
    """Render the pre-registered Markdown research report."""
    holdout_variants = [v for v in part_c_summaries if v.split == "holdout"]
    e1_unreliable = e1_audit is not None and e1_audit.unreliable
    passing = [
        v
        for v in holdout_variants
        if v.verdict == "PASS"
        and not (e1_unreliable and v.entry_kind == "E1_top_watch")
    ]
    inconclusive = [
        v
        for v in holdout_variants
        if v.verdict == "INCONCLUSIVE"
        and not (e1_unreliable and v.entry_kind == "E1_top_watch")
    ]
    end_str = data_end.isoformat() if data_end is not None else "latest available"
    holdout_days = (
        f"~{(data_end - HOLDOUT_SPLIT).total_seconds() / 86400:.1f}"
        if data_end is not None and data_end > HOLDOUT_SPLIT
        else "~16"
    )

    lines: list[str] = [
        "# Cycle Trade Research Report (Pre-Registered)",
        "",
        "## Overview & Caveats",
        "",
        f"- **Cycles analyzed**: {total_cycles} up-cycles across {symbol_count} "
        "symbols (`direction = 'up' AND coalesce(end_reason, '') <> 'unverified'`; "
        "includes `complete`, `open`, and `stale`).",
        f"- **Data window**: {data_start.isoformat()} to {end_str}.",
        f"- **Known data gap**: {GAP_START.isoformat()} → {GAP_END.isoformat()} "
        "(~1.7 days). Any window touching this gap is skipped and counted.",
        f"- **Explore / Holdout split**: explore < {HOLDOUT_SPLIT.isoformat()}; "
        f"holdout >= {HOLDOUT_SPLIT.isoformat()} (about 16-day holdout, "
        f"observed {holdout_days} days).",
        "- **Market regime caveat**: The holdout window covers roughly 16 days "
        "and includes the sharp **2026-12-04/05 market drop**, so holdout short "
        "returns may reflect a single risk-off episode rather than persistent edge.",
        "- **Look-ahead audited timing**: `trigger_at` is the hourly bar open time. "
        "Cycle-dependent searches (E1, E3, secondary anchor) start at "
        "**`trigger_at + 1h16m`**. Minute signals (E1, E3) fill at the close of "
        "the bar starting at `m + 5m` (covering ~2.6m feature latency). E2 fills "
        "at anchor close `T + 18m` (buffer past `:16` `cycles.run()`). Hourly bars "
        "are usable only when `h + 1h + 13m <= t` (applied to E1 hourly context "
        "and random-peer universe). Pool cutoff requires `anchor + 7d + 16m <= t`.",
        "- **Open interest units**: All OI metrics (features and E3 chip switch) "
        "use coin units (`oi_usd / price_close` on minute rows, `oi_usd / close` "
        "on hourly rows) to remove price-appreciation bias.",
        "- **Costs & funding**: 0.30% round-trip cost plus real `funding_rate` "
        "(shorts receive positive funding). Real per-symbol settlement intervals "
        "are **not stored** in history (`funding_rates` retains 7 days and "
        "`funding_time` records observation time). Base uses 8 h settlements "
        "(00:00/08:00/16:00 UTC); sensitivity columns report all-4 h settlements "
        "and 2 h settlements when mean funding over the hold is < −5 bps.",
        "- **Exit path coverage & random peers**: Own trade exits require >= 95% "
        "valid minute coverage on the exit path (otherwise `censored_low_coverage`). "
        "Random-short baseline draws a fixed set of 10 altcoin peers once per fill "
        "minute (excluding `BTC-USDT-SWAP` and `ETH-USDT-SWAP`, shared by X1/X2, "
        "no redraw on future gaps; interrupted peers close at last available price, "
        f"counted: `peer_forced_last_close={peer_forced_last_close}`, seed {SEED}).",
        "- **Data revision caveat**: Late OKX liquidations (3–8.5 h delayed) are "
        "backfilled into historical `market_features_1m` rows, affecting E1 replay "
        "and F1's `liquidation_log_ratio`. See the Data Revision & E1 Live Audit "
        "section below.",
        "- **Holdout pass tiers (UTC-day cluster bootstrap, 2000 resamples)**: "
        f"`PASS` requires n >= {PASS_MIN_TRADES}, >= {PASS_MIN_DAYS} distinct "
        "UTC days, raw 95% CI lower > 0, paired excess vs random 95% CI lower "
        "> 0, and (for F1) paired `F1 - F0` 95% CI lower > 0 (F0 can PASS on "
        "its own). `INCONCLUSIVE` requires mean > 0, beats random on point "
        "estimate, and 80% cluster CI lower > 0. Otherwise `FAIL`. Bonferroni "
        "over 12 variants is shown as a reference column only.",
        "",
        "## Holdout Verdict",
        "",
    ]

    if e1_unreliable:
        lines.append(
            "- **E1_top_watch marked UNRELIABLE**: overlap with live "
            "`top_watch_signals` is below 80% (late-liquidation revision effect); "
            "offline E1 results must not be used to enable live/demo trading."
        )
        lines.append("")

    if passing:
        lines.append(
            f"**PASS ({len(passing)} / {len(holdout_variants)} reliable holdout "
            "variants)** met all pre-registered cluster-bootstrap criteria:"
        )
        for v in passing:
            lines.append(
                f"- `{v.entry_kind} / {v.exit_kind} / {v.filter_kind}`: "
                f"n={v.n} ({v.n_days}d), mean={_fmt_pct(v.mean, signed=True)}, "
                f"95% CI={_fmt_ci(v.ci_low, v.ci_high)}, "
                f"excess={_fmt_pct(v.excess_random_mean, signed=True)} "
                f"{_fmt_ci(v.excess_ci_low, v.excess_ci_high)}"
            )
    elif inconclusive:
        lines.append(
            f"**INCONCLUSIVE ({len(inconclusive)} / {len(holdout_variants)} "
            "reliable holdout variants; 0 PASS)** — positive point estimate "
            "beating random with 80% cluster CI > 0, but did not meet full 95% "
            "PASS criteria (do not enable live/demo trading; extend sample window):"
        )
        for v in inconclusive:
            lines.append(
                f"- `{v.entry_kind} / {v.exit_kind} / {v.filter_kind}`: "
                f"n={v.n} ({v.n_days}d), mean={_fmt_pct(v.mean, signed=True)}, "
                f"80% CI={_fmt_ci(v.ci80_low, v.ci80_high)}, "
                f"excess={_fmt_pct(v.excess_random_mean, signed=True)} "
                f"{_fmt_ci(v.excess_ci80_low, v.excess_ci80_high)}"
            )
    else:
        lines.append(
            "**FAIL (no edge shown)** — zero reliable holdout variants reached "
            "PASS or INCONCLUSIVE."
        )

    lines.extend(["", "## Part A — Library Stats (Causal Anchors)", ""])
    lines.append("### Anchor Coverage & Skip Counts")
    lines.append("")
    lines.append(
        "| Anchor | Total | Reached | Never Reached | Anchor Gap Skip | "
        "72h n | 72h Gap | 72h Censored | 7d n | 7d Gap | 7d Censored |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for kind in ("primary", "secondary"):
        c = part_a["counts"][kind]
        lines.append(
            f"| {kind} | {c['total']} | {c['reached']} | {c['never_reached']} | "
            f"{c['anchor_gap_skipped']} | {c['n_72h']} | {c['gap_skipped_72h']} | "
            f"{c['censored_72h']} | {c['n_7d']} | {c['gap_skipped_7d']} | "
            f"{c['censored_7d']} |"
        )

    for kind in ("primary", "secondary"):
        for horizon in HORIZONS_HOURS:
            label = "72 h" if horizon == 72 else "7 d"
            lines.extend(["", f"### {kind.title()} Anchor — {label} Outcomes", ""])
            lines.append(
                "| Split | Type | n | Max Further Rise med (p25 / p75) | "
                "new_high_10 | Max Fall med (p25 / p75) | "
                "End Return med (p25 / p75) | Short Funding 8h (4h / <-5bps 2h) |"
            )
            lines.append("|---|---|---:|---|---:|---|---|---|")
            for row in part_a["rows"]:
                if row["anchor_kind"] != kind or row["horizon_hours"] != horizon:
                    continue
                mfr = (
                    f"{_fmt_pct(row['max_further_rise_median'], signed=True)} "
                    f"({_fmt_pct(row['max_further_rise_p25'], signed=True)} / "
                    f"{_fmt_pct(row['max_further_rise_p75'], signed=True)})"
                )
                mf = (
                    f"{_fmt_pct(row['max_fall_median'], signed=True)} "
                    f"({_fmt_pct(row['max_fall_p25'], signed=True)} / "
                    f"{_fmt_pct(row['max_fall_p75'], signed=True)})"
                )
                er = (
                    f"{_fmt_pct(row['end_return_median'], signed=True)} "
                    f"({_fmt_pct(row['end_return_p25'], signed=True)} / "
                    f"{_fmt_pct(row['end_return_p75'], signed=True)})"
                )
                sf = (
                    f"{_fmt_pct(row['short_funding_median'], signed=True)} "
                    f"({_fmt_pct(row['short_funding_4h_median'], signed=True)} / "
                    f"{_fmt_pct(row['short_funding_2h_neg_median'], signed=True)})"
                )
                lines.append(
                    f"| {row['split']} | {row['cycle_type']} | {row['n']} | "
                    f"{mfr} | {_fmt_pct(row['new_high_10_rate'])} | {mf} | "
                    f"{er} | {sf} |"
                )

    lines.extend(
        [
            "",
            "## Part B — Matcher Check (7 d Max Fall & new_high_10)",
            "",
            "- Eligible primary-anchor cycles with 7 d outcome: "
            f"{part_b['total_eligible']}",
            f"- Skipped due to pool < {POOL_MIN_SIZE}: {part_b['skipped_small_pool']}",
            f"- Skipped due to missing rise_pct: {part_b['skipped_no_rise']}",
            "- Negative diff = model has lower error than rise-bucket baseline.",
            "",
        ]
    )
    for split_name in ("explore", "holdout", "all"):
        lines.extend([f"### Matcher Metrics — {split_name}", ""])
        lines.append(
            "| Model | n | MAE | Base MAE | MAE Diff (95% CI) | "
            "Brier | Base Brier | Brier Diff (95% CI) |"
        )
        lines.append("|---|---:|---:|---:|---|---:|---:|---|")
        for row in part_b["metrics"]:
            if row.split != split_name:
                continue
            mae_d = (
                f"{_fmt_num(row.mae_diff)} "
                f"{_fmt_ci(row.mae_diff_ci_low, row.mae_diff_ci_high, pct=False)}"
            )
            bs_d = (
                f"{_fmt_num(row.brier_diff)} "
                f"{_fmt_ci(row.brier_diff_ci_low, row.brier_diff_ci_high, pct=False)}"
            )
            lines.append(
                f"| {row.model} | {row.n} | {_fmt_num(row.mae)} | "
                f"{_fmt_num(row.baseline_mae)} | {mae_d} | {_fmt_num(row.brier)} | "
                f"{_fmt_num(row.baseline_brier)} | {bs_d} |"
            )
        lines.append("")

    lines.extend(["## Part C — Short Trade Replay (12 Variants)", ""])
    if part_c_skips:
        skip_str = ", ".join(
            f"{k}={v}" for k, v in sorted(part_c_skips.items()) if v > 0
        )
        lines.append(f"- Skipped entries / exits: {skip_str or 'none'}")
    else:
        lines.append("- Skipped entries / exits: none")
    lines.append(
        "- Random-short peers forced closed at last available price: "
        f"{peer_forced_last_close}"
    )
    lines.append("")

    for split_name in SPLITS:
        lines.extend([f"### Short Replay — {split_name.title()}", ""])
        lines.append(
            "| Entry | Exit | Filter | n (days) | Mean 8h | Mean 4h | "
            "Mean <-5bps 2h | Median | Win | 95% Cluster CI | "
            "Excess vs Rand (95% CI) | F1-F0 (95% CI) | SL/TP/Time | "
            "Pool<20 | F1 Skip | Bonf12 | Verdict |"
        )
        lines.append(
            "|---|---|---|---:|---:|---:|---:|---:|---:|---|---|---|---|"
            "---:|---:|---|---|"
        )
        for v in part_c_summaries:
            if v.split != split_name:
                continue
            exits = (
                f"{_fmt_pct(v.share_sl)} / {_fmt_pct(v.share_tp)} / "
                f"{_fmt_pct(v.share_time)}"
                if v.n > 0
                else "—"
            )
            ex_col = (
                f"{_fmt_pct(v.excess_random_mean, signed=True)} "
                f"{_fmt_ci(v.excess_ci_low, v.excess_ci_high)}"
                if v.excess_random_mean is not None
                else "—"
            )
            if v.filter_kind == "F0_none":
                f1_col = "self"
            elif v.f1_f0_mean is not None:
                f1_col = (
                    f"{_fmt_pct(v.f1_f0_mean, signed=True)} "
                    f"{_fmt_ci(v.f1_f0_ci_low, v.f1_f0_ci_high)}"
                )
            else:
                f1_col = "—"
            if v.split == "holdout":
                bonf_col = "PASS" if v.bonferroni_pass else "no"
            else:
                bonf_col = "—"
            verdict_col = v.verdict
            if (
                v.split == "holdout"
                and e1_unreliable
                and v.entry_kind == "E1_top_watch"
            ):
                verdict_col = f"{v.verdict} (UNRELIABLE)"
            lines.append(
                f"| {v.entry_kind} | {v.exit_kind} | {v.filter_kind} | "
                f"{v.n} ({v.n_days}) | {_fmt_pct(v.mean, signed=True)} | "
                f"{_fmt_pct(v.mean_4h, signed=True)} | "
                f"{_fmt_pct(v.mean_2h_neg, signed=True)} | "
                f"{_fmt_pct(v.median, signed=True)} | {_fmt_pct(v.win_rate)} | "
                f"{_fmt_ci(v.ci_low, v.ci_high)} | {ex_col} | {f1_col} | "
                f"{exits} | {v.small_pool_trades} | {v.filtered_out} | "
                f"{bonf_col} | {verdict_col} |"
            )
        lines.append("")

    # Data Revision & E1 Live Audit section
    lines.extend(["## Data Revision & E1 Replay vs Live Audit", ""])
    if e1_audit is not None:
        win_str = (
            f"{e1_audit.overlap_start.isoformat()} → {e1_audit.overlap_end.isoformat()}"
            if e1_audit.overlap_start and e1_audit.overlap_end
            else "no live signals"
        )
        status_label = "UNRELIABLE (< 80% overlap)" if e1_audit.unreliable else "OK"
        lines.extend(
            [
                f"- **Live `top_watch_signals` overlap window**: {win_str}",
                "- **Counts (±5 min, same symbol, cycle-scoped)**: "
                f"live (in-cycle first)={e1_audit.n_live}, "
                f"replayed E1={e1_audit.n_replay}, matched={e1_audit.n_matched} "
                f"(auxiliary all-market live={e1_audit.n_live_all_market})",
                f"- **Precision / Recall**: {_fmt_pct(e1_audit.precision)} / "
                f"{_fmt_pct(e1_audit.recall)}",
                "- **Ghost-signal share (replay without live)**: "
                f"{_fmt_pct(e1_audit.ghost_share)}",
                f"- **E1 Reliability**: **{status_label}**",
                "",
            ]
        )
        if e1_audit.return_split:
            lines.append("### E1 Return Split: Live-Matched vs Ghost Signals (F0)")
            lines.append("")
            lines.append("| Exit | Group | n | Mean | Median | Win Rate |")
            lines.append("|---|---|---:|---:|---:|---:|")
            for exit_kind in EXIT_KINDS:
                for group in ("matched", "ghost"):
                    stats = e1_audit.return_split.get(exit_kind, {}).get(group, {})
                    lines.append(
                        f"| {exit_kind} | {group} | {stats.get('n', 0)} | "
                        f"{_fmt_pct(stats.get('mean'), signed=True)} | "
                        f"{_fmt_pct(stats.get('median'), signed=True)} | "
                        f"{_fmt_pct(stats.get('win_rate'))} |"
                    )
            lines.append("")
    else:
        lines.append("- Live `top_watch_signals` audit: not supplied.")
        lines.append("")

    if late_liq is not None:
        liq_win = (
            f"{late_liq.window_start.isoformat()} → {late_liq.window_end.isoformat()}"
            if late_liq.window_start and late_liq.window_end
            else "last 7 days"
        )
        lines.extend(
            [
                "### Raw `liquidations` Late Arrival (> 5 min) — Last 7 Days",
                "",
                f"- **Window**: {liq_win} ({late_liq.symbol_count} symbols)",
                "- **Late events (`receipt_timestamp - time > 5m`)**: "
                f"{late_liq.late_events} / {late_liq.total_events} "
                f"({_fmt_pct(late_liq.late_event_share)})",
                "- **Exact per-symbol USD late share** (`contract_size` cancels "
                "within symbol): median "
                f"{_fmt_pct(late_liq.median_symbol_usd_late_share)}, "
                f"mean {_fmt_pct(late_liq.mean_symbol_usd_late_share)}",
                "",
            ]
        )

    return "\n".join(lines).rstrip() + "\n"

"""Causal case-anchor library, 1m/hourly X2 & E1a labeling, and similarity scoring.

Ports Study 29 (decision 38, step 3) faithfully with zero look-ahead:
- Long anchors: up cycles (not BTC/ETH) at trigger_at + {0,6,12,24,36,48}h where
  close >= 0.85 * running_high and real evaluate_squeeze_phase has no active top.
- Short anchors: first close <= 0.95 * running_high H after closing above it;
  once per (cycle_id, ref_high_at); false tops kept.
- Features strictly use feature_hourly rows <= anchor_hour.
- Neighbours enter the pool only when anchor_hour + 49h 15m <= query_time
  (matured_at <= query_time), excluding same cycle and same symbol within 72h.
- Locked scoring rule (never auto-tuned): k=15, >= 30 distinct pool cycles,
  >= 4 shared features, 1 closest neighbour per cycle, percentile ranks from pool
  only, fire = win_share >= 0.60 and mean_net > +1.0% and mean_excess > 0.
"""

from __future__ import annotations

import json
import math
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel

from backend.binance.features import is_pre_live_cycle
from backend.features.hourly import HOUR, floor_hour
from backend.opportunities.common import (
    ENTRY_PRICES_SQL,
    EXCLUDED_SYMBOLS,
    H48,
    finite,
    positive,
)
from backend.opportunities.cycle_watch import (
    compute_paper_short_alt_baseline,
    evaluate_squeeze_phase,
    score_paper_short_e1a,
)
from backend.opportunities.exit_signals import (
    FORCE_CUSTOM_PLAN_SQL,
    load_historical_exit_events,
)

LOCK = 420228
K = 15
MIN_POOL_CYCLES = 30
MIN_SHARED_FEATURES = 4
FIRE_WIN_SHARE = 0.60
FIRE_MIN_NET = 0.010
FIRE_MIN_EXCESS = 0.0
MATURITY_DELAY = timedelta(hours=49, minutes=15)
SAME_SYMBOL_EXCLUSION = timedelta(hours=72)
LONG_CHECKPOINTS: tuple[int, ...] = (0, 6, 12, 24, 36, 48)
LONG_NEAR_HIGH_FRAC = 0.85
SHORT_DROP_FRAC = 0.95
LONG_FEATURES: tuple[str, ...] = ("rise", "lhrs", "oi_chg", "fund_bps", "ls", "liq")
SHORT_FEATURES: tuple[str, ...] = (*LONG_FEATURES, "dd")
ROUND_TRIP_FEE = 0.003
HOURLY_LONG_SL = 0.10
HOURLY_SHORT_SL = 0.20
MIN_COVERAGE_RATIO = 0.95
MIN_VOL_P0_HOURS = 100
HOURLY_LABEL_BATCH = 10
HOURLY_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"
REVIEW_DATE = "2027-01-25"
SAMPLE_MIN_N = 30
SAMPLE_BADGE = "样本不足"

AnchorSide = Literal["long", "short"]
LabelBasis = Literal["hourly_backfill", "1m_live"]
QueryKind = Literal["anchor", "t4_candidate", "long_candidate"]

LATEST_PUBLISHED_HOUR_SQL = """
SELECT max(hour)
FROM feature_hourly
WHERE hour <= $1
"""

HOURLY_ACTIVE_CYCLES_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, end_at, end_reason, evaluated_at
FROM library_cycles
WHERE direction = 'up'
  AND status <> 'superseded'
  AND coalesce(end_reason, '') <> 'unverified'
  AND symbol <> ALL($1::text[])
  AND trigger_at <= $2
  AND (status = 'open' OR end_at >= $3)
ORDER BY id
"""

BINANCE_HOURLY_ACTIVE_CYCLES_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, end_at, end_reason, evaluated_at,
       prior_high_close, breakout_at
FROM library_cycles
WHERE direction = 'up'
  AND status <> 'superseded'
  AND coalesce(end_reason, '') <> 'unverified'
  AND symbol <> ALL($1::text[])
  AND trigger_at <= $2
  AND (status = 'open' OR end_at >= $3)
  AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)
ORDER BY id
"""

SYMBOL_HOURLY_RANGE_SQL = """
SELECT hour, open, high, low, close, volume_usd, oi_usd, funding_avg,
       funding_minutes, account_ls_last, basis_avg, long_liq_usd, short_liq_usd,
       final_minutes
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2
  AND hour <= $3
ORDER BY hour
"""

INSERT_CASE_ANCHOR_SQL = """
INSERT INTO case_anchors (
    side, symbol, cycle_id, anchor_kind, anchor_hour,
    ref_high, ref_high_at, features
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
ON CONFLICT DO NOTHING
RETURNING id
"""

UNLABELED_MATURED_ANCHORS_SQL = """
SELECT id, side, symbol, cycle_id, anchor_kind, anchor_hour, ref_high, ref_high_at
FROM case_anchors
WHERE matured_at IS NULL
  AND label_reason IS NULL
  AND anchor_hour + interval '49 hours 15 minutes' <= $1
ORDER BY anchor_hour ASC, id ASC
LIMIT $2
"""

UPDATE_ANCHOR_LABEL_SQL = """
UPDATE case_anchors
SET entry_price = $2,
    label_net = $3,
    label_alt = $4,
    label_excess = $5,
    label_reason = $6,
    label_basis = $7,
    matured_at = $8
WHERE id = $1
  AND matured_at IS NULL
  AND label_reason IS NULL
"""

MATURED_POOL_SQL = """
SELECT id, side, symbol, cycle_id, anchor_hour, features,
       label_net, label_excess, label_basis, matured_at
FROM case_anchors
WHERE side = $1
  AND matured_at IS NOT NULL
  AND matured_at <= $2
  AND label_net IS NOT NULL
  AND label_excess IS NOT NULL
ORDER BY anchor_hour ASC, id ASC
"""

UNSCORED_RECENT_ANCHORS_SQL = """
SELECT a.id, a.side, a.symbol, a.cycle_id, a.anchor_hour, a.features
FROM case_anchors a
LEFT JOIN case_signals s
  ON s.query_kind = 'anchor' AND s.ref = a.id::text
WHERE s.id IS NULL
  AND a.anchor_hour >= $1
ORDER BY a.anchor_hour ASC, a.id ASC
LIMIT $2
"""

EXISTING_SIGNALS_BY_REFS_SQL = """
SELECT query_kind, ref, side, symbol, cycle_id, query_hour, k, pool_cycles,
       neighbours, win_share, mean_net, mean_excess, fire
FROM case_signals
WHERE query_kind = $1
  AND ref = ANY($2::text[])
"""

INSERT_CASE_SIGNAL_SQL = """
INSERT INTO case_signals (
    scored_at, query_hour, side, symbol, cycle_id, query_kind, ref,
    k, pool_cycles, neighbours, win_share, mean_net, mean_excess, fire
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7,
    $8, $9, $10::jsonb, $11, $12, $13, $14
)
ON CONFLICT (query_kind, ref) DO NOTHING
RETURNING id
"""

CYCLE_META_BY_IDS_SQL = """
SELECT id, symbol, start_at, start_price, trigger_at, extreme_price
FROM library_cycles
WHERE id = ANY($1::bigint[])
"""

CASE_SIGNALS_SUMMARY_ROWS_SQL = """
SELECT s.side, s.query_kind, s.fire,
       CASE
           WHEN s.query_kind = 'anchor' THEN a.label_basis
           WHEN s.query_kind = 't4_candidate' THEN
               CASE WHEN cte.short_filled_at IS NOT NULL THEN '1m_live' END
           ELSE NULL
       END AS label_basis,
       CASE
           WHEN s.query_kind = 'anchor' THEN a.label_net
           WHEN s.query_kind = 't4_candidate' THEN cte.short_net
           ELSE NULL
       END AS outcome_net,
       CASE
           WHEN s.query_kind = 'anchor' THEN a.label_excess
           WHEN s.query_kind = 't4_candidate' THEN
               CASE
                   WHEN cte.short_net IS NOT NULL AND cte.short_alt_net IS NOT NULL
                   THEN cte.short_net - cte.short_alt_net
                   ELSE NULL
               END
           ELSE NULL
       END AS outcome_excess,
       CASE
           WHEN s.query_kind = 'anchor' THEN a.matured_at
           WHEN s.query_kind = 't4_candidate' THEN cte.short_filled_at
           ELSE NULL
       END AS matured_at
FROM case_signals s
LEFT JOIN case_anchors a
  ON s.query_kind = 'anchor' AND a.id::text = s.ref
LEFT JOIN cycle_type_events cte
  ON s.query_kind = 't4_candidate' AND cte.id::text = s.ref
"""


@dataclass(frozen=True, slots=True)
class AnchorSpec:
    side: AnchorSide
    symbol: str
    cycle_id: int
    anchor_kind: str
    anchor_hour: datetime
    ref_high: float | None
    ref_high_at: datetime | None
    features: dict[str, float | None]


@dataclass(frozen=True, slots=True)
class CaseScore:
    side: AnchorSide
    symbol: str
    cycle_id: int | None
    query_hour: datetime
    k: int
    pool_cycles: int
    neighbours: list[dict[str, Any]]
    win_share: float
    mean_net: float
    mean_excess: float
    fire: bool


class CaseBasisStats(BaseModel):
    matured_fires_n: int = 0
    win_rate: float | None = None
    mean_net: float | None = None
    mean_excess: float | None = None
    sample_insufficient: bool = True
    badge: str | None = SAMPLE_BADGE


class CaseSideSummary(BaseModel):
    side: AnchorSide
    scored_n: int = 0
    fires_n: int = 0
    live_1m: CaseBasisStats = CaseBasisStats()
    hourly_backfill: CaseBasisStats = CaseBasisStats()


class CaseSignalsSummary(BaseModel):
    review_date: str = REVIEW_DATE
    min_n: int = SAMPLE_MIN_N
    k: int = K
    min_pool_cycles: int = MIN_POOL_CYCLES
    long: CaseSideSummary = CaseSideSummary(side="long")
    short: CaseSideSummary = CaseSideSummary(side="short")


def _parse_json(raw: Any, default: Any) -> Any:
    if raw is None:
        return default
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return default
    return raw


def _pos_or(primary: Any, fallback: Any) -> float | None:
    if positive(primary):
        return float(primary)
    return float(fallback) if positive(fallback) else None


def compute_vol_p0(
    hourly_bars: Sequence[Mapping[str, Any]],
    start_at: datetime,
) -> float | None:
    """Mean hourly volume_usd over [start_at - 168h, start_at - 1h] (>= 100 bars)."""
    lo = start_at - 168 * HOUR
    hi = start_at - HOUR
    vols = [
        float(b["volume_usd"])
        for b in hourly_bars
        if lo <= b["hour"] <= hi and positive(b.get("volume_usd"))
    ]
    return sum(vols) / len(vols) if len(vols) >= MIN_VOL_P0_HOURS else None


def compute_anchor_features(
    hourly_bars: Sequence[Mapping[str, Any]],
    *,
    start_at: datetime,
    start_price: float | None,
    anchor_hour: datetime,
    ref_high: float | None,
    side: AnchorSide,
) -> dict[str, float | None] | None:
    """Compute causal features strictly from hourly rows <= anchor_hour (Study 29)."""
    bars = sorted(
        (b for b in hourly_bars if b["hour"] <= anchor_hour),
        key=lambda b: b["hour"],
    )
    by_hour = {b["hour"]: b for b in bars}
    r = by_hour.get(anchor_hour)
    if r is None or not positive(r.get("close")):
        return None
    close = float(r["close"])
    names = SHORT_FEATURES if side == "short" else LONG_FEATURES
    out: dict[str, float | None] = dict.fromkeys(names)

    if positive(start_price):
        out["rise"] = round(close / float(start_price) - 1.0, 6)
    elapsed_h = max(0.0, (anchor_hour - start_at).total_seconds() / 3600.0)
    out["lhrs"] = round(math.log1p(elapsed_h), 6)

    b0 = by_hour.get(start_at)
    if (
        b0 is not None
        and positive(b0.get("oi_usd"))
        and positive(b0.get("close"))
        and positive(r.get("oi_usd"))
    ):
        oi_now = float(r["oi_usd"]) / close
        oi_start = float(b0["oi_usd"]) / float(b0["close"])
        out["oi_chg"] = round(oi_now / oi_start - 1.0, 6)

    f_lo = anchor_hour - 23 * HOUR
    fz = [
        float(x["funding_avg"])
        for x in bars
        if f_lo <= x["hour"] <= anchor_hour and finite(x.get("funding_avg")) is not None
    ]
    if fz:
        out["fund_bps"] = round(1e4 * sum(fz) / len(fz), 4)

    ls_val = finite(r.get("account_ls_last"))
    out["ls"] = round(ls_val, 6) if ls_val is not None else None

    if b0 is not None:
        sl = sum(
            max(0.0, float(x.get("short_liq_usd") or 0.0))
            for x in bars
            if start_at <= x["hour"] <= anchor_hour
        )
        ll = sum(
            max(0.0, float(x.get("long_liq_usd") or 0.0))
            for x in bars
            if start_at <= x["hour"] <= anchor_hour
        )
        out["liq"] = round(math.log1p(sl) - math.log1p(ll), 6)

    if side == "short" and positive(ref_high):
        out["dd"] = round(close / float(ref_high) - 1.0, 6)

    return out


def detect_cycle_anchors(
    cycle: Mapping[str, Any],
    hourly_bars: Sequence[Mapping[str, Any]],
    *,
    vol_p0: float | None = None,
    min_hour: datetime | None = None,
    max_hour: datetime | None = None,
) -> list[AnchorSpec]:
    """Detect causal long and short anchors on one up-cycle using rows <= h only."""
    symbol = str(cycle["symbol"])
    if symbol in EXCLUDED_SYMBOLS:
        return []
    if cycle.get("direction", "up") != "up" or cycle.get("end_reason") == "unverified":
        return []

    cycle_id = int(cycle["id"])
    start_at: datetime = cycle["start_at"]
    trigger_at: datetime = cycle["trigger_at"]
    prior_high_close = (
        cycle["prior_high_close"] if "prior_high_close" in cycle else None
    )
    breakout_at: datetime | None = (
        cycle["breakout_at"] if "breakout_at" in cycle else None
    )
    if prior_high_close is not None:
        if breakout_at is None:
            return []
        emit_start = max(trigger_at, breakout_at)
    else:
        emit_start = trigger_at
    start_price = finite(cycle.get("start_price"))
    end_at: datetime | None = cycle.get("end_at")
    status = cycle.get("status")

    ordered = sorted(hourly_bars, key=lambda b: b["hour"])
    if not ordered:
        return []

    eff_vol_p0 = vol_p0 if vol_p0 is not None else compute_vol_p0(ordered, start_at)
    pre_bars = [b for b in ordered if start_at - 24 * HOUR <= b["hour"] < start_at]
    cycle_bars = [
        b
        for b in ordered
        if b["hour"] >= start_at
        and (status == "open" or end_at is None or b["hour"] <= end_at)
        and (max_hour is None or b["hour"] <= max_hour)
    ]
    if not cycle_bars:
        return []

    anchors: list[AnchorSpec] = []
    running_high: float | None = None
    running_high_at: datetime | None = None
    above_for_high: dict[datetime, bool] = {}
    emitted_short_highs: set[datetime] = set()
    emitted_long_kinds: set[str] = set()
    prefix_bars: list[Mapping[str, Any]] = []

    for bar in cycle_bars:
        h: datetime = bar["hour"]
        prefix_bars.append(bar)
        high_val = _pos_or(bar.get("high"), bar.get("close"))
        if high_val is not None and (running_high is None or high_val > running_high):
            running_high = high_val
            running_high_at = h

        close_val = finite(bar.get("close"))
        if not positive(close_val) or running_high is None or running_high_at is None:
            continue
        assert close_val is not None

        in_emit_window = h >= emit_start and (min_hour is None or h >= min_hour)

        # Short anchor tracking must run from start_at so above_for_high is causal.
        above_95 = close_val > SHORT_DROP_FRAC * running_high
        if above_95:
            above_for_high[running_high_at] = True
        elif (
            above_for_high.get(running_high_at)
            and running_high_at not in emitted_short_highs
        ):
            emitted_short_highs.add(running_high_at)
            if in_emit_window:
                feats = compute_anchor_features(
                    [*pre_bars, *prefix_bars],
                    start_at=start_at,
                    start_price=start_price,
                    anchor_hour=h,
                    ref_high=running_high,
                    side="short",
                )
                if feats is not None:
                    anchors.append(
                        AnchorSpec(
                            side="short",
                            symbol=symbol,
                            cycle_id=cycle_id,
                            anchor_kind="drop95",
                            anchor_hour=h,
                            ref_high=running_high,
                            ref_high_at=running_high_at,
                            features=feats,
                        )
                    )

        if not in_emit_window:
            continue

        # Long checkpoints at trigger_at + {0, 6, 12, 24, 36, 48}h
        diff_sec = (h - trigger_at).total_seconds()
        if diff_sec >= 0 and diff_sec % 3600 == 0:
            chk_h = int(diff_sec // 3600)
            kind = f"chk{chk_h}"
            if (
                chk_h in LONG_CHECKPOINTS
                and kind not in emitted_long_kinds
                and close_val >= LONG_NEAR_HIGH_FRAC * running_high
            ):
                phase = evaluate_squeeze_phase(
                    prefix_bars,
                    start_at,
                    h,
                    now=h + HOUR,
                    start_price=start_price,
                    vol_p0=eff_vol_p0,
                )
                if phase.get("top_type") is None:
                    feats = compute_anchor_features(
                        [*pre_bars, *prefix_bars],
                        start_at=start_at,
                        start_price=start_price,
                        anchor_hour=h,
                        ref_high=running_high,
                        side="long",
                    )
                    if feats is not None:
                        emitted_long_kinds.add(kind)
                        anchors.append(
                            AnchorSpec(
                                side="long",
                                symbol=symbol,
                                cycle_id=cycle_id,
                                anchor_kind=kind,
                                anchor_hour=h,
                                ref_high=running_high,
                                ref_high_at=running_high_at,
                                features=feats,
                            )
                        )

    return anchors


def label_long_hourly_x2(
    hourly_bars: Sequence[Mapping[str, Any]],
    *,
    anchor_hour: datetime,
    start_at: datetime,
    start_price: float | None,
    vol_p0: float | None = None,
) -> dict[str, Any]:
    """Hourly X2 label for backfill (SL -10% / top or !near_high exit / 48h)."""
    entry_hour = anchor_hour + HOUR
    end_hour = anchor_hour + 48 * HOUR
    ordered = sorted(hourly_bars, key=lambda b: b["hour"])
    by_hour = {b["hour"]: b for b in ordered}
    entry_bar = by_hour.get(entry_hour)
    if entry_bar is None or not positive(entry_bar.get("open")):
        return {"entry_price": None, "net": None, "reason": "censored"}
    window = [b for b in ordered if entry_hour <= b["hour"] <= end_hour]
    if len(window) / 48.0 < MIN_COVERAGE_RATIO or end_hour not in by_hour:
        return {"entry_price": None, "net": None, "reason": "censored"}

    entry = float(entry_bar["open"])
    stop = entry * (1.0 - HOURLY_LONG_SL)
    prefix = [b for b in ordered if start_at <= b["hour"] < entry_hour]
    gross: float | None = None
    reason = "time"
    exit_idx = len(window) - 1

    for idx, bar in enumerate(window):
        prefix.append(bar)
        lo = _pos_or(bar.get("low"), bar.get("close"))
        if lo is not None and lo <= stop:
            gross = -HOURLY_LONG_SL
            reason = "sl"
            exit_idx = idx
            break
        phase = evaluate_squeeze_phase(
            prefix,
            start_at,
            bar["hour"],
            now=bar["hour"] + HOUR,
            start_price=start_price,
            vol_p0=vol_p0,
        )
        if phase.get("top_type") is not None or not phase.get("near_high"):
            c = finite(bar.get("close"))
            if not positive(c):
                return {"entry_price": entry, "net": None, "reason": "censored"}
            assert c is not None
            gross = c / entry - 1.0
            reason = "top_exit"
            exit_idx = idx
            break

    if gross is None:
        last_close = finite(window[-1].get("close"))
        if not positive(last_close):
            return {"entry_price": entry, "net": None, "reason": "censored"}
        assert last_close is not None
        gross = last_close / entry - 1.0

    carry = (
        -sum(
            float(b["funding_avg"])
            for b in window[: exit_idx + 1]
            if finite(b.get("funding_avg")) is not None
        )
        / 8.0
    )
    return {
        "entry_price": entry,
        "net": gross - ROUND_TRIP_FEE + carry,
        "reason": reason,
    }


def label_short_hourly_e1a(
    hourly_bars: Sequence[Mapping[str, Any]],
    *,
    anchor_hour: datetime,
    ref_high: float | None,
) -> dict[str, Any]:
    """Hourly E1a label for backfill (stop=min(ref_high, entry*1.20), 48h, no TP)."""
    entry_hour = anchor_hour + HOUR
    end_hour = anchor_hour + 48 * HOUR
    ordered = sorted(hourly_bars, key=lambda b: b["hour"])
    by_hour = {b["hour"]: b for b in ordered}
    entry_bar = by_hour.get(entry_hour)
    if entry_bar is None or not positive(entry_bar.get("open")):
        return {"entry_price": None, "net": None, "reason": "censored"}
    window = [b for b in ordered if entry_hour <= b["hour"] <= end_hour]
    if len(window) / 48.0 < MIN_COVERAGE_RATIO or end_hour not in by_hour:
        return {"entry_price": None, "net": None, "reason": "censored"}

    entry = float(entry_bar["open"])
    stop = (
        min(float(ref_high), entry * (1.0 + HOURLY_SHORT_SL))
        if positive(ref_high)
        else entry * (1.0 + HOURLY_SHORT_SL)
    )
    if stop <= entry:
        return {"entry_price": entry, "net": None, "reason": "skipped_entry_ge_high"}

    gross: float | None = None
    reason = "time"
    exit_idx = len(window) - 1
    for idx, bar in enumerate(window):
        hi = _pos_or(bar.get("high"), bar.get("close"))
        if hi is not None and hi >= stop:
            gross = 1.0 - stop / entry
            reason = "stop"
            exit_idx = idx
            break
    if gross is None:
        last_close = finite(window[-1].get("close"))
        if not positive(last_close):
            return {"entry_price": entry, "net": None, "reason": "censored"}
        assert last_close is not None
        gross = 1.0 - last_close / entry

    carry = (
        sum(
            float(b["funding_avg"])
            for b in window[: exit_idx + 1]
            if finite(b.get("funding_avg")) is not None
        )
        / 8.0
    )
    return {
        "entry_price": entry,
        "net": gross - ROUND_TRIP_FEE + carry,
        "reason": reason,
    }


def _percentile_rank(sorted_vals: list[float], value: float | None) -> float | None:
    if value is None or not sorted_vals:
        return None
    return (bisect_left(sorted_vals, value) + bisect_right(sorted_vals, value)) / (
        2.0 * len(sorted_vals)
    )


def score_query(
    *,
    side: AnchorSide,
    symbol: str,
    cycle_id: int | None,
    query_hour: datetime,
    query_features: Mapping[str, Any],
    pool_anchors: Sequence[Mapping[str, Any]],
    query_time: datetime | None = None,
) -> CaseScore | None:
    """Score one query against matured same-side anchors (locked k=15 rule)."""
    qt = query_time or query_hour
    names = SHORT_FEATURES if side == "short" else LONG_FEATURES

    # Filter strictly to matured same-side anchors with valid outcomes.
    matured: list[dict[str, Any]] = []
    for raw in pool_anchors:
        if raw.get("side") != side:
            continue
        mat = raw.get("matured_at")
        if mat is None or mat > qt:
            continue
        net = finite(raw.get("label_net"))
        ex = finite(raw.get("label_excess"))
        if net is None or ex is None:
            continue
        feats = _parse_json(raw.get("features"), {}) or {}
        matured.append(
            {
                "id": int(raw["id"]),
                "symbol": str(raw["symbol"]),
                "cycle_id": int(raw["cycle_id"]),
                "anchor_hour": raw["anchor_hour"],
                "features": feats,
                "label_net": net,
                "label_excess": ex,
            }
        )

    pool_cycles = len({a["cycle_id"] for a in matured})
    if pool_cycles < MIN_POOL_CYCLES:
        return None

    # Build empirical percentile distributions strictly from the matured pool.
    dists: dict[str, list[float]] = {n: [] for n in names}
    for a in matured:
        f = a["features"]
        for n in names:
            v = finite(f.get(n))
            if v is not None:
                dists[n].append(v)
    for vals in dists.values():
        vals.sort()

    qr = {n: _percentile_rank(dists[n], finite(query_features.get(n))) for n in names}

    # Find closest neighbour per cycle, excluding same cycle & same symbol within 72h.
    best_per_cycle: dict[int, tuple[float, dict[str, Any]]] = {}
    for a in matured:
        if cycle_id is not None and a["cycle_id"] == cycle_id:
            continue
        gap_sec = abs((query_hour - a["anchor_hour"]).total_seconds())
        if a["symbol"] == symbol and gap_sec < SAME_SYMBOL_EXCLUSION.total_seconds():
            continue
        af = a["features"]
        diffs: list[float] = []
        for n in names:
            qv = qr[n]
            if qv is None:
                continue
            av = _percentile_rank(dists[n], finite(af.get(n)))
            if av is not None:
                diffs.append((qv - av) ** 2)
        if len(diffs) < MIN_SHARED_FEATURES:
            continue
        dist = math.sqrt(sum(diffs) / len(diffs))
        cid = a["cycle_id"]
        prev = best_per_cycle.get(cid)
        if prev is None or (dist, a["id"]) < (prev[0], prev[1]["id"]):
            best_per_cycle[cid] = (dist, a)

    neighbours_ranked = sorted(
        best_per_cycle.values(), key=lambda pair: (pair[0], pair[1]["id"])
    )[:K]
    if len(neighbours_ranked) < K:
        return None

    nets = [a["label_net"] for _, a in neighbours_ranked]
    excesses = [a["label_excess"] for _, a in neighbours_ranked]
    win_share = sum(1 for v in nets if v > 0) / K
    mean_net = sum(nets) / K
    mean_excess = sum(excesses) / K
    fire = (
        win_share >= FIRE_WIN_SHARE
        and mean_net > FIRE_MIN_NET
        and mean_excess > FIRE_MIN_EXCESS
    )
    neighbours_json = [
        {"anchor_id": a["id"], "dist": round(dist, 6)} for dist, a in neighbours_ranked
    ]
    return CaseScore(
        side=side,
        symbol=symbol,
        cycle_id=cycle_id,
        query_hour=query_hour,
        k=K,
        pool_cycles=pool_cycles,
        neighbours=neighbours_json,
        win_share=round(win_share, 6),
        mean_net=round(mean_net, 6),
        mean_excess=round(mean_excess, 6),
        fire=fire,
    )


async def _label_anchor_1m_live(
    db: Any,
    anchor: Mapping[str, Any],
    *,
    hourly_cache: dict[datetime, dict[str, list[dict[str, Any]]]],
    long_alt_cache: dict[datetime, float | None],
    short_alt_cache: dict[datetime, float | None],
) -> bool:
    """Label one newly matured anchor using 1m_live X2 (long) or E1a (short)."""
    from backend.opportunities.slots import (
        X2_ALT_HOURLY_SQL,
        X2_HOLD,
        X2_MINUTE_PATH_SQL,
        compute_long_x2_alt_baseline,
        simulate_long_x2,
    )

    anchor_hour: datetime = anchor["anchor_hour"]
    entry_bar = anchor_hour + HOUR
    symbol = str(anchor["symbol"])
    side: AnchorSide = anchor["side"]
    excluded = list(EXCLUDED_SYMBOLS)

    entry_rows = await db.fetch(
        ENTRY_PRICES_SQL, [symbol], [entry_bar], entry_bar, entry_bar
    )
    entry_price = (
        float(entry_rows[0]["price_close"])
        if entry_rows and positive(entry_rows[0]["price_close"])
        else None
    )
    if not positive(entry_price):
        await db.execute(
            UPDATE_ANCHOR_LABEL_SQL,
            anchor["id"],
            None,
            None,
            None,
            None,
            "censored",
            "1m_live",
            None,
        )
        return False

    assert entry_price is not None
    minute_rows = [
        dict(r)
        for r in await db.fetch(
            X2_MINUTE_PATH_SQL, symbol, entry_bar, entry_bar + X2_HOLD
        )
    ]

    start_hour = entry_bar
    if start_hour not in hourly_cache:
        alt_rows = await db.fetch(
            X2_ALT_HOURLY_SQL, start_hour, start_hour + 47 * HOUR, excluded
        )
        by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for item in alt_rows:
            by_sym[item["symbol"]].append(dict(item))
        hourly_cache[start_hour] = by_sym
    by_sym = hourly_cache[start_hour]

    if side == "short":
        sim = score_paper_short_e1a(
            entry_price, finite(anchor.get("ref_high")), entry_bar, minute_rows
        )
        if start_hour not in short_alt_cache:
            short_alt_cache[start_hour] = compute_paper_short_alt_baseline(
                by_sym, start_hour
            )
        alt_net = short_alt_cache[start_hour]
    else:
        exit_events_map = await load_historical_exit_events(
            db, [symbol], entry_bar, entry_bar + H48
        )
        sim = simulate_long_x2(
            entry_price,
            entry_bar,
            minute_rows,
            exit_events_map.get(symbol, []),
        )
        if start_hour not in long_alt_cache:
            long_alt_cache[start_hour] = compute_long_x2_alt_baseline(
                by_sym, start_hour
            )
        alt_net = long_alt_cache[start_hour]

    net_val = finite(sim.get("net"))
    reason = str(sim.get("reason") or "censored")
    if net_val is None or alt_net is None:
        await db.execute(
            UPDATE_ANCHOR_LABEL_SQL,
            anchor["id"],
            entry_price,
            None,
            alt_net,
            None,
            reason,
            "1m_live",
            None,
        )
        return False

    matured_at = anchor_hour + MATURITY_DELAY
    await db.execute(
        UPDATE_ANCHOR_LABEL_SQL,
        anchor["id"],
        entry_price,
        net_val,
        alt_net,
        net_val - alt_net,
        reason,
        "1m_live",
        matured_at,
    )
    return True


async def run_case_anchors_hourly(
    db: Any, now: datetime, *, venue: str = "okx"
) -> dict[str, int]:
    """Hourly job (minute 18): create anchors, label matured, score new anchors."""
    await db.execute(HOURLY_TIMEOUT_SQL)
    await db.execute(FORCE_CUSTOM_PLAN_SQL)

    latest_cap = floor_hour(now) - HOUR
    latest_pub = await db.fetchval(LATEST_PUBLISHED_HOUR_SQL, latest_cap)
    created = 0
    if latest_pub is not None:
        active_sql = (
            BINANCE_HOURLY_ACTIVE_CYCLES_SQL
            if venue == "binance"
            else HOURLY_ACTIVE_CYCLES_SQL
        )
        cycles = await db.fetch(
            active_sql,
            list(EXCLUDED_SYMBOLS),
            latest_pub,
            latest_pub - 2 * HOUR,
        )
        for cyc in cycles:
            if is_pre_live_cycle(cyc["start_at"], venue=venue):
                continue
            bars = [
                dict(r)
                for r in await db.fetch(
                    SYMBOL_HOURLY_RANGE_SQL,
                    cyc["symbol"],
                    cyc["start_at"] - 168 * HOUR,
                    latest_pub,
                )
            ]
            specs = detect_cycle_anchors(
                dict(cyc),
                bars,
                min_hour=latest_pub,
                max_hour=latest_pub,
            )
            for spec in specs:
                inserted = await db.fetchval(
                    INSERT_CASE_ANCHOR_SQL,
                    spec.side,
                    spec.symbol,
                    spec.cycle_id,
                    spec.anchor_kind,
                    spec.anchor_hour,
                    spec.ref_high,
                    spec.ref_high_at,
                    json.dumps(spec.features, allow_nan=False),
                )
                if inserted is not None:
                    created += 1

    # Label newly matured anchors (anchor_hour + 49h 15m <= now) with 1m_live.
    due = await db.fetch(UNLABELED_MATURED_ANCHORS_SQL, now, HOURLY_LABEL_BATCH)
    labeled = 0
    if due:
        hourly_cache: dict[datetime, dict[str, list[dict[str, Any]]]] = {}
        long_alt_cache: dict[datetime, float | None] = {}
        short_alt_cache: dict[datetime, float | None] = {}
        for row in due:
            if await _label_anchor_1m_live(
                db,
                dict(row),
                hourly_cache=hourly_cache,
                long_alt_cache=long_alt_cache,
                short_alt_cache=short_alt_cache,
            ):
                labeled += 1

    # Score newly created unscored anchors (query_kind = 'anchor').
    unscored = await db.fetch(
        UNSCORED_RECENT_ANCHORS_SQL, now - timedelta(hours=72), 20
    )
    scored = 0
    if unscored:
        pools: dict[AnchorSide, list[dict[str, Any]]] = {}
        for row in unscored:
            side: AnchorSide = row["side"]
            if side not in pools:
                pools[side] = [
                    dict(p) for p in await db.fetch(MATURED_POOL_SQL, side, now)
                ]
            res = score_query(
                side=side,
                symbol=row["symbol"],
                cycle_id=int(row["cycle_id"]),
                query_hour=row["anchor_hour"],
                query_features=_parse_json(row["features"], {}) or {},
                pool_anchors=pools[side],
                query_time=now,
            )
            if res is None:
                continue
            sig_id = await db.fetchval(
                INSERT_CASE_SIGNAL_SQL,
                now,
                res.query_hour,
                res.side,
                res.symbol,
                res.cycle_id,
                "anchor",
                str(row["id"]),
                res.k,
                res.pool_cycles,
                json.dumps(res.neighbours, allow_nan=False),
                res.win_share,
                res.mean_net,
                res.mean_excess,
                res.fire,
            )
            if sig_id is not None:
                scored += 1

    return {"created": created, "labeled": labeled, "scored": scored}


async def score_slot_candidates(
    db: Any,
    *,
    short_t4_events: Sequence[Mapping[str, Any]],
    long_candidates: Sequence[Mapping[str, Any]],
    now: datetime,
    negative_cache: dict[tuple[str, str], datetime] | None = None,
    venue: str = "okx",
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Score new T4 short candidates and long candidates once each -> case_signals.

    Returns (t4_scores_by_ref, long_scores_by_ref), where each value is a dict
    containing {fire, win_share, mean_net, mean_excess, pool_cycles, k}.
    When ``negative_cache`` is provided, unscorable candidates (pool < 30, < 15
    neighbours, missing bars/features) are cached by ``(query_kind, ref)`` until
    ``floor_hour(now) + 1h`` so they are not re-queried every minute.
    """
    next_hour = floor_hour(now) + HOUR
    if negative_cache is not None:
        for key in [k for k, exp in negative_cache.items() if exp <= now]:
            del negative_cache[key]

    def _is_neg_cached(kind: str, ref: str) -> bool:
        if negative_cache is None:
            return False
        exp = negative_cache.get((kind, ref))
        return exp is not None and exp > now

    def _mark_neg(kind: str, ref: str) -> None:
        if negative_cache is not None:
            negative_cache[(kind, ref)] = next_hour

    active_t4 = [
        ev
        for ev in short_t4_events
        if ev.get("event_id") is not None
        and not _is_neg_cached("t4_candidate", str(ev["event_id"]))
    ]
    active_long = [
        c
        for c in long_candidates
        if c.get("cycle_id") is not None
        and c.get("rule")
        and not _is_neg_cached("long_candidate", f"{c['cycle_id']}:{c['rule']}")
    ]
    if not active_t4 and not active_long:
        return {}, {}

    t4_refs = sorted({str(ev["event_id"]) for ev in active_t4})
    long_refs = sorted({f"{c['cycle_id']}:{c['rule']}" for c in active_long})

    t4_map: dict[str, dict[str, Any]] = {}
    long_map: dict[str, dict[str, Any]] = {}

    if t4_refs:
        for row in await db.fetch(
            EXISTING_SIGNALS_BY_REFS_SQL, "t4_candidate", t4_refs
        ):
            t4_map[str(row["ref"])] = dict(row)
    if long_refs:
        for row in await db.fetch(
            EXISTING_SIGNALS_BY_REFS_SQL, "long_candidate", long_refs
        ):
            long_map[str(row["ref"])] = dict(row)

    seen_t4: set[str] = set()
    missing_t4: list[Mapping[str, Any]] = []
    for ev in active_t4:
        ref = str(ev["event_id"])
        if ref not in t4_map and ref not in seen_t4:
            seen_t4.add(ref)
            missing_t4.append(ev)

    seen_long: set[str] = set()
    missing_long: list[Mapping[str, Any]] = []
    for cand in active_long:
        ref = f"{cand['cycle_id']}:{cand['rule']}"
        if ref not in long_map and ref not in seen_long:
            seen_long.add(ref)
            missing_long.append(cand)

    if not missing_t4 and not missing_long:
        return t4_map, long_map

    cycle_ids = sorted(
        {
            int(item["cycle_id"])
            for item in (*missing_t4, *missing_long)
            if item.get("cycle_id") is not None
        }
    )
    if not cycle_ids:
        for ev in missing_t4:
            _mark_neg("t4_candidate", str(ev["event_id"]))
        for cand in missing_long:
            _mark_neg("long_candidate", f"{cand['cycle_id']}:{cand['rule']}")
        return t4_map, long_map

    cycle_meta = {
        int(r["id"]): dict(r) for r in await db.fetch(CYCLE_META_BY_IDS_SQL, cycle_ids)
    }
    latest_cap = floor_hour(now) - HOUR

    pools: dict[AnchorSide, list[dict[str, Any]]] = {}

    async def _get_pool(side: AnchorSide) -> list[dict[str, Any]]:
        if side not in pools:
            pools[side] = [dict(p) for p in await db.fetch(MATURED_POOL_SQL, side, now)]
        return pools[side]

    for ev in missing_t4:
        ref = str(ev["event_id"])
        cid_raw = ev.get("cycle_id")
        if cid_raw is None or int(cid_raw) not in cycle_meta:
            _mark_neg("t4_candidate", ref)
            continue
        meta = cycle_meta[int(cid_raw)]
        if is_pre_live_cycle(meta.get("start_at"), venue=venue):
            _mark_neg("t4_candidate", ref)
            continue
        first_at = ev.get("first_at")
        q_cap = latest_cap
        if first_at is not None:
            q_cap = min(latest_cap, floor_hour(first_at) - HOUR)
        q_hour = await db.fetchval(LATEST_PUBLISHED_HOUR_SQL, q_cap)
        if q_hour is None or q_hour < meta["start_at"]:
            _mark_neg("t4_candidate", ref)
            continue
        bars = [
            dict(r)
            for r in await db.fetch(
                SYMBOL_HOURLY_RANGE_SQL,
                meta["symbol"],
                meta["start_at"] - 24 * HOUR,
                q_hour,
            )
        ]
        ev_ref_high = finite(ev.get("ref_high"))
        if not positive(ev_ref_high):
            causal_highs = [
                h_val
                for b in bars
                if b["hour"] >= meta["start_at"]
                and (h_val := _pos_or(b.get("high"), b.get("close"))) is not None
            ]
            ev_ref_high = max(causal_highs) if causal_highs else None
        feats = compute_anchor_features(
            bars,
            start_at=meta["start_at"],
            start_price=finite(meta.get("start_price")),
            anchor_hour=q_hour,
            ref_high=ev_ref_high,
            side="short",
        )
        if feats is None:
            _mark_neg("t4_candidate", ref)
            continue
        score = score_query(
            side="short",
            symbol=meta["symbol"],
            cycle_id=int(cid_raw),
            query_hour=q_hour,
            query_features=feats,
            pool_anchors=await _get_pool("short"),
            query_time=now,
        )
        if score is None:
            _mark_neg("t4_candidate", ref)
            continue
        await db.execute(
            INSERT_CASE_SIGNAL_SQL,
            now,
            score.query_hour,
            "short",
            score.symbol,
            score.cycle_id,
            "t4_candidate",
            ref,
            score.k,
            score.pool_cycles,
            json.dumps(score.neighbours, allow_nan=False),
            score.win_share,
            score.mean_net,
            score.mean_excess,
            score.fire,
        )
        t4_map[ref] = {
            "ref": ref,
            "fire": score.fire,
            "win_share": score.win_share,
            "mean_net": score.mean_net,
            "mean_excess": score.mean_excess,
            "pool_cycles": score.pool_cycles,
            "k": score.k,
        }

    for cand in missing_long:
        cid_raw = cand.get("cycle_id")
        ref = f"{int(cid_raw)}:{cand['rule']}" if cid_raw is not None else ""
        if cid_raw is None or int(cid_raw) not in cycle_meta:
            if ref:
                _mark_neg("long_candidate", ref)
            continue
        meta = cycle_meta[int(cid_raw)]
        if is_pre_live_cycle(meta.get("start_at"), venue=venue):
            _mark_neg("long_candidate", ref)
            continue
        q_hour = await db.fetchval(LATEST_PUBLISHED_HOUR_SQL, latest_cap)
        if q_hour is None or q_hour < meta["start_at"]:
            _mark_neg("long_candidate", ref)
            continue
        bars = [
            dict(r)
            for r in await db.fetch(
                SYMBOL_HOURLY_RANGE_SQL,
                meta["symbol"],
                meta["start_at"] - 24 * HOUR,
                q_hour,
            )
        ]
        feats = compute_anchor_features(
            bars,
            start_at=meta["start_at"],
            start_price=finite(meta.get("start_price")),
            anchor_hour=q_hour,
            ref_high=None,
            side="long",
        )
        if feats is None:
            _mark_neg("long_candidate", ref)
            continue
        score = score_query(
            side="long",
            symbol=meta["symbol"],
            cycle_id=int(cid_raw),
            query_hour=q_hour,
            query_features=feats,
            pool_anchors=await _get_pool("long"),
            query_time=now,
        )
        if score is None:
            _mark_neg("long_candidate", ref)
            continue
        await db.execute(
            INSERT_CASE_SIGNAL_SQL,
            now,
            score.query_hour,
            "long",
            score.symbol,
            score.cycle_id,
            "long_candidate",
            ref,
            score.k,
            score.pool_cycles,
            json.dumps(score.neighbours, allow_nan=False),
            score.win_share,
            score.mean_net,
            score.mean_excess,
            score.fire,
        )
        long_map[ref] = {
            "ref": ref,
            "fire": score.fire,
            "win_share": score.win_share,
            "mean_net": score.mean_net,
            "mean_excess": score.mean_excess,
            "pool_cycles": score.pool_cycles,
            "k": score.k,
        }

    return t4_map, long_map


def _build_basis_stats(nets: list[float], excesses: list[float]) -> CaseBasisStats:
    n = len(nets)
    insufficient = n < SAMPLE_MIN_N
    return CaseBasisStats(
        matured_fires_n=n,
        win_rate=sum(1 for v in nets if v > 0) / n if n else None,
        mean_net=sum(nets) / n if n else None,
        mean_excess=sum(excesses) / len(excesses) if excesses else None,
        sample_insufficient=insufficient,
        badge=SAMPLE_BADGE if insufficient else None,
    )


def summarize_case_signals_rows(
    rows: Sequence[Mapping[str, Any]],
) -> CaseSignalsSummary:
    """Summarize case_signals per side and per label_basis (1m_live vs backfill)."""
    stats: dict[str, dict[str, Any]] = {
        "long": {
            "scored": 0,
            "fires": 0,
            "1m_live": ([], []),
            "hourly_backfill": ([], []),
        },
        "short": {
            "scored": 0,
            "fires": 0,
            "1m_live": ([], []),
            "hourly_backfill": ([], []),
        },
    }
    for row in rows:
        side = row.get("side")
        if side not in stats:
            continue
        bucket = stats[side]
        bucket["scored"] += 1
        if not row.get("fire"):
            continue
        bucket["fires"] += 1
        basis = row.get("label_basis")
        net = finite(row.get("outcome_net"))
        if basis not in ("1m_live", "hourly_backfill") or net is None:
            continue
        nets, exs = bucket[basis]
        nets.append(net)
        ex = finite(row.get("outcome_excess"))
        if ex is not None:
            exs.append(ex)

    def _side_summary(side: AnchorSide) -> CaseSideSummary:
        b = stats[side]
        return CaseSideSummary(
            side=side,
            scored_n=b["scored"],
            fires_n=b["fires"],
            live_1m=_build_basis_stats(*b["1m_live"]),
            hourly_backfill=_build_basis_stats(*b["hourly_backfill"]),
        )

    return CaseSignalsSummary(
        review_date=REVIEW_DATE,
        min_n=SAMPLE_MIN_N,
        k=K,
        min_pool_cycles=MIN_POOL_CYCLES,
        long=_side_summary("long"),
        short=_side_summary("short"),
    )


async def read_case_signals_summary(db: Any) -> CaseSignalsSummary:
    rows = await db.fetch(CASE_SIGNALS_SUMMARY_ROWS_SQL)
    return summarize_case_signals_rows([dict(r) for r in rows])

"""Section 2 causal reference extraction from database (cycles, reports, hourly).

Imports ``backend.library.cycle_detector`` and ``backend.library.rebound_gate``
directly (never copies detector or rebound-gate logic, and pulls no API/trading
or pydantic dependencies into the slim ``bn-picks`` image).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import numba
import numpy as np

from backend.library.cycle_detector import ROUND_TRIP_TAIL, detect
from backend.library.rebound_gate import compute_rebound_gate
from backend.library_match.constants import (
    BAR_SEC,
    BARS_PER_DAY,
    BJ_TZ,
    CLS_CONTINUE_RISE,
    CLS_FAILED_PUMP,
    CLS_FALLING,
    CLS_NEAR_TOP,
    CLS_NORMAL,
    DECISION_DELAY_SEC,
    UTC,
)
from backend.library_match.db import db_transaction
from backend.library_match.store import DEFAULT_STATEMENT_TIMEOUT_SQL, MarketStore
from backend.library_match.transform import (
    LATE_BARS,
    MAX_MISSING_BARS,
    MAX_MISSING_LATE_BARS,
    WINDOW_BARS,
)

MIN_SPACING_SEC = 30 * 60  # 30 minutes within same cycle class
FAILED_COOLDOWN_BARS = 288  # 24 hours
NORMAL_COOLDOWN_BARS = 864  # 72 hours
NON_CYCLE_DELAY_SEC = 120 * 3600  # 120 hours before eligible
NORMAL_SEED_BASE = 20261105
NORMAL_DAILY_QUOTA = 33
NORMAL_ORIGIN_EPOCH = 1793836800  # 2026-11-05 00:00:00 UTC

FETCH_HOURLY_SQL = """
SELECT symbol, hour, close, high, low
FROM bn.feature_hourly
WHERE hour <= $1::timestamptz
ORDER BY symbol ASC, hour ASC
"""

FETCH_CYCLE_REPORTS_SQL = """
SELECT
    c.id AS cycle_id,
    c.symbol,
    c.start_at,
    c.trigger_at,
    c.extreme_at,
    c.end_at,
    c.end_reason,
    c.evaluated_at,
    c.status AS cycle_status,
    r.status AS report_status,
    r.prompt_version,
    r.pack,
    r.report,
    r.created_at AS report_created_at,
    r.updated_at AS report_updated_at
FROM bn.library_cycles c
JOIN bn.library_cycle_reports r ON r.cycle_id = c.id
WHERE c.status = 'complete'
  AND r.status IN ('passed', 'flagged')
ORDER BY c.id ASC
"""


def _dt_to_epoch(dt: Any) -> int | None:
    if dt is None:
        return None
    if isinstance(dt, (int, float)):
        return int(dt) if np.isfinite(dt) else None
    if isinstance(dt, datetime):
        return int(dt.astimezone(UTC).timestamp())
    if isinstance(dt, str):
        return int(datetime.fromisoformat(dt.replace("Z", "+00:00")).timestamp())
    return None


def _decode_json(val: Any) -> Any:
    if isinstance(val, str):
        try:
            return json.loads(val)
        except ValueError:
            return None
    return val


def parse_bj_mmdd_hhmm(s: str, ref_start_epoch: int, ref_end_epoch: int) -> int:
    """Parse Beijing ``MM-DD HH:MM`` to UTC 5m bar epoch using cycle's own year span.

    Never uses a hardcoded year constant or wall clock; handles Dec-31/Jan-01 wrap.
    """
    text = s.strip()
    start_bj = datetime.fromtimestamp(ref_start_epoch, tz=BJ_TZ)
    end_bj = datetime.fromtimestamp(ref_end_epoch, tz=BJ_TZ)
    cand_years = sorted(
        {start_bj.year - 1, start_bj.year, end_bj.year, end_bj.year + 1}
    )

    best_ep: int | None = None
    best_dist = float("inf")
    lo = ref_start_epoch
    hi = ref_end_epoch + 3600
    for y in cand_years:
        try:
            dt = datetime.strptime(f"{y}-{text}", "%Y-%m-%d %H:%M").replace(
                tzinfo=BJ_TZ
            )
        except ValueError:
            continue
        ep = int(dt.timestamp())
        if lo <= ep <= hi:
            dist = 0.0
        elif ep < lo:
            dist = float(lo - ep)
        else:
            dist = float(ep - hi)
        if dist < best_dist:
            best_dist = dist
            best_ep = ep
    if best_ep is None:
        raise ValueError(
            f"Could not parse BJ timestamp {s!r} within "
            f"[{ref_start_epoch}, {ref_end_epoch}]"
        )
    return (best_ep // BAR_SEC) * BAR_SEC


def version_epoch_for_bj_day(bj_date_str: str) -> int:
    """Return UTC epoch for daily library version at Beijing 00:05 of bj_date_str."""
    dt = datetime.strptime(bj_date_str, "%Y-%m-%d").replace(
        hour=0, minute=5, tzinfo=BJ_TZ
    )
    return int(dt.timestamp())


def version_for_decision_time(decision_epoch: int) -> tuple[str, int]:
    """Return ``(bj_version_id 'YYYY-MM-DD', version_utc_epoch)`` <= decision_epoch."""
    dt_bj = datetime.fromtimestamp(decision_epoch, tz=BJ_TZ)
    if dt_bj.hour == 0 and dt_bj.minute < 5:
        v_date = (dt_bj - timedelta(days=1)).date()
    else:
        v_date = dt_bj.date()
    v_str = v_date.strftime("%Y-%m-%d")
    return v_str, version_epoch_for_bj_day(v_str)


@dataclass
class DetectedCycleRecord:
    symbol: str
    start_at: int
    trigger_at: int
    extreme_at: int
    end_at: int | None
    end_reason: str | None
    finished_at: int | None
    status: str
    prior_high_close: float | None
    breakout_at: int | None

    def is_rebound_gated_at(self, hour_epoch: int) -> bool:
        if self.prior_high_close is None:
            return False
        if self.breakout_at is None:
            return True
        return self.breakout_at > hour_epoch

    def state_at(self, hour_epoch: int) -> str | None:
        if hour_epoch < self.trigger_at:
            return None
        if self.finished_at is not None and self.finished_at <= hour_epoch:
            if self.status == "abandoned":
                return "abandoned"
            if self.is_rebound_gated_at(self.finished_at):
                return "rejected"
            return "complete"
        if self.is_rebound_gated_at(hour_epoch):
            return "open_gated"
        return "open"


def _trace_causal_breakout(
    cycle: Any, rows: list[dict[str, Any]]
) -> tuple[float | None, int | None]:
    """Compute causal (prior_high_close, earliest_breakout_epoch) hour-by-hour."""
    prior_hi, _ = compute_rebound_gate(
        cycle.start_at,
        cycle.start_at,
        rows,
        recompute_prior=True,
    )
    if prior_hi is None:
        return None, None

    end_limit = cycle.evaluated_at
    cur_ext_price = cycle.start_price
    cur_ext_at = cycle.start_at
    bars_in_span = [r for r in rows if cycle.start_at <= r["hour"] <= end_limit]
    for r in bars_in_span:
        if r["hour"] > cycle.trigger_at:
            break
        hi = r["high"]
        if hi is not None and np.isfinite(hi) and hi > cur_ext_price:
            cur_ext_price = float(hi)
            cur_ext_at = r["hour"]

    _, brk = compute_rebound_gate(
        cycle.start_at,
        cur_ext_at,
        bars_in_span,
        prior_high_close=prior_hi,
        recompute_prior=False,
    )
    if brk is not None:
        return prior_hi, max(int(cycle.trigger_at.timestamp()), int(brk.timestamp()))

    for r in bars_in_span:
        h = r["hour"]
        if h <= cycle.trigger_at:
            continue
        hi = r["high"]
        if hi is not None and np.isfinite(hi) and hi > cur_ext_price:
            cur_ext_price = float(hi)
            cur_ext_at = h
            _, brk = compute_rebound_gate(
                cycle.start_at,
                cur_ext_at,
                bars_in_span,
                prior_high_close=prior_hi,
                recompute_prior=False,
            )
            if brk is not None:
                return prior_hi, int(h.timestamp())
    return prior_hi, None


class HourlyDetectorTimeline:
    """Causal hourly cycle detector state derived from ``bn.feature_hourly``."""

    def __init__(
        self,
        records_by_symbol: dict[str, list[DetectedCycleRecord]],
        max_hour_epoch: int,
    ):
        self.records_by_symbol = records_by_symbol
        self.max_hour_epoch = max_hour_epoch

    @classmethod
    def from_rows(
        cls,
        rows: Sequence[Mapping[str, Any]],
        *,
        max_hour_epoch: int | None = None,
    ) -> HourlyDetectorTimeline:
        grouped: dict[str, list[dict[str, Any]]] = {}
        actual_max = 0
        for row in rows:
            ep = _dt_to_epoch(row["hour"])
            if ep is None:
                continue
            if max_hour_epoch is not None and ep > max_hour_epoch:
                continue
            if ep > actual_max:
                actual_max = ep
            sym = str(row["symbol"])
            c_v = row["close"]
            h_v = row["high"]
            l_v = row["low"]
            grouped.setdefault(sym, []).append(
                {
                    "hour": datetime.fromtimestamp(ep, tz=UTC),
                    "close": float(c_v)
                    if (c_v is not None and np.isfinite(float(c_v)))
                    else None,
                    "high": float(h_v)
                    if (h_v is not None and np.isfinite(float(h_v)))
                    else None,
                    "low": float(l_v)
                    if (l_v is not None and np.isfinite(float(l_v)))
                    else None,
                }
            )

        records_by_symbol: dict[str, list[DetectedCycleRecord]] = {}
        for sym, sym_rows in grouped.items():
            sym_rows.sort(key=lambda r: r["hour"])
            cycles = list(
                detect(
                    sym,
                    sym_rows,
                    use_base_trigger=False,
                    rt_tail=ROUND_TRIP_TAIL,
                    split_on_new_high=True,
                )
            )
            recs: list[DetectedCycleRecord] = []
            for c in cycles:
                prior_hi, brk_epoch = _trace_causal_breakout(c, sym_rows)
                finished_at = (
                    _dt_to_epoch(c.evaluated_at) if c.end_at is not None else None
                )
                recs.append(
                    DetectedCycleRecord(
                        symbol=sym,
                        start_at=_dt_to_epoch(c.start_at) or 0,
                        trigger_at=_dt_to_epoch(c.trigger_at) or 0,
                        extreme_at=_dt_to_epoch(c.extreme_at) or 0,
                        end_at=_dt_to_epoch(c.end_at),
                        end_reason=c.end_reason,
                        finished_at=finished_at,
                        status=c.status,
                        prior_high_close=prior_hi,
                        breakout_at=brk_epoch,
                    )
                )
            records_by_symbol[sym] = recs
        return cls(records_by_symbol=records_by_symbol, max_hour_epoch=actual_max)

    @classmethod
    async def from_db(cls, db: Any, *, version_epoch: int) -> HourlyDetectorTimeline:
        last_complete_hour = ((int(version_epoch) // 3600) - 1) * 3600
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            rows = await conn.fetch(
                FETCH_HOURLY_SQL, datetime.fromtimestamp(last_complete_hour, tz=UTC)
            )
        return cls.from_rows(rows, max_hour_epoch=last_complete_hour)

    def state_at(
        self, symbol: str, hour_epoch: int
    ) -> dict[str, list[DetectedCycleRecord]]:
        out: dict[str, list[DetectedCycleRecord]] = {
            "complete": [],
            "open": [],
            "rejected": [],
            "open_gated": [],
            "abandoned": [],
        }
        for rec in self.records_by_symbol.get(symbol, ()):
            st = rec.state_at(hour_epoch)
            if st is None:
                continue
            if st in ("open", "open_gated"):
                out[st].append(
                    DetectedCycleRecord(
                        symbol=rec.symbol,
                        start_at=rec.start_at,
                        trigger_at=rec.trigger_at,
                        extreme_at=min(rec.extreme_at, hour_epoch),
                        end_at=None,
                        end_reason=None,
                        finished_at=None,
                        status="open",
                        prior_high_close=rec.prior_high_close,
                        breakout_at=(
                            rec.breakout_at
                            if (
                                rec.breakout_at is not None
                                and rec.breakout_at <= hour_epoch
                            )
                            else None
                        ),
                    )
                )
            else:
                out[st].append(rec)
        return out

    def has_cycle_overlap_as_of(
        self, symbol: str, t0_epoch: int, version_epoch: int
    ) -> tuple[bool, str]:
        """Check Section 2 as-of cycle overlap rule for failed_pump / normal."""
        last_complete_hour = ((int(version_epoch) // 3600) - 1) * 3600
        win_lo = int(t0_epoch) - 48 * 3600
        win_hi = int(t0_epoch) + 48 * 3600
        st = self.state_at(symbol, last_complete_hour)
        for rec in st["complete"]:
            c_lo = rec.start_at
            end_ep = rec.end_at if rec.end_at is not None else (rec.finished_at or c_lo)
            c_hi = end_ep + 3600
            if c_lo <= win_hi and c_hi >= win_lo:
                return True, "complete"
        for key in ("open", "open_gated"):
            for rec in st[key]:
                c_lo = rec.start_at
                c_hi = last_complete_hour + 3600
                if c_lo <= win_hi and c_hi >= win_lo:
                    return True, key
        return False, "none"

    def has_cycle_overlap_range_as_of(
        self,
        symbol: str,
        win_lo: int,
        win_hi: int,
        version_epoch: int,
        *,
        include_rejected: bool = True,
    ) -> tuple[bool, str]:
        """V4 Section 2: check cycle overlap over ``[win_lo, win_hi]`` causally."""
        last_complete_hour = ((int(version_epoch) // 3600) - 1) * 3600
        st = self.state_at(symbol, last_complete_hour)
        check_keys = ("complete", "rejected") if include_rejected else ("complete",)
        for key in check_keys:
            for rec in st[key]:
                c_lo = rec.start_at
                end_ep = (
                    rec.end_at if rec.end_at is not None else (rec.finished_at or c_lo)
                )
                c_hi = end_ep + 3600
                if c_lo <= win_hi and c_hi >= win_lo:
                    return True, key
        for key in ("open", "open_gated"):
            for rec in st[key]:
                c_lo = rec.start_at
                c_hi = last_complete_hour + 3600
                if c_lo <= win_hi and c_hi >= win_lo:
                    return True, key
        return False, "none"


@dataclass
class ReferenceItem:
    ref_id: int
    cls: int  # 0..4
    symbol: str
    coin_idx: int
    bar_idx: int
    epoch: int
    known_at: int
    cycle_id: int | None = None
    tag: str = ""
    top_zone_start: int | None = None
    peak_epoch: int | None = None
    post_end_epoch: int | None = None

    @property
    def stable_key(self) -> tuple[int, str, int]:
        """Stable cross-rebuild identity."""
        return (self.cls, self.symbol, self.epoch)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> ReferenceItem:
        return cls(
            ref_id=int(d["ref_id"]),
            cls=int(d["cls"]),
            symbol=str(d["symbol"]),
            coin_idx=int(d["coin_idx"]),
            bar_idx=int(d["bar_idx"]),
            epoch=int(d["epoch"]),
            known_at=int(d["known_at"]),
            cycle_id=int(d["cycle_id"]) if d.get("cycle_id") is not None else None,
            tag=str(d.get("tag") or ""),
            top_zone_start=(
                int(d["top_zone_start"])
                if d.get("top_zone_start") is not None
                else None
            ),
            peak_epoch=(
                int(d["peak_epoch"]) if d.get("peak_epoch") is not None else None
            ),
            post_end_epoch=(
                int(d["post_end_epoch"])
                if d.get("post_end_epoch") is not None
                else None
            ),
        )


@numba.njit(cache=True)
def _window_passes_gap_check(bar_present_coin: np.ndarray, bar_idx: int) -> bool:
    """Require >= 48h history, latest bar, first-hour presence, <= 10% gaps (577+96)."""
    if bar_idx < WINDOW_BARS - 1 or bar_idx >= bar_present_coin.shape[0]:
        return False
    if bar_present_coin[bar_idx] == 0:
        return False
    s = bar_idx - (WINDOW_BARS - 1)
    first_h_ok = False
    for k in range(s, s + 12):
        if bar_present_coin[k] != 0:
            first_h_ok = True
            break
    if not first_h_ok:
        return False
    late_start = bar_idx - (LATE_BARS - 1)
    missing = 0
    missing_late = 0
    for k in range(s, bar_idx + 1):
        if bar_present_coin[k] == 0:
            missing += 1
            if missing > MAX_MISSING_BARS:
                return False
            if k >= late_start:
                missing_late += 1
                if missing_late > MAX_MISSING_LATE_BARS:
                    return False
    return True


@numba.njit(cache=True)
def check_5x_turnover_at_bar(vol_coin: np.ndarray, u: int) -> bool:
    """Test whether 1h turnover ending at u >= 5 * (12 * median_48h(5m vol at u))."""
    if u < WINDOW_BARS - 1 or u >= vol_coin.shape[0]:
        return False
    v1h = 0.0
    for k in range(u - 11, u + 1):
        x = vol_coin[k]
        if not np.isfinite(x):
            return False
        v1h += float(x)
    if v1h <= 0.0:
        return False
    s = u - (WINDOW_BARS - 1)
    buf = np.empty(WINDOW_BARS, dtype=np.float32)
    n = 0
    for k in range(s, u + 1):
        v = vol_coin[k]
        if np.isfinite(v):
            buf[n] = v
            n += 1
    if n < 288:
        return False
    sub = buf[:n]
    sub.sort()
    mid = n // 2
    med = (
        float(sub[mid])
        if (n % 2 == 1)
        else 0.5 * (float(sub[mid - 1]) + float(sub[mid]))
    )
    if med <= 0.0:
        return False
    return v1h >= 5.0 * (12.0 * med)


@numba.njit(cache=True)
def check_oi_non_decreasing(oi_coin: np.ndarray, bar_idx: int) -> bool:
    """Check oi[bar_idx] >= first valid positive oi in [bar_idx - 576 .. bar_idx]."""
    if bar_idx < WINDOW_BARS - 1 or bar_idx >= oi_coin.shape[0]:
        return False
    oi_cur = oi_coin[bar_idx]
    if not np.isfinite(oi_cur) or oi_cur <= 0.0:
        return False
    s = bar_idx - (WINDOW_BARS - 1)
    for k in range(s, bar_idx + 1):
        v = oi_coin[k]
        if np.isfinite(v) and v > 0.0:
            return float(oi_cur) >= float(v)
    return False


@numba.njit(cache=True)
def check_continue_rise_ignition(
    vol_coin: np.ndarray,
    oi_coin: np.ndarray,
    cycle_start_bar: int,
    bar_idx: int,
) -> bool:
    """Section 2 Rule 1 ignition rule for continue_rise references."""
    if not check_oi_non_decreasing(oi_coin, bar_idx):
        return False
    u_lo = bar_idx - (WINDOW_BARS - 1)
    if cycle_start_bar > u_lo:
        u_lo = cycle_start_bar
    if u_lo < WINDOW_BARS - 1:
        u_lo = WINDOW_BARS - 1
    if u_lo > bar_idx:
        return False
    for u in range(bar_idx, u_lo - 1, -1):
        if check_5x_turnover_at_bar(vol_coin, u):
            return True
    return False


@numba.njit(cache=True)
def _scan_failed_pump_one_coin_numba(
    vol_coin: np.ndarray,
    oi_coin: np.ndarray,
    bp_coin: np.ndarray,
    max_bar_excl: int,
) -> np.ndarray:
    """Scan one coin for startup triggers with >= 24h (288 bars) cooldown."""
    max_ev = (max_bar_excl // FAILED_COOLDOWN_BARS) + 2
    out_b = np.empty(max_ev, dtype=np.int32)
    cnt = 0
    last_b = -10000
    for b in range(WINDOW_BARS - 1, max_bar_excl):
        if b - last_b < FAILED_COOLDOWN_BARS:
            continue
        if not _window_passes_gap_check(bp_coin, b):
            continue
        if not check_oi_non_decreasing(oi_coin, b):
            continue
        if check_5x_turnover_at_bar(vol_coin, b):
            out_b[cnt] = b
            cnt += 1
            last_b = b
    return out_b[:cnt]


def _space_candidates(
    cands: list[tuple[int, str]], min_gap_sec: int = MIN_SPACING_SEC
) -> list[tuple[int, str]]:
    cands_sorted = sorted(cands, key=lambda x: x[0])
    kept: list[tuple[int, str]] = []
    for ep, tag in cands_sorted:
        if not kept or ep - kept[-1][0] >= min_gap_sec:
            kept.append((ep, tag))
    return kept


def _extract_leg_midpoints(
    start_ep: int, end_excl_ep: int, base_tag: str
) -> list[tuple[int, str]]:
    """One interior point only (the midpoint) for every rise/fall leg."""
    span = end_excl_ep - start_ep
    if span <= BAR_SEC:
        return []
    tm = ((start_ep + span // 2) // BAR_SEC) * BAR_SEC
    return [(tm, f"{base_tag}_mid")]


def _cap_post_end(raw_end_ep: int, known_at: int) -> int:
    """Ensure post_end_epoch + DECISION_DELAY_SEC <= known_at (snapped to 5m)."""
    max_causal_ep = ((known_at - DECISION_DELAY_SEC) // BAR_SEC) * BAR_SEC
    return min(raw_end_ep, max_causal_ep)


def extract_program_report_payload(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Extract structured legs/top_check/window_bj dict from a DB report row."""
    pack = _decode_json(row.get("pack"))
    if isinstance(pack, Mapping):
        ai_in = pack.get("ai_input")
        if isinstance(ai_in, Mapping) and ai_in.get("legs") and ai_in.get("window_bj"):
            return dict(ai_in)
        if pack.get("legs") and pack.get("window_bj") and pack.get("top_check"):
            return dict(pack)
    rep = _decode_json(row.get("report"))
    if (
        isinstance(rep, Mapping)
        and rep.get("legs")
        and rep.get("window_bj")
        and rep.get("top_check")
    ):
        return dict(rep)
    return None


def derive_known_from_db_rows(
    timeline: HourlyDetectorTimeline,
    cycle_report_rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Derive causal ``known_at`` for completed DB cycles with structured reports."""
    det_index: dict[tuple[str, int], DetectedCycleRecord] = {}
    for sym, recs in timeline.records_by_symbol.items():
        for rec in recs:
            det_index[(sym, rec.trigger_at)] = rec

    reports: list[dict[str, Any]] = []
    known_by_cycle_id: dict[str, dict[str, Any]] = {}

    for row in cycle_report_rows:
        payload = extract_program_report_payload(row)
        if payload is None:
            continue
        cid = int(row["cycle_id"])
        sym = str(row["symbol"])
        trig = _dt_to_epoch(row["trigger_at"])
        db_start = _dt_to_epoch(row["start_at"])
        db_end = _dt_to_epoch(row["end_at"])
        end_reason = str(row.get("end_reason") or "")
        if trig is None or db_start is None or db_end is None:
            continue

        rec = det_index.get((sym, trig))
        if rec is None or rec.finished_at is None:
            continue
        if rec.is_rebound_gated_at(rec.finished_at):
            continue

        det_fin = rec.finished_at
        if end_reason == "settled":
            known_at = max(det_fin, db_end + 72 * 3600)
        else:
            known_at = max(det_fin, db_end)

        rep_obj = dict(payload)
        rep_obj["cycle_id"] = cid
        rep_obj["symbol"] = sym
        reports.append(rep_obj)
        known_by_cycle_id[str(cid)] = {
            "cycle_id": cid,
            "symbol": sym,
            "known_at": int(known_at),
            "db_start_at": int(db_start),
            "db_end_at": int(db_end),
            "end_reason": end_reason,
        }
    return reports, known_by_cycle_id


def _extract_cycle_references(
    store: MarketStore,
    reports: Sequence[Mapping[str, Any]],
    known_by_cycle_id: Mapping[str, Mapping[str, Any]],
) -> tuple[list[ReferenceItem], list[dict[str, Any]]]:
    """Extract classes 0, 1, 2 from usable cycle reports (1 coin at a time)."""
    items: list[ReferenceItem] = []
    no_ref_cycles: list[dict[str, Any]] = []
    n_bars = store.n_bars

    for rep in reports:
        cid = int(rep["cycle_id"])
        kinfo = known_by_cycle_id.get(str(cid))
        if kinfo is None:
            no_ref_cycles.append(
                {
                    "cycle_id": cid,
                    "symbol": rep["symbol"],
                    "reason": "excluded_unreproducible_known_at",
                }
            )
            continue
        sym = str(rep["symbol"])
        if sym not in store.sym_to_idx:
            no_ref_cycles.append(
                {"cycle_id": cid, "symbol": sym, "reason": "symbol_not_in_store"}
            )
            continue
        cidx = store.sym_to_idx[sym]
        known_at = int(kinfo["known_at"])
        ref_start_ep = int(kinfo["db_start_at"])
        ref_end_ep = int(kinfo["db_end_at"])

        legs = rep.get("legs") or []
        if not legs:
            no_ref_cycles.append(
                {"cycle_id": cid, "symbol": sym, "reason": "no_legs_in_report"}
            )
            continue

        vol_c = store.get_coin_series("volume_usd", cidx)
        oi_c = store.get_coin_series("oi", cidx)
        bp_c = store.get_coin_series("bar_present", cidx)

        win_parts = str(rep["window_bj"]).split("–")
        cycle_end_bar_ep = (
            parse_bj_mmdd_hhmm(win_parts[1], ref_start_ep, ref_end_ep) - BAR_SEC
        )
        post_end_causal = _cap_post_end(cycle_end_bar_ep, known_at)

        first_leg_start_ep = parse_bj_mmdd_hhmm(
            legs[0]["t"].split("–")[0], ref_start_ep, ref_end_ep
        )
        cycle_start_bar = store.time_to_idx(first_leg_start_ep)

        peak_ep = parse_bj_mmdd_hhmm(
            rep["top_check"]["peak_t"], ref_start_ep, ref_end_ep
        )
        cd_indices = [i for i, lg in enumerate(legs) if lg.get("name") == "冲顶"]
        if cd_indices:
            cd_i = cd_indices[0]
            cd_start_str, _ = legs[cd_i]["t"].split("–")
            chongding_start_ep: int | None = parse_bj_mmdd_hhmm(
                cd_start_str, ref_start_ep, ref_end_ep
            )
            top_zone_start = chongding_start_ep
            pre_legs = legs[:cd_i]
            post_legs = legs[cd_i + 1 :]
        else:
            chongding_start_ep = None
            top_zone_start = peak_ep
            rise_names = {"回调", "上涨", "主升", "涨段横盘", "涨段宽幅震荡"}
            split_i = 0
            for i, lg in enumerate(legs):
                if lg.get("name") in rise_names:
                    split_i = i + 1
                else:
                    break
            pre_legs = legs[:split_i]
            post_legs = legs[split_i:]

        # Class 0: continue_rise
        c0_raw: list[tuple[int, str]] = []
        for lg in pre_legs:
            a_str, b_str = lg["t"].split("–")
            a_ep = parse_bj_mmdd_hhmm(a_str, ref_start_ep, ref_end_ep)
            b_ep = parse_bj_mmdd_hhmm(b_str, ref_start_ep, ref_end_ep)
            name = lg["name"]
            if name == "回调":
                c0_raw.append((b_ep - BAR_SEC, "pullback_end"))
            elif name in ("上涨", "主升"):
                c0_raw.extend(_extract_leg_midpoints(a_ep, b_ep, f"{name}"))

        c0_filtered: list[tuple[int, str]] = []
        for ep, tag in c0_raw:
            bidx = store.time_to_idx(ep)
            if (
                bidx < WINDOW_BARS - 1
                or bidx >= n_bars
                or not _window_passes_gap_check(bp_c, bidx)
            ):
                continue
            if not check_continue_rise_ignition(vol_c, oi_c, cycle_start_bar, bidx):
                continue
            c0_filtered.append((ep, tag))
        c0_kept = _space_candidates(c0_filtered, MIN_SPACING_SEC)

        # Class 1: near_top
        c1_raw: list[tuple[int, str]] = []
        if chongding_start_ep is not None:
            c1_raw.append((chongding_start_ep, "chongding_start"))
        c1_raw.append((peak_ep - 1800, "pre_top_30m"))
        c1_raw.append((peak_ep, "top"))
        c1_valid = [
            (ep, tag)
            for ep, tag in c1_raw
            if WINDOW_BARS - 1 <= store.time_to_idx(ep) < n_bars
            and _window_passes_gap_check(bp_c, store.time_to_idx(ep))
        ]
        c1_kept: list[tuple[int, str]] = []
        for ep, tag in sorted(
            c1_valid,
            key=lambda x: (0 if x[1] in ("top", "pre_top_30m") else 1, x[0]),
        ):
            if all(abs(ep - prev_ep) >= MIN_SPACING_SEC for prev_ep, _ in c1_kept):
                c1_kept.append((ep, tag))
        c1_kept.sort(key=lambda x: x[0])

        # Class 2: falling
        c2_raw: list[tuple[int, str]] = []
        first_fall_added = False
        for lg in post_legs:
            a_str, b_str = lg["t"].split("–")
            a_ep = parse_bj_mmdd_hhmm(a_str, ref_start_ep, ref_end_ep)
            b_ep = parse_bj_mmdd_hhmm(b_str, ref_start_ep, ref_end_ep)
            name = lg["name"]
            if not first_fall_added and name in ("下跌", "主跌"):
                c2_raw.append((a_ep, "first_fall_start"))
                first_fall_added = True
            if name == "主跌":
                c2_raw.extend(_extract_leg_midpoints(a_ep, b_ep, "main_fall"))
            elif name == "反弹":
                c2_raw.append((a_ep, "rebound_start"))
                if "hi" in lg and isinstance(lg["hi"], list) and len(lg["hi"]) >= 2:
                    hi_ep = parse_bj_mmdd_hhmm(lg["hi"][1], ref_start_ep, ref_end_ep)
                    c2_raw.append((hi_ep, "rebound_high"))
        c2_valid = [
            (ep, tag)
            for ep, tag in c2_raw
            if WINDOW_BARS - 1 <= store.time_to_idx(ep) < n_bars
            and _window_passes_gap_check(bp_c, store.time_to_idx(ep))
        ]
        c2_kept = _space_candidates(c2_valid, MIN_SPACING_SEC)

        if len(c0_kept) + len(c1_kept) + len(c2_kept) == 0:
            no_ref_cycles.append(
                {"cycle_id": cid, "symbol": sym, "reason": "all_candidates_filtered"}
            )
            continue

        for ep, tag in c0_kept:
            items.append(
                ReferenceItem(
                    ref_id=-1,
                    cls=CLS_CONTINUE_RISE,
                    symbol=sym,
                    coin_idx=cidx,
                    bar_idx=store.time_to_idx(ep),
                    epoch=ep,
                    known_at=known_at,
                    cycle_id=cid,
                    tag=tag,
                    top_zone_start=top_zone_start,
                    peak_epoch=peak_ep,
                    post_end_epoch=post_end_causal,
                )
            )
        for ep, tag in c1_kept:
            items.append(
                ReferenceItem(
                    ref_id=-1,
                    cls=CLS_NEAR_TOP,
                    symbol=sym,
                    coin_idx=cidx,
                    bar_idx=store.time_to_idx(ep),
                    epoch=ep,
                    known_at=known_at,
                    cycle_id=cid,
                    tag=tag,
                )
            )
        for ep, tag in c2_kept:
            items.append(
                ReferenceItem(
                    ref_id=-1,
                    cls=CLS_FALLING,
                    symbol=sym,
                    coin_idx=cidx,
                    bar_idx=store.time_to_idx(ep),
                    epoch=ep,
                    known_at=known_at,
                    cycle_id=cid,
                    tag=tag,
                )
            )

    return items, no_ref_cycles


def _window_gap_ok_store(store: MarketStore, coin_idx: int, bar_idx: int) -> bool:
    if bar_idx < WINDOW_BARS - 1 or bar_idx >= store.n_bars:
        return False
    if store.get_bar_present(coin_idx, bar_idx) == 0:
        return False
    s = bar_idx - (WINDOW_BARS - 1)
    bp = store.get_coin_series("bar_present", coin_idx, s, bar_idx + 1)
    return bool(_window_passes_gap_check(bp, WINDOW_BARS - 1))


def _sample_normal_candidates(
    store: MarketStore,
    *,
    daily_quota: int = NORMAL_DAILY_QUOTA,
    normal_log_path: Path | None = None,
) -> list[tuple[int, int]]:
    """Causally sample normal (coin_idx, bar_idx) day-by-day, persisted per UTC day."""
    n_coins = store.n_coins
    n_bars = store.n_bars
    if n_coins == 0 or n_bars < WINDOW_BARS:
        return []

    last_bar = np.full(n_coins, -100000, dtype=np.int32)
    persisted: dict[str, list[list[Any]]] = {}
    if normal_log_path is not None and normal_log_path.exists():
        try:
            raw = json.loads(normal_log_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                persisted = raw
        except ValueError:
            persisted = {}

    out: list[tuple[int, int]] = []
    dirty = False
    n_days_avail = n_bars // BARS_PER_DAY
    for day_offset in range(2, n_days_avail):
        b0 = day_offset * BARS_PER_DAY
        b1 = min(b0 + BARS_PER_DAY, n_bars)
        day_ep = store.idx_to_time(b0)
        day_key = datetime.fromtimestamp(day_ep, tz=UTC).strftime("%Y-%m-%d")

        if day_key in persisted:
            for sym, ep in persisted[day_key]:
                c = store.sym_to_idx.get(str(sym))
                if c is None:
                    continue
                b = store.time_to_idx(int(ep))
                if _window_gap_ok_store(store, c, b):
                    last_bar[c] = max(int(last_bar[c]), b)
                    out.append((c, b))
            continue

        seed_day_idx = (day_ep - NORMAL_ORIGIN_EPOCH) // 86400
        rng = np.random.default_rng(NORMAL_SEED_BASE + seed_day_idx)
        picked = 0
        attempts = 0
        max_attempts = daily_quota * 40
        day_entries: list[list[Any]] = []
        while picked < daily_quota and attempts < max_attempts:
            attempts += 1
            c = int(rng.integers(0, n_coins))
            b = int(rng.integers(b0, b1))
            if b - int(last_bar[c]) < NORMAL_COOLDOWN_BARS:
                continue
            if not _window_gap_ok_store(store, c, b):
                continue
            last_bar[c] = b
            out.append((c, b))
            day_entries.append([store.symbols[c], int(store.idx_to_time(b))])
            picked += 1
        persisted[day_key] = day_entries
        dirty = True

    if dirty and normal_log_path is not None:
        normal_log_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = normal_log_path.parent / f".{normal_log_path.name}.tmp"
        tmp.write_text(json.dumps(persisted, sort_keys=True), encoding="utf-8")
        tmp.replace(normal_log_path)
    return out


class ReferenceCatalog:
    """Candidate references across the 5 classes + causal as-of version filter."""

    def __init__(
        self,
        items: list[ReferenceItem],
        timeline: HourlyDetectorTimeline,
        no_ref_cycles: list[dict[str, Any]],
        failed_pump_total_triggers: int,
    ):
        self.items = items
        self.timeline = timeline
        self.no_ref_cycles = no_ref_cycles
        self.failed_pump_total_triggers = failed_pump_total_triggers

    @classmethod
    def build_from_inputs(
        cls,
        store: MarketStore,
        timeline: HourlyDetectorTimeline,
        reports: Sequence[Mapping[str, Any]],
        known_by_cycle_id: Mapping[str, Mapping[str, Any]],
        *,
        normal_log_path: Path | None = None,
        daily_quota: int = NORMAL_DAILY_QUOTA,
    ) -> ReferenceCatalog:
        cycle_items, no_ref_cycles = _extract_cycle_references(
            store, reports, known_by_cycle_id
        )

        # Coin-by-coin failed_pump scan (low peak memory)
        fp_items: list[ReferenceItem] = []
        n_bars = store.n_bars
        for c in range(store.n_coins):
            vol_c = store.get_coin_series("volume_usd", c)
            oi_c = store.get_coin_series("oi", c)
            bp_c = store.get_coin_series("bar_present", c)
            bars_c = _scan_failed_pump_one_coin_numba(vol_c, oi_c, bp_c, n_bars)
            sym = store.symbols[c]
            for b in bars_c.tolist():
                ep = store.idx_to_time(b)
                ka = ep + NON_CYCLE_DELAY_SEC
                fp_items.append(
                    ReferenceItem(
                        ref_id=-1,
                        cls=CLS_FAILED_PUMP,
                        symbol=sym,
                        coin_idx=c,
                        bar_idx=b,
                        epoch=ep,
                        known_at=ka,
                        cycle_id=None,
                        tag="failed_pump",
                        post_end_epoch=_cap_post_end(ka, ka),
                    )
                )

        norm_pairs = _sample_normal_candidates(
            store, daily_quota=daily_quota, normal_log_path=normal_log_path
        )
        norm_items: list[ReferenceItem] = []
        for c, b in norm_pairs:
            ep = store.idx_to_time(b)
            norm_items.append(
                ReferenceItem(
                    ref_id=-1,
                    cls=CLS_NORMAL,
                    symbol=store.symbols[c],
                    coin_idx=c,
                    bar_idx=b,
                    epoch=ep,
                    known_at=ep + NON_CYCLE_DELAY_SEC,
                    cycle_id=None,
                    tag="normal",
                )
            )

        all_items = cycle_items + fp_items + norm_items
        all_items.sort(key=lambda r: (r.cls, r.epoch, r.symbol, r.tag))
        for i, item in enumerate(all_items):
            item.ref_id = i

        return cls(
            items=all_items,
            timeline=timeline,
            no_ref_cycles=no_ref_cycles,
            failed_pump_total_triggers=len(fp_items),
        )

    @classmethod
    async def build_from_db(
        cls,
        db: Any,
        store: MarketStore,
        *,
        version_epoch: int,
        normal_log_path: Path | None = None,
        daily_quota: int = NORMAL_DAILY_QUOTA,
    ) -> ReferenceCatalog:
        """Build causal catalog strictly from PostgreSQL tables at version_epoch."""
        timeline = await HourlyDetectorTimeline.from_db(db, version_epoch=version_epoch)
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            report_rows = await conn.fetch(FETCH_CYCLE_REPORTS_SQL)
        reports, known_by_cycle_id = derive_known_from_db_rows(timeline, report_rows)
        return cls.build_from_inputs(
            store,
            timeline,
            reports,
            known_by_cycle_id,
            normal_log_path=normal_log_path,
            daily_quota=daily_quota,
        )

    def as_of(self, version_epoch: int) -> list[ReferenceItem]:
        """Return exact causal active references for daily version_epoch."""
        active: list[ReferenceItem] = []
        for item in self.items:
            if item.known_at > version_epoch:
                continue
            if item.cls in (CLS_FAILED_PUMP, CLS_NORMAL):
                overlaps, _ = self.timeline.has_cycle_overlap_as_of(
                    item.symbol, item.epoch, version_epoch
                )
                if overlaps:
                    continue
            active.append(item)
        return active

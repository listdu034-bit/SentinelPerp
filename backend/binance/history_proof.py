"""Proof and report functions for Step S6 Binance archive history."""

from __future__ import annotations

import calendar
import inspect
import json
import math
import random
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np

from backend.binance.features_proof import _equal, compare_feature_rows

COVERAGE_SOURCES = (
    "candles",
    "oi",
    "funding",
    "basis",
    "account_ls",
    "top_position_ls",
)
EXACT_OVERLAP_COLUMNS = (
    "price_open",
    "price_high",
    "price_low",
    "price_close",
    "volume",
    "volume_usd",
    "delta_usd",
)
_DIFF_METRICS = (
    ("oi_usd_diff_pct", "oi_usd", "oi_status", True, 100.0),
    ("funding_diff_bps", "funding_rate", "funding_status", False, 10000.0),
    ("basis_diff_bps", "basis_mark_index_bps", "basis_status", False, 1.0),
    ("account_ls_diff_pct", "account_ls_ratio", "account_ls_status", True, 100.0),
    (
        "top_position_ls_diff_pct",
        "top_position_ls_ratio",
        "top_position_ls_status",
        True,
        100.0,
    ),
)
_COVERAGE_FEATURES_SQL = (
    "SELECT to_char(date_trunc('month', time AT TIME ZONE 'UTC'), 'YYYY-MM') AS month, "
    "count(DISTINCT symbol)::int AS coins, "
    "count(*) FILTER (WHERE price_close IS NOT NULL)::int AS candles, "
    "count(*) FILTER (WHERE oi_status = 'VALID')::int AS oi, "
    "count(*) FILTER (WHERE funding_status = 'VALID')::int AS funding, "
    "count(*) FILTER (WHERE basis_status = 'VALID')::int AS basis, "
    "count(*) FILTER (WHERE account_ls_status = 'VALID')::int AS account_ls, "
    "count(*) FILTER (WHERE top_position_ls_status = 'VALID')::int AS top_position_ls "
    "FROM bn.market_features_1m "
    "WHERE data_source = 'archive' AND time >= $1 AND time < $2 "
    "GROUP BY 1 ORDER BY 1"
)
_COVERAGE_PROGRESS_SQL = (
    "SELECT symbol, day, source_files FROM bn.history_progress "
    "WHERE day >= $1 AND day <= $2 ORDER BY day, symbol"
)
_ARCHIVE_MINUTES_SQL = (
    "SELECT DISTINCT time FROM bn.market_features_1m "
    "WHERE data_source = 'archive' ORDER BY time"
)
_ARCHIVE_PAIRS_SQL = (
    "SELECT symbol, time FROM bn.market_features_1m "
    "WHERE data_source = 'archive' AND time = ANY($1::timestamptz[]) "
    "ORDER BY symbol, time"
)
_ARCHIVE_ROWS_SQL = (
    "SELECT f.* FROM unnest($1::text[], $2::timestamptz[]) AS k(symbol, time) "
    "JOIN bn.market_features_1m f ON f.symbol = k.symbol AND f.time = k.time "
    "WHERE f.data_source = 'archive' ORDER BY f.symbol, f.time"
)


def _utc(ts: Any) -> Any:
    return ts.astimezone(timezone.utc) if isinstance(ts, datetime) and ts.tzinfo else ts


def _day_str(val: Any) -> str:
    if isinstance(val, datetime):
        return val.date().isoformat()
    return val.isoformat() if isinstance(val, date) else str(val)[:10]


async def coverage_report(pool: Any, since: date, until: date) -> dict[str, Any]:
    """Read-only per-month coverage and missing-file report for archive history."""
    if until < since:
        return {"since": since.isoformat(), "until": until.isoformat(), "months": {}}
    start_ts = datetime(since.year, since.month, since.day, tzinfo=timezone.utc)
    end_ts = datetime(
        until.year, until.month, until.day, tzinfo=timezone.utc
    ) + timedelta(days=1)
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            feat_rows = await conn.fetch(_COVERAGE_FEATURES_SQL, start_ts, end_ts)
            prog_rows = await conn.fetch(_COVERAGE_PROGRESS_SQL, since, until)

    feat_by_month = {str(r["month"]): dict(r) for r in feat_rows}
    missing_by_month: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in prog_rows:
        files = row.get("source_files")
        files = json.loads(files) if isinstance(files, str) else files
        if not isinstance(files, Mapping):
            continue
        day_s = _day_str(row["day"])
        for src, val in sorted(files.items()):
            if val is None or (
                isinstance(val, str) and val.strip().lower() == "missing"
            ):
                missing_by_month[day_s[:7]].append(
                    {"symbol": str(row["symbol"]), "day": day_s, "source": str(src)}
                )

    months: dict[str, dict[str, Any]] = {}
    for mk in sorted(set(feat_by_month) | set(missing_by_month)):
        feat = feat_by_month.get(mk)
        coins = int(feat["coins"]) if feat else 0
        y, m = (int(p) for p in mk.split("-", 1))
        win_days = max(
            0,
            (
                min(until, date(y, m, calendar.monthrange(y, m)[1]))
                - max(since, date(y, m, 1))
            ).days
            + 1,
        )
        missing = sorted(
            missing_by_month.get(mk, ()),
            key=lambda x: (x["day"], x["symbol"], x["source"]),
        )
        months[mk] = {
            "coins": coins,
            "expected_minutes": coins * win_days * 1440,
            "present_minutes": {
                s: int(feat[s]) if feat else 0 for s in COVERAGE_SOURCES
            },
            "missing_files_count": len(missing),
            "missing_files": missing,
        }
    return {"since": since.isoformat(), "until": until.isoformat(), "months": months}


async def spot_audit_archive(
    pool: Any,
    n: int = 200,
    *,
    recompute_fn: Callable[
        [str, datetime], Awaitable[Mapping[str, Any] | None] | Mapping[str, Any] | None
    ],
    seed: int | None = None,
) -> dict[str, Any]:
    """Recompute up to N random archive (symbol, time) rows without writing."""
    empty = {"minutes_checked": 0, "rows_checked": 0, "differences": {}}
    if n <= 0:
        return empty
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            minute_rows = await conn.fetch(_ARCHIVE_MINUTES_SQL)
            if not minute_rows:
                return empty
            minutes = [_utc(r["time"]) for r in minute_rows]
            rng = random.Random(seed)
            sampled_mins = sorted(rng.sample(minutes, min(n, len(minutes))))
            pair_rows = await conn.fetch(_ARCHIVE_PAIRS_SQL, sampled_mins)
            if not pair_rows:
                return empty
            if len(minutes) >= n:
                by_min: dict[datetime, list[str]] = defaultdict(list)
                for r in pair_rows:
                    by_min[_utc(r["time"])].append(str(r["symbol"]))
                picked = sorted(
                    (rng.choice(by_min[m]), m) for m in sampled_mins if by_min.get(m)
                )
            else:
                pairs = [(str(r["symbol"]), _utc(r["time"])) for r in pair_rows]
                picked = sorted(rng.sample(pairs, min(n, len(pairs))))
            stored_rows = [
                dict(r)
                for r in await conn.fetch(
                    _ARCHIVE_ROWS_SQL, [s for s, _ in picked], [t for _, t in picked]
                )
            ]

    diff_counts: Counter[str] = Counter()
    checked_minutes: set[datetime] = set()
    for stored in stored_rows:
        sym, minute = str(stored["symbol"]), _utc(stored["time"])
        checked_minutes.add(minute)
        res = recompute_fn(sym, minute)
        fresh = await res if inspect.isawaitable(res) else res
        if fresh is None:
            diff_counts["missing_recomputed"] += 1
        else:
            for col in compare_feature_rows(stored, fresh):
                diff_counts[col] += 1
    return {
        "minutes_checked": len(checked_minutes),
        "rows_checked": len(stored_rows),
        "differences": dict(sorted(diff_counts.items())),
    }


def _summarize_diffs(values: Sequence[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "median": None, "p95": None}
    arr = np.asarray(values, dtype=np.float64)
    return {
        "count": int(arr.size),
        "median": float(np.percentile(arr, 50)),
        "p95": float(np.percentile(arr, 95)),
    }


def compare_overlap_rows(
    live_rows: Sequence[Mapping[str, Any]],
    archive_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compare overlapping live and archive rows on (symbol, time)."""
    live_map = {(str(r["symbol"]), _utc(r["time"])): r for r in live_rows}
    archive_map = {(str(r["symbol"]), _utc(r["time"])): r for r in archive_rows}
    overlap_keys = sorted(set(live_map) & set(archive_map))
    exact_mismatches: Counter[str] = Counter()
    series: dict[str, list[float]] = {m[0]: [] for m in _DIFF_METRICS}

    for key in overlap_keys:
        live, arch = live_map[key], archive_map[key]
        for col in EXACT_OVERLAP_COLUMNS:
            if not _equal(live.get(col), arch.get(col)):
                exact_mismatches[col] += 1
        for metric, col, status_col, is_pct, scale in _DIFF_METRICS:
            if live.get(status_col) != "VALID" or arch.get(status_col) != "VALID":
                continue
            lv, av = live.get(col), arch.get(col)
            if lv is None or av is None:
                continue
            lf, af = float(lv), float(av)
            if not (math.isfinite(lf) and math.isfinite(af)):
                continue
            if not is_pct:
                series[metric].append(abs(af - lf) * scale)
            elif lf > 0.0 and af > 0.0:
                series[metric].append(abs(af - lf) / lf * scale)

    return {
        "overlap_rows": len(overlap_keys),
        "live_only": len(live_map) - len(overlap_keys),
        "archive_only": len(archive_map) - len(overlap_keys),
        "exact_mismatches": dict(sorted(exact_mismatches.items())),
        **{name: _summarize_diffs(vals) for name, vals in series.items()},
    }

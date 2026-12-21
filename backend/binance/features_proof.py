"""Proof command for Step S5 Binance features: --audit N."""

from __future__ import annotations

import math
import random
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from backend.binance.features import EXTRA_COLUMNS, build_feature_row, load_minute
from backend.features.audit import ABS_TOL, REL_TOL, differences

_CANDLE_LOOKBACK = timedelta(minutes=59)


def _equal(left: Any, right: Any) -> bool:
    """Match backend.features.audit.differences semantics for extra columns."""
    if left is None or right is None:
        return left is right
    if isinstance(left, float) or isinstance(right, float):
        return left == right or (
            left != 0
            and right != 0
            and math.isclose(left, right, rel_tol=REL_TOL, abs_tol=ABS_TOL)
        )
    return left == right


def compare_feature_rows(
    stored: Mapping[str, Any], fresh: Mapping[str, Any]
) -> dict[str, Any]:
    """Compare all MarketFeature1Min fields (via audit.differences) plus extra cols."""
    diffs = differences(stored, fresh)
    for col in EXTRA_COLUMNS:
        left, right = stored.get(col), fresh.get(col)
        if not _equal(left, right):
            diffs[col] = {"stored": left, "recomputed": right}
    return diffs


def _audit_floor(raw_min: datetime, *, retention_truncated: bool) -> datetime:
    """Earliest minute with intact 59m candle lookback and full UTC-day CVD."""
    raw_utc = raw_min.astimezone(timezone.utc)
    if not retention_truncated:
        return raw_utc
    day_start = raw_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    full_day = day_start if raw_utc == day_start else day_start + timedelta(days=1)
    return max(raw_utc + _CANDLE_LOOKBACK, full_day)


async def list_final_minutes(pool: Any) -> list[datetime]:
    """Return all final minutes with intact raw lookback, ordered ascending."""
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            bounds = await conn.fetchrow(
                "SELECT "
                "(SELECT min(time) FROM public.bn_kline_1m) AS raw_min, "
                "(SELECT min(time) FROM bn.market_features_1m) AS feat_min"
            )
            raw_min = bounds["raw_min"] if bounds else None
            if raw_min is None:
                return []
            feat_min = bounds["feat_min"]
            floor = _audit_floor(
                raw_min,
                retention_truncated=feat_min is not None and feat_min < raw_min,
            )
            minute_rows = await conn.fetch(
                "SELECT DISTINCT time FROM bn.market_features_1m "
                "WHERE is_final IS TRUE AND time >= $1 ORDER BY time",
                floor,
            )
    return [r["time"].astimezone(timezone.utc) for r in minute_rows]


async def load_stored_final_minute(
    conn: Any, minute: datetime
) -> dict[str, dict[str, Any]]:
    """Fetch stored final rows for one minute keyed by symbol."""
    stored_rows = await conn.fetch(
        "SELECT * FROM bn.market_features_1m WHERE time = $1 AND is_final IS TRUE",
        minute,
    )
    return {str(r["symbol"]): dict(r) for r in stored_rows}


async def audit_final_minutes(
    pool: Any, n: int, *, seed: int | None = None
) -> dict[str, Any]:
    """Recompute N random final minutes without writing and compare every column."""
    if n <= 0:
        return {"minutes_checked": 0, "rows_checked": 0, "differences": {}}
    candidates = await list_final_minutes(pool)
    if not candidates:
        return {"minutes_checked": 0, "rows_checked": 0, "differences": {}}
    sampled = sorted(random.Random(seed).sample(candidates, min(n, len(candidates))))
    diff_counts: Counter[str] = Counter()
    minutes_checked = 0
    rows_checked = 0
    for minute in sampled:
        async with pool.acquire() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                stored = await load_stored_final_minute(conn, minute)
                if not stored:
                    continue
                sources = await load_minute(conn, minute, symbols=list(stored))
        minutes_checked += 1
        for sym, st in stored.items():
            rows_checked += 1
            src = sources.get(sym)
            if src is None:
                diff_counts["missing_symbol"] += 1
                continue
            fresh = build_feature_row(sym, minute, src, is_final=True)
            for col in compare_feature_rows(st, fresh):
                diff_counts[col] += 1
    return {
        "minutes_checked": minutes_checked,
        "rows_checked": rows_checked,
        "differences": dict(sorted(diff_counts.items())),
    }

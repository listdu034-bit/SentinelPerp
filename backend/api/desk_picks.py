"""Read-only API queries and models for live library-match picks."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal

import asyncpg
from fastapi import HTTPException
from pydantic import BaseModel

from backend.config.settings import venue_cache_key

log = logging.getLogger(__name__)

DESK_PICKS_CACHE_KEY = "api:desk:picks:v1"
DESK_PICK_DETAIL_CACHE_PREFIX = "api:desk:picks:detail:v1:"
DESK_PICKS_CACHE_TTL = 10
PICKS_STALE_AFTER_SECONDS = 12 * 60
LATEST_5M_CLOSE_LOOKBACK = timedelta(hours=2)
PICKS_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '2s'"
PICKS_QUERY_TIMEOUT = 2
RECENT_LEFT_LIMIT = 10
NEAR_MISS_LIMIT = 5
NO_STORE_HEADERS = {"Cache-Control": "no-store"}


def _error(code: int, message: str) -> HTTPException:
    return HTTPException(code, message, headers=NO_STORE_HEADERS)


VALID_PIP_CLASSES = frozenset({"rise", "failed", "top", "fall", "normal"})

PICKS_TABLES_EXIST_SQL = """
SELECT to_regclass('bn.live_pick_scans') IS NOT NULL
   AND to_regclass('bn.live_picks') IS NOT NULL
   AND to_regclass('bn.live_pick_checks') IS NOT NULL
"""

FEATURES_5M_EXISTS_SQL = "SELECT to_regclass('bn.market_features_5m') IS NOT NULL"

LATEST_SCAN_SQL = """
SELECT bar_time, decided_at, library_version, code_commit, coins_scanned,
       skipped, qualified, near_misses, duration_ms, status, error
FROM bn.live_pick_scans
ORDER BY bar_time DESC
LIMIT 1
"""

_PICK_COLUMNS = """
    id, symbol, decision_bar, decided_at, entry_bar, entry_price,
    library_version, code_commit, median_distance, threshold, closeness,
    has_spot, missing, neighbours, path, state, counts, last_checked_bar,
    last_price, exit_bar, exit_price, exit_reason, created_at, updated_at
"""

SCAN_PICKS_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE decision_bar = $1
ORDER BY closeness ASC NULLS LAST, id ASC
"""

OPEN_PICKS_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE state IN ('pending', 'holding')
ORDER BY decision_bar DESC, closeness ASC NULLS LAST, id ASC
"""

RECENT_LEFT_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE state = 'left'
ORDER BY coalesce(exit_bar, updated_at) DESC, id DESC
LIMIT {RECENT_LEFT_LIMIT}
"""

PICK_BY_ID_SQL = f"""
SELECT {_PICK_COLUMNS}
FROM bn.live_picks
WHERE id = $1
"""

PICK_CHECKS_SQL = """
SELECT bar_time, counts, action, price, neighbours
FROM bn.live_pick_checks
WHERE pick_id = $1
ORDER BY bar_time ASC
"""

LATEST_5M_CLOSE_SQL = """
SELECT DISTINCT ON (symbol) symbol, close, time
FROM bn.market_features_5m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND close IS NOT NULL
  AND close > 0
ORDER BY symbol, time DESC
"""

PipClass = Literal["rise", "failed", "top", "fall", "normal"]
PickState = Literal["pending", "holding", "left"]
ExitReason = Literal[
    "wrong_buy", "sell_top_fall", "split", "extended", "entry_missing"
]
ScanStatus = Literal["ok", "late", "failed", "not_scanned"]
DeskPicksStatus = Literal["ok", "empty", "late", "failed", "stale", "never_ran"]


class LivePickScanSummary(BaseModel):
    bar_time: datetime
    decided_at: datetime
    library_version: str | None = None
    code_commit: str | None = None
    coins_scanned: int
    skipped_count: int
    skipped: list[dict[str, Any]] = []
    qualified: int
    duration_ms: int | None = None
    status: ScanStatus
    error: str | None = None


class NearMissItem(BaseModel):
    symbol: str
    n_rise: int = 0
    closeness: float | None = None
    missing: str | None = None
    counts: dict[str, Any] | None = None
    neighbours: list[dict[str, Any]] = []


class LivePickSummary(BaseModel):
    id: int
    symbol: str
    decision_bar: datetime
    decided_at: datetime
    entry_bar: datetime | None = None
    entry_price: float | None = None
    library_version: str | None = None
    code_commit: str | None = None
    median_distance: float | None = None
    threshold: float | None = None
    closeness: float | None = None
    has_spot: bool = False
    missing: list[Any] = []
    state: PickState
    counts: dict[str, Any] = {}
    pips: list[PipClass] = []
    top_neighbour: dict[str, Any] | None = None
    last_checked_bar: datetime | None = None
    last_price: float | None = None
    latest_close: float | None = None
    latest_close_bar: datetime | None = None
    change_pct: float | None = None
    exit_bar: datetime | None = None
    exit_price: float | None = None
    exit_change_pct: float | None = None
    exit_reason: ExitReason | None = None
    created_at: datetime
    updated_at: datetime


class DeskPicksResponse(BaseModel):
    as_of: datetime
    status: DeskPicksStatus
    stale: bool = False
    scan_age_seconds: int | None = None
    scan_age_minutes: int | None = None
    latest_scan: LivePickScanSummary | None = None
    scan_picks: list[LivePickSummary] = []
    open_picks: list[LivePickSummary] = []
    recent_left: list[LivePickSummary] = []
    near_misses: list[NearMissItem] = []


class LivePickCheckItem(BaseModel):
    bar_time: datetime
    counts: dict[str, Any] = {}
    action: str
    price: float | None = None
    neighbours: list[dict[str, Any]] = []


class DeskPickDetailResponse(BaseModel):
    pick: LivePickSummary
    neighbours: list[dict[str, Any]] = []
    path: dict[str, Any] | None = None
    checks: list[LivePickCheckItem] = []


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if isfinite(num) else None


def _decode_json(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return default
    return value


def _neighbour_rank(item: Mapping[str, Any]) -> int:
    rank = item.get("rank")
    return rank if isinstance(rank, int) and not isinstance(rank, bool) else 999


def _sorted_neighbours(raw: Any) -> list[dict[str, Any]]:
    decoded = _decode_json(raw, [])
    if not isinstance(decoded, list):
        return []
    items = [item for item in decoded if isinstance(item, dict)]
    return sorted(items, key=_neighbour_rank)


def _extract_pips(
    neighbours: Sequence[Mapping[str, Any]],
    counts: Mapping[str, Any],
) -> list[PipClass]:
    pips: list[PipClass] = []
    for item in neighbours[:9]:
        cls = item.get("class")
        if isinstance(cls, str) and cls in VALID_PIP_CLASSES:
            pips.append(cls)  # type: ignore[arg-type]
    if pips:
        return pips
    rise = max(0, int(counts.get("rise") or 0))
    top_fall = max(0, int(counts.get("top_fall") or 0))
    failed = max(0, int(counts.get("failed") or 0))
    total = min(9, int(counts.get("k") or (rise + top_fall + failed)))
    if total <= 0:
        return []
    base: list[PipClass] = ["rise"] * rise + ["top"] * top_fall + ["failed"] * failed
    synth = base[:total]
    while len(synth) < total:
        synth.append("normal")
    return synth


def _pct_change(entry_price: float | None, price: float | None) -> float | None:
    if entry_price is None or price is None or entry_price <= 0 or price <= 0:
        return None
    return ((price - entry_price) / entry_price) * 100.0


def _build_pick_summary(
    row: Mapping[str, Any],
    latest_closes: Mapping[str, tuple[float, datetime]],
) -> tuple[LivePickSummary, list[dict[str, Any]]]:
    neighbours = _sorted_neighbours(row["neighbours"])
    counts_raw = _decode_json(row["counts"], {})
    counts = counts_raw if isinstance(counts_raw, dict) else {}
    missing_raw = _decode_json(row["missing"], [])
    missing = missing_raw if isinstance(missing_raw, list) else []

    symbol = str(row["symbol"])
    entry_price = _finite(row["entry_price"])
    last_price = _finite(row["last_price"])
    exit_price = _finite(row["exit_price"])
    close_pair = latest_closes.get(symbol)
    latest_close = close_pair[0] if close_pair is not None else last_price
    latest_close_bar = close_pair[1] if close_pair is not None else None

    summary = LivePickSummary(
        id=int(row["id"]),
        symbol=symbol,
        decision_bar=row["decision_bar"],
        decided_at=row["decided_at"],
        entry_bar=row["entry_bar"],
        entry_price=entry_price,
        library_version=row["library_version"],
        code_commit=row["code_commit"],
        median_distance=_finite(row["median_distance"]),
        threshold=_finite(row["threshold"]),
        closeness=_finite(row["closeness"]),
        has_spot=bool(row["has_spot"]),
        missing=missing,
        state=row["state"],
        counts=counts,
        pips=_extract_pips(neighbours, counts),
        top_neighbour=neighbours[0] if neighbours else None,
        last_checked_bar=row["last_checked_bar"],
        last_price=last_price,
        latest_close=latest_close,
        latest_close_bar=latest_close_bar,
        change_pct=_pct_change(entry_price, latest_close),
        exit_bar=row["exit_bar"],
        exit_price=exit_price,
        exit_change_pct=_pct_change(entry_price, exit_price),
        exit_reason=row["exit_reason"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )
    return summary, neighbours


def _parse_near_misses(raw: Any) -> list[NearMissItem]:
    decoded = _decode_json(raw, [])
    if not isinstance(decoded, list):
        return []
    items: list[NearMissItem] = []
    for entry in decoded[:NEAR_MISS_LIMIT]:
        if not isinstance(entry, dict) or not entry.get("symbol"):
            continue
        counts = entry.get("counts") if isinstance(entry.get("counts"), dict) else None
        neighbours = _sorted_neighbours(entry.get("neighbours"))
        raw_missing = entry.get("missing")
        missing_text = str(raw_missing) if raw_missing is not None else None
        items.append(
            NearMissItem(
                symbol=str(entry["symbol"]),
                n_rise=max(0, int(entry.get("n_rise") or 0)),
                closeness=_finite(entry.get("closeness")),
                missing=missing_text,
                counts=counts,
                neighbours=neighbours,
            )
        )
    return items


async def _fetch_latest_5m_closes(
    db: Any,
    symbols: Sequence[str],
    *,
    now: datetime,
) -> dict[str, tuple[float, datetime]]:
    unique_symbols = sorted({s for s in symbols if s})
    if not unique_symbols:
        return {}
    has_5m = await db.fetchval(FEATURES_5M_EXISTS_SQL, timeout=PICKS_QUERY_TIMEOUT)
    if not has_5m:
        return {}
    since = now.astimezone(timezone.utc) - LATEST_5M_CLOSE_LOOKBACK
    rows = await db.fetch(
        LATEST_5M_CLOSE_SQL,
        unique_symbols,
        since,
        timeout=PICKS_QUERY_TIMEOUT,
    )
    out: dict[str, tuple[float, datetime]] = {}
    for row in rows:
        close = _finite(row["close"])
        if close is not None and close > 0:
            out[str(row["symbol"])] = (close, row["time"])
    return out


async def _redis_get(redis: Any, key: str) -> str | None:
    if redis is None:
        return None
    try:
        return await redis.get(key)
    except Exception:
        log.debug("Failed to read desk picks cache", exc_info=True)
        return None


async def _redis_set(redis: Any, key: str, value: str, ttl: int) -> None:
    if redis is None:
        return
    try:
        await redis.set(key, value, ex=ttl)
    except Exception:
        log.debug("Failed to write desk picks cache", exc_info=True)


async def read_desk_picks(
    db: Any,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPicksResponse:
    """Read latest live-pick scan, current/open/left picks, and near misses."""
    cache_key = venue_cache_key(DESK_PICKS_CACHE_KEY, venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPicksResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                PICKS_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            scan_row = await db.fetchrow(LATEST_SCAN_SQL, timeout=PICKS_QUERY_TIMEOUT)
            if scan_row is None:
                result = DeskPicksResponse(
                    as_of=as_of,
                    status="never_ran",
                    stale=False,
                    scan_age_seconds=None,
                    scan_age_minutes=None,
                    latest_scan=None,
                    scan_picks=[],
                    open_picks=[],
                    recent_left=[],
                    near_misses=[],
                )
            else:
                scan_pick_rows = await db.fetch(
                    SCAN_PICKS_SQL,
                    scan_row["bar_time"],
                    timeout=PICKS_QUERY_TIMEOUT,
                )
                open_pick_rows = await db.fetch(
                    OPEN_PICKS_SQL, timeout=PICKS_QUERY_TIMEOUT
                )
                left_pick_rows = await db.fetch(
                    RECENT_LEFT_SQL, timeout=PICKS_QUERY_TIMEOUT
                )

                all_symbols = [
                    str(r["symbol"])
                    for r in (*scan_pick_rows, *open_pick_rows, *left_pick_rows)
                ]
                latest_closes = await _fetch_latest_5m_closes(
                    db, all_symbols, now=as_of
                )

                skipped_raw = _decode_json(scan_row["skipped"], [])
                if isinstance(skipped_raw, list):
                    skipped = [item for item in skipped_raw if isinstance(item, dict)]
                else:
                    skipped = []
                raw_duration = scan_row["duration_ms"]
                duration_ms = int(raw_duration) if raw_duration is not None else None
                latest_scan = LivePickScanSummary(
                    bar_time=scan_row["bar_time"],
                    decided_at=scan_row["decided_at"],
                    library_version=scan_row["library_version"],
                    code_commit=scan_row["code_commit"],
                    coins_scanned=int(scan_row["coins_scanned"]),
                    skipped_count=len(skipped),
                    skipped=skipped,
                    qualified=int(scan_row["qualified"]),
                    duration_ms=duration_ms,
                    status=scan_row["status"],
                    error=scan_row["error"],
                )

                decided_at = latest_scan.decided_at.astimezone(timezone.utc)
                age_seconds = max(0, int((as_of - decided_at).total_seconds()))
                age_minutes = age_seconds // 60
                is_stale = age_seconds > PICKS_STALE_AFTER_SECONDS

                scan_picks = [
                    _build_pick_summary(r, latest_closes)[0] for r in scan_pick_rows
                ]
                open_picks = [
                    _build_pick_summary(r, latest_closes)[0] for r in open_pick_rows
                ]
                recent_left = [
                    _build_pick_summary(r, latest_closes)[0] for r in left_pick_rows
                ]
                near_misses = _parse_near_misses(scan_row["near_misses"])

                if is_stale:
                    status: DeskPicksStatus = "stale"
                elif latest_scan.status == "failed":
                    status = "failed"
                elif latest_scan.status in ("late", "not_scanned"):
                    status = "late"
                elif latest_scan.qualified == 0 and not scan_picks:
                    status = "empty"
                else:
                    status = "ok"

                result = DeskPicksResponse(
                    as_of=as_of,
                    status=status,
                    stale=is_stale,
                    scan_age_seconds=age_seconds,
                    scan_age_minutes=age_minutes,
                    latest_scan=latest_scan,
                    scan_picks=scan_picks,
                    open_picks=open_picks,
                    recent_left=recent_left,
                    near_misses=near_misses,
                )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "实时选币读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read live picks", exc_info=True)
        raise _error(503, "实时选币数据暂不可用") from None

    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result


async def read_desk_pick_detail(
    db: Any,
    pick_id: int,
    redis: Any = None,
    *,
    venue: Literal["okx", "binance"] = "binance",
    now: datetime | None = None,
) -> DeskPickDetailResponse:
    """Read one live pick's nine neighbours, overlaid path, and check history."""
    if pick_id <= 0:
        raise _error(404, "未找到该选币记录")

    cache_key = venue_cache_key(f"{DESK_PICK_DETAIL_CACHE_PREFIX}{pick_id}", venue)
    cached = await _redis_get(redis, cache_key)
    if cached:
        return DeskPickDetailResponse.model_validate_json(cached)

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        async with db.transaction(readonly=True):
            await db.execute(PICKS_STATEMENT_TIMEOUT_SQL)
            tables_ready = await db.fetchval(
                PICKS_TABLES_EXIST_SQL, timeout=PICKS_QUERY_TIMEOUT
            )
            if not tables_ready:
                raise _error(503, "实时选币数据表不可用")

            row = await db.fetchrow(
                PICK_BY_ID_SQL, pick_id, timeout=PICKS_QUERY_TIMEOUT
            )
            if row is None:
                raise _error(404, "未找到该选币记录")

            check_rows = await db.fetch(
                PICK_CHECKS_SQL, pick_id, timeout=PICKS_QUERY_TIMEOUT
            )
            latest_closes = await _fetch_latest_5m_closes(
                db, [str(row["symbol"])], now=as_of
            )
    except HTTPException:
        raise
    except TimeoutError:
        raise _error(503, "选币详情读取超时") from None
    except (asyncpg.PostgresError, OSError):
        log.warning("Failed to read live pick detail id=%s", pick_id, exc_info=True)
        raise _error(503, "选币详情暂不可用") from None

    summary, neighbours = _build_pick_summary(row, latest_closes)
    path_raw = _decode_json(row["path"], None)
    path = path_raw if isinstance(path_raw, dict) else None
    checks: list[LivePickCheckItem] = []
    for chk in check_rows:
        cnt_raw = _decode_json(chk["counts"], {})
        checks.append(
            LivePickCheckItem(
                bar_time=chk["bar_time"],
                counts=cnt_raw if isinstance(cnt_raw, dict) else {},
                action=str(chk["action"]),
                price=_finite(chk["price"]),
                neighbours=_sorted_neighbours(chk["neighbours"]),
            )
        )

    result = DeskPickDetailResponse(
        pick=summary,
        neighbours=neighbours,
        path=path,
        checks=checks,
    )
    await _redis_set(redis, cache_key, result.model_dump_json(), DESK_PICKS_CACHE_TTL)
    return result

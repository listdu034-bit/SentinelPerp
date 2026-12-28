"""Binance SPOT 1m kline history backfill, audit, and coverage CLI (doc 89 S2).

Runs as a polite one-off command inside the existing `binance-spot` container
(no new service, no numpy/httpx requirement):

    docker compose run --rm --no-deps binance-spot \
        python -m backend.binance.spot_history --start 2026-11-05 --end 2026-12-28

    docker compose run --rm --no-deps binance-spot \
        python -m backend.binance.spot_history --audit 2026-12-29 --sample 30
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import tempfile
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import asyncpg
import structlog

from backend.binance.kline_archive import (
    ARCHIVE_START,
    MAX_CONCURRENCY,
    ArchiveDownloader,
    parse_kline_zip,
    spot_kline_archive_url,
)
from backend.binance.rest import BinanceRestClient, make_spot_rest_clients
from backend.binance.spot_mapping import (
    SpotPairWindow,
    discover_delisted_spot_pairs,
    load_backfill_spot_pairs,
    load_spot_pairs,
)
from backend.config.settings import get_settings
from backend.utils.logger import configure_logging
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
DEFAULT_WORKERS = 4
DEFAULT_AUDIT_SAMPLE = 30
AUDIT_ABS_TOL = Decimal("1e-6")
TAKER_CLAMP_ABS_TOL = Decimal("1e-6")
TAKER_CLAMP_REL_TOL = Decimal("1e-3")
SPOT_FUTURES_RATE_LIMIT_MS = 1000
_UPSERT_LOCK_RETRIES = 4
_UPSERT_LOCK_RETRY_BASE_S = 1.0
_LOCK_ERRORS = (
    asyncpg.exceptions.LockNotAvailableError,
    asyncpg.exceptions.DeadlockDetectedError,
)
AUDIT_NUMERIC_FIELDS: tuple[tuple[str, str], ...] = (
    ("open", "open"),
    ("high", "high"),
    ("low", "low"),
    ("close", "close"),
    ("quote_volume", "quote_volume"),
    ("taker_buy_quote_volume", "taker_buy_quote_volume"),
)
MUST_INCLUDE_EXACT_PERPS: tuple[str, ...] = ("RESOLV-USDT-SWAP", "INIT-USDT-SWAP")
MUST_INCLUDE_ALIAS_PERPS: tuple[str, ...] = (
    "LUNA2-USDT-SWAP",
    "RAYSOL-USDT-SWAP",
    "DODOX-USDT-SWAP",
)

_UPSERT_SPOT_KLINES_SQL = """
WITH ins AS (
    INSERT INTO public.bn_spot_kline_1m (
        time,
        symbol,
        spot_symbol,
        open,
        high,
        low,
        close,
        quote_volume,
        trades,
        taker_buy_quote_volume,
        received_at
    )
    SELECT
        t, $1, $2, o, h, l, c, qv, tr, tbqv, $11
    FROM unnest(
        $3::timestamptz[],
        $4::numeric[],
        $5::numeric[],
        $6::numeric[],
        $7::numeric[],
        $8::numeric[],
        $9::bigint[],
        $10::numeric[]
    ) AS u(t, o, h, l, c, qv, tr, tbqv)
    ON CONFLICT (symbol, time) DO NOTHING
    RETURNING 1
)
SELECT count(*)::integer FROM ins
"""

_EXISTING_DAY_COUNTS_SQL = """
SELECT (time AT TIME ZONE 'UTC')::date AS day, count(*)::integer AS n
FROM public.bn_spot_kline_1m
WHERE symbol = $1 AND time >= $2 AND time < $3
GROUP BY 1
"""

_COVERAGE_DAY_COUNTS_SQL = """
SELECT symbol, (time AT TIME ZONE 'UTC')::date AS day, count(*)::integer AS n
FROM public.bn_spot_kline_1m
WHERE time >= $1 AND time < $2
GROUP BY 1, 2
"""

_OUT_OF_BOUNDS_SQL = """
SELECT count(*)::integer
FROM public.bn_spot_kline_1m k
JOIN public.bn_spot_pairs p ON p.perp_symbol = k.symbol
WHERE k.time >= $1 AND k.time < $2
  AND (
      (p.first_kline_at IS NOT NULL
       AND k.time < date_trunc('minute', p.first_kline_at, 'UTC'))
      OR
      (p.delisted_at IS NOT NULL
       AND k.time > date_trunc('minute', p.delisted_at, 'UTC'))
  )
"""

_AUDIT_LIVE_DAY_SQL = """
SELECT time, open, high, low, close, quote_volume, trades, taker_buy_quote_volume
FROM public.bn_spot_kline_1m
WHERE symbol = $1 AND time >= $2 AND time < $3
ORDER BY time
"""


def _day_start_utc(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=UTC)


def _day_end_utc(d: date) -> datetime:
    return _day_start_utc(d) + timedelta(days=1)


def _floor_minute(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(second=0, microsecond=0)


def _is_past_month(day: date, today_utc: date) -> bool:
    return (day.year, day.month) < (today_utc.year, today_utc.month)


def pair_active_day_bounds(
    pair: SpotPairWindow, start: date, end: date
) -> tuple[date, date] | None:
    """Return inclusive UTC [lo, hi] dates eligible for this pair, or None."""
    lo = start
    if pair.first_kline_at is not None:
        lo = max(lo, pair.first_kline_at.astimezone(UTC).date())
    hi = end
    if pair.delisted_at is not None:
        hi = min(hi, pair.delisted_at.astimezone(UTC).date())
    return (lo, hi) if lo <= hi else None


def expected_day_minutes(pair: SpotPairWindow, day: date) -> int:
    """Exact causal expected minutes for a pair on one UTC day."""
    d_start = _day_start_utc(day)
    d_end = _day_end_utc(day)
    lo = (
        max(d_start, _floor_minute(pair.first_kline_at))
        if pair.first_kline_at
        else d_start
    )
    hi = (
        min(d_end, _floor_minute(pair.delisted_at) + MINUTE)
        if pair.delisted_at
        else d_end
    )
    if lo >= hi:
        return 0
    return int((hi - lo).total_seconds() // 60)


def _clamp_archive_taker_buy(
    taker: Decimal,
    quote: Decimal,
    *,
    symbol: str,
    minute: datetime,
) -> tuple[Decimal | None, bool]:
    if taker <= quote:
        return taker, False
    tol = max(TAKER_CLAMP_ABS_TOL, quote * TAKER_CLAMP_REL_TOL)
    if taker - quote <= tol:
        log.warning(
            "binance_spot_archive_taker_clamped",
            symbol=symbol,
            minute=minute.isoformat(),
            taker=str(taker),
            quote=str(quote),
        )
        return quote, True
    log.warning(
        "binance_spot_archive_taker_exceeds_tolerance",
        symbol=symbol,
        minute=minute.isoformat(),
        taker=str(taker),
        quote=str(quote),
    )
    return None, False


def _filter_causal_day_rows(
    pair: SpotPairWindow,
    day: date,
    parsed: Mapping[datetime, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], int, int]:
    """Filter parsed archive rows to [day_start, day_end) & causal pair bounds."""
    d_start = _day_start_utc(day)
    d_end = _day_end_utc(day)
    floor_first = _floor_minute(pair.first_kline_at) if pair.first_kline_at else None
    floor_delist = _floor_minute(pair.delisted_at) if pair.delisted_at else None

    rows: list[dict[str, Any]] = []
    clamped = 0
    dropped = 0
    for ts in sorted(parsed):
        if ts < d_start or ts >= d_end:
            continue
        if floor_first is not None and ts < floor_first:
            continue
        if floor_delist is not None and ts > floor_delist:
            continue
        r = parsed[ts]
        tbqv, was_clamped = _clamp_archive_taker_buy(
            r["taker_buy_quote_volume"],
            r["quote_volume"],
            symbol=pair.perp_symbol,
            minute=ts,
        )
        if tbqv is None:
            dropped += 1
            continue
        if was_clamped:
            clamped += 1
        rows.append(
            {
                "time": ts,
                "open": r["open"],
                "high": r["high"],
                "low": r["low"],
                "close": r["close"],
                "quote_volume": r["quote_volume"],
                "trades": int(r["trade_count"]),
                "taker_buy_quote_volume": tbqv,
            }
        )
    return rows, clamped, dropped


async def upsert_spot_klines(
    pool: Any,
    perp_symbol: str,
    spot_symbol: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    received_at: datetime,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> tuple[int, int]:
    """Insert rows with ON CONFLICT (symbol, time) DO NOTHING; return (ins, skip)."""
    if not rows:
        return 0, 0
    times = [r["time"] for r in rows]
    opens = [r["open"] for r in rows]
    highs = [r["high"] for r in rows]
    lows = [r["low"] for r in rows]
    closes = [r["close"] for r in rows]
    qvols = [r["quote_volume"] for r in rows]
    trades = [int(r["trades"]) for r in rows]
    tbqvs = [r["taker_buy_quote_volume"] for r in rows]

    for attempt in range(_UPSERT_LOCK_RETRIES):
        try:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("SET LOCAL lock_timeout = '5s'")
                    await conn.execute("SET LOCAL statement_timeout = '30s'")
                    inserted = int(
                        await conn.fetchval(
                            _UPSERT_SPOT_KLINES_SQL,
                            perp_symbol,
                            spot_symbol,
                            times,
                            opens,
                            highs,
                            lows,
                            closes,
                            qvols,
                            trades,
                            tbqvs,
                            received_at,
                        )
                    )
            return inserted, len(rows) - inserted
        except _LOCK_ERRORS:
            if attempt + 1 >= _UPSERT_LOCK_RETRIES:
                raise
            await sleep(_UPSERT_LOCK_RETRY_BASE_S * (2**attempt))
    raise RuntimeError("Unreachable upsert retry loop")  # pragma: no cover


async def _download_day_or_monthly(
    downloader: ArchiveDownloader,
    pair: SpotPairWindow,
    day: date,
    *,
    today_utc: date,
    monthly_cache: dict[str, dict[datetime, dict[str, Any]] | None],
) -> tuple[dict[datetime, dict[str, Any]] | None, bool]:
    """Download daily spot zip; fall back to cached monthly zip on 404 for old months.

    Returns (parsed_rows_or_None, used_monthly_fallback).
    """
    daily_url = spot_kline_archive_url(
        pair.spot_symbol, day.isoformat(), monthly=False
    )
    path = await downloader.download(daily_url, verify_checksum=True)
    if path is not None:
        try:
            return parse_kline_zip(path, _day_start_utc(day), _day_end_utc(day)), False
        finally:
            downloader.cleanup(path)

    if not _is_past_month(day, today_utc):
        return None, False

    ym = day.strftime("%Y-%m")
    if ym not in monthly_cache:
        monthly_url = spot_kline_archive_url(pair.spot_symbol, ym, monthly=True)
        mpath = await downloader.download(monthly_url, verify_checksum=True)
        if mpath is None:
            monthly_cache[ym] = None
        else:
            try:
                monthly_cache[ym] = parse_kline_zip(mpath)
            finally:
                downloader.cleanup(mpath)
    month_rows = monthly_cache[ym]
    if month_rows is None:
        return None, True
    d_start = _day_start_utc(day)
    d_end = _day_end_utc(day)
    sliced = {ts: r for ts, r in month_rows.items() if d_start <= ts < d_end}
    return (sliced if sliced else None), True


async def backfill_spot_history(
    pool: Any,
    downloader: ArchiveDownloader,
    *,
    start_date: date,
    end_date: date,
    symbols: Sequence[str] | None = None,
    workers: int = DEFAULT_WORKERS,
    force: bool = False,
    now_fn: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Backfill public.bn_spot_kline_1m for all VALID/DELISTED pairs in [start, end]."""
    if end_date < start_date:
        raise ValueError(f"end_date ({end_date}) < start_date ({start_date})")
    if not 1 <= workers <= MAX_CONCURRENCY:
        raise ValueError(f"workers must be 1..{MAX_CONCURRENCY}")

    clock_fn = now_fn or (lambda: datetime.now(UTC))
    today_utc = clock_fn().astimezone(UTC).date()
    pairs = await load_backfill_spot_pairs(pool, symbols=symbols)
    sem = asyncio.Semaphore(workers)

    stats: dict[str, Any] = {
        "start": start_date.isoformat(),
        "end": end_date.isoformat(),
        "pairs_total": len(pairs),
        "pairs_processed": 0,
        "pairs_skipped_window": 0,
        "days_checked": 0,
        "days_skipped_complete": 0,
        "days_backfilled": 0,
        "days_monthly_fallback": 0,
        "days_404": 0,
        "rows_inserted": 0,
        "rows_skipped_conflict": 0,
        "rows_clamped": 0,
        "rows_dropped_invalid": 0,
        "checksum_errors": 0,
        "errors": [],
    }

    async def _run_pair(pair: SpotPairWindow) -> None:
        bounds = pair_active_day_bounds(pair, start_date, end_date)
        if bounds is None:
            stats["pairs_skipped_window"] += 1
            log.info(
                "binance_spot_history_pair_outside_window",
                perp_symbol=pair.perp_symbol,
                spot_symbol=pair.spot_symbol,
                status=pair.status,
                first_kline_at=(
                    pair.first_kline_at.isoformat() if pair.first_kline_at else None
                ),
                delisted_at=pair.delisted_at.isoformat() if pair.delisted_at else None,
            )
            return

        lo_day, hi_day = bounds
        async with sem:
            existing_counts: dict[date, int] = {}
            if not force:
                async with pool.acquire() as conn:
                    crows = await conn.fetch(
                        _EXISTING_DAY_COUNTS_SQL,
                        pair.perp_symbol,
                        _day_start_utc(lo_day),
                        _day_end_utc(hi_day),
                    )
                existing_counts = {r["day"]: int(r["n"]) for r in crows}

            monthly_cache: dict[str, dict[datetime, dict[str, Any]] | None] = {}
            cur = lo_day
            first_day = (
                pair.first_kline_at.astimezone(UTC).date()
                if pair.first_kline_at
                else None
            )
            delist_day = (
                pair.delisted_at.astimezone(UTC).date() if pair.delisted_at else None
            )

            while cur <= hi_day:
                exp_min = expected_day_minutes(pair, cur)
                if exp_min <= 0:
                    cur += timedelta(days=1)
                    continue
                stats["days_checked"] += 1
                if not force and existing_counts.get(cur, 0) >= exp_min:
                    stats["days_skipped_complete"] += 1
                    cur += timedelta(days=1)
                    continue

                try:
                    parsed, used_monthly = await _download_day_or_monthly(
                        downloader,
                        pair,
                        cur,
                        today_utc=today_utc,
                        monthly_cache=monthly_cache,
                    )
                except ValueError as exc:
                    msg = str(exc)
                    if "checksum" in msg.lower() or "corrupt zip" in msg.lower():
                        stats["checksum_errors"] += 1
                    stats["errors"].append(
                        {
                            "perp_symbol": pair.perp_symbol,
                            "spot_symbol": pair.spot_symbol,
                            "day": cur.isoformat(),
                            "error": msg[:200],
                        }
                    )
                    log.warning(
                        "binance_spot_archive_parse_or_checksum_failed",
                        perp_symbol=pair.perp_symbol,
                        spot_symbol=pair.spot_symbol,
                        day=cur.isoformat(),
                        error=msg[:200],
                    )
                    cur += timedelta(days=1)
                    continue
                except Exception as exc:
                    stats["errors"].append(
                        {
                            "perp_symbol": pair.perp_symbol,
                            "spot_symbol": pair.spot_symbol,
                            "day": cur.isoformat(),
                            "error": f"{type(exc).__name__}: {str(exc)[:180]}",
                        }
                    )
                    log.warning(
                        "binance_spot_archive_download_failed",
                        perp_symbol=pair.perp_symbol,
                        spot_symbol=pair.spot_symbol,
                        day=cur.isoformat(),
                        error_type=type(exc).__name__,
                        error=str(exc)[:180],
                    )
                    cur += timedelta(days=1)
                    continue

                if parsed is None:
                    stats["days_404"] += 1
                    reason = (
                        "boundary_404"
                        if (cur == first_day or cur == delist_day)
                        else "archive_404"
                    )
                    log.info(
                        "binance_spot_archive_missing",
                        perp_symbol=pair.perp_symbol,
                        spot_symbol=pair.spot_symbol,
                        day=cur.isoformat(),
                        reason=reason,
                    )
                    cur += timedelta(days=1)
                    continue

                rows, clamped, dropped = _filter_causal_day_rows(pair, cur, parsed)
                stats["rows_clamped"] += clamped
                stats["rows_dropped_invalid"] += dropped
                if rows:
                    inserted, skipped = await upsert_spot_klines(
                        pool,
                        pair.perp_symbol,
                        pair.spot_symbol,
                        rows,
                        received_at=clock_fn().astimezone(UTC),
                    )
                    stats["rows_inserted"] += inserted
                    stats["rows_skipped_conflict"] += skipped
                stats["days_backfilled"] += 1
                if used_monthly:
                    stats["days_monthly_fallback"] += 1
                cur += timedelta(days=1)

            stats["pairs_processed"] += 1

    await asyncio.gather(*(_run_pair(p) for p in pairs))
    return stats


def select_audit_pairs(
    valid_pairs: Sequence[SpotPairWindow],
    day: date,
    *,
    sample_size: int = DEFAULT_AUDIT_SAMPLE,
    seed: int | None = None,
) -> tuple[list[SpotPairWindow], dict[str, list[str]]]:
    """Select up to sample_size VALID pairs active on day with required cohorts."""
    active = [p for p in valid_pairs if expected_day_minutes(p, day) > 0]
    by_perp = {p.perp_symbol: p for p in active}

    selected: list[SpotPairWindow] = []
    seen: set[str] = set()
    must_matched: dict[str, list[str]] = {
        "exact": [],
        "1000x": [],
        "aliases": [],
        "non_ascii": [],
    }

    def _add(p: SpotPairWindow, bucket: str) -> None:
        if p.perp_symbol not in seen:
            seen.add(p.perp_symbol)
            selected.append(p)
            must_matched[bucket].append(p.perp_symbol)

    for sym in MUST_INCLUDE_EXACT_PERPS:
        if sym in by_perp:
            _add(by_perp[sym], "exact")

    mult_candidates = sorted(
        (p for p in active if p.multiplier > 1),
        key=lambda p: (
            0 if p.perp_symbol == "1000PEPE-USDT-SWAP" else 1,
            p.perp_symbol,
        ),
    )
    if mult_candidates:
        _add(mult_candidates[0], "1000x")

    for sym in MUST_INCLUDE_ALIAS_PERPS:
        if sym in by_perp:
            _add(by_perp[sym], "aliases")

    non_ascii_candidates = sorted(
        (p for p in active if not p.spot_symbol.isascii()),
        key=lambda p: p.perp_symbol,
    )
    if non_ascii_candidates:
        _add(non_ascii_candidates[0], "non_ascii")

    if sample_size > len(selected):
        remaining = [p for p in active if p.perp_symbol not in seen]
        rng = random.Random(seed if seed is not None else int(day.strftime("%Y%m%d")))
        need = min(sample_size - len(selected), len(remaining))
        for p in sorted(rng.sample(remaining, need), key=lambda x: x.perp_symbol):
            seen.add(p.perp_symbol)
            selected.append(p)

    return selected, must_matched


async def audit_spot_day(
    pool: Any,
    downloader: ArchiveDownloader,
    day: date,
    *,
    sample_size: int = DEFAULT_AUDIT_SAMPLE,
    seed: int | None = None,
    symbols: Sequence[str] | None = None,
    abs_tol: Decimal = AUDIT_ABS_TOL,
) -> dict[str, Any]:
    """Compare live public.bn_spot_kline_1m rows vs daily spot archive for one day."""
    valid_pairs, _ = await load_spot_pairs(pool)
    if symbols:
        want = {s.strip().upper() for s in symbols if s and s.strip()}
        valid_pairs = [
            p
            for p in valid_pairs
            if p.perp_symbol.upper() in want
            or p.spot_symbol.upper() in want
            or p.perp_symbol.removesuffix("-USDT-SWAP").upper() in want
        ]
    selected, must_matched = select_audit_pairs(
        valid_pairs, day, sample_size=sample_size, seed=seed
    )
    d_start = _day_start_utc(day)
    d_end = _day_end_utc(day)

    pair_reports: list[dict[str, Any]] = []
    overall_max_diffs: dict[str, Decimal] = {
        live_k: Decimal("0") for live_k, _ in AUDIT_NUMERIC_FIELDS
    }
    total_trade_mismatches = 0
    total_tb_gt_q_archive = 0
    total_tb_gt_q_live = 0

    for pair in selected:
        url = spot_kline_archive_url(pair.spot_symbol, day.isoformat(), monthly=False)
        try:
            path = await downloader.download(url, verify_checksum=True)
        except Exception as exc:
            pair_reports.append(
                {
                    "perp_symbol": pair.perp_symbol,
                    "spot_symbol": pair.spot_symbol,
                    "passed": False,
                    "error": f"{type(exc).__name__}: {str(exc)[:180]}",
                }
            )
            continue
        if path is None:
            pair_reports.append(
                {
                    "perp_symbol": pair.perp_symbol,
                    "spot_symbol": pair.spot_symbol,
                    "passed": False,
                    "error": "archive_404",
                }
            )
            continue
        try:
            archive_rows = parse_kline_zip(path, d_start, d_end)
        finally:
            downloader.cleanup(path)

        async with pool.acquire() as conn:
            db_rows = await conn.fetch(
                _AUDIT_LIVE_DAY_SQL, pair.perp_symbol, d_start, d_end
            )
        live_rows = {r["time"].astimezone(UTC): dict(r) for r in db_rows}

        arch_mins = set(archive_rows)
        live_mins = set(live_rows)
        matched_mins = sorted(arch_mins & live_mins)
        missing_in_live = len(arch_mins - live_mins)
        extra_in_live = len(live_mins - arch_mins)
        denom = max(len(arch_mins), len(live_mins))
        match_pct = (len(matched_mins) / denom * 100.0) if denom > 0 else 0.0

        tb_gt_q_arch = sum(
            1
            for r in archive_rows.values()
            if r["taker_buy_quote_volume"] > r["quote_volume"]
        )
        tb_gt_q_live = sum(
            1
            for r in live_rows.values()
            if Decimal(str(r["taker_buy_quote_volume"]))
            > Decimal(str(r["quote_volume"]))
        )
        total_tb_gt_q_archive += tb_gt_q_arch
        total_tb_gt_q_live += tb_gt_q_live

        max_diffs: dict[str, Decimal] = {
            live_k: Decimal("0") for live_k, _ in AUDIT_NUMERIC_FIELDS
        }
        trade_mismatches = 0
        for ts in matched_mins:
            ar = archive_rows[ts]
            lr = live_rows[ts]
            if int(lr["trades"]) != int(ar["trade_count"]):
                trade_mismatches += 1
            for live_k, arch_k in AUDIT_NUMERIC_FIELDS:
                diff = abs(Decimal(str(lr[live_k])) - Decimal(str(ar[arch_k])))
                if diff > max_diffs[live_k]:
                    max_diffs[live_k] = diff
                if diff > overall_max_diffs[live_k]:
                    overall_max_diffs[live_k] = diff
        total_trade_mismatches += trade_mismatches

        passed = (
            len(arch_mins) > 0
            and missing_in_live == 0
            and extra_in_live == 0
            and trade_mismatches == 0
            and tb_gt_q_arch == 0
            and tb_gt_q_live == 0
            and all(v <= abs_tol for v in max_diffs.values())
        )
        pair_reports.append(
            {
                "perp_symbol": pair.perp_symbol,
                "spot_symbol": pair.spot_symbol,
                "multiplier": pair.multiplier,
                "archive_rows": len(arch_mins),
                "live_rows": len(live_mins),
                "missing_in_live": missing_in_live,
                "extra_in_live": extra_in_live,
                "minute_match_pct": round(match_pct, 4),
                "trade_mismatches": trade_mismatches,
                "taker_buy_gt_quote_volume_archive": tb_gt_q_arch,
                "taker_buy_gt_quote_volume_live": tb_gt_q_live,
                "max_abs_diff": {k: float(v) for k, v in max_diffs.items()},
                "passed": passed,
            }
        )

    passed_all = bool(pair_reports) and all(r["passed"] for r in pair_reports)
    return {
        "day": day.isoformat(),
        "sample_requested": sample_size,
        "sample_checked": len(pair_reports),
        "must_include_matched": must_matched,
        "passed": passed_all,
        "failed_pairs": [r["perp_symbol"] for r in pair_reports if not r["passed"]],
        "total_trade_mismatches": total_trade_mismatches,
        "total_taker_buy_gt_quote_volume_archive": total_tb_gt_q_archive,
        "total_taker_buy_gt_quote_volume_live": total_tb_gt_q_live,
        "overall_max_abs_diff": {k: float(v) for k, v in overall_max_diffs.items()},
        "pairs": pair_reports,
    }


async def spot_coverage_report(
    pool: Any,
    start_date: date,
    end_date: date,
    *,
    symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Read-only per-day coverage report: rows / (active VALID pairs * 1440)."""
    if end_date < start_date:
        return {
            "start": start_date.isoformat(),
            "end": end_date.isoformat(),
            "out_of_bounds_rows": 0,
            "days": [],
        }

    pairs = await load_backfill_spot_pairs(pool, symbols=symbols)
    valid_syms = {p.perp_symbol for p in pairs if p.status == "VALID"}
    all_syms = {p.perp_symbol for p in pairs}

    start_ts = _day_start_utc(start_date)
    end_ts = _day_end_utc(end_date)
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            count_rows = await conn.fetch(_COVERAGE_DAY_COUNTS_SQL, start_ts, end_ts)
            oob_rows = int(await conn.fetchval(_OUT_OF_BOUNDS_SQL, start_ts, end_ts))

    by_day_valid: dict[date, int] = {}
    by_day_total: dict[date, int] = {}
    for r in count_rows:
        sym = str(r["symbol"])
        if sym not in all_syms:
            continue
        d = r["day"]
        n = int(r["n"])
        by_day_total[d] = by_day_total.get(d, 0) + n
        if sym in valid_syms:
            by_day_valid[d] = by_day_valid.get(d, 0) + n

    days_out: list[dict[str, Any]] = []
    cur = start_date
    while cur <= end_date:
        valid_active = 0
        delisted_active = 0
        expected_causal = 0
        for p in pairs:
            exp_m = expected_day_minutes(p, cur)
            if exp_m <= 0:
                continue
            expected_causal += exp_m
            if p.status == "VALID":
                valid_active += 1
            else:
                delisted_active += 1
        rows_valid = by_day_valid.get(cur, 0)
        rows_total = by_day_total.get(cur, 0)
        expected_valid_1440 = valid_active * 1440
        cov_valid = (
            round(rows_valid / expected_valid_1440 * 100.0, 3)
            if expected_valid_1440 > 0
            else None
        )
        cov_causal = (
            round(rows_total / expected_causal * 100.0, 3)
            if expected_causal > 0
            else None
        )
        days_out.append(
            {
                "day": cur.isoformat(),
                "valid_pairs_active": valid_active,
                "delisted_pairs_active": delisted_active,
                "rows_valid": rows_valid,
                "expected_valid_1440": expected_valid_1440,
                "coverage_valid_pct": cov_valid,
                "rows_total": rows_total,
                "expected_total_causal": expected_causal,
                "coverage_causal_pct": cov_causal,
            }
        )
        cur += timedelta(days=1)

    return {
        "start": start_date.isoformat(),
        "end": end_date.isoformat(),
        "out_of_bounds_rows": oob_rows,
        "days": days_out,
    }


def _parse_date(raw: str) -> date:
    try:
        return date.fromisoformat(raw.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Invalid ISO date: {raw!r}") from exc


def _parse_symbols_arg(raw_list: Sequence[str] | None) -> list[str] | None:
    if not raw_list:
        return None
    out: list[str] = []
    for item in raw_list:
        for part in item.split(","):
            tok = part.strip()
            if tok:
                out.append(tok)
    return out or None


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m backend.binance.spot_history",
        description=(
            "Backfill public.bn_spot_kline_1m from data.binance.vision spot 1m "
            "archives, discover delisted (BREAK) pairs, and audit live vs archive."
        ),
    )
    p.add_argument(
        "--start",
        type=_parse_date,
        default=ARCHIVE_START,
        help="Inclusive UTC start date (default: 2026-11-05).",
    )
    p.add_argument(
        "--end",
        type=_parse_date,
        default=None,
        help="Inclusive UTC end date (default: yesterday UTC).",
    )
    p.add_argument(
        "--symbols",
        nargs="+",
        default=None,
        help="Optional perp or spot symbols to filter (space or comma separated).",
    )
    p.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=(
            f"Concurrent download workers (1..{MAX_CONCURRENCY}, "
            f"default {DEFAULT_WORKERS})."
        ),
    )
    p.add_argument(
        "--skip-delisted-sync",
        action="store_true",
        help="Skip discovering BREAK/delisted spot pairs before backfill.",
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="Re-download complete days too (still ON CONFLICT DO NOTHING).",
    )
    p.add_argument(
        "--audit",
        type=_parse_date,
        default=None,
        help="Audit live DB rows vs daily spot archive for one UTC day (YYYY-MM-DD).",
    )
    p.add_argument(
        "--sample",
        type=int,
        default=DEFAULT_AUDIT_SAMPLE,
        help=f"Sample size for --audit (default: {DEFAULT_AUDIT_SAMPLE}).",
    )
    p.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional deterministic RNG seed for --audit sampling.",
    )
    p.add_argument(
        "--coverage",
        action="store_true",
        help="Print read-only daily coverage report for [--start, --end] and exit.",
    )
    p.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Optional directory for temporary archive zips (cleaned per file).",
    )
    p.add_argument(
        "--report-out",
        type=Path,
        default=None,
        help="Optional path to write the JSON summary report.",
    )
    return p


async def _run_cli(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    today_utc = datetime.now(UTC).date()
    end_date = args.end or (today_utc - timedelta(days=1))
    symbols = _parse_symbols_arg(args.symbols)

    async with AsyncExitStack() as stack:
        pool = None
        async for attempt in io_retry(settings):
            with attempt:
                pool = await asyncpg.create_pool(
                    settings.database_url.get_secret_value(),
                    min_size=1,
                    max_size=max(2, min(args.workers + 1, settings.db_pool_size)),
                    command_timeout=settings.db_command_timeout,
                )
        assert pool is not None
        stack.push_async_callback(pool.close)

        if args.work_dir is not None:
            work_dir = args.work_dir
        else:
            tmp_ctx = tempfile.TemporaryDirectory(prefix="bn-spot-history-")
            work_dir = Path(stack.enter_context(tmp_ctx))

        downloader = await stack.enter_async_context(
            ArchiveDownloader(work_dir, max_concurrency=args.workers)
        )

        report: dict[str, Any]
        exit_code = 0

        if args.audit is not None:
            report = await audit_spot_day(
                pool,
                downloader,
                args.audit,
                sample_size=args.sample,
                seed=args.seed,
                symbols=symbols,
            )
            exit_code = 0 if report["passed"] else 1
        elif args.coverage:
            report = await spot_coverage_report(
                pool, args.start, end_date, symbols=symbols
            )
        else:
            delisted_summary: dict[str, Any] | None = None
            if not args.skip_delisted_sync:
                futures_client = BinanceRestClient(
                    settings.binance_rest_url,
                    rate_limit_ms=SPOT_FUTURES_RATE_LIMIT_MS,
                    max_retries_on_failure=0,
                )
                stack.push_async_callback(futures_client.close)
                spot_live, spot_bf = make_spot_rest_clients(
                    settings.binance_spot_rest_url,
                    backfill_rate_limit_ms=settings.binance_spot_backfill_rate_limit_ms,
                )
                stack.push_async_callback(spot_live.close)
                stack.push_async_callback(spot_bf.close)
                ds = await discover_delisted_spot_pairs(
                    pool,
                    futures_client,
                    spot_bf,
                    start_date=args.start,
                    futures_weight_cap=settings.binance_spot_futures_weight_cap,
                )
                delisted_summary = {
                    "checked": ds.checked,
                    "newly_delisted": ds.newly_delisted,
                    "newly_rejected": ds.newly_rejected,
                    "skipped_before_window": ds.skipped_before_window,
                    "skipped_insufficient_overlap": ds.skipped_insufficient_overlap,
                    "stopped_ratelimit": ds.stopped_ratelimit,
                    "stopped_weight": ds.stopped_weight,
                }
            bf_stats = await backfill_spot_history(
                pool,
                downloader,
                start_date=args.start,
                end_date=end_date,
                symbols=symbols,
                workers=args.workers,
                force=args.force,
            )
            cov = await spot_coverage_report(
                pool, args.start, end_date, symbols=symbols
            )
            report = {
                "delisted_discovery": delisted_summary,
                "backfill": bf_stats,
                "coverage": cov,
            }
            if bf_stats["checksum_errors"] > 0:
                exit_code = 1

        payload = json.dumps(report, indent=2, ensure_ascii=False)
        print(payload)
        if args.report_out is not None:
            args.report_out.parent.mkdir(parents=True, exist_ok=True)
            args.report_out.write_text(payload + "\n", encoding="utf-8")
        return exit_code


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    return asyncio.run(_run_cli(args))


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

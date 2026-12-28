"""Resumable day-by-day backfill CLI for bn.market_features_5m (doc 87 + doc 88 v2).

Reads final 1m rows from ``bn.market_features_1m`` (never modifies 1m rows),
fills ratios from ``public.bn_ratios_5m`` where present (7-day retention) and
from ``data.binance.vision`` daily ``metrics`` zips for older/missing slots
(including ``count_toptrader_long_short_ratio`` = ``top_account``), with
archive ``*_known_at = ratio_time + 280 s``.

v2 raw-table extras (``bn_book_1m`` 5bps/25bps/covered/exhausted,
``bn_liquidations`` max-single & long/short counts, ``bn_kline_1m``
``taker_buy_volume``, ``bn_mark_1m`` ``next_funding_time``) only exist in raw
tables for the last 7 days (7-day retention policy); backfill populates them
day-by-day for whatever raw data is still retained and leaves them ``NULL``
before (never ``0``, except ``NONE_OBSERVED`` liquidations). Existing 5m rows
preserve previously captured raw values and live/archive ratios via ``COALESCE``
/ status-preservation on conflict (use ``--force --no-archive`` to backfill v2
columns across existing days without re-downloading metrics zips).

Pauses ``bn.market_features_5m`` compression job for the run and resumes it
in ``finally`` (shielded with retry). Also provides ``verify_live_vs_archive_day``
to compare live ``bn_ratios_5m`` vs archive ``metrics`` values/timestamps on an
overlapping day.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncpg
import structlog

from backend.binance.features_5m import (
    ARCHIVE_RATIO_DELAY,
    BN_5M_BACKFILL_LOCK,
    FIVE_MINUTES,
    LIVE_DOMAIN_CUTOFF,
    RATIO_MISSING_TIMEOUT,
    apply_archive_ratios_5m,
    floor_5m,
    patch_spot_5m_range,
    upsert_5m_range,
)
from backend.binance.history_sources import (
    ARCHIVE_START,
    ArchiveDownloader,
    archive_url,
    parse_metrics_zip,
)
from backend.config.settings import Settings, get_settings
from backend.features.hourly import _is_pool
from backend.utils.logger import configure_logging
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

UTC = timezone.utc
PROGRESS_STATE_KEY = "features_5m_backfill_progress"
SPOT_PROGRESS_STATE_KEY = "features_5m_spot_backfill_progress"
BACKFILL_SLICE_DURATION = timedelta(hours=1)
BACKFILL_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '120s'"
DECOMPRESS_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '300s'"
LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
CHUNK_LOCK_RETRY_DELAYS_SECONDS: tuple[float, ...] = (5.0, 10.0, 20.0)
_CHUNK_LOCK_ERRORS = (
    asyncpg.exceptions.LockNotAvailableError,
    asyncpg.exceptions.DeadlockDetectedError,
)
RESUME_COMPRESSION_ATTEMPTS = 5
RESUME_COMPRESSION_RETRY_DELAY_SECONDS = 1.0
ARCHIVE_BATCH_SIZE = 5000

_COMP_JOB_5M_SQL = (
    "SELECT job_id, scheduled FROM timescaledb_information.jobs "
    "WHERE hypertable_schema = 'bn' "
    "AND hypertable_name = 'market_features_5m' "
    "AND proc_name = 'policy_compression' LIMIT 1"
)
# Select compressed chunks OVERLAPPING [start, end) (5m chunks are 7 days wide,
# whereas show_chunks(older_than, newer_than) only matches chunks strictly inside
# a 1-day window and misses multi-day chunks).
_OVERLAPPING_COMPRESSED_5M_CHUNKS_SQL = (
    "SELECT format('%I.%I', chunk_schema, chunk_name) AS chunk_ident "
    "FROM timescaledb_information.chunks "
    "WHERE hypertable_schema = 'bn' "
    "AND hypertable_name = 'market_features_5m' "
    "AND is_compressed IS TRUE "
    "AND range_start < $1::timestamptz "
    "AND range_end > $2::timestamptz "
    "ORDER BY range_start ASC"
)
_ACTIVE_SYMBOLS_SQL = (
    "SELECT symbol, binance_symbol FROM public.bn_symbols ORDER BY symbol"
)
_LIVE_RATIOS_DAY_SQL = (
    "SELECT symbol, time, metric, ratio::float8 AS ratio "
    "FROM public.bn_ratios_5m "
    "WHERE time > $1::timestamptz AND time <= $2::timestamptz "
    "AND metric IN ('global_account', 'top_position', 'top_account') "
    "AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))"
)
_ARCHIVE_METRIC_COLS: tuple[tuple[str, str], ...] = (
    ("count_long_short_ratio", "global_account"),
    ("sum_toptrader_long_short_ratio", "top_position"),
    ("count_toptrader_long_short_ratio", "top_account"),
)


def _day_utc(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=UTC)


def iter_day_slices(
    day_start: datetime,
    day_end: datetime,
    *,
    slice_duration: timedelta = BACKFILL_SLICE_DURATION,
) -> list[tuple[datetime, datetime]]:
    """Split ``[day_start, day_end)`` into contiguous ``slice_duration`` windows."""
    if slice_duration <= timedelta(0):
        raise ValueError("slice_duration must be positive")
    start = day_start.astimezone(UTC)
    end = day_end.astimezone(UTC)
    slices: list[tuple[datetime, datetime]] = []
    cur = start
    while cur < end:
        nxt = min(cur + slice_duration, end)
        slices.append((cur, nxt))
        cur = nxt
    return slices


@asynccontextmanager
async def _conn_ctx(pool_or_conn: Any):
    if _is_pool(pool_or_conn):
        async with pool_or_conn.acquire() as conn:
            yield conn
    else:
        yield pool_or_conn


async def decompress_overlapping_5m_chunks(
    conn: Any,
    start: datetime,
    end: datetime,
    *,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> list[str]:
    """Decompress compressed bn.market_features_5m chunks overlapping [start, end)."""
    rows = await conn.fetch(
        _OVERLAPPING_COMPRESSED_5M_CHUNKS_SQL,
        end.astimezone(UTC),
        start.astimezone(UTC),
    )
    chunks = [str(r["chunk_ident"]) for r in rows]
    decompressed: list[str] = []
    for chunk_ident in chunks:
        t0 = time.monotonic()
        for attempt in range(len(CHUNK_LOCK_RETRY_DELAYS_SECONDS) + 1):
            try:
                async with conn.transaction():
                    await conn.execute(LOCK_TIMEOUT_SQL)
                    await conn.execute(DECOMPRESS_STATEMENT_TIMEOUT_SQL)
                    await conn.execute(
                        "SELECT public.decompress_chunk("
                        "$1::regclass, if_compressed => true)",
                        chunk_ident,
                    )
                break
            except _CHUNK_LOCK_ERRORS:
                if attempt >= len(CHUNK_LOCK_RETRY_DELAYS_SECONDS):
                    raise
                delay = CHUNK_LOCK_RETRY_DELAYS_SECONDS[attempt]
                log.warning(
                    "bn_features_5m_decompress_lock_retry",
                    chunk=chunk_ident,
                    attempt=attempt + 1,
                    delay_seconds=delay,
                )
                await sleep(delay)
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
        decompressed.append(chunk_ident)
        log.info(
            "bn_features_5m_chunk_decompressed",
            chunk=chunk_ident,
            elapsed_ms=elapsed_ms,
        )
    return decompressed


async def pause_5m_compression_job(pool_or_conn: Any) -> int | None:
    """Pause bn.market_features_5m policy_compression job if currently scheduled."""
    async with _conn_ctx(pool_or_conn) as conn:
        row = await conn.fetchrow(_COMP_JOB_5M_SQL)
        if row is None:
            return None
        job_id = int(row["job_id"])
        if bool(row["scheduled"]):
            await conn.execute(
                "SELECT public.alter_job($1, scheduled => false)", job_id
            )
        return job_id


async def resume_5m_compression_job(
    pool_or_conn: Any,
    job_id: int | None,
    *,
    attempts: int = RESUME_COMPRESSION_ATTEMPTS,
    retry_delay: float = RESUME_COMPRESSION_RETRY_DELAY_SECONDS,
) -> bool:
    """Re-enable bn.market_features_5m policy_compression with retry."""
    if job_id is None:
        return True
    last_exc: Exception | None = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            async with _conn_ctx(pool_or_conn) as conn:
                await conn.execute(
                    "SELECT public.alter_job($1, scheduled => true)", job_id
                )
            return True
        except Exception as exc:
            last_exc = exc
            log.warning(
                "bn_features_5m_resume_compression_retry",
                job_id=job_id,
                attempt=attempt,
                error=str(exc),
            )
            if attempt < attempts and retry_delay > 0:
                await asyncio.sleep(retry_delay)
    log.error(
        "bn_features_5m_resume_compression_failed",
        job_id=job_id,
        error=str(last_exc),
    )
    return False


async def load_backfill_progress(
    pool_or_conn: Any, *, state_key: str = PROGRESS_STATE_KEY
) -> set[str]:
    async with _conn_ctx(pool_or_conn) as conn:
        raw = await conn.fetchval(
            "SELECT value FROM public.bn_collector_state WHERE key = $1",
            state_key,
        )
    if raw is None:
        return set()
    obj = json.loads(raw) if isinstance(raw, str) else dict(raw)
    days = obj.get("finished_days") or []
    return {str(d) for d in days}


async def save_backfill_progress(
    pool_or_conn: Any,
    finished_days: set[str],
    now: datetime,
    *,
    state_key: str = PROGRESS_STATE_KEY,
) -> None:
    payload = json.dumps(
        {
            "finished_days": sorted(finished_days),
            "updated_at": now.astimezone(UTC).isoformat(),
        }
    )
    async with _conn_ctx(pool_or_conn) as conn:
        await conn.execute(
            "INSERT INTO public.bn_collector_state (key, value, updated_at) "
            "VALUES ($1, $2::jsonb, $3) ON CONFLICT (key) DO UPDATE SET "
            "value = EXCLUDED.value, updated_at = EXCLUDED.updated_at",
            state_key,
            payload,
            now.astimezone(UTC),
        )


def extract_archive_ratio_tuples(
    symbol: str,
    metrics_rows: Sequence[Mapping[str, Any]],
    *,
    day_start: datetime,
    day_end: datetime,
) -> list[tuple[str, datetime, str, float, datetime]]:
    """Map archive metrics rows to ``(symbol, bucket_start, metric, ratio, known_at)``.

    Binance metrics ``create_time`` is the 5m bucket END (matching live
    ``bn_ratios_5m.time``), so ``bucket_start = create_time - 5m`` and
    ``known_at = create_time + 280s``.
    """
    out: list[tuple[str, datetime, str, float, datetime]] = []
    seen: set[tuple[datetime, str]] = set()
    for row in metrics_rows:
        ct = row.get("create_time")
        if not isinstance(ct, datetime):
            continue
        ct_utc = ct.astimezone(UTC)
        if ct_utc.second != 0 or ct_utc.microsecond != 0 or ct_utc.minute % 5 != 0:
            continue
        bucket_start = ct_utc - FIVE_MINUTES
        if bucket_start < day_start or bucket_start >= day_end:
            continue
        known_at = ct_utc + ARCHIVE_RATIO_DELAY
        for col, metric in _ARCHIVE_METRIC_COLS:
            val = row.get(col)
            if val is None:
                continue
            fval = float(val)
            if fval <= 0:
                continue
            key = (bucket_start, metric)
            if key in seen:
                continue
            seen.add(key)
            out.append((symbol, bucket_start, metric, fval, known_at))
    return out


def compare_live_vs_archive_ratios(
    live_rows: Sequence[Mapping[str, Any]],
    archive_rows: Sequence[tuple[str, datetime, str, float, datetime]],
    *,
    tol: float = 1e-4,
    sample_limit: int = 10,
) -> dict[str, Any]:
    """Verify live bn_ratios_5m vs archive metrics values & END-bucket timestamps."""
    live_map: dict[tuple[str, datetime, str], float] = {}
    for row in live_rows:
        key = (str(row["symbol"]), row["time"].astimezone(UTC), str(row["metric"]))
        live_map[key] = float(row["ratio"])

    matched = 0
    within_tol = 0
    max_abs_diff = 0.0
    mismatches: list[dict[str, Any]] = []
    samples: list[dict[str, Any]] = []
    by_metric: dict[str, dict[str, Any]] = {}

    for sym, bucket_start, metric, arch_val, _known_at in archive_rows:
        ratio_time = bucket_start + FIVE_MINUTES
        live_val = live_map.get((sym, ratio_time, metric))
        if live_val is None:
            continue
        matched += 1
        diff = abs(live_val - arch_val)
        if diff > max_abs_diff:
            max_abs_diff = diff
        m_stat = by_metric.setdefault(
            metric, {"matched": 0, "within_tol": 0, "max_abs_diff": 0.0}
        )
        m_stat["matched"] += 1
        m_stat["max_abs_diff"] = max(m_stat["max_abs_diff"], diff)
        if diff <= tol:
            within_tol += 1
            m_stat["within_tol"] += 1
            if len(samples) < sample_limit:
                samples.append(
                    {
                        "symbol": sym,
                        "ratio_time": ratio_time.isoformat(),
                        "metric": metric,
                        "live": live_val,
                        "archive": arch_val,
                        "abs_diff": round(diff, 6),
                    }
                )
        elif len(mismatches) < sample_limit:
            mismatches.append(
                {
                    "symbol": sym,
                    "ratio_time": ratio_time.isoformat(),
                    "metric": metric,
                    "live": live_val,
                    "archive": arch_val,
                    "abs_diff": round(diff, 6),
                }
            )

    return {
        "matched": matched,
        "within_tol": within_tol,
        "mismatches_count": matched - within_tol,
        "tol": tol,
        "max_abs_diff": round(max_abs_diff, 6),
        "by_metric": by_metric,
        "samples": samples,
        "mismatches": mismatches,
    }


async def _fetch_day_archive_ratios(
    downloader: ArchiveDownloader,
    day: date,
    symbol_pairs: Sequence[tuple[str, str]],
    *,
    day_end: datetime | None = None,
) -> list[tuple[str, datetime, str, float, datetime]]:
    """Download & parse daily metrics zips for ``day`` (plus day+1 00:00 END slot)."""
    day_start = _day_utc(day)
    end_utc = (
        day_end.astimezone(UTC)
        if day_end is not None
        else day_start + timedelta(days=1)
    )
    # 23:55 bucket has END timestamp (day+1) 00:00:00, which may appear in day+1 zip.
    day_strs = (day.isoformat(), (day + timedelta(days=1)).isoformat())
    all_rows: list[tuple[str, datetime, str, float, datetime]] = []

    async def _one(
        symbol: str, bn_symbol: str
    ) -> list[tuple[str, datetime, str, float, datetime]]:
        parsed: list[dict[str, Any]] = []
        for ds in day_strs:
            url = archive_url("metrics", bn_symbol, ds, monthly=False)
            path = await downloader.download(url, verify_checksum=False)
            if path is None:
                continue
            try:
                parsed.extend(parse_metrics_zip(path))
            finally:
                downloader.cleanup(path)
        return extract_archive_ratio_tuples(
            symbol, parsed, day_start=day_start, day_end=end_utc
        )

    results = await asyncio.gather(*(_one(s, b) for s, b in symbol_pairs))
    for chunk in results:
        all_rows.extend(chunk)
    return all_rows


async def verify_live_vs_archive_day(
    pool: Any,
    day: date,
    *,
    downloader: ArchiveDownloader,
    symbols: Sequence[str] | None = None,
    tol: float = 1e-4,
) -> dict[str, Any]:
    """Compare live ``bn_ratios_5m`` vs archive ``metrics`` on one overlapping day."""
    day_start = _day_utc(day)
    day_end = day_start + timedelta(days=1)
    sym_filter = set(symbols) if symbols is not None else None
    async with _conn_ctx(pool) as conn:
        sym_rows = await conn.fetch(_ACTIVE_SYMBOLS_SQL)
        pairs = [
            (str(r["symbol"]), str(r["binance_symbol"]))
            for r in sym_rows
            if sym_filter is None or str(r["symbol"]) in sym_filter
        ]
        live_rows = await conn.fetch(
            _LIVE_RATIOS_DAY_SQL,
            day_start,
            day_end,
            [p[0] for p in pairs] if sym_filter is not None else None,
        )
    archive_rows = await _fetch_day_archive_ratios(downloader, day, pairs)
    report = compare_live_vs_archive_ratios(live_rows, archive_rows, tol=tol)
    report["day"] = day.isoformat()
    report["live_rows"] = len(live_rows)
    report["archive_rows"] = len(archive_rows)
    return report


async def backfill_5m_day(
    pool: Any,
    day: date,
    *,
    now: datetime,
    downloader: ArchiveDownloader | None = None,
    symbols: Sequence[str] | None = None,
    use_archive: bool = True,
    decompress_chunks: bool = True,
) -> dict[str, int]:
    """Backfill one UTC day into ``bn.market_features_5m`` (never writes >= now-2h)."""
    day_start = _day_utc(day)
    now_utc = now.astimezone(UTC)
    # Never write buckets in the live writer's 2-hour domain [floor_5m(now-2h), now).
    live_cutoff = floor_5m(now_utc - LIVE_DOMAIN_CUTOFF)
    day_end = min(day_start + timedelta(days=1), live_cutoff)
    slices = iter_day_slices(day_start, day_end)
    if not slices:
        return {
            "rows_scanned": 0,
            "rows_inserted": 0,
            "rows_updated": 0,
            "slices": 0,
            "archive_ratios_updated": 0,
        }

    sym_list = list(symbols) if symbols is not None else None
    agg_res: dict[str, int] = {
        "rows_scanned": 0,
        "rows_inserted": 0,
        "rows_updated": 0,
        "slices": len(slices),
    }
    async with _conn_ctx(pool) as conn:
        if decompress_chunks:
            await decompress_overlapping_5m_chunks(conn, day_start, day_end)
        for slice_start, slice_end in slices:
            async with conn.transaction():
                if not await conn.fetchval(
                    "SELECT pg_try_advisory_xact_lock($1)", BN_5M_BACKFILL_LOCK
                ):
                    raise RuntimeError(
                        f"Could not acquire BN_5M_BACKFILL_LOCK for {day.isoformat()}"
                    )
                await conn.execute(BACKFILL_STATEMENT_TIMEOUT_SQL)
                t0 = time.monotonic()
                slice_res = await upsert_5m_range(
                    conn,
                    slice_start,
                    slice_end,
                    now=now_utc,
                    symbols=sym_list,
                    missing_timeout=RATIO_MISSING_TIMEOUT,
                )
                elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
            for key in ("rows_scanned", "rows_inserted", "rows_updated"):
                agg_res[key] += int(slice_res[key])
            log.info(
                "bn_features_5m_backfill_slice",
                day=day.isoformat(),
                slice_start=slice_start.isoformat(),
                slice_end=slice_end.isoformat(),
                elapsed_ms=elapsed_ms,
                **slice_res,
            )

    archive_updated = 0
    if use_archive and downloader is not None:
        async with _conn_ctx(pool) as conn:
            sym_rows = await conn.fetch(_ACTIVE_SYMBOLS_SQL)
        sym_filter = set(sym_list) if sym_list is not None else None
        pairs = [
            (str(r["symbol"]), str(r["binance_symbol"]))
            for r in sym_rows
            if sym_filter is None or str(r["symbol"]) in sym_filter
        ]
        if pairs:
            archive_rows = await _fetch_day_archive_ratios(
                downloader, day, pairs, day_end=day_end
            )
            for idx in range(0, len(archive_rows), ARCHIVE_BATCH_SIZE):
                batch = archive_rows[idx : idx + ARCHIVE_BATCH_SIZE]
                async with _conn_ctx(pool) as conn:
                    async with conn.transaction():
                        if not await conn.fetchval(
                            "SELECT pg_try_advisory_xact_lock($1)",
                            BN_5M_BACKFILL_LOCK,
                        ):
                            raise RuntimeError(
                                "Could not acquire BN_5M_BACKFILL_LOCK "
                                f"for {day.isoformat()} archive patch"
                            )
                        await conn.execute(BACKFILL_STATEMENT_TIMEOUT_SQL)
                        archive_updated += await apply_archive_ratios_5m(
                            conn, batch, start=day_start, end=day_end
                        )

    return {**agg_res, "archive_ratios_updated": archive_updated}


async def backfill_5m_range(
    pool: Any,
    start_day: date,
    end_day: date,
    *,
    now: datetime,
    work_dir: Path | str,
    symbols: Sequence[str] | None = None,
    force: bool = False,
    use_archive: bool = True,
    verify_overlap_day: date | None = None,
    downloader: ArchiveDownloader | None = None,
) -> dict[str, Any]:
    """Resumable day-by-day 5m backfill pausing compression for the run."""
    now_utc = now.astimezone(UTC)
    live_cutoff = floor_5m(now_utc - LIVE_DOMAIN_CUTOFF)
    finished = set() if force else await load_backfill_progress(pool)
    job_id = await pause_5m_compression_job(pool)
    days_done: list[str] = []
    totals = {
        "days_processed": 0,
        "days_skipped": 0,
        "rows_scanned": 0,
        "rows_inserted": 0,
        "rows_updated": 0,
        "archive_ratios_updated": 0,
    }
    overlap_report: dict[str, Any] | None = None
    own_dl = downloader is None
    dl = downloader or ArchiveDownloader(work_dir)
    try:
        if verify_overlap_day is not None:
            overlap_report = await verify_live_vs_archive_day(
                pool, verify_overlap_day, downloader=dl, symbols=symbols
            )
            log.info("bn_features_5m_overlap_check", **overlap_report)

        cur = start_day
        while cur <= end_day:
            ds = cur.isoformat()
            day_fully_historical = (_day_utc(cur) + timedelta(days=1)) <= live_cutoff
            if not force and ds in finished and day_fully_historical:
                totals["days_skipped"] += 1
                cur += timedelta(days=1)
                continue
            res = await backfill_5m_day(
                pool,
                cur,
                now=now_utc,
                downloader=dl if use_archive else None,
                symbols=symbols,
                use_archive=use_archive,
            )
            totals["days_processed"] += 1
            for k in (
                "rows_scanned",
                "rows_inserted",
                "rows_updated",
                "archive_ratios_updated",
            ):
                totals[k] += res[k]
            days_done.append(ds)
            if day_fully_historical and symbols is None:
                finished.add(ds)
                await save_backfill_progress(pool, finished, now_utc)
            log.info("bn_features_5m_backfill_day", day=ds, **res)
            cur += timedelta(days=1)
    finally:
        if own_dl:
            await dl.aclose()
        resume_task = asyncio.ensure_future(resume_5m_compression_job(pool, job_id))
        try:
            await asyncio.shield(resume_task)
        except asyncio.CancelledError:
            await resume_task
            raise

    return {**totals, "days": days_done, "overlap_check": overlap_report}


async def backfill_5m_spot_day(
    pool: Any,
    day: date,
    *,
    now: datetime,
    symbols: Sequence[str] | None = None,
    decompress_chunks: bool = True,
) -> dict[str, int]:
    """Patch ONLY spot columns on existing bn.market_features_5m rows in 1h slices."""
    day_start = _day_utc(day)
    now_utc = now.astimezone(UTC)
    live_cutoff = floor_5m(now_utc - LIVE_DOMAIN_CUTOFF)
    day_end = min(day_start + timedelta(days=1), live_cutoff)
    slices = iter_day_slices(day_start, day_end)
    if not slices:
        return {"rows_scanned": 0, "rows_updated": 0, "slices": 0}

    sym_list = list(symbols) if symbols is not None else None
    totals = {"rows_scanned": 0, "rows_updated": 0, "slices": len(slices)}
    async with _conn_ctx(pool) as conn:
        if decompress_chunks:
            await decompress_overlapping_5m_chunks(conn, day_start, day_end)
        for slice_start, slice_end in slices:
            async with conn.transaction():
                if not await conn.fetchval(
                    "SELECT pg_try_advisory_xact_lock($1)", BN_5M_BACKFILL_LOCK
                ):
                    raise RuntimeError(
                        "Could not acquire BN_5M_BACKFILL_LOCK "
                        f"for spot-only {day.isoformat()}"
                    )
                await conn.execute(BACKFILL_STATEMENT_TIMEOUT_SQL)
                t0 = time.monotonic()
                part = await patch_spot_5m_range(
                    conn,
                    slice_start,
                    slice_end,
                    now=now_utc,
                    symbols=sym_list,
                    missing_timeout=RATIO_MISSING_TIMEOUT,
                )
                elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
            totals["rows_scanned"] += int(part["rows_scanned"])
            totals["rows_updated"] += int(part["rows_updated"])
            log.info(
                "bn_features_5m_spot_backfill_slice",
                day=day.isoformat(),
                slice_start=slice_start.isoformat(),
                slice_end=slice_end.isoformat(),
                elapsed_ms=elapsed_ms,
                **part,
            )
    return totals


async def backfill_5m_spot_range(
    pool: Any,
    start_day: date,
    end_day: date,
    *,
    now: datetime,
    symbols: Sequence[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Resumable spot-only 5m backfill (pauses compression; never recomputes others)."""
    now_utc = now.astimezone(UTC)
    live_cutoff = floor_5m(now_utc - LIVE_DOMAIN_CUTOFF)
    finished = (
        set()
        if force
        else await load_backfill_progress(pool, state_key=SPOT_PROGRESS_STATE_KEY)
    )
    job_id = await pause_5m_compression_job(pool)
    days_done: list[str] = []
    totals = {
        "days_processed": 0,
        "days_skipped": 0,
        "rows_scanned": 0,
        "rows_updated": 0,
    }
    try:
        cur = start_day
        while cur <= end_day:
            ds = cur.isoformat()
            day_fully_historical = (_day_utc(cur) + timedelta(days=1)) <= live_cutoff
            if not force and ds in finished and day_fully_historical:
                totals["days_skipped"] += 1
                cur += timedelta(days=1)
                continue
            res = await backfill_5m_spot_day(pool, cur, now=now_utc, symbols=symbols)
            totals["days_processed"] += 1
            totals["rows_scanned"] += res["rows_scanned"]
            totals["rows_updated"] += res["rows_updated"]
            days_done.append(ds)
            if day_fully_historical and symbols is None:
                finished.add(ds)
                await save_backfill_progress(
                    pool, finished, now_utc, state_key=SPOT_PROGRESS_STATE_KEY
                )
            log.info("bn_features_5m_spot_backfill_day", day=ds, **res)
            cur += timedelta(days=1)
    finally:
        resume_task = asyncio.ensure_future(resume_5m_compression_job(pool, job_id))
        try:
            await asyncio.shield(resume_task)
        except asyncio.CancelledError:
            await resume_task
            raise

    return {**totals, "days": days_done}


def _parse_day(raw: str) -> date:
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid YYYY-MM-DD date: {raw}") from exc


async def _make_pool(settings: Settings) -> asyncpg.Pool:
    async for attempt in io_retry(settings):
        with attempt:
            return await asyncpg.create_pool(
                settings.database_url.get_secret_value(),
                min_size=1,
                max_size=4,
                command_timeout=360.0,
            )
    raise RuntimeError("unreachable")


async def _run_cli(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    now_utc = datetime.now(UTC)
    start_day = args.start or ARCHIVE_START
    end_day = args.end or now_utc.date()
    async with AsyncExitStack() as stack:
        pool = await _make_pool(settings)
        stack.push_async_callback(pool.close)
        if args.verify_only:
            async with ArchiveDownloader(args.work_dir) as dl:
                report = await verify_live_vs_archive_day(
                    pool, args.verify_only, downloader=dl, symbols=args.symbols
                )
            print(json.dumps(report, indent=2))
            return 0 if report["mismatches_count"] == 0 else 1

        if args.spot_only:
            report = await backfill_5m_spot_range(
                pool,
                start_day,
                end_day,
                now=now_utc,
                symbols=args.symbols,
                force=args.force,
            )
            print(json.dumps(report, indent=2))
            return 0

        report = await backfill_5m_range(
            pool,
            start_day,
            end_day,
            now=now_utc,
            work_dir=args.work_dir,
            symbols=args.symbols,
            force=args.force,
            use_archive=not args.no_archive,
            verify_overlap_day=args.verify_overlap,
        )
        print(json.dumps(report, indent=2))
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Resumable day-by-day backfill for bn.market_features_5m"
    )
    parser.add_argument(
        "--start",
        type=_parse_day,
        default=None,
        help="First UTC day YYYY-MM-DD (default: 2026-11-05)",
    )
    parser.add_argument(
        "--end",
        type=_parse_day,
        default=None,
        help="Last UTC day YYYY-MM-DD inclusive (default: today UTC)",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path("/tmp/bn-features-5m-backfill"),
        help="Temporary directory for downloaded daily metrics zips",
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=None,
        help="Optional subset of canonical symbols (e.g. BTC-USDT-SWAP)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-run days already recorded in features_5m_backfill_progress",
    )
    parser.add_argument(
        "--no-archive",
        action="store_true",
        help="Skip data.binance.vision metrics downloads (use bn_ratios_5m only)",
    )
    parser.add_argument(
        "--spot-only",
        action="store_true",
        help=(
            "Fill ONLY the 7 spot columns on existing bn.market_features_5m rows "
            "(1h slices, idempotent, no metrics archive download)"
        ),
    )
    parser.add_argument(
        "--verify-overlap",
        type=_parse_day,
        default=None,
        help="Also verify live bn_ratios_5m vs archive metrics on YYYY-MM-DD",
    )
    parser.add_argument(
        "--verify-only",
        type=_parse_day,
        default=None,
        help="Only run live-vs-archive overlap verification on YYYY-MM-DD and exit",
    )
    args = parser.parse_args(argv)
    sys.exit(asyncio.run(_run_cli(args)))


if __name__ == "__main__":
    main()

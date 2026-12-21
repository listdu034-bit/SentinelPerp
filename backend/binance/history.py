"""Binance archive history backfill runner, hourly rollup, and CLI (Step S6)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import structlog

from backend.binance import history_proof as proof
from backend.binance import history_publish as pub
from backend.binance import history_sources as src
from backend.binance.features import (
    _CO_MODES_SQL,
    ALL_COLUMNS,
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
    VALUE_COLUMNS,
    verify_bn_schema,
)
from backend.binance.features_main import STATUS_KEY as FEATURES_STATUS_KEY
from backend.binance.features_main import _make_pool
from backend.config.settings import get_settings
from backend.features import hourly as hourly_mod
from backend.features.hourly import (
    AGGREGATE_SQL,
    LOCK_TIMEOUT_SQL,
    STATEMENT_TIMEOUT_SQL,
    _is_pool,
    _session,
)
from backend.storage.collection_modes import index_by_symbol
from backend.storage.redis_client import RedisClient
from backend.utils.logger import configure_logging

log = structlog.get_logger(__name__)

HOURLY_VALUE_COLUMNS = hourly_mod.VALUE_COLUMNS
DEFAULT_WORK_DIR = Path("/var/lib/sentinel/bn-history")
DEFAULT_WORKERS = 3
MIN_FREE_DISK_BYTES = 60 * 1024**3
MAX_FEATURE_TICK_SECONDS = 30.0
MAX_SLOW_STREAK = 2
COLLECTOR_STATUS_KEY = "collector:binance:status"
COLLECTOR_STATUS_TTL_SECONDS = 60.0
MAX_COLLECTOR_STATUS_AGE_SECONDS = 60.0
ARCHIVE_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '30s'"
CHUNK_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '300s'"
RUNNER_COMMAND_TIMEOUT_SECONDS = 360.0
RESUME_COMPRESSION_ATTEMPTS = 3
RESUME_COMPRESSION_RETRY_DELAY_SECONDS = 1.0
_MONTHLY_CUTOFF = date(2026, 12, 1)
_KLINE_DS = ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines")

_CREATE_STAGE_SQL = (
    "CREATE TEMP TABLE IF NOT EXISTS _bn_hist_stage "
    "(LIKE bn.market_features_1m) ON COMMIT DROP"
)
_COLS_CSV = ", ".join(ALL_COLUMNS)
_SET_CSV = ", ".join(f"{c} = EXCLUDED.{c}" for c in VALUE_COLUMNS)
_DIST_SQL = " OR ".join(
    f"bn.market_features_1m.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in VALUE_COLUMNS
)
_ARCHIVE_COPY_UPSERT_SQL = (
    f"WITH written AS (INSERT INTO bn.market_features_1m ({_COLS_CSV}) "
    f"SELECT {_COLS_CSV} FROM _bn_hist_stage "
    "WHERE time < $1 AND data_source = 'archive' "
    f"ON CONFLICT (time, symbol) DO UPDATE SET {_SET_CSV}, "
    "revision_count = coalesce(bn.market_features_1m.revision_count, 0) + 1 "
    "WHERE bn.market_features_1m.time < $1 "
    "AND bn.market_features_1m.data_source = 'archive' "
    f"AND ({_DIST_SQL}) RETURNING 1) SELECT count(*)::integer FROM written"
)
_COMP_JOB_SQL = pub._COMP_JOB_SQL
_CHUNK_SQL = (
    "SELECT public.{fn}(c, {flag} => true) "
    "FROM public.show_chunks('bn.market_features_1m', "
    "older_than => $1::timestamptz, newer_than => $2::timestamptz) AS c"
)


def _build_archive_hourly_upsert_sql() -> str:
    """Derive atomic archive hourly upsert from hourly.AGGREGATE_SQL with NULL liq."""
    agg = AGGREGATE_SQL
    for old, new in (
        (
            "coalesce(sum(long_liq_usd ORDER BY time), 0) AS long_liq_usd",
            "NULL::double precision AS long_liq_usd",
        ),
        (
            "coalesce(sum(short_liq_usd ORDER BY time), 0) AS short_liq_usd",
            "NULL::double precision AS short_liq_usd",
        ),
        ("sum(liq_count) AS liq_count", "NULL::bigint AS liq_count"),
    ):
        if old not in agg:
            raise RuntimeError(f"Missing expected AGGREGATE_SQL expression: {old}")
        agg = agg.replace(old, new, 1)
    cols = ", ".join(("hour", "symbol", *HOURLY_VALUE_COLUMNS, "computed_at"))
    sel = ", ".join(("hour", "symbol", *HOURLY_VALUE_COLUMNS, "now()"))
    sets = ",\n        ".join(f"{c} = EXCLUDED.{c}" for c in HOURLY_VALUE_COLUMNS)
    dist = "\n        OR ".join(
        f"feature_hourly.{c} IS DISTINCT FROM EXCLUDED.{c}"
        for c in HOURLY_VALUE_COLUMNS
    )
    return (
        f"WITH agg AS (\n{agg}\n), written AS (\n"
        f"    INSERT INTO feature_hourly ({cols})\n    SELECT {sel}\n    FROM agg\n"
        f"    ON CONFLICT (hour, symbol) DO UPDATE SET\n        {sets},\n"
        f"        computed_at = now()\n    WHERE {dist}\n    RETURNING 1\n)\n"
        "SELECT (SELECT count(*)::integer FROM agg) AS rows,\n"
        "       (SELECT count(*)::integer FROM written) AS written"
    )


_ARCHIVE_HOURLY_UPSERT_SQL = _build_archive_hourly_upsert_sql()


def _day_utc(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc)


def _is_not_listed_yet(onboard_at: datetime | None, day: date) -> bool:
    if onboard_at is None:
        return False
    end_excl = min(_day_utc(day) + timedelta(days=1), LIVE_MINUTE_START)
    return end_excl <= onboard_at.astimezone(timezone.utc)


@asynccontextmanager
async def _conn_ctx(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


def iter_days_newest_first(since: date, until: date) -> list[date]:
    return (
        []
        if since > until
        else [until - timedelta(days=i) for i in range((until - since).days + 1)]
    )


async def copy_archive_rows(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Bulk COPY archive rows into temp staging + guarded ON CONFLICT upsert."""
    if not rows:
        return 0
    tuples = [tuple(row[c] for c in ALL_COLUMNS) for row in rows]
    async with _session(conn) as db:
        await db.execute(LOCK_TIMEOUT_SQL)
        await db.execute(ARCHIVE_STATEMENT_TIMEOUT_SQL)
        await db.execute(_CREATE_STAGE_SQL)
        await db.execute("TRUNCATE _bn_hist_stage")
        await db.copy_records_to_table(
            "_bn_hist_stage", records=tuples, columns=ALL_COLUMNS
        )
        return int(await db.fetchval(_ARCHIVE_COPY_UPSERT_SQL, LIVE_MINUTE_START) or 0)


async def _set_compression_job(conn: Any, *, scheduled: bool) -> int | None:
    async with _conn_ctx(conn) as db:
        row = await db.fetchrow(_COMP_JOB_SQL)
        if row is None:
            return None
        job_id = int(row["job_id"])
        if bool(row["scheduled"]) != scheduled:
            if scheduled:
                log.warning("bn_history_compression_job_was_paused", job_id=job_id)
            flag = "true" if scheduled else "false"
            await db.execute(
                f"SELECT public.alter_job($1, scheduled => {flag})", job_id
            )
        return job_id


async def ensure_compression_enabled(conn: Any) -> int | None:
    return await pub.ensure_compression_enabled(conn)


async def pause_compression_job(conn: Any) -> int | None:
    return await _set_compression_job(conn, scheduled=False)


async def resume_compression_job(
    conn: Any,
    job_id: int | None,
    *,
    attempts: int = RESUME_COMPRESSION_ATTEMPTS,
    retry_delay: float = RESUME_COMPRESSION_RETRY_DELAY_SECONDS,
) -> bool:
    if job_id is None:
        return True
    last_exc: Exception | None = None
    max_attempts = max(1, attempts)
    for attempt in range(1, max_attempts + 1):
        try:
            async with _conn_ctx(conn) as db:
                await db.execute(
                    "SELECT public.alter_job($1, scheduled => true)", job_id
                )
            return True
        except Exception as exc:
            last_exc = exc
            log.warning(
                "bn_history_resume_compression_retry",
                job_id=job_id,
                attempt=attempt,
                max_attempts=max_attempts,
                error=str(exc),
            )
            if attempt < max_attempts and retry_delay > 0:
                await asyncio.sleep(retry_delay)
    log.error(
        "bn_history_resume_compression_failed",
        job_id=job_id,
        attempts=max_attempts,
        error=str(last_exc),
    )
    return False


async def _day_chunks(conn: Any, day: date, fn: str, flag: str) -> int:
    start = _day_utc(day)
    sql = _CHUNK_SQL.format(fn=fn, flag=flag)
    async with _session(conn) as db:
        await db.execute(LOCK_TIMEOUT_SQL)
        await db.execute(CHUNK_STATEMENT_TIMEOUT_SQL)
        rows = await db.fetch(
            sql,
            start + timedelta(days=1, microseconds=1),
            start - timedelta(microseconds=1),
        )
    return len(rows)


async def decompress_day_chunks(conn: Any, day: date) -> int:
    return await _day_chunks(conn, day, "decompress_chunk", "if_compressed")


async def compress_day_chunks(conn: Any, day: date) -> int:
    return await _day_chunks(conn, day, "compress_chunk", "if_not_compressed")


async def upsert_archive_day_hours(pool: Any, day: date) -> dict[str, int]:
    """Single-txn archive hourly rollup capped at LIVE_HOURLY_START."""
    start = _day_utc(day)
    end = min(start + timedelta(days=1), LIVE_HOURLY_START)
    if start >= end:
        return {"hours": 0, "rows": 0, "rows_written": 0, "rows_unchanged": 0}
    async with _session(pool) as conn:
        if not await conn.fetchval(
            "SELECT pg_try_advisory_xact_lock($1)", BN_HOURLY_LOCK
        ):
            raise RuntimeError("BN_HOURLY_LOCK busy")
        await verify_bn_schema(conn)
        await conn.execute("SET LOCAL search_path TO bn, public")
        await conn.execute(LOCK_TIMEOUT_SQL)
        await conn.execute(STATEMENT_TIMEOUT_SQL)
        rec = await conn.fetchrow(_ARCHIVE_HOURLY_UPSERT_SQL, start, end)
    rows, written = int(rec["rows"]), int(rec["written"])
    return {
        "hours": int((end - start).total_seconds() // 3600),
        "rows": rows,
        "rows_written": written,
        "rows_unchanged": rows - written,
    }


async def load_active_symbols(
    db: Any, *, symbols: Sequence[str] | None = None
) -> list[dict[str, Any]]:
    async with _conn_ctx(db) as conn:
        rows = await conn.fetch(
            "SELECT symbol, binance_symbol, onboard_at FROM public.bn_symbols "
            "WHERE status = 'active' "
            "AND ($1::text[] IS NULL OR symbol = ANY($1::text[])) ORDER BY symbol",
            list(symbols) if symbols else None,
        )
    return [dict(r) for r in rows]


async def load_done_pairs(
    db: Any, since: date, until: date, *, symbols: Sequence[str] | None = None
) -> set[tuple[str, date]]:
    async with _conn_ctx(db) as conn:
        rows = await conn.fetch(
            "SELECT symbol, day FROM bn.history_progress "
            "WHERE state = 'done' AND day >= $1 AND day <= $2 "
            "AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))",
            since,
            until,
            list(symbols) if symbols else None,
        )
    return {(str(r["symbol"]), r["day"]) for r in rows}


async def record_progress(
    db: Any,
    symbol: str,
    day: date,
    state: str,
    *,
    rows: int = 0,
    source_files: Mapping[str, Any] | None = None,
    error: str | None = None,
) -> None:
    payload = json.dumps(source_files) if source_files is not None else None
    async with _conn_ctx(db) as conn:
        await conn.execute(
            "INSERT INTO bn.history_progress "
            "(symbol, day, state, rows, source_files, error, updated_at) "
            "VALUES ($1, $2, $3, $4, $5::jsonb, $6, now()) "
            "ON CONFLICT (symbol, day) DO UPDATE SET state = EXCLUDED.state, "
            "rows = EXCLUDED.rows, source_files = EXCLUDED.source_files, "
            "error = EXCLUDED.error, updated_at = now()",
            symbol,
            day,
            state,
            rows,
            payload,
            error,
        )


def check_operational_guards(
    work_dir: Path,
    redis_status: Mapping[str, Any] | None,
    slow_streak: int,
    *,
    collector_age_seconds: float | None = 0.0,
) -> tuple[bool, int, str | None]:
    """Stop if free disk < 60 GB, collector status > 60s old, or tick > 30s x2."""
    free_bytes = shutil.disk_usage(work_dir).free
    if free_bytes < MIN_FREE_DISK_BYTES:
        return False, slow_streak, f"low_disk:{free_bytes // (1024**3)}GB<60GB"
    if (
        collector_age_seconds is None
        or collector_age_seconds > MAX_COLLECTOR_STATUS_AGE_SECONDS
    ):
        age_str = (
            "missing"
            if collector_age_seconds is None
            else f"{collector_age_seconds:.1f}s>{MAX_COLLECTOR_STATUS_AGE_SECONDS:.0f}s"
        )
        return False, slow_streak, f"collector_status_stale:{age_str}"
    tick_s = float(redis_status.get("seconds_per_tick") or 0.0) if redis_status else 0.0
    if tick_s > MAX_FEATURE_TICK_SECONDS:
        streak = slow_streak + 1
        return (
            (False, streak, f"slow_bn_features_tick:{tick_s:.1f}s_x{streak}")
            if streak >= MAX_SLOW_STREAK
            else (True, streak, None)
        )
    return True, 0, None


async def load_candles_only_modes(pool: Any) -> dict[str, list[dict[str, Any]]]:
    async with _conn_ctx(pool) as conn:
        rows = await conn.fetch(_CO_MODES_SQL)
    return index_by_symbol([dict(r) for r in rows])


async def _load_rest_funding(
    start: datetime,
    *,
    rest_client: Any = None,
    rest_funding_fetcher: Callable[
        [datetime],
        Awaitable[Mapping[str, Sequence[tuple[datetime, int | None, Decimal]]]],
    ]
    | None = None,
) -> dict[str, list[tuple[datetime, int | None, Decimal]]]:
    """Fetch global REST funding settlements once per run; fail fast on error."""
    raw = (
        await rest_funding_fetcher(start)
        if rest_funding_fetcher is not None
        else await src.fetch_rest_funding_settlements(start, client=rest_client)
    )
    return {str(k).strip().upper(): list(v) for k, v in raw.items()}


def _parse_and_build_day(
    symbol: str,
    day: date,
    onboard_at: datetime | None,
    paths: Mapping[str, list[Path]],
    end_exclusive: datetime,
    co_modes: Sequence[Mapping[str, Any]] = (),
    rest_settlements: Sequence[tuple[datetime, int | None, Decimal]] = (),
) -> list[dict[str, Any]]:
    win_start = _day_utc(day) - timedelta(hours=24)

    def _merge(
        ds: str,
        fn: Callable[[Path, datetime | None, datetime | None], Mapping[Any, Any]],
    ) -> dict[Any, Any]:
        return {
            k: v for p in paths[ds] for k, v in fn(p, win_start, end_exclusive).items()
        }

    file_settlements = [
        s for p in paths["fundingRate"] for s in src.parse_funding_rate_zip(p)
    ]
    settlements = src.merge_funding_settlements(file_settlements, rest_settlements)

    return src.build_archive_day_rows(
        symbol,
        day,
        klines=_merge("klines", src.parse_kline_zip),
        mark_ohlc=_merge("markPriceKlines", src.parse_price_kline_zip),
        index_ohlc=_merge("indexPriceKlines", src.parse_price_kline_zip),
        prem_ohlc=_merge("premiumIndexKlines", src.parse_price_kline_zip),
        settlements=settlements,
        metrics=[m for p in paths["metrics"] for m in src.parse_metrics_zip(p)],
        onboard_at=onboard_at,
        end_exclusive=end_exclusive,
        collection_modes=co_modes,
    )


async def _download_coin_day(
    dl: src.ArchiveDownloader, bsym: str, day: date, cache: dict[str, Path | None]
) -> tuple[dict[str, list[Path]], dict[str, str | None]]:
    prev = day - timedelta(days=1)
    k_pers = list(
        dict.fromkeys(
            (f"{d:%Y-%m}", True) if d < _MONTHLY_CUTOFF else (f"{d:%Y-%m-%d}", False)
            for d in (prev, day)
        )
    )
    prev_m = f"{day.replace(day=1) - timedelta(days=1):%Y-%m}"
    reqs: dict[str, list[tuple[str, bool]]] = {
        ds: [(src.archive_url(ds, bsym, per, monthly=m), True) for per, m in k_pers]
        for ds in _KLINE_DS
    }
    reqs["fundingRate"] = [
        (src.archive_url("fundingRate", bsym, per, monthly=True), True)
        for per in (prev_m, f"{day:%Y-%m}")
    ]
    reqs["metrics"] = [
        (src.archive_url("metrics", bsym, f"{d:%Y-%m-%d}", monthly=False), False)
        for d in (prev, day)
    ]

    async def _get(url: str, verify: bool) -> Path | None:
        if url not in cache:
            cache[url] = await dl.download(url, verify_checksum=verify)
        return cache[url]

    paths, src_files = {}, {}
    for ds, items in reqs.items():
        got = await asyncio.gather(*(_get(u, v) for u, v in items))
        paths[ds] = [p for p in got if p is not None]
        src_files[ds] = got[-1].name if got[-1] is not None else None
    return paths, src_files


async def _read_features_status(redis: Any) -> dict[str, Any] | None:
    if redis is None:
        return None
    try:
        async with asyncio.timeout(2):
            raw = await redis.connection().get(FEATURES_STATUS_KEY)
        return json.loads(raw) if raw else None
    except Exception:
        log.warning("bn_history_redis_status_read_failed", exc_info=True)
        return None


async def _read_collector_status_age(redis: Any) -> float | None:
    """Return age in seconds of collector:binance:status, or None if stale/missing."""
    if redis is None:
        return 0.0
    try:
        conn = redis.connection()
        async with asyncio.timeout(2):
            raw = await conn.get(COLLECTOR_STATUS_KEY)
            if not raw:
                return None
            pttl_fn = getattr(conn, "pttl", None)
            if pttl_fn is not None:
                ttl_ms = await pttl_fn(COLLECTOR_STATUS_KEY)
                if ttl_ms == -2 or ttl_ms == 0:
                    return None
                if ttl_ms > 0:
                    return max(0.0, COLLECTOR_STATUS_TTL_SECONDS - ttl_ms / 1000.0)
        payload = json.loads(raw)
        if isinstance(payload, Mapping):
            raw_age = payload.get("age_seconds")
            if raw_age is not None:
                return float(raw_age)
            raw_ts = payload.get("updated_at")
            if isinstance(raw_ts, str):
                ts = datetime.fromisoformat(raw_ts)
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                return max(0.0, (datetime.now(timezone.utc) - ts).total_seconds())
        return 0.0
    except Exception:
        log.warning("bn_history_collector_status_read_failed", exc_info=True)
        return None


async def _run_coin_day(
    pool: Any,
    sem: asyncio.Semaphore,
    meta: Mapping[str, Any],
    day: date,
    end_excl: datetime,
    *,
    dl: src.ArchiveDownloader,
    file_cache: dict[str, Path | None],
    pool_exec: ProcessPoolExecutor | None,
    co_modes: Sequence[Mapping[str, Any]],
    rest_settlements: Sequence[tuple[datetime, int | None, Decimal]] | None = None,
    process_coin_day: Callable[
        [Mapping[str, Any], date], Awaitable[tuple[int, dict[str, Any]]]
    ]
    | None,
) -> tuple[int, bool]:
    sym, onboard = str(meta["symbol"]), meta.get("onboard_at")
    async with sem:
        await record_progress(pool, sym, day, "pending")
        try:
            if process_coin_day is not None:
                written, sf = await process_coin_day(meta, day)
            elif onboard is not None and end_excl <= onboard.astimezone(timezone.utc):
                written, sf = 0, {"not_listed_yet": True}
            else:
                paths, raw_sf = await _download_coin_day(
                    dl, str(meta["binance_symbol"]), day, file_cache
                )
                sf: dict[str, Any] = dict(raw_sf)
                use_rest = rest_settlements is not None and day >= _MONTHLY_CUTOFF
                if use_rest:
                    sf["fundingRate_rest"] = True
                args = (
                    sym,
                    day,
                    onboard,
                    paths,
                    end_excl,
                    list(co_modes),
                    list(rest_settlements) if use_rest else [],
                )
                rows = (
                    await asyncio.get_running_loop().run_in_executor(
                        pool_exec, _parse_and_build_day, *args
                    )
                    if pool_exec is not None
                    else _parse_and_build_day(*args)
                )
                written = await copy_archive_rows(pool, rows)
            await record_progress(pool, sym, day, "done", rows=written, source_files=sf)
            return written, False
        except Exception as exc:
            err = f"{type(exc).__name__}: {str(exc)[:200]}"
            await record_progress(pool, sym, day, "error", error=err)
            log.warning(
                "bn_history_coin_day_failed",
                symbol=sym,
                day=day.isoformat(),
                exc_info=True,
            )
            return 0, True


async def run_history(
    pool: Any,
    *,
    phase: str = "minutes",
    since: date = src.ARCHIVE_START,
    until: date | None = None,
    work_dir: Path = DEFAULT_WORK_DIR,
    symbols: Sequence[str] | None = None,
    workers: int = DEFAULT_WORKERS,
    dry_run: bool = False,
    redis: Any = None,
    downloader: src.ArchiveDownloader | None = None,
    rest_client: Any = None,
    rest_funding_fetcher: Callable[
        [datetime],
        Awaitable[Mapping[str, Sequence[tuple[datetime, int | None, Decimal]]]],
    ]
    | None = None,
    process_coin_day: Callable[
        [Mapping[str, Any], date], Awaitable[tuple[int, dict[str, Any]]]
    ]
    | None = None,
) -> dict[str, Any]:
    """Run resumable minutes backfill or atomic publish (hours + cagg + ANALYZE)."""
    if phase == "publish":
        return await pub.publish_history(
            pool,
            since=since,
            until=until or LIVE_MINUTE_START.date(),
            symbols=symbols,
            dry_run=dry_run,
        )
    if phase != "minutes":
        raise ValueError(f"Unsupported phase for run_history: {phase!r}")
    until_day = until or (LIVE_MINUTE_START.date() - timedelta(days=1))
    days = iter_days_newest_first(since, until_day)
    await verify_bn_schema(pool)
    active = await load_active_symbols(pool, symbols=symbols)
    done = await load_done_pairs(
        pool, since, until_day, symbols=[s["symbol"] for s in active]
    )
    pending_by_day = {
        d: [s for s in active if (s["symbol"], d) not in done] for d in days
    }
    if dry_run:
        return {
            "phase": "minutes",
            "dry_run": True,
            "days": [d.isoformat() for d in days],
            "total_symbols": len(active),
            "pending_pairs": sum(len(v) for v in pending_by_day.values()),
            "done_pairs": len(done),
            "stopped_reason": None,
        }

    needs_rest_funding = process_coin_day is None and any(
        day >= _MONTHLY_CUTOFF
        and any(not _is_not_listed_yet(m.get("onboard_at"), day) for m in pending)
        for day, pending in pending_by_day.items()
    )
    rest_funding: dict[str, list[tuple[datetime, int | None, Decimal]]] | None = None
    if needs_rest_funding:
        rest_funding = await _load_rest_funding(
            _day_utc(_MONTHLY_CUTOFF),
            rest_client=rest_client,
            rest_funding_fetcher=rest_funding_fetcher,
        )

    work_dir.mkdir(parents=True, exist_ok=True)
    co_modes_by_sym = await load_candles_only_modes(pool)
    await ensure_compression_enabled(pool)
    job_id = await pause_compression_job(pool)
    slow_streak, stopped_reason = 0, None
    days_done: list[str] = []
    rows_written, errors = 0, 0
    file_cache: dict[str, Path | None] = {}
    own_dl, dl = downloader is None, downloader or src.ArchiveDownloader(work_dir)
    pool_exec = (
        ProcessPoolExecutor(max_workers=workers)
        if workers > 1 and process_coin_day is None
        else None
    )
    try:
        sem = asyncio.Semaphore(max(1, workers))
        for day in days:
            ok, slow_streak, reason = check_operational_guards(
                work_dir,
                await _read_features_status(redis),
                slow_streak,
                collector_age_seconds=await _read_collector_status_age(redis),
            )
            if not ok:
                stopped_reason = reason
                log.warning(
                    "bn_history_guard_stopped", day=day.isoformat(), reason=reason
                )
                break
            pending, day_errors = pending_by_day[day], 0
            if pending:
                if day < LIVE_MINUTE_START.date():
                    await decompress_day_chunks(pool, day)
                end_excl = min(_day_utc(day) + timedelta(days=1), LIVE_MINUTE_START)
                res = await asyncio.gather(
                    *(
                        _run_coin_day(
                            pool,
                            sem,
                            m,
                            day,
                            end_excl,
                            dl=dl,
                            file_cache=file_cache,
                            pool_exec=pool_exec,
                            co_modes=co_modes_by_sym.get(str(m["symbol"]), ()),
                            rest_settlements=(
                                rest_funding.get(
                                    str(m["binance_symbol"]).strip().upper(), ()
                                )
                                if rest_funding is not None and day >= _MONTHLY_CUTOFF
                                else None
                            ),
                            process_coin_day=process_coin_day,
                        )
                        for m in pending
                    )
                )
                rows_written += sum(w for w, _ in res)
                day_errors = sum(1 for _, failed in res if failed)
                errors += day_errors
                for u in [k for k in file_cache if f"{day:%Y-%m-%d}" in k]:
                    dl.cleanup(file_cache.pop(u))
            if pending and day < LIVE_MINUTE_START.date() and day_errors == 0:
                await compress_day_chunks(pool, day)
            days_done.append(day.isoformat())
    finally:
        if pool_exec is not None:
            pool_exec.shutdown(wait=True)
        for p in file_cache.values():
            dl.cleanup(p)
        if own_dl:
            await dl.aclose()
        await resume_compression_job(pool, job_id)
    return {
        "phase": "minutes",
        "dry_run": False,
        "days_processed": days_done,
        "rows_written": rows_written,
        "hours_written": 0,
        "errors": errors,
        "stopped_reason": stopped_reason,
    }


async def _recompute_for_proof(
    pool: Any,
    dl: src.ArchiveDownloader,
    symbols: Sequence[str] | None,
    file_cache: dict[str, Path | None],
    *,
    rest_client: Any = None,
    rest_funding_fetcher: Callable[
        [datetime],
        Awaitable[Mapping[str, Sequence[tuple[datetime, int | None, Decimal]]]],
    ]
    | None = None,
) -> Callable[[str, datetime], Awaitable[Mapping[str, Any] | None]]:
    meta_by_sym = {
        m["symbol"]: m for m in await load_active_symbols(pool, symbols=symbols)
    }
    co_modes_by_sym = await load_candles_only_modes(pool)
    day_cache: dict[tuple[str, date], dict[datetime, dict[str, Any]]] = {}
    rest_funding: dict[str, list[tuple[datetime, int | None, Decimal]]] | None = None

    async def _recompute(symbol: str, minute: datetime) -> Mapping[str, Any] | None:
        nonlocal rest_funding
        day = minute.astimezone(timezone.utc).date()
        if (symbol, day) not in day_cache:
            meta = meta_by_sym.get(symbol)
            if meta is None:
                return None
            bsym = str(meta["binance_symbol"])
            if day >= _MONTHLY_CUTOFF and rest_funding is None:
                rest_funding = await _load_rest_funding(
                    _day_utc(_MONTHLY_CUTOFF),
                    rest_client=rest_client,
                    rest_funding_fetcher=rest_funding_fetcher,
                )
            paths, _ = await _download_coin_day(dl, bsym, day, file_cache)
            rows = _parse_and_build_day(
                symbol,
                day,
                meta.get("onboard_at"),
                paths,
                _day_utc(day) + timedelta(days=1),
                co_modes_by_sym.get(symbol, ()),
                rest_funding.get(bsym.strip().upper(), ())
                if rest_funding is not None and day >= _MONTHLY_CUTOFF
                else (),
            )
            day_cache[(symbol, day)] = {r["time"]: r for r in rows}
        return day_cache[(symbol, day)].get(minute.astimezone(timezone.utc))

    return _recompute


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Binance archive history backfill (S6)")
    p.add_argument(
        "--phase",
        choices=("minutes", "publish"),
        default="minutes",
        help="minutes: bn.market_features_1m only; publish: hours + cagg + ANALYZE",
    )
    p.add_argument("--since", type=date.fromisoformat, default=src.ARCHIVE_START)
    p.add_argument("--until", type=date.fromisoformat, default=None)
    p.add_argument("--symbols", type=str, default=None)
    p.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
    p.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--coverage", action="store_true")
    p.add_argument("--spot-audit", type=int, default=None)
    p.add_argument("--overlap", action="store_true")
    p.add_argument("--seed", type=int, default=None)
    return p


async def _run_cli(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    syms = (
        [s.strip() for s in args.symbols.split(",") if s.strip()]
        if args.symbols
        else None
    )
    until_day = args.until or (
        LIVE_MINUTE_START.date()
        if args.phase == "publish"
        else LIVE_MINUTE_START.date() - timedelta(days=1)
    )
    async with AsyncExitStack() as stack:
        cmd_timeout = max(
            settings.db_command_timeout,
            pub.PUBLISH_COMMAND_TIMEOUT_SECONDS
            if args.phase == "publish"
            else RUNNER_COMMAND_TIMEOUT_SECONDS,
        )
        pool = await _make_pool(settings, command_timeout=cmd_timeout)
        stack.push_async_callback(pool.close)
        if args.coverage:
            rep = await proof.coverage_report(pool, args.since, until_day)
            print(json.dumps(rep, indent=2))
            return 0
        if args.spot_audit is not None or args.overlap:
            dl = await stack.enter_async_context(src.ArchiveDownloader(args.work_dir))
            fcache: dict[str, Path | None] = {}
            stack.callback(lambda: [dl.cleanup(p) for p in fcache.values()])
            recompute = await _recompute_for_proof(pool, dl, syms, fcache)
            if args.spot_audit is not None:
                rep = await proof.spot_audit_archive(
                    pool, args.spot_audit, recompute_fn=recompute, seed=args.seed
                )
                print(json.dumps(rep, indent=2))
                return 0 if not rep["differences"] else 1
            async with pool.acquire() as conn:
                live = [
                    dict(r)
                    for r in await conn.fetch(
                        "SELECT * FROM bn.market_features_1m "
                        "WHERE data_source = 'live' AND time >= $1 AND time < $2 "
                        "AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))",
                        _day_utc(args.since),
                        _day_utc(until_day) + timedelta(days=1),
                        syms,
                    )
                ]
            arch = [
                r
                for lr in live
                if (r := await recompute(str(lr["symbol"]), lr["time"])) is not None
            ]
            print(json.dumps(proof.compare_overlap_rows(live, arch), indent=2))
            return 0
        redis = None
        if not args.dry_run and args.phase == "minutes":
            with suppress(OSError):
                os.nice(10)
            redis = RedisClient(settings)
            stack.push_async_callback(redis.close)
            await redis.connect()
        try:
            summary = await run_history(
                pool,
                phase=args.phase,
                since=args.since,
                until=until_day,
                work_dir=args.work_dir,
                symbols=syms,
                workers=args.workers,
                dry_run=args.dry_run,
                redis=redis,
            )
        except RuntimeError as exc:
            print(json.dumps({"phase": args.phase, "error": str(exc)}, indent=2))
            return 1
        print(json.dumps(summary, indent=2))
        if args.phase == "publish" and args.dry_run and not summary.get("ready", True):
            return 1
        return 0 if summary.get("errors", 0) == 0 else 1


def main(argv: list[str] | None = None) -> None:
    sys.exit(asyncio.run(_run_cli(build_parser().parse_args(argv))))


publish_history = pub.publish_history
verify_publish_readiness = pub.verify_publish_readiness

__all__ = [
    "build_parser",
    "check_operational_guards",
    "compress_day_chunks",
    "copy_archive_rows",
    "decompress_day_chunks",
    "ensure_compression_enabled",
    "iter_days_newest_first",
    "load_active_symbols",
    "load_done_pairs",
    "main",
    "pause_compression_job",
    "publish_history",
    "record_progress",
    "resume_compression_job",
    "run_history",
    "upsert_archive_day_hours",
    "verify_publish_readiness",
]

if __name__ == "__main__":
    main()

"""Binance archive history backfill runner, hourly rollup, and CLI (Step S6)."""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import os
import shutil
import signal
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from time import monotonic
from typing import Any

import asyncpg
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
CHUNK_LOCK_RETRY_DELAYS_SECONDS: tuple[float, ...] = (5.0, 10.0, 20.0, 30.0)
_CHUNK_LOCK_ERRORS = (
    asyncpg.exceptions.LockNotAvailableError,
    asyncpg.exceptions.QueryCanceledError,
    asyncpg.exceptions.DeadlockDetectedError,
)
FUNDING_REST_FILENAME = "funding-rest.json"
FUNDING_REST_PACE_SECONDS = src.FUNDING_REST_PACE_SECONDS
FUNDING_REST_CHECKPOINT_PAGES = 20
FUNDING_REST_MAX_USED_WEIGHT_1M = 2000
FUNDING_STOP_EXIT_CODE = 3
FUNDING_RATE_LIMIT_STATUSES = frozenset({403, 418, 429})
_MONTHLY_CUTOFF = date(2026, 12, 1)
_KLINE_DS = ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines")
_WORKER_NICE_TARGET = 10
_WORKER_BLAS_ENV_VARS = (
    "OPENBLAS_NUM_THREADS",
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
)


def _set_worker_blas_env() -> None:
    for key in _WORKER_BLAS_ENV_VARS:
        os.environ[key] = "1"


def _set_nice_at_least(target: int = _WORKER_NICE_TARGET) -> None:
    with suppress(OSError, AttributeError):
        cur = os.nice(0)
        if cur < target:
            os.nice(target - cur)


def _init_worker() -> None:
    """Spawned ProcessPoolExecutor worker initializer (top-level & picklable)."""
    _set_worker_blas_env()
    _set_nice_at_least(_WORKER_NICE_TARGET)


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
_UNCOMPRESSED_CHUNKS_SQL = (
    "SELECT DISTINCT (range_start AT TIME ZONE 'UTC')::date AS day "
    "FROM timescaledb_information.chunks "
    "WHERE hypertable_schema = 'bn' "
    "AND hypertable_name = 'market_features_1m' "
    "AND is_compressed IS NOT TRUE "
    "AND range_start >= $1::timestamptz "
    "AND range_end <= $2::timestamptz "
    "ORDER BY day DESC"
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


async def _day_chunks(
    conn: Any,
    day: date,
    fn: str,
    flag: str,
    *,
    retry_delays: Sequence[float] | None = None,
) -> int:
    start = _day_utc(day)
    sql = _CHUNK_SQL.format(fn=fn, flag=flag)
    delays = (
        CHUNK_LOCK_RETRY_DELAYS_SECONDS if retry_delays is None else tuple(retry_delays)
    )
    max_attempts = len(delays) + 1
    for attempt in range(1, max_attempts + 1):
        try:
            async with _session(conn) as db:
                await db.execute(LOCK_TIMEOUT_SQL)
                await db.execute(CHUNK_STATEMENT_TIMEOUT_SQL)
                rows = await db.fetch(
                    sql,
                    start + timedelta(days=1, microseconds=1),
                    start - timedelta(microseconds=1),
                )
            return len(rows)
        except _CHUNK_LOCK_ERRORS as exc:
            if attempt >= max_attempts:
                raise
            delay = delays[attempt - 1]
            log.warning(
                "bn_history_chunk_lock_retry",
                op=fn,
                day=day.isoformat(),
                attempt=attempt,
                max_attempts=max_attempts,
                delay_seconds=delay,
                error=type(exc).__name__,
            )
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")


async def decompress_day_chunks(
    conn: Any,
    day: date,
    *,
    retry_delays: Sequence[float] | None = None,
) -> int:
    return await _day_chunks(
        conn, day, "decompress_chunk", "if_compressed", retry_delays=retry_delays
    )


async def compress_day_chunks(
    conn: Any,
    day: date,
    *,
    retry_delays: Sequence[float] | None = None,
) -> int:
    return await _day_chunks(
        conn, day, "compress_chunk", "if_not_compressed", retry_delays=retry_delays
    )


async def find_uncompressed_days(conn: Any, since: date, until: date) -> list[date]:
    """Return archive days (< live day) in [since, until] with uncompressed chunks."""
    max_day = min(until, LIVE_MINUTE_START.date() - timedelta(days=1))
    if since > max_day:
        return []
    start = _day_utc(since)
    end_excl = _day_utc(max_day + timedelta(days=1))
    async with _conn_ctx(conn) as db:
        rows = await db.fetch(_UNCOMPRESSED_CHUNKS_SQL, start, end_excl)
    days: list[date] = []
    for row in rows:
        raw_day = row["day"]
        if isinstance(raw_day, datetime):
            parsed = raw_day.date()
        elif isinstance(raw_day, str):
            parsed = date.fromisoformat(raw_day)
        else:
            parsed = raw_day
        if since <= parsed <= max_day:
            days.append(parsed)
    return sorted(set(days), reverse=True)


async def _compress_leftover_finished_days(
    pool: Any,
    *,
    since: date,
    until_day: date,
    finished_days: set[date],
    uncompressed_days: set[str],
    skip_days: set[date] | None = None,
) -> list[str]:
    if not finished_days:
        return []
    skip = skip_days or set()
    candidates = await find_uncompressed_days(pool, since, until_day)
    compressed: list[str] = []
    for day in candidates:
        if day >= LIVE_MINUTE_START.date() or day not in finished_days or day in skip:
            continue
        try:
            await compress_day_chunks(pool, day)
        except _CHUNK_LOCK_ERRORS as exc:
            log.warning(
                "bn_history_chunk_compress_skipped",
                day=day.isoformat(),
                error=type(exc).__name__,
                detail=str(exc),
            )
            uncompressed_days.add(day.isoformat())
        else:
            uncompressed_days.discard(day.isoformat())
            compressed.append(day.isoformat())
    return compressed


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


class FundingPhaseStopped(RuntimeError):
    """Raised when --phase funding stops early (403/418/429 or high Redis weight)."""

    def __init__(
        self,
        reason: str,
        *,
        status: int | None = None,
        summary: Mapping[str, Any] | None = None,
        exit_code: int = FUNDING_STOP_EXIT_CODE,
    ) -> None:
        self.reason = reason
        self.status = status
        self.summary = dict(summary or {})
        self.exit_code = exit_code
        super().__init__(reason)


def _funding_rest_path(work_dir: Path) -> Path:
    return Path(work_dir) / FUNDING_REST_FILENAME


def _funding_phase_cmd(work_dir: Path) -> str:
    return f"python -m backend.binance.history --phase funding --work-dir {work_dir}"


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _rate_limit_status(exc: BaseException) -> int | None:
    for attr in ("status", "http_status", "status_code"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and val in FUNDING_RATE_LIMIT_STATUSES:
            return val
    resp = getattr(exc, "response", None)
    resp_code = getattr(resp, "status_code", None)
    if isinstance(resp_code, int) and resp_code in FUNDING_RATE_LIMIT_STATUSES:
        return resp_code
    return None


async def _check_collector_weight_guard(redis: Any) -> tuple[bool, str | None]:
    """Read collector:binance:status; stop if key missing or used_weight_1m > 2000."""
    if redis is None:
        return False, f"{COLLECTOR_STATUS_KEY} missing (Redis not connected)"
    try:
        conn = redis.connection()
        async with asyncio.timeout(2):
            raw = await conn.get(COLLECTOR_STATUS_KEY)
            if not raw:
                return False, f"{COLLECTOR_STATUS_KEY} missing"
            pttl_fn = getattr(conn, "pttl", None)
            if pttl_fn is not None:
                ttl_ms = await pttl_fn(COLLECTOR_STATUS_KEY)
                if ttl_ms == -2 or ttl_ms == 0:
                    return False, f"{COLLECTOR_STATUS_KEY} expired"
        payload = json.loads(raw)
        if not isinstance(payload, Mapping):
            return False, f"{COLLECTOR_STATUS_KEY} invalid payload"
        weight = payload.get("used_weight_1m")
        if weight is not None and float(weight) > FUNDING_REST_MAX_USED_WEIGHT_1M:
            return (
                False,
                f"collector used_weight_1m={weight} > "
                f"{FUNDING_REST_MAX_USED_WEIGHT_1M}",
            )
        return True, None
    except Exception as exc:
        return False, f"{COLLECTOR_STATUS_KEY} read failed: {exc}"


def load_funding_rest_file(
    work_dir: Path,
    *,
    required_until: datetime,
) -> dict[str, list[tuple[datetime, int | None, Decimal]]]:
    """Read and validate <work-dir>/funding-rest.json; NEVER makes REST calls."""
    path = _funding_rest_path(work_dir)
    cmd = _funding_phase_cmd(work_dir)
    if not path.exists():
        raise RuntimeError(f"Missing funding cache {path}; run: {cmd}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(
            f"Invalid funding cache {path}: {exc}; re-run: {cmd}"
        ) from exc
    if not isinstance(data, Mapping):
        raise RuntimeError(f"Invalid funding cache {path}; re-run: {cmd}")
    if data.get("complete") is not True:
        raise RuntimeError(
            f"Incomplete funding cache {path} (complete={data.get('complete')!r}); "
            f"resume with: {cmd}"
        )
    fetched_to = _parse_iso_utc(data.get("fetched_to"))
    req_utc = required_until.astimezone(timezone.utc)
    if fetched_to is None or fetched_to < req_utc:
        got = fetched_to.isoformat() if fetched_to is not None else "missing"
        raise RuntimeError(
            f"Funding cache {path} covers through {got}, earlier than required "
            f"{req_utc.isoformat()}; update with: {cmd}"
        )
    raw_rows = data.get("rows")
    if not isinstance(raw_rows, Mapping):
        raise RuntimeError(
            f"Invalid funding cache {path} (rows missing); re-run: {cmd}"
        )

    out: dict[str, list[tuple[datetime, int | None, Decimal]]] = {}
    for raw_sym, items in raw_rows.items():
        if not isinstance(items, Sequence) or isinstance(items, (str, bytes)):
            raise RuntimeError(
                f"Invalid funding cache {path} for {raw_sym}; re-run: {cmd}"
            )
        dedup: dict[datetime, tuple[datetime, int | None, Decimal]] = {}
        for pair in items:
            if not isinstance(pair, Sequence) or len(pair) < 2:
                continue
            try:
                raw_ms = int(pair[0])
                rate = Decimal(str(pair[1]).strip())
            except (ValueError, TypeError, InvalidOperation):
                continue
            if raw_ms <= 0 or not rate.is_finite():
                continue
            minute_ms = (raw_ms // 60_000) * 60_000
            settled_at = datetime.fromtimestamp(minute_ms / 1000.0, tz=timezone.utc)
            dedup[settled_at] = (settled_at, None, rate)
        if dedup:
            out[str(raw_sym).strip().upper()] = [dedup[t] for t in sorted(dedup)]
    return out


async def run_funding_phase(
    *,
    work_dir: Path = DEFAULT_WORK_DIR,
    redis: Any = None,
    client: Any = None,
    start: datetime | None = None,
    end: datetime | None = None,
    pace_seconds: float = FUNDING_REST_PACE_SECONDS,
    page_limit: int = src.FUNDING_REST_PAGE_LIMIT,
    checkpoint_pages: int = FUNDING_REST_CHECKPOINT_PAGES,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    wall_clock: Callable[[], datetime] | None = None,
    clock: Callable[[], float] = monotonic,
) -> dict[str, Any]:
    """Fetch December REST funding once into <work-dir>/funding-rest.json.

    Resumes from saved cursor on restart, appends from last stored timestamp on
    later runs, checkpoints every 20 pages, checks Redis used_weight_1m <= 2000
    before each request, and stops immediately (exit code 3) on 403/418/429.
    """
    t0 = clock()
    now_utc = (
        end or (wall_clock() if wall_clock is not None else datetime.now(timezone.utc))
    ).astimezone(timezone.utc)
    default_from = (start or _day_utc(_MONTHLY_CUTOFF)).astimezone(timezone.utc)
    start_ms = src._dt_to_ms_ceil(default_from)
    end_ms = src._dt_to_ms_ceil(now_utc)
    assert start_ms is not None and end_ms is not None

    path = _funding_rest_path(work_dir)
    by_symbol: dict[str, dict[int, str]] = {}
    fetched_from_dt = default_from
    existing_from_dt: datetime | None = None
    existing_fetched_to_dt: datetime | None = None
    existing_complete = False
    existing_cursor_ms: int | None = None

    if path.exists():
        raw_existing = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw_existing, Mapping):
            existing_from_dt = _parse_iso_utc(raw_existing.get("fetched_from"))
            if existing_from_dt is not None and existing_from_dt < fetched_from_dt:
                fetched_from_dt = existing_from_dt
            existing_fetched_to_dt = _parse_iso_utc(raw_existing.get("fetched_to"))
            existing_complete = raw_existing.get("complete") is True
            raw_cursor = raw_existing.get("cursor_ms")
            if isinstance(raw_cursor, int) and raw_cursor > 0:
                existing_cursor_ms = raw_cursor
            raw_rows = raw_existing.get("rows")
            if isinstance(raw_rows, Mapping):
                for raw_sym, items in raw_rows.items():
                    if not isinstance(items, Sequence) or isinstance(
                        items, (str, bytes)
                    ):
                        continue
                    sym_key = str(raw_sym).strip().upper()
                    sym_map = by_symbol.setdefault(sym_key, {})
                    for pair in items:
                        if isinstance(pair, Sequence) and len(pair) >= 2:
                            try:
                                ms = int(pair[0])
                                rate_str = str(pair[1]).strip()
                                if ms > 0 and Decimal(rate_str).is_finite():
                                    sym_map[ms] = rate_str
                            except (ValueError, TypeError, InvalidOperation):
                                continue

    max_stored_ms: int | None = None
    for sym_map in by_symbol.values():
        if sym_map:
            sym_max = max(sym_map)
            if max_stored_ms is None or sym_max > max_stored_ms:
                max_stored_ms = sym_max

    preserve_complete = (
        existing_complete
        and existing_fetched_to_dt is not None
        and (existing_from_dt is None or existing_from_dt <= fetched_from_dt)
    )

    if existing_cursor_ms is not None:
        cursor_ms = existing_cursor_ms
    elif max_stored_ms is not None:
        cursor_ms = max_stored_ms
    elif existing_fetched_to_dt is not None:
        cursor_ms = src._dt_to_ms_ceil(existing_fetched_to_dt) or start_ms
    else:
        cursor_ms = start_ms

    pages = 0

    def _counts() -> tuple[int, int]:
        return sum(len(m) for m in by_symbol.values()), len(by_symbol)

    def _current_fetched_to() -> datetime:
        if max_stored_ms is not None:
            return datetime.fromtimestamp(max_stored_ms / 1000.0, tz=timezone.utc)
        return existing_fetched_to_dt or fetched_from_dt

    def _partial_state() -> tuple[bool, datetime]:
        if preserve_complete and existing_fetched_to_dt is not None:
            return True, existing_fetched_to_dt
        return False, _current_fetched_to()

    def _save(*, complete: bool, cursor: int, fetched_to_dt: datetime) -> None:
        serialized = {
            bsym: [[ms, sym_map[ms]] for ms in sorted(sym_map)]
            for bsym, sym_map in sorted(by_symbol.items())
            if sym_map
        }
        _write_json_atomic(
            path,
            {
                "fetched_from": fetched_from_dt.isoformat(),
                "fetched_to": fetched_to_dt.isoformat(),
                "cursor_ms": cursor,
                "complete": complete,
                "rows": serialized,
            },
        )

    def _stop(reason: str, *, status: int | None = None) -> None:
        stop_complete, stop_fetched_to = _partial_state()
        _save(complete=stop_complete, cursor=cursor_ms, fetched_to_dt=stop_fetched_to)
        total_rows, coins = _counts()
        summary = {
            "phase": "funding",
            "path": str(path),
            "fetched_from": fetched_from_dt.isoformat(),
            "fetched_to": stop_fetched_to.isoformat(),
            "complete": stop_complete,
            "stopped": True,
            "reason": reason,
            "status": status,
            "cursor_ms": cursor_ms,
            "pages": pages,
            "rows": total_rows,
            "coins": coins,
            "seconds": round(clock() - t0, 3),
        }
        log.warning("bn_history_funding_stopped", **summary)
        raise FundingPhaseStopped(reason, status=status, summary=summary)

    own_client = client is None
    if own_client:
        from backend.binance.rest import BinanceRestClient

        client = BinanceRestClient(max_retries_on_failure=0)

    try:
        while cursor_ms <= end_ms:
            if pages > 0 and pace_seconds > 0:
                await sleep(pace_seconds)
            ok, guard_reason = await _check_collector_weight_guard(redis)
            if not ok:
                _stop(guard_reason or "collector_status_guard")
            try:
                rows = await client.funding_rate(
                    limit=page_limit,
                    start_time=cursor_ms,
                    end_time=end_ms,
                )
            except Exception as exc:
                status = _rate_limit_status(exc)
                if status is not None:
                    _stop(f"Binance HTTP {status}: {exc}", status=status)
                raise
            pages += 1
            if not isinstance(rows, list):
                raise ValueError(
                    f"Unexpected /fapi/v1/fundingRate payload: {type(rows).__name__}"
                )
            if not rows:
                break
            raw_times: list[int] = []
            for item in rows:
                if not isinstance(item, Mapping):
                    continue
                raw_sym = item.get("symbol")
                if not isinstance(raw_sym, str) or not raw_sym.strip():
                    continue
                try:
                    raw_ms = int(item.get("fundingTime"))  # type: ignore[arg-type]
                except (TypeError, ValueError):
                    continue
                if raw_ms <= 0:
                    continue
                raw_rate = item.get("fundingRate")
                if raw_rate is None or raw_rate == "":
                    continue
                rate_str = str(raw_rate).strip()
                try:
                    if not Decimal(rate_str).is_finite():
                        continue
                except (InvalidOperation, ValueError):
                    continue
                raw_times.append(raw_ms)
                if raw_ms > end_ms:
                    continue
                bsym = raw_sym.strip().upper()
                by_symbol.setdefault(bsym, {})[raw_ms] = rate_str
                if max_stored_ms is None or raw_ms > max_stored_ms:
                    max_stored_ms = raw_ms
            if not raw_times:
                raise ValueError(
                    "REST /fapi/v1/fundingRate page contained no valid fundingTime rows"
                )
            min_ms, max_ms = min(raw_times), max(raw_times)
            if len(rows) < page_limit:
                break
            if max_ms == min_ms or max_ms < cursor_ms:
                next_cursor_ms = max(max_ms, cursor_ms) + 1
            else:
                next_cursor_ms = max_ms
            cursor_ms = next_cursor_ms
            if cursor_ms > end_ms:
                break
            if checkpoint_pages > 0 and pages % checkpoint_pages == 0:
                cp_complete, cp_fetched_to = _partial_state()
                _save(
                    complete=cp_complete,
                    cursor=cursor_ms,
                    fetched_to_dt=cp_fetched_to,
                )
    finally:
        if own_client:
            await client.close()

    final_fetched_to = (
        max(now_utc, existing_fetched_to_dt)
        if preserve_complete and existing_fetched_to_dt is not None
        else now_utc
    )
    final_cursor = (
        max_stored_ms
        if max_stored_ms is not None
        else (src._dt_to_ms_ceil(final_fetched_to) or start_ms)
    )
    _save(complete=True, cursor=final_cursor, fetched_to_dt=final_fetched_to)
    total_rows, coins = _counts()
    summary = {
        "phase": "funding",
        "path": str(path),
        "fetched_from": fetched_from_dt.isoformat(),
        "fetched_to": final_fetched_to.isoformat(),
        "complete": True,
        "pages": pages,
        "rows": total_rows,
        "coins": coins,
        "seconds": round(clock() - t0, 3),
    }
    log.info("bn_history_funding_done", **summary)
    return summary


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
                    {k: list(v) for k, v in paths.items()},
                    end_excl,
                    [dict(m) for m in co_modes],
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
    process_coin_day: Callable[
        [Mapping[str, Any], date], Awaitable[tuple[int, dict[str, Any]]]
    ]
    | None = None,
) -> dict[str, Any]:
    """Run funding cache fetch, resumable minutes backfill, or atomic publish."""
    if phase == "funding":
        return await run_funding_phase(work_dir=work_dir, redis=redis)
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

    dec_pending_days = [
        day
        for day, pending in pending_by_day.items()
        if day >= _MONTHLY_CUTOFF
        and any(not _is_not_listed_yet(m.get("onboard_at"), day) for m in pending)
    ]
    needs_rest_funding = process_coin_day is None and bool(dec_pending_days)
    rest_funding: dict[str, list[tuple[datetime, int | None, Decimal]]] | None = None
    if needs_rest_funding:
        required_until = min(
            _day_utc(max(dec_pending_days)) + timedelta(days=1),
            LIVE_MINUTE_START,
        )
        rest_funding = load_funding_rest_file(work_dir, required_until=required_until)

    work_dir.mkdir(parents=True, exist_ok=True)
    co_modes_by_sym = await load_candles_only_modes(pool)
    await ensure_compression_enabled(pool)
    slow_streak, stopped_reason = 0, None
    days_done: list[str] = []
    uncompressed_days: set[str] = set()
    skipped_days: list[str] = []
    finished_days: set[date] = {
        d for d in days if d < LIVE_MINUTE_START.date() and not pending_by_day[d]
    }
    last_loop_compress_failed_day: date | None = None
    rows_written, errors = 0, 0
    file_cache: dict[str, Path | None] = {}
    own_dl, dl = downloader is None, downloader or src.ArchiveDownloader(work_dir)
    job_id: int | None = None
    pool_exec: ProcessPoolExecutor | None = None
    try:
        job_id = await pause_compression_job(pool)
        await _compress_leftover_finished_days(
            pool,
            since=since,
            until_day=until_day,
            finished_days=finished_days,
            uncompressed_days=uncompressed_days,
        )
        if workers > 1 and process_coin_day is None:
            _set_worker_blas_env()
            pool_exec = ProcessPoolExecutor(
                max_workers=workers,
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_init_worker,
            )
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
                    try:
                        await decompress_day_chunks(pool, day)
                    except _CHUNK_LOCK_ERRORS as exc:
                        log.warning(
                            "bn_history_chunk_decompress_skipped",
                            day=day.isoformat(),
                            error=type(exc).__name__,
                            detail=str(exc),
                        )
                        skipped_days.append(day.isoformat())
                        continue
                end_excl = min(_day_utc(day) + timedelta(days=1), LIVE_MINUTE_START)
                pending_iter = iter(pending)
                stop_day = False

                async def _day_worker(
                    _day: date = day,
                    _end_excl: datetime = end_excl,
                    _pending_iter: Any = pending_iter,
                ) -> tuple[int, int]:
                    w_rows, w_errs = 0, 0
                    for m in _pending_iter:
                        if stop_day:
                            break
                        written, failed = await _run_coin_day(
                            pool,
                            sem,
                            m,
                            _day,
                            _end_excl,
                            dl=dl,
                            file_cache=file_cache,
                            pool_exec=pool_exec,
                            co_modes=co_modes_by_sym.get(str(m["symbol"]), ()),
                            rest_settlements=(
                                rest_funding.get(
                                    str(m["binance_symbol"]).strip().upper(), ()
                                )
                                if rest_funding is not None and _day >= _MONTHLY_CUTOFF
                                else None
                            ),
                            process_coin_day=process_coin_day,
                        )
                        w_rows += written
                        if failed:
                            w_errs += 1
                    return w_rows, w_errs

                n_tasks = min(max(1, workers), len(pending))
                tasks = [asyncio.create_task(_day_worker()) for _ in range(n_tasks)]
                try:
                    res = await asyncio.gather(*tasks)
                except BaseException:
                    stop_day = True
                    for t in tasks:
                        t.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    raise
                rows_written += sum(w for w, _ in res)
                day_errors = sum(e for _, e in res)
                errors += day_errors
                for u in [k for k in file_cache if f"{day:%Y-%m-%d}" in k]:
                    dl.cleanup(file_cache.pop(u))
            last_loop_compress_failed_day = None
            if pending and day < LIVE_MINUTE_START.date() and day_errors == 0:
                finished_days.add(day)
                try:
                    await compress_day_chunks(pool, day)
                except _CHUNK_LOCK_ERRORS as exc:
                    log.warning(
                        "bn_history_chunk_compress_skipped",
                        day=day.isoformat(),
                        error=type(exc).__name__,
                        detail=str(exc),
                    )
                    uncompressed_days.add(day.isoformat())
                    last_loop_compress_failed_day = day
                else:
                    uncompressed_days.discard(day.isoformat())
            days_done.append(day.isoformat())
        await _compress_leftover_finished_days(
            pool,
            since=since,
            until_day=until_day,
            finished_days=finished_days,
            uncompressed_days=uncompressed_days,
            skip_days=(
                {last_loop_compress_failed_day}
                if last_loop_compress_failed_day is not None
                else None
            ),
        )
    finally:
        if pool_exec is not None:
            try:
                pool_exec.shutdown(wait=True, cancel_futures=True)
            except Exception:
                log.warning("bn_history_pool_shutdown_failed", exc_info=True)
        cancelled_during_resume = False
        if job_id is not None:
            resume_task = asyncio.ensure_future(resume_compression_job(pool, job_id))
            while not resume_task.done():
                try:
                    await asyncio.shield(resume_task)
                except asyncio.CancelledError:
                    cancelled_during_resume = True
                    log.warning(
                        "bn_history_resume_compression_shielded",
                        job_id=job_id,
                    )
                except Exception:
                    log.warning(
                        "bn_history_resume_compression_cleanup_failed",
                        job_id=job_id,
                        exc_info=True,
                    )
                    break
        for p in list(file_cache.values()):
            try:
                dl.cleanup(p)
            except Exception:
                log.warning(
                    "bn_history_file_cleanup_failed",
                    path=str(p) if p is not None else None,
                    exc_info=True,
                )
        if own_dl:
            try:
                await dl.aclose()
            except Exception:
                log.warning("bn_history_downloader_close_failed", exc_info=True)
        if cancelled_during_resume:
            raise asyncio.CancelledError
    return {
        "phase": "minutes",
        "dry_run": False,
        "days_processed": days_done,
        "rows_written": rows_written,
        "hours_written": 0,
        "errors": errors,
        "stopped_reason": stopped_reason,
        "uncompressed_days": sorted(uncompressed_days, reverse=True),
        "skipped_days": skipped_days,
    }


async def _recompute_for_proof(
    pool: Any,
    dl: src.ArchiveDownloader,
    symbols: Sequence[str] | None,
    file_cache: dict[str, Path | None],
    *,
    work_dir: Path | None = None,
) -> Callable[[str, datetime], Awaitable[Mapping[str, Any] | None]]:
    meta_by_sym = {
        m["symbol"]: m for m in await load_active_symbols(pool, symbols=symbols)
    }
    co_modes_by_sym = await load_candles_only_modes(pool)
    day_cache: dict[tuple[str, date], dict[datetime, dict[str, Any]]] = {}
    cache_dir = work_dir if work_dir is not None else dl.work_dir
    rest_funding: dict[str, list[tuple[datetime, int | None, Decimal]]] | None = None
    verified_until: datetime | None = None

    async def _recompute(symbol: str, minute: datetime) -> Mapping[str, Any] | None:
        nonlocal rest_funding, verified_until
        day = minute.astimezone(timezone.utc).date()
        if (symbol, day) not in day_cache:
            meta = meta_by_sym.get(symbol)
            if meta is None:
                return None
            bsym = str(meta["binance_symbol"])
            if day >= _MONTHLY_CUTOFF:
                req_until = min(_day_utc(day) + timedelta(days=1), LIVE_MINUTE_START)
                if rest_funding is None or (
                    verified_until is not None and req_until > verified_until
                ):
                    rest_funding = load_funding_rest_file(
                        cache_dir, required_until=req_until
                    )
                    verified_until = req_until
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
        choices=("funding", "minutes", "publish"),
        default="minutes",
        help=(
            "funding: cache December REST funding; "
            "minutes: bn.market_features_1m only; "
            "publish: hours + cagg + ANALYZE"
        ),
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


async def _run_cli_body(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    if args.phase == "funding":
        async with AsyncExitStack() as stack:
            redis = RedisClient(settings)
            stack.push_async_callback(redis.close)
            await redis.connect()
            try:
                summary = await run_funding_phase(work_dir=args.work_dir, redis=redis)
            except FundingPhaseStopped as exc:
                print(json.dumps(exc.summary, indent=2))
                return exc.exit_code
            except RuntimeError as exc:
                print(json.dumps({"phase": "funding", "error": str(exc)}, indent=2))
                return 1
        print(json.dumps(summary, indent=2))
        return 0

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
            recompute = await _recompute_for_proof(
                pool, dl, syms, fcache, work_dir=args.work_dir
            )
            try:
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
            except RuntimeError as exc:
                print(json.dumps({"phase": args.phase, "error": str(exc)}, indent=2))
                return 1
            print(json.dumps(proof.compare_overlap_rows(live, arch), indent=2))
            return 0
        redis = None
        if not args.dry_run and args.phase == "minutes":
            _set_nice_at_least(_WORKER_NICE_TARGET)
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


async def _run_cli(args: argparse.Namespace) -> int:
    loop = asyncio.get_running_loop()
    received_sig: int | None = None
    installed: list[signal.Signals] = []
    cli_task = asyncio.create_task(_run_cli_body(args))

    def _handle_signal(sig: signal.Signals) -> None:
        nonlocal received_sig
        if received_sig is not None:
            return
        received_sig = int(sig)
        log.warning(
            "bn_history_signal_received",
            signal=sig.name,
            exit_code=128 + received_sig,
        )
        if not cli_task.done():
            cli_task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        with suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, _handle_signal, sig)
            installed.append(sig)
    try:
        return await cli_task
    except asyncio.CancelledError:
        if not cli_task.done():
            cli_task.cancel()
            with suppress(asyncio.CancelledError):
                await cli_task
        if received_sig is not None:
            return 128 + received_sig
        raise
    finally:
        for sig in installed:
            with suppress(NotImplementedError, RuntimeError):
                loop.remove_signal_handler(sig)


def main(argv: list[str] | None = None) -> None:
    sys.exit(asyncio.run(_run_cli(build_parser().parse_args(argv))))


publish_history = pub.publish_history
verify_publish_readiness = pub.verify_publish_readiness

__all__ = [
    "CHUNK_LOCK_RETRY_DELAYS_SECONDS",
    "FundingPhaseStopped",
    "build_parser",
    "check_operational_guards",
    "compress_day_chunks",
    "copy_archive_rows",
    "decompress_day_chunks",
    "ensure_compression_enabled",
    "find_uncompressed_days",
    "iter_days_newest_first",
    "load_active_symbols",
    "load_done_pairs",
    "load_funding_rest_file",
    "main",
    "pause_compression_job",
    "publish_history",
    "record_progress",
    "resume_compression_job",
    "run_funding_phase",
    "run_history",
    "upsert_archive_day_hours",
    "verify_publish_readiness",
]

if __name__ == "__main__":
    main()

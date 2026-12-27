"""Binance feature loop, catch-up, late klines, hourly rollup, and CLI (Step S5)."""

from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import asyncpg
import structlog

from backend.binance.features import (
    BN_FEATURES_LOCK,
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
    MINUTE,
    OI_EVENT_STALE_SECONDS,
    STATUS_COLUMNS,
    compute_and_store_minute,
    floor_minute,
    verify_bn_schema,
)
from backend.binance.features_5m import (
    affected_5m_buckets,
    next_5m_pass_schedule,
    reroll_5m_buckets,
    run_5m_pass1,
    run_5m_pass2,
)
from backend.binance.features_proof import (
    audit_final_minutes,
    compare_feature_rows,
    list_final_minutes,
    load_stored_final_minute,
)
from backend.binance.integrity import (
    INTEGRITY_SCHEDULE_MINUTES,
    run_and_record_binance_integrity,
)
from backend.config.settings import Settings, get_settings
from backend.features import hourly as hourly_mod
from backend.features.hourly import complete_window
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.storage.redis_client import RedisClient
from backend.utils.logger import configure_logging
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

STATUS_KEY = "collector:binance:features:status"
STATUS_TTL = 180
WATERMARK_KEY = "features_late_kline_watermark"
WATERMARK_OVERLAP = timedelta(minutes=2)
LATE_SCAN_LOOKBACK = timedelta(hours=48)
TICK_OFFSET_SECONDS = 12.0
TICK_BUDGET_SECONDS = 35.0
HOURLY_OFFSET_MINUTES = 12
HOURLY_CHUNK_HOURS = 4
CATCHUP_PER_TICK = 5
LATE_MINUTES_PER_TICK = 15
_LOCK_HELD_SQL = (
    "SELECT EXISTS("
    "SELECT 1 FROM pg_locks WHERE pid = pg_backend_pid() "
    "AND locktype = 'advisory' AND classid = 0 AND objid = $1 "
    "AND objsubid = 1 AND granted"
    ")"
)


def seconds_until_minute_offset(now: datetime, offset_seconds: float) -> float:
    utc = now.astimezone(timezone.utc)
    target = utc.replace(second=0, microsecond=0) + timedelta(seconds=offset_seconds)
    if (target - utc).total_seconds() < 1.0:
        target += MINUTE
    return (target - utc).total_seconds()


_CATCHUP_MINUTES_SQL = (
    "SELECT k.time FROM ("
    "  SELECT DISTINCT time FROM public.bn_kline_1m "
    "  WHERE time >= $1 AND time <= $2"
    ") k "
    "WHERE NOT EXISTS ("
    "  SELECT 1 FROM bn.market_features_1m f "
    "  WHERE f.time = k.time "
    "    AND f.time >= $1 AND f.time <= $2 "
    "    AND f.is_final IS TRUE"
    ") ORDER BY k.time ASC"
)


async def find_catchup_minutes(pool: Any, now: datetime) -> list[datetime]:
    """Oldest-first 24h minutes with bn_kline_1m rows and no final bn feature row."""
    now_utc = now.astimezone(timezone.utc)
    start = max(floor_minute(now_utc) - timedelta(hours=24), LIVE_MINUTE_START)
    cutoff = floor_minute(now_utc - FEATURE_FINAL_DELAY) - MINUTE
    if start > cutoff:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(_CATCHUP_MINUTES_SQL, start, cutoff)
    return [r["time"].astimezone(timezone.utc) for r in rows]


def late_kline_recompute_plan(
    late_rows: Sequence[tuple[str, datetime]],
    *,
    max_minute: datetime,
    min_minute: datetime = LIVE_MINUTE_START,
) -> list[tuple[datetime, tuple[str, ...]]]:
    """Map affected minute -> sorted symbols for volatility (+59m) & UTC-day CVD."""
    cap, floor_min = floor_minute(max_minute), floor_minute(min_minute)
    by_minute: dict[datetime, set[str]] = defaultdict(set)
    for symbol, raw_time in late_rows:
        t = floor_minute(raw_time)
        if t > cap:
            continue
        day_end = t.replace(hour=23, minute=59, second=0, microsecond=0)
        end_t = min(max(t + timedelta(minutes=59), day_end), cap)
        cur = max(t, floor_min)
        while cur <= end_t:
            by_minute[cur].add(symbol)
            cur += MINUTE
    return [(m, tuple(sorted(syms))) for m, syms in sorted(by_minute.items())]


def status_summary(
    rows: Sequence[Mapping[str, Any]],
    sources_by_sym: Mapping[str, Mapping[str, Any]],
    end: datetime,
) -> tuple[dict[str, dict[str, int]], int]:
    """Return per-status counters and count of coins with OI event_time > 300s old."""
    counts: dict[str, dict[str, int]] = {}
    for col in STATUS_COLUMNS:
        c = Counter(str(r[col]) for r in rows if r.get(col) is not None)
        if c:
            counts[col.removesuffix("_status")] = dict(sorted(c.items()))
    stale_oi_events = sum(
        1
        for src in sources_by_sym.values()
        if not src.get("candles_only")
        and src.get("oi_event_time") is not None
        and (end - src["oi_event_time"]).total_seconds() > OI_EVENT_STALE_SECONDS
    )
    return counts, stale_oi_events


async def upsert_hours(conn: Any, start: datetime, end: datetime) -> dict[str, int]:
    """Run hourly rollup for schema bn with NULL liquidations when NOT_COLLECTED."""
    return await hourly_mod.upsert_hours(conn, start, end, null_uncollected_liq=True)


async def run_hourly(
    pool: Any,
    now: datetime,
    *,
    hours: int = 24,
    chunk_hours: int = HOURLY_CHUNK_HOURS,
) -> dict[str, int] | None:
    """Aggregate bn.market_features_1m into bn.feature_hourly in bounded chunks."""
    start, end = complete_window(now, hours=hours)
    start = max(start, LIVE_HOURLY_START)
    totals = {"hours": 0, "rows": 0, "rows_written": 0, "rows_unchanged": 0}
    if start >= end:
        return totals
    step = timedelta(hours=max(1, chunk_hours))
    async with pool.acquire() as conn:
        async with conn.transaction():
            if not await conn.fetchval(
                "SELECT pg_try_advisory_xact_lock($1)", BN_HOURLY_LOCK
            ):
                return None
            await verify_bn_schema(conn)
            await conn.execute("SET LOCAL search_path TO bn, public")
            cur = start
            while cur < end:
                nxt = min(cur + step, end)
                part = await upsert_hours(conn, cur, nxt)
                for k in totals:
                    totals[k] += part[k]
                cur = nxt
    return totals


async def _load_watermark(pool: Any) -> datetime | None:
    async with pool.acquire() as conn:
        raw = await conn.fetchval(
            "SELECT value FROM public.bn_collector_state WHERE key = $1", WATERMARK_KEY
        )
    if raw is None:
        return None
    obj = json.loads(raw) if isinstance(raw, str) else dict(raw)
    ts = obj.get("receipt_timestamp")
    return datetime.fromisoformat(ts).astimezone(timezone.utc) if ts else None


async def _save_watermark(pool: Any, watermark: datetime, now: datetime) -> None:
    payload = json.dumps(
        {"receipt_timestamp": watermark.astimezone(timezone.utc).isoformat()}
    )
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO public.bn_collector_state (key, value, updated_at) "
            "VALUES ($1, $2::jsonb, $3) ON CONFLICT (key) DO UPDATE SET "
            "value = EXCLUDED.value, updated_at = EXCLUDED.updated_at",
            WATERMARK_KEY,
            payload,
            now.astimezone(timezone.utc),
        )


def should_run_integrity(
    minute: datetime,
    backlog_minutes: int,
    *,
    last_minute: datetime | None,
    running: bool,
    tick_failed: bool = False,
) -> bool:
    """Return True when the background Binance integrity check may launch."""
    return (
        minute.minute in INTEGRITY_SCHEDULE_MINUTES
        and last_minute != minute
        and backlog_minutes == 0
        and not running
        and not tick_failed
    )


class BinanceFeaturesRunner:
    """Single-instance Binance minute + hourly feature worker."""

    def __init__(
        self,
        pool: Any,
        redis: Any,
        *,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        sleep_5m: Callable[[float], Awaitable[None]] = asyncio.sleep,
        integrity_runner: Callable[..., Awaitable[Any]] | None = None,
        pass1_5m_fn: Callable[[Any, datetime], Awaitable[Any]] | None = None,
        pass2_5m_fn: Callable[[Any, datetime], Awaitable[Any]] | None = None,
        reroll_5m_fn: Callable[
            [Any, Mapping[datetime, Sequence[str]], datetime], Awaitable[Any]
        ]
        | None = None,
        enable_5m_loop: bool = True,
    ):
        self.pool, self.redis = pool, redis
        self._clock, self._sleep, self._sleep_5m = clock, sleep, sleep_5m
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._integrity_runner = integrity_runner or run_and_record_binance_integrity
        self._pass1_5m_fn = pass1_5m_fn or run_5m_pass1
        self._pass2_5m_fn = pass2_5m_fn or run_5m_pass2
        self._reroll_5m_fn = reroll_5m_fn or (
            lambda p, b, n: reroll_5m_buckets(p, b, now=n)
        )
        self._enable_5m_loop = enable_5m_loop
        self._pending_late: list[tuple[datetime, tuple[str, ...]]] = []
        self._pending_watermark: datetime | None = None
        self._seen_late: dict[tuple[str, datetime, datetime], datetime] = {}
        self._last_hourly_hour: datetime | None = None
        self._last_integrity_minute: datetime | None = None
        self._integrity_task: asyncio.Task[Any] | None = None
        self._task_5m: asyncio.Task[Any] | None = None
        self.last_minute: datetime | None = None
        self.final_minute: datetime | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    async def _run_integrity_background(self, now_utc: datetime) -> None:
        try:
            await self._integrity_runner(self.pool, self.redis, now=now_utc)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("binance_integrity_task_failed", exc_info=True)

    async def _scan_late_klines(self, now_utc: datetime, max_minute: datetime) -> None:
        if self._pending_late:
            return
        watermark = await _load_watermark(self.pool)
        if watermark is None:
            await _save_watermark(self.pool, now_utc, now_utc)
            return
        scan_from = watermark - WATERMARK_OVERLAP
        self._seen_late = {k: ts for k, ts in self._seen_late.items() if ts > scan_from}
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT symbol, time, receipt_timestamp FROM public.bn_kline_1m "
                "WHERE source = 'rest' AND receipt_timestamp > $1 "
                "AND receipt_timestamp <= $2 "
                "AND receipt_timestamp > time + $3 "
                "AND time >= $4",
                scan_from,
                now_utc,
                MINUTE + FEATURE_FINAL_DELAY,
                now_utc - LATE_SCAN_LOOKBACK,
            )
            fresh_rows = []
            for r in rows:
                rt = r["receipt_timestamp"].astimezone(timezone.utc)
                key = (str(r["symbol"]), floor_minute(r["time"]), rt)
                if key not in self._seen_late:
                    self._seen_late[key] = rt
                    fresh_rows.append((key[0], key[1]))
            plan = late_kline_recompute_plan(fresh_rows, max_minute=max_minute)
            if plan:
                plan_times = [m for m, _ in plan]
                final_rows = await conn.fetch(
                    "SELECT DISTINCT time FROM bn.market_features_1m "
                    "WHERE time = ANY($1::timestamptz[]) "
                    "AND time >= $2 AND time <= $3 "
                    "AND is_final IS TRUE",
                    plan_times,
                    min(plan_times),
                    max(plan_times),
                )
                final_times = {floor_minute(r["time"]) for r in final_rows}
                plan = [(m, syms) for m, syms in plan if m in final_times]
        if plan:
            self._pending_late = plan
            self._pending_watermark = now_utc
        elif now_utc > watermark:
            await _save_watermark(self.pool, now_utc, now_utc)

    async def tick_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        t0 = self._clock()
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        cur_min = floor_minute(now_utc)
        live_min, final_min = cur_min - MINUTE, cur_min - timedelta(minutes=7)
        coins, rem_catchup, oi_stale_events = 0, 0, 0
        status_counts: dict[str, dict[str, int]] = {}
        tick_failed = False
        try:
            # 1) Live minute M-1 ALWAYS FIRST.
            live_rows, live_src = await compute_and_store_minute(
                self.pool, live_min, now=now_utc
            )
            self.last_minute = live_min
            coins = len(live_rows)
            status_counts, oi_stale_events = status_summary(
                live_rows, live_src, live_min + MINUTE
            )

            # 2) Finalize M-7.
            await compute_and_store_minute(self.pool, final_min, now=now_utc)
            self.final_minute = final_min

            # 3) Catch-up oldest-first (at most 5 minutes, within 35s tick budget).
            catchup = [
                m
                for m in await find_catchup_minutes(self.pool, now_utc)
                if m != final_min
            ]
            catchup_done = 0
            for m in catchup[:CATCHUP_PER_TICK]:
                if self._clock() - t0 >= TICK_BUDGET_SECONDS:
                    break
                await compute_and_store_minute(self.pool, m, now=now_utc)
                catchup_done += 1
            rem_catchup = len(catchup) - catchup_done

            # 4) Late REST klines (affected coins only, within 35s tick budget).
            await self._scan_late_klines(now_utc, live_min - MINUTE)
            rerolled_late: list[tuple[datetime, tuple[str, ...]]] = []
            for _ in range(min(LATE_MINUTES_PER_TICK, len(self._pending_late))):
                if self._clock() - t0 >= TICK_BUDGET_SECONDS:
                    break
                m, syms = self._pending_late[0]
                await compute_and_store_minute(self.pool, m, now=now_utc, symbols=syms)
                rerolled_late.append((m, syms))
                self._pending_late.pop(0)
            if rerolled_late:
                buckets_5m = affected_5m_buckets(rerolled_late)
                try:
                    await self._reroll_5m_fn(self.pool, buckets_5m, now_utc)
                except Exception:
                    log.warning("binance_features_5m_reroll_failed", exc_info=True)
            if not self._pending_late and self._pending_watermark is not None:
                await _save_watermark(self.pool, self._pending_watermark, now_utc)
                self._pending_watermark = None

            # 5) Hourly rollup once per UTC hour at or after :12.
            hour_start = cur_min.replace(minute=0)
            if (
                cur_min.minute >= HOURLY_OFFSET_MINUTES
                and self._last_hourly_hour != hour_start
                and await run_hourly(self.pool, now_utc) is not None
            ):
                self._last_hourly_hour = hour_start
        except Exception as exc:
            tick_failed = True
            self.last_error = f"{type(exc).__name__}: {str(exc)[:160]}"
            self.last_error_at = now_utc
            log.warning("binance_features_tick_failed", exc_info=True)

        status = {
            "last_minute": self.last_minute.isoformat() if self.last_minute else None,
            "final_minute": self.final_minute.isoformat()
            if self.final_minute
            else None,
            "coins": coins,
            "seconds_per_tick": round(max(0.0, self._clock() - t0), 3),
            "backlog_minutes": rem_catchup + len(self._pending_late),
            "status_counts": status_counts,
            "oi_stale_event_coins": oi_stale_events,
            "last_error": self.last_error,
            "last_error_at": (
                self.last_error_at.isoformat() if self.last_error_at else None
            ),
        }
        try:
            async with asyncio.timeout(2):
                await self.redis.connection().set(
                    STATUS_KEY, json.dumps(status), ex=STATUS_TTL
                )
        except Exception:
            log.warning("binance_features_status_cache_failed", exc_info=True)
        log.info("binance_features_status", **status)
        running = self._integrity_task is not None and not self._integrity_task.done()
        if should_run_integrity(
            cur_min,
            status["backlog_minutes"],
            last_minute=self._last_integrity_minute,
            running=running,
            tick_failed=tick_failed,
        ):
            self._last_integrity_minute = cur_min
            self._integrity_task = asyncio.create_task(
                self._run_integrity_background(now_utc)
            )
        return status

    async def _wait(self, stop_event: asyncio.Event, seconds: float) -> None:
        if self._sleep is asyncio.sleep:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), seconds)
        else:
            await self._sleep(seconds)

    async def _wait_5m(self, stop_event: asyncio.Event, seconds: float) -> None:
        if self._sleep_5m is asyncio.sleep:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), seconds)
        else:
            await self._sleep_5m(seconds)

    async def _loop_5m(self, stop_event: asyncio.Event) -> None:
        """Staggered 5m writer loop: Pass 1 (:02:30/:07:30), Pass 2 (:04:50/:09:50)."""
        while not stop_event.is_set():
            delay, pass_name = next_5m_pass_schedule(self._wall_clock())
            await self._wait_5m(stop_event, delay)
            if stop_event.is_set():
                break
            now_utc = self._wall_clock().astimezone(timezone.utc)
            try:
                if pass_name == "pass1":
                    res = await self._pass1_5m_fn(self.pool, now_utc)
                else:
                    res = await self._pass2_5m_fn(self.pool, now_utc)
                if res is not None:
                    log.info("binance_features_5m_pass", pass_name=pass_name, **res)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning(
                    "binance_features_5m_pass_failed",
                    pass_name=pass_name,
                    exc_info=True,
                )

    async def run(self, stop_event: asyncio.Event) -> None:
        await verify_bn_schema(self.pool)
        async with self.pool.acquire() as lock_conn:
            while not stop_event.is_set():
                if await lock_conn.fetchval(
                    "SELECT pg_try_advisory_lock($1)", BN_FEATURES_LOCK
                ):
                    break
                log.info("binance_features_lock_waiting", lock=BN_FEATURES_LOCK)
                await self._wait(stop_event, 5.0)
            else:
                return
            try:
                if self._enable_5m_loop:
                    self._task_5m = asyncio.create_task(
                        self._loop_5m(stop_event), name="binance-features-5m"
                    )
                while not stop_event.is_set():
                    wait = seconds_until_minute_offset(
                        self._wall_clock(), TICK_OFFSET_SECONDS
                    )
                    await self._wait(stop_event, wait)
                    if stop_event.is_set():
                        break
                    if lock_conn.is_closed() or not await lock_conn.fetchval(
                        _LOCK_HELD_SQL, BN_FEATURES_LOCK
                    ):
                        raise RuntimeError("Binance features advisory lock lost")
                    await self.tick_once()
            finally:
                if self._task_5m is not None and not self._task_5m.done():
                    self._task_5m.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await self._task_5m
                if self._integrity_task is not None and not self._integrity_task.done():
                    self._integrity_task.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await self._integrity_task
                with suppress(Exception):
                    await lock_conn.fetchval(
                        "SELECT pg_advisory_unlock($1)", BN_FEATURES_LOCK
                    )


async def _make_pool(
    settings: Settings, *, command_timeout: float | None = None
) -> asyncpg.Pool:
    timeout = (
        settings.db_command_timeout if command_timeout is None else command_timeout
    )
    async for attempt in io_retry(settings):
        with attempt:
            return await asyncpg.create_pool(
                settings.database_url.get_secret_value(),
                min_size=settings.db_pool_min_size,
                max_size=settings.db_pool_size,
                command_timeout=timeout,
            )
    raise RuntimeError("unreachable")


async def recompute_final_minutes(
    pool: Any, start: datetime, end: datetime
) -> dict[str, int]:
    """Recompute final minutes in [start, end) >= LIVE_MINUTE_START."""
    if (
        start.tzinfo is None
        or start.utcoffset() is None
        or end.tzinfo is None
        or end.utcoffset() is None
    ):
        raise ValueError("start and end must be timezone aware")
    start_utc = start.astimezone(timezone.utc)
    end_utc = end.astimezone(timezone.utc)
    if start_utc >= end_utc:
        return {"minutes_recomputed": 0, "rows_checked": 0, "rows_changed": 0}
    candidates = await list_final_minutes(pool)
    floor = max(start_utc, LIVE_MINUTE_START)
    targets = [m for m in candidates if floor <= m < end_utc]
    rows_checked = 0
    rows_changed = 0
    for minute in targets:
        async with pool.acquire() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                stored = await load_stored_final_minute(conn, minute)
        rows, _ = await compute_and_store_minute(pool, minute, final=True)
        rows_checked += len(rows)
        for row in rows:
            prev = stored.get(str(row["symbol"]))
            if prev is None or compare_feature_rows(prev, row):
                rows_changed += 1
    return {
        "minutes_recomputed": len(targets),
        "rows_checked": rows_checked,
        "rows_changed": rows_changed,
    }


def _parse_utc_timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid ISO timestamp: {value}") from exc
    if stamp.tzinfo is None or stamp.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include timezone")
    return stamp.astimezone(timezone.utc)


async def _run_cli(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    async with AsyncExitStack() as stack:
        pool = await _make_pool(settings)
        stack.push_async_callback(pool.close)
        if args.audit is not None:
            report = await audit_final_minutes(pool, args.audit, seed=args.seed)
            print(json.dumps(report, indent=2))
            return 0 if not report["differences"] else 1
        if args.recompute is not None:
            report = await recompute_final_minutes(
                pool, args.recompute[0], args.recompute[1]
            )
            print(json.dumps(report, indent=2))
            return 0
        redis = RedisClient(settings)
        stack.push_async_callback(redis.close)
        await redis.connect()
        stop, loop = asyncio.Event(), asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        try:
            await BinanceFeaturesRunner(pool, redis).run(stop)
        finally:
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(sig)
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Binance minute + hourly features")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--audit", type=int, default=None, help="Audit N final minutes")
    mode.add_argument(
        "--recompute",
        nargs=2,
        metavar=("START", "END"),
        type=_parse_utc_timestamp,
        default=None,
        help="Recompute final minutes in [START, END) (ISO UTC timestamps)",
    )
    parser.add_argument("--seed", type=int, default=None, help="Audit random seed")
    args = parser.parse_args(argv)
    sys.exit(asyncio.run(_run_cli(args)))


if __name__ == "__main__":
    main()

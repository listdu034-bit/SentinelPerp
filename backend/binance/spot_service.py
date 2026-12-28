"""Exception-isolated Binance SPOT collector service (Step S1).

Runs completely independently of the perpetual feeds/writers:
- Own BnSpotKlineWriter (own TaskGroup), own SpotFeedManager (own FeedHandler),
  own SpotKlineRefiller (own spot RateLimitLatch), and startup + daily mapping.
- Every spot error is trapped, logged, and surfaced in status()["last_error"];
  no spot error can ever crash BinanceCollector or drop the owner lease.
- Spot universe changes call ONLY SpotFeedManager.replace_universe, never
  BinanceFeedManager.replace_universe.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import structlog
from cryptofeed.backends.backend import finish_writers

from backend.binance.ingest import BnSpotKlineWriter, parse_spot_kline_event
from backend.binance.refill import (
    MINUTE,
    floor_minute,
    load_collector_state,
    save_collector_state,
)
from backend.binance.rest import BinanceRestClient, BinanceSpotRestClient
from backend.binance.spot_feeds import SpotFeedManager
from backend.binance.spot_mapping import (
    DEFAULT_CONSTITUENTS_DELAY_SECONDS,
    DEFAULT_FUTURES_WEIGHT_CAP,
    DEFAULT_RECHECK_DAYS,
    SpotPairWindow,
    load_spot_pairs,
    refresh_spot_pairs,
)
from backend.binance.spot_refill import SpotKlineRefiller

log = structlog.get_logger(__name__)

SPOT_DAILY_STATE_KEY = "daily_spot_mapping"
SPOT_MAPPING_CHECK_SECONDS = 300.0
SPOT_REFILL_OFFSET_SECONDS = 15.0
SPOT_GAP_SCAN_INTERVAL_SECONDS = 3600.0
SPOT_HEALTH_POLL_SECONDS = 15.0
SPOT_RESTART_BACKOFF_SECONDS = 10.0


def should_run_spot_daily(now: datetime, last_daily_date: str | None) -> bool:
    """True once per UTC day at or after 00:10 UTC if not yet persisted."""
    utc = now.astimezone(timezone.utc)
    due = datetime(utc.year, utc.month, utc.day, 0, 10, tzinfo=timezone.utc)
    return utc >= due and last_daily_date != utc.date().isoformat()


def _seconds_until_minute_offset(now: datetime, offset_seconds: float) -> float:
    utc = now.astimezone(timezone.utc)
    target = utc.replace(second=0, microsecond=0) + timedelta(seconds=offset_seconds)
    if (target - utc).total_seconds() < 1.0:
        target += MINUTE
    return (target - utc).total_seconds()


def empty_spot_status() -> dict[str, Any]:
    """Return disabled/unwired spot status structure for tests or inactive state."""
    return {
        "enabled": False,
        "pairs": {"VALID": 0, "DELISTED": 0, "REJECTED": 0},
        "connections": {},
        "last_closed_minute": None,
        "rows": 0,
        "dropped": 0,
        "dropped_failed": 0,
        "refill_backlog": 0,
        "refill_missing_last_minute": 0,
        "refill_requests": 0,
        "refill_rows": 0,
        "used_weight_1m": None,
        "last_mapping_at": None,
        "last_error": None,
        "last_error_at": None,
    }


class SpotCollector:
    """Isolated Binance spot mapping + 1m closed WS + REST refill controller."""

    def __init__(
        self,
        pool: Any,
        futures_client: BinanceRestClient,
        spot_live_client: BinanceSpotRestClient,
        spot_backfill_client: BinanceSpotRestClient,
        *,
        per_connection_limit: int = 180,
        writer_queue_size: int = 10_000,
        constituents_delay_seconds: float = DEFAULT_CONSTITUENTS_DELAY_SECONDS,
        futures_weight_cap: int = DEFAULT_FUTURES_WEIGHT_CAP,
        recheck_days: int = DEFAULT_RECHECK_DAYS,
        spot_writer: Any | None = None,
        feed_manager: SpotFeedManager | None = None,
        refiller: SpotKlineRefiller | None = None,
        mapping_fn: Callable[..., Awaitable[Any]] = refresh_spot_pairs,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.pool = pool
        self.futures_client = futures_client
        self.spot_live_client = spot_live_client
        self.spot_backfill_client = spot_backfill_client
        self.constituents_delay_seconds = float(constituents_delay_seconds)
        self.futures_weight_cap = int(futures_weight_cap)
        self.recheck_days = int(recheck_days)
        self._mapping_fn = mapping_fn
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep

        self.parse_stats: Counter[str] = Counter()
        self.spot_writer = spot_writer or BnSpotKlineWriter(
            pool, max_depth=writer_queue_size, wall_clock=self._wall_clock
        )
        self.feed_manager = feed_manager or SpotFeedManager(
            on_kline=self.on_spot_kline,
            per_connection_limit=per_connection_limit,
            clock=clock,
            wall_clock=self._wall_clock,
            sleep=sleep,
        )
        self._pairs: list[SpotPairWindow] = []
        self._pair_counts: dict[str, int] = {
            "VALID": 0,
            "DELISTED": 0,
            "REJECTED": 0,
        }
        self._spot_to_perp: dict[str, str] = {}
        self._first_kline_by_perp: dict[str, datetime | None] = {}
        self._delisted_by_perp: dict[str, datetime | None] = {}
        self.refiller = refiller or SpotKlineRefiller(
            pool,
            spot_live_client,
            spot_backfill_client,
            self.spot_writer,
            lambda: self._pairs,
            clock=clock,
            wall_clock=self._wall_clock,
            sleep=sleep,
        )
        self.last_mapping_at: datetime | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, message: str) -> None:
        self.last_error = message
        self.last_error_at = self._wall_clock().astimezone(timezone.utc)

    def _apply_pairs(self, pairs: list[SpotPairWindow], counts: dict[str, int]) -> None:
        self._pairs = list(pairs)
        self._pair_counts = {
            "VALID": int(counts.get("VALID", 0)),
            "DELISTED": int(counts.get("DELISTED", 0)),
            "REJECTED": int(counts.get("REJECTED", 0)),
        }
        self._spot_to_perp = {p.spot_symbol: p.perp_symbol for p in pairs}
        self._first_kline_by_perp = {p.perp_symbol: p.first_kline_at for p in pairs}
        self._delisted_by_perp = {p.perp_symbol: p.delisted_at for p in pairs}

    async def on_spot_kline(self, obj: Any, receipt_ts: float) -> None:
        receipt = datetime.fromtimestamp(float(receipt_ts), tz=timezone.utc)
        row = parse_spot_kline_event(
            obj,
            self._spot_to_perp,
            receipt,
            first_kline_by_perp=self._first_kline_by_perp,
            delisted_by_perp=self._delisted_by_perp,
            stats=self.parse_stats,
        )
        if row is not None:
            await self.spot_writer.write(row)

    async def load_pairs_from_db(self) -> bool:
        try:
            pairs, counts = await load_spot_pairs(self.pool)
        except Exception as exc:
            self._record_error(
                f"spot_load_pairs: {type(exc).__name__}: {str(exc)[:120]}"
            )
            log.warning(
                "binance_spot_load_pairs_failed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return False
        self._apply_pairs(pairs, counts)
        return True

    async def sync_spot_universe(self, *, start: bool = False) -> bool:
        spot_symbols = [p.spot_symbol for p in self._pairs]
        try:
            if start:
                await self.feed_manager.start(spot_symbols)
                return bool(spot_symbols)
            return await self.feed_manager.replace_universe(spot_symbols)
        except Exception as exc:
            self._record_error(f"spot_feed: {type(exc).__name__}: {str(exc)[:120]}")
            log.warning(
                "binance_spot_universe_sync_failed",
                start=start,
                symbols=len(spot_symbols),
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return False

    async def run_mapping_once(
        self, *, now: datetime | None = None, force_daily: bool = False
    ) -> bool:
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        daily = force_daily
        try:
            if not daily:
                state = await load_collector_state(self.pool, SPOT_DAILY_STATE_KEY)
                last_daily = state.get("date") if isinstance(state, dict) else None
                daily = should_run_spot_daily(
                    now_utc, last_daily if isinstance(last_daily, str) else None
                )
            summary = await self._mapping_fn(
                self.pool,
                self.futures_client,
                self.spot_live_client,
                now=now_utc,
                daily=daily,
                constituents_delay_seconds=self.constituents_delay_seconds,
                futures_weight_cap=self.futures_weight_cap,
                recheck_days=self.recheck_days,
                sleep=self._sleep,
            )
            if daily:
                await save_collector_state(
                    self.pool,
                    SPOT_DAILY_STATE_KEY,
                    {"date": now_utc.date().isoformat(), "ran_at": now_utc.isoformat()},
                    now_utc,
                )
            pairs, counts = await load_spot_pairs(self.pool)
            self._apply_pairs(pairs, counts)
            self.last_mapping_at = now_utc
            log.info(
                "binance_spot_mapping_done",
                daily=daily,
                valid=counts["VALID"],
                delisted=counts["DELISTED"],
                rejected=counts["REJECTED"],
                newly_validated=getattr(summary, "newly_validated", 0),
                newly_delisted=getattr(summary, "newly_delisted", 0),
                newly_rejected=getattr(summary, "newly_rejected", 0),
            )
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_error(f"spot_mapping: {type(exc).__name__}: {str(exc)[:120]}")
            log.warning(
                "binance_spot_mapping_failed",
                daily=daily,
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return False

    async def _mapping_loop(self) -> None:
        # Startup: start existing VALID pairs immediately, then refresh mapping.
        if await self.load_pairs_from_db() and self._pairs:
            await self.sync_spot_universe(start=True)
        if await self.run_mapping_once():
            await self.sync_spot_universe(start=self.feed_manager.task is None)
        while True:
            await self._sleep(SPOT_MAPPING_CHECK_SECONDS)
            now_utc = self._wall_clock().astimezone(timezone.utc)
            try:
                state = await load_collector_state(self.pool, SPOT_DAILY_STATE_KEY)
                last_daily = state.get("date") if isinstance(state, dict) else None
                if should_run_spot_daily(
                    now_utc, last_daily if isinstance(last_daily, str) else None
                ):
                    if await self.run_mapping_once(now=now_utc, force_daily=True):
                        await self.sync_spot_universe(start=False)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(
                    f"spot_mapping_loop: {type(exc).__name__}: {str(exc)[:120]}"
                )
                log.warning(
                    "binance_spot_mapping_loop_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )

    async def _refill_minute_loop(self) -> None:
        while True:
            await self._sleep(
                _seconds_until_minute_offset(
                    self._wall_clock(), SPOT_REFILL_OFFSET_SECONDS
                )
            )
            if not self._pairs:
                continue
            now_utc = self._wall_clock().astimezone(timezone.utc)
            try:
                await self.refiller.refill_minute(
                    floor_minute(now_utc) - MINUTE, now=now_utc
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(
                    f"spot_refill_minute: {type(exc).__name__}: {str(exc)[:120]}"
                )
                log.warning("binance_spot_refill_minute_failed", exc_info=True)

    async def _refill_gap_loop(self) -> None:
        while True:
            await self._sleep(SPOT_GAP_SCAN_INTERVAL_SECONDS)
            if not self._pairs:
                continue
            try:
                await self.refiller.scan_and_refill_24h()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(
                    f"spot_refill_24h: {type(exc).__name__}: {str(exc)[:120]}"
                )
                log.warning("binance_spot_refill_24h_failed", exc_info=True)

    async def _feed_health_loop(self) -> None:
        while True:
            await self._sleep(SPOT_HEALTH_POLL_SECONDS)
            task = getattr(self.feed_manager, "task", None)
            if task is not None and task.done():
                exc = None if task.cancelled() else task.exception()
                msg = (
                    f"spot_feed_exited: {type(exc).__name__}: {str(exc)[:120]}"
                    if exc is not None
                    else "spot_feed_exited"
                )
                self._record_error(msg)
                log.warning("binance_spot_feed_restarting", error=msg)
                await self.sync_spot_universe(start=True)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Supervise spot writer + mapping + WS + refill; never raise to caller."""
        while not stop_event.is_set():
            try:
                async with asyncio.TaskGroup() as writer_tg:
                    writer_task = self.spot_writer.start_writer(
                        writer_tg,
                        name="binance-writer-spot_kline_1m",
                        owner=self,
                        shared=True,
                    )
                    stop_task = asyncio.create_task(
                        stop_event.wait(), name="binance-spot-stop"
                    )
                    worker_tasks = [
                        asyncio.create_task(
                            self._mapping_loop(), name="binance-spot-mapping"
                        ),
                        asyncio.create_task(
                            self._refill_minute_loop(), name="binance-spot-refill-min"
                        ),
                        asyncio.create_task(
                            self._refill_gap_loop(), name="binance-spot-refill-24h"
                        ),
                        asyncio.create_task(
                            self._feed_health_loop(), name="binance-spot-health"
                        ),
                    ]
                    watch = [stop_task, *worker_tasks]
                    if writer_task is not None:
                        watch.append(writer_task)
                    try:
                        done, _ = await asyncio.wait(
                            watch, return_when=asyncio.FIRST_COMPLETED
                        )
                        if stop_task not in done:
                            for t in done:
                                exc = None if t.cancelled() else t.exception()
                                if exc is not None:
                                    raise exc
                    finally:
                        for t in [stop_task, *worker_tasks]:
                            if not t.done():
                                t.cancel()
                        await asyncio.gather(
                            stop_task, *worker_tasks, return_exceptions=True
                        )
                        try:
                            await self.feed_manager.stop()
                        finally:
                            if self.spot_writer.release_owner():
                                await finish_writers([self.spot_writer], deadline=10.0)
            except asyncio.CancelledError:
                raise
            except ExceptionGroup as eg:
                first = eg.exceptions[0]
                self._record_error(
                    f"spot_supervisor: {type(first).__name__}: {str(first)[:120]}"
                )
                log.warning(
                    "binance_spot_supervisor_restarting",
                    error_type=type(first).__name__,
                    error=str(first)[:200],
                )
            except Exception as exc:
                self._record_error(
                    f"spot_supervisor: {type(exc).__name__}: {str(exc)[:120]}"
                )
                log.warning(
                    "binance_spot_supervisor_restarting",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )
            if not stop_event.is_set():
                with suppress(TimeoutError):
                    if self._sleep is asyncio.sleep:
                        await asyncio.wait_for(
                            stop_event.wait(), SPOT_RESTART_BACKOFF_SECONDS
                        )
                    else:
                        await self._sleep(SPOT_RESTART_BACKOFF_SECONDS)

    def _latest_error(
        self, feed_status: dict[str, Any]
    ) -> tuple[str | None, datetime | None]:
        candidates: list[tuple[datetime | None, str]] = []
        for err, ts in (
            (self.last_error, self.last_error_at),
            (self.refiller.last_error, self.refiller.last_error_at),
            (feed_status.get("last_error"), feed_status.get("last_error_at")),
        ):
            if err:
                dt = (
                    datetime.fromisoformat(ts)
                    if isinstance(ts, str)
                    else ts
                    if isinstance(ts, datetime)
                    else None
                )
                candidates.append((dt, str(err)))
        st = self.spot_writer.stats
        w_ts = getattr(self.spot_writer, "last_error_at", None)
        if st.dropped_failed > 0:
            extra = f" ({st.last_error})" if st.last_error else ""
            candidates.append(
                (w_ts, f"spot_kline_1m: dropped_failed={st.dropped_failed}{extra}")
            )
        elif st.last_error:
            candidates.append((w_ts, f"spot_kline_1m: {st.last_error}"))
        if not candidates:
            return None, None
        epoch = datetime.fromtimestamp(0, tz=timezone.utc)
        err_at, err_msg = max(candidates, key=lambda p: p[0] or epoch)
        return err_msg, err_at

    def status(self) -> dict[str, Any]:
        """Expose spot status section for collector:binance:status."""
        feed_status = self.feed_manager.status()
        st = self.spot_writer.stats
        last_min = getattr(self.spot_writer, "last_minute", None)
        last_err, last_err_at = self._latest_error(feed_status)
        return {
            "enabled": True,
            "pairs": dict(self._pair_counts),
            "connections": feed_status.get("connections", {}),
            "last_closed_minute": last_min.isoformat() if last_min else None,
            "rows": st.written,
            "dropped": st.dropped_overflow,
            "dropped_failed": st.dropped_failed,
            "refill_backlog": self.refiller.backlog_missing_minutes,
            "refill_missing_last_minute": self.refiller.last_minute_missing,
            "refill_requests": self.refiller.stats["requests"],
            "refill_rows": self.refiller.stats["rows"],
            "used_weight_1m": self.spot_live_client.used_weight_1m,
            "last_mapping_at": (
                self.last_mapping_at.isoformat() if self.last_mapping_at else None
            ),
            "last_error": last_err,
            "last_error_at": last_err_at.isoformat() if last_err_at else None,
        }

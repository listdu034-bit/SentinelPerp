"""Binance streams collector process (Step S2): wiring only."""

from __future__ import annotations

import asyncio
import json
import signal
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, suppress
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import asyncpg
import structlog
from cryptofeed.backends.backend import finish_writers

from backend.binance.book import BOOK_OFFSET_SECONDS, BookCollector
from backend.binance.discovery import OkxPublicSource, refresh
from backend.binance.feeds import BinanceFeedManager
from backend.binance.ingest import (
    BnBookWriter,
    BnFundingWriter,
    BnKlineWriter,
    BnLiquidationWriter,
    BnMarkWriter,
    BnOpenInterestWriter,
    BnRatio5mWriter,
    MarkMinuteAggregator,
    parse_kline_event,
    parse_kline_quote,
    parse_liquidation_event,
    parse_mark_event,
)
from backend.binance.oi_ratios import (
    OI_OFFSET_SECONDS,
    RATIO_OFFSET_SECONDS,
    OpenInterestCollector,
    Ratio5mCollector,
    seconds_until_5m_offset,
)
from backend.binance.refill import (
    KlineRefiller,
    SettledFundingCollector,
    SymbolWindow,
    _with_conn,
    floor_minute,
    load_collector_state,
    save_collector_state,
)
from backend.binance.rest import (
    BinanceRestClient,
    make_rest_clients,
    make_spot_rest_clients,
)
from backend.binance.spot_service import SpotCollector, empty_spot_status
from backend.config.settings import Settings, get_settings
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import candles_only, index_by_symbol
from backend.storage.lease import OWNER_TTL, CollectorLease
from backend.storage.redis_client import RedisClient
from backend.utils.logger import configure_logging
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

OWNER_KEY = "collector:binance:owner"
STATUS_KEY = "collector:binance:status"
STATUS_TTL = 60
QUOTES_KEY = "collector:binance:quotes"
QUOTES_TTL = 30
QUOTES_FLUSH_SECONDS = 2.0
QUOTES_WARN_INTERVAL_SECONDS = 60.0
STATUS_LOG_INTERVAL_SECONDS = 60.0
HEARTBEAT_SECONDS = 5.0
MARK_FLUSH_POLL_SECONDS = 0.5
MODES_REFRESH_SECONDS = 60.0
GAP_SCAN_INTERVAL_SECONDS = 3600.0
DAILY_STATE_KEY = "daily_discovery"
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)


def should_run_daily(now: datetime, last_daily_date: str | None) -> bool:
    """True once per UTC day at or after 00:05 UTC if not yet persisted."""
    utc = now.astimezone(timezone.utc)
    due = datetime(utc.year, utc.month, utc.day, 0, 5, tzinfo=timezone.utc)
    return utc >= due and last_daily_date != utc.date().isoformat()


def seconds_until_minute_offset(now: datetime, offset_seconds: float) -> float:
    utc = now.astimezone(timezone.utc)
    target = utc.replace(second=0, microsecond=0) + timedelta(seconds=offset_seconds)
    if (target - utc).total_seconds() < 1.0:
        target += MINUTE
    return (target - utc).total_seconds()


def seconds_until_hour_offset(now: datetime, offset_minutes: int) -> float:
    utc = now.astimezone(timezone.utc)
    target = utc.replace(minute=0, second=0, microsecond=0) + timedelta(
        minutes=offset_minutes
    )
    if (target - utc).total_seconds() < 1.0:
        target += HOUR
    return (target - utc).total_seconds()


def _as_datetime(val: Any) -> datetime | None:
    if isinstance(val, datetime):
        return val
    if isinstance(val, str):
        with suppress(ValueError):
            return datetime.fromisoformat(val)
    return None


class BinanceOwner(CollectorLease):
    """Single-instance Binance collector lease reusing CollectorLease."""

    def __init__(
        self,
        redis: Any,
        *,
        clock: Callable[[], float] = monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        super().__init__(redis, "binance", OWNER_KEY)
        self._clock, self._sleep, self.valid_until = clock, sleep, 0.0

    def holds_lease(self) -> bool:
        return self.owner and self._clock() < self.valid_until

    async def acquire_or_wait(
        self, stop_event: asyncio.Event | None = None, *, poll_seconds: float = 5.0
    ) -> bool:
        while not (stop_event and stop_event.is_set()):
            started = self._clock()
            try:
                await self.refresh(reacquire=True)
            except Exception as exc:
                log.warning(
                    "binance_lease_acquire_failed", error_type=type(exc).__name__
                )
            else:
                if self.owner:
                    self.valid_until = started + OWNER_TTL
                    return True
                log.info("binance_lease_waiting", key=self.key, holder=self.holder)
            if stop_event is not None and self._sleep is asyncio.sleep:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), poll_seconds)
            else:
                await self._sleep(poll_seconds)
        return False

    # Repeats TradeOwner.run; to be merged when the OKX side moves to cryptofeed 3.
    async def run(self, *, renew_seconds: float = 10.0) -> None:
        while True:
            if self.owner and not self.holds_lease():
                raise RuntimeError("Binance collector lease expired")
            await self._sleep(
                min(renew_seconds, max(0.1, self.valid_until - self._clock()))
            )
            started, owned = self._clock(), self.owner
            try:
                await self.refresh(reacquire=False)
            except Exception as exc:
                if owned and not self.holds_lease():
                    raise RuntimeError("Binance collector lease expired") from exc
                log.warning(
                    "binance_lease_refresh_failed", error_type=type(exc).__name__
                )
                continue
            if owned and not self.owner:
                raise RuntimeError("Binance collector lease lost")
            if self.owner:
                self.valid_until = started + OWNER_TTL


class BinanceCollector:
    """Wire S2 discovery, cryptofeed streams, PostgresCallback writers, and refill."""

    def __init__(
        self,
        settings: Settings,
        pool: Any,
        redis: Any,
        live_client: BinanceRestClient,
        backfill_client: BinanceRestClient,
        okx_source: Any,
        *,
        data_client: BinanceRestClient | None = None,
        book_client: BinanceRestClient | None = None,
        lease: BinanceOwner | None = None,
        writers: dict[str, Any] | None = None,
        feed_manager: BinanceFeedManager | None = None,
        refiller: KlineRefiller | None = None,
        funding_collector: SettledFundingCollector | None = None,
        oi_collector: OpenInterestCollector | None = None,
        ratio_collector: Ratio5mCollector | None = None,
        book_collector: BookCollector | None = None,
        spot_collector: SpotCollector | None = None,
        discovery_fn: Callable[..., Awaitable[Any]] = refresh,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.settings, self.pool, self.redis = settings, pool, redis
        self.live_client, self.backfill_client, self.okx_source = (
            live_client,
            backfill_client,
            okx_source,
        )
        self.data_client = data_client or live_client
        self.book_client = book_client or live_client
        self._discovery_fn, self._clock, self._sleep = discovery_fn, clock, sleep
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.lease = lease or BinanceOwner(redis, clock=clock, sleep=sleep)
        self.parse_stats: Counter[str] = Counter()
        self.mark_agg = MarkMinuteAggregator(flush_delay_seconds=3.0)
        qmax = settings.binance_writer_queue_size
        self.writers: dict[str, Any] = writers or {
            "kline_1m": BnKlineWriter(pool, max_depth=qmax),
            "mark_1m": BnMarkWriter(pool, max_depth=qmax),
            "liquidations": BnLiquidationWriter(pool, max_depth=qmax),
            "funding": BnFundingWriter(pool, max_depth=qmax),
            "open_interest": BnOpenInterestWriter(pool, max_depth=qmax),
            "ratios": BnRatio5mWriter(pool, max_depth=qmax),
            "book": BnBookWriter(pool, max_depth=qmax),
        }
        self._symbol_map: dict[str, str] = {}
        self._symbol_windows: list[SymbolWindow] = []
        self._modes: dict[str, list[dict[str, Any]]] = {}
        self._quotes: dict[str, tuple[float, str]] = {}
        self.quote_publish_errors = 0
        self.last_quote_publish_at: datetime | None = None
        self._last_quote_warn: float | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None
        self._last_status_log: float | None = None
        self.feed_manager = feed_manager or BinanceFeedManager(
            on_kline=self.on_kline,
            on_mark=self.on_mark,
            on_liquidation=self.on_liquidation,
            per_connection_limit=settings.binance_per_connection_limit,
            candle_closed_only=False,
            wall_clock=self._wall_clock,
        )
        self.refiller = refiller or KlineRefiller(
            pool,
            live_client,
            backfill_client,
            self.writers["kline_1m"],
            lambda: self._symbol_windows,
            clock=clock,
            wall_clock=self._wall_clock,
            sleep=sleep,
        )
        self.funding_collector = funding_collector or SettledFundingCollector(
            pool,
            live_client,
            self.writers["funding"],
            lambda: self._symbol_map,
            modes_provider=lambda: self._modes,
            clock=clock,
            wall_clock=self._wall_clock,
            sleep=sleep,
        )
        self.oi_collector = oi_collector or OpenInterestCollector(
            live_client,
            self.writers["open_interest"],
            lambda: self._symbol_windows,
            modes_provider=lambda: self._modes,
            clock=clock,
            wall_clock=self._wall_clock,
        )
        self.ratio_collector = ratio_collector or Ratio5mCollector(
            pool,
            self.data_client,
            self.writers["ratios"],
            lambda: self._symbol_windows,
            modes_provider=lambda: self._modes,
            clock=clock,
            wall_clock=self._wall_clock,
            sleep=sleep,
        )
        self.book_collector = book_collector or BookCollector(
            self.book_client,
            self.writers["book"],
            lambda: self._symbol_windows,
            modes_provider=lambda: self._modes,
            clock=clock,
            wall_clock=self._wall_clock,
        )
        self.spot_collector = spot_collector

    def _record_error(self, message: str) -> None:
        self.last_error = message
        self.last_error_at = self._wall_clock().astimezone(timezone.utc)

    async def on_kline(self, obj: Any, receipt_ts: float) -> None:
        quote = parse_kline_quote(obj, self._symbol_map)
        if quote is not None:
            sym, price, ev_time = quote
            self._quotes[sym] = (price, ev_time.isoformat())
        receipt = datetime.fromtimestamp(float(receipt_ts), tz=timezone.utc)
        row = parse_kline_event(obj, self._symbol_map, receipt, stats=self.parse_stats)
        if row is not None:
            await self.writers["kline_1m"].write(row)

    async def on_mark(self, obj: Any, receipt_ts: float) -> None:
        receipt = datetime.fromtimestamp(float(receipt_ts), tz=timezone.utc)
        for sample in parse_mark_event(
            obj, self._symbol_map, receipt, stats=self.parse_stats
        ):
            if not candles_only(self._modes, sample.symbol, sample.time):
                self.mark_agg.observe(sample)

    async def on_liquidation(self, obj: Any, receipt_ts: float) -> None:
        receipt = datetime.fromtimestamp(float(receipt_ts), tz=timezone.utc)
        row = parse_liquidation_event(
            obj, self._symbol_map, receipt, stats=self.parse_stats
        )
        if row is not None and not candles_only(
            self._modes, row.symbol, floor_minute(row.time)
        ):
            await self.writers["liquidations"].write(row)

    async def refresh_collection_modes(self) -> bool:
        """Load collection_modes once a minute; keep last known modes on error."""
        try:
            rows = await _with_conn(
                self.pool,
                lambda c: c.fetch(MODES_QUERY),
                settings=self.settings,
                sleep=self._sleep,
            )
            self._modes = index_by_symbol([dict(r) for r in rows])
            return True
        except Exception as exc:
            self._record_error(
                f"collection_modes: {type(exc).__name__}: {str(exc)[:120]}"
            )
            log.warning(
                "binance_collection_modes_load_failed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return False

    async def _load_active_symbols(self) -> list[SymbolWindow]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT symbol, binance_symbol, onboard_at, first_seen_at, ratio_tier "
                "FROM bn_symbols WHERE status = 'active' ORDER BY symbol"
            )
        return [
            SymbolWindow(
                str(r["symbol"]),
                str(r["binance_symbol"]),
                r["onboard_at"],
                r["first_seen_at"],
                str(
                    r.get("ratio_tier", "slow")
                    if isinstance(r, dict)
                    else r["ratio_tier"]
                ),
            )
            for r in rows
        ]

    async def run_discovery_once(self, *, now: datetime | None = None) -> bool:
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        daily = False
        try:
            state = await load_collector_state(self.pool, DAILY_STATE_KEY)
            last_daily = state.get("date") if isinstance(state, dict) else None
            daily = should_run_daily(
                now_utc, last_daily if isinstance(last_daily, str) else None
            )
            await self._discovery_fn(
                self.pool,
                self.live_client,
                self.okx_source,
                now=now_utc,
                daily=daily,
                dry_run=False,
                fast_limit=self.settings.binance_ratio_fast_limit,
                hard_cap=self.settings.binance_ratio_fast_hard_cap,
            )
            if daily:
                await save_collector_state(
                    self.pool,
                    DAILY_STATE_KEY,
                    {"date": now_utc.date().isoformat(), "ran_at": now_utc.isoformat()},
                    now_utc,
                )
            windows = await self._load_active_symbols()
        except Exception as exc:
            self._record_error(f"discovery: {type(exc).__name__}: {str(exc)[:120]}")
            log.warning(
                "binance_discovery_tick_failed",
                daily=daily,
                error_type=type(exc).__name__,
            )
            return False
        if not windows:
            return False
        self._symbol_windows = windows
        self._symbol_map = {w.binance_symbol: w.symbol for w in windows}
        active_syms = set(self._symbol_map.values())
        self._quotes = {s: v for s, v in self._quotes.items() if s in active_syms}
        return True

    async def sync_universe(self, *, start: bool = False) -> None:
        bn_symbols = [w.binance_symbol for w in self._symbol_windows]
        if bn_symbols:
            await (
                self.feed_manager.start(bn_symbols)
                if start
                else self.feed_manager.replace_universe(bn_symbols)
            )

    async def flush_due_marks(self, *, now: datetime | None = None) -> int:
        rows = [
            row
            for row in self.mark_agg.flush_due(
                (now or self._wall_clock()).astimezone(timezone.utc)
            )
            if not candles_only(self._modes, row.symbol, row.time)
        ]
        for row in rows:
            await self.writers["mark_1m"].write(row)
        return len(rows)

    def _latest_error(
        self, feed_status: dict[str, Any]
    ) -> tuple[str | None, datetime | None]:
        candidates = [
            (_as_datetime(ts), str(err))
            for err, ts in (
                (self.last_error, self.last_error_at),
                (
                    self.refiller.last_error,
                    getattr(self.refiller, "last_error_at", None),
                ),
                (
                    self.funding_collector.last_error,
                    getattr(self.funding_collector, "last_error_at", None),
                ),
                (
                    self.oi_collector.last_error,
                    getattr(self.oi_collector, "last_error_at", None),
                ),
                (
                    self.ratio_collector.last_error,
                    getattr(self.ratio_collector, "last_error_at", None),
                ),
                (
                    self.book_collector.last_error,
                    getattr(self.book_collector, "last_error_at", None),
                ),
                (feed_status.get("last_error"), feed_status.get("last_error_at")),
            )
            if err
        ]
        for name, writer in self.writers.items():
            st, ts = writer.stats, _as_datetime(getattr(writer, "last_error_at", None))
            if st.dropped_failed > 0:
                extra = f" ({st.last_error})" if st.last_error else ""
                candidates.append(
                    (ts, f"{name}: dropped_failed={st.dropped_failed}{extra}")
                )
            elif st.last_error:
                candidates.append((ts, f"{name}: {st.last_error}"))
        if not candidates:
            return None, None
        epoch = datetime.fromtimestamp(0, tz=timezone.utc)
        err_at, err_msg = max(candidates, key=lambda p: p[0] or epoch)
        return err_msg, err_at

    def build_status(self) -> dict[str, Any]:
        feed_status = self.feed_manager.status()
        active_count = len(self._symbol_windows)
        now_min = floor_minute(self._wall_clock())
        obs_symbols = sorted(
            sym for sym in self._modes if candles_only(self._modes, sym, now_min)
        )
        flushed_min = self.mark_agg.last_flushed_minute
        if flushed_min is not None:
            expected_marks = sum(
                1
                for w in self._symbol_windows
                if not candles_only(self._modes, w.symbol, flushed_min)
            )
            mark_missing = max(0, expected_marks - self.mark_agg.last_flushed_count)
        else:
            mark_missing = 0

        def _ds(name: str, **extra: Any) -> dict[str, Any]:
            w, st = self.writers[name], self.writers[name].stats
            last_min = getattr(w, "last_minute", None)
            return {
                "last_closed_minute": last_min.isoformat() if last_min else None,
                "rows": st.written,
                "dropped": st.dropped_overflow,
                "dropped_failed": st.dropped_failed,
                **extra,
            }

        last_err, last_err_at = self._latest_error(feed_status)
        return {
            "owner": self.lease.owner,
            "owner_holder": self.lease.holder,
            "started_at": self.lease.identity["started_at"],
            "active_symbols": active_count,
            "observation_symbols": obs_symbols,
            "connections": feed_status.get("connections", {}),
            "liquidation_silence_warning": bool(
                feed_status.get("liquidation_silence_warning", False)
            ),
            "datasets": {
                "kline_1m": _ds(
                    "kline_1m",
                    conflicts=self.writers["kline_1m"].stats.conflicts,
                    missing_last_minute=self.refiller.last_minute_missing,
                    refill_requests=self.refiller.stats["requests"],
                    refill_rows=self.refiller.stats["rows"],
                    clamped=self.parse_stats["clamped"],
                ),
                "mark_1m": _ds(
                    "mark_1m",
                    missing_last_minute=mark_missing,
                    late_dropped=self.mark_agg.late_dropped,
                ),
                "liquidations": _ds("liquidations"),
                "funding": _ds(
                    "funding", refill_requests=self.funding_collector.stats["requests"]
                ),
                "open_interest": _ds(
                    "open_interest",
                    missing_last_round=self.oi_collector.missing_last_round,
                    skipped_rounds=self.oi_collector.stats["skipped_rounds"],
                    value_age_seconds=self.oi_collector.value_age_seconds,
                ),
                "ratios": _ds(
                    "ratios",
                    requests_last_round=self.ratio_collector.requests_last_round,
                    planned_last_round=getattr(
                        self.ratio_collector, "planned_last_round", 0
                    ),
                    hot_last_round=getattr(self.ratio_collector, "hot_last_round", 0),
                    capped_last_round=getattr(
                        self.ratio_collector, "capped_last_round", 0
                    ),
                    failed_last_round=self.ratio_collector.failed_last_round,
                    skipped_rounds=self.ratio_collector.stats["skipped_rounds"],
                    left_out=self.ratio_collector.left_out_last_round,
                    missing_current_mark=self.ratio_collector.missing_current_mark_last_round,
                ),
                "book": _ds(
                    "book",
                    missing_last_round=self.book_collector.missing_last_round,
                    skipped_rounds=self.book_collector.stats["skipped_rounds"],
                    skipped_weight=self.book_collector.stats["skipped_weight"],
                    late_dropped=self.book_collector.stats["late_dropped"],
                    invalid=self.book_collector.invalid_counts(),
                    uncovered_10bps_last_round=(
                        self.book_collector.uncovered_10bps_last_round
                    ),
                    deep_coins=self.book_collector.deep_coins,
                    round_seconds=self.book_collector.round_seconds,
                    weight_last_round=self.book_collector.weight_last_round,
                ),
            },
            "ignored_unknown": (
                self.parse_stats["ignored_unknown"]
                + self.funding_collector.stats["ignored_unknown"]
            ),
            "used_weight_1m": self.live_client.used_weight_1m,
            "quote_publish_errors": self.quote_publish_errors,
            "last_quote_publish_at": (
                self.last_quote_publish_at.isoformat()
                if self.last_quote_publish_at is not None
                else None
            ),
            "spot": (
                self.spot_collector.status()
                if self.spot_collector is not None
                else empty_spot_status()
            ),
            "last_error": last_err,
            "last_error_at": last_err_at.isoformat() if last_err_at else None,
        }

    @staticmethod
    def build_status_summary(status: dict[str, Any]) -> dict[str, Any]:
        """Compact per-minute log summary without volatile per-connection counters."""
        conns = status.get("connections") or {}
        open_conns = sum(1 for c in conns.values() if c.get("open"))
        datasets_in = status.get("datasets") or {}
        datasets_out: dict[str, dict[str, Any]] = {}
        for name, ds in datasets_in.items():
            entry: dict[str, Any] = {
                "last_minute": ds.get("last_closed_minute"),
                "dropped": ds.get("dropped", 0),
                "dropped_failed": ds.get("dropped_failed", 0),
            }
            if "missing_last_minute" in ds:
                entry["missing"] = ds["missing_last_minute"]
            if "missing_last_round" in ds:
                entry["missing"] = ds["missing_last_round"]
            if "refill_requests" in ds:
                entry["refill_requests"] = ds["refill_requests"]
            if "refill_rows" in ds:
                entry["refill_rows"] = ds["refill_rows"]
            if "requests_last_round" in ds:
                entry["requests"] = ds["requests_last_round"]
            if "planned_last_round" in ds:
                entry["planned"] = ds["planned_last_round"]
            if "hot_last_round" in ds:
                entry["hot"] = ds["hot_last_round"]
            if "capped_last_round" in ds:
                entry["capped"] = ds["capped_last_round"]
            if "failed_last_round" in ds:
                entry["failed"] = ds["failed_last_round"]
            if "skipped_rounds" in ds:
                entry["skipped"] = ds["skipped_rounds"]
            if "left_out" in ds:
                entry["left_out"] = ds["left_out"]
            if "missing_current_mark" in ds:
                entry["missing_mark"] = ds["missing_current_mark"]
            if "value_age_seconds" in ds:
                entry["age_p95"] = (ds["value_age_seconds"] or {}).get("p95")
            if "skipped_weight" in ds:
                entry["skipped_weight"] = ds["skipped_weight"]
                entry["late"] = ds.get("late_dropped", 0)
                entry["invalid"] = sum((ds.get("invalid") or {}).values())
                entry["uncovered_10"] = ds.get("uncovered_10bps_last_round", 0)
                entry["deep"] = ds.get("deep_coins", 0)
                entry["sec"] = ds.get("round_seconds", 0.0)
                entry["weight"] = ds.get("weight_last_round", 0)
            datasets_out[name] = entry
        spot = status.get("spot") or {}
        spot_conns = spot.get("connections") or {}
        spot_open = sum(1 for c in spot_conns.values() if c.get("open"))
        return {
            "connections": f"{open_conns}/{len(conns)}",
            "datasets": datasets_out,
            "used_weight_1m": status.get("used_weight_1m"),
            "spot": {
                "enabled": bool(spot.get("enabled", False)),
                "pairs": spot.get("pairs"),
                "connections": f"{spot_open}/{len(spot_conns)}",
                "last_minute": spot.get("last_closed_minute"),
                "refill_backlog": spot.get("refill_backlog", 0),
                "used_weight_1m": spot.get("used_weight_1m"),
                "last_error": spot.get("last_error"),
            },
            "last_error": status.get("last_error"),
        }

    async def publish_status_once(self) -> dict[str, Any]:
        status = self.build_status()
        try:
            async with asyncio.timeout(2):
                await self.redis.connection().set(
                    STATUS_KEY, json.dumps(status), ex=STATUS_TTL
                )
        except Exception:
            log.warning("binance_status_cache_failed", exc_info=True)
        now = self._clock()
        if (
            self._last_status_log is None
            or (now - self._last_status_log) >= STATUS_LOG_INTERVAL_SECONDS
        ):
            self._last_status_log = now
            log.info("binance_status", **self.build_status_summary(status))
        return status

    async def _discovery_loop(self) -> None:
        while True:
            await self._sleep(self.settings.binance_discovery_interval_seconds)
            if await self.run_discovery_once():
                await self.sync_universe(start=False)

    async def _mark_flush_loop(self) -> None:
        while True:
            await self._sleep(MARK_FLUSH_POLL_SECONDS)
            await self.flush_due_marks()

    async def _refill_minute_loop(self) -> None:
        while True:
            await self._sleep(seconds_until_minute_offset(self._wall_clock(), 10.0))
            now_utc = self._wall_clock().astimezone(timezone.utc)
            try:
                await self.refiller.refill_minute(
                    floor_minute(now_utc) - MINUTE, now=now_utc
                )
            except Exception as exc:
                self._record_error(f"refill_minute: {type(exc).__name__}")
                log.warning("binance_refill_minute_failed", exc_info=True)

    async def _refill_gap_loop(self) -> None:
        while True:
            try:
                await self.refiller.scan_and_refill_24h()
            except Exception as exc:
                self._record_error(f"refill_24h: {type(exc).__name__}")
                log.warning("binance_refill_24h_failed", exc_info=True)
            await self._sleep(GAP_SCAN_INTERVAL_SECONDS)

    async def _funding_loop(self) -> None:
        while True:
            try:
                await self.funding_collector.sync()
            except Exception as exc:
                self._record_error(f"funding: {type(exc).__name__}")
                log.warning("binance_funding_sync_failed", exc_info=True)
            await self._sleep(seconds_until_hour_offset(self._wall_clock(), 2))

    async def _oi_loop(self) -> None:
        while True:
            await self._sleep(
                seconds_until_minute_offset(self._wall_clock(), OI_OFFSET_SECONDS)
            )
            try:
                await self.oi_collector.poll_round()
            except Exception as exc:
                self._record_error(f"open_interest: {type(exc).__name__}")
                log.warning("binance_oi_round_failed", exc_info=True)

    async def _ratio_loop(self) -> None:
        while True:
            await self._sleep(
                seconds_until_5m_offset(self._wall_clock(), RATIO_OFFSET_SECONDS)
            )
            try:
                await self.ratio_collector.poll_round()
            except Exception as exc:
                self._record_error(f"ratios: {type(exc).__name__}")
                log.warning("binance_ratio_round_failed", exc_info=True)

    async def _book_loop(self) -> None:
        while True:
            await self._sleep(
                seconds_until_minute_offset(self._wall_clock(), BOOK_OFFSET_SECONDS)
            )
            try:
                await self.book_collector.poll_round()
            except Exception as exc:
                self._record_error(f"book: {type(exc).__name__}")
                log.warning("binance_book_round_failed", exc_info=True)

    async def publish_quotes_once(self) -> bool:
        if not self._quotes:
            return False
        published_at = self._wall_clock().astimezone(timezone.utc)
        payload = {
            "updated_at": published_at.isoformat(),
            "quotes": {sym: [px, ts] for sym, (px, ts) in self._quotes.items()},
        }
        try:
            async with asyncio.timeout(1):
                await self.redis.connection().set(
                    QUOTES_KEY, json.dumps(payload), ex=QUOTES_TTL
                )
            self.last_quote_publish_at = published_at
            return True
        except Exception:
            self.quote_publish_errors += 1
            now = self._clock()
            if (
                self._last_quote_warn is None
                or (now - self._last_quote_warn) >= QUOTES_WARN_INTERVAL_SECONDS
            ):
                self._last_quote_warn = now
                log.warning(
                    "binance_quotes_cache_failed",
                    errors=self.quote_publish_errors,
                    exc_info=True,
                )
            return False

    async def _quotes_loop(self) -> None:
        while True:
            await self._sleep(QUOTES_FLUSH_SECONDS)
            await self.publish_quotes_once()

    async def _heartbeat_loop(self) -> None:
        while True:
            feed_task = getattr(self.feed_manager, "task", None)
            if feed_task is not None and feed_task.done():
                if not feed_task.cancelled() and feed_task.exception() is not None:
                    raise feed_task.exception()
                raise RuntimeError("Binance FeedHandler task exited unexpectedly")
            await self.publish_status_once()
            await self._sleep(HEARTBEAT_SECONDS)

    async def _modes_loop(self) -> None:
        while True:
            await self._sleep(MODES_REFRESH_SECONDS)
            await self.refresh_collection_modes()

    async def _startup_sequence(self) -> None:
        await self.refresh_collection_modes()
        if not await self.run_discovery_once():
            windows = await self._load_active_symbols()
            if not windows:
                raise RuntimeError("No active symbols available in bn_symbols")
            self._symbol_windows = windows
            self._symbol_map = {w.binance_symbol: w.symbol for w in windows}
        await self.sync_universe(start=True)

    async def run(self, stop_event: asyncio.Event) -> None:
        if not await self.lease.acquire_or_wait(stop_event):
            log.info("binance_collector_stopped_before_lease")
            return
        writer_list = list(self.writers.values())
        try:
            async with asyncio.TaskGroup() as writer_tg:
                writer_tasks = [
                    t
                    for name, w in self.writers.items()
                    if (
                        t := w.start_writer(
                            writer_tg,
                            name=f"binance-writer-{name}",
                            owner=self,
                            shared=True,
                        )
                    )
                    is not None
                ]
                lease_task = asyncio.create_task(self.lease.run(), name="binance-lease")
                stop_task = asyncio.create_task(
                    stop_event.wait(), name="binance-shutdown"
                )
                startup_task = asyncio.create_task(
                    self._startup_sequence(), name="binance-startup"
                )
                tasks: list[asyncio.Task[Any]] = [lease_task, stop_task, startup_task]
                spot_stop = asyncio.Event()
                spot_task: asyncio.Task[Any] | None = None
                try:
                    done, _ = await asyncio.wait(
                        [*tasks, *writer_tasks], return_when=asyncio.FIRST_COMPLETED
                    )
                    if stop_task in done:
                        log.info("binance_collector_stopped_during_startup")
                        return
                    if startup_task not in done:
                        for task in done:
                            await task
                        raise RuntimeError("Binance startup aborted by lease or writer")
                    await startup_task
                    if self.spot_collector is not None:
                        # Isolated background task: NEVER placed in perp FIRST_COMPLETED
                        # so spot errors can never crash perp feeds or drop the lease.
                        spot_task = asyncio.create_task(
                            self.spot_collector.run(spot_stop), name="binance-spot"
                        )

                        def _log_spot_exit(t: asyncio.Task[Any]) -> None:
                            if t.cancelled():
                                return
                            exc = t.exception()
                            if exc is not None:
                                log.warning(
                                    "binance_spot_task_failed",
                                    error_type=type(exc).__name__,
                                    error=str(exc)[:200],
                                )

                        spot_task.add_done_callback(_log_spot_exit)
                    tasks = [
                        lease_task,
                        stop_task,
                        asyncio.create_task(
                            self._discovery_loop(), name="binance-discovery"
                        ),
                        asyncio.create_task(
                            self._mark_flush_loop(), name="binance-mark-flush"
                        ),
                        asyncio.create_task(
                            self._refill_minute_loop(), name="binance-refill-minute"
                        ),
                        asyncio.create_task(
                            self._refill_gap_loop(), name="binance-refill-24h"
                        ),
                        asyncio.create_task(
                            self._funding_loop(), name="binance-funding"
                        ),
                        asyncio.create_task(self._oi_loop(), name="binance-oi"),
                        asyncio.create_task(self._ratio_loop(), name="binance-ratios"),
                        asyncio.create_task(self._book_loop(), name="binance-book"),
                        asyncio.create_task(self._modes_loop(), name="binance-modes"),
                        asyncio.create_task(self._quotes_loop(), name="binance-quotes"),
                        asyncio.create_task(
                            self._heartbeat_loop(), name="binance-heartbeat"
                        ),
                    ]
                    done, _ = await asyncio.wait(
                        [*tasks, *writer_tasks], return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in done:
                        await task
                finally:
                    spot_stop.set()
                    if spot_task is not None and not spot_task.done():
                        _, spot_pending = await asyncio.wait([spot_task], timeout=15.0)
                        for pt in spot_pending:
                            pt.cancel()
                        await asyncio.gather(spot_task, return_exceptions=True)
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    try:
                        await self.feed_manager.stop()
                    finally:
                        await finish_writers(
                            [w for w in writer_list if w.release_owner()], deadline=10.0
                        )
                    log.info("binance_collector_stopped")
        except ExceptionGroup as eg:
            if len(eg.exceptions) == 1:
                raise eg.exceptions[0] from None
            raise


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    stop, loop = asyncio.Event(), asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    for sig in signals:
        loop.add_signal_handler(sig, stop.set)
    try:
        async with AsyncExitStack() as stack:
            pool = None
            async for attempt in io_retry(settings):
                with attempt:
                    pool = await asyncpg.create_pool(
                        settings.database_url.get_secret_value(),
                        min_size=settings.db_pool_min_size,
                        max_size=settings.db_pool_size,
                        command_timeout=settings.db_command_timeout,
                    )
            assert pool is not None
            stack.push_async_callback(pool.close)
            redis = RedisClient(settings)
            stack.push_async_callback(redis.close)
            await redis.connect()
            live_client, backfill_client, data_client, book_client = make_rest_clients(
                settings.binance_rest_url,
                backfill_rate_limit_ms=settings.binance_backfill_rate_limit_ms,
            )
            stack.push_async_callback(live_client.close)
            stack.push_async_callback(backfill_client.close)
            stack.push_async_callback(data_client.close)
            stack.push_async_callback(book_client.close)
            spot_live_client, spot_backfill_client = make_spot_rest_clients(
                settings.binance_spot_rest_url,
                backfill_rate_limit_ms=settings.binance_spot_backfill_rate_limit_ms,
            )
            stack.push_async_callback(spot_live_client.close)
            stack.push_async_callback(spot_backfill_client.close)
            spot_collector = SpotCollector(
                pool,
                backfill_client,
                spot_live_client,
                spot_backfill_client,
                per_connection_limit=settings.binance_spot_per_connection_limit,
                writer_queue_size=settings.binance_writer_queue_size,
                constituents_delay_seconds=(
                    settings.binance_spot_constituents_delay_seconds
                ),
            )
            okx_source = OkxPublicSource(settings.okx_rest_url)
            stack.push_async_callback(okx_source.close)
            collector = BinanceCollector(
                settings,
                pool,
                redis,
                live_client,
                backfill_client,
                okx_source,
                data_client=data_client,
                book_client=book_client,
                spot_collector=spot_collector,
            )
            stack.push_async_callback(collector.lease.close)
            await collector.run(stop)
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


def main() -> None:
    try:
        import uvloop

        asyncio.run(run(), loop_factory=uvloop.new_event_loop)
    except ImportError:
        asyncio.run(run())


if __name__ == "__main__":
    main()

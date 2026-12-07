"""Per-stream event quality and independent silence monitoring."""

import time
from collections import defaultdict
from datetime import datetime, timezone
from time import monotonic

import structlog

from backend.config.settings import Settings
from backend.storage.collection_modes import (
    active_symbols,
    candles_only,
    index_by_symbol,
    reference,
)
from backend.storage.models import MarketEvent, QualityLog, Trade
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient

log = structlog.get_logger(__name__)
QUIET_KINDS = (
    "orderbook",
    "funding",
    "open_interest",
    "liquidation",
    "mark_index",
)


class QualityMonitor:
    """Count all problems and throttle repeated latency/staleness incidents."""

    def __init__(
        self,
        settings: Settings,
        database: TimescaleClient,
        redis: RedisClient,
        *,
        key_prefix: str = "quality:",
        process: str | None = None,
    ):
        self.settings, self.database, self.redis = settings, database, redis
        self.key_prefix = key_prefix
        self.log = log.bind(process=process) if process else log
        self.collection_modes = []
        self.reference_now = set()
        self.candles_only_now = set()
        self.last_event: dict[tuple[str, str], float] = {}
        self.last_received: dict[tuple[str, str], float] = {}
        self.trade_ids: dict[str, int] = {}
        self.issue_limits: dict[tuple[str, str, str], tuple[float, int]] = {}
        self.stale_reported: set[tuple[str, str]] = set()
        self.metrics: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.next_cache_write = 0.0

    @property
    def collection_modes(self):
        return self._collection_modes

    @collection_modes.setter
    def collection_modes(self, rows):
        self._collection_modes = rows
        self._reference_intervals = index_by_symbol(rows)

    def set_collection_modes(self, rows, now, *, watch_trades=True):
        self.collection_modes = rows
        active = {
            symbol
            for symbol in self._reference_intervals
            if reference(self._reference_intervals, symbol, now)
        }
        for symbol in self.reference_now ^ active:
            key = "trade", symbol
            self.trade_ids.pop(symbol, None)
            self.last_event.pop(key, None)
            self.stale_reported.discard(key)
            if watch_trades and symbol not in active:
                self.last_received[key] = now.timestamp()
        candles = {
            row["symbol"] for row in active_symbols(rows, now, mode="candles_only")
        }
        # Drop silence for sources this mode does not collect. watch() re-arms
        # them on the way back; do not start a fresh silence clock here.
        for symbol in self.candles_only_now ^ candles:
            for kind in QUIET_KINDS:
                key = kind, symbol
                self.last_event.pop(key, None)
                self.stale_reported.discard(key)
                self.last_received.pop(key, None)
        self.reference_now = active
        self.candles_only_now = candles

    def watch(self, kind: str, symbol: str) -> None:
        """Monitor a source even before its first event."""
        self.last_received.setdefault((kind, symbol), time.time())

    def retain_symbols(self, symbols: set[str]) -> None:
        """Remove delisted symbols from the silence monitor."""
        self.last_received = {
            key: value for key, value in self.last_received.items() if key[1] in symbols
        }
        self.last_event = {
            key: value for key, value in self.last_event.items() if key[1] in symbols
        }
        self.trade_ids = {
            key: value for key, value in self.trade_ids.items() if key in symbols
        }
        self.stale_reported.intersection_update(self.last_received)
        self.issue_limits = {
            key: value for key, value in self.issue_limits.items() if key[1] in symbols
        }

    async def issue(
        self,
        kind: str,
        symbol: str,
        issue: str,
        details: dict,
    ) -> None:
        """Count every incident; rate-limit durable latency/staleness reports."""
        self.metrics[symbol][issue] += 1
        interval = self.settings.quality_issue_min_interval_seconds
        if (
            issue in ("latency", "staleness", "large_basis", "missing_index")
            and interval > 0
        ):
            key = kind, symbol, issue
            now = time.monotonic()
            previous = self.issue_limits.get(key)
            if previous is not None and now - previous[0] < interval:
                self.issue_limits[key] = previous[0], previous[1] + 1
                return
            if previous is not None and previous[1]:
                details = {**details, "suppressed": previous[1]}
            self.issue_limits[key] = now, 0
        self.log.warning(
            "data_quality",
            data_type=kind,
            symbol=symbol,
            issue_type=issue,
            details=details,
        )
        await self.database.submit(
            QualityLog(
                time=datetime.now(timezone.utc),
                data_type=kind,
                symbol=symbol,
                issue_type=issue,
                details=details,
            )
        )

    async def check(self, kind: str, event: MarketEvent) -> None:
        """Check latency, ordering, staleness and numeric trade-ID gaps."""
        symbol = event.symbol
        if kind == "trade" and reference(self._reference_intervals, symbol, event.time):
            return
        if kind != "candle" and candles_only(
            self._reference_intervals, symbol, event.time
        ):
            return
        key = kind, symbol
        source = getattr(event, "book_timestamp", None)
        ts = (source or event.time).timestamp()
        receipt = event.receipt_timestamp.timestamp()
        self.metrics[symbol]["received"] += 1
        latency = (receipt - ts) * 1000
        if latency > self.settings.trade_max_latency_ms or latency < -2000:
            await self.issue(kind, symbol, "latency", {"latency_ms": latency})
        previous = self.last_event.get(key)
        if (
            previous is not None
            and (previous - ts) * 1000 > self.settings.out_of_order_tolerance_ms
        ):
            await self.issue(
                kind,
                symbol,
                "out_of_order",
                {
                    "previous": previous,
                    "current": ts,
                },
            )
        if receipt - ts > self.settings.trade_stale_seconds:
            await self.issue(
                kind,
                symbol,
                "staleness",
                {
                    "age_seconds": receipt - ts,
                },
            )
        self.last_event[key] = max(ts, previous or ts)
        self.last_received[key] = max(receipt, self.last_received.get(key, 0))
        self.stale_reported.discard(key)
        if isinstance(event, Trade) and self.settings.trade_id_gap_detection:
            if event.trade_id.isdecimal():
                current = int(event.trade_id)
                last = self.trade_ids.get(symbol)
                first = current - event.trade_count + 1
                if last is not None and first > last + 1:
                    await self.issue(
                        kind,
                        symbol,
                        "gap",
                        {
                            "last_trade_id": last,
                            "current_trade_id": current,
                            "missing": first - last - 1,
                            "aggregate_count": event.trade_count,
                            "note": "ID discontinuity; not proof of lost trades",
                        },
                    )
                self.trade_ids[symbol] = max(current, last or current)

    async def check_silence(self, now: float | None = None) -> None:
        """Detect silent trade/book streams independently of callbacks.

        Funding/OI/liquidations are sparse by nature and are excluded from
        the trade no-message rule; their event latency is still checked.
        REST books use a 120-second silence threshold.
        """
        now = time.time() if now is None else now
        for (kind, symbol), last in list(self.last_received.items()):
            key = kind, symbol
            if kind == "trade" and reference(
                self._reference_intervals,
                symbol,
                datetime.fromtimestamp(now, timezone.utc),
            ):
                continue
            # The 60s lead is already in candles_only_now, so the last minute
            # before a candles_only interval does not raise a silence alert.
            if kind != "candle" and symbol in self.candles_only_now:
                continue
            if kind not in ("trade", "orderbook"):
                continue
            if (
                now - last
                > (
                    120
                    if kind == "orderbook" and self.settings.orderbook_rest_enabled
                    else self.settings.trade_stale_seconds
                )
                and key not in self.stale_reported
            ):
                await self.issue(
                    kind,
                    symbol,
                    "staleness",
                    {
                        "silence_seconds": now - last,
                    },
                )
                self.stale_reported.add(key)
        if not self.metrics:
            return
        tick = monotonic()
        if tick < self.next_cache_write:
            return
        self.next_cache_write = tick + self.settings.quality_cache_seconds
        try:
            await self.redis.set_quality_many(self.metrics.items(), self.key_prefix)
        except Exception as error:
            self.log.warning(
                "quality_cache_write_failed", error_type=type(error).__name__
            )

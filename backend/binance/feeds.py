"""Cryptofeed 3.0.5 Binance market feeds and overlap-swap universe manager."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timezone
from time import monotonic
from typing import Any

import structlog
from cryptofeed import FeedHandler
from cryptofeed.defines import CANDLES, FUNDING, LIQUIDATIONS, PERPETUAL
from cryptofeed.exchanges import BinanceFutures
from cryptofeed.symbols import Symbol, Symbols

log = structlog.get_logger(__name__)

STOP_TIMEOUT_SECONDS = 15.0
REPLACE_TIMEOUT_SECONDS = 30.0
READY_POLL_SECONDS = 0.2


class BinanceMarket(BinanceFutures):
    """BinanceFutures capped at 180 streams per connection."""

    per_connection_limit = 180


def binance_symbol_to_cryptofeed(binance_symbol: str) -> str:
    """Map a Binance USDT-M perpetual exchange symbol to cryptofeed notation."""
    if (
        not isinstance(binance_symbol, str)
        or not binance_symbol.endswith("USDT")
        or len(binance_symbol) <= 4
    ):
        raise ValueError(f"Expected USDT perpetual symbol, got {binance_symbol!r}")
    return Symbol(binance_symbol[:-4], "USDT", type=PERPETUAL).normalized


def seed_cryptofeed_symbols(binance_symbols: Sequence[str]) -> dict[str, str]:
    """Register USDT perpetuals in cryptofeed Symbols without network calls."""
    bn_to_cf = {
        s: binance_symbol_to_cryptofeed(s) for s in dict.fromkeys(binance_symbols)
    }
    if Symbols.populated(BinanceMarket.id):
        prev_norm, prev_info = Symbols.get(BinanceMarket.id)
        normalized = dict(prev_norm)
        info = {
            k: dict(v) if isinstance(v, Mapping) else v for k, v in prev_info.items()
        }
    else:
        normalized, info = {}, {}
    inst_type = dict(info.get("instrument_type") or {})
    tick_size = dict(info.get("tick_size") or {})
    for bn, cf in bn_to_cf.items():
        normalized[cf] = bn
        inst_type[cf] = PERPETUAL
        tick_size.setdefault(cf, "0.01")
    info["instrument_type"] = inst_type
    info["tick_size"] = tick_size
    Symbols.set(BinanceMarket.id, normalized, info)
    return bn_to_cf


class BinanceFeedManager:
    """Run klines, mark, and liquidations under one cryptofeed FeedHandler."""

    def __init__(
        self,
        on_kline: Callable[[Any, float], Awaitable[None]],
        on_mark: Callable[[Any, float], Awaitable[None]],
        on_liquidation: Callable[[Any, float], Awaitable[None]],
        *,
        per_connection_limit: int = 180,
        candle_closed_only: bool = True,
        liquidation_silence_warn_seconds: float = 1800.0,
        replace_timeout_seconds: float = REPLACE_TIMEOUT_SECONDS,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.candle_closed_only = bool(candle_closed_only)
        self._callbacks = (
            (
                "klines",
                CANDLES,
                on_kline,
                {
                    "candle_interval": "1m",
                    "candle_closed_only": self.candle_closed_only,
                    "timeout": 15,
                    "timeout_interval": 5,
                },
            ),
            ("mark", FUNDING, on_mark, {"timeout": 15, "timeout_interval": 5}),
            ("liquidations", LIQUIDATIONS, on_liquidation, {"timeout": 900}),
        )
        self.per_connection_limit = int(per_connection_limit)
        self.liquidation_silence_warn_seconds = float(liquidation_silence_warn_seconds)
        self.replace_timeout_seconds = float(replace_timeout_seconds)
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.handler: FeedHandler | None = None
        self.feeds: dict[str, Any] = {}
        self.task: asyncio.Task[Any] | None = None
        self._pending: tuple[FeedHandler, asyncio.Task[Any]] | None = None
        self._symbols: set[str] = set()
        self._started_wall_ts: float | None = None
        self._last_liquidation_ts: float | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _set_error(self, message: str) -> None:
        self.last_error = message
        self.last_error_at = self._wall_clock()

    def _wrap(
        self, group: str, callback: Callable[[Any, float], Awaitable[None]]
    ) -> Callable[[Any, float], Awaitable[None]]:
        async def _wrapped(obj: Any, receipt_ts: float) -> None:
            try:
                await callback(obj, receipt_ts)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._set_error(f"{group}: {type(exc).__name__}: {str(exc)[:120]}")
                log.warning(
                    "binance_feed_callback_failed",
                    group=group,
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )

        return _wrapped

    def _build_handler(
        self, ordered: list[str]
    ) -> tuple[FeedHandler, dict[str, Any], asyncio.Task[Any]]:
        syms = list(seed_cryptofeed_symbols(ordered).values())
        handler = FeedHandler(config={"log": {"disabled": True}})
        feeds: dict[str, BinanceMarket] = {}
        for group, channel, cb, opts in self._callbacks:
            feed = BinanceMarket(
                symbols=list(syms),
                channels=[channel],
                retries=-1,
                callbacks={channel: self._wrap(group, cb)},
                **opts,
            )
            if self.per_connection_limit != BinanceMarket.per_connection_limit:
                feed.per_connection_limit = self.per_connection_limit
            handler.add_feed(feed)
            feeds[group] = feed
        task = asyncio.create_task(
            handler.run_async(install_signal_handlers=False), name="binance-feeds"
        )
        return handler, feeds, task

    @staticmethod
    async def _stop_handler(handler: FeedHandler, task: asyncio.Task[Any]) -> None:
        if not task.done():
            handler.request_stop()
            if getattr(handler, "_stop_event", True) is None:
                await asyncio.sleep(0)
                handler.request_stop()
        _, pending = await asyncio.wait([task], timeout=STOP_TIMEOUT_SECONDS)
        for t in pending:
            t.cancel()
        await asyncio.gather(task, return_exceptions=True)

    @staticmethod
    def _all_open(feeds: Mapping[str, Any], task: asyncio.Task[Any]) -> bool:
        return not task.done() and all(
            bool(feed.connection_handlers)
            and all(bool(ch.conn.is_open) for ch in feed.connection_handlers)
            for feed in feeds.values()
        )

    async def start(self, binance_symbols: Sequence[str]) -> None:
        """Seed symbols and start one FeedHandler with the three feeds."""
        ordered = list(dict.fromkeys(binance_symbols))
        if not ordered:
            raise ValueError("binance_symbols must not be empty")
        if self.task is not None:
            await self.stop()

        handler, feeds, task = self._build_handler(ordered)
        self.handler, self.feeds, self.task = handler, feeds, task
        self._symbols = set(ordered)
        if self._started_wall_ts is None:
            self._started_wall_ts = self._wall_clock().timestamp()

        await asyncio.sleep(0)
        if task.done():
            task.result()
            raise RuntimeError("Binance FeedHandler exited during startup")
        log.info("binance_feeds_started", symbols=len(ordered))

    async def replace_universe(self, binance_symbols: Sequence[str]) -> bool:
        """Start replacement FeedHandler, wait until open (<=30s), swap, stop old."""
        ordered = list(dict.fromkeys(binance_symbols))
        if not ordered or (self.task is not None and set(ordered) == self._symbols):
            return False
        if self.task is None:
            await self.start(ordered)
            return True

        try:
            cand_handler, cand_feeds, cand_task = self._build_handler(ordered)
        except Exception as exc:
            self._set_error(f"replace_universe: {type(exc).__name__}: {str(exc)[:120]}")
            log.warning(
                "binance_universe_replace_failed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return False

        cand_pair = (cand_handler, cand_task)
        self._pending = cand_pair
        deadline = self._clock() + self.replace_timeout_seconds
        ready = False
        reason = "timeout"
        try:
            while self._pending is cand_pair:
                if cand_task.done():
                    exc = None if cand_task.cancelled() else cand_task.exception()
                    reason = (
                        f"{type(exc).__name__}: {str(exc)[:120]}"
                        if exc is not None
                        else "exited early"
                    )
                    break
                if self._all_open(cand_feeds, cand_task):
                    ready = True
                    break
                remaining = deadline - self._clock()
                if remaining <= 0:
                    break
                await self._sleep(min(READY_POLL_SECONDS, remaining))
            else:
                reason = "stopped"
        except asyncio.CancelledError:
            if self._pending is cand_pair:
                self._pending = None
            await self._stop_handler(cand_handler, cand_task)
            raise

        if not ready:
            if self._pending is cand_pair:
                self._pending = None
            if reason != "stopped":
                self._set_error(f"replace_universe: {reason}")
                log.warning(
                    "binance_universe_replace_failed",
                    reason=reason,
                    symbols=len(ordered),
                )
            await self._stop_handler(cand_handler, cand_task)
            return False

        self._latest_liquidation_ts()
        old_handler, old_task = self.handler, self.task
        old_pair = (
            (old_handler, old_task)
            if old_handler is not None and old_task is not None
            else None
        )
        self.handler, self.feeds, self.task = cand_handler, cand_feeds, cand_task
        self._symbols = set(ordered)
        self._pending = old_pair
        if old_pair is not None:
            await self._stop_handler(*old_pair)
        if self._pending is old_pair:
            self._pending = None
        log.info("binance_universe_replaced", symbols=len(ordered))
        return True

    async def stop(self) -> None:
        """Stop active FeedHandler and any in-flight replacement FeedHandler."""
        self._latest_liquidation_ts()
        pairs: list[tuple[FeedHandler, asyncio.Task[Any]]] = []
        if self.handler is not None and self.task is not None:
            pairs.append((self.handler, self.task))
        if self._pending is not None:
            pairs.append(self._pending)
        self.handler, self.feeds, self.task = None, {}, None
        self._symbols, self._pending = set(), None
        if pairs:
            await asyncio.gather(
                *(self._stop_handler(h, t) for h, t in pairs),
                return_exceptions=True,
            )

    def _latest_liquidation_ts(self) -> float | None:
        liq = self.feeds.get("liquidations")
        seen = [
            ch.conn.last_message
            for ch in (liq.connection_handlers if liq else ())
            if ch.conn.last_message is not None
        ]
        if self._last_liquidation_ts is not None:
            seen.append(self._last_liquidation_ts)
        self._last_liquidation_ts = max(seen) if seen else None
        return self._last_liquidation_ts

    def status(self) -> dict[str, Any]:
        """Expose cryptofeed connection fields and the 30 min liquidation warning."""
        connections = {
            f"{group}-{idx}": {
                "group": group,
                "open": bool(ch.conn.is_open),
                "received": ch.conn.received,
                "last_message": ch.conn.last_message,
            }
            for group, feed in self.feeds.items()
            for idx, ch in enumerate(feed.connection_handlers)
        }
        ref = self._latest_liquidation_ts() or self._started_wall_ts
        silence_warning = (
            self.task is not None
            and ref is not None
            and (self._wall_clock().timestamp() - ref)
            >= self.liquidation_silence_warn_seconds
        )
        return {
            "connections": connections,
            "liquidation_silence_warning": silence_warning,
            "last_error": self.last_error,
            "last_error_at": (
                self.last_error_at.isoformat() if self.last_error_at else None
            ),
        }

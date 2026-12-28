"""Isolated cryptofeed 3.0.5 Binance SPOT 1m closed-candle feed manager (S1)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timezone
from time import monotonic
from typing import Any

import structlog
from cryptofeed import FeedHandler
from cryptofeed.defines import CANDLES, SPOT
from cryptofeed.exchanges import Binance
from cryptofeed.symbols import Symbol, Symbols

log = structlog.get_logger(__name__)

STOP_TIMEOUT_SECONDS = 15.0
REPLACE_TIMEOUT_SECONDS = 30.0
READY_POLL_SECONDS = 0.2
# Closed-only 1m streams stay quiet for up to ~60s between minute boundaries.
SPOT_CANDLE_TIMEOUT_SECONDS = 120
SPOT_CANDLE_TIMEOUT_INTERVAL = 15


class BinanceSpotMarket(Binance):
    """Binance spot capped at 180 streams per connection."""

    per_connection_limit = 180


def spot_symbol_to_cryptofeed(spot_symbol: str) -> str:
    """Map a raw Binance USDT spot symbol (incl. non-ASCII) to cryptofeed notation."""
    if (
        not isinstance(spot_symbol, str)
        or not spot_symbol.endswith("USDT")
        or len(spot_symbol) <= 4
    ):
        raise ValueError(f"Expected USDT spot symbol, got {spot_symbol!r}")
    return Symbol(spot_symbol[:-4], "USDT", type=SPOT).normalized


def seed_spot_cryptofeed_symbols(spot_symbols: Sequence[str]) -> dict[str, str]:
    """Register USDT spot pairs in cryptofeed Symbols (BINANCE) with no network."""
    spot_to_cf = {
        s: spot_symbol_to_cryptofeed(s) for s in dict.fromkeys(spot_symbols)
    }
    if Symbols.populated(BinanceSpotMarket.id):
        prev_norm, prev_info = Symbols.get(BinanceSpotMarket.id)
        normalized = dict(prev_norm)
        info = {
            k: dict(v) if isinstance(v, Mapping) else v for k, v in prev_info.items()
        }
    else:
        normalized, info = {}, {}
    inst_type = dict(info.get("instrument_type") or {})
    tick_size = dict(info.get("tick_size") or {})
    for spot_sym, cf in spot_to_cf.items():
        normalized[cf] = spot_sym
        inst_type[cf] = SPOT
        tick_size.setdefault(cf, "0.01")
    info["instrument_type"] = inst_type
    info["tick_size"] = tick_size
    Symbols.set(BinanceSpotMarket.id, normalized, info)
    return spot_to_cf


class SpotFeedManager:
    """Own FeedHandler + task for Binance spot 1m closed candles only.

    Completely isolated from BinanceFeedManager: spot universe changes never
    reconnect perpetual streams, and callback/handler errors stay inside spot.
    """

    def __init__(
        self,
        on_kline: Callable[[Any, float], Awaitable[None]],
        *,
        per_connection_limit: int = 180,
        replace_timeout_seconds: float = REPLACE_TIMEOUT_SECONDS,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._on_kline = on_kline
        self.per_connection_limit = int(per_connection_limit)
        self.replace_timeout_seconds = float(replace_timeout_seconds)
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.handler: FeedHandler | None = None
        self.feed: Any = None
        self.task: asyncio.Task[Any] | None = None
        self._pending: tuple[FeedHandler, asyncio.Task[Any]] | None = None
        self._symbols: set[str] = set()
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _set_error(self, message: str) -> None:
        self.last_error = message
        self.last_error_at = self._wall_clock().astimezone(timezone.utc)

    def _wrap(
        self, callback: Callable[[Any, float], Awaitable[None]]
    ) -> Callable[[Any, float], Awaitable[None]]:
        async def _wrapped(obj: Any, receipt_ts: float) -> None:
            try:
                await callback(obj, receipt_ts)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._set_error(f"spot_klines: {type(exc).__name__}: {str(exc)[:120]}")
                log.warning(
                    "binance_spot_feed_callback_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )

        return _wrapped

    def _build_handler(
        self, ordered: list[str]
    ) -> tuple[FeedHandler, BinanceSpotMarket, asyncio.Task[Any]]:
        syms = list(seed_spot_cryptofeed_symbols(ordered).values())
        handler = FeedHandler(config={"log": {"disabled": True}})
        feed = BinanceSpotMarket(
            symbols=list(syms),
            channels=[CANDLES],
            retries=-1,
            callbacks={CANDLES: self._wrap(self._on_kline)},
            candle_interval="1m",
            candle_closed_only=True,
            timeout=SPOT_CANDLE_TIMEOUT_SECONDS,
            timeout_interval=SPOT_CANDLE_TIMEOUT_INTERVAL,
        )
        if self.per_connection_limit != BinanceSpotMarket.per_connection_limit:
            feed.per_connection_limit = self.per_connection_limit
        handler.add_feed(feed)
        task = asyncio.create_task(
            handler.run_async(install_signal_handlers=False),
            name="binance-spot-feeds",
        )
        return handler, feed, task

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
    def _all_open(feed: Any, task: asyncio.Task[Any]) -> bool:
        return (
            not task.done()
            and bool(feed.connection_handlers)
            and all(bool(ch.conn.is_open) for ch in feed.connection_handlers)
        )

    async def start(self, spot_symbols: Sequence[str]) -> None:
        """Seed spot symbols and start an isolated FeedHandler for 1m candles."""
        ordered = list(dict.fromkeys(spot_symbols))
        if not ordered:
            await self.stop()
            return
        if self.task is not None:
            await self.stop()

        handler, feed, task = self._build_handler(ordered)
        self.handler, self.feed, self.task = handler, feed, task
        self._symbols = set(ordered)

        await asyncio.sleep(0)
        if task.done():
            exc = None if task.cancelled() else task.exception()
            self.handler, self.feed, self.task = None, None, None
            self._symbols = set()
            if exc is not None:
                raise exc
            raise RuntimeError("Spot FeedHandler exited during startup")
        log.info("binance_spot_feeds_started", symbols=len(ordered))

    async def replace_universe(self, spot_symbols: Sequence[str]) -> bool:
        """Overlap-swap spot FeedHandler without touching perpetual feeds."""
        ordered = list(dict.fromkeys(spot_symbols))
        if not ordered:
            if self.task is not None:
                await self.stop()
                return True
            return False
        if (
            self.task is not None
            and not self.task.done()
            and set(ordered) == self._symbols
        ):
            return False
        if self.task is None or self.task.done():
            await self.start(ordered)
            return True

        try:
            cand_handler, cand_feed, cand_task = self._build_handler(ordered)
        except Exception as exc:
            self._set_error(
                f"spot_replace_universe: {type(exc).__name__}: {str(exc)[:120]}"
            )
            log.warning(
                "binance_spot_universe_replace_failed",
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
                if self._all_open(cand_feed, cand_task):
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
                self._set_error(f"spot_replace_universe: {reason}")
                log.warning(
                    "binance_spot_universe_replace_failed",
                    reason=reason,
                    symbols=len(ordered),
                )
            await self._stop_handler(cand_handler, cand_task)
            return False

        old_handler, old_task = self.handler, self.task
        old_pair = (
            (old_handler, old_task)
            if old_handler is not None and old_task is not None
            else None
        )
        self.handler, self.feed, self.task = cand_handler, cand_feed, cand_task
        self._symbols = set(ordered)
        self._pending = old_pair
        if old_pair is not None:
            await self._stop_handler(*old_pair)
        if self._pending is old_pair:
            self._pending = None
        log.info("binance_spot_universe_replaced", symbols=len(ordered))
        return True

    async def stop(self) -> None:
        """Stop active spot FeedHandler and any in-flight replacement."""
        pairs: list[tuple[FeedHandler, asyncio.Task[Any]]] = []
        if self.handler is not None and self.task is not None:
            pairs.append((self.handler, self.task))
        if self._pending is not None:
            pairs.append(self._pending)
        self.handler, self.feed, self.task = None, None, None
        self._symbols, self._pending = set(), None
        if pairs:
            await asyncio.gather(
                *(self._stop_handler(h, t) for h, t in pairs),
                return_exceptions=True,
            )

    def status(self) -> dict[str, Any]:
        """Expose spot cryptofeed connection status."""
        handlers = self.feed.connection_handlers if self.feed is not None else ()
        connections = {
            f"spot_klines-{idx}": {
                "group": "spot_klines",
                "open": bool(ch.conn.is_open),
                "received": ch.conn.received,
                "last_message": ch.conn.last_message,
            }
            for idx, ch in enumerate(handlers)
        }
        return {
            "symbols": len(self._symbols),
            "connections": connections,
            "last_error": self.last_error,
            "last_error_at": (
                self.last_error_at.isoformat() if self.last_error_at else None
            ),
        }

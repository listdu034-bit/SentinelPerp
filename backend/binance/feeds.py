"""Cryptofeed 3.0.5 Binance market feeds and stop-and-restart universe manager."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timezone
from typing import Any

import structlog
from cryptofeed import FeedHandler
from cryptofeed.defines import CANDLES, FUNDING, LIQUIDATIONS, PERPETUAL
from cryptofeed.exchanges import BinanceFutures
from cryptofeed.symbols import Symbol, Symbols

log = structlog.get_logger(__name__)

STOP_TIMEOUT_SECONDS = 15.0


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
    normalized = {cf: bn for bn, cf in bn_to_cf.items()}
    info = {
        "instrument_type": {cf: PERPETUAL for cf in normalized},
        "tick_size": {cf: "0.01" for cf in normalized},
    }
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
        liquidation_silence_warn_seconds: float = 1800.0,
        wall_clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._callbacks = (
            (
                "klines",
                CANDLES,
                on_kline,
                {
                    "candle_interval": "1m",
                    "candle_closed_only": True,
                    "timeout": 15,
                    "timeout_interval": 5,
                },
            ),
            ("mark", FUNDING, on_mark, {"timeout": 15, "timeout_interval": 5}),
            ("liquidations", LIQUIDATIONS, on_liquidation, {"timeout": 900}),
        )
        self.per_connection_limit = int(per_connection_limit)
        self.liquidation_silence_warn_seconds = float(liquidation_silence_warn_seconds)
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.handler: FeedHandler | None = None
        self.feeds: dict[str, Any] = {}
        self.task: asyncio.Task[Any] | None = None
        self._symbols: set[str] = set()
        self._started_wall_ts: float | None = None
        self._last_liquidation_ts: float | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _wrap(
        self, group: str, callback: Callable[[Any, float], Awaitable[None]]
    ) -> Callable[[Any, float], Awaitable[None]]:
        async def _wrapped(obj: Any, receipt_ts: float) -> None:
            try:
                await callback(obj, receipt_ts)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = f"{group}: {type(exc).__name__}: {str(exc)[:120]}"
                self.last_error_at = self._wall_clock()
                log.warning(
                    "binance_feed_callback_failed",
                    group=group,
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )

        return _wrapped

    async def start(self, binance_symbols: Sequence[str]) -> None:
        """Seed symbols and start one FeedHandler with the three feeds."""
        ordered = list(dict.fromkeys(binance_symbols))
        if not ordered:
            raise ValueError("binance_symbols must not be empty")
        if self.task is not None:
            await self.stop()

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
        await asyncio.sleep(0)
        if task.done():
            task.result()
            raise RuntimeError("Binance FeedHandler exited during startup")

        self.handler, self.feeds, self.task = handler, feeds, task
        self._symbols = set(ordered)
        if self._started_wall_ts is None:
            self._started_wall_ts = self._wall_clock().timestamp()
        log.info("binance_feeds_started", symbols=len(ordered))

    async def replace_universe(self, binance_symbols: Sequence[str]) -> bool:
        """Stop the current FeedHandler and start a new one on universe change."""
        ordered = list(dict.fromkeys(binance_symbols))
        if not ordered or (self.task is not None and set(ordered) == self._symbols):
            return False
        await self.stop()
        await self.start(ordered)
        return True

    async def stop(self) -> None:
        """Request stop on the active FeedHandler and await its task."""
        self._latest_liquidation_ts()
        handler, task = self.handler, self.task
        self.handler, self.feeds, self.task, self._symbols = None, {}, None, set()
        if handler is None or task is None:
            return
        if not task.done():
            handler.request_stop()
            if getattr(handler, "_stop_event", True) is None:
                await asyncio.sleep(0)
                handler.request_stop()
        _, pending = await asyncio.wait([task], timeout=STOP_TIMEOUT_SECONDS)
        for t in pending:
            t.cancel()
        await asyncio.gather(task, return_exceptions=True)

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

"""OKX feed adapter with normalization, quality, dedup and persistence."""

import asyncio
import hashlib
import json
from collections import deque
from contextlib import suppress
from datetime import datetime, timezone
from decimal import Decimal
from time import monotonic, time
from urllib.parse import urlsplit

import structlog
from cryptofeed.connection import WebsocketEndpoint
from cryptofeed.defines import (
    CANDLES,
    FUNDING,
    L2_BOOK,
    LIQUIDATIONS,
    OPEN_INTEREST,
    TRADES,
)
from cryptofeed.exchanges import OKX
from cryptofeed.types import Liquidation as FeedLiquidation
from pydantic import ValidationError

from backend.collector.book_runtime import BookPublisher, publish_symbols
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.diagnostics import LoopHealth
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.trade_dedup import TradeDedup
from backend.config.settings import Settings
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import active_symbols
from backend.storage.models import (
    Candle,
    FundingRate,
    Liquidation,
    MarketEvent,
    OpenInterest,
    OrderBookSnapshot,
    Trade,
    utc_timestamp,
)
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient
from backend.utils.logger import StatusLogThrottle

log = structlog.get_logger(__name__)
SWITCH_WARNING_SECONDS = 30
STALL_KEEPALIVE_SECONDS = 10.0
STALL_BURST_SECONDS = 2.0
LAG_CATCHUP_SECONDS = 2.0
FEED_EPISODE_IN_FLIGHT = 50
FEED_EPISODE_WRITE_TIMEOUT = 5
FEED_EPISODE_SHUTDOWN_TIMEOUT = 2
HANDLER_SLOW_LOG_SECONDS = 10.0
# Compact OKX JSON. A space after the colon is not the wire form.
_TS_TOKEN = '"ts":"'
_TS_DIGITS = 13
_TRADES_CHANNEL = '"channel":"trades"'
_INST_TOKEN = '"instId":"'
# These share the public socket and also carry "ts", with a different meaning.
_LAG_OTHER_CHANNELS = (L2_BOOK, FUNDING, OPEN_INTEREST, LIQUIDATIONS, CANDLES)


def _frame_channel(msg):
    """Channel name from a compact OKX frame. Only called after a slow handler."""
    if msg == "pong":
        return "pong"
    if not isinstance(msg, str):
        return None
    token = '"channel":"'
    start = msg.find(token)
    if start < 0:
        return None
    start += len(token)
    end = msg.find('"', start)
    if end <= start:
        return None
    return msg[start:end]


def _trade_lag_flags(connection):
    """Precompute once per subscribe. The frame path only reads the flags."""
    subscription = getattr(connection, "subscription", None) or {}
    tracks = TRADES in subscription
    mixed = tracks and any(channel in subscription for channel in _LAG_OTHER_CHANNELS)
    return tracks, mixed


def _frame_is_trades(msg):
    if not isinstance(msg, str):
        return False
    # The token already includes the closing quote, so trades-all does not match.
    return msg.find(_TRADES_CHANNEL) >= 0


def _trade_frame_lag(msg, received):
    """Last `"ts":"<ms>"` against the read time. None if the frame has no trade ts."""
    if received is None or not isinstance(msg, str):
        return None
    try:
        index = msg.rfind(_TS_TOKEN)
        if index < 0:
            return None
        start = index + len(_TS_TOKEN)
        end = start + _TS_DIGITS
        if end >= len(msg) or msg[end] != '"':
            return None
        # Last trade in the frame. A scan for the smallest ts would be the max lag.
        return received - int(msg[start:end]) / 1000
    except (TypeError, ValueError):
        return None


def _as_utc(seconds):
    """Episode clocks are Unix seconds. The table stores timestamptz."""
    return datetime.fromtimestamp(seconds, timezone.utc)


def _frame_inst_id(msg):
    index = msg.find(_INST_TOKEN)
    if index < 0:
        return None
    start = index + len(_INST_TOKEN)
    end = msg.find('"', start)
    if end <= start:
        return None
    return msg[start:end]


class LiquidationReplays:
    """In-memory WS liquidation filter. REST backfill does not call it."""

    def __init__(self, seconds, tolerance_seconds):
        self.seconds = seconds
        self.tolerance_seconds = tolerance_seconds
        self.high_water: dict[str, float] = {}
        self.total = 0
        self.recent: deque[float] = deque()

    def observe(self, symbol, event_time, receipt):
        previous = self.high_water.get(symbol)
        # Same timestamp, and reorder within the tolerance, are genuine prints.
        replay = event_time < receipt - self.seconds or (
            previous is not None and event_time < previous - self.tolerance_seconds
        )
        if not replay:
            if previous is None or event_time > previous:
                self.high_water[symbol] = event_time
            return False
        self.total += 1
        self.recent.append(receipt)
        return True

    def prune(self, symbols):
        self.high_water = {
            symbol: event_time
            for symbol, event_time in self.high_water.items()
            if symbol in symbols
        }

    def status(self, now=None):
        now = time() if now is None else now
        cutoff = now - 60
        while self.recent and self.recent[0] < cutoff:
            self.recent.popleft()
        return {"total": self.total, "last_minute": len(self.recent)}


class _FeedStall:
    """Per-connection probe and trade-lag counters. One object, updated in place."""

    __slots__ = (
        "subscribed_at",
        "probe_sent_at",
        "silence_origin",
        "last_ping_at",
        "stalled",
        "stall_started",
        "stalls_total",
        "max_stall_seconds",
        "last_stall_seconds",
        "last_stall_at",
        "probes_sent",
        "pong_timeouts",
        "stall_reconnects",
        "handler_slow_total",
        "handler_max_seconds",
        "next_slow_log_at",
        "burst_open",
        "burst_until",
        "burst_count",
        "burst_stall_seconds",
        "label",
        "channels",
        "tracks_trades",
        "trade_channel_check",
        "trade_lag_seconds",
        "trade_lag_max_seconds",
        "lag_episodes_total",
        "lag_active",
        "lag_started",
        "lag_max",
        "lag_frames",
        "lag_symbols",
        "lag_first_symbol",
        "lag_duration",
        "max_lag_episode_seconds",
        "last_lag_episode_at",
        "last_lag_episode_max_seconds",
        "lag_catchup",
        "lag_catchup_until",
        "lag_catchup_count",
    )

    def __init__(self):
        self.subscribed_at = 0.0
        self.probe_sent_at = 0.0
        self.silence_origin = 0.0
        self.last_ping_at = 0.0
        self.stalled = False
        self.stall_started = 0.0
        self.stalls_total = 0
        self.max_stall_seconds = 0.0
        self.last_stall_seconds = None
        self.last_stall_at = None
        self.probes_sent = 0
        self.pong_timeouts = 0
        self.stall_reconnects = 0
        self.handler_slow_total = 0
        self.handler_max_seconds = 0.0
        self.next_slow_log_at = 0.0
        self.burst_open = False
        self.burst_until = 0.0
        self.burst_count = 0
        self.burst_stall_seconds = 0.0
        self.label = ""
        self.channels = ()
        self.tracks_trades = False
        self.trade_channel_check = False
        self.trade_lag_seconds = None
        self.trade_lag_max_seconds = None
        self.lag_episodes_total = 0
        self.lag_active = False
        self.lag_started = 0.0
        self.lag_max = 0.0
        self.lag_frames = 0
        self.lag_symbols = None
        self.lag_first_symbol = None
        self.lag_duration = 0.0
        self.max_lag_episode_seconds = None
        self.last_lag_episode_at = None
        self.last_lag_episode_max_seconds = None
        self.lag_catchup = False
        self.lag_catchup_until = 0.0
        self.lag_catchup_count = 0


class PublicOKX(OKX):
    """Route candles to OKX business WS; bound subscriptions per connection.

    Cryptofeed 2.5.0 still routes candles to public. Liquidations use public
    WebSocket with a single low-rate REST catch-up owner.
    """

    # Defaults match Settings. configure_stall_detection overrides them.
    _stall_tick = 1.0
    _stall_probe = 5.0
    _stall_pong = 5.0
    _stall_action = "log"
    _handler_slow_limit = 1.0
    _lag_threshold = 5.0
    _lag_clear = 1.0
    _stall_process = "collector"
    _episode_sink = None

    # Cryptofeed otherwise leaves raw frame/message buffers unlimited, outside
    # the application admission semaphore. Apply TCP backpressure here too.
    websocket_endpoints = [
        WebsocketEndpoint(
            "wss://ws.okx.com/ws/v5/public",
            channel_filter=tuple(
                OKX.websocket_channels[c]
                for c in (
                    TRADES,
                    L2_BOOK,
                    FUNDING,
                    OPEN_INTEREST,
                    LIQUIDATIONS,
                )
            ),
            limit=100,
            options={"compression": None, "max_queue": 4, "max_size": 2**20},
        ),
        WebsocketEndpoint(
            "wss://ws.okx.com/ws/v5/business",
            channel_filter=(OKX.websocket_channels[CANDLES],),
            limit=100,
            options={"compression": None, "max_queue": 4, "max_size": 2**20},
        ),
    ]

    async def subscribe(self, connection) -> None:
        """Send only this connection's channels to its assigned endpoint."""
        can_start_feed = getattr(self, "can_start_feed", None)
        if can_start_feed is not None and not can_start_feed():
            raise RuntimeError("Trade shard lost its lease before subscribing")
        connection._funding_seen = set()
        if LIQUIDATIONS in self.subscription:
            owner = getattr(self, "_liquidation_task", None)
            if owner is None or owner.done():
                self._liquidation_task = asyncio.create_task(
                    self._liquidations(self.subscription[LIQUIDATIONS])
                )
        channels = [
            self.build_subscription(channel, pair)
            for channel, pairs in connection.subscription.items()
            if channel != LIQUIDATIONS
            for pair in pairs
        ]
        if (
            LIQUIDATIONS in connection.subscription
            and min(self.subscription[LIQUIDATIONS])
            in connection.subscription[LIQUIDATIONS]
        ):
            channels.append({"channel": "liquidation-orders", "instType": "SWAP"})
        if channels:
            await connection.write(json.dumps({"op": "subscribe", "args": channels}))
        owners = getattr(self, "_probe_tasks", None)
        if owners is None:
            owners = self._probe_tasks = {}
        previous = owners.pop(id(connection), None)
        if previous is not None:
            previous.cancel()
            await asyncio.gather(previous, return_exceptions=True)
        self._arm_stall(connection)
        owners[id(connection)] = asyncio.create_task(self._probe(connection))

    def configure_stall_detection(self, settings, process, episode_sink=None):
        self._stall_tick = settings.feed_stall_tick_seconds
        self._stall_probe = settings.feed_stall_probe_seconds
        self._stall_pong = settings.feed_stall_pong_seconds
        self._stall_action = settings.feed_stall_action
        self._handler_slow_limit = settings.feed_handler_slow_seconds
        self._lag_threshold = settings.feed_lag_threshold_seconds
        self._lag_clear = settings.feed_lag_clear_seconds
        self._stall_process = process
        self._episode_sink = episode_sink

    def _connection_label(self, connection):
        """Endpoint, index, first trade symbol and count. No query or secrets."""
        address = getattr(connection, "address", None) or ""
        cut = address.find("?")
        if cut >= 0:
            address = address[:cut]
        index = seen = 0
        matched = False
        for handler in getattr(self, "connection_handlers", ()):
            other = getattr(handler, "conn", None)
            if other is None:
                continue
            other_address = getattr(other, "address", None) or ""
            other_cut = other_address.find("?")
            if other_cut >= 0:
                other_address = other_address[:other_cut]
            if other_address != address:
                continue
            if other is connection:
                index = seen
                matched = True
                break
            seen += 1
        if not matched:
            index = seen
        subscription = getattr(connection, "subscription", None) or {}
        symbols = sorted(subscription.get(TRADES) or ())
        first = symbols[0] if symbols else "-"
        channels = tuple(sorted(subscription))
        return f"{address}#{index} {first}/{len(symbols)}", channels

    def _arm_stall(self, connection):
        state = getattr(connection, "_feed_stall", None)
        if state is None:
            state = connection._feed_stall = _FeedStall()
        else:
            if state.burst_open:
                self._finish_burst(connection, state)
            # A declared stall with no frame never opens a burst, so the
            # resubscribe used to clear it without an end log.
            if state.stalled:
                self._close_stall_on_resubscribe(state)
            # A new subscribe must not keep the previous episode open.
            self._abandon_lag(state)
        now = time()
        state.subscribed_at = now
        state.probe_sent_at = 0.0
        state.silence_origin = now
        state.last_ping_at = 0.0
        state.stalled = False
        state.label, state.channels = self._connection_label(connection)
        state.tracks_trades, state.trade_channel_check = _trade_lag_flags(connection)
        connection._feed_watch = 0
        return state

    def _set_watch(self, connection, state):
        connection._feed_watch = int(
            state.probe_sent_at != 0.0 or state.stalled or state.burst_open
        )

    async def _probe(self, connection):
        """One task per connection. Text ping, then require any frame back."""
        try:
            state = connection._feed_stall
            while getattr(connection, "is_open", True):
                await asyncio.sleep(self._stall_tick)
                if not getattr(connection, "is_open", True):
                    return
                if await self._probe_tick(connection, state):
                    return
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.warning("feed_keepalive_failed", error_type=type(error).__name__)
            with suppress(Exception):
                await connection.close()

    async def _probe_tick(self, connection, state):
        now = time()
        if state.burst_open and now >= state.burst_until:
            self._finish_burst(connection, state)
        if state.lag_catchup and now >= state.lag_catchup_until:
            self._finish_lag_catchup(state)
        probe_at = state.probe_sent_at
        if probe_at != 0.0:
            last = connection.last_message
            if (
                last is not None
                and last >= probe_at
                and last - probe_at <= self._stall_pong
            ):
                state.probe_sent_at = 0.0
                self._set_watch(connection, state)
            elif now - probe_at >= self._stall_pong:
                self._declare_stall(connection, state, now, probe_at)
                # read() may already have stored a late frame. End here so the
                # flag cannot stick after message_handler has returned.
                if last is not None and last >= probe_at:
                    self._end_stall(connection, state, last)
                elif self._stall_action == "reconnect":
                    return await self._reconnect_stall(connection, state)
        if not getattr(connection, "is_open", True):
            return True
        last = connection.last_message
        origin = state.subscribed_at if last is None else last
        silence = now - origin
        if (
            not state.stalled
            and state.probe_sent_at == 0.0
            and silence >= self._stall_probe
        ):
            await self._send_ping(connection, state, now, probe=True)
        elif silence >= STALL_KEEPALIVE_SECONDS and (
            state.last_ping_at == 0.0
            or now - state.last_ping_at >= STALL_KEEPALIVE_SECONDS
        ):
            await self._send_ping(connection, state, now, probe=False)
        # The library watcher ignores a connection that has never read a frame.
        if (
            connection.last_message is None
            and self.timeout > 0
            and now - state.subscribed_at > self.timeout
        ):
            await connection.close()
            return True
        return False

    async def _send_ping(self, connection, state, now, *, probe):
        if probe:
            # Snapshot the pre-probe frame. The next read() overwrites
            # last_message before message_handler can see the old value.
            state.silence_origin = (
                connection.last_message
                if connection.last_message is not None
                else state.subscribed_at
            )
            state.probe_sent_at = now
            state.probes_sent += 1
            connection._feed_watch = 1
        async with asyncio.timeout(5):
            await connection.write("ping")
        state.last_ping_at = time()

    def _declare_stall(self, connection, state, now, probe_at):
        if state.stalled:
            return
        state.stall_started = state.silence_origin
        state.stalled = True
        state.stalls_total += 1
        state.pong_timeouts += 1
        state.last_stall_at = now
        state.probe_sent_at = 0.0
        connection._feed_watch = 1
        log.warning(
            "feed_connection_stalled",
            process=self._stall_process,
            label=state.label,
            silence_seconds=now - state.stall_started,
            probe_age_seconds=now - probe_at,
            channels=list(state.channels),
        )

    async def _reconnect_stall(self, connection, state):
        state.stall_reconnects += 1
        log.warning(
            "feed_connection_stall_reconnect",
            process=self._stall_process,
            label=state.label,
        )
        try:
            await connection.close()
        except Exception as error:
            log.warning("feed_keepalive_failed", error_type=type(error).__name__)
        return True

    def _end_stall(self, connection, state, read_at):
        if not state.stalled:
            return
        seconds = read_at - state.stall_started
        state.stalled = False
        state.probe_sent_at = 0.0
        if seconds > state.max_stall_seconds:
            state.max_stall_seconds = seconds
        state.last_stall_seconds = seconds
        state.burst_open = True
        state.burst_until = read_at + STALL_BURST_SECONDS
        state.burst_count = 1
        state.burst_stall_seconds = seconds
        connection._feed_watch = 1

    def _finish_burst(self, connection, state):
        if not state.burst_open:
            return
        seconds = state.burst_stall_seconds
        burst = state.burst_count
        started = state.stall_started
        log.info(
            "feed_connection_stall_ended",
            process=self._stall_process,
            label=state.label,
            stall_seconds=seconds,
            burst_messages=burst,
        )
        state.burst_open = False
        self._set_watch(connection, state)
        self._emit_stall(state, started, started + seconds, seconds, burst, None)

    def _close_stall_on_resubscribe(self, state):
        """Record a stall that resubscribe would otherwise drop."""
        ended_at = time()
        seconds = ended_at - state.stall_started
        log.info(
            "feed_connection_stall_ended",
            process=self._stall_process,
            label=state.label,
            stall_seconds=seconds,
            burst_messages=None,
            reason="reconnect",
        )
        self._emit_stall(
            state, state.stall_started, ended_at, seconds, None, "reconnect"
        )

    def _on_feed_frame(self, connection, read_at):
        """Constant-cost probe clear, stall end and burst count."""
        if read_at is None:
            return
        state = connection._feed_stall
        if state.burst_open and read_at > state.burst_until:
            self._finish_burst(connection, state)
        if state.stalled:
            self._end_stall(connection, state, read_at)
            return
        if state.burst_open and read_at <= state.burst_until:
            state.burst_count += 1
        probe_at = state.probe_sent_at
        if probe_at == 0.0:
            return
        if read_at - probe_at <= self._stall_pong:
            state.probe_sent_at = 0.0
            self._set_watch(connection, state)
            return
        # The frame is the first proof the probe missed its deadline.
        self._declare_stall(connection, state, read_at, probe_at)
        self._end_stall(connection, state, read_at)

    def _on_trade_lag(self, connection, msg, timestamp):
        """Trade-frame lag. Steady path is one rfind, a slice and a compare."""
        state = getattr(connection, "_feed_stall", None)
        if state is None or not state.tracks_trades:
            return
        if state.trade_channel_check and not _frame_is_trades(msg):
            return
        lag = _trade_frame_lag(msg, timestamp)
        if lag is None:
            return
        state.trade_lag_seconds = lag
        seen = state.trade_lag_max_seconds
        if seen is None or lag > seen:
            state.trade_lag_max_seconds = lag
        if state.lag_catchup:
            if timestamp > state.lag_catchup_until:
                self._finish_lag_catchup(state)
            else:
                state.lag_catchup_count += 1
                if lag >= self._lag_threshold:
                    self._finish_lag_catchup(state)
        if state.lag_active:
            if lag < self._lag_clear:
                self._begin_lag_catchup(state, timestamp)
            else:
                self._note_lag_frame(state, lag, msg)
            return
        if lag >= self._lag_threshold:
            self._open_lag_episode(state, timestamp, lag, msg)

    def _open_lag_episode(self, state, read_at, lag, msg):
        symbol = _frame_inst_id(msg)
        state.lag_active = True
        state.lag_started = read_at
        state.lag_max = lag
        state.lag_frames = 1
        state.lag_symbols = [symbol] if symbol else []
        state.lag_first_symbol = symbol
        state.lag_episodes_total += 1
        state.last_lag_episode_at = read_at
        log.warning(
            "feed_connection_lagging",
            process=self._stall_process,
            label=state.label,
            lag_seconds=lag,
            symbol=symbol,
        )

    def _note_lag_frame(self, state, lag, msg):
        state.lag_frames += 1
        if lag > state.lag_max:
            state.lag_max = lag
        symbols = state.lag_symbols
        if symbols is None or len(symbols) >= 5:
            return
        symbol = _frame_inst_id(msg)
        if symbol and symbol not in symbols:
            symbols.append(symbol)

    def _remember_lag_episode(self, state, duration):
        if (
            state.max_lag_episode_seconds is None
            or duration > state.max_lag_episode_seconds
        ):
            state.max_lag_episode_seconds = duration
        state.last_lag_episode_max_seconds = state.lag_max

    def _begin_lag_catchup(self, state, read_at):
        state.lag_duration = read_at - state.lag_started
        self._remember_lag_episode(state, state.lag_duration)
        state.lag_active = False
        state.lag_catchup = True
        state.lag_catchup_until = read_at + LAG_CATCHUP_SECONDS
        state.lag_catchup_count = 0

    def _finish_lag_catchup(self, state):
        if not state.lag_catchup:
            return
        state.lag_catchup = False
        symbols = state.lag_symbols
        state.lag_symbols = None
        duration = state.lag_duration
        log.info(
            "feed_connection_lag_ended",
            process=self._stall_process,
            label=state.label,
            duration_seconds=duration,
            max_lag_seconds=state.lag_max,
            frames=state.lag_frames,
            symbols_sample=list(symbols or ()),
            catchup_frames=state.lag_catchup_count,
        )
        self._emit_lag(
            state,
            state.lag_started + duration,
            duration,
            state.lag_catchup_count,
            None,
            symbols,
        )

    def _abandon_lag(self, state):
        """Close an open episode on resubscribe. Do not keep its samples."""
        if state.lag_catchup:
            self._finish_lag_catchup(state)
        if not state.lag_active:
            return
        ended_at = time()
        duration = ended_at - state.lag_started
        self._remember_lag_episode(state, duration)
        symbols = state.lag_symbols
        state.lag_active = False
        state.lag_symbols = None
        log.info(
            "feed_connection_lag_ended",
            process=self._stall_process,
            label=state.label,
            duration_seconds=duration,
            max_lag_seconds=state.lag_max,
            frames=state.lag_frames,
            symbols_sample=list(symbols or ()),
            catchup_frames=0,
            reason="reconnect",
        )
        self._emit_lag(state, ended_at, duration, 0, "reconnect", symbols)

    def _emit_lag(self, state, ended_at, duration, catchup, reason, symbols):
        sink = self._episode_sink
        if sink is None:
            return
        sink(
            {
                "started_at": _as_utc(state.lag_started),
                "ended_at": _as_utc(ended_at),
                "kind": "lag",
                "process": self._stall_process,
                "label": state.label,
                "channels": list(state.channels),
                "duration_seconds": duration,
                "max_lag_seconds": state.lag_max,
                "frames": state.lag_frames,
                "catchup_frames": catchup,
                "symbols_sample": list(symbols or ()),
                "first_symbol": state.lag_first_symbol,
                "reason": reason,
            }
        )

    def _emit_stall(self, state, started, ended_at, duration, catchup, reason):
        sink = self._episode_sink
        if sink is None:
            return
        sink(
            {
                "started_at": _as_utc(started),
                "ended_at": _as_utc(ended_at),
                "kind": "stall",
                "process": self._stall_process,
                "label": state.label,
                "channels": list(state.channels),
                "duration_seconds": duration,
                "max_lag_seconds": None,
                "frames": None,
                "catchup_frames": catchup,
                "symbols_sample": None,
                "first_symbol": None,
                "reason": reason,
            }
        )

    def _record_handler_slow(self, connection, elapsed, msg):
        state = getattr(connection, "_feed_stall", None)
        if state is None:
            state = connection._feed_stall = _FeedStall()
            state.label, state.channels = self._connection_label(connection)
        state.handler_slow_total += 1
        if elapsed > state.handler_max_seconds:
            state.handler_max_seconds = elapsed
        now = monotonic()
        if now < state.next_slow_log_at:
            return
        state.next_slow_log_at = now + HANDLER_SLOW_LOG_SECONDS
        log.warning(
            "feed_handler_slow",
            process=self._stall_process,
            label=state.label,
            seconds=elapsed,
            channel=_frame_channel(msg),
        )

    def feed_connection_status(self):
        """One compact dict per armed connection. No history."""
        now = time()
        rows = []
        for handler in getattr(self, "connection_handlers", ()):
            connection = getattr(handler, "conn", None)
            state = (
                getattr(connection, "_feed_stall", None)
                if connection is not None
                else None
            )
            if state is None:
                continue
            last = getattr(connection, "last_message", None)
            origin = state.subscribed_at if last is None else last
            last_stall = state.last_stall_seconds
            max_stall = state.max_stall_seconds
            if state.stalled:
                running = now - state.stall_started
                if last_stall is None or running > last_stall:
                    last_stall = running
                if running > max_stall:
                    max_stall = running
            row = {
                "label": state.label,
                "last_message_age_seconds": now - origin,
                "stalled": state.stalled,
                "stalls_total": state.stalls_total,
                "max_stall_seconds": max_stall,
                "last_stall_seconds": last_stall,
                "last_stall_at": state.last_stall_at,
                "probes_sent": state.probes_sent,
                "pong_timeouts": state.pong_timeouts,
                "stall_reconnects": state.stall_reconnects,
                "handler_slow_total": state.handler_slow_total,
                "handler_max_seconds": state.handler_max_seconds,
            }
            row.update(self._lag_status(state, now))
            rows.append(row)
        return rows

    def _lag_status(self, state, now):
        """Trade-lag fields. Connections without trades report None or 0."""
        if not state.tracks_trades:
            return {
                "trade_lag_seconds": None,
                "trade_lag_max_seconds": None,
                "lag_episodes_total": 0,
                "lag_episode_active": None,
                "lag_episode_seconds": None,
                "max_lag_episode_seconds": None,
                "last_lag_episode_at": None,
                "last_lag_episode_max_seconds": None,
            }
        running = now - state.lag_started if state.lag_active else 0.0
        longest = state.max_lag_episode_seconds
        if state.lag_active and (longest is None or running > longest):
            longest = running
        return {
            "trade_lag_seconds": state.trade_lag_seconds,
            "trade_lag_max_seconds": state.trade_lag_max_seconds,
            "lag_episodes_total": state.lag_episodes_total,
            "lag_episode_active": state.lag_active,
            "lag_episode_seconds": running,
            "max_lag_episode_seconds": longest,
            "last_lag_episode_at": state.last_lag_episode_at,
            "last_lag_episode_max_seconds": state.last_lag_episode_max_seconds,
        }

    async def _emit_liquidations(self, data, receipt, backfill=False):
        allowed = set(self.subscription.get(LIQUIDATIONS, []))
        if not hasattr(self, "_rest_liquidation_watermarks"):
            self._rest_liquidation_watermarks = {}
        previous_watermarks = dict(self._rest_liquidation_watermarks)
        for row in data:
            symbol = row["instId"]
            if symbol not in allowed:
                continue
            watermark, identities = previous_watermarks.get(symbol, (0, set()))
            # Capture the previous sweep boundary; newest-first response ordering
            # must not suppress older entries in this same response.
            newest, current = self._rest_liquidation_watermarks.get(symbol, (0, set()))
            boundary = set(current)
            for entry in row.get("details", []):
                ts = int(entry["ts"])
                identity = (entry["side"], Decimal(entry["sz"]), Decimal(entry["bkPx"]))
                if backfill and (
                    ts < watermark or (ts == watermark and identity in identities)
                ):
                    continue
                event = FeedLiquidation(
                    self.id,
                    symbol,
                    entry["side"],
                    Decimal(entry["sz"]),
                    Decimal(entry["bkPx"]),
                    None,
                    "filled",
                    int(entry["ts"]) / 1000,
                    raw={"backfill": backfill},
                )
                await self.callback(LIQUIDATIONS, event, receipt)
                if backfill:
                    if ts > newest:
                        newest, boundary = ts, {identity}
                    elif ts == newest:
                        boundary.add(identity)
            if backfill:
                self._rest_liquidation_watermarks[symbol] = newest, boundary

    async def message_handler(self, msg, conn, timestamp):
        started = monotonic()
        try:
            if getattr(conn, "_feed_watch", 0):
                self._on_feed_frame(conn, timestamp)
            self._on_trade_lag(conn, msg, timestamp)
            if msg == "pong":
                return  # WSAsyncConn.read already advanced last_message.
            # A socket may already hold thousands of book frames. Awaiting its read
            # then completes synchronously: explicitly let Redis/timers run between
            # small CPU slices, without changing any book updates or subscriptions.
            now = monotonic()
            if now - getattr(self, "_last_cooperative_yield", 0) >= 0.005:
                self._last_cooperative_yield = now
                await asyncio.sleep(0)
            # Avoid decoding every hot-path trade/book message twice.
            if '"liquidation-orders"' in msg:
                payload = json.loads(msg)
                if (
                    payload.get("arg", {}).get("channel") == "liquidation-orders"
                    and "data" in payload
                ):
                    await self._emit_liquidations(payload["data"], timestamp)
                    return
            if '"funding-rate"' in msg:
                payload = json.loads(msg)
                if (
                    payload.get("arg", {}).get("channel") == "funding-rate"
                    and "data" in payload
                ):
                    # Initial subscriptions legitimately replay the latest observation.
                    # Track this on the connection so reconnects reset the boundary.
                    seen = getattr(conn, "_funding_seen", None)
                    if seen is None:
                        seen = conn._funding_seen = set()
                    for row in payload.get("data", []):
                        symbol = row["instId"]
                        row["_subscription_snapshot"] = symbol not in seen
                        seen.add(symbol)
                    await self._funding(payload, timestamp)
                    return
            await super().message_handler(msg, conn, timestamp)
        finally:
            elapsed = monotonic() - started
            if elapsed >= self._handler_slow_limit:
                self._record_handler_slow(conn, elapsed, msg)

    async def _liquidations(self, pairs: list) -> None:
        # Startup backfill, then catch-up. Only filled liquidations are executions.
        while True:
            for pair in pairs:
                try:
                    family = pair.removesuffix("-SWAP")
                    url = (
                        self.rest_endpoints[0]
                        .route("liquidations", sandbox=self.sandbox)
                        .format("SWAP", "filled", family)
                    )
                    rest = getattr(self, "collection_rest", None)
                    if rest is None:
                        data = json.loads(await self.http_conn.read(url))["data"]
                    else:
                        parts = urlsplit(url)
                        path = parts.path + ("?" + parts.query if parts.query else "")
                        data = await rest.get(path, 1)
                    await self._emit_liquidations(data, time(), backfill=True)
                except Exception:
                    log.exception("liquidation_poll_failed", symbol=pair)
                await asyncio.sleep(0.5)
            await asyncio.sleep(300)

    async def shutdown(self) -> None:
        probes = getattr(self, "_probe_tasks", {})
        for task in probes.values():
            task.cancel()
        await asyncio.gather(*probes.values(), return_exceptions=True)
        probes.clear()
        owner = getattr(self, "_liquidation_task", None)
        if owner is not None:
            owner.cancel()
            await asyncio.gather(owner, return_exceptions=True)
        await super().shutdown()


class CryptofeedWrapper:
    """Own feed lifecycle without taking over the application's event loop."""

    trade_only = False
    collects_trades = True
    can_start_feed = None
    trade_shard_pressure = None

    def __init__(
        self,
        settings: Settings,
        database: TimescaleClient,
        redis: RedisClient,
        dedup: DeduplicationEngine,
        quality: QualityMonitor,
        *,
        trade_only: bool = False,
        can_start_feed=None,
    ):
        self.settings, self.database, self.redis = settings, database, redis
        self.dedup, self.quality = dedup, quality
        self.trade_only = trade_only
        self.collects_trades = trade_only or settings.trade_process == "inline"
        self.can_start_feed = can_start_feed
        self.feed: PublicOKX | None = None
        self.symbols: set[str] = set()
        self.feed_tasks: set[asyncio.Task] = set()
        self.writes: set[asyncio.Task] = set()
        self._episode_writes: set[asyncio.Task] = set()
        self.feed_episodes_written = 0
        self.feed_episode_write_failures = 0
        self.feed_episodes_dropped = 0
        self.database.pending_writes = lambda: len(self.writes)
        self.slots = asyncio.Semaphore(settings.buffer_max_size)
        self.lock = asyncio.Lock()
        self.failure = asyncio.get_running_loop().create_future()
        self.last_message: dict[str, float] = {}
        self.liquidation_replays = LiquidationReplays(
            settings.liquidation_replay_seconds,
            settings.out_of_order_tolerance_ms / 1000,
        )
        self.book_publisher = BookPublisher(
            database, redis, quality, self.last_message, self.failure, self.writes
        )
        self.book_owner = None
        self.symbol_cache_lock = asyncio.Lock()
        self.last_snapshot: dict[str, float] = {}
        self.last_book_processed: dict[str, float] = {}
        self.closing = False
        self.trade_publish_tails = {}
        self.rest = None
        self.completeness = None
        self.diagnostics = LoopHealth()
        self.book_sampler = None
        self.mark_index_candles = None
        self.long_short = None
        self.discovery = None
        self.collection_modes = []
        self.modes_checked_at = float("-inf")
        self.reference_symbols = set()
        self.candles_only_symbols = set()
        self.subscribed_reference_symbols = set()
        self.subscribed_candles_only_symbols = set()
        self.mode_switched_at = None
        self.trade_dedup = None
        self.trade_consumer = None
        self.trade_shard_pressure = None
        if self.collects_trades and settings.trade_ingest_mode == "batch":
            self.trade_dedup = TradeDedup(settings.trade_recent_ids_per_symbol)
            self.database.pending_writes = self._pending_writes

    def _pending_writes(self):
        return (
            len(self.writes)
            + self.database.uncommitted_trade_rows
            + self.database.post_commit_queue_rows
        )

    async def _start_trade_batch(self, symbols):
        await self.trade_dedup.seed(
            self.database,
            symbols,
            self.settings.trade_dedup_seed_minutes,
            self.settings.trade_dedup_seed_timeout_seconds,
        )
        self.database.worker.add_done_callback(self._trade_writer_done)
        self.trade_consumer = asyncio.create_task(
            self._consume_committed_trades(), name="trade-post-commit"
        )

    def _trade_writer_done(self, worker):
        if worker.cancelled():
            error = RuntimeError("Database writer cancelled")
        else:
            error = worker.exception()
        if not self.failure.done() and (error is not None or not self.closing):
            self.failure.set_result(error or RuntimeError("Database writer stopped"))

    async def _consume_committed_trades(self):
        try:
            while True:
                batch = await self.database.committed_trades.get()
                if batch is None:
                    return
                rows, accepted = batch
                if self.completeness is not None:
                    for event in rows:
                        self.completeness.observe_trade(event)
                for event in rows:
                    await self.redis.set_latest("trade", event)
                self.trade_dedup.commit_batch(rows, accepted)
                self.dedup.counts["accepted"] += len(rows)
                self.database.post_commit_queue_rows -= len(rows)
        except BaseException as error:
            if not self.failure.done():
                self.failure.set_result(error)
            if isinstance(error, asyncio.CancelledError):
                raise

    def _build_feed(self, symbols: set[str]) -> PublicOKX:
        reference_symbols = set(self.reference_symbols)
        candles_only_symbols = set(getattr(self, "candles_only_symbols", ()))
        # Cryptofeed symbol lookup uses synchronous requests; call in a thread.
        mapping = PublicOKX.symbol_mapping(refresh=self.rest is None)
        inverse = {native: normalized for normalized, native in mapping.items()}
        normalized = [inverse[s] for s in sorted(symbols)]
        channels = [TRADES] if self.collects_trades else []
        if not self.trade_only:
            channels += [FUNDING, OPEN_INTEREST, LIQUIDATIONS, CANDLES]
            if not self.uses_rest_books:
                channels.append(L2_BOOK)
        callbacks = {
            TRADES: self.on_trade,
            L2_BOOK: self.on_book,
            FUNDING: self.on_funding,
            OPEN_INTEREST: self.on_open_interest,
            LIQUIDATIONS: self.on_liquidation,
            CANDLES: self.on_candle,
        }

        def members(channel):
            selected = []
            for native in normalized:
                symbol = mapping[native]
                # candles_only keeps the candle channel and drops every other one,
                # including the liquidation stream whose REST sweep follows it.
                if symbol in candles_only_symbols and channel != CANDLES:
                    continue
                if channel == TRADES and symbol in reference_symbols:
                    continue
                selected.append(native)
            return selected

        subscription = {
            channel: members(channel) for channel in channels if members(channel)
        }
        feed = PublicOKX(
            subscription=subscription,
            callbacks={channel: callbacks[channel] for channel in subscription},
            candle_interval="1m",
            candle_closed_only=True,
            max_depth=self.settings.orderbook_depth,
            timeout=self.settings.feed_timeout_seconds,
            retries=-1,
            config={"log": {"disabled": True}},
        )
        feed.collection_reference_symbols = reference_symbols
        feed.collection_candles_only_symbols = candles_only_symbols
        return feed

    async def setup_feeds(self, symbols: set[str] | None) -> None:
        """Cancel preparation safely; defer cancellation across the feed switch."""
        acquired = False
        try:
            try:
                async with asyncio.timeout(
                    self.settings.instrument_refresh_timeout_seconds
                ):
                    await self.lock.acquire()
                    acquired = True
                    if self.closing:
                        return
                    # A monitor rebuild uses the current set after taking the lock.
                    if symbols is None:
                        symbols = set(self.symbols)
                    feed = await self._prepare_feed(symbols)
            except Exception as error:
                log.exception(
                    "instrument_refresh_failed",
                    stage="prepare",
                    type=type(error).__name__,
                )
                raise
            switch = asyncio.create_task(self._switch_feed(feed, symbols))
            cancelled = False
            while True:
                try:
                    await asyncio.shield(switch)
                    break
                except asyncio.CancelledError:
                    if switch.cancelled():
                        raise
                    cancelled = True
            if cancelled:
                raise asyncio.CancelledError
        finally:
            if acquired:
                self.lock.release()

    async def refresh_collection_modes(self):
        async with self.database.transaction() as db:
            self.collection_modes = await db.fetch(MODES_QUERY)
        now = datetime.now(timezone.utc)
        if hasattr(self.quality, "set_collection_modes"):
            previous = (
                self.quality.reference_now if self.trade_dedup is not None else None
            )
            if self.collects_trades and not self.trade_only:
                self.quality.set_collection_modes(self.collection_modes, now)
            else:
                self.quality.set_collection_modes(
                    self.collection_modes, now, watch_trades=False
                )
            if previous is not None:
                for symbol in previous ^ self.quality.reference_now:
                    self.trade_dedup.forget(symbol)
        else:
            self.quality.collection_modes = self.collection_modes
        if self.completeness is not None:
            self.completeness.collection_modes = self.collection_modes
        self.modes_checked_at = monotonic()
        now = datetime.now(timezone.utc)
        # Stop early enough to unsubscribe before the first quiet minute.
        # Resume at valid_to, not 60 seconds early.
        active = active_symbols(self.collection_modes, now)
        next_reference = {row["symbol"] for row in active}
        next_candles = {
            row["symbol"] for row in active if row.get("mode") == "candles_only"
        }
        self.reference_symbols = next_reference
        self.candles_only_symbols = next_candles
        subscribed_candles = getattr(self, "subscribed_candles_only_symbols", set())
        changed_reference = next_reference != self.subscribed_reference_symbols
        changed_candles = next_candles != subscribed_candles
        # Trade shards only care that trades stay off. reference and candles_only
        # are the same trade set, so a mode flip does not rebuild that feed.
        if self.trade_only:
            if changed_candles and not changed_reference:
                self.subscribed_candles_only_symbols = next_candles
            return changed_reference
        if changed_candles or (changed_reference and self.collects_trades):
            return True
        if changed_reference:
            self.mode_switched_at = now.isoformat()
            self.subscribed_reference_symbols = next_reference
            self.subscribed_candles_only_symbols = next_candles
        return False

    async def poll_collection_modes(self):
        if await self.refresh_collection_modes():
            await self.setup_feeds(None)

    async def _prepare_feed(self, symbols):
        if monotonic() - self.modes_checked_at >= 30:
            await self.refresh_collection_modes()
        if self.trade_only and not (symbols - self.reference_symbols):
            return None
        if self.rest is not None:
            from cryptofeed.symbols import Symbols

            data = await self.rest.get("/api/v5/public/instruments?instType=SWAP", 1)
            mapping, info = PublicOKX._parse_symbol_data([{"data": data}])
            Symbols.set(PublicOKX.id, mapping, info)
        feed = await asyncio.to_thread(self._build_feed, symbols)
        feed.collection_rest = self.rest
        feed.can_start_feed = self.can_start_feed
        configure = getattr(feed, "configure_stall_detection", None)
        if configure is not None:
            configure(
                self.settings,
                self._stall_process_name(),
                episode_sink=self.submit_feed_episode,
            )
        return feed

    def _stall_process_name(self):
        if self.trade_only:
            index = self.settings.trade_shard_index
            return "trades" if index is None else f"trades-{index}"
        return "collector"

    async def _switch_feed(self, feed, symbols):
        async def warn_if_slow():
            await asyncio.sleep(SWITCH_WARNING_SECONDS)
            log.warning(
                "instrument_switch_slow", stage="switch", seconds=SWITCH_WARNING_SECONDS
            )

        warning = asyncio.create_task(warn_if_slow())
        try:
            await self._stop_feed()
            if feed is not None:
                if self.trade_dedup is not None and self.trade_consumer is None:
                    await self._start_trade_batch(symbols - self.reference_symbols)
                if self.can_start_feed is not None and not self.can_start_feed():
                    raise RuntimeError("Trade shard lost its lease before feed start")
                self.feed = feed
                before = asyncio.all_tasks()
                feed.start(asyncio.get_running_loop())
                self.feed_tasks = asyncio.all_tasks() - before
            self.symbols = set(symbols)
            self.liquidation_replays.prune(symbols)
            applied = set(
                getattr(feed, "collection_reference_symbols", self.reference_symbols)
            )
            applied_candles = set(
                getattr(
                    feed,
                    "collection_candles_only_symbols",
                    getattr(self, "candles_only_symbols", ()),
                )
            )
            subscribed_candles = getattr(self, "subscribed_candles_only_symbols", set())
            if (
                self.subscribed_reference_symbols != applied
                or subscribed_candles != applied_candles
            ):
                self.mode_switched_at = datetime.now(timezone.utc).isoformat()
                self.subscribed_reference_symbols = applied
                self.subscribed_candles_only_symbols = applied_candles
            self.last_snapshot = {
                key: value
                for key, value in self.last_snapshot.items()
                if key in symbols
            }
            self.last_book_processed = {
                key: value
                for key, value in self.last_book_processed.items()
                if key in symbols
            }
            watched = symbols - applied if self.trade_only else symbols
            self.quality.retain_symbols(watched)
            if self.trade_dedup is not None:
                self.trade_dedup.retain_symbols(symbols - applied)
            for symbol in watched:
                if self.collects_trades:
                    self.quality.watch("trade", symbol)
                if (
                    not self.trade_only
                    and symbol not in applied_candles
                    and self.settings.book_sampler_process == "inline"
                ):
                    self.quality.watch("orderbook", symbol)
            await self.publish_symbols()
            log.info("subscriptions_started", instruments=len(symbols))
        finally:
            warning.cancel()

    async def _stop_feed(self) -> None:
        if self.feed is None:
            return
        self.feed.stop()
        for task in self.feed_tasks:
            task.cancel()
        await asyncio.gather(*self.feed_tasks, return_exceptions=True)
        await self.feed.shutdown()
        self.feed_tasks.clear()
        self.feed = None

    @property
    def uses_rest_books(self):
        return (
            self.settings.orderbook_rest_enabled
            or self.settings.book_sampler_process == "separate"
        )

    async def publish_symbols(self):
        if self.trade_only:
            return
        async with self.symbol_cache_lock:
            await publish_symbols(
                self.redis, self.symbols, self.settings.redis_publish_timeout_seconds
            )

    def connection_status(self) -> dict:
        """Report actual public connections and last callback times."""
        handlers = self.feed.connection_handlers if self.feed else []
        status = {
            "event_loop": "uvloop"
            if type(asyncio.get_running_loop()).__module__ == "uvloop"
            else "asyncio",
            "loop_health": self.diagnostics.status(),
            "instruments": len(self.symbols),
            "trade_process": self.settings.trade_process,
            "discovery": self.discovery.status(self.symbols) if self.discovery else {},
            "open_connections": sum(bool(c.conn.is_open) for c in handlers),
            "connections": len(handlers),
            "last_message": dict(self.last_message),
            "liquidation_ws_replays": self.liquidation_replays.status(),
            "feed_connections": (
                self.feed.feed_connection_status()
                if self.feed is not None
                and hasattr(self.feed, "feed_connection_status")
                else []
            ),
            "pending_writes": len(self.writes),
            "write_backpressure": self.database.background_status()
            if hasattr(self.database, "background_status")
            else {},
            "source_rows_inserted": getattr(self.database, "inserted_rows", 0),
            "source_rows_duplicate": getattr(self.database, "duplicate_rows", 0),
            "feed_episodes_written": self.feed_episodes_written,
            "feed_episode_write_failures": self.feed_episode_write_failures,
            "feed_episodes_dropped": self.feed_episodes_dropped,
            "completeness": dict(self.completeness.counts) if self.completeness else {},
            "completeness_enabled": self.completeness.enabled_status()
            if self.completeness
            else {},
            "book_sampler_process": self.settings.book_sampler_process,
            "orderbook_source": (
                "rest-separate"
                if self.settings.book_sampler_process == "separate"
                else "rest"
                if self.uses_rest_books
                else "websocket"
            ),
            "book_rest": self.book_sampler.status() if self.book_sampler else {},
            "long_short": self.long_short.status() if self.long_short else {},
            "collection_modes": {
                "reference_symbols": sorted(self.subscribed_reference_symbols),
                "candles_only_symbols": sorted(
                    getattr(self, "subscribed_candles_only_symbols", ())
                ),
                "last_switch_time": self.mode_switched_at,
            },
            "mark_index_candles": self.mark_index_candles.status()
            if self.mark_index_candles
            else {},
            "rest": dict(self.rest.pacer.counts) if self.rest else {},
            "trade_ingest_mode": self.settings.trade_ingest_mode,
            "trade_publish_dropped": getattr(self.redis, "trade_publish_dropped", 0),
            "trade_publish_failures": getattr(self.redis, "trade_publish_failures", 0),
        }
        if self.settings.trade_process == "separate" and not self.trade_only:
            status["trade_shards"] = self.settings.trade_shards
            status["trade_shard_summary"] = (
                self.trade_shard_pressure.summary() if self.trade_shard_pressure else []
            )
        if self.book_owner is not None:
            status.update(
                owner=self.book_owner.owner, owner_holder=self.book_owner.holder
            )
        if self.trade_dedup is not None:
            status["pending_writes"] = self._pending_writes()
            status["dedup"] = self.dedup.statistics()
            status["trade_dedup"] = self.trade_dedup.status(
                self.database.post_commit_queue_rows
            )
        return status

    async def maintain_feed(self) -> None:
        """Refresh collection modes and rebuild unexpectedly stopped feeds."""
        if monotonic() - self.modes_checked_at >= 30:
            try:
                await self.poll_collection_modes()
            except Exception:
                log.exception("collection_modes_refresh_failed")
        if self.failure.done():
            raise self.failure.result()
        if self.feed_tasks and any(t.done() for t in self.feed_tasks):
            for task in self.feed_tasks:
                if task.done() and not task.cancelled():
                    error = task.exception()
                    if error:
                        log.error("feed_task_failed", error=str(error))
            try:
                await self.setup_feeds(None)
            except Exception:
                log.exception("feed_rebuild_failed")

    async def monitor(self) -> None:
        status_log = StatusLogThrottle()
        while True:
            await self.maintain_feed()
            self.diagnostics.snapshot_interval()
            await self.publish_symbols()
            try:
                async with asyncio.timeout(self.settings.redis_publish_timeout_seconds):
                    await self.redis.connection().set(
                        "collector:status", json.dumps(self.connection_status()), ex=120
                    )
            except Exception as error:
                log.warning(
                    "collector_status_cache_failed", error_type=type(error).__name__
                )
            status = self.connection_status()
            if self.trade_dedup is None:
                status["dedup"] = self.dedup.statistics()
            if status_log.should_log(status):
                log.info("collector_status", **status)
            await asyncio.sleep(self.settings.feed_reconnect_seconds)

    @staticmethod
    def native_symbol(symbol: str) -> str:
        """Map Cryptofeed perpetual notation to canonical OKX instrument ID."""
        if symbol.endswith("-PERP"):
            return symbol[:-5] + "-SWAP"
        return symbol

    def _common(self, obj, receipt: float, timestamp=None) -> dict:
        return {
            "time": utc_timestamp(obj.timestamp if timestamp is None else timestamp),
            "receipt_timestamp": utc_timestamp(receipt),
            "symbol": self.native_symbol(obj.symbol),
        }

    async def _persist(
        self,
        kind: str,
        event: MarketEvent,
        token: str,
        durability: asyncio.Future,
        previous=None,
        published=None,
    ) -> None:
        try:
            await asyncio.shield(durability)
            if kind == "trade" and self.completeness is not None:
                self.completeness.observe_trade(event)
            if previous is not None:
                await asyncio.shield(previous)
            await self.redis.set_latest(kind, event)
            if published is not None and not published.done():
                published.set_result(None)
            await self.dedup.commit(token)
        except BaseException as error:
            await self.dedup.rollback(token)
            if not self.failure.done():
                self.failure.set_result(error)
            log.exception("event_persistence_failed", kind=kind, symbol=event.symbol)

    async def _handle(
        self, kind: str, obj, receipt: float, make_event, *, skip_quality: bool = False
    ) -> None:
        symbol = self.native_symbol(obj.symbol)
        self.last_message[kind] = receipt
        try:
            event = make_event()
        except (ValidationError, ValueError, TypeError, AttributeError) as error:
            await self.quality.issue(
                kind,
                symbol,
                "validation",
                {
                    "error": str(error),
                },
            )
            return
        # Candle event time is its start, not its transmission time.
        checked = event
        if isinstance(event, Candle):
            checked = event.model_copy(
                update={
                    "time": utc_timestamp(obj.timestamp or receipt),
                }
            )
        if kind != "funding" and not (
            skip_quality
            or (
                isinstance(event, Liquidation)
                and (getattr(obj, "raw", None) or {}).get("backfill")
            )
        ):
            await self.quality.check(kind, checked)
        if kind == "trade" and self.trade_dedup is not None:
            self.dedup.counts["received"] += 1
            if not self.trade_dedup.admit(symbol, event.trade_id):
                self.dedup.counts["memory_hits"] += 1
                return
            await self.database.enqueue_trade(event)
            return
        if isinstance(event, Trade):
            identity = f"{symbol}:{event.trade_id}"
        elif isinstance(event, Candle):
            identity = f"{symbol}:{event.interval}:{event.time.isoformat()}"
        elif isinstance(event, Liquidation):
            identity = f"{symbol}:{event.liquidation_id}"
        else:
            payload = event.model_dump(mode="json", exclude={"receipt_timestamp"})
            identity = json.dumps(payload, sort_keys=True)
        await self.slots.acquire()
        previous = published = None
        if kind == "trade":
            previous = self.trade_publish_tails.get(symbol)
            published = asyncio.get_running_loop().create_future()
            self.trade_publish_tails[symbol] = published
        task = asyncio.create_task(
            self._admit(
                kind,
                event,
                identity,
                previous,
                published,
                (getattr(obj, "raw", None) or {}).get("_subscription_snapshot", False),
            )
        )
        self.writes.add(task)
        task.add_done_callback(self.writes.discard)

    async def _admit(
        self,
        kind,
        event,
        identity,
        previous=None,
        published=None,
        subscription_snapshot=False,
    ):
        token = None
        try:
            token = await self.dedup.reserve(kind, identity, event.time.timestamp())
            if token is None:
                return
            if kind == "funding" and not subscription_snapshot:
                await self.quality.check(kind, event)
            durability = await self.database.submit(event)
            await self._persist(kind, event, token, durability, previous, published)
        except BaseException as error:
            if token is not None:
                await self.dedup.rollback(token)
            if not self.failure.done():
                self.failure.set_result(error)
        finally:
            if previous is not None:
                await asyncio.shield(previous)
            if published is not None:
                if not published.done():
                    published.set_result(None)
                if self.trade_publish_tails.get(event.symbol) is published:
                    del self.trade_publish_tails[event.symbol]
            self.slots.release()

    async def on_trade(self, obj, receipt: float) -> None:
        """Normalize one executed trade."""
        if self.can_start_feed is not None and not self.can_start_feed():
            raise RuntimeError("Trade shard lost its lease before trade admission")
        await self._handle(
            "trade",
            obj,
            receipt,
            lambda: Trade(
                **self._common(obj, receipt),
                trade_id=str(obj.id) if obj.id is not None else "",
                trade_count=int((obj.raw or {}).get("count", 1)),
                price=obj.price,
                quantity=obj.amount,
                side=obj.side,
            ),
        )

    async def on_open_interest(self, obj, receipt: float) -> None:
        """Normalize outstanding contracts."""
        await self._handle(
            "open_interest",
            obj,
            receipt,
            lambda: OpenInterest(
                **self._common(obj, receipt),
                open_interest=obj.open_interest,
            ),
        )

    async def on_funding(self, obj, receipt: float) -> None:
        """Funding timestamp is settlement time, not observation time."""
        raw = obj.raw or {}
        observation = float(raw["ts"]) / 1000 if raw.get("ts") else receipt
        next_ts = raw.get("nextFundingTime") or raw.get("fundingTime")
        await self._handle(
            "funding",
            obj,
            receipt,
            lambda: FundingRate(
                **self._common(obj, receipt, observation),
                funding_rate=obj.rate,
                next_funding_time=(
                    utc_timestamp(float(next_ts) / 1000) if next_ts else None
                ),
            ),
        )

    def _ws_liquidation_replay(self, obj, receipt: float) -> bool:
        """Age and high-water decision for a socket print. Never mutates obj."""
        raw = getattr(obj, "raw", None) or {}
        if raw.get("backfill"):
            return False
        return self.liquidation_replays.observe(
            self.native_symbol(obj.symbol), float(obj.timestamp), receipt
        )

    async def on_liquidation(self, obj, receipt: float) -> None:
        """Use an exchange ID or a stable hash when OKX supplies none."""
        if self.symbols and self.native_symbol(obj.symbol) not in self.symbols:
            return
        replay = self._ws_liquidation_replay(obj, receipt)
        identity = (
            str(obj.id)
            if obj.id is not None
            else hashlib.sha256(
                f"{self.native_symbol(obj.symbol)}:{round(obj.timestamp * 1000)}:"
                f"{obj.side}:{Decimal(obj.quantity).normalize()}:"
                f"{Decimal(obj.price).normalize()}".encode()
            ).hexdigest()
        )
        await self._handle(
            "liquidation",
            obj,
            receipt,
            lambda: Liquidation(
                **self._common(obj, receipt),
                liquidation_id=identity,
                side=obj.side,
                quantity=obj.quantity,
                price=obj.price,
            ),
            skip_quality=replay,
        )

    async def on_candle(self, obj, receipt: float) -> None:
        """Persist only confirmed closed 1m candles, not mutable updates."""
        raw = obj.raw or {}
        rows = raw.get("data", [])
        if rows and (len(rows[0]) < 9 or str(rows[0][8]) != "1"):
            return
        if not rows and not getattr(obj, "closed", False):
            return
        await self._handle(
            "candle",
            obj,
            receipt,
            lambda: Candle(
                **self._common(obj, receipt, obj.start),
                interval=obj.interval,
                open=obj.open,
                high=obj.high,
                low=obj.low,
                close=obj.close,
                volume=obj.volume,
            ),
        )

    @property
    def book_slots(self):
        return self.book_publisher.book_slots

    @book_slots.setter
    def book_slots(self, slots):
        self.book_publisher.book_slots = slots

    async def publish_rest_book(self, event) -> None:
        await self.book_publisher.publish_rest_book(event)

    async def on_book(self, obj, receipt: float) -> None:
        """Monitor books at orderbook_live_seconds; persist historical snapshots."""
        symbol = self.native_symbol(obj.symbol)
        self.last_message["orderbook"] = receipt
        history_due = (
            symbol not in self.last_snapshot
            or receipt - self.last_snapshot[symbol]
            >= self.settings.orderbook_snapshot_seconds
        )
        if (
            not history_due
            and symbol in self.last_book_processed
            and receipt - self.last_book_processed[symbol]
            < self.settings.orderbook_live_seconds
        ):
            return
        try:
            depth = self.settings.orderbook_depth

            def levels(side, reverse):
                return sorted(
                    (
                        (Decimal(p), Decimal(q))
                        for p, q in side.to_dict().items()
                        if Decimal(q) > 0
                    ),
                    reverse=reverse,
                )[:depth]

            event = OrderBookSnapshot(
                **self._common(obj, receipt),
                bids=levels(obj.book.bids, True),
                asks=levels(obj.book.asks, False),
            )
        except (ValidationError, ValueError, TypeError, AttributeError) as error:
            await self.quality.issue(
                "orderbook",
                symbol,
                "validation",
                {
                    "error": str(error),
                },
            )
            return
        self.last_book_processed[symbol] = receipt
        # Monitor sampled live updates at orderbook_live_seconds between snapshots.
        if not history_due:
            await self.quality.check("orderbook", event)
            await self.redis.set_latest("orderbook", event)
            return
        await self._handle("orderbook", obj, receipt, lambda: event)
        self.last_snapshot[symbol] = receipt

    async def close(self) -> None:
        """Stop sources, then await all admitted persistence operations."""
        async with self.lock:
            self.closing = True
            await self._stop_feed()
        if self.book_sampler is not None:
            await self.book_sampler.close()
        await asyncio.gather(*self.writes)
        if self.trade_consumer is not None:
            try:
                await self.database.drain_trade_writer()
            finally:
                if not self.trade_consumer.done():
                    self.database.committed_trades.put_nowait(None)
                await self.trade_consumer
        await self._drain_episode_writes()
        if self.failure.done():
            raise self.failure.result()

    def submit_feed_episode(self, row):
        """Schedule one insert. Never block or raise into the feed."""
        try:
            if len(self._episode_writes) >= FEED_EPISODE_IN_FLIGHT:
                self.feed_episodes_dropped += 1
                return
            task = asyncio.create_task(self._write_feed_episode(row))
            self._episode_writes.add(task)
            task.add_done_callback(self._episode_writes.discard)
        except Exception as error:
            self._count_episode_failure(row, error)

    async def _write_feed_episode(self, row):
        try:
            async with asyncio.timeout(FEED_EPISODE_WRITE_TIMEOUT):
                await self.database.insert_feed_episode(row)
        except Exception as error:
            self._count_episode_failure(row, error)
            return
        self.feed_episodes_written += 1

    def _count_episode_failure(self, row, error):
        self.feed_episode_write_failures += 1
        kind = label = None
        if isinstance(row, dict):
            kind = row.get("kind")
            label = row.get("label")
        log.warning(
            "feed_episode_write_failed",
            kind=kind,
            label=label,
            error_type=type(error).__name__,
        )

    async def _drain_episode_writes(self):
        """Give in-flight inserts a short chance to finish. Do not wait longer."""
        pending = tuple(task for task in self._episode_writes if not task.done())
        if not pending:
            return
        _done, leftover = await asyncio.wait(
            pending, timeout=FEED_EPISODE_SHUTDOWN_TIMEOUT
        )
        for task in leftover:
            task.cancel()
        if leftover:
            await asyncio.gather(*leftover, return_exceptions=True)

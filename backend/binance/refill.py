"""Kline REST refill (last-10m + 24h gap scan) and settled funding pagination."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic
from types import SimpleNamespace
from typing import Any

import ccxt.async_support as ccxt
import structlog

from backend.binance.ingest import parse_funding_rate, parse_rest_kline
from backend.binance.rest import BinanceRestClient, RateLimited
from backend.storage.collection_modes import candles_only
from backend.utils.retry import io_retry

log = structlog.get_logger(__name__)

MINUTE = timedelta(minutes=1)
GAP_LOOKBACK = timedelta(hours=24)
MINUTE_REFILL_LOOKBACK_MINUTES = 10
FUNDING_PAGE_LIMIT = 1000
MAX_KLINE_RANGE_LIMIT = 1000
QUEUE_BACKPRESSURE_POLL_SECONDS = 0.5

_DEFAULT_RETRY = SimpleNamespace(write_retry_attempts=3, retry_max_seconds=2.0)

_COUNTS_SQL = (
    "SELECT k.symbol, count(*)::int AS n FROM bn_kline_1m k "
    "JOIN unnest($1::text[], $2::timestamptz[]) f(symbol, floor_at) "
    "ON k.symbol = f.symbol "
    "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3 "
    "GROUP BY k.symbol"
)
_TIMES_SQL = (
    "SELECT k.symbol, k.time FROM bn_kline_1m k "
    "JOIN unnest($1::text[], $2::timestamptz[]) f(symbol, floor_at) "
    "ON k.symbol = f.symbol "
    "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3"
)


@dataclass(frozen=True)
class SymbolWindow:
    """Active symbol metadata needed for gap floors, ratio tiers, and REST calls."""

    symbol: str
    binance_symbol: str
    onboard_at: datetime | None
    first_seen_at: datetime
    ratio_tier: str = "slow"


def ceil_minute(ts: datetime) -> datetime:
    utc = ts.astimezone(timezone.utc)
    floored = utc.replace(second=0, microsecond=0)
    return floored if utc == floored else floored + MINUTE


def floor_minute(ts: datetime) -> datetime:
    return ts.astimezone(timezone.utc).replace(second=0, microsecond=0)


def symbol_floor(
    onboard_at: datetime | None, first_seen_at: datetime, lookback_start: datetime
) -> datetime:
    """Earliest closed minute eligible for gap refill (never before onboarding)."""
    origin = (
        ceil_minute(onboard_at)
        if onboard_at is not None
        else floor_minute(first_seen_at)
    )
    return max(floor_minute(lookback_start), origin)


def group_missing_minutes(
    missing: Sequence[datetime], *, max_limit: int = MAX_KLINE_RANGE_LIMIT
) -> list[tuple[datetime, datetime, int]]:
    """Group missing minutes into contiguous runs (<= max_limit), newest first."""
    if max_limit <= 0:
        raise ValueError("max_limit must be positive")
    if not missing:
        return []
    ordered = sorted({floor_minute(m) for m in missing})
    runs: list[tuple[datetime, datetime]] = []
    start, end = ordered[0], ordered[0] + MINUTE
    for minute in ordered[1:]:
        if minute == end and (end - start) // MINUTE < max_limit:
            end = minute + MINUTE
        else:
            runs.append((start, end))
            start, end = minute, minute + MINUTE
    runs.append((start, end))
    return [
        (s, e, (e - s) // MINUTE)
        for s, e in sorted(runs, key=lambda p: p[1], reverse=True)
    ]


async def _with_conn(
    pool: Any,
    fn: Callable[[Any], Awaitable[Any]],
    *,
    settings: Any = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> Any:
    retrying = io_retry(settings or _DEFAULT_RETRY)
    if sleep is not None:
        retrying.sleep = sleep
    async for attempt in retrying:
        with attempt:
            async with pool.acquire() as conn:
                return await fn(conn)


async def load_collector_state(
    pool: Any,
    key: str,
    *,
    settings: Any = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> dict[str, Any] | None:
    raw = await _with_conn(
        pool,
        lambda c: c.fetchval(
            "SELECT value FROM bn_collector_state WHERE key = $1", key
        ),
        settings=settings,
        sleep=sleep,
    )
    if raw is None:
        return None
    return json.loads(raw) if isinstance(raw, str) else dict(raw)


async def save_collector_state(
    pool: Any,
    key: str,
    value: Mapping[str, Any],
    now: datetime,
    *,
    settings: Any = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    payload = json.dumps(dict(value))
    updated_at = now.astimezone(timezone.utc)
    await _with_conn(
        pool,
        lambda c: c.execute(
            "INSERT INTO bn_collector_state (key, value, updated_at) "
            "VALUES ($1, $2::jsonb, $3) ON CONFLICT (key) DO UPDATE SET "
            "value = EXCLUDED.value, updated_at = EXCLUDED.updated_at",
            key,
            payload,
            updated_at,
        ),
        settings=settings,
        sleep=sleep,
    )


def _parse_pos_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        n = int(value)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


async def _wait_latch(
    client: BinanceRestClient,
    clock: Callable[[], float],
    sleep: Callable[[float], Awaitable[None]],
    stats: Counter[str],
) -> None:
    while clock() < client.latched_until:
        stats["latch_stops"] += 1
        await sleep(max(0.0, client.latched_until - clock()))


async def wait_writer_headroom(
    writer: Any,
    sleep: Callable[[float], Awaitable[None]],
    stats: Counter[str],
    *,
    poll_seconds: float = QUEUE_BACKPRESSURE_POLL_SECONDS,
    deadline: float | None = None,
    clock: Callable[[], float] = monotonic,
) -> bool:
    """Wait while writer queue exceeds half max_depth; return False if deadline hit."""
    max_depth = getattr(writer, "max_depth", 0)
    if max_depth <= 0:
        return deadline is None or clock() < deadline
    half = max_depth // 2
    while writer.stats.qsize > half:
        if deadline is not None:
            remaining = deadline - clock()
            if remaining <= 0:
                return False
            wait = min(poll_seconds, remaining)
        else:
            wait = poll_seconds
        stats["queue_waits"] += 1
        await sleep(wait)
    return deadline is None or clock() < deadline


class KlineRefiller:
    """Last-10m minute refill (live client) and 24h gap scanner (backfill client)."""

    def __init__(
        self,
        pool: Any,
        live_client: BinanceRestClient,
        backfill_client: BinanceRestClient,
        kline_writer: Any,
        symbols_provider: Callable[[], Sequence[SymbolWindow]],
        *,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.pool = pool
        self.live_client = live_client
        self.backfill_client = backfill_client
        self.kline_writer = kline_writer
        self.symbols_provider = symbols_provider
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.stats: Counter[str] = Counter()
        self.last_minute_missing: int = 0
        self.last_minute_checked: datetime | None = None
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime | None) -> None:
        self.last_error = str(exc)
        self.last_error_at = (when or self._wall_clock()).astimezone(timezone.utc)

    async def _find_missing_ranges(
        self, window_start: datetime, end: datetime
    ) -> tuple[
        list[tuple[datetime, datetime, int, SymbolWindow]], dict[str, set[datetime]]
    ]:
        floors: dict[str, datetime] = {}
        expected: dict[str, int] = {}
        windows: dict[str, SymbolWindow] = {}
        for w in self.symbols_provider():
            fl = symbol_floor(w.onboard_at, w.first_seen_at, window_start)
            if fl < end:
                floors[w.symbol] = fl
                expected[w.symbol] = (end - fl) // MINUTE
                windows[w.symbol] = w
        if not floors:
            return [], {}

        symbols = sorted(floors)

        async def _query(conn: Any) -> tuple[list[str], list[Any]]:
            counts = await conn.fetch(
                _COUNTS_SQL,
                symbols,
                [floors[s] for s in symbols],
                end,
                min(floors[s] for s in symbols),
            )
            have_n = {str(r["symbol"]): int(r["n"]) for r in counts}
            short = [s for s in symbols if have_n.get(s, 0) < expected[s]]
            if not short:
                return [], []
            rows = await conn.fetch(
                _TIMES_SQL,
                short,
                [floors[s] for s in short],
                end,
                min(floors[s] for s in short),
            )
            return short, rows

        short_syms, present_rows = await _with_conn(
            self.pool, _query, sleep=self._sleep
        )
        if not short_syms:
            return [], {}

        present: dict[str, set[datetime]] = {s: set() for s in short_syms}
        for row in present_rows:
            sym = str(row["symbol"])
            if sym in present:
                present[sym].add(floor_minute(row["time"]))

        ranges: list[tuple[datetime, datetime, int, SymbolWindow]] = []
        for sym in short_syms:
            fl, have = floors[sym], present[sym]
            missing = [
                fl + i * MINUTE
                for i in range(expected[sym])
                if (fl + i * MINUTE) not in have
            ]
            for s, e, limit in group_missing_minutes(missing):
                ranges.append((s, e, limit, windows[sym]))
        ranges.sort(key=lambda item: (-item[1].timestamp(), item[3].symbol))
        return ranges, present

    async def _fetch_range(
        self,
        client: BinanceRestClient,
        window: SymbolWindow,
        start: datetime,
        end: datetime,
        limit: int,
        now_ms: int,
        receipt: datetime | None,
        *,
        backpressure: bool = False,
    ) -> int:
        if backpressure:
            await wait_writer_headroom(self.kline_writer, self._sleep, self.stats)
        rows = await client.klines(
            window.binance_symbol,
            interval="1m",
            start_time=int(start.timestamp() * 1000),
            end_time=int(end.timestamp() * 1000) - 1,
            limit=limit,
        )
        self.stats["requests"] += 1
        if not isinstance(rows, list):
            return 0
        receipt_ts = receipt if receipt is not None else self._wall_clock()
        count = 0
        for raw in rows:
            item = parse_rest_kline(
                raw, window.symbol, receipt_ts, now_ms=now_ms, stats=self.stats
            )
            if item is not None and start <= item.time < end:
                await self.kline_writer.write(item)
                count += 1
        self.stats["rows"] += count
        return count

    async def refill_minute(
        self, minute: datetime, *, now: datetime | None = None
    ) -> int:
        """Refill active coins missing bars in [minute - 9m, minute] via live_client."""
        minute = floor_minute(minute)
        end = minute + MINUTE
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        now_ms = int(now_utc.timestamp() * 1000)
        receipt = now_utc if now is not None else None

        ranges, present = await self._find_missing_ranges(
            end - timedelta(minutes=MINUTE_REFILL_LOOKBACK_MINUTES), end
        )
        self.last_minute_checked = minute
        self.last_minute_missing = sum(1 for ts in present.values() if minute not in ts)

        filled = 0
        for s, e, limit, window in ranges:
            if self._clock() < self.live_client.latched_until:
                self.stats["latch_stops"] += 1
                break
            try:
                filled += await self._fetch_range(
                    self.live_client, window, s, e, limit, now_ms, receipt
                )
            except RateLimited as exc:
                self.stats["latch_stops"] += 1
                self._record_error(exc, receipt)
                break
            except ccxt.BaseError as exc:
                self.stats["failures"] += 1
                self._record_error(exc, receipt)
        return filled

    async def scan_and_refill_24h(self, *, now: datetime | None = None) -> int:
        """Scan [now - 24h, floor_minute(now)) newest-first via backfill_client."""
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        end = floor_minute(now_utc)
        now_ms = int(now_utc.timestamp() * 1000)
        receipt = now_utc if now is not None else None

        pending, _ = await self._find_missing_ranges(end - GAP_LOOKBACK, end)
        filled = 0
        for _ in range(2):
            if not pending:
                break
            failed: list[tuple[datetime, datetime, int, SymbolWindow]] = []
            for s, e, limit, window in pending:
                while True:
                    await _wait_latch(
                        self.backfill_client, self._clock, self._sleep, self.stats
                    )
                    try:
                        filled += await self._fetch_range(
                            self.backfill_client,
                            window,
                            s,
                            e,
                            limit,
                            now_ms,
                            receipt,
                            backpressure=True,
                        )
                        break
                    except RateLimited as exc:
                        self.stats["latch_stops"] += 1
                        self._record_error(exc, receipt)
                        await self._sleep(max(0.0, exc.until - self._clock()))
                    except ccxt.BaseError as exc:
                        self.stats["failures"] += 1
                        self._record_error(exc, receipt)
                        failed.append((s, e, limit, window))
                        break
            pending = failed

        for s, e, limit, window in pending:
            self.stats["skipped_ranges"] += 1
            log.warning(
                "binance_kline_refill_range_skipped",
                symbol=window.symbol,
                binance_symbol=window.binance_symbol,
                start=s.isoformat(),
                end=e.isoformat(),
                limit=limit,
            )
        return filled


class SettledFundingCollector:
    """Paginated global /fapi/v1/fundingRate poller anchored on bn_funding max time."""

    def __init__(
        self,
        pool: Any,
        live_client: BinanceRestClient,
        funding_writer: Any,
        symbol_map_provider: Callable[[], Mapping[str, str]],
        *,
        modes_provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.pool = pool
        self.live_client = live_client
        self.funding_writer = funding_writer
        self.symbol_map_provider = symbol_map_provider
        self._modes_provider = modes_provider or (lambda: {})
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.stats: Counter[str] = Counter()
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime | None) -> None:
        self.last_error = str(exc)
        self.last_error_at = (when or self._wall_clock()).astimezone(timezone.utc)

    async def _initial_start_ms(self, now: datetime) -> int:
        lookback = now - GAP_LOOKBACK
        stored_max = await _with_conn(
            self.pool,
            lambda c: c.fetchval("SELECT max(time) FROM bn_funding"),
            sleep=self._sleep,
        )
        start = (
            min(stored_max.astimezone(timezone.utc), lookback)
            if stored_max is not None
            else lookback
        )
        return int(start.timestamp() * 1000)

    async def sync(self, *, now: datetime | None = None) -> int:
        """Page forward from min(max(bn_funding.time), now - 24h) until partial page."""
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        receipt_override = now_utc if now is not None else None
        cursor_ms = await self._initial_start_ms(now_utc)
        symbol_map = self.symbol_map_provider()
        total_written = 0

        while True:
            await _wait_latch(self.live_client, self._clock, self._sleep, self.stats)
            try:
                rows = await self.live_client.funding_rate(
                    limit=FUNDING_PAGE_LIMIT, start_time=cursor_ms
                )
            except RateLimited as exc:
                self.stats["latch_stops"] += 1
                self._record_error(exc, receipt_override)
                await self._sleep(max(0.0, exc.until - self._clock()))
                continue
            except ccxt.BaseError as exc:
                self.stats["failures"] += 1
                self._record_error(exc, receipt_override)
                break

            self.stats["requests"] += 1
            if not isinstance(rows, list) or not rows:
                break

            receipt = (
                receipt_override if receipt_override is not None else self._wall_clock()
            )
            modes = self._modes_provider()
            raw_times: list[int] = []
            for item in rows:
                ts_ms = (
                    _parse_pos_int(item.get("fundingTime"))
                    if isinstance(item, Mapping)
                    else None
                )
                if ts_ms is not None:
                    raw_times.append(ts_ms)
                row = parse_funding_rate(item, symbol_map, receipt, stats=self.stats)
                if row is not None and not candles_only(modes, row.symbol, row.time):
                    await self.funding_writer.write(row)
                    self.stats["rows"] += 1
                    total_written += 1

            if not raw_times:
                break
            min_ms, max_ms = min(raw_times), max(raw_times)
            partial = len(rows) < FUNDING_PAGE_LIMIT
            if not partial and (max_ms == min_ms or max_ms < cursor_ms):
                log.error(
                    "binance_funding_single_timestamp_page",
                    funding_time_ms=max_ms,
                    page_size=len(rows),
                )
                self.stats["single_ts_steps"] += 1
                next_cursor_ms = max(max_ms, cursor_ms) + 1
            else:
                next_cursor_ms = max_ms

            if partial:
                break
            cursor_ms = next_cursor_ms

        return total_written

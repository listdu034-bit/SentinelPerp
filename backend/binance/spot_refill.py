"""Binance SPOT 1m kline REST gap refill (last-10m + 24h scan) on spot latch (S1)."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import ccxt.async_support as ccxt
import structlog

from backend.binance.ingest import parse_spot_rest_kline
from backend.binance.refill import (
    GAP_LOOKBACK,
    MINUTE,
    MINUTE_REFILL_LOOKBACK_MINUTES,
    _wait_latch,
    _with_conn,
    ceil_minute,
    floor_minute,
    group_missing_minutes,
    wait_writer_headroom,
)
from backend.binance.rest import BinanceSpotRestClient, RateLimited
from backend.binance.spot_mapping import SpotPairWindow

log = structlog.get_logger(__name__)

_SPOT_COUNTS_SQL = (
    "SELECT k.symbol, count(*)::int AS n FROM public.bn_spot_kline_1m k "
    "JOIN unnest($1::text[], $2::timestamptz[]) f(symbol, floor_at) "
    "ON k.symbol = f.symbol "
    "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3 "
    "GROUP BY k.symbol"
)
_SPOT_TIMES_SQL = (
    "SELECT k.symbol, k.time FROM public.bn_spot_kline_1m k "
    "JOIN unnest($1::text[], $2::timestamptz[]) f(symbol, floor_at) "
    "ON k.symbol = f.symbol "
    "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3"
)


def spot_pair_floor(
    first_kline_at: datetime | None, lookback_start: datetime
) -> datetime | None:
    """Earliest closed minute eligible for spot refill (never before first_kline_at)."""
    if first_kline_at is None:
        return None
    return max(floor_minute(lookback_start), ceil_minute(first_kline_at))


class SpotKlineRefiller:
    """Last-10m minute refill and 24h gap scanner using spot REST + spot latch."""

    def __init__(
        self,
        pool: Any,
        spot_live_client: BinanceSpotRestClient,
        spot_backfill_client: BinanceSpotRestClient,
        spot_writer: Any,
        pairs_provider: Callable[[], Sequence[SpotPairWindow]],
        *,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.pool = pool
        self.live_client = spot_live_client
        self.backfill_client = spot_backfill_client
        self.spot_writer = spot_writer
        self.pairs_provider = pairs_provider
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.stats: Counter[str] = Counter()
        self.last_minute_missing: int = 0
        self.last_minute_checked: datetime | None = None
        self.backlog_missing_minutes: int = 0
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime | None) -> None:
        self.last_error = str(exc)
        self.last_error_at = (when or self._wall_clock()).astimezone(timezone.utc)

    async def _find_missing_ranges(
        self, window_start: datetime, end: datetime
    ) -> tuple[
        list[tuple[datetime, datetime, int, SpotPairWindow]],
        dict[str, set[datetime]],
        int,
    ]:
        floors: dict[str, datetime] = {}
        expected: dict[str, int] = {}
        pairs_by_perp: dict[str, SpotPairWindow] = {}
        for pair in self.pairs_provider():
            if pair.status != "VALID":
                continue
            fl = spot_pair_floor(pair.first_kline_at, window_start)
            if fl is None or fl >= end:
                continue
            pair_end = end
            if pair.delisted_at is not None:
                delist_end = floor_minute(pair.delisted_at) + MINUTE
                pair_end = min(end, delist_end)
                if fl >= pair_end:
                    continue
            floors[pair.perp_symbol] = fl
            expected[pair.perp_symbol] = (pair_end - fl) // MINUTE
            pairs_by_perp[pair.perp_symbol] = pair
        if not floors:
            return [], {}, 0

        symbols = sorted(floors)

        async def _query(conn: Any) -> tuple[list[str], list[Any]]:
            counts = await conn.fetch(
                _SPOT_COUNTS_SQL,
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
                _SPOT_TIMES_SQL,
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
            return [], {}, 0

        present: dict[str, set[datetime]] = {s: set() for s in short_syms}
        for row in present_rows:
            sym = str(row["symbol"])
            if sym in present:
                present[sym].add(floor_minute(row["time"]))

        ranges: list[tuple[datetime, datetime, int, SpotPairWindow]] = []
        total_missing = 0
        for sym in short_syms:
            fl, have = floors[sym], present[sym]
            missing = [
                fl + i * MINUTE
                for i in range(expected[sym])
                if (fl + i * MINUTE) not in have
            ]
            total_missing += len(missing)
            for s, e, limit in group_missing_minutes(missing):
                ranges.append((s, e, limit, pairs_by_perp[sym]))
        ranges.sort(key=lambda item: (-item[1].timestamp(), item[3].perp_symbol))
        return ranges, present, total_missing

    async def _fetch_range(
        self,
        client: BinanceSpotRestClient,
        pair: SpotPairWindow,
        start: datetime,
        end: datetime,
        limit: int,
        now_ms: int,
        receipt: datetime | None,
        *,
        backpressure: bool = False,
    ) -> int:
        if backpressure:
            await wait_writer_headroom(self.spot_writer, self._sleep, self.stats)
        rows = await client.klines(
            pair.spot_symbol,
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
            item = parse_spot_rest_kline(
                raw,
                pair.perp_symbol,
                pair.spot_symbol,
                receipt_ts,
                now_ms=now_ms,
                first_kline_at=pair.first_kline_at,
                delisted_at=pair.delisted_at,
                stats=self.stats,
            )
            if item is not None and start <= item.time < end:
                await self.spot_writer.write(item)
                count += 1
        self.stats["rows"] += count
        return count

    async def refill_minute(
        self, minute: datetime, *, now: datetime | None = None
    ) -> int:
        """Refill VALID spot pairs missing bars in [minute - 9m, minute]."""
        minute = floor_minute(minute)
        end = minute + MINUTE
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        now_ms = int(now_utc.timestamp() * 1000)
        receipt = now_utc if now is not None else None

        ranges, present, total_missing = await self._find_missing_ranges(
            end - timedelta(minutes=MINUTE_REFILL_LOOKBACK_MINUTES), end
        )
        self.last_minute_checked = minute
        self.last_minute_missing = sum(1 for ts in present.values() if minute not in ts)
        self.backlog_missing_minutes = max(
            0, total_missing - self.last_minute_missing
        )

        filled = 0
        for s, e, limit, pair in ranges:
            if self._clock() < self.live_client.latched_until:
                self.stats["latch_stops"] += 1
                break
            try:
                filled += await self._fetch_range(
                    self.live_client, pair, s, e, limit, now_ms, receipt
                )
            except RateLimited as exc:
                self.stats["latch_stops"] += 1
                self._record_error(exc, receipt)
                break
            except ccxt.BaseError as exc:
                self.stats["failures"] += 1
                self._record_error(exc, receipt)
        self.backlog_missing_minutes = max(0, total_missing - filled)
        return filled

    async def scan_and_refill_24h(self, *, now: datetime | None = None) -> int:
        """Scan [now - 24h, floor_minute(now)) newest-first via spot backfill client."""
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        end = floor_minute(now_utc)
        now_ms = int(now_utc.timestamp() * 1000)
        receipt = now_utc if now is not None else None

        pending, _, total_missing = await self._find_missing_ranges(
            end - GAP_LOOKBACK, end
        )
        self.backlog_missing_minutes = total_missing
        filled = 0
        for _ in range(2):
            if not pending:
                break
            failed: list[tuple[datetime, datetime, int, SpotPairWindow]] = []
            for s, e, limit, pair in pending:
                while True:
                    await _wait_latch(
                        self.backfill_client, self._clock, self._sleep, self.stats
                    )
                    try:
                        filled += await self._fetch_range(
                            self.backfill_client,
                            pair,
                            s,
                            e,
                            limit,
                            now_ms,
                            receipt,
                            backpressure=True,
                        )
                        break
                    except RateLimited as exc:
                        self._record_error(exc, receipt)
                        continue
                    except ccxt.BaseError as exc:
                        self.stats["failures"] += 1
                        self._record_error(exc, receipt)
                        failed.append((s, e, limit, pair))
                        break
            pending = failed
        self.backlog_missing_minutes = max(0, total_missing - filled)
        return filled

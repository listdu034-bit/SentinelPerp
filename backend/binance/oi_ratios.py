"""Binance 1m open interest and 5m long/short ratio polling loops (Step S3)."""

from __future__ import annotations

import asyncio
import zlib
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import ccxt.async_support as ccxt
import structlog

from backend.binance.ingest import (
    RATIO_METRICS,
    parse_open_interest,
    parse_ratio_5m,
)
from backend.binance.refill import (
    SymbolWindow,
    _with_conn,
    floor_minute,
    wait_writer_headroom,
)
from backend.binance.rest import BinanceRestClient, RateLimited
from backend.storage.collection_modes import candles_only

log = structlog.get_logger(__name__)

FIVE_MINUTES = timedelta(minutes=5)
OI_OFFSET_SECONDS = 20.0
OI_HARD_STOP_SECONDS = 55.0
OI_CONCURRENCY = 16

RATIO_OFFSET_SECONDS = 185.0
RATIO_HARD_STOP_SECONDS = 280.0
RATIO_LATE_SKIP_SECONDS = 10.0
RATIO_MAX_REQUESTS = 950
RATIO_STEADY_LIMIT = 12
RATIO_MAX_LIMIT = 500
RATIO_CONCURRENCY = 4

_RATIO_LATEST_SQL = (
    "SELECT s.symbol, m.metric, r.time "
    "FROM unnest($1::text[]) s(symbol) "
    "CROSS JOIN unnest($2::text[]) m(metric) "
    "LEFT JOIN LATERAL ("
    "SELECT time FROM bn_ratios_5m "
    "WHERE symbol = s.symbol AND metric = m.metric AND time >= $3 "
    "ORDER BY time DESC LIMIT 1"
    ") r ON true"
)


def floor_5m(ts: datetime) -> datetime:
    utc = ts.astimezone(timezone.utc)
    return utc.replace(minute=utc.minute - (utc.minute % 5), second=0, microsecond=0)


def seconds_until_5m_offset(now: datetime, offset_seconds: float) -> float:
    """Delay until next 5m mark + offset_seconds; skip to next slot if < 1 s away."""
    utc = now.astimezone(timezone.utc)
    target = floor_5m(utc) + timedelta(seconds=offset_seconds)
    if (target - utc).total_seconds() < 1.0:
        target += FIVE_MINUTES
    return (target - utc).total_seconds()


def _age_quantiles(ages: list[float]) -> dict[str, float | None]:
    if not ages:
        return {"p50": None, "p95": None, "max": None}
    s = sorted(ages)
    n = len(s)
    return {
        "p50": round(s[(n - 1) * 50 // 100], 3),
        "p95": round(s[(n - 1) * 95 // 100], 3),
        "max": round(s[-1], 3),
    }


class OpenInterestCollector:
    """Poll 1m open interest for all active symbols at +20s, stopping at +55s."""

    def __init__(
        self,
        live_client: BinanceRestClient,
        oi_writer: Any,
        symbols_provider: Callable[[], Sequence[SymbolWindow]],
        *,
        modes_provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        concurrency: int = OI_CONCURRENCY,
    ):
        self.live_client = live_client
        self.oi_writer = oi_writer
        self.symbols_provider = symbols_provider
        self._modes_provider = modes_provider or (lambda: {})
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.concurrency = concurrency
        self.stats: Counter[str] = Counter()
        self.missing_last_round = 0
        self.value_age_seconds: dict[str, float | None] = _age_quantiles([])
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime) -> None:
        self.last_error = f"open_interest: {type(exc).__name__}: {str(exc)[:120]}"
        self.last_error_at = when

    def _set_round_result(self, *, missing: int, ages: list[float]) -> None:
        self.missing_last_round = missing
        self.value_age_seconds = _age_quantiles(ages)

    async def poll_round(self, *, now: datetime | None = None) -> int:
        t0 = self._clock()
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        row_time = floor_minute(now_utc)
        modes = self._modes_provider()
        windows = [
            w
            for w in self.symbols_provider()
            if not candles_only(modes, w.symbol, row_time)
        ]
        if t0 < self.live_client.latched_until:
            self.stats["skipped_rounds"] += 1
            self._set_round_result(missing=len(windows), ages=[])
            return 0
        if not windows:
            self._set_round_result(missing=0, ages=[])
            return 0

        hard_stop = row_time + timedelta(seconds=OI_HARD_STOP_SECONDS)
        deadline = t0 + max(0.0, (hard_stop - now_utc).total_seconds())
        sem = asyncio.Semaphore(self.concurrency)
        ages: list[float] = []
        written = 0
        unexpected_logged = False

        async def _one(w: SymbolWindow) -> None:
            nonlocal written, unexpected_logged
            async with sem:
                if (
                    self._clock() >= deadline
                    or self._clock() < self.live_client.latched_until
                ):
                    return
                try:
                    raw = await self.live_client.open_interest(w.binance_symbol)
                    receipt = (
                        now_utc
                        if now is not None
                        else self._wall_clock().astimezone(timezone.utc)
                    )
                    row = parse_open_interest(
                        raw, w.symbol, row_time, receipt, stats=self.stats
                    )
                    if row is not None:
                        await self.oi_writer.write(row)
                        written += 1
                        ages.append(
                            max(0.0, (receipt - row.event_time).total_seconds())
                        )
                except asyncio.CancelledError:
                    raise
                except RateLimited as exc:
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                except ccxt.BaseError as exc:
                    self.stats["failures"] += 1
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                except Exception as exc:
                    self.stats["failures"] += 1
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                    if not unexpected_logged:
                        unexpected_logged = True
                        log.warning(
                            "binance_oi_unexpected_error",
                            symbol=w.symbol,
                            error_type=type(exc).__name__,
                            error=str(exc)[:200],
                        )

        await asyncio.gather(*(_one(w) for w in windows))
        self._set_round_result(missing=len(windows) - written, ages=ages)
        return written


class Ratio5mCollector:
    """Poll 5m global account and top position ratios at mark + 185s via data client."""

    def __init__(
        self,
        pool: Any,
        data_client: BinanceRestClient,
        ratio_writer: Any,
        symbols_provider: Callable[[], Sequence[SymbolWindow]],
        *,
        modes_provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        concurrency: int = RATIO_CONCURRENCY,
    ):
        self.pool = pool
        self.data_client = data_client
        self.ratio_writer = ratio_writer
        self.symbols_provider = symbols_provider
        self._modes_provider = modes_provider or (lambda: {})
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.concurrency = concurrency
        self._latest_loaded: set[str] = set()
        self._db_latest: dict[tuple[str, str], datetime] = {}
        self._initialized: set[tuple[str, str]] = set()
        self.stats: Counter[str] = Counter()
        self.requests_last_round = 0
        self.failed_last_round = 0
        self.left_out_last_round = 0
        self.missing_current_mark_last_round = 0
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime) -> None:
        self.last_error = f"ratios: {type(exc).__name__}: {str(exc)[:120]}"
        self.last_error_at = when

    def _set_round_result(
        self,
        *,
        requests: int,
        failed: int,
        left_out: int,
        missing_mark: int,
    ) -> None:
        self.requests_last_round = requests
        self.failed_last_round = failed
        self.left_out_last_round = left_out
        self.missing_current_mark_last_round = missing_mark

    async def _load_latest(
        self, symbols: Sequence[str], *, since: datetime | None = None
    ) -> None:
        new = sorted(set(symbols) - self._latest_loaded)
        if not new:
            return
        cutoff = (
            since.astimezone(timezone.utc)
            if since is not None
            else self._wall_clock().astimezone(timezone.utc)
            - timedelta(minutes=5 * RATIO_MAX_LIMIT)
        )
        rows = await _with_conn(
            self.pool,
            lambda c: c.fetch(_RATIO_LATEST_SQL, new, list(RATIO_METRICS), cutoff),
            sleep=self._sleep,
        )
        for row in rows:
            if row["time"] is not None:
                self._db_latest[(str(row["symbol"]), str(row["metric"]))] = row[
                    "time"
                ].astimezone(timezone.utc)
        self._latest_loaded.update(new)

    def _request_limit(self, symbol: str, metric: str, mark: datetime) -> int:
        if (symbol, metric) in self._initialized:
            return RATIO_STEADY_LIMIT
        last = self._db_latest.get((symbol, metric))
        if last is None:
            return RATIO_MAX_LIMIT
        points = max(0, int((mark - last).total_seconds() // 300))
        return min(RATIO_MAX_LIMIT, max(2, points + 2))

    async def poll_round(self, *, now: datetime | None = None) -> int:
        t0 = self._clock()
        now_utc = (now or self._wall_clock()).astimezone(timezone.utc)
        mark = floor_5m(now_utc)
        scheduled = mark + timedelta(seconds=RATIO_OFFSET_SECONDS)
        hard_stop = mark + timedelta(seconds=RATIO_HARD_STOP_SECONDS)
        deadline = t0 + max(0.0, (hard_stop - now_utc).total_seconds())
        lateness0 = (now_utc - scheduled).total_seconds()

        modes = self._modes_provider()
        windows = sorted(
            (
                w
                for w in self.symbols_provider()
                if not candles_only(modes, w.symbol, mark)
            ),
            key=lambda w: w.symbol,
        )
        parity = (int(mark.timestamp()) // 300) % 2
        fast_all = [w for w in windows if w.ratio_tier == "fast"]
        slow_all = [
            w
            for w in windows
            if w.ratio_tier != "fast" and (zlib.crc32(w.symbol.encode()) % 2) == parity
        ]
        max_coins = RATIO_MAX_REQUESTS // len(RATIO_METRICS)
        fast = fast_all[:max_coins]
        slow = slow_all[: max(0, max_coins - len(fast))]
        selected = [*fast, *slow]
        eligible_count = len(fast_all) + len(slow_all)
        cap_left_out = eligible_count - len(selected)

        def _skip(lateness: float) -> int:
            self.stats["skipped_rounds"] += 1
            self._set_round_result(
                requests=0, failed=0, left_out=eligible_count, missing_mark=0
            )
            if lateness > RATIO_LATE_SKIP_SECONDS:
                log.warning(
                    "binance_ratio_round_skipped_late",
                    mark=mark.isoformat(),
                    lateness_seconds=round(lateness, 2),
                )
            return 0

        if lateness0 > RATIO_LATE_SKIP_SECONDS or t0 < self.data_client.latched_until:
            return _skip(lateness0)
        if not windows:
            self._set_round_result(requests=0, failed=0, left_out=0, missing_mark=0)
            return 0

        try:
            await self._load_latest(
                [w.symbol for w in selected],
                since=mark - timedelta(minutes=5 * RATIO_MAX_LIMIT),
            )
        except Exception:
            self._set_round_result(
                requests=0, failed=0, left_out=eligible_count, missing_mark=0
            )
            raise

        # Re-check lateness and latch after _load_latest (anchored to t0).
        t_after = self._clock()
        lateness_after = lateness0 + max(0.0, t_after - t0)
        if (
            lateness_after > RATIO_LATE_SKIP_SECONDS
            or t_after < self.data_client.latched_until
        ):
            return _skip(lateness_after)

        if cap_left_out > 0:
            log.warning(
                "binance_ratio_round_capped",
                mark=mark.isoformat(),
                cap=RATIO_MAX_REQUESTS,
                left_out=cap_left_out,
            )

        sem = asyncio.Semaphore(self.concurrency)
        requests_made = 0
        failed = 0
        written = 0
        polled_coins: set[str] = set()
        marks_seen: dict[str, set[str]] = {}
        unexpected_logged = False

        async def _fetch_pair(w: SymbolWindow, metric: str) -> None:
            nonlocal requests_made, failed, written, unexpected_logged
            async with sem:
                if (
                    self._clock() >= deadline
                    or self._clock() < self.data_client.latched_until
                ):
                    return
                ok = await wait_writer_headroom(
                    self.ratio_writer,
                    self._sleep,
                    self.stats,
                    deadline=deadline,
                    clock=self._clock,
                )
                if not ok or self._clock() < self.data_client.latched_until:
                    return
                limit = self._request_limit(w.symbol, metric, mark)
                requests_made += 1
                polled_coins.add(w.symbol)
                try:
                    if metric == "global_account":
                        raw = await self.data_client.global_long_short_account_ratio(
                            w.binance_symbol, period="5m", limit=limit
                        )
                    else:
                        raw = await self.data_client.top_long_short_position_ratio(
                            w.binance_symbol, period="5m", limit=limit
                        )
                    if not isinstance(raw, list):
                        failed += 1
                        return
                    receipt = (
                        now_utc
                        if now is not None
                        else self._wall_clock().astimezone(timezone.utc)
                    )
                    for item in raw:
                        row = parse_ratio_5m(
                            item, w.symbol, metric, receipt, stats=self.stats
                        )
                        if row is not None and not candles_only(
                            modes, row.symbol, row.time
                        ):
                            await self.ratio_writer.write(row)
                            written += 1
                            if row.time == mark:
                                marks_seen.setdefault(w.symbol, set()).add(metric)
                    self._initialized.add((w.symbol, metric))
                except asyncio.CancelledError:
                    raise
                except RateLimited as exc:
                    failed += 1
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                except ccxt.BaseError as exc:
                    failed += 1
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                except Exception as exc:
                    failed += 1
                    self._record_error(exc, self._wall_clock().astimezone(timezone.utc))
                    if not unexpected_logged:
                        unexpected_logged = True
                        log.warning(
                            "binance_ratio_unexpected_error",
                            symbol=w.symbol,
                            metric=metric,
                            error_type=type(exc).__name__,
                            error=str(exc)[:200],
                        )

        # All fast coins first (both metrics), then selected slow coins.
        for tier_group in (fast, slow):
            if not tier_group:
                continue
            await asyncio.gather(
                *(_fetch_pair(w, m) for w in tier_group for m in RATIO_METRICS)
            )

        unpolled = sum(1 for w in selected if w.symbol not in polled_coins)
        missing_mark = sum(
            1
            for sym in polled_coins
            if len(marks_seen.get(sym, ())) < len(RATIO_METRICS)
        )
        self._set_round_result(
            requests=requests_made,
            failed=failed,
            left_out=cap_left_out + unpolled,
            missing_mark=missing_mark,
        )
        return written

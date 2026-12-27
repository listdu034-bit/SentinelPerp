"""Binance 1m open interest and 5m long/short ratio polling loops (Step S3)."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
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
RATIO_MAX_REQUESTS = 900
RATIO_STEADY_LIMIT = 12
RATIO_MAX_LIMIT = 500
RATIO_CONCURRENCY = 8

HOT_LANE_LIMIT = 50
HOT_LANE_REFRESH_SECONDS = 300.0
HOT_SIGNAL_LOOKBACK = timedelta(hours=72)
HOT_MOVERS_LIMIT = 20
_HOT_QUERY_TIMEOUT_SQL = "SET LOCAL statement_timeout = '3s'"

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

HOT_SYMBOLS_SQL = """
WITH sig AS (
    SELECT symbol, 1 AS prio, extract(epoch FROM max(t))::float8 AS score
    FROM bn.shadow_signal_events
    WHERE t >= $1::timestamptz
      AND t <= $2::timestamptz
      AND (
          (signal = 'A' AND signal_group = 'short_keg' AND side = 1)
          OR (signal = 'B' AND signal_group = 'crowded')
          OR (signal = 'C' AND signal_group = 'premium_flip' AND side = 1)
      )
    GROUP BY symbol
),
open_cyc AS (
    SELECT symbol, 2 AS prio,
           extract(
               epoch FROM max(coalesce(top_at, extreme_at, start_at))
           )::float8 AS score
    FROM bn.library_cycles
    WHERE direction = 'up'
      AND status = 'open'
    GROUP BY symbol
),
cur_px AS (
    SELECT DISTINCT ON (symbol) symbol, close
    FROM bn.feature_hourly
    WHERE hour >= $2::timestamptz - interval '2 hours'
      AND hour <= $2::timestamptz
      AND close IS NOT NULL
      AND close > 0
    ORDER BY symbol, hour DESC
),
prev_px AS (
    SELECT DISTINCT ON (symbol) symbol, close
    FROM bn.feature_hourly
    WHERE hour >= $2::timestamptz - interval '26 hours'
      AND hour <= $2::timestamptz - interval '24 hours'
      AND close IS NOT NULL
      AND close > 0
    ORDER BY symbol, hour DESC
),
movers AS (
    SELECT c.symbol, 3 AS prio, abs(c.close / p.close - 1.0)::float8 AS score
    FROM cur_px c
    JOIN prev_px p ON p.symbol = c.symbol
    ORDER BY score DESC, c.symbol ASC
    LIMIT $3::int
),
combined AS (
    SELECT symbol, prio, score FROM sig
    UNION ALL
    SELECT symbol, prio, score FROM open_cyc
    UNION ALL
    SELECT symbol, prio, score FROM movers
),
ranked AS (
    SELECT DISTINCT ON (symbol) symbol, prio, score
    FROM combined
    ORDER BY symbol, prio ASC, score DESC
)
SELECT symbol
FROM ranked
ORDER BY prio ASC, score DESC, symbol ASC
LIMIT $4::int
"""


@dataclass(frozen=True)
class RatioSlotPlan:
    """Deterministic per-5m-slot ratio polling plan (hot + deferred + base)."""

    hot: tuple[SymbolWindow, ...]
    fast: tuple[SymbolWindow, ...]
    slow: tuple[SymbolWindow, ...]
    deferred_next: tuple[str, ...]
    eligible_count: int
    capped_coins: int
    capped_requests: int
    planned_requests: int
    deferred: tuple[SymbolWindow, ...] = ()

    @property
    def selected(self) -> tuple[SymbolWindow, ...]:
        return (*self.hot, *self.deferred, *self.fast, *self.slow)


def plan_ratio_slot(
    windows: Sequence[SymbolWindow],
    *,
    mark: datetime,
    hot_symbols: Sequence[str] = (),
    deferred_symbols: Sequence[str] = (),
    metrics: Sequence[str] = RATIO_METRICS,
    max_requests: int = RATIO_MAX_REQUESTS,
    hot_limit: int = HOT_LANE_LIMIT,
) -> RatioSlotPlan:
    """Plan one 5-min ratio window with hot lane, deterministic RR base, and hard cap.

    - Hot lane (<= ``hot_limit``): polled every 5 min (priority order preserved).
    - Deferred lane: coins dropped by cap OR cut off by deadline in the previous slot
      run immediately after ``hot`` and before regular ``fast``/``slow`` so the
      alphabetical tail of the slow lane can never starve across cycles.
    - Base fast lane: deterministic round-robin every 10 min (``sorted_idx % 2``).
    - Base slow lane: deterministic round-robin every 20 min (``sorted_idx % 4``).
    - ``hot ∩ base`` is deduplicated (base indices are anchored before subtraction so
      hot membership never shifts other coins' slots).
    - Hard cap ``max_requests`` drops lowest-priority base coins (slow tail, then fast
      tail) and returns them in ``deferred_next`` for the next slot.
    """
    ordered = sorted(windows, key=lambda w: w.symbol)
    by_sym = {w.symbol: w for w in ordered}

    hot_all: list[SymbolWindow] = []
    hot_set: set[str] = set()
    for sym in hot_symbols:
        if sym in hot_set or sym not in by_sym:
            continue
        hot_set.add(sym)
        hot_all.append(by_sym[sym])
        if len(hot_all) >= hot_limit:
            break

    slot = int(mark.astimezone(timezone.utc).timestamp()) // 300
    fast_base = [w for w in ordered if w.ratio_tier == "fast"]
    slow_base = [w for w in ordered if w.ratio_tier != "fast"]

    deferred_seen: set[str] = set()
    deferred_all: list[SymbolWindow] = []
    for sym in deferred_symbols:
        if sym in deferred_seen or sym in hot_set or sym not in by_sym:
            continue
        deferred_seen.add(sym)
        deferred_all.append(by_sym[sym])

    fast_due = [
        w
        for idx, w in enumerate(fast_base)
        if idx % 2 == slot % 2
        and w.symbol not in hot_set
        and w.symbol not in deferred_seen
    ]
    slow_due = [
        w
        for idx, w in enumerate(slow_base)
        if idx % 4 == slot % 4
        and w.symbol not in hot_set
        and w.symbol not in deferred_seen
    ]

    metric_count = max(1, len(metrics))
    max_coins = max(0, max_requests // metric_count)
    hot = tuple(hot_all[:max_coins])
    rem = max(0, max_coins - len(hot))
    deferred = tuple(deferred_all[:rem])
    rem = max(0, rem - len(deferred))
    fast = tuple(fast_due[:rem])
    rem = max(0, rem - len(fast))
    slow = tuple(slow_due[:rem])

    dropped = [
        *hot_all[len(hot) :],
        *deferred_all[len(deferred) :],
        *fast_due[len(fast) :],
        *slow_due[len(slow) :],
    ]
    capped_coins = len(dropped)
    selected_count = len(hot) + len(deferred) + len(fast) + len(slow)
    eligible_count = len(hot_all) + len(deferred_all) + len(fast_due) + len(slow_due)
    return RatioSlotPlan(
        hot=hot,
        fast=fast,
        slow=slow,
        deferred=deferred,
        deferred_next=tuple(w.symbol for w in dropped),
        eligible_count=eligible_count,
        capped_coins=capped_coins,
        capped_requests=capped_coins * metric_count,
        planned_requests=selected_count * metric_count,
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
        hot_symbols_provider: Callable[[], Sequence[str]] | None = None,
        hot_refresh_seconds: float = HOT_LANE_REFRESH_SECONDS,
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
        self._hot_symbols_provider = hot_symbols_provider
        self._hot_refresh_seconds = hot_refresh_seconds
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self.concurrency = concurrency
        self._latest_loaded: set[str] = set()
        self._db_latest: dict[tuple[str, str], datetime] = {}
        self._initialized: set[tuple[str, str]] = set()
        self._hot_symbols: tuple[str, ...] = ()
        self._hot_loaded_at: float | None = None
        self._deferred_symbols: tuple[str, ...] = ()
        self.stats: Counter[str] = Counter()
        self.requests_last_round = 0
        self.planned_last_round = 0
        self.hot_last_round = 0
        self.capped_last_round = 0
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
        planned: int = 0,
        hot: int = 0,
        capped: int = 0,
    ) -> None:
        self.requests_last_round = requests
        self.planned_last_round = planned
        self.hot_last_round = hot
        self.capped_last_round = capped
        self.failed_last_round = failed
        self.left_out_last_round = left_out
        self.missing_current_mark_last_round = missing_mark

    async def _load_hot_symbols(self, now_utc: datetime) -> tuple[str, ...]:
        """Refresh hot-lane symbols at most once per ``_hot_refresh_seconds``."""
        if self._hot_symbols_provider is not None:
            return tuple(self._hot_symbols_provider())[:HOT_LANE_LIMIT]
        now_mono = self._clock()
        if (
            self._hot_loaded_at is not None
            and (now_mono - self._hot_loaded_at) < self._hot_refresh_seconds
        ):
            return self._hot_symbols

        async def _query(conn: Any) -> list[Any]:
            tx_fn = getattr(conn, "transaction", None)
            if callable(tx_fn):
                async with tx_fn(readonly=True):
                    exec_fn = getattr(conn, "execute", None)
                    if callable(exec_fn):
                        await exec_fn(_HOT_QUERY_TIMEOUT_SQL)
                    return list(
                        await conn.fetch(
                            HOT_SYMBOLS_SQL,
                            now_utc - HOT_SIGNAL_LOOKBACK,
                            now_utc,
                            HOT_MOVERS_LIMIT,
                            HOT_LANE_LIMIT,
                        )
                    )
            return list(
                await conn.fetch(
                    HOT_SYMBOLS_SQL,
                    now_utc - HOT_SIGNAL_LOOKBACK,
                    now_utc,
                    HOT_MOVERS_LIMIT,
                    HOT_LANE_LIMIT,
                )
            )

        self._hot_loaded_at = now_mono
        try:
            rows = await _with_conn(self.pool, _query, sleep=self._sleep)
        except Exception as exc:
            log.warning(
                "binance_ratio_hot_load_failed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return self._hot_symbols
        self._hot_symbols = tuple(
            str(r["symbol"]) for r in rows if r["symbol"] is not None
        )[:HOT_LANE_LIMIT]
        return self._hot_symbols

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

        if not windows:
            self._set_round_result(
                requests=0,
                failed=0,
                left_out=0,
                missing_mark=0,
                planned=0,
                hot=0,
                capped=0,
            )
            return 0

        if lateness0 > RATIO_LATE_SKIP_SECONDS or t0 < self.data_client.latched_until:
            plan = plan_ratio_slot(
                windows,
                mark=mark,
                hot_symbols=self._hot_symbols,
                deferred_symbols=self._deferred_symbols,
            )
            self.stats["skipped_rounds"] += 1
            self._set_round_result(
                requests=0,
                failed=0,
                left_out=plan.eligible_count,
                missing_mark=0,
                planned=plan.planned_requests,
                hot=len(plan.hot),
                capped=plan.capped_requests,
            )
            if lateness0 > RATIO_LATE_SKIP_SECONDS:
                log.warning(
                    "binance_ratio_round_skipped_late",
                    mark=mark.isoformat(),
                    lateness_seconds=round(lateness0, 2),
                )
            return 0

        hot_symbols = await self._load_hot_symbols(now_utc)
        plan = plan_ratio_slot(
            windows,
            mark=mark,
            hot_symbols=hot_symbols,
            deferred_symbols=self._deferred_symbols,
        )
        selected = plan.selected
        eligible_count = plan.eligible_count
        cap_left_out = plan.capped_coins

        def _skip(lateness: float) -> int:
            self.stats["skipped_rounds"] += 1
            self._set_round_result(
                requests=0,
                failed=0,
                left_out=eligible_count,
                missing_mark=0,
                planned=plan.planned_requests,
                hot=len(plan.hot),
                capped=plan.capped_requests,
            )
            if lateness > RATIO_LATE_SKIP_SECONDS:
                log.warning(
                    "binance_ratio_round_skipped_late",
                    mark=mark.isoformat(),
                    lateness_seconds=round(lateness, 2),
                )
            return 0

        try:
            await self._load_latest(
                [w.symbol for w in selected],
                since=mark - timedelta(minutes=5 * RATIO_MAX_LIMIT),
            )
        except Exception:
            self._set_round_result(
                requests=0,
                failed=0,
                left_out=eligible_count,
                missing_mark=0,
                planned=plan.planned_requests,
                hot=len(plan.hot),
                capped=plan.capped_requests,
            )
            raise

        # Re-check lateness and latch after DB pre-queries (anchored to t0).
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
                capped_requests=plan.capped_requests,
            )

        sem = asyncio.Semaphore(self.concurrency)
        requests_made = 0
        failed = 0
        written = 0
        polled_coins: set[str] = set()
        polled_metrics: dict[str, set[str]] = {}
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
                polled_metrics.setdefault(w.symbol, set()).add(metric)
                try:
                    if metric == "global_account":
                        raw = await self.data_client.global_long_short_account_ratio(
                            w.binance_symbol, period="5m", limit=limit
                        )
                    elif metric == "top_position":
                        raw = await self.data_client.top_long_short_position_ratio(
                            w.binance_symbol, period="5m", limit=limit
                        )
                    elif metric == "top_account":
                        raw = await self.data_client.top_long_short_account_ratio(
                            w.binance_symbol, period="5m", limit=limit
                        )
                    else:
                        raise ValueError(f"Unsupported ratio metric: {metric}")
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

        # Hot first, then deferred (prior cap/deadline drops), then fast & slow base.
        for tier_group in (plan.hot, plan.deferred, plan.fast, plan.slow):
            if not tier_group:
                continue
            await asyncio.gather(
                *(_fetch_pair(w, m) for w in tier_group for m in RATIO_METRICS)
            )

        unpolled = sum(1 for w in selected if w.symbol not in polled_coins)
        incomplete = [
            w.symbol
            for w in selected
            if len(polled_metrics.get(w.symbol, ())) < len(RATIO_METRICS)
        ]
        # Defer both cap-dropped and deadline/backpressure-truncated coins to next slot.
        self._deferred_symbols = tuple(
            dict.fromkeys([*plan.deferred_next, *incomplete])
        )
        if incomplete:
            log.warning(
                "binance_ratio_round_incomplete",
                mark=mark.isoformat(),
                planned=plan.planned_requests,
                requests=requests_made,
                unpolled=unpolled,
                incomplete=len(incomplete),
                deferred_next=len(self._deferred_symbols),
                elapsed_seconds=round(max(0.0, self._clock() - t0), 2),
            )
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
            planned=plan.planned_requests,
            hot=len(plan.hot),
            capped=plan.capped_requests,
        )
        return written

"""Binance 1m order book sweep with self-adjusting depth levels (Step S4)."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import ccxt.async_support as ccxt
import structlog

from backend.binance.ingest import parse_book_snapshot
from backend.binance.refill import SymbolWindow, floor_minute
from backend.binance.rest import BinanceRestClient, RateLimited
from backend.collector.book_depth import BandDepth
from backend.storage.collection_modes import candles_only

log = structlog.get_logger(__name__)

BOOK_OFFSET_SECONDS = 45.0
BOOK_HARD_STOP_SECONDS = 58.0
BOOK_CONCURRENCY = 32
BOOK_LEVEL_STEPS: tuple[int, ...] = (50, 100, 500, 1000)
BOOK_LEVEL_COSTS: dict[int, int] = {50: 2, 100: 5, 500: 10, 1000: 20}
BOOK_BUDGET_SKIP_WEIGHT = 2000
BOOK_BUDGET_ABORT_WEIGHT = 2200


def next_book_level(current: int, band: BandDepth) -> int:
    """Adjust depth: step up if ±10 bps uncovered (unless exhausted), else >= 1.5x."""
    both_exhausted = bool(
        band.values.get("bid_exhausted") and band.values.get("ask_exhausted")
    )
    covered_10 = (
        band.values["bid_qty_px_10bps"] is not None
        and band.values["ask_qty_px_10bps"] is not None
    )
    if not covered_10:
        if both_exhausted:
            return current
        idx = BOOK_LEVEL_STEPS.index(current) if current in BOOK_LEVEL_STEPS else 0
        return BOOK_LEVEL_STEPS[min(idx + 1, len(BOOK_LEVEL_STEPS) - 1)]
    target = band.required_10 * 1.5
    nxt = next((s for s in BOOK_LEVEL_STEPS if s >= target), BOOK_LEVEL_STEPS[-1])
    return min(nxt, current) if both_exhausted else nxt


class BookCollector:
    """Poll 1m depth snapshots at :45, stopping at :58 or over weight budget."""

    def __init__(
        self,
        book_client: BinanceRestClient,
        book_writer: Any,
        symbols_provider: Callable[[], Sequence[SymbolWindow]],
        *,
        modes_provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], datetime] | None = None,
        concurrency: int = BOOK_CONCURRENCY,
    ):
        self.book_client = book_client
        self.book_writer = book_writer
        self.symbols_provider = symbols_provider
        self._modes_provider = modes_provider or (lambda: {})
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.concurrency = concurrency
        self._levels: dict[str, int] = {}
        self._missed_last_round: set[str] = set()
        self.stats: Counter[str] = Counter()
        self.missing_last_round = 0
        self.uncovered_10bps_last_round = 0
        self.deep_coins = 0
        self.round_seconds = 0.0
        self.weight_last_round = 0
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

    def _record_error(self, exc: Exception, when: datetime) -> None:
        self.last_error = f"book: {type(exc).__name__}: {str(exc)[:120]}"
        self.last_error_at = when

    def invalid_counts(self) -> dict[str, int]:
        return {
            k.removeprefix("invalid:"): v
            for k, v in self.stats.items()
            if k.startswith("invalid:")
        }

    def _set_round_result(
        self,
        *,
        missing: int,
        uncovered_10: int,
        deep: int,
        round_seconds: float,
        weight: int,
    ) -> None:
        self.missing_last_round = missing
        self.uncovered_10bps_last_round = uncovered_10
        self.deep_coins = deep
        self.round_seconds = round(max(0.0, round_seconds), 3)
        self.weight_last_round = weight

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
        deep_now = sum(1 for w in windows if self._levels.get(w.symbol, 50) > 50)

        if t0 < self.book_client.latched_until:
            self.stats["skipped_rounds"] += 1
            self._set_round_result(
                missing=len(windows),
                uncovered_10=0,
                deep=deep_now,
                round_seconds=0.0,
                weight=0,
            )
            return 0
        if not windows:
            self._missed_last_round.clear()
            self._set_round_result(
                missing=0, uncovered_10=0, deep=0, round_seconds=0.0, weight=0
            )
            return 0

        expected_weight = sum(
            BOOK_LEVEL_COSTS[self._levels.get(w.symbol, 50)] for w in windows
        )
        cur_weight = self.book_client.current_minute_weight(now_utc)
        if cur_weight + expected_weight > BOOK_BUDGET_SKIP_WEIGHT:
            self.stats["skipped_rounds"] += 1
            self.stats["skipped_weight"] += 1
            log.warning(
                "binance_book_round_skipped_weight",
                used_weight_1m=cur_weight,
                expected_weight=expected_weight,
                limit=BOOK_BUDGET_SKIP_WEIGHT,
            )
            self._set_round_result(
                missing=len(windows),
                uncovered_10=0,
                deep=deep_now,
                round_seconds=0.0,
                weight=0,
            )
            return 0

        ordered = sorted(
            windows,
            key=lambda w: (
                -self._levels.get(w.symbol, 50),
                0 if w.symbol in self._missed_last_round else 1,
                w.symbol,
            ),
        )
        hard_stop = row_time + timedelta(seconds=BOOK_HARD_STOP_SECONDS)
        deadline = t0 + max(0.0, (hard_stop - now_utc).total_seconds())
        sem = asyncio.Semaphore(self.concurrency)
        written = 0
        written_symbols: set[str] = set()
        uncovered_10 = 0
        round_weight = 0
        inflight_weight = 0
        early_stop_reason: str | None = None
        early_stopped = 0
        unexpected_logged = False

        async def _one(w: SymbolWindow) -> None:
            nonlocal written, uncovered_10, round_weight, inflight_weight
            nonlocal early_stop_reason, early_stopped, unexpected_logged
            async with sem:
                req_levels = self._levels.get(w.symbol, 50)
                cost = BOOK_LEVEL_COSTS[req_levels]
                check_now = (
                    now_utc
                    if now is not None
                    else self._wall_clock().astimezone(timezone.utc)
                )
                now_mono = self._clock()
                if now_mono >= deadline:
                    if early_stop_reason is None:
                        early_stop_reason = "deadline"
                    early_stopped += 1
                    return
                if now_mono < self.book_client.latched_until:
                    return
                if (
                    self.book_client.current_minute_weight(check_now)
                    + inflight_weight
                    + cost
                    > BOOK_BUDGET_ABORT_WEIGHT
                ):
                    if early_stop_reason is None:
                        early_stop_reason = "weight"
                    early_stopped += 1
                    return
                inflight_weight += cost
                try:
                    raw = await self.book_client.depth(
                        w.binance_symbol, limit=req_levels
                    )
                    round_weight += cost
                    receipt = (
                        now_utc
                        if now is not None
                        else self._wall_clock().astimezone(timezone.utc)
                    )
                    row, band = parse_book_snapshot(
                        raw, w.symbol, row_time, req_levels, receipt, stats=self.stats
                    )
                    if row is not None and band is not None:
                        await self.book_writer.write(row)
                        written += 1
                        written_symbols.add(w.symbol)
                        if row.bid_qty_px_10bps is None or row.ask_qty_px_10bps is None:
                            uncovered_10 += 1
                        self._levels[w.symbol] = next_book_level(req_levels, band)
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
                            "binance_book_unexpected_error",
                            symbol=w.symbol,
                            error_type=type(exc).__name__,
                            error=str(exc)[:200],
                        )
                finally:
                    inflight_weight -= cost

        await asyncio.gather(*(_one(w) for w in ordered))
        self._missed_last_round = {
            w.symbol for w in windows if w.symbol not in written_symbols
        }
        round_seconds = self._clock() - t0
        if early_stopped > 0:
            end_now = (
                now_utc
                if now is not None
                else self._wall_clock().astimezone(timezone.utc)
            )
            log.warning(
                "binance_book_round_stopped_early",
                reason=early_stop_reason,
                left_out=early_stopped,
                total=len(windows),
                written=written,
                round_seconds=round(max(0.0, round_seconds), 3),
                used_weight_1m=self.book_client.current_minute_weight(end_now),
            )
        deep_after = sum(1 for w in windows if self._levels.get(w.symbol, 50) > 50)
        self._set_round_result(
            missing=len(windows) - written,
            uncovered_10=uncovered_10,
            deep=deep_after,
            round_seconds=round_seconds,
            weight=round_weight,
        )
        return written

"""Thin read-only CLI for the pre-registered cycle trade research study.

Usage:
    python -m backend.research.cycle_trade_cli \\
        --out /root/research/cycle-trade-20261215 \\
        [--symbols-limit N] [--max-queries 3000]
"""

import argparse
import asyncio
import csv
import os
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg

from backend.config.settings import get_settings
from backend.features.hourly import HOUR
from backend.research.cycle_trade import (
    DATA_START,
    DAY,
    ENTRY_KINDS,
    EXCLUDED_PEER_SYMBOLS,
    EXIT_KINDS,
    EXTENDED_FEATURES,
    FILTER_KINDS,
    HOLD_HOURS,
    HOLDOUT_SPLIT,
    MINUTE,
    POOL_MIN_SIZE,
    RANDOM_SHORT_PEERS,
    SEED,
    AnchorObservation,
    EntrySignal,
    TradeRecord,
    apply_f1_library_filter,
    audit_e1_against_live,
    draw_random_peers,
    evaluate_cycle_anchors,
    evaluate_part_b,
    find_cycle_entries,
    find_primary_anchor,
    latest_available_hour,
    merge_minute_rows,
    positive,
    render_report,
    simulate_short_exit,
    split_label,
    summarize_late_liquidations,
    summarize_part_a,
    summarize_part_c,
)

STATEMENT_TIMEOUT = "30s"
CHUNK_DAYS = 7
MINUTE_CHUNK = CHUNK_DAYS * DAY
DEFAULT_MAX_QUERIES = 3000
DEFAULT_QUERY_SLEEP = 0.2

FULL_MINUTE_COLUMNS = (
    "symbol",
    "time",
    "price_close",
    "price_high",
    "price_low",
    "volume_usd",
    "oi_usd",
    "account_ls_ratio",
    "long_liq_usd",
    "short_liq_usd",
    "funding_rate",
    "basis_mark_index_bps",
    "buy_volume_usd",
    "sell_volume_usd",
    "obi_10bps",
)
PEER_MINUTE_COLUMNS = (
    "symbol",
    "time",
    "price_close",
    "price_high",
    "price_low",
    "funding_rate",
)
_FULL_COLS_SQL = ", ".join(FULL_MINUTE_COLUMNS)
_PEER_COLS_SQL = ", ".join(PEER_MINUTE_COLUMNS)
_PEER_FROM_FULL_IDX = tuple(
    FULL_MINUTE_COLUMNS.index(col) for col in PEER_MINUTE_COLUMNS
)

CYCLES_SQL = """
SELECT id, symbol, start_at, start_price, trigger_at, end_at, evaluated_at
FROM library_cycles
WHERE direction = 'up' AND coalesce(end_reason, '') <> 'unverified'
ORDER BY trigger_at, id
"""

DATA_END_SQL = "SELECT max(hour) FROM feature_hourly"

HOURLY_SQL = """
SELECT symbol, hour, open, high, low, close,
       volume_usd, oi_usd, funding_avg, funding_last, basis_avg,
       long_liq_usd, short_liq_usd, account_ls_last,
       minutes, funding_minutes, basis_minutes
FROM feature_hourly
WHERE symbol = $1 AND hour BETWEEN $2 AND $3
ORDER BY hour
"""

CYCLE_MINUTES_SQL = f"""
SELECT {_FULL_COLS_SQL}
FROM library_cycle_minutes
WHERE cycle_id = $1 AND symbol = $2 AND time BETWEEN $3 AND $4
ORDER BY time
"""

MINUTES_SQL = f"""
SELECT {_FULL_COLS_SQL}
FROM market_features_1m
WHERE symbol = $1 AND time BETWEEN $2 AND $3
ORDER BY time
"""

PEER_MINUTES_SQL = f"""
SELECT {_PEER_COLS_SQL}
FROM market_features_1m
WHERE symbol = $1 AND time BETWEEN $2 AND $3
ORDER BY time
"""

ACTIVE_SYMBOLS_SQL = """
SELECT symbol
FROM feature_hourly
WHERE hour = $1 AND close > 0
  AND symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP')
ORDER BY symbol
"""

LIVE_TOP_WATCH_SQL = """
SELECT symbol, signal_at
FROM top_watch_signals
ORDER BY signal_at, symbol
"""

LATE_LIQUIDATIONS_SQL = """
SELECT symbol,
       count(*)::bigint AS total_events,
       count(*) FILTER (
           WHERE receipt_timestamp - time > interval '5 minutes'
       )::bigint AS late_events,
       coalesce(sum(price * quantity), 0)::float8 AS total_notional,
       coalesce(
           sum(price * quantity)
           FILTER (WHERE receipt_timestamp - time > interval '5 minutes'),
           0
       )::float8 AS late_notional
FROM liquidations
WHERE time >= $1 AND time < $2
GROUP BY symbol
"""


class QueryLimitExceeded(RuntimeError):
    """Raised when the read-only study reaches --max-queries."""


def chunk_index(stamp: datetime, *, origin: datetime = DATA_START) -> int:
    delta_sec = (stamp.astimezone(timezone.utc) - origin).total_seconds()
    return int(delta_sec // (CHUNK_DAYS * 86400))


def aligned_chunks(
    start: datetime,
    end: datetime,
    *,
    origin: datetime = DATA_START,
) -> list[tuple[int, datetime, datetime]]:
    """Return aligned 7-day chunk (index, lo, hi) tuples covering [start, end]."""
    if end < start:
        return []
    first_idx = chunk_index(start, origin=origin)
    last_idx = chunk_index(end, origin=origin)
    out: list[tuple[int, datetime, datetime]] = []
    for idx in range(first_idx, last_idx + 1):
        lo = origin + idx * MINUTE_CHUNK
        hi = lo + MINUTE_CHUNK - MINUTE
        out.append((idx, lo, hi))
    return out


class ThrottledReader:
    """Bounded, throttled read-only DB wrapper with (symbol, 7-day chunk) cache."""

    def __init__(
        self,
        db: Any,
        *,
        data_end: datetime,
        max_queries: int = DEFAULT_MAX_QUERIES,
        query_sleep: float = DEFAULT_QUERY_SLEEP,
    ) -> None:
        self.db = db
        self.data_end = data_end
        self.max_queries = max_queries
        self.query_sleep = query_sleep
        self.query_count = 0
        self.cache_hits = 0
        self._full_chunks: dict[tuple[str, int], list[tuple[Any, ...]]] = {}
        self._peer_chunks: dict[tuple[str, int], list[tuple[Any, ...]]] = {}

    async def _before_query(self) -> None:
        if self.query_count >= self.max_queries:
            raise QueryLimitExceeded(
                f"Reached --max-queries limit ({self.max_queries}); stopping cleanly"
            )
        if self.query_count > 0 and self.query_sleep > 0:
            await asyncio.sleep(self.query_sleep)
        self.query_count += 1

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        await self._before_query()
        return await self.db.fetch(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        await self._before_query()
        return await self.db.fetchval(sql, *args)

    async def fetch_hourly(
        self, symbol: str, start: datetime, end: datetime
    ) -> list[dict[str, Any]]:
        if end < start:
            return []
        rows = await self.fetch(HOURLY_SQL, symbol, start, end)
        return [dict(row) for row in rows]

    async def fetch_cycle_minutes(
        self,
        cycle_id: int,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        if end < start or symbol in EXCLUDED_PEER_SYMBOLS:
            return []
        rows = await self.fetch(CYCLE_MINUTES_SQL, cycle_id, symbol, start, end)
        return [dict(row) for row in rows]

    async def _load_market_chunk(
        self,
        symbol: str,
        idx: int,
        lo: datetime,
        hi: datetime,
        *,
        peer_only: bool,
    ) -> tuple[list[tuple[Any, ...]], Sequence[str]]:
        key = (symbol, idx)
        if key in self._full_chunks:
            self.cache_hits += 1
            if peer_only:
                projected = [
                    tuple(row[i] for i in _PEER_FROM_FULL_IDX)
                    for row in self._full_chunks[key]
                ]
                return projected, PEER_MINUTE_COLUMNS
            return self._full_chunks[key], FULL_MINUTE_COLUMNS

        if peer_only and key in self._peer_chunks:
            self.cache_hits += 1
            return self._peer_chunks[key], PEER_MINUTE_COLUMNS

        query_hi = min(hi, self.data_end)
        if peer_only:
            rows = await self.fetch(PEER_MINUTES_SQL, symbol, lo, query_hi)
            packed = [tuple(row[c] for c in PEER_MINUTE_COLUMNS) for row in rows]
            self._peer_chunks[key] = packed
            return packed, PEER_MINUTE_COLUMNS

        rows = await self.fetch(MINUTES_SQL, symbol, lo, query_hi)
        packed = [tuple(row[c] for c in FULL_MINUTE_COLUMNS) for row in rows]
        self._full_chunks[key] = packed
        return packed, FULL_MINUTE_COLUMNS

    async def fetch_market_minutes(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
        *,
        peer_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Fetch market_features_1m rows via the per-(symbol, 7d chunk) cache."""
        if end < start:
            return []
        out: list[dict[str, Any]] = []
        for idx, lo, hi in aligned_chunks(start, end):
            packed, cols = await self._load_market_chunk(
                symbol, idx, lo, hi, peer_only=peer_only
            )
            time_pos = cols.index("time")
            for item in packed:
                stamp = item[time_pos]
                if start <= stamp <= end:
                    out.append(dict(zip(cols, item, strict=True)))
        return out

    async def fetch_cycle_and_market_minutes(
        self,
        cycle_id: int,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Read library_cycle_minutes first, supplement missing ranges, dedup & sort."""
        if end < start:
            return []
        cycle_rows = await self.fetch_cycle_minutes(cycle_id, symbol, start, end)
        missing_ranges: list[tuple[datetime, datetime]] = []
        if not cycle_rows:
            missing_ranges.append((start, end))
        else:
            cov_lo = cycle_rows[0]["time"]
            cov_hi = cycle_rows[-1]["time"]
            if start < cov_lo:
                missing_ranges.append((start, cov_lo - MINUTE))
            if end > cov_hi:
                missing_ranges.append((cov_hi + MINUTE, end))

        market_rows: list[dict[str, Any]] = []
        for lo, hi in missing_ranges:
            market_rows.extend(
                await self.fetch_market_minutes(symbol, lo, hi, peer_only=False)
            )
        return merge_minute_rows(cycle_rows, market_rows)


def resolve_dsn() -> str:
    env_dsn = os.environ.get("DATABASE_URL")
    if env_dsn:
        return env_dsn
    return get_settings().database_url.get_secret_value()


def _iso(value: datetime | None) -> str:
    return value.isoformat() if value is not None else ""


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def write_outputs(
    out_dir: Path,
    *,
    report_md: str,
    observations: list[AnchorObservation],
    part_a: dict[str, Any],
    part_b: dict[str, Any],
    part_c_summaries: list[Any],
    trades: list[TradeRecord],
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report.md").write_text(report_md, encoding="utf-8")

    # Part A per-cycle CSV
    a_cycle_fields = [
        "cycle_id",
        "symbol",
        "start_at",
        "trigger_at",
        "anchor_kind",
        "anchor_status",
        "anchor_time",
        "anchor_price",
        "running_high",
        "high_hour",
        "split",
        "cycle_type",
        *EXTENDED_FEATURES,
        "status_72h",
        "max_further_rise_72h",
        "new_high_10_72h",
        "max_fall_72h",
        "end_return_72h",
        "short_funding_72h",
        "short_funding_4h_72h",
        "short_funding_2h_neg_72h",
        "status_7d",
        "max_further_rise_7d",
        "new_high_10_7d",
        "max_fall_7d",
        "end_return_7d",
        "short_funding_7d",
        "short_funding_4h_7d",
        "short_funding_2h_neg_7d",
    ]
    a_cycle_rows = []
    for obs in observations:
        obs_split = (
            split_label(obs.anchor.time, split_at=HOLDOUT_SPLIT)
            if obs.anchor is not None
            else ""
        )
        row: dict[str, Any] = {
            "cycle_id": obs.cycle_id,
            "symbol": obs.symbol,
            "start_at": _iso(obs.start_at),
            "trigger_at": _iso(obs.trigger_at),
            "anchor_kind": obs.anchor_kind,
            "anchor_status": obs.anchor_status,
            "anchor_time": _iso(obs.anchor.time) if obs.anchor else "",
            "anchor_price": obs.anchor.price if obs.anchor else "",
            "running_high": obs.anchor.running_high if obs.anchor else "",
            "high_hour": _iso(obs.anchor.high_hour) if obs.anchor else "",
            "split": obs_split,
            "cycle_type": obs.cycle_type or "",
            "status_72h": obs.status_72h,
            "status_7d": obs.status_7d,
        }
        for feat in EXTENDED_FEATURES:
            val = obs.features.get(feat)
            row[feat] = "" if val is None else val
        for suffix, out in (("72h", obs.outcome_72h), ("7d", obs.outcome_7d)):
            if out is None:
                row[f"max_further_rise_{suffix}"] = ""
                row[f"new_high_10_{suffix}"] = ""
                row[f"max_fall_{suffix}"] = ""
                row[f"end_return_{suffix}"] = ""
                row[f"short_funding_{suffix}"] = ""
                row[f"short_funding_4h_{suffix}"] = ""
                row[f"short_funding_2h_neg_{suffix}"] = ""
            else:
                row[f"max_further_rise_{suffix}"] = out.max_further_rise
                row[f"new_high_10_{suffix}"] = int(out.new_high_10)
                row[f"max_fall_{suffix}"] = out.max_fall
                row[f"end_return_{suffix}"] = out.end_return
                row[f"short_funding_{suffix}"] = out.short_funding
                row[f"short_funding_4h_{suffix}"] = out.short_funding_4h
                row[f"short_funding_2h_neg_{suffix}"] = out.short_funding_2h_neg
        a_cycle_rows.append(row)
    _write_csv(out_dir / "part_a_cycles.csv", a_cycle_fields, a_cycle_rows)

    # Part A summary CSV
    if part_a["rows"]:
        _write_csv(
            out_dir / "part_a_summary.csv",
            list(part_a["rows"][0].keys()),
            part_a["rows"],
        )

    # Part B metrics CSV
    b_metric_rows = [asdict(row) for row in part_b["metrics"]]
    if b_metric_rows:
        _write_csv(
            out_dir / "part_b_metrics.csv",
            list(b_metric_rows[0].keys()),
            b_metric_rows,
        )

    # Part B predictions CSV
    model_names = (
        sorted(part_b["predictions"][0].model_max_fall.keys())
        if part_b["predictions"]
        else []
    )
    b_pred_fields = [
        "cycle_id",
        "symbol",
        "anchor_time",
        "split",
        "pool_size",
        "actual_max_fall",
        "actual_new_high_10",
        "baseline_max_fall",
        "baseline_new_high_10",
        *(f"fall_{name}" for name in model_names),
        *(f"nh10_{name}" for name in model_names),
    ]
    b_pred_rows = []
    for pred in part_b["predictions"]:
        row = {
            "cycle_id": pred.cycle_id,
            "symbol": pred.symbol,
            "anchor_time": _iso(pred.anchor_time),
            "split": pred.split,
            "pool_size": pred.pool_size,
            "actual_max_fall": pred.actual_max_fall,
            "actual_new_high_10": int(pred.actual_new_high_10),
            "baseline_max_fall": pred.baseline_max_fall,
            "baseline_new_high_10": pred.baseline_new_high_10,
        }
        for name in model_names:
            val_f = pred.model_max_fall.get(name)
            val_n = pred.model_new_high_10.get(name)
            row[f"fall_{name}"] = "" if val_f is None else val_f
            row[f"nh10_{name}"] = "" if val_n is None else val_n
        b_pred_rows.append(row)
    _write_csv(out_dir / "part_b_predictions.csv", b_pred_fields, b_pred_rows)

    # Part C variants CSV
    c_var_rows = [asdict(row) for row in part_c_summaries]
    if c_var_rows:
        _write_csv(
            out_dir / "part_c_variants.csv",
            list(c_var_rows[0].keys()),
            c_var_rows,
        )

    # Part C trades CSV
    c_trade_fields = [
        "cycle_id",
        "symbol",
        "entry_kind",
        "exit_kind",
        "filter_kind",
        "split",
        "signal_time",
        "fill_minute",
        "entry_price",
        "exit_time",
        "exit_price",
        "exit_reason",
        "gross_return",
        "cost",
        "funding",
        "net_return",
        "funding_4h",
        "net_return_4h",
        "funding_2h_neg",
        "net_return_2h_neg",
        "mean_funding_bps",
        "pool_size",
        "small_pool",
        "random_baseline_return",
    ]
    c_trade_rows = []
    for trade in trades:
        raw = asdict(trade)
        raw["signal_time"] = _iso(trade.signal_time)
        raw["fill_minute"] = _iso(trade.fill_minute)
        raw["exit_time"] = _iso(trade.exit_time)
        raw["small_pool"] = int(trade.small_pool)
        for nullable in (
            "random_baseline_return",
            "net_return_4h",
            "net_return_2h_neg",
            "mean_funding_bps",
        ):
            if raw[nullable] is None:
                raw[nullable] = ""
        c_trade_rows.append(raw)
    _write_csv(out_dir / "part_c_trades.csv", c_trade_fields, c_trade_rows)


async def run_research(
    db: asyncpg.Connection,
    out_dir: Path,
    *,
    symbols_limit: int | None = None,
    max_queries: int = DEFAULT_MAX_QUERIES,
    query_sleep: float = DEFAULT_QUERY_SLEEP,
) -> dict[str, Any]:
    """Execute the read-only study one cycle at a time and write outputs."""
    await db.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")

    max_hour = await db.fetchval(DATA_END_SQL)
    data_end = (
        max_hour + HOUR
        if max_hour is not None
        else datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    )
    reader = ThrottledReader(
        db,
        data_end=data_end,
        max_queries=max_queries,
        query_sleep=query_sleep,
    )
    reader.query_count += 1  # account for DATA_END_SQL

    cycles = [dict(row) for row in await reader.fetch(CYCLES_SQL)]
    chosen_set: set[str] | None = None
    if symbols_limit is not None:
        chosen_symbols = sorted({row["symbol"] for row in cycles})[:symbols_limit]
        chosen_set = set(chosen_symbols)
        cycles = [row for row in cycles if row["symbol"] in chosen_set]

    symbol_count = len({row["symbol"] for row in cycles})
    observations: list[AnchorObservation] = []
    primary_observations: list[AnchorObservation] = []
    all_e1_entries: list[EntrySignal] = []
    entry_sims: list[tuple[EntrySignal, dict[str, dict[str, Any]]]] = []
    part_c_skips: Counter = Counter()

    # Pass 1: Process one cycle at a time (library_cycle_minutes first + chunk cache).
    for index, cycle in enumerate(cycles, start=1):
        cycle_id = int(cycle["id"])
        symbol = cycle["symbol"]
        start_at = cycle["start_at"]
        trigger_at = cycle["trigger_at"]
        end_hint = cycle.get("end_at") or cycle.get("evaluated_at") or data_end

        hourly_start = start_at - 7 * DAY
        hourly_end = min(data_end, max(trigger_at + 37 * DAY, end_hint + 7 * DAY))
        hourly_bars = await reader.fetch_hourly(symbol, hourly_start, hourly_end)

        primary_preview = find_primary_anchor(hourly_bars, start_at, trigger_at)
        min_start = min(start_at - HOUR, trigger_at - DAY - 3 * HOUR)
        primary_end = (
            primary_preview.time + 7 * DAY
            if primary_preview is not None
            else trigger_at + 14 * DAY + 2 * HOUR
        )
        min_end = min(data_end, max(trigger_at + 14 * DAY + 2 * HOUR, primary_end))
        minute_bars = await reader.fetch_cycle_and_market_minutes(
            cycle_id, symbol, min_start, min_end
        )

        primary_obs, secondary_obs = evaluate_cycle_anchors(
            cycle,
            hourly_bars,
            minute_bars,
            data_end=data_end,
        )
        if (
            secondary_obs.anchor is not None
            and secondary_obs.anchor_status == "ok"
            and secondary_obs.anchor.time + 7 * DAY > min_end
            and min_end < data_end
        ):
            tail_end = min(data_end, secondary_obs.anchor.time + 7 * DAY)
            tail = await reader.fetch_market_minutes(
                symbol, min_end + MINUTE, tail_end, peer_only=False
            )
            minute_bars = merge_minute_rows(minute_bars, tail)
            min_end = tail_end
            primary_obs, secondary_obs = evaluate_cycle_anchors(
                cycle,
                hourly_bars,
                minute_bars,
                data_end=data_end,
            )

        observations.append(primary_obs)
        observations.append(secondary_obs)
        primary_observations.append(primary_obs)

        entries, entry_skips = find_cycle_entries(
            cycle,
            hourly_bars,
            minute_bars,
            primary_obs=primary_obs,
        )
        part_c_skips.update(entry_skips)
        if "E1_top_watch" in entries:
            all_e1_entries.append(entries["E1_top_watch"])

        for entry_kind in ENTRY_KINDS:
            entry = entries.get(entry_kind)
            if entry is None:
                continue
            needed_end = min(data_end, entry.fill_minute + HOLD_HOURS * HOUR)
            if needed_end > min_end:
                tail = await reader.fetch_market_minutes(
                    symbol, min_end + MINUTE, needed_end, peer_only=False
                )
                minute_bars = merge_minute_rows(minute_bars, tail)
                min_end = needed_end
            sims_for_entry: dict[str, dict[str, Any]] = {}
            for exit_kind in EXIT_KINDS:
                sim, status = simulate_short_exit(
                    fill_minute=entry.fill_minute,
                    exit_kind=exit_kind,
                    minute_bars=minute_bars,
                    hourly_bars=hourly_bars,
                    data_end=data_end,
                )
                if sim is None:
                    part_c_skips[f"{entry_kind}_{exit_kind}_{status}"] += 1
                else:
                    sims_for_entry[exit_kind] = sim
            if sims_for_entry:
                entry_sims.append((entry, sims_for_entry))

        if index % 10 == 0 or index == len(cycles):
            print(
                f"[cycle_trade] pass1 {index}/{len(cycles)} cycles "
                f"queries={reader.query_count}/{max_queries} "
                f"cache_hits={reader.cache_hits}",
                file=sys.stderr,
                flush=True,
            )

    # Pass 2: Aggregate Part A, Part B, Part C (fixed 10 peers shared by X1/X2).
    part_a = summarize_part_a(observations)
    part_b = evaluate_part_b(primary_observations)

    active_by_hour: dict[datetime, list[str]] = {}
    random_cache: dict[tuple[str, datetime], dict[str, float | None]] = {}
    peer_forced_last_close = 0

    async def get_active_symbols(hour: datetime) -> list[str]:
        if hour not in active_by_hour:
            rows = await reader.fetch(ACTIVE_SYMBOLS_SQL, hour)
            active_by_hour[hour] = [
                row["symbol"]
                for row in rows
                if row["symbol"] not in EXCLUDED_PEER_SYMBOLS
            ]
        return active_by_hour[hour]

    async def random_short_baselines_for_fill(
        trade_symbol: str,
        fill_minute: datetime,
    ) -> dict[str, float | None]:
        nonlocal peer_forced_last_close
        key = (trade_symbol, fill_minute)
        if key in random_cache:
            return random_cache[key]

        # Universe from latest published hourly bar (h + 1h + 13m <= fill_minute).
        avail_hour = latest_available_hour(fill_minute)
        candidates = await get_active_symbols(avail_hour)
        permuted = draw_random_peers(
            trade_symbol,
            fill_minute,
            candidates,
            count=len(candidates),
            seed=SEED,
        )
        end = min(data_end, fill_minute + HOLD_HOURS * HOUR)

        # Draw a fixed set of 10 peers with a valid entry price at fill_minute.
        # Never redraw on future 48h gaps; share the exact 10 peers across X1/X2.
        selected_bars: list[list[dict[str, Any]]] = []
        for peer in permuted:
            if len(selected_bars) >= RANDOM_SHORT_PEERS:
                break
            bars = await reader.fetch_market_minutes(
                peer, fill_minute, end, peer_only=True
            )
            has_fill = any(
                row["time"] == fill_minute and positive(row.get("price_close"))
                for row in bars
            )
            if has_fill:
                selected_bars.append(bars)

        baselines: dict[str, float | None] = {}
        for exit_kind in EXIT_KINDS:
            peer_returns: list[float] = []
            for bars in selected_bars:
                sim, _ = simulate_short_exit(
                    fill_minute=fill_minute,
                    exit_kind=exit_kind,
                    minute_bars=bars,
                    data_end=data_end,
                    allow_forced_last_close=True,
                )
                if sim is not None:
                    peer_returns.append(sim["net_return"])
                    if sim.get("forced_last_close"):
                        peer_forced_last_close += 1
            baselines[exit_kind] = (
                float(sum(peer_returns) / len(peer_returns)) if peer_returns else None
            )
        random_cache[key] = baselines
        return baselines

    trades: list[TradeRecord] = []
    filtered_out: Counter = Counter()

    for idx, (entry, sims_for_entry) in enumerate(entry_sims, start=1):
        split_name = split_label(entry.fill_minute, split_at=HOLDOUT_SPLIT)
        take_f1, pool_size, small_pool = apply_f1_library_filter(
            entry,
            primary_observations,
            min_pool=POOL_MIN_SIZE,
        )
        rand_by_exit = await random_short_baselines_for_fill(
            entry.symbol,
            entry.fill_minute,
        )
        for exit_kind, sim in sims_for_entry.items():
            rand_ret = rand_by_exit[exit_kind]
            for filter_kind in FILTER_KINDS:
                if filter_kind == "F1_library" and not take_f1:
                    filtered_out[(entry.entry_kind, exit_kind, split_name)] += 1
                    continue
                is_small_pool = small_pool if filter_kind == "F1_library" else False
                trades.append(
                    TradeRecord(
                        cycle_id=entry.cycle_id,
                        symbol=entry.symbol,
                        entry_kind=entry.entry_kind,
                        exit_kind=exit_kind,
                        filter_kind=filter_kind,
                        split=split_name,
                        signal_time=entry.signal_time,
                        fill_minute=entry.fill_minute,
                        entry_price=sim["entry_price"],
                        exit_time=sim["exit_time"],
                        exit_price=sim["exit_price"],
                        exit_reason=sim["exit_reason"],
                        gross_return=sim["gross_return"],
                        cost=sim["cost"],
                        funding=sim["funding"],
                        net_return=sim["net_return"],
                        pool_size=pool_size,
                        small_pool=is_small_pool,
                        random_baseline_return=rand_ret,
                        funding_4h=sim["funding_4h"],
                        net_return_4h=sim["net_return_4h"],
                        funding_2h_neg=sim["funding_2h_neg"],
                        net_return_2h_neg=sim["net_return_2h_neg"],
                        mean_funding_bps=sim["mean_funding_bps"],
                    )
                )
        if idx % 25 == 0 or idx == len(entry_sims):
            print(
                f"[cycle_trade] pass2 {idx}/{len(entry_sims)} entries "
                f"queries={reader.query_count}/{max_queries} "
                f"cache_hits={reader.cache_hits}",
                file=sys.stderr,
                flush=True,
            )

    # Pass 3: Data revision audit (live top_watch_signals & last-7d late liquidations).
    live_rows = [dict(row) for row in await reader.fetch(LIVE_TOP_WATCH_SQL)]
    if chosen_set is not None:
        live_rows = [row for row in live_rows if row["symbol"] in chosen_set]
    e1_audit = audit_e1_against_live(all_e1_entries, live_rows, trades, cycles=cycles)

    liq_start = data_end - 7 * DAY
    raw_liq = await reader.fetch(LATE_LIQUIDATIONS_SQL, liq_start, data_end)
    liq_rows = [dict(row) for row in raw_liq]
    late_liq = summarize_late_liquidations(
        liq_rows, window_start=liq_start, window_end=data_end
    )

    part_c_summaries = summarize_part_c(
        trades,
        filtered_out_counts=filtered_out,
    )
    report_md = render_report(
        part_a=part_a,
        part_b=part_b,
        part_c_summaries=part_c_summaries,
        part_c_skips=part_c_skips,
        total_cycles=len(cycles),
        symbol_count=symbol_count,
        data_end=data_end,
        peer_forced_last_close=peer_forced_last_close,
        e1_audit=e1_audit,
        late_liq=late_liq,
    )
    write_outputs(
        out_dir,
        report_md=report_md,
        observations=observations,
        part_a=part_a,
        part_b=part_b,
        part_c_summaries=part_c_summaries,
        trades=trades,
    )
    return {
        "cycles": len(cycles),
        "symbols": symbol_count,
        "trades": len(trades),
        "queries": reader.query_count,
        "cache_hits": reader.cache_hits,
        "peer_forced_last_close": peer_forced_last_close,
        "e1_unreliable": e1_audit.unreliable,
        "out_dir": str(out_dir),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out",
        type=Path,
        required=True,
        help="Output directory for report.md and CSV files (outside the git repo)",
    )
    parser.add_argument(
        "--symbols-limit",
        type=int,
        default=None,
        help="Optional cap on distinct symbols processed (for fast smoke runs)",
    )
    parser.add_argument(
        "--max-queries",
        type=int,
        default=DEFAULT_MAX_QUERIES,
        help="Hard cap on total DB queries before aborting cleanly (default: 3000)",
    )
    parser.add_argument(
        "--query-sleep",
        type=float,
        default=DEFAULT_QUERY_SLEEP,
        help="Seconds to sleep between DB queries (default: 0.2)",
    )
    args = parser.parse_args(argv)
    if args.symbols_limit is not None and args.symbols_limit < 1:
        parser.error("--symbols-limit must be >= 1")
    if args.max_queries < 1:
        parser.error("--max-queries must be >= 1")
    if args.query_sleep < 0:
        parser.error("--query-sleep must be >= 0")
    return args


async def _async_main(args: argparse.Namespace) -> None:
    dsn = resolve_dsn()
    db = await asyncpg.connect(
        dsn,
        server_settings={
            "default_transaction_read_only": "on",
            "statement_timeout": STATEMENT_TIMEOUT,
            "application_name": "cycle_trade_research",
        },
    )
    try:
        summary = await run_research(
            db,
            args.out,
            symbols_limit=args.symbols_limit,
            max_queries=args.max_queries,
            query_sleep=args.query_sleep,
        )
    finally:
        await db.close()
    print(
        f"Done: cycles={summary['cycles']} symbols={summary['symbols']} "
        f"trades={summary['trades']} queries={summary['queries']} "
        f"cache_hits={summary['cache_hits']} "
        f"peer_forced_last_close={summary['peer_forced_last_close']} "
        f"out={summary['out_dir']}"
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()

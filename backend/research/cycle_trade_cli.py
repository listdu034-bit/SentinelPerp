"""Thin read-only CLI for the pre-registered cycle trade research study.

Usage:
    python -m backend.research.cycle_trade_cli \\
        --out /root/research/cycle-trade-20261215 [--symbols-limit N]
"""

import argparse
import asyncio
import csv
import os
import sys
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg

from backend.config.settings import get_settings
from backend.features.hourly import HOUR, floor_hour
from backend.research.cycle_trade import (
    DAY,
    ENTRY_KINDS,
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
    draw_random_peers,
    evaluate_cycle_anchors,
    evaluate_part_b,
    find_cycle_entries,
    find_primary_anchor,
    positive,
    render_report,
    simulate_short_exit,
    split_label,
    summarize_part_a,
    summarize_part_c,
)

STATEMENT_TIMEOUT = "30s"
MINUTE_CHUNK = 7 * DAY

CYCLES_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       top_at, top_price, low_at, low_price, end_at, end_reason,
       evaluated_at, rise_pct, fall_pct, hours_up, hours_down
FROM library_cycles
WHERE direction = 'up' AND status IN ('complete', 'open')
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

MINUTES_SQL = """
SELECT symbol, time, price_close, price_high, price_low,
       volume_usd, oi_usd, account_ls_ratio,
       long_liq_usd, short_liq_usd, funding_rate, basis_mark_index_bps,
       buy_volume_usd, sell_volume_usd, obi_10bps
FROM market_features_1m
WHERE symbol = $1 AND time BETWEEN $2 AND $3
ORDER BY time
"""

PEER_MINUTES_SQL = """
SELECT time, price_close, price_high, price_low, funding_rate
FROM market_features_1m
WHERE symbol = $1 AND time BETWEEN $2 AND $3
ORDER BY time
"""

ACTIVE_SYMBOLS_SQL = """
SELECT symbol
FROM feature_hourly
WHERE hour = $1 AND close > 0
ORDER BY symbol
"""


def resolve_dsn() -> str:
    env_dsn = os.environ.get("DATABASE_URL")
    if env_dsn:
        return env_dsn
    return get_settings().database_url.get_secret_value()


async def fetch_hourly(
    db: asyncpg.Connection,
    symbol: str,
    start: datetime,
    end: datetime,
) -> list[dict[str, Any]]:
    if end < start:
        return []
    rows = await db.fetch(HOURLY_SQL, symbol, start, end)
    return [dict(row) for row in rows]


async def fetch_minutes_chunked(
    db: asyncpg.Connection,
    symbol: str,
    start: datetime,
    end: datetime,
    *,
    sql: str = MINUTES_SQL,
) -> list[dict[str, Any]]:
    """Bounded per-symbol minute reads in <=7d chunks."""
    if end < start:
        return []
    result: list[dict[str, Any]] = []
    cursor = start
    while cursor <= end:
        stop = min(end, cursor + MINUTE_CHUNK - MINUTE)
        rows = await db.fetch(sql, symbol, cursor, stop)
        result.extend(dict(row) for row in rows)
        cursor = stop + MINUTE
    return result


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
        "status_7d",
        "max_further_rise_7d",
        "new_high_10_7d",
        "max_fall_7d",
        "end_return_7d",
        "short_funding_7d",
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
            else:
                row[f"max_further_rise_{suffix}"] = out.max_further_rise
                row[f"new_high_10_{suffix}"] = int(out.new_high_10)
                row[f"max_fall_{suffix}"] = out.max_fall
                row[f"end_return_{suffix}"] = out.end_return
                row[f"short_funding_{suffix}"] = out.short_funding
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
        if trade.random_baseline_return is None:
            raw["random_baseline_return"] = ""
        c_trade_rows.append(raw)
    _write_csv(out_dir / "part_c_trades.csv", c_trade_fields, c_trade_rows)


async def run_research(
    db: asyncpg.Connection,
    out_dir: Path,
    *,
    symbols_limit: int | None = None,
) -> dict[str, Any]:
    """Execute the read-only study one cycle at a time and write outputs."""
    await db.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")

    max_hour = await db.fetchval(DATA_END_SQL)
    data_end = (
        max_hour + HOUR
        if max_hour is not None
        else datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    )

    cycles = [dict(row) for row in await db.fetch(CYCLES_SQL)]
    if symbols_limit is not None:
        chosen_symbols = sorted({row["symbol"] for row in cycles})[:symbols_limit]
        chosen_set = set(chosen_symbols)
        cycles = [row for row in cycles if row["symbol"] in chosen_set]

    symbol_count = len({row["symbol"] for row in cycles})
    observations: list[AnchorObservation] = []
    primary_observations: list[AnchorObservation] = []
    entry_sims: list[tuple[EntrySignal, dict[str, dict[str, Any]]]] = []
    part_c_skips: Counter = Counter()

    # Pass 1: Process one cycle at a time with bounded per-symbol queries.
    for index, cycle in enumerate(cycles, start=1):
        symbol = cycle["symbol"]
        start_at = cycle["start_at"]
        trigger_at = cycle["trigger_at"]
        end_hint = cycle.get("end_at") or cycle.get("evaluated_at") or data_end

        hourly_start = start_at - 7 * DAY
        hourly_end = min(data_end, max(trigger_at + 37 * DAY, end_hint + 7 * DAY))
        hourly_bars = await fetch_hourly(db, symbol, hourly_start, hourly_end)

        primary_preview = find_primary_anchor(hourly_bars, start_at, trigger_at)
        min_start = min(start_at - HOUR, trigger_at - DAY - 2 * HOUR)
        primary_end = (
            primary_preview.time + 7 * DAY
            if primary_preview is not None
            else trigger_at + 14 * DAY
        )
        min_end = min(data_end, max(trigger_at + 14 * DAY, primary_end))
        minute_bars = await fetch_minutes_chunked(db, symbol, min_start, min_end)

        primary_obs, secondary_obs = evaluate_cycle_anchors(
            cycle,
            hourly_bars,
            minute_bars,
            data_end=data_end,
        )
        # If secondary anchor fell late enough that its 7d horizon exceeded min_end,
        # load only the missing tail and re-evaluate secondary anchor cleanly.
        if (
            secondary_obs.anchor is not None
            and secondary_obs.anchor_status == "ok"
            and secondary_obs.anchor.time + 7 * DAY > min_end
            and min_end < data_end
        ):
            tail_end = min(data_end, secondary_obs.anchor.time + 7 * DAY)
            tail = await fetch_minutes_chunked(db, symbol, min_end + MINUTE, tail_end)
            minute_bars.extend(tail)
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

        for entry_kind in ENTRY_KINDS:
            entry = entries.get(entry_kind)
            if entry is None:
                continue
            needed_end = min(data_end, entry.fill_minute + HOLD_HOURS * HOUR)
            if needed_end > min_end:
                tail = await fetch_minutes_chunked(
                    db, symbol, min_end + MINUTE, needed_end
                )
                minute_bars.extend(tail)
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

        if index % 25 == 0 or index == len(cycles):
            print(
                f"[cycle_trade] processed {index}/{len(cycles)} cycles",
                file=sys.stderr,
                flush=True,
            )

    # Pass 2: Aggregate Part A, Part B, and Part C (with bounded random-short peers).
    part_a = summarize_part_a(observations)
    part_b = evaluate_part_b(primary_observations)

    active_by_hour: dict[datetime, list[str]] = {}
    random_cache: dict[tuple[str, datetime, str], float | None] = {}

    async def get_active_symbols(hour: datetime) -> list[str]:
        if hour not in active_by_hour:
            rows = await db.fetch(ACTIVE_SYMBOLS_SQL, hour)
            active_by_hour[hour] = [row["symbol"] for row in rows]
        return active_by_hour[hour]

    async def random_short_baselines_for_fill(
        trade_symbol: str,
        fill_minute: datetime,
        exit_kinds: list[str],
    ) -> dict[str, float | None]:
        missing_exits = [
            ek
            for ek in exit_kinds
            if (trade_symbol, fill_minute, ek) not in random_cache
        ]
        if missing_exits:
            candidates = await get_active_symbols(floor_hour(fill_minute))
            permuted = draw_random_peers(
                trade_symbol,
                fill_minute,
                candidates,
                count=len(candidates),
                seed=SEED,
            )
            end = min(data_end, fill_minute + HOLD_HOURS * HOUR)
            returns_by_exit: dict[str, list[float]] = {ek: [] for ek in missing_exits}
            for peer in permuted:
                if all(
                    len(returns_by_exit[ek]) >= RANDOM_SHORT_PEERS
                    for ek in missing_exits
                ):
                    break
                bars = await fetch_minutes_chunked(
                    db,
                    peer,
                    fill_minute,
                    end,
                    sql=PEER_MINUTES_SQL,
                )
                has_fill = any(
                    row["time"] == fill_minute and positive(row.get("price_close"))
                    for row in bars
                )
                if not has_fill:
                    continue
                for ek in missing_exits:
                    if len(returns_by_exit[ek]) >= RANDOM_SHORT_PEERS:
                        continue
                    sim, _ = simulate_short_exit(
                        fill_minute=fill_minute,
                        exit_kind=ek,
                        minute_bars=bars,
                        data_end=data_end,
                    )
                    if sim is not None:
                        returns_by_exit[ek].append(sim["net_return"])
            for ek in missing_exits:
                vals = returns_by_exit[ek]
                random_cache[(trade_symbol, fill_minute, ek)] = (
                    float(sum(vals) / len(vals)) if vals else None
                )
        return {ek: random_cache[(trade_symbol, fill_minute, ek)] for ek in exit_kinds}

    trades: list[TradeRecord] = []
    filtered_out: Counter = Counter()

    for entry, sims_for_entry in entry_sims:
        split_name = split_label(entry.fill_minute, split_at=HOLDOUT_SPLIT)
        take_f1, pool_size, small_pool = apply_f1_library_filter(
            entry,
            primary_observations,
            min_pool=POOL_MIN_SIZE,
        )
        rand_by_exit = await random_short_baselines_for_fill(
            entry.symbol,
            entry.fill_minute,
            list(sims_for_entry.keys()),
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
                    )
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
    args = parser.parse_args(argv)
    if args.symbols_limit is not None and args.symbols_limit < 1:
        parser.error("--symbols-limit must be >= 1")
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
        )
    finally:
        await db.close()
    print(
        f"Done: cycles={summary['cycles']} symbols={summary['symbols']} "
        f"trades={summary['trades']} out={summary['out_dir']}"
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()

"""Read-only consensus strategy report. See docs/STRATEGY_BACKTEST.md."""

import argparse
import asyncio
import csv
import json
import os
from collections import Counter, defaultdict
from dataclasses import asdict, fields
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from uuid import UUID

import asyncpg
import numpy as np

from backend.library.consensus import BACKTEST_START
from backend.library.consensus_service import (
    HOURLY_SQL,
    MODES_QUERY,
    STATEMENT_TIMEOUT_SQL,
    _assemble_chunked,
    _columns_from_records,
)
from backend.opportunities.features import HISTORY
from backend.strategy.backtest import (
    HOUR,
    START_EQUITY,
    Bar,
    Costs,
    Trade,
    eligible_index,
    evaluate_training,
    extract_signals,
    merge_signals,
    metrics,
    random_signals,
    replay,
    select_parameters,
    split_period,
)

CONDITIONS_SQL = """
SELECT id, name, side, clauses, enabled
FROM consensus_conditions
WHERE run_id = (
    SELECT id FROM consensus_runs
    WHERE status = 'completed'
    ORDER BY created_at DESC, id DESC
    LIMIT 1
)
ORDER BY id
"""
MINUTES_SQL = """
SELECT time, price_close FROM market_features_1m
WHERE symbol = $1 AND time >= $2 AND time <= $3 AND is_final IS TRUE
ORDER BY time
"""
FOLLOWUP = 74 * HOUR
TRADE_COLUMNS = (
    "half",
    "symbol",
    "side",
    "condition",
    "signal_hour",
    *(field.name for field in fields(Trade) if field.name != "signal"),
)
EQUITY_COLUMNS = (
    "half",
    "hour",
    "equity",
    "mark_to_market_equity",
    "random_median_equity",
    "random_median_mark_to_market_equity",
)


async def load_conditions(conn, selection):
    async with conn.transaction(readonly=True):
        await conn.execute(STATEMENT_TIMEOUT_SQL)
        rows = await conn.fetch(CONDITIONS_SQL)
    conditions = [dict(row) for row in rows]
    if selection == "enabled":
        conditions = [row for row in conditions if row["enabled"]]
    elif selection != "all":
        missing = selection.difference(row["id"] for row in conditions)
        if missing:
            ids = ", ".join(sorted(map(str, missing)))
            raise ValueError(f"最新已完成批次找不到条件 {ids}")
        conditions = [row for row in conditions if row["id"] in selection]
    for row in conditions:
        if isinstance(row["clauses"], str):
            row["clauses"] = json.loads(row["clauses"])
    return conditions


async def minute_prices(conn, symbol, start, end):
    if not timedelta(0) <= end - start < HOUR:
        raise ValueError("分钟价格查询范围必须小于一小时")
    async with conn.transaction(readonly=True):
        await conn.execute(STATEMENT_TIMEOUT_SQL)
        rows = await conn.fetch(MINUTES_SQL, symbol, start, end)
    return tuple((row["time"], row["price_close"]) for row in rows)


async def load_hourly(conn, start, end):
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        await conn.execute(STATEMENT_TIMEOUT_SQL)
        rows = await conn.fetch(HOURLY_SQL, start, end)
        modes = await conn.fetch(MODES_QUERY)
    return [rows, modes]


def report_data(payload, conditions, start, end, data_end):
    if end is not None:
        end = max(start, min(end, data_end))
    rows, modes = payload
    payload.clear()
    columns = _columns_from_records(rows)
    del rows
    frame = _assemble_chunked(columns, modes)
    if frame.empty:
        return end or start, [], frame.index, {}
    eligible = eligible_index(frame, start, end or data_end)
    if end is None:
        end = eligible.get_level_values("hour").max() + HOUR if len(eligible) else start
    signals = extract_signals(frame, conditions, start, end)
    del frame
    symbols = {row.symbol for row in signals}
    bars = {
        (hour, symbol): Bar(close, high, low, funding)
        for hour, symbol, close, high, low, funding in zip(
            *(
                columns[name]
                for name in ("hour", "symbol", "close", "high", "low", "funding_avg")
            ),
            strict=True,
        )
        if symbol in symbols and hour >= start
    }
    return end, signals, eligible, bars


def baseline(result, eligible, bars, minutes, start, end, params, costs, seed):
    symbols = {trade.signal.symbol for trade in result.trades}
    by_symbol = defaultdict(list)
    for hour, symbol in eligible:
        if symbol in symbols:
            by_symbol[symbol].append(hour)
    returns = []
    curves = []
    for offset in range(50):
        signals = random_signals(result.trades, by_symbol, seed + offset)
        random_run = replay(signals, bars, minutes, start, end, params, costs)
        returns.append(metrics(random_run)["net_return"])
        curves.append([(equity, marked) for _, equity, marked in random_run.equity])
    return np.percentile(returns, (5, 50, 95)), np.median(curves, axis=0)


def number(value):
    if value is None:
        return "—"
    return "∞" if np.isposinf(value) else f"{value:.2f}"


def percent(value):
    return f"{value:.2f}%"


def write_csv(out, halves):
    out.mkdir(parents=True, exist_ok=True)
    with (out / "trades.csv").open("w", encoding="utf-8", newline="") as trade_file:
        writer = csv.DictWriter(trade_file, fieldnames=TRADE_COLUMNS)
        writer.writeheader()
        for half, result, _band, _curve in halves:
            for trade in result.trades:
                row = asdict(trade)
                signal = row.pop("signal")
                signal_hour = signal.pop("hour")
                writer.writerow(
                    dict(half=half, signal_hour=signal_hour, **signal, **row)
                )
    with (out / "equity.csv").open("w", encoding="utf-8", newline="") as equity_file:
        writer = csv.writer(equity_file)
        writer.writerow(EQUITY_COLUMNS)
        for half, result, _band, curve in halves:
            for row, median in zip(result.equity, curve, strict=True):
                writer.writerow((half, *row, *median))


def print_grid(training):
    print("\n## 前半段参数")
    print("| 止损 | 止盈 | 持仓小时 | 交易数 | 胜率 | 净收益 | 最大回撤 | 盈亏比 |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for params, row in training.items():
        print(
            f"| {params.sl:.0%} | {params.tp:.0%} | {params.hold} | {row['trades']} | "
            f"{percent(row['win_rate'])} | {percent(row['net_return'])} | "
            f"{percent(row['drawdown'])} | {number(row['profit_factor'])} |"
        )


def print_half(half, result, band):
    row = metrics(result)
    print(
        f"- {half}交易 {row['trades']} 笔，胜率 {percent(row['win_rate'])}，"
        f"平均盈利 {percent(row['avg_win'])}，平均亏损 {percent(row['avg_loss'])}，"
        f"净收益 {percent(row['net_return'])}，最大回撤 {percent(row['drawdown'])}，"
        f"盈亏比 {number(row['profit_factor'])}，平均持仓 {row['avg_hold']:.2f} 小时。"
    )
    exits = "、".join(
        f"{label} {row['exits'][reason]}"
        for reason, label in (("sl", "止损"), ("tp", "止盈"), ("time", "到期"))
    )
    skipped = "、".join(
        f"{reason} {count}" for reason, count in sorted(row["skipped"].items()) if count
    )
    print(
        f"  跳过 {skipped or '0'}。出场 {exits}。"
        f"手续费 {row['fees']:.2f} USDT，资金费 {row['funding']:.2f} USDT，"
        f"缺失资金费 {row['missing_funding']} 仓位小时，"
        f"期末未平仓 {row['open_positions']} 笔。"
    )
    low, median, high = map(percent, band)
    print(f"  随机入场中位数 {median}，5–95% 区间 {low} 至 {high}。")


def print_breakdown(title, groups, trades, key):
    print(f"\n### {title}")
    print("| 分组 | 交易数 | 胜率 | 净盈亏（USDT） | 净收益贡献 |")
    print("|---|---:|---:|---:|---:|")
    for value, label in groups:
        subset = [trade for trade in trades if key(trade) == value]
        net = sum(trade.net_usdt for trade in subset)
        wins = sum(trade.net_usdt > 0 for trade in subset)
        win_rate = 100 * wins / len(subset) if subset else 0
        print(
            f"| {label} | {len(subset)} | {percent(win_rate)} | {net:.2f} | "
            f"{percent(100 * net / START_EQUITY)} |"
        )


def condition_label(condition):
    name = " ".join(condition["name"].split()).replace("|", "\\|")
    return f"{name} (`{condition['id']}`)"


def report(args, conditions, payload, data_end, minutes):
    end, signals, eligible, bars = report_data(
        payload, conditions, args.start, args.end, data_end
    )
    midpoint = split_period(args.start, end)
    costs = Costs(args.fee, args.slippage)
    raw_counts = Counter(signal.condition for signal in signals)
    _, merged = merge_signals(signals)
    print("# 共识信号策略回测")
    print(
        f"\nUTC 信号范围 [{args.start.isoformat()}, {end.isoformat()})，"
        f"切分点 {midpoint.isoformat()}。"
    )
    print(
        f"单边手续费 {args.fee:.3%}，单边滑点 {args.slippage:.3%}，"
        "每仓位小时资金费按费率的 1/8 计。"
    )
    print(f"条件数 {len(conditions)}，原始信号数 {len(signals)}。")
    for condition in conditions:
        cid = str(condition["id"])
        side = "多" if condition["side"] == "long" else "空"
        print(
            f"- {condition_label(condition)} · {side} · "
            f"信号 {raw_counts[cid]} · 合并 {merged[cid]}"
        )

    first_signals = [signal for signal in signals if signal.hour < midpoint]
    training = evaluate_training(signals, bars, minutes, args.start, midpoint, costs)
    print_grid(training)
    params = select_parameters(training)
    if params is None:
        print("\n## 后半段结果\n\n满足前半段至少 20 笔交易的参数组为 0。")
        write_csv(args.out, [])
        return

    print(
        f"\n## 后半段结果\n\n止损 {params.sl:.0%}，止盈 {params.tp:.0%}，"
        f"最长持仓 {params.hold} 小时。"
    )
    hours = eligible.get_level_values("hour")
    halves = []
    for half, selected, universe, start, replay_end in (
        ("前半段", first_signals, eligible[hours < midpoint], args.start, midpoint),
        (
            "后半段",
            [signal for signal in signals if signal.hour >= midpoint],
            eligible[hours >= midpoint],
            midpoint,
            min(data_end, end + FOLLOWUP),
        ),
    ):
        result = replay(selected, bars, minutes, start, replay_end, params, costs)
        band, curve = baseline(
            result, universe, bars, minutes, start, replay_end, params, costs, args.seed
        )
        halves.append((half, result, band, curve))
    print_half(*halves[1][:3])
    print("\n## 按半段拆分")
    print_half(*halves[0][:3])
    print_half(*halves[1][:3])

    _, headline, band, _ = halves[1]
    print_breakdown(
        "后半段按方向拆分",
        (("long", "多"), ("short", "空")),
        headline.trades,
        lambda trade: trade.signal.side,
    )
    print_breakdown(
        "后半段按条件拆分",
        ((str(row["id"]), condition_label(row)) for row in conditions),
        headline.trades,
        lambda trade: trade.signal.condition,
    )
    row = metrics(headline)
    print(
        f"\n后半段净收益 {percent(row['net_return'])}，随机入场中位数 "
        f"{percent(band[1])}，最大回撤 {percent(row['drawdown'])}。"
    )
    write_csv(args.out, halves)


def utc_hour(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    stamp = stamp.astimezone(timezone.utc)
    if stamp != stamp.replace(minute=0, second=0, microsecond=0):
        raise argparse.ArgumentTypeError("时间须对齐 UTC 整点")
    return stamp


def condition_selection(value):
    if value in {"all", "enabled"}:
        return value
    return {UUID(item.strip()) for item in value.split(",")}


def rate(value):
    value = float(value)
    if not 0 <= value < 1:
        raise argparse.ArgumentTypeError("费率须在 [0, 1) 内")
    return value


async def run(args, dsn):
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    data_end = min(now, args.end + FOLLOWUP) if args.end else now
    conn = await asyncpg.connect(dsn)
    try:
        conditions = await load_conditions(conn, args.conditions)
        payload = await load_hourly(conn, args.start - HISTORY, data_end)
        loop = asyncio.get_running_loop()

        @lru_cache(maxsize=8192)
        def minutes(symbol, start, end):
            task = asyncio.run_coroutine_threadsafe(
                minute_prices(conn, symbol, start, end), loop
            )
            return task.result()

        await asyncio.to_thread(report, args, conditions, payload, data_end, minutes)
    finally:
        await conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--conditions", type=condition_selection, default="enabled")
    parser.add_argument("--fee", type=rate, default=Costs().fee)
    parser.add_argument("--slippage", type=rate, default=Costs().slippage)
    parser.add_argument("--start", type=utc_hour, default=BACKTEST_START)
    parser.add_argument("--end", type=utc_hour, default=None)
    parser.add_argument("--out", type=Path, default=Path("/tmp/strategy-backtest"))
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    if args.end is not None and args.start >= args.end:
        parser.error("--start 必须早于 --end")
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        parser.error("请设置 DATABASE_URL")
    try:
        asyncio.run(run(args, dsn))
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()

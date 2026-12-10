"""Historical consensus signal replay. All market data is supplied by the caller."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import product
from math import isfinite
from random import Random
from statistics import mean

from backend.library.consensus import (
    _starts_from_mask,
    condition_mask,
    labelled_mask,
)

HOUR = timedelta(hours=1)
ENTRY_DELAY = HOUR + timedelta(minutes=14)
ENTRY_GRACE = timedelta(minutes=5)
START_EQUITY = 10_000.0
DAILY_LIMIT = 0.03


@dataclass(frozen=True)
class Parameters:
    sl: float
    tp: float
    hold: int


GRID = tuple(
    Parameters(*values)
    for values in product((0.05, 0.08, 0.12), (0.10, 0.15, 0.20, 0.30), (24, 48, 72))
)


@dataclass(frozen=True)
class Costs:
    fee: float = 0.0005
    slippage: float = 0.001


@dataclass(frozen=True)
class Signal:
    hour: datetime
    symbol: str
    side: str
    condition: str


@dataclass(frozen=True)
class Bar:
    close: float = float("nan")
    high: float = float("nan")
    low: float = float("nan")
    funding: float = float("nan")


@dataclass
class Position:
    signal: Signal
    entry_time: datetime
    entry_price: float
    notional: float
    mark: float
    funding: float = 0.0

    @property
    def direction(self):
        return 1 if self.signal.side == "long" else -1

    def gross_return(self, price):
        return self.direction * (price / self.entry_price - 1)


@dataclass(frozen=True)
class Trade:
    signal: Signal
    entry_time: datetime
    entry_price: float
    exit_time: datetime
    exit_price: float
    reason: str
    gross_pct: float
    fees: float
    funding: float
    net_usdt: float
    net_pct: float
    equity_after: float


@dataclass
class Result:
    trades: list[Trade]
    skipped: Counter
    equity: list[tuple]
    missing_funding: int
    open_positions: int
    fees: float
    funding: float


def eligible_index(frame, start, end):
    hours = frame.index.get_level_values("hour")
    return frame.index[labelled_mask(frame, start) & (hours < end)]


def extract_signals(frame, conditions, start, end):
    hours = frame.index.get_level_values("hour")
    universe = labelled_mask(frame, start) & (hours < end)
    signals = []
    for condition in conditions:
        hits = universe & condition_mask(frame, condition["clauses"])
        signals.extend(
            Signal(hour, symbol, condition["side"], str(condition["id"]))
            for hour, symbol in _starts_from_mask(frame, hits)
        )
    return signals


def merge_signals(signals):
    winners = {}
    merged = Counter()
    for signal in sorted(
        signals, key=lambda row: (row.hour, row.symbol, row.condition)
    ):
        key = signal.hour, signal.symbol
        if key in winners:
            merged[signal.condition] += 1
        else:
            winners[key] = signal
    return list(winners.values()), merged


def split_period(start, end):
    return start + ((end - start) // HOUR // 2) * HOUR


def select_parameters(training):
    candidates = [params for params in training if training[params]["trades"] >= 20]
    if not candidates:
        return None
    return max(
        candidates,
        key=lambda params: (
            training[params]["net_return"],
            -training[params]["drawdown"],
        ),
    )


def evaluate_training(signals, bars, minutes, start, midpoint, costs):
    first_signals = [signal for signal in signals if start <= signal.hour < midpoint]
    return {
        params: metrics(
            replay(first_signals, bars, minutes, start, midpoint, params, costs)
        )
        for params in GRID
    }


def random_signals(trades, eligible_hours, seed):
    rng = Random(seed)
    return [
        Signal(
            rng.choice(eligible_hours[trade.signal.symbol]),
            trade.signal.symbol,
            trade.signal.side,
            trade.signal.condition,
        )
        for trade in trades
    ]


def valid_price(value):
    return value is not None and isfinite(value) and value > 0


def entry_at(signal, minutes):
    target = signal.hour + ENTRY_DELAY
    for stamp, price in minutes(signal.symbol, target, target + ENTRY_GRACE):
        if valid_price(price):
            return stamp, price
    return target, None


def hour_exit(position, bar, hour, params, minutes):
    """Return the exit timestamp, pre-slippage fill and exit reason, if any."""
    end = hour + HOUR
    last_in_hour = end - timedelta(microseconds=1)
    entry_hour = position.entry_time >= hour
    stop = position.entry_price * (1 - position.direction * params.sl)
    profit = position.entry_price * (1 + position.direction * params.tp)
    adverse, favorable = (bar.low, bar.high)
    if position.direction < 0:
        adverse, favorable = favorable, adverse
    stop_hit = valid_price(adverse) and position.direction * (adverse - stop) <= 0
    profit_hit = (
        valid_price(favorable) and position.direction * (favorable - profit) >= 0
    )
    if entry_hour or (stop_hit and profit_hit):
        first = position.entry_time + timedelta(minutes=1) if entry_hour else hour
        for stamp, price in minutes(position.signal.symbol, first, last_in_hour):
            if valid_price(price):
                if position.direction * (price - stop) <= 0:
                    return stamp, stop, "sl"
                if position.direction * (price - profit) >= 0:
                    return stamp, profit, "tp"
    if not entry_hour:
        if stop_hit:
            return last_in_hour, stop, "sl"
        if profit_hit:
            return last_in_hour, profit, "tp"
    if end >= position.entry_time + params.hold * HOUR and valid_price(bar.close):
        return last_in_hour, bar.close, "time"
    return None


def close_trade(position, decision, costs, equity):
    stamp, fill, reason = decision
    exit_price = fill * (1 - position.direction * costs.slippage)
    gross = position.gross_return(exit_price)
    exit_fee = position.notional * (exit_price / position.entry_price) * costs.fee
    fees = position.notional * costs.fee + exit_fee
    net = position.notional * gross - fees - position.funding
    return Trade(
        position.signal,
        position.entry_time,
        position.entry_price,
        stamp,
        exit_price,
        reason,
        100 * gross,
        fees,
        position.funding,
        net,
        100 * net / position.notional,
        equity + net,
    )


def replay(signals, bars, minutes, start, end, params, costs=Costs()):
    """Replay [start, end) in UTC. Minute lookups return ordered inclusive ranges."""
    signals, merged = merge_signals(signals)
    skipped = Counter({"merged": sum(merged.values())})
    schedule = defaultdict(list)
    for signal in signals:
        target = signal.hour + ENTRY_DELAY
        hour = signal.hour + HOUR
        if start <= target < end:
            schedule[hour].append(signal)
        else:
            skipped["outside_window"] += 1

    result = Result([], skipped, [], 0, 0, 0.0, 0.0)
    positions = {}
    equity = day_start = START_EQUITY
    loss_limit_hit = False
    hour = start
    empty_bar = Bar()
    while hour < end:
        if hour.hour == 0:
            day_start = equity
            loss_limit_hit = False
        exits = {}

        def check(position):
            symbol = position.signal.symbol
            bar = bars.get((hour, symbol), empty_bar)
            if isfinite(bar.funding):
                funding = position.direction * position.notional * bar.funding / 8
                position.funding += funding
                result.funding += funding
            else:
                result.missing_funding += 1
            decision = hour_exit(position, bar, hour, params, minutes)
            if decision is not None:
                exits[symbol] = decision

        def settle(through):
            nonlocal equity, loss_limit_hit
            due = sorted(
                (decision[0], symbol)
                for symbol, decision in exits.items()
                if decision[0] <= through
            )
            for _, symbol in due:
                position = positions.pop(symbol)
                trade = close_trade(position, exits.pop(symbol), costs, equity)
                result.trades.append(trade)
                result.fees += trade.fees - position.notional * costs.fee
                equity = trade.equity_after
                loss_limit_hit |= equity <= day_start * (1 - DAILY_LIMIT)

        for position in positions.values():
            check(position)

        entries = [(entry_at(signal, minutes), signal) for signal in schedule[hour]]
        entries.sort(key=lambda item: (item[0][0], item[1].symbol))
        for (stamp, price), signal in entries:
            settle(stamp)
            if signal.symbol in positions:
                skipped["open"] += 1
            elif len(positions) >= 5:
                skipped["full"] += 1
            elif loss_limit_hit:
                skipped["daily_loss_limit"] += 1
            elif price is None:
                skipped["no_entry_price"] += 1
            elif equity <= 0:
                skipped["no_equity"] += 1
            else:
                direction = 1 if signal.side == "long" else -1
                fill = price * (1 + direction * costs.slippage)
                position = Position(signal, stamp, fill, equity * 0.10, price)
                positions[signal.symbol] = position
                result.fees += position.notional * costs.fee
                check(position)

        settle(hour + HOUR)
        marked = equity
        for symbol, position in positions.items():
            close = bars.get((hour, symbol), empty_bar).close
            if valid_price(close):
                position.mark = close
            unrealized = position.gross_return(position.mark) - costs.fee
            marked += position.notional * unrealized
            marked -= position.funding
        result.equity.append((hour, equity, marked))
        hour += HOUR
    result.open_positions = len(positions)
    return result


def metrics(result):
    trades = result.trades
    wins = [trade.net_pct for trade in trades if trade.net_usdt > 0]
    losses = [trade.net_pct for trade in trades if trade.net_usdt < 0]
    gains = sum(trade.net_usdt for trade in trades if trade.net_usdt > 0)
    lost = -sum(trade.net_usdt for trade in trades if trade.net_usdt < 0)
    peak = START_EQUITY
    drawdown = 0.0
    for _, _, marked in result.equity:
        peak = max(peak, marked)
        drawdown = max(drawdown, 100 * (1 - marked / peak))
    return {
        "trades": len(trades),
        "win_rate": 100 * len(wins) / len(trades) if trades else 0.0,
        "avg_win": mean(wins) if wins else 0.0,
        "avg_loss": mean(losses) if losses else 0.0,
        "net_return": 100 * (gains - lost) / START_EQUITY,
        "drawdown": drawdown,
        "profit_factor": gains / lost if lost else (float("inf") if gains else None),
        "avg_hold": mean(
            (trade.exit_time - trade.entry_time) / HOUR for trade in trades
        )
        if trades
        else 0.0,
        "skipped": result.skipped,
        "exits": Counter(trade.reason for trade in trades),
        "fees": result.fees,
        "funding": result.funding,
        "missing_funding": result.missing_funding,
        "open_positions": result.open_positions,
    }

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from backend.strategy.backtest import (
    ENTRY_DELAY,
    HOUR,
    START_EQUITY,
    Bar,
    Costs,
    Parameters,
    Signal,
    evaluate_training,
    extract_signals,
    merge_signals,
    metrics,
    random_signals,
    replay,
    select_parameters,
    split_period,
)

START = datetime(2026, 11, 5, tzinfo=timezone.utc)
ENTRY = START + ENTRY_DELAY
MINUTE = timedelta(minutes=1)
PARAMS = Parameters(0.08, 0.15, 24)
FREE = Costs(0, 0)


def signal(hour=START, symbol="AAA", side="long"):
    return Signal(hour, symbol, side, "1")


def prices(rows):
    def read(symbol, start, end):
        return sorted(
            (stamp, price)
            for (name, stamp), price in rows.items()
            if name == symbol and start <= stamp <= end
        )

    return read


@pytest.mark.parametrize(
    ("side", "reason", "level"),
    [
        ("long", "sl", 0.92),
        ("long", "tp", 1.15),
        ("long", "time", None),
        ("short", "sl", 1.08),
        ("short", "tp", 0.85),
        ("short", "time", None),
    ],
)
def test_fills_costs_and_funding(side, reason, level):
    direction = 1 if side == "long" else -1
    costs = Costs()
    entry = 100 * (1 + direction * costs.slippage)
    bars = {
        (START + offset * HOUR, "AAA"): Bar(100, 101, 99, 0.008)
        for offset in range(1, 26)
    }
    touched = {
        ("long", "sl"): Bar(100, 101, 80, 0.008),
        ("long", "tp"): Bar(100, 120, 99, 0.008),
        ("short", "sl"): Bar(100, 120, 99, 0.008),
        ("short", "tp"): Bar(100, 101, 80, 0.008),
    }
    if reason != "time":
        bars[START + 2 * HOUR, "AAA"] = touched[side, reason]
    else:
        bars[START + 25 * HOUR, "AAA"] = Bar(102, 103, 99, 0.008)
    result = replay(
        [signal(side=side)],
        bars,
        prices({("AAA", ENTRY): 100}),
        START,
        START + 26 * HOUR,
        PARAMS,
        costs,
    )
    (trade,) = result.trades
    exit_price = (entry * level if level is not None else 102) * (
        1 - direction * costs.slippage
    )
    fee = 1000 * (1 + exit_price / entry) * costs.fee
    funding = direction * (25 if reason == "time" else 2)
    gross = direction * (exit_price / entry - 1)
    assert trade.reason == reason
    assert trade.entry_price == pytest.approx(entry)
    assert trade.exit_price == pytest.approx(exit_price)
    assert trade.fees == pytest.approx(fee)
    assert trade.funding == pytest.approx(funding)
    assert trade.net_usdt == pytest.approx(1000 * gross - fee - funding)
    assert trade.equity_after == pytest.approx(START_EQUITY + trade.net_usdt)
    assert trade.exit_time >= ENTRY + (24 if reason == "time" else 0) * HOUR


@pytest.mark.parametrize(
    ("closes", "reason"), [([116, 90], "tp"), ([90, 116], "sl"), ([], "sl")]
)
def test_double_touch(closes, reason):
    hour = START + 2 * HOUR
    rows = {("AAA", ENTRY): 100}
    rows.update({("AAA", hour + i * MINUTE): price for i, price in enumerate(closes)})
    result = replay(
        [signal()],
        {(hour, "AAA"): Bar(100, 120, 80)},
        prices(rows),
        START,
        hour + HOUR,
        PARAMS,
        FREE,
    )
    (trade,) = result.trades
    assert trade.reason == reason
    assert trade.exit_price == pytest.approx(115 if reason == "tp" else 92)
    assert result.missing_funding == 2


def test_entry_hour_and_entry_grace():
    actual = ENTRY + 5 * MINUTE
    rows = {
        ("AAA", ENTRY - MINUTE): 80,
        ("AAA", actual): 100,
        ("AAA", actual + MINUTE): 120,
        ("BBB", actual + MINUTE): 100,
        ("CCC", ENTRY): 100,
    }
    bars = {
        (START + HOUR, "AAA"): Bar(120, 125, 80),
        (START + HOUR, "CCC"): Bar(100, 125, 80),
    }
    result = replay(
        [signal(), signal(symbol="BBB"), signal(symbol="CCC")],
        bars,
        prices(rows),
        START,
        START + 2 * HOUR,
        PARAMS,
        FREE,
    )
    (trade,) = result.trades
    assert trade.entry_time == actual
    assert trade.exit_time == actual + MINUTE
    assert trade.reason == "tp"
    assert result.open_positions == 1
    assert result.skipped["no_entry_price"] == 1


def test_position_limits_and_mark_to_market():
    signals = [signal(symbol=f"S{i}") for i in range(6)]
    signals.append(signal(hour=START + HOUR, symbol="S0"))
    rows = {(row.symbol, row.hour + ENTRY_DELAY): 100 for row in signals}
    bars = {(START + HOUR, f"S{i}"): Bar(90, 100, 90) for i in range(5)}
    result = replay(signals, bars, prices(rows), START, START + 3 * HOUR, PARAMS, FREE)
    assert result.skipped["full"] == 1
    assert result.skipped["open"] == 1
    assert result.open_positions == 5
    assert metrics(result)["net_return"] == 0
    assert metrics(result)["drawdown"] == pytest.approx(5)


def test_daily_stop_and_utc_reset():
    signals = [signal(START + 20 * HOUR, f"S{i}") for i in range(4)]
    signals += [signal(START + 22 * HOUR, "BLOCK"), signal(START + 23 * HOUR, "OK")]
    rows = {(row.symbol, row.hour + ENTRY_DELAY): 100 for row in signals}
    bars = {(START + 22 * HOUR, f"S{i}"): Bar(92, 101, 90) for i in range(4)}
    rows["OK", START + 23 * HOUR + ENTRY_DELAY + MINUTE] = 120
    result = replay(signals, bars, prices(rows), START, START + 25 * HOUR, PARAMS, FREE)
    assert len(result.trades) == 5
    assert result.skipped["daily_loss_limit"] == 1
    assert result.trades[-1].signal.symbol == "OK"
    assert result.trades[-1].net_usdt == pytest.approx((10_000 - 320) * 0.10 * 0.15)


def test_episode_starts_and_merges_in_id_order():
    hours = pd.date_range(START, periods=27, freq="h")
    index = pd.MultiIndex.from_product([hours, ["AAA"]], names=["hour", "symbol"])
    frame = pd.DataFrame(
        {
            "eligible": True,
            "up20": [None] + [False] * 26,
            "down20": False,
            "oi6": 1.0,
        },
        index=index,
    )
    clauses = [{"feature": "oi6", "op": ">=", "value": 0.2}]
    conditions = [
        {"id": "b", "side": "short", "clauses": clauses},
        {"id": "a", "side": "long", "clauses": clauses},
    ]
    signals = extract_signals(frame, conditions, START, hours[-1] + HOUR)
    winners, merged = merge_signals(signals)
    assert [row.hour for row in winners] == [hours[1], hours[25]]
    assert all(row.side == "long" for row in winners)
    assert merged == {"b": 2}


def test_split_and_training_never_reads_second_half():
    end = START + 17 * HOUR
    middle = split_period(START, end)
    assert middle == START + 8 * HOUR
    signals = [signal(START + i * HOUR, f"S{j}") for i in range(4) for j in range(5)]
    rows = {}
    for row in signals:
        rows[row.symbol, row.hour + ENTRY_DELAY] = 100
        rows[row.symbol, row.hour + ENTRY_DELAY + MINUTE] = 140
    minute_data = prices(rows)

    def first_half_minutes(symbol, start, end):
        assert start < middle and end < middle
        return minute_data(symbol, start, end)

    class FirstHalfBars(dict):
        def get(self, key, default):
            assert key[0] < middle
            return super().get(key, default)

    clean = evaluate_training(signals, {}, minute_data, START, middle, FREE)
    poison = [signal(middle, "POISON"), signal(middle - HOUR, "POISON")]
    guarded = evaluate_training(
        signals + poison, FirstHalfBars(), first_half_minutes, START, middle, FREE
    )
    assert len(guarded) == 36
    winner = select_parameters(guarded)
    assert winner == select_parameters(clean)
    assert winner.tp == 0.30
    assert guarded[winner]["trades"] == 20
    assert select_parameters({winner: dict(guarded[winner], trades=19)}) is None


def test_selection_breaks_return_ties_by_drawdown():
    other = Parameters(0.12, 0.15, 24)
    assert (
        select_parameters(
            {
                PARAMS: {"trades": 20, "net_return": 2, "drawdown": 8},
                other: {"trades": 20, "net_return": 2, "drawdown": 6},
            }
        )
        == other
    )


def test_random_signal_is_seeded_and_stays_in_eligible_symbol_and_half():
    for start in (START, START + 48 * HOUR):
        signals = [signal(start), signal(start, "BBB", "short")]
        entry = start + ENTRY_DELAY
        rows = {
            ("AAA", entry): 100,
            ("AAA", entry + MINUTE): 120,
            ("BBB", entry): 100,
            ("BBB", entry + MINUTE): 80,
        }
        result = replay(
            signals, {}, prices(rows), start, start + 2 * HOUR, PARAMS, FREE
        )
        eligible = {
            "AAA": [start + i * HOUR for i in (1, 3, 5)],
            "BBB": [start + i * HOUR for i in (2, 4, 6)],
        }
        sampled = random_signals(result.trades, eligible, 7)
        assert sampled == random_signals(result.trades, eligible, 7)
        assert sampled == [
            signal(start + 3 * HOUR),
            signal(start + 2 * HOUR, "BBB", "short"),
        ]

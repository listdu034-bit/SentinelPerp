# Consensus strategy backtest

> **Retired (2026-12-14):** Case consensus and its strategy backtest retired on 2026-12-14 (see [TRADING.md](TRADING.md) and [CONSENSUS.md](CONSENSUS.md)). The notes below are kept for historical reference.

The script reads historical features and the latest completed consensus run.
It prints a Chinese Markdown report and writes two local CSV files.

## Run in the API container

Use an API image built from this branch. Copy the script into the container,
then run it with `nice`. The container should have `DATABASE_URL` configured
and the output directory must be writable by its API user.

```sh
docker cp scripts/strategy_backtest.py <api>:/tmp/strategy_backtest.py
docker exec -w /app -e PYTHONPATH=/app <api> nice -n 10 \
  python /tmp/strategy_backtest.py --out /tmp/strategy-backtest
docker cp <api>:/tmp/strategy-backtest ./strategy-backtest
```

- `--conditions enabled` is the default. Use `all` or comma-separated condition
  UUIDs from the latest completed run to include disabled conditions.
- `--start` defaults to `BACKTEST_START`. `--end` is exclusive and defaults to
  the hour after the last labelled signal hour. The script accepts ISO 8601
  timestamps aligned to UTC hours and interprets bare dates as midnight UTC.
  Explicit ranges are capped at the latest complete UTC hour.
- `--fee 0.0005` and `--slippage 0.001` are decimal rates per side.
- `--seed 7` is the first of 50 consecutive seeds in each half.

The script builds the consensus frame once with the same feature lookback,
collection modes, and outcome labels used by consensus extraction. It reads
final minute closes by symbol over intervals shorter than one hour. Each
database read runs in a read-only transaction with a 60-second statement
timeout.

## Replay rules

Each condition produces a signal on its first matching labelled hour for a
symbol, then again at the first match at least 24 hours after the last start.
Long conditions open longs and short conditions open shorts. The lowest
condition UUID wins when several starts share a symbol and hour. The report
counts the other starts as merged.

For a signal at hour T, entry uses the first valid final minute close from
T + 1 hour + 14 minutes through five minutes later, inclusive. Entries
are processed by actual fill time, with symbol order breaking simultaneous
ties. Each half starts with 10,000 USDT. Each position uses 10% of realized
equity at entry. The portfolio holds up to five positions and one per symbol.
When realized equity falls at least 3% below that UTC day's starting equity,
new entries stop for the day. Existing positions can still exit, and the
entry limit resets at midnight UTC.

Stop and target levels use the entry fill after slippage. In the entry hour,
only minute closes strictly after entry can trigger either level. Later
hours use hourly highs and lows. When both levels are touched, the first
minute close crossing either level decides the exit. If the minute closes
cannot resolve the order, the stop wins. A single-level hourly exit and an
unresolved double touch are booked at the end of the hour. A time exit uses
the first valid hourly close at or after the hold duration has elapsed.

Slippage worsens entry and exit fills. Fees apply to entry notional and to
exit notional at the slipped exit price. Each hourly bucket a position touches
incurs funding of entry notional × `funding_avg` / 8. Positive funding is a
cost for longs and a credit for shorts. Missing rates count as zero and the
report lists the missing position-hours.

## Evaluation and output

The script tests all 36 combinations of stop (5%, 8%, 12%), target (10%, 15%,
20%, 30%), and hold (24, 48, 72 hours). It ranks combinations with at least
20 closed first-half trades by highest net return and then lowest maximum
drawdown. The first-half replay stops at the midpoint, before any
second-half prices. The second half starts with a fresh portfolio and may
use up to 74 hours of follow-up after its signal window, subject to data
availability. Signals whose entry hour is past the replay cutoff are counted
as `outside_window`. Positions still open at cutoff are counted and marked
in the equity curve. Their PnL is excluded from realized returns.

The headline uses the selected parameters on the second half. For each
half and seed, the script replaces each closed trade's signal with an
independent uniform draw from labelled eligible hours for that symbol in the
same half. Side and condition are preserved. The simulated entries use the
same timing, merging, portfolio limits, costs, and exits. Collisions and
skips can change the baseline trade count. The report shows the median and
5th–95th percentiles across 50 runs.

- Net return is closed-trade net PnL divided by starting equity. Win and
  loss percentages use entry notional. Profit factor divides winning USDT
  PnL by the absolute value of losing USDT PnL.
- Drawdown is the largest percentage decline from a peak in hourly
  mark-to-market equity, starting from 10,000 USDT. Open positions are
  marked at the latest available hourly close, with paid entry fees and
  accrued funding included. Reported total costs include open positions.
- Side and condition return contributions divide each group's net USDT PnL
  by the same starting equity.
- `trades.csv` lists closed trades for both halves, including the original
  signal, slipped fills, exit reason, fees, funding, net PnL, and realized
  equity after exit. `equity.csv` lists hourly realized and marked equity
  plus the pointwise random median for each. Both CSVs contain headers only
  when every parameter combination has fewer than 20 closed first-half trades.

## Limits

The initial data covers about one month. The conditions were extracted from
the same historical period, so the split only holds out parameter selection.
The labelled universe requires available future outcomes. Minute closes
can miss intraminute wicks and cannot establish their order. Dividing hourly
average funding by eight approximates settlement and does not model individual
funding events.

# Consensus conditions

Retired on 2026-12-14. The opportunity tab, automatic extraction and backtests, startup recovery, and hourly scans are paused. Read APIs and historical data remain available until the step 3b backup and cleanup. Set `LEGACY_LIBRARY_ENABLED=true` to restore the backend schedule and scans. The sections below document the legacy behavior.

## Extraction

In `consensus-v6`, the long anchor is the first hourly close after the
bottom hour and through the top hour that reaches 110% of the bottom
hour's low. The short anchor is the first close after the top hour and
through the falling leg's end that reaches 85% of the top hour's high or
lower. The anchor must be eligible. Context includes bottom−24h,
bottom−1h, launch+6h (through the top), the top, and rollover+6h (through
the falling leg's end).

The cutoff is the median of the usable launches, floored to a UTC hour.
Extraction uses cases that ended by the cutoff. Every hour used as
evidence must also have time to complete a 48-hour trade by the cutoff.
Timestamps label the start of a candle, so the final outcome candle for
an entry at T closes at T+49h. The holdout uses entries strictly after
the cutoff. The split, per-side case counts, and stage agreement are
stored in the run's JSON input.

The prompt includes raw and rank medians, the shares past the 10th,
20th, 80th and 90th percentiles, and per-case ranks for the 12 strongest
features. For very large runs, individual rows are capped to keep the
prompt within 60,000 characters. It compares case anchors with
24-hour-deduplicated false starts outside case windows that failed to
extend 20% in the next 24 hours. False launches are at least 10% above
their 72-hour low and in the top decile of six-hour price change. False
rollovers are at least 15% below their 24-hour high. Both groups need
20 observations to display contrast medians. Basis is in basis points.

A `<feature>_rank` clause uses the percentile among eligible symbols
in the same hour, including symbols already moving. Non-finite values
stay missing. The same calculation serves extraction, backtest and live
signals. Rank thresholds are between 0.05 and 0.95 inclusive. Each
condition uses two to four clauses across at least two indicator
families, and short conditions require a raw drawdown clause. Proposals
can contain up to three conditions per side.

Support requires every clause to hold at the same eligible hour between
the anchor and anchor+3h, capped at the top for longs or the end of the
fall for shorts. Training support also respects the cutoff horizon.
The server checks at least 60% training support and returns failures to
the model for up to two retries. It keeps the earliest conditions that
pass across the three attempts, up to three per side. Saved conditions
include support across all usable cases and in the extraction segment.

## Backtest and live signals

An episode starts on a labelled, eligible hour that matches the
condition, with at least 24 hours between starts for the same symbol.
The trade enters at that hour's close. Over the next 48 clock hours,
it takes profit at 10% or stops out at 5%. If both levels are reached in
one candle, the stop wins. Candles missing either high or low are
skipped. Otherwise the trade exits at hour 48's close, or remains
unresolved if that close is missing. Resolved returns include 0.3
percentage points in round-trip costs.

V6 reports full-sample stats for existing consumers, plus extraction
and holdout stats. Each segment compares mean net return with the
mean return of resolved same-side trades across its labelled universe.
The same-hour measure averages each episode's net return minus the
mean return for eligible symbols entering at that hour and side. Its
standard error clusters the differences by UTC day. Fewer than two
days with resolved episodes leaves the standard error unavailable.

| Verdict | Rule, evaluated in order |
| --- | --- |
| 样本不足 | Fewer than 30 resolved holdout trades |
| 不如随机 | Holdout excess below 0.5 percentage points |
| 比随机好但仍亏 | Holdout mean net return at or below zero |
| 前后不一致 | Extraction mean net return at or below zero |
| 优势不显著 | Holdout same-hour excess below two standard errors, or standard error unavailable |
| 可交易 | All checks pass |

More than 20 resolved trades per day in the full sample adds
「触发过多」. Only 「可交易」 conditions within that limit are enabled by
default. Older runs retain their stored verdict and enablement.
V5 backtests keep their bracket stats and earlier runs keep their
24-hour move stats.

The hourly job checks episode starts once 49 hours have elapsed from the
signal hour. It retries unresolved trades for up to seven days. Live
rates count only resolved new episodes and exclude backfilled signals.

## Consensus v7

Extraction is queued before preparation. The start endpoint returns 202
once the run row is reserved. Preparation, case validation, and model
calls happen in the background. A run with too few cases records the
same validation message as a failure.

Stage A keeps up to two candidates per side with at least 60% extraction
case support. A later candidate is dropped when more than 80% of its
extraction episodes also appear in an earlier candidate. Stage B uses
only entries whose full outcome horizon ends by the cutoff. For a
candidate with at least 60 resolved training trades and at least 15
profitable trades, the model sees raw and rank medians for profitable
and unprofitable trades in two chronological halves, with rank AUCs.

Each of up to three rounds can propose up to three filters. A filter
adds one or two clauses to the candidate, for at most five clauses
total. Filtering is evaluated on the training episode starts of the
combined clauses. The bare candidate’s median entry time defines both
halves, and case coverage uses the full anchor support window. To
qualify, a filter must keep at least 40 trades, cover at least 30% of
training cases, and improve same-hour excess in both training halves.
The filter with the highest worst-half excess wins. If no filter
qualifies or the filter provider fails before finding one, the candidate
remains available. Stage A and B use at most three model calls each,
with stage B called separately for each candidate. The run records call
counts and the number of distinct filters evaluated per candidate.

The final clauses are replayed together for historical episodes and
checked together for live signals. The holdout also shows weekly
results and net returns with costs doubled to 0.6%. A tradable verdict
needs at least two UTC weeks with ten or more resolved trades and
positive returns in a majority of those weeks.

A separate comparison fits ridge logistic with a penalty of 30 and an
unpenalized intercept on the candidate's training
episode ranks, with missing ranks replaced by 0.5 and a positive net
return treated as a winner. It keeps holdout candidate episodes whose
score exceeds the training median. It has no enable switch and does
not affect selection or the verdict. The run shows how many completed
v6 or v7 runs, including itself, evaluated an overlapping holdout.
For earlier v6 runs, the end of the original evaluation window is
bounded by the last scored entry and the run timestamp minus the
49-hour outcome lag.

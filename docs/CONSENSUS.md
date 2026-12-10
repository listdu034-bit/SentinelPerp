# Consensus conditions

Starting with `consensus-v5`, conditions are judged by the net return of a
standard bracket trade. An episode starts on a labelled, eligible hour that
matches the condition, with at least 24 hours between starts for the same
symbol. The trade enters at that hour's close, in the condition's direction.

Over the next 48 clock hours, the trade takes profit at 10% or stops out at
5%. The first hit wins. If the same candle reaches both levels, the stop
wins. Candles missing either high or low are skipped. If neither level is
hit, the trade exits at the close of hour 48. A missing exit close leaves
the trade unresolved. Net returns include 0.3 percentage points of
round-trip fees and slippage.

The baseline is the mean net return of resolved trades in the same
direction at every labelled universe hour. Excess is the condition's
mean net return minus that baseline. Verdict rules apply in this order.

| Verdict | Rule |
| --- | --- |
| 样本不足 | Fewer than 30 resolved trades |
| 不如随机 | Excess below 0.5 percentage points |
| 比随机好但仍亏 | Mean net return at or below zero |
| 前后不一致 | Either historical half has at least 15 resolved trades and a mean at or below zero |
| 可交易 | All checks pass |

Conditions with more than 20 resolved trades per day in the scored window
receive the suffix 「触发过多」. Only 「可交易」 conditions within the daily
limit are enabled by default. The interface retains the old 24-hour
20% move rates and displays stored verdicts for older runs.

The hourly job checks episode starts once 49 hours have elapsed from the
signal hour. It retries unresolved trades for up to seven days from the
signal hour. A live sample includes only resolved new episodes and excludes
backfilled signals.

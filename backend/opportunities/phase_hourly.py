"""Compute hourly phases from permanent features without external market reads."""

import argparse
import asyncio
import logging
import os
from collections import deque
from dataclasses import fields
from datetime import datetime, timezone
from itertools import batched, groupby
from math import fsum, isclose, isfinite
from operator import attrgetter
from statistics import median
from time import perf_counter

import asyncpg

from backend.features.hourly import HOUR, floor_hour
from backend.opportunities import phase_cycles
from backend.opportunities.phase import PhaseDay, change, ratio

log = logging.getLogger(__name__)
LOCK = 420221
BASE_HOURS = 30 * 24
BASE_MIN_CLOSES = 600
RETAIN_HOURS = 60 * 24
REWRITE_HOURS = 48
VOLUME_WINDOW = 24 * HOUR
VOLUME_MIN_VALUES = 18
FUNDING_WINDOW = 14 * 24 * HOUR
FUNDING_MIN_VALUES = 7 * 24
BATCH_SIZE = 20
FIELDS = tuple(field.name for field in fields(PhaseDay))
VALUES = attrgetter(*FIELDS[1:])
COLUMNS = ("hour", "symbol", *FIELDS[1:], "fetched_at")

SYMBOLS_SQL = """
SELECT DISTINCT symbol FROM feature_hourly WHERE hour >= $1 AND hour < $2
ORDER BY symbol
"""
FEATURES_SQL = """
SELECT symbol, hour, close, volume_usd, oi_usd, account_ls_last, top_position_ls_last,
       funding_last, funding_avg
FROM feature_hourly
WHERE symbol=ANY($1::text[]) AND hour >= $2 AND hour < $3
ORDER BY symbol, hour
"""
CHECKPOINTS_SQL = """
SELECT p.*, before.oi_usd AS pre_oi, peak.oi_usd AS peak_oi, v.typical_volume
FROM unnest($1::text[]) AS symbols(symbol)
CROSS JOIN LATERAL (
    SELECT * FROM phase_hours
    WHERE symbol=symbols.symbol AND hour <= $2
      AND close > 0 AND close < 'Infinity'
      AND (status = 'ready' OR launch_bar IS NOT NULL)
    ORDER BY hour DESC LIMIT 1
) p
LEFT JOIN LATERAL (
    SELECT oi_usd FROM feature_hourly
    WHERE symbol=p.symbol AND hour < p.launch_bar AND close > 0 AND close < 'Infinity'
    ORDER BY hour DESC LIMIT 1
) before ON p.launch_bar IS NOT NULL
LEFT JOIN feature_hourly peak ON peak.symbol=p.symbol AND peak.hour=p.peak_bar
LEFT JOIN LATERAL (
    SELECT CASE WHEN count(*) >= 18
                THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY volume_usd)
           END AS typical_volume
    FROM feature_hourly
    WHERE symbol=p.symbol AND hour >= p.launch_bar - interval '24 hours'
      AND hour < p.launch_bar AND volume_usd >= 0 AND volume_usd < 'Infinity'
) v ON p.launch_bar IS NOT NULL
"""
STAGE_SQL = "CREATE TEMP TABLE phase_hour_stage (LIKE phase_hours) ON COMMIT DROP"
UPSERT_SQL = f"""
INSERT INTO phase_hours ({", ".join(COLUMNS)})
SELECT {", ".join(COLUMNS)} FROM phase_hour_stage
ON CONFLICT (hour, symbol) DO UPDATE SET
{", ".join(f"{column}=EXCLUDED.{column}" for column in COLUMNS[2:])}
"""
CYCLE_COLUMNS = (*phase_cycles.COLUMNS, "hours_to_peak", "hours")
CYCLE_INSERT = f"""
INSERT INTO phase_cycles ({", ".join(CYCLE_COLUMNS)})
VALUES ({", ".join(f"${i}" for i in range(1, len(CYCLE_COLUMNS) + 1))})
"""
RUN_SQL = """
INSERT INTO phase_hour_run (hour, started_at, finished_at) VALUES ($1,$2,$3)
ON CONFLICT (singleton) DO UPDATE SET hour=EXCLUDED.hour,
    started_at=EXCLUDED.started_at, finished_at=EXCLUDED.finished_at
"""
PRUNE_DELETED_HOURS_SQL = """
DELETE FROM phase_hours p WHERE p.hour >= $1 AND p.hour < $2
AND NOT EXISTS (
    SELECT 1 FROM feature_hourly f
    WHERE f.hour=p.hour AND f.symbol=p.symbol
      AND f.hour >= $1 AND f.hour < $2
)
"""


def evaluate(
    rows, *, start, checkpoint=None, base_hours=BASE_HOURS, min_closes=BASE_MIN_CLOSES
):
    """Walk available hourly observations while expiring inputs by timestamp."""
    base_window = base_hours * HOUR
    prices, volumes, funding = deque(), deque(), deque()
    total = correction = funding_sum = 0.0
    prior_above = None
    previous = launch = peak = None
    base = peak_close = typical_volume = None
    pre_oi = pre_ls = pre_tp = peak_oi = None

    def update_total(delta):
        nonlocal total, correction
        # Compensate as prices enter and leave the rolling window.
        adjustment = delta - correction
        updated = total + adjustment
        correction = (updated - total) - adjustment
        total = updated

    for feature in rows:
        stamp, price = feature["hour"], feature["close"]
        valid = price is not None and isfinite(price) and price > 0
        if checkpoint and stamp >= checkpoint["hour"]:
            # The persisted boundary can carry a cycle that predates this walk.
            anchor = checkpoint
            checkpoint = None
            launch, peak = anchor["launch_bar"], anchor["peak_bar"]
            base, peak_close = anchor["base"], anchor["peak_close"]
            pre_oi, peak_oi = anchor["pre_oi"], anchor["peak_oi"]
            pre_ls, pre_tp = anchor["ls_pre"], anchor["tp_pre"]
            typical_volume = anchor["typical_volume"]
            prior_above = anchor["above"]
        else:
            anchor = None

        cutoff = stamp - base_window
        while prices and prices[0][0] < cutoff:
            update_total(-prices.popleft()[1])
        base_now = total / len(prices) if len(prices) >= min_closes else None
        volume_cutoff = stamp - VOLUME_WINDOW
        while volumes and volumes[0][0] < volume_cutoff:
            volumes.popleft()

        # Funding has its own coverage rule, independent of missing closes.
        funding_cutoff = stamp - FUNDING_WINDOW
        while funding and funding[0][0] <= funding_cutoff:
            funding_sum -= funding.popleft()[1]
        average = feature["funding_avg"]
        if average is not None and isfinite(average):
            funding.append((stamp, average))
            funding_sum += average
        current = feature["funding_last"]
        if current is not None and not isfinite(current):
            current = None
        mean_funding = (
            funding_sum / len(funding) if len(funding) >= FUNDING_MIN_VALUES else None
        )
        row = PhaseDay(
            stamp,
            close=price if valid else None,
            oi_usd=feature["oi_usd"],
            ls=feature["account_ls_last"],
            tp=feature["top_position_ls_last"],
            fund_1d=current,
            fund_14d=mean_funding,
        )
        if anchor and stamp == anchor["hour"]:
            row = PhaseDay(
                **{
                    field: anchor["hour" if field == "bar_open" else field]
                    for field in FIELDS
                }
                | {"fund_1d": current, "fund_14d": mean_funding}
            )
        elif valid:
            above = None
            if base_now is not None:
                threshold = 1.3 * base_now
                if isclose(price, threshold, rel_tol=1e-12) or (
                    price >= threshold and launch is None and prior_above is False
                ):
                    # Preserve exact threshold behavior and the launch baseline.
                    base_now = fsum(value for _, value in prices) / len(prices)
                above = price >= 1.3 * base_now

            if launch is None and above and prior_above is False:
                launch = peak = stamp
                base, peak_close, peak_oi = base_now, price, row.oi_usd
                pre_oi = previous["oi_usd"]
                pre_ls, pre_tp = (
                    previous["account_ls_last"],
                    previous["top_position_ls_last"],
                )
                typical_volume = (
                    median(value for _, value in volumes)
                    if len(volumes) >= VOLUME_MIN_VALUES
                    else None
                )
            prior_above = above
            if launch is not None and price > peak_close:
                peak, peak_close, peak_oi = stamp, price, row.oi_usd
            if launch is not None and (
                price <= 1.1 * base or stamp - peak >= base_window
            ):
                launch = None

            if base_now is not None:
                row.status = "ready"
                row.phase = "range"
                if launch is not None:
                    if stamp == launch:
                        row.phase = "launch"
                    elif price > 0.85 * peak_close:
                        row.phase = "rally"
                    elif price > 0.7 * peak_close:
                        row.phase = "pullback"
                    else:
                        row.phase = "decline"

        if launch is not None and not (anchor and stamp == anchor["hour"]):
            row.base = base
            row.price_x = ratio(row.close, base)
            row.launch_bar = launch
            row.day_in_cycle = (stamp - launch) // HOUR + 1
            row.peak_bar = peak
            row.peak_close = peak_close
            row.days_since_peak = (stamp - peak) // HOUR
            row.drawdown = change(row.close, peak_close)
            row.doubled = peak_close >= 2 * base
            row.vol_x = ratio(feature["volume_usd"], typical_volume)
            row.oi_vs_launch = change(row.oi_usd, pre_oi)
            row.oi_vs_peak = change(row.oi_usd, peak_oi)
            row.ls_pre, row.tp_pre = pre_ls, pre_tp

        # The next hour's base includes this hour and expires the oldest one.
        if prices and prices[0][0] == cutoff:
            update_total(-prices.popleft()[1])
        if valid:
            prices.append((stamp, price))
            update_total(price)
            previous = feature
        row.base_next = total / len(prices) if len(prices) >= min_closes else None
        row.above = prior_above
        volume = feature["volume_usd"]
        if volume is not None and isfinite(volume) and volume >= 0:
            volumes.append((stamp, volume))
        if stamp >= start:
            yield row


def hourly_cycles(symbol, rows):
    # Only valid cycle members and their next available close are needed.
    selected = []
    previous_active = False
    for row in rows:
        if row.close is None:
            continue
        active = row.launch_bar is not None
        if active or previous_active:
            selected.append(
                dict(zip(FIELDS, (row.bar_open, *VALUES(row)), strict=True))
            )
        previous_active = active
    for cycle in phase_cycles.derive_cycles(
        symbol, selected, step=HOUR, allow_gaps=True
    ):
        peak_hours, hours = cycle[6], cycle[14]
        yield (
            *cycle[:6],
            peak_hours // 24,
            *cycle[7:14],
            (hours + 23) // 24,
            *cycle[15:],
            peak_hours,
            hours,
        )


async def run(db, now, *, full=False):
    """Publish the hours and rebuilt cycles atomically on a locked connection."""
    began = perf_counter()
    end = floor_hour(now)
    start = end - RETAIN_HOURS * HOUR
    write_from = start if full else end - REWRITE_HOURS * HOUR
    symbols = [row["symbol"] for row in await db.fetch(SYMBOLS_SQL, start, end)]
    if not symbols:
        return None
    await db.execute("SET LOCAL statement_timeout = '45s'")
    await db.execute(STAGE_SQL)
    await db.execute("DELETE FROM phase_cycles")
    written = cycles_written = 0
    for batch in batched(symbols, BATCH_SIZE):
        data = await db.fetch(FEATURES_SQL, batch, start - (BASE_HOURS + 1) * HOUR, end)
        checkpoints = {
            row["symbol"]: row for row in await db.fetch(CHECKPOINTS_SQL, batch, start)
        }
        pending, cycles = [], []
        for symbol, group in groupby(data, key=lambda row: row["symbol"]):
            hours = list(
                evaluate(group, start=start, checkpoint=checkpoints.get(symbol))
            )
            pending.extend(
                (row.bar_open, symbol, *VALUES(row), now)
                for row in hours
                if row.bar_open >= write_from
            )
            cycles.extend(hourly_cycles(symbol, hours))
        await db.copy_records_to_table(
            "phase_hour_stage", records=pending, columns=COLUMNS
        )
        await db.execute(UPSERT_SQL)
        await db.execute("TRUNCATE phase_hour_stage")
        await db.executemany(CYCLE_INSERT, cycles)
        written += len(pending)
        cycles_written += len(cycles)

    # Remove retained rows for deleted features only in the rewritten span.
    await db.execute(PRUNE_DELETED_HOURS_SQL, write_from, end)
    await db.execute("DELETE FROM phase_hours WHERE hour < $1", start)
    await db.execute(RUN_SQL, end - HOUR, now, datetime.now(timezone.utc))
    return {
        "symbols": len(symbols),
        "rows_written": written,
        "cycles": cycles_written,
        "seconds": perf_counter() - began,
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="write all retained hours")
    args = parser.parse_args()
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        async with db.transaction(isolation="repeatable_read"):
            if not await db.fetchval("SELECT pg_try_advisory_xact_lock($1)", LOCK):
                raise SystemExit("Hourly phase job is already running")
            print(await run(db, datetime.now(timezone.utc), full=args.full))
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())

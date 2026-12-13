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
RETAIN_HOURS = 60 * 24
REWRITE_HOURS = 48
VOLUME_HOURS = 24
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
SELECT DISTINCT ON (p.symbol) p.*, before.oi_usd AS pre_oi,
       peak.oi_usd AS peak_oi, v.typical_volume
FROM phase_hours p
LEFT JOIN feature_hourly before
    ON before.symbol=p.symbol AND before.hour=p.launch_bar - interval '1 hour'
LEFT JOIN feature_hourly peak ON peak.symbol=p.symbol AND peak.hour=p.peak_bar
LEFT JOIN LATERAL (
    SELECT CASE WHEN count(volume_usd) = 24
                THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY volume_usd)
           END AS typical_volume
    FROM feature_hourly
    WHERE symbol=p.symbol AND hour >= p.launch_bar - interval '24 hours'
      AND hour < p.launch_bar
) v ON p.launch_bar IS NOT NULL
WHERE p.symbol=ANY($1::text[])
  AND p.hour IN ($2::timestamptz, $2::timestamptz - interval '1 hour')
ORDER BY p.symbol, p.hour DESC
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


def evaluate(
    rows, *, start, checkpoint=None, base_hours=BASE_HOURS, volume_hours=VOLUME_HOURS
):
    """Walk a contiguous series. Older rows provide the rolling base warmup."""
    prices = deque()
    volumes = deque(maxlen=volume_hours)
    total = correction = 0.0
    funding = deque()
    funding_sum = 0.0
    prior_above = False
    previous = launch = peak = None
    base = peak_close = typical_volume = None
    pre_oi = pre_ls = pre_tp = peak_oi = None

    for feature in rows:
        stamp, price = feature["hour"], feature["close"]
        if previous is None or stamp != previous["hour"] + HOUR:
            prices.clear()
            volumes.clear()
            total = correction = 0.0
            launch = None
            prior_above = False
            previous = None

        # Funding coverage depends on elapsed hours, independently of price gaps.
        cutoff = stamp - FUNDING_WINDOW
        while funding and funding[0][0] <= cutoff:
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
            close=price,
            oi_usd=feature["oi_usd"],
            ls=feature["account_ls_last"],
            tp=feature["top_position_ls_last"],
            fund_1d=current,
            fund_14d=mean_funding,
        )
        if price is None or not isfinite(price) or price <= 0:
            prices.clear()
            volumes.clear()
            total = correction = 0.0
            launch = None
            prior_above = False
            previous = None
            if stamp >= start:
                yield row
            continue

        base_now = total / base_hours if len(prices) == base_hours else None
        removed = 0.0
        above = False
        if base_now is not None:
            threshold = 1.3 * base_now
            if isclose(price, threshold, rel_tol=1e-12) or (
                price >= threshold and not launch and not prior_above
            ):
                # Preserve exact threshold behavior and the launch baseline.
                base_now = fsum(prices) / base_hours
            above = row.above = price >= 1.3 * base_now
            removed = prices.popleft()
        prices.append(price)
        # Compensate for rounding as prices enter and leave the rolling window.
        adjustment = (price - removed) - correction
        updated = total + adjustment
        correction = (updated - total) - adjustment
        total = updated
        if len(prices) == base_hours:
            row.base_next = total / base_hours

        if checkpoint and stamp == checkpoint["hour"]:
            # An already-published boundary row carries cycles across repeated
            # runs and across the moving history window.
            launch = checkpoint["launch_bar"]
            peak = checkpoint["peak_bar"]
            base, peak_close = checkpoint["base"], checkpoint["peak_close"]
            pre_oi, peak_oi = checkpoint["pre_oi"], checkpoint["peak_oi"]
            pre_ls, pre_tp = checkpoint["ls_pre"], checkpoint["tp_pre"]
            typical_volume = checkpoint["typical_volume"]
            above = checkpoint["above"] is True
            if stamp >= start:
                yield PhaseDay(
                    **{
                        field: checkpoint["hour" if field == "bar_open" else field]
                        for field in FIELDS
                    }
                    | {"fund_1d": current, "fund_14d": mean_funding}
                )
        elif base_now is not None:
            if not launch and above and not prior_above:
                launch = peak = stamp
                base, peak_close = base_now, price
                peak_oi = row.oi_usd
                pre_oi = previous["oi_usd"]
                pre_ls, pre_tp = (
                    previous["account_ls_last"],
                    previous["top_position_ls_last"],
                )
                typical_volume = (
                    median(volumes)
                    if len(volumes) == volume_hours and None not in volumes
                    else None
                )
            if launch and price > peak_close:
                peak, peak_close, peak_oi = stamp, price, row.oi_usd
            if launch and (price <= 1.1 * base or stamp - peak >= base_hours * HOUR):
                launch = None
            row.status = "ready"
            row.phase = "range"
            if launch:
                row.base = base
                row.price_x = ratio(price, base)
                row.launch_bar = launch
                row.day_in_cycle = (stamp - launch) // HOUR + 1
                row.peak_bar = peak
                row.peak_close = peak_close
                row.days_since_peak = (stamp - peak) // HOUR
                row.drawdown = change(price, peak_close)
                row.doubled = peak_close >= 2 * base
                row.vol_x = ratio(feature["volume_usd"], typical_volume)
                row.oi_vs_launch = change(row.oi_usd, pre_oi)
                row.oi_vs_peak = change(row.oi_usd, peak_oi)
                row.ls_pre, row.tp_pre = pre_ls, pre_tp
                if stamp == launch:
                    row.phase = "launch"
                elif price > 0.85 * peak_close:
                    row.phase = "rally"
                elif price > 0.7 * peak_close:
                    row.phase = "pullback"
                else:
                    row.phase = "decline"
            if stamp >= start:
                yield row
        elif stamp >= start:
            yield row

        prior_above = above
        previous = feature
        volumes.append(feature["volume_usd"])


def hourly_cycles(symbol, rows):
    # The daily derivation also recognizes gap and end boundaries. Only active
    # members and their direct successor are needed by it.
    selected = []
    previous_active = False
    for row in rows:
        active = row.launch_bar is not None
        if active or previous_active:
            selected.append(
                dict(zip(FIELDS, (row.bar_open, *VALUES(row)), strict=True))
            )
        previous_active = active
    for cycle in phase_cycles.derive_cycles(symbol, selected, step=HOUR):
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
    await db.execute(
        """DELETE FROM phase_hours p WHERE p.hour >= $1 AND p.hour < $2
           AND NOT EXISTS (SELECT 1 FROM feature_hourly f
                           WHERE f.hour=p.hour AND f.symbol=p.symbol)""",
        write_from,
        end,
    )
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

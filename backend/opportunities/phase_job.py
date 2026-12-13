"""Collect and persist descriptive daily phases using the shared OKX pacer."""

import asyncio
import logging
from collections import defaultdict
from dataclasses import astuple, fields
from datetime import datetime, timezone
from math import isfinite

from aiohttp import ClientError, ClientSession, ClientTimeout

from backend.opportunities.phase import Candle, PhaseDay, evaluate
from backend.opportunities.phase_cycles import rebuild_cycles
from backend.opportunities.top_warning import (
    DAY,
    LISTING_DAYS,
    from_ms,
    latest_bar,
    positive,
)
from backend.opportunities.top_warning_job import EXCLUDED, LOCK, METRICS, PublicOKX

log = logging.getLogger(__name__)
RUBIK = ("open-interest-history", *METRICS)
READ_ERRORS = (ClientError, TimeoutError, ValueError, TypeError, IndexError, KeyError)
COLUMNS = ("bar_open", "symbol", *(field.name for field in fields(PhaseDay)[1:]))
REPLACE_COLUMNS = tuple(
    column for column in COLUMNS[2:] if column not in ("fund_1d", "fund_14d")
)
UPSERT = f"""
INSERT INTO phase_days ({", ".join((*COLUMNS, "fetched_at"))})
VALUES ({", ".join(f"${i}" for i in range(1, len(COLUMNS) + 2))})
ON CONFLICT (bar_open, symbol) DO UPDATE SET
{", ".join(f"{column}=EXCLUDED.{column}" for column in REPLACE_COLUMNS)},
fund_1d=COALESCE(EXCLUDED.fund_1d, phase_days.fund_1d),
fund_14d=COALESCE(EXCLUDED.fund_14d, phase_days.fund_14d),
fetched_at=EXCLUDED.fetched_at
WHERE phase_days.status = 'insufficient' OR EXCLUDED.status = 'ready'
"""
FINISH = """
UPDATE phase_runs SET finished_at=$2, status=$3, symbols=$4, failures=$5, error=$6
WHERE id=$1
"""


def finite(value):
    value = float(value)
    if not isfinite(value):
        raise ValueError("expected a finite number")
    return value


class PhaseOKX(PublicOKX):
    async def daily_candles(self, symbol, now, *, start=None):
        candles = {}
        params = {"instId": symbol, "bar": "1D", "limit": "100"}
        previous = None
        while True:
            rows = await self.get("/api/v5/market/history-candles", **params)
            if not rows:
                return candles
            oldest = min(from_ms(row[0]) for row in rows)
            if previous is not None and oldest >= previous:
                raise ValueError("candle history cursor did not advance")
            candles.update(
                {
                    stamp: Candle(
                        positive(row[4]),
                        positive(row[2]),
                        positive(row[3]),
                        finite(row[7]),
                    )
                    for row in rows
                    if row[8] == "1" and (stamp := from_ms(row[0])) + DAY <= now
                }
            )
            if start is None or oldest <= start:
                return candles
            previous = oldest
            params["after"] = str(int(oldest.timestamp() * 1000))

    async def daily_metric(self, symbol, metric, start, end, now):
        values = {}
        while start <= end:
            first = max(start, end - 49 * DAY)
            rows = await self.get(
                f"/api/v5/rubik/stat/contracts/{metric}",
                instId=symbol,
                period="1D",
                limit="100",
                begin=str(int(first.timestamp() * 1000) - 1),
                end=str(int(end.timestamp() * 1000) + 1),
            )
            values.update(
                (stamp, positive(row[-1]))
                for row in rows
                if first <= (stamp := from_ms(row[0])) <= end and stamp + DAY <= now
            )
            end = first - DAY
        return values

    async def daily_funding(self, symbol, now):
        cutoff = latest_bar(now) - 15 * DAY
        samples = {}
        params = {"instId": symbol, "limit": "100"}
        oldest = None
        for _ in range(10):
            rows = await self.get("/api/v5/public/funding-rate-history", **params)
            if not rows:
                break
            page = {
                from_ms(row["fundingTime"]): row.get("realizedRate") for row in rows
            }
            cursor = min(page)
            if oldest is not None and cursor >= oldest:
                raise ValueError("funding history cursor did not advance")
            samples.update(page)
            oldest = cursor
            if oldest < cutoff:
                break
            params["after"] = str(int(oldest.timestamp() * 1000))
        totals = defaultdict(float)
        incomplete = set()
        for stamp, rate in samples.items():
            day = latest_bar(stamp) + DAY
            if day + DAY <= now:
                if rate in (None, ""):
                    incomplete.add(day)
                else:
                    totals[day] += finite(rate)
        if oldest is not None:
            oldest_day = latest_bar(oldest) + DAY
            # No earlier samples were fetched for this day.
            if oldest > oldest_day:
                incomplete.add(oldest_day)
        return {day: rate for day, rate in totals.items() if day not in incomplete}


def eligible_catalog(catalog, bar_open):
    return {
        symbol: listed
        for symbol, listed in sorted(catalog.items())
        if symbol not in EXCLUDED and listed <= bar_open - LISTING_DAYS * DAY
    }


def evaluate_window(listed, start, bar_open, now, candles, metrics, funding):
    bars = [
        (stamp, candles.get(stamp))
        for offset in reversed(range((bar_open - start).days + 1))
        if (stamp := bar_open - offset * DAY) >= listed
    ]
    oi, retail, top = metrics
    return evaluate(
        bars, now=now, listed=listed, oi=oi, retail=retail, top=top, funding=funding
    )


def write_rows(symbol, days, now):
    for day in days:
        stamp, *values = astuple(day)
        yield (stamp, symbol, *values, now)


async def collect(client, catalog, bar_open, now, launches=None):
    rows, errors = [], []
    symbols = 0
    default_start = bar_open - 99 * DAY
    for symbol, listed in eligible_catalog(catalog, bar_open).items():
        launch = (launches or {}).get(symbol)
        start = min(default_start, launch - 60 * DAY) if launch else default_start
        symbols += 1

        async def read(label, call, *args, **kwargs):
            try:
                return await call(symbol, *args, **kwargs)
            except READ_ERRORS as exc:
                errors.append(f"{symbol} {label} ({type(exc).__name__})")
                return {}

        candle_options = {"start": start} if start < default_start else {}
        candles = await read("candles", client.daily_candles, now, **candle_options)
        oi, retail, top = [
            await read(metric, client.daily_metric, metric, start, bar_open, now)
            for metric in RUBIK
        ]
        funding = await read("funding", client.daily_funding, now)
        expected = (
            bar_open - offset * DAY
            for offset in range(30)
            if bar_open - offset * DAY >= listed + LISTING_DAYS * DAY
        )
        if bar_open not in funding or any(
            any(stamp not in series for series in (candles, oi, retail, top))
            for stamp in expected
        ):
            errors.append(f"{symbol} missing daily inputs")
        days = evaluate_window(
            listed, start, bar_open, now, candles, (oi, retail, top), funding
        )
        rows.extend(write_rows(symbol, days[-30:], now))
    return rows, symbols, errors


async def run_daily(db, load_catalog, base_url, *, now=None):
    # Share the session lock to prevent overlap, including across API workers.
    if not await db.fetchval("SELECT pg_try_advisory_lock($1)", LOCK):
        return
    try:
        await _run_locked(db, load_catalog, base_url, now or datetime.now(timezone.utc))
    finally:
        await db.fetchval("SELECT pg_advisory_unlock($1)", LOCK)


async def _run_locked(db, load_catalog, base_url, now):
    bar_open = latest_bar(now)
    if await db.fetchval(
        "SELECT EXISTS (SELECT 1 FROM phase_runs WHERE bar_open=$1 AND status='ok')",
        bar_open,
    ):
        return
    run_id = await db.fetchval(
        """INSERT INTO phase_runs (bar_open, started_at, status)
           VALUES ($1,$2,'running') RETURNING id""",
        bar_open,
        now,
    )
    symbols = 0
    try:
        catalog = await load_catalog()
        if not catalog:
            raise ValueError("crypto catalog unavailable")
        launches = dict(
            await db.fetch(
                "SELECT symbol, launch_bar FROM phase_days "
                "WHERE bar_open=$1 AND launch_bar IS NOT NULL",
                bar_open - 30 * DAY,
            )
        )
        async with ClientSession(
            timeout=ClientTimeout(total=10), trust_env=False
        ) as session:
            rows, symbols, errors = await collect(
                PhaseOKX(session, base_url), catalog, bar_open, now, launches
            )
        async with db.transaction():
            await db.executemany(UPSERT, rows)
            # The latest completed bar is the first of the 60 retained bars.
            await db.execute(
                "DELETE FROM phase_days WHERE bar_open < $1", bar_open - 59 * DAY
            )
            await rebuild_cycles(db)
            await db.execute(
                FINISH,
                run_id,
                datetime.now(timezone.utc),
                "partial" if errors else "ok",
                symbols,
                len(errors),
                "; ".join(errors[:20]) or None,
            )
    except asyncio.CancelledError:
        await db.execute(
            FINISH,
            run_id,
            datetime.now(timezone.utc),
            "failed",
            symbols,
            1,
            "cancelled",
        )
        raise
    except Exception:
        log.exception("phase run failed bar=%s", bar_open)
        await db.execute(
            FINISH,
            run_id,
            datetime.now(timezone.utc),
            "failed",
            symbols,
            1,
            "run failed; see API log",
        )

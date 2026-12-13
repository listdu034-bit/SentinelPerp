"""Replay completed daily phases without starting any scheduled jobs."""

import argparse
import asyncio
import logging
from datetime import datetime, time, timezone
from time import monotonic

import asyncpg
from aiohttp import ClientSession, ClientTimeout

from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.config.settings import get_settings
from backend.opportunities.phase_cycles import rebuild_cycles
from backend.opportunities.phase_job import (
    READ_ERRORS,
    RUBIK,
    UPSERT,
    PhaseOKX,
    eligible_catalog,
    evaluate_window,
    write_rows,
)
from backend.opportunities.top_warning import DAY, from_ms, latest_bar
from backend.opportunities.top_warning_job import LOCK

log = logging.getLogger(__name__)


def check_start(now):
    if (
        time(16, 15)
        <= now.astimezone(timezone.utc).time().replace(second=0, microsecond=0)
        <= time(17, 55)
    ):
        raise ValueError("Phase backfill cannot start between 16:15 and 17:55 UTC")


async def backfill(
    db, client, load_catalog, *, now, days=400, symbols=None, apply=False
):
    check_start(now)
    if not await db.fetchval("SELECT pg_try_advisory_lock($1)", LOCK):
        raise ValueError("Top-warning/phase advisory lock is busy")

    began = monotonic()
    written = failures = processed = 0
    try:
        bar_open = latest_bar(now)
        cutoff = bar_open - days * DAY
        catalog = eligible_catalog(await load_catalog(), bar_open)
        for symbol, listed in catalog.items():
            if symbols is not None and symbol not in symbols:
                continue
            processed += 1
            try:
                # Start at the first bar on or after listing.
                listing_bar = bar_open - ((bar_open - listed) // DAY) * DAY
                start = max(cutoff - 60 * DAY, listing_bar)
                candles = await client.daily_candles(symbol, now, start=start)
                if bar_open not in candles:
                    raise ValueError("latest completed candle missing")
                metrics = [
                    await client.daily_metric(symbol, metric, start, bar_open, now)
                    for metric in RUBIK
                ]
                try:
                    funding = await client.daily_funding(symbol, now, history=True)
                except READ_ERRORS:
                    funding = {}
                rows = evaluate_window(
                    listed, start, bar_open, now, candles, metrics, funding
                )
                rows = [row for row in rows if row.bar_open >= cutoff]
                if apply:
                    async with db.transaction():
                        changed = await db.fetchmany(
                            UPSERT + " RETURNING 1", write_rows(symbol, rows, now)
                        )
                        await rebuild_cycles(db, [symbol])
                    written += len(changed)
                ready = sum(row.status == "ready" for row in rows)
                print(f"{symbol}: evaluated {len(rows)}, ready {ready}", flush=True)
            except READ_ERRORS + (asyncpg.PostgresError,):
                failures += 1
                log.exception("%s: backfill failed", symbol)
    finally:
        await db.fetchval("SELECT pg_advisory_unlock($1)", LOCK)
        print(
            f"symbols={processed} requests={client.requests} rows_written={written} "
            f"failures={failures} elapsed={monotonic() - began:.1f}s",
            flush=True,
        )
    return failures


async def run(args):
    check_start(datetime.now(timezone.utc))
    settings = get_settings()
    db = await asyncpg.connect(settings.database_url.get_secret_value())
    discovery = InstrumentDiscovery(settings, None)

    async def load_catalog():
        symbols = await discovery.discover_instruments()
        return {
            market["id"]: from_ms(stamp)
            for market in discovery.exchange.markets.values()
            if market["id"] in symbols
            and market.get("contractSize")
            and (stamp := (market.get("info") or {}).get("listTime"))
        }

    try:
        async with ClientSession(
            timeout=ClientTimeout(total=10), trust_env=False
        ) as session:
            return await backfill(
                db,
                PhaseOKX(session, settings.okx_rest_url),
                load_catalog,
                now=datetime.now(timezone.utc),
                days=args.days,
                symbols=set(args.symbols.upper().split(",")) if args.symbols else None,
                apply=args.apply,
            )
    finally:
        try:
            await discovery.close()
        finally:
            await db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=400)
    parser.add_argument("--symbols", help="Comma-separated OKX instrument IDs")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be positive")
    try:
        return int(bool(asyncio.run(run(args))))
    except ValueError as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())

"""Measure real scheduler ticks at 23:50 against the cvd_bench --day fixture."""

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from time import perf_counter
from types import SimpleNamespace

import asyncpg

from backend.config.settings import Settings
from backend.features import runtime as runtime_module
from backend.features.calculator import MarketFeatureCalculator
from backend.features.runtime import M2Runtime


async def run(tick_minutes=2, ticks_only=False, maintenance_only=False):
    pool = await asyncpg.create_pool(
        os.environ["TEST_DATABASE_URL"], min_size=1, max_size=8, command_timeout=120
    )
    day = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    symbols = ["CVDHEAVY-USDT-SWAP"] + [f"CVDDAY{i}-USDT-SWAP" for i in range(1, 289)]
    minute = day + timedelta(hours=23, minutes=50)
    settings = Settings(
        _env_file=None, feature_concurrency=4, feature_tick_budget_seconds=45
    )
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
                "open,high,low,close,volume) "
                "SELECT $1::timestamptz+m*interval '1 minute',"
                "s,$1,'1m',100,100,100,100,1 "
                "FROM unnest($2::text[]) s CROSS JOIN generate_series($3::int,0) m "
                "ON CONFLICT DO NOTHING",
                minute,
                symbols,
                1 - tick_minutes,
            )
        # Exact stored feature comparison on all 289 symbols, not just SQL SUM.
        expected = {}
        for label in [] if ticks_only or maintenance_only else ["before", "after"]:
            await pool.execute("DELETE FROM cvd_rollup_ready")
            if label == "after":
                await pool.execute("INSERT INTO cvd_rollup_ready VALUES(true,$1)", day)
            calc = MarketFeatureCalculator(pool)
            semaphore = asyncio.Semaphore(4)

            async def calculate(symbol):
                async with semaphore:
                    feature = await calc.calculate(symbol, minute, 0.01)
                    return symbol, feature.cvd

            began = perf_counter()
            values = dict(await asyncio.gather(*(calculate(s) for s in symbols)))
            stored = dict(
                (r["symbol"], r["cvd"])
                for r in await pool.fetch(
                    "SELECT symbol,cvd FROM market_features_1m "
                    "WHERE time=$1 AND symbol=ANY($2::text[])",
                    minute,
                    symbols,
                )
            )
            assert len(stored) == 289 and values == stored
            assert all(v is not None for v in stored.values())
            if expected:
                assert values == expected
            expected = values
            print(
                json.dumps(
                    dict(
                        kind="stored_cvd",
                        version=label,
                        rows=len(values),
                        seconds=perf_counter() - began,
                        mismatches=0,
                    )
                ),
                flush=True,
            )

        # Freeze only admission's clock so a genuine feature_tick schedules two
        # dirty minutes per contract at the realistic end-of-day cost.
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return (minute + timedelta(minutes=10)).astimezone(tz)

        runtime_module.datetime = Clock
        for label in [] if maintenance_only else ["before", "after"]:
            await pool.execute("DELETE FROM cvd_rollup_ready")
            if label == "after":
                await pool.execute("INSERT INTO cvd_rollup_ready VALUES(true,$1)", day)
            await pool.execute("DELETE FROM feature_invalidations")
            await pool.execute("DELETE FROM market_features_1m")
            await pool.execute(
                "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
                "age_seconds,source_flags,is_final,revision_count) "
                "SELECT $1::timestamptz+m*interval '1 minute',s,1,1,0,1,true,0 "
                "FROM unnest($2::text[]) s CROSS JOIN generate_series($3::int,0) m",
                minute,
                symbols,
                1 - tick_minutes,
            )
            await pool.execute(
                "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
                "SELECT s,$1::timestamptz-$3::int*interval '1 minute',$1 "
                "FROM unnest($2::text[]) s",
                minute,
                symbols,
                tick_minutes - 1,
            )
            runtime = M2Runtime(pool, SimpleNamespace(), settings)

            async def catalog():
                return dict.fromkeys(symbols, 0.01)

            runtime.instruments = catalog
            runtime.startup_cursor = minute + timedelta(minutes=9)
            runtime.startup_end = runtime.startup_cursor
            began = perf_counter()
            await runtime.feature_tick()
            elapsed = perf_counter() - began
            completed = await pool.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE revision_count>0"
            )
            print(
                json.dumps(
                    dict(
                        kind="feature_tick",
                        version=label,
                        scheduled=289 * tick_minutes,
                        completed=completed,
                        seconds=elapsed,
                        budget=45,
                    )
                ),
                flush=True,
            )
            if label == "after":
                assert completed == 289 * tick_minutes, completed
                assert not await pool.fetchval(
                    "SELECT count(*) FROM feature_invalidations"
                )
            await runtime.close()
        if ticks_only:
            return
        # Compare only maintenance aggregation work: new accepted rows vs reading
        # all trades in the touched symbol/minute keys. No network per row.
        import random

        rng = random.Random(42)
        choices = rng.choices(
            symbols, weights=[0.2] * 3 + [0.3 / 17] * 17 + [0.1 / 269] * 269, k=1000
        )
        times = [minute - timedelta(seconds=179 - i * 179 / 1000) for i in range(1000)]
        for label, sql in [
            (
                "increment",
                "SELECT s,time_bucket('1 minute',t),sum(CASE WHEN side='buy' "
                "THEN p*q ELSE -p*q END) FROM "
                "unnest($1::text[],$2::timestamptz[],$3::numeric[],$4::numeric[],"
                "$5::text[]) r(s,t,p,q,side) GROUP BY 1,2",
            ),
            (
                "recompute",
                "WITH keys AS (SELECT DISTINCT s,time_bucket('1 minute',t) m "
                "FROM unnest($1::text[],$2::timestamptz[]) r(s,t)) "
                "SELECT k.s,k.m,a.n FROM keys k CROSS JOIN LATERAL ("
                "SELECT sum(CASE WHEN side='buy' THEN price*quantity "
                "ELSE -price*quantity END) n FROM trades t "
                "WHERE t.symbol=k.s AND t.time>=k.m "
                "AND t.time<k.m+interval '1 minute') a",
            ),
        ]:
            timings = []
            for _ in range(5):
                began = perf_counter()
                args = [choices, times]
                if label == "increment":
                    from decimal import Decimal

                    args += [
                        [Decimal("100.123456789")] * 1000,
                        [Decimal("2.35123456789")] * 1000,
                        ["sell" if i % 3 == 0 else "buy" for i in range(1000)],
                    ]
                await pool.fetch(sql, *args)
                timings.append(perf_counter() - began)
            print(
                json.dumps(
                    dict(
                        kind="maintenance",
                        version=label,
                        median_ms=sorted(timings)[2] * 1000,
                    )
                ),
                flush=True,
            )
    finally:
        await pool.close()


if __name__ == "__main__":
    import argparse
    import logging

    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tick-minutes", type=int, default=2)
    parser.add_argument("--ticks-only", action="store_true")
    parser.add_argument("--maintenance-only", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.tick_minutes, args.ticks_only, args.maintenance_only))

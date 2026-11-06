"""CVD writer A/B and realistic-day query benchmark; disposable DB only."""

import asyncio
import json
import os
import random
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import uuid4

import asyncpg
import numpy as np

from backend.config.settings import Settings
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient


async def run():
    url = os.environ["TEST_DATABASE_URL"]
    ns = {"__name__": "backend.storage.timescale_client"}
    exec(
        subprocess.check_output(
            ["git", "show", "HEAD:backend/storage/timescale_client.py"], text=True
        ),
        ns,
    )
    day = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    rng = random.Random(42)
    # 60% in 3 heavy symbols, 30% in the next 17, 10% in the other 269.
    shape = rng.choices(
        range(289), weights=[0.2] * 3 + [0.3 / 17] * 17 + [0.1 / 269] * 269, k=1000
    )
    admin = await asyncpg.connect(url)
    for round_number in range(3):
        for name, cls in [
            ("before", ns["TimescaleClient"]),
            ("after", TimescaleClient),
        ]:
            # Equivalent empty source/rollup state in each arm; no concurrent tests.
            await admin.execute(
                "TRUNCATE trades,trade_notional_1m,market_features_1m,"
                "feature_invalidations"
            )
            db = cls(Settings(_env_file=None, database_url=url, db_pool_min_size=1))
            await db.connect()
            times = []
            prefix = uuid4().hex[:8]
            symbols = [f"{prefix}{i}-USDT-SWAP" for i in range(289)]
            await admin.execute(
                "INSERT INTO market_features_1m "
                "(time,symbol,coverage,quality,age_seconds,source_flags,is_final) "
                "SELECT $1::timestamptz + m*interval '1 minute',s,1,1,0,1,true "
                "FROM unnest($2::text[]) s CROSS JOIN generate_series(0,2) m",
                day,
                symbols,
            )
            for batch in range(150):
                rows = [
                    Trade(
                        time=day + timedelta(milliseconds=(i * 179999 // 1000)),
                        receipt_timestamp=day,
                        symbol=symbols[shape[i]],
                        trade_id=f"{batch}-{i}",
                        price="100.123",
                        quantity="2.35",
                        side="sell" if i % 3 == 0 else "buy",
                    )
                    for i in range(1000)
                ]
                tick = perf_counter()
                await db.insert_batch(rows)
                times.append(perf_counter() - tick)
            print(
                json.dumps(
                    dict(
                        kind="writer",
                        round=round_number + 1,
                        version=name,
                        rows_s=150000 / sum(times),
                        commit_p99_ms=float(np.percentile(times, 99)) * 1000,
                        batches=len(times),
                        shape="289 symbols; 60% top3/30% next17; 3 minutes",
                    )
                ),
                flush=True,
            )
            await db.close()
    await admin.close()


async def realistic_day():
    url = os.environ["TEST_DATABASE_URL"]
    day = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    conn = await asyncpg.connect(url, command_timeout=600)
    await conn.execute(
        "TRUNCATE trades,trade_notional_1m,market_features_1m,"
        "feature_invalidations,cvd_backfill_days CASCADE"
    )
    await conn.execute("DELETE FROM cvd_rollup_ready")
    # Isolate query/backfill timing from scheduled continuous aggregate refreshes.
    # This connection is TEST_DATABASE_URL on the disposable stack only.
    await conn.execute(
        "SELECT alter_job(job_id,scheduled=>false) FROM timescaledb_information.jobs"
    )
    counts = [1800000] + [3200000 // 288 + (i < 3200000 % 288) for i in range(288)]
    symbols = ["CVDHEAVY-USDT-SWAP"] + [f"CVDDAY{i}-USDT-SWAP" for i in range(1, 289)]
    began = perf_counter()
    for index, (symbol, count) in enumerate(zip(symbols, counts)):
        for offset in range(0, count, 100000):
            await conn.execute(
                "INSERT INTO trades(time,symbol,receipt_timestamp,trade_id,"
                "price,quantity,side) "
                "SELECT $1::timestamptz+(i*86400.0/$3)*interval '1 second',"
                "$2,$1,i::text,100.123456789,2.35123456789,"
                "CASE WHEN i%3=0 THEN 'sell' ELSE 'buy' END "
                "FROM generate_series($4::int,$5::int) i",
                day,
                symbol,
                count,
                offset,
                min(count, offset + 100000) - 1,
            )
        if index < 3 or index % 20 == 0:
            print(
                json.dumps(
                    dict(
                        kind="load",
                        symbols=index + 1,
                        rows=sum(counts[: index + 1]),
                        seconds=perf_counter() - began,
                    )
                ),
                flush=True,
            )
    print(
        json.dumps(
            dict(
                kind="load_done",
                rows=sum(counts),
                symbols=len(symbols),
                seconds=perf_counter() - began,
            )
        ),
        flush=True,
    )
    from scripts import backfill_cvd_rollup as backfill

    rebuild_slice = backfill.rebuild_slice

    # Calibrate heavy slices before the paced full-day run.
    symbol = symbols[0]
    chosen_minutes = 2
    for width in [1, 2, 5, 10]:
        timings = [
            await rebuild_slice(conn, symbol, day, day + timedelta(minutes=width))
            for _ in range(5)
        ]
        print(
            json.dumps(
                dict(
                    kind="slice",
                    minutes=width,
                    median_ms=median(timings) * 1000,
                    max_ms=max(timings) * 1000,
                )
            ),
            flush=True,
        )
    # Today first: the empty current day is complete while yesterday is not.
    today = day + timedelta(days=1)
    await backfill.backfill_day(conn, today, duty_cycle=0.5)
    assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == today
    held_slices = []
    stop_at = 1000

    async def tracked(conn, symbol, start, end, **kwargs):
        held = await rebuild_slice(conn, symbol, start, end, **kwargs)
        held_slices.append((symbol, start, end, held))
        if len(held_slices) == stop_at:
            # Stop at a committed checkpoint, then close the connection and resume
            # with a new one. In-flight rollback is covered by transactional tests.
            raise asyncio.CancelledError("benchmark interruption")
        return held

    backfill.rebuild_slice = tracked
    began = perf_counter()
    try:
        await backfill.backfill_day(conn, day, minutes=chosen_minutes, duty_cycle=0.5)
    except asyncio.CancelledError:
        assert len(held_slices) == stop_at
        assert not await conn.fetchval(
            "SELECT completed FROM cvd_backfill_days WHERE day=$1", day
        )
        assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == today
        committed = {(s, a, b) for s, a, b, _ in held_slices}
        await conn.close()
        conn = await asyncpg.connect(url, command_timeout=600)
        print(
            json.dumps(
                dict(
                    kind="backfill_interrupted",
                    slices=stop_at,
                    ready_from=today.isoformat(),
                )
            ),
            flush=True,
        )
        result = await backfill.backfill_day(
            conn, day, minutes=chosen_minutes, duty_cycle=0.5
        )
        assert not committed.intersection(
            (s, a, b) for s, a, b, _ in held_slices[stop_at:]
        )
    else:
        raise AssertionError("Expected interruption before day completion")
    backfill.rebuild_slice = rebuild_slice
    assert await conn.fetchval("SELECT ready_from FROM cvd_rollup_ready") == day
    result.pop("enumeration_seconds", None)
    result.update(
        active_seconds=sum(h for *_, h in held_slices),
        seconds=perf_counter() - began,
        slices=len(held_slices),
        max_lock_ms=max(h for *_, h in held_slices) * 1000,
        heavy_max_lock_ms=max(h for s, _, _, h in held_slices if s == symbols[0])
        * 1000,
        resumed_without_replaying_slices=True,
        chosen_minutes=chosen_minutes,
    )
    print(json.dumps(dict(kind="backfill", **result)), flush=True)
    reconcile = (
        Path("scripts/reconcile_cvd_rollup.sql")
        .read_text()
        .replace(":'start'", "$1")
        .replace(":'end'", "$2")
    )
    mismatches = await conn.fetch(reconcile, day, today)
    assert not mismatches, mismatches[:3]
    print(
        json.dumps(dict(kind="reconcile", raw_rows=sum(counts), mismatches=0)),
        flush=True,
    )
    print(
        json.dumps(
            dict(
                kind="size",
                rows=await conn.fetchval("SELECT count(*) FROM trade_notional_1m"),
                bytes=await conn.fetchval(
                    "SELECT hypertable_size('trade_notional_1m')"
                ),
            )
        ),
        flush=True,
    )
    for minutes in [10, 720, 1430]:
        results = []
        for label, expr, table in [
            (
                "before",
                "CASE WHEN side='buy' THEN price*quantity ELSE -price*quantity END",
                "trades",
            ),
            ("after", "signed_notional", "trade_notional_1m"),
        ]:
            times = []
            for _ in range(3):
                tick = perf_counter()
                value = await conn.fetchval(
                    f"SELECT sum({expr}) FROM {table} "
                    "WHERE symbol=$1 AND time >= $2 AND time < $3",
                    symbol,
                    day,
                    day + timedelta(minutes=minutes + 1),
                )
                times.append(perf_counter() - tick)
            results.append(value)
            print(
                json.dumps(
                    dict(
                        kind="cvd",
                        minutes=minutes,
                        version=label,
                        median_ms=sorted(times)[1] * 1000,
                    )
                ),
                flush=True,
            )
        assert results[0] == results[1]
    print(
        json.dumps(
            dict(
                kind="size",
                bytes=await conn.fetchval(
                    "SELECT hypertable_size('trade_notional_1m')"
                ),
            )
        ),
        flush=True,
    )
    await conn.close()


if __name__ == "__main__":
    import sys

    asyncio.run(realistic_day() if "--day" in sys.argv else run())

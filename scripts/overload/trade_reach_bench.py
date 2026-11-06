"""Bounded trade repair probes; only TEST_DATABASE_URL disposable storage."""

import asyncio
import json
import os
import resource
import subprocess
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import AsyncMock

from backend.collector.completeness import Completeness, Execution
from backend.config.settings import Settings
from backend.storage.models import Candle, Trade
from backend.storage.timescale_client import TimescaleClient


async def lock_probe(cls, label):
    count = int(os.environ.get("PROBE_ROWS", "70000"))
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
        )
    )
    await db.connect()
    m = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    symbol = "REACH" + str(int(perf_counter() * 1000)) + label.upper() + "-USDT-SWAP"
    await db.insert_batch(
        [
            Candle(
                time=m,
                symbol=symbol,
                receipt_timestamp=m,
                open=1,
                high=1,
                low=1,
                close=1,
                volume=count,
            ),
            Trade(
                time=m,
                symbol=symbol,
                receipt_timestamp=m,
                trade_id="old",
                price=1,
                quantity=1,
                side="buy",
            ),
        ]
    )
    await db.pool.execute(
        "INSERT INTO market_features_1m "
        "(time,symbol,coverage,quality,age_seconds,source_flags) "
        "VALUES ($1,$2,1,1,0,1)",
        m,
        symbol,
    )
    original = db.transaction
    acquired = asyncio.Event()
    timing = {}

    class Proxy:
        def __init__(self, conn):
            self.conn = conn
            self.lock_start = None

        def __getattr__(self, key):
            return getattr(self.conn, key)

        async def execute(self, sql, *args):
            result = await self.conn.execute(sql, *args)
            if sql in {
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                "SELECT pg_advisory_xact_lock(hashtext($1),$2::integer)",
            }:
                self.lock_start = perf_counter()
                acquired.set()
            return result

    @asynccontextmanager
    async def transaction():
        async with original() as conn:
            proxy = Proxy(conn)
            yield proxy
        if proxy.lock_start is not None:
            timing["hold_s"] = perf_counter() - proxy.lock_start

    db.transaction = transaction
    worker = cls(
        db, SimpleNamespace(), SimpleNamespace(issue=AsyncMock()), lambda: {symbol}
    )
    worker.floors.observe("trades", symbol, m)
    if not os.environ.get("PROBE_COMPACT"):
        # Only the original HEAD benchmark expects raw dictionaries.
        execution = (
            dict
            if os.environ.get("PROBE_BEFORE")
            else lambda **r: Execution.from_okx(r)
        )
        worker.trade_minute = AsyncMock(
            return_value=[
                execution(
                    ts=str(int(m.timestamp() * 1000)),
                    tradeId=str(i),
                    px="1.25",
                    sz="1",
                    side="buy" if i % 2 else "sell",
                )
                for i in range(count)
            ]
        )

    else:

        async def compact(*args):
            return [
                Execution(
                    int(m.timestamp() * 1000),
                    str(i),
                    "1.25",
                    "1",
                    "buy" if i % 2 else "sell",
                )
                for i in range(count)
            ]

        worker.trade_minute = compact

    async def live():
        await acquired.wait()
        start = perf_counter()
        # Mixed batch: unrelated symbol also waits for this symbol's lock.
        await db.insert_batch(
            [
                Trade(
                    time=m + timedelta(minutes=11),
                    symbol=s,
                    receipt_timestamp=m,
                    trade_id="live",
                    price=1,
                    quantity=1,
                    side="buy",
                )
                for s in [symbol, "OTHER" + symbol]
            ]
        )
        timing["live_batch_s"] = perf_counter() - start

    task = asyncio.create_task(live())
    assert await worker.repair_trade(symbol, m, Decimal(count))
    await task
    timing["rows"] = await db.pool.fetchval(
        "SELECT sum(trade_count) FROM trades WHERE symbol=$1 AND time=$2", symbol, m
    )
    timing["rollup_count"] = await db.pool.fetchval(
        "SELECT trade_count FROM trade_notional_1m WHERE symbol=$1 AND time=$2",
        symbol,
        m,
    )
    timing["invalidations"] = await db.pool.fetchval(
        "SELECT count(*) FROM feature_invalidations WHERE symbol=$1", symbol
    )
    timing["label"] = label
    print(json.dumps(timing), flush=True)
    await db.close()


async def main():
    ns = {"__name__": "backend.collector.completeness"}
    exec(
        subprocess.check_output(
            ["git", "show", "HEAD:backend/collector/completeness.py"], text=True
        ),
        ns,
    )
    await lock_probe(
        ns["Completeness"], os.environ.get("PROBE_LABEL", "before")
    ) if os.environ.get("PROBE_BEFORE") else await lock_probe(
        Completeness, os.environ.get("PROBE_LABEL", "after")
    )
    print(
        json.dumps(
            {"rss_peak_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024}
        )
    )


async def scan_probe():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
        )
    )
    await db.connect()
    m = datetime.now(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    ) - timedelta(hours=5)
    symbols = [f"SCAN{i}-USDT-SWAP" for i in range(289)]
    for offset in range(0, 200000, 20000):
        await db.pool.execute(
            "INSERT INTO trades "
            "(time,exchange,symbol,receipt_timestamp,trade_id,price,quantity,side) "
            "SELECT $1::timestamptz + (i%3600000)*interval '1 millisecond','OKX', "
            "'SCAN'||(i%289)||'-USDT-SWAP',$1,i::text,1,1,'buy' "
            "FROM generate_series($2::int,$3::int) i",
            m,
            offset,
            offset + 19999,
        )
        await asyncio.sleep(1)
    # Spread all 200k rows across a full hour, with an interleaved symbol heap.
    await db.pool.execute(
        "UPDATE trades SET time=$1::timestamptz + "
        "(trade_id::int*18)*interval '1 millisecond' "
        "WHERE symbol=ANY($2::text[])",
        m,
        symbols,
    )
    await db.pool.execute(
        "INSERT INTO candles "
        "(time,exchange,symbol,receipt_timestamp,interval,open,high,low,close,volume) "
        "SELECT $1::timestamptz + n*interval '1 minute','OKX',s,$1,'1m',1,1,1,1,99999 "
        "FROM unnest($2::text[]) s CROSS JOIN generate_series(0,59) n",
        m,
        symbols,
    )
    await db.pool.execute("ANALYZE trades")
    worker = Completeness(
        db, SimpleNamespace(), SimpleNamespace(), lambda: set(symbols)
    )
    for symbol in symbols:
        worker.floors.observe("trades", symbol, m)
    times = []
    for _ in range(3):
        start = perf_counter()
        rows = await worker.short_trade_minutes(m, m + timedelta(hours=1), 201)
        times.append(perf_counter() - start)
        assert len(rows) == 201
        await asyncio.sleep(max(1, times[-1]))
    print(
        json.dumps(
            {
                "scan_rows": 200000,
                "symbols": 289,
                "query_seconds": times,
                "projected_800k_seconds": [4 * t for t in times],
            }
        ),
        flush=True,
    )
    # SQL fixture writer explicitly rebuilds its rollup.
    await db.pool.execute(
        "INSERT INTO trade_notional_1m "
        "SELECT time_bucket('1 minute',time),symbol,"
        "sum(price*quantity),sum(trade_count) "
        "FROM trades WHERE symbol=ANY($1::text[]) GROUP BY 1,2",
        symbols,
    )
    await db.close()


async def memory_probe():
    import tracemalloc

    from backend.collector.completeness import Execution, TradePageLimit

    m = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = int(m.timestamp() * 1000)
    cursor = 100001

    async def get(path, priority):
        nonlocal cursor
        top = cursor
        cursor -= 100
        return [
            dict(
                ts=str(ts),
                tradeId=str(i),
                px="12345.6789",
                sz="0.12345",
                side="buy",
                instId="BTC-USDT-SWAP",
                unused="x" * 1000,
            )
            for i in range(top - 1, top - 101, -1)
        ]

    worker = Completeness(
        SimpleNamespace(), SimpleNamespace(get=get), SimpleNamespace(), lambda: set()
    )
    tracemalloc.start()
    try:
        await worker.trade_minute("BTC-USDT-SWAP", m)
    except TradePageLimit:
        pass
    current, peak = tracemalloc.get_traced_memory()
    print(
        json.dumps(
            {
                "rows": 100000,
                "python_peak_mib": peak / 1024**2,
                "rss_peak_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                / 1024,
            }
        )
    )

    # Include compact rows, Decimal columns, timestamps and invalidation together.
    # SQL execution is a sink here; this measures Python retention, not libpq RSS.
    from unittest.mock import MagicMock

    tracemalloc.reset_peak()
    conn = AsyncMock()
    conn.fetchval.side_effect = [Decimal(100000), Decimal(0)]
    db = SimpleNamespace(
        transaction=MagicMock(
            return_value=AsyncMock(__aenter__=AsyncMock(return_value=conn))
        )
    )
    worker = Completeness(
        db, SimpleNamespace(), SimpleNamespace(), lambda: {"BTC-USDT-SWAP"}
    )
    worker.floors.observe("trades", "BTC-USDT-SWAP", m)

    async def compact(*args):
        return [Execution(ts, str(i), "12345.6789", "1", "buy") for i in range(100000)]

    worker.trade_minute = compact
    assert await worker.repair_trade("BTC-USDT-SWAP", m, Decimal(100000))
    print(
        json.dumps(
            {
                "repair_rows": 100000,
                "python_peak_mib": tracemalloc.get_traced_memory()[1] / 1024**2,
                "rss_peak_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                / 1024,
            }
        ),
        flush=True,
    )


async def okx_probe():
    # Explicitly invoked once. No retry; never page another minute.
    from urllib.request import urlopen

    m = datetime(2026, 11, 5, 15, 30, tzinfo=timezone.utc)
    starts = []
    pages = 0

    async def get(path, priority):
        nonlocal pages
        if starts:
            await asyncio.sleep(max(0, 0.55 - (perf_counter() - starts[-1])))
        starts.append(perf_counter())
        pages += 1

        def request():
            with urlopen("https://www.okx.com" + path, timeout=30) as response:
                return json.load(response)

        result = await asyncio.to_thread(request)
        if result["code"] != "0":
            raise RuntimeError(result)
        return result["data"]

    worker = Completeness(
        SimpleNamespace(), SimpleNamespace(get=get), SimpleNamespace(), lambda: set()
    )
    rows = await worker.trade_minute("BTC-USDT-SWAP", m)
    print(
        json.dumps(
            {
                "symbol": "BTC-USDT-SWAP",
                "minute": m.isoformat(),
                "rows": len(rows),
                "pages": pages,
                "seconds": perf_counter() - starts[0],
                "min_request_spacing": min(b - a for a, b in zip(starts, starts[1:])),
                "volume": str(sum((Decimal(r.quantity) for r in rows), Decimal(0))),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    mode = os.environ.get("PROBE_MODE", "lock")
    asyncio.run(
        okx_probe()
        if mode == "okx"
        else scan_probe()
        if mode == "scan"
        else memory_probe()
        if mode == "memory"
        else main()
    )

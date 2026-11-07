"""Two bounded gap-query plans on TEST_DATABASE_URL; synthetic disposable rows."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from backend.collector.completeness import Completeness
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient


async def main():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
        )
    )
    await db.connect()
    try:
        day = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        ) - timedelta(days=1)
        start = day - timedelta(days=1)
        symbols = [f"STRANDEDPLAN{i}-USDT-SWAP" for i in range(32)]
        # 120k interleaved trades, 32 symbols, 48 hours across two daily chunks.
        # Twenty-thousand-row SQL batches yield between writes; no live pipeline.
        for offset in range(0, 120000, 20000):
            await db.pool.execute(
                "INSERT INTO trades "
                "(time,exchange,symbol,receipt_timestamp,trade_id,price,quantity,side) "
                "SELECT $1::timestamptz+i*interval '1440 milliseconds','OKX',"
                "'STRANDEDPLAN'||(i%32)||'-USDT-SWAP',$1,i::text,1,1,'buy' "
                "FROM generate_series($2::int,$3::int) i",
                start,
                offset,
                offset + 19999,
            )
            await asyncio.sleep(1)
        await db.pool.execute(
            "INSERT INTO candles "
            "(time,exchange,symbol,receipt_timestamp,interval,"
            "open,high,low,close,volume) "
            "SELECT $1::timestamptz+n*interval '1 minute','OKX',s,$1,"
            "'1m',1,1,1,1,999999 FROM unnest($2::text[]) s "
            "CROSS JOIN generate_series(0,2879) n",
            start,
            symbols,
        )
        # Direct fixture generation must maintain the transactional rollup too.
        await db.pool.execute(
            "INSERT INTO trade_notional_1m "
            "SELECT time_bucket('1 minute',time),symbol,sum(price*quantity),"
            "sum(trade_count) FROM trades WHERE symbol=ANY($1::text[]) GROUP BY 1,2",
            symbols,
        )
        await db.pool.execute("ANALYZE trades")
        await db.pool.execute("ANALYZE candles")
        worker = Completeness(db, None, SimpleNamespace(), lambda: set(symbols))
        for symbol in symbols:
            worker.floors.observe("trades", symbol, start)
        original = db.transaction
        plans = []

        class ExplainConnection:
            def __init__(self, conn):
                self.conn = conn

            async def fetch(self, sql, *args):
                # Explain the exact production SQL and binds, not a copied query.
                result = await self.conn.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *args
                )
                plans.append(json.loads(result))
                return []

        @asynccontextmanager
        async def transaction():
            async with original() as conn:
                yield ExplainConnection(conn)

        db.transaction = transaction
        for minutes, query_start in [(10, day + timedelta(minutes=10)), (60, day)]:
            await worker.short_trade_minutes(
                query_start, query_start + timedelta(minutes=minutes), 201
            )
            print(
                json.dumps(
                    {
                        "window_minutes": minutes,
                        "start": query_start.isoformat(),
                        "seed_rows": 120000,
                        "symbols": 32,
                        "plan": plans[-1],
                    }
                ),
                flush=True,
            )
            await asyncio.sleep(2)
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())

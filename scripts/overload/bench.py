"""Short SQL A/B benchmark against TEST_DATABASE_URL only."""

import asyncio
import json
import os
import subprocess
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

from backend.collector import completeness
from backend.config.settings import Settings
from backend.storage import timescale_client
from backend.storage.models import Candle, Trade


def original(path):
    namespace = {}
    exec(
        compile(
            subprocess.check_output(["git", "show", "45071e2:" + path], text=True),
            path,
            "exec",
        ),
        namespace,
    )
    return namespace


async def run():
    settings = Settings(
        _env_file=None,
        database_url=os.environ["TEST_DATABASE_URL"],
        db_pool_min_size=1,
        db_pool_size=3,
    )
    db = timescale_client.TimescaleClient(settings)
    await db.connect()
    now = datetime.now(timezone.utc)
    minute = now.replace(second=0, microsecond=0) - timedelta(minutes=10)
    symbols = [f"BENCH{uuid4().hex[:10]}{i}-USDT-SWAP" for i in range(289)]
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,coverage,quality,age_seconds,source_flags,is_final) "
            "SELECT $1,s,1,1,0,1,true FROM unnest($2::text[]) s",
            minute,
            symbols,
        )
    new_invalidate = timescale_client.invalidate
    old_invalidate = original("backend/features/invalidation.py")["invalidate"]
    try:
        for label, invalidator in [
            ("before", old_invalidate),
            ("after", new_invalidate),
        ]:
            timescale_client.invalidate = invalidator
            for batch in [100, 1000]:
                for late in [False, True]:
                    count = 0
                    seconds = []
                    started = monotonic()
                    while monotonic() - started < 2:
                        events = [
                            Trade(
                                time=minute if late else now,
                                receipt_timestamp=now,
                                symbol=symbols[i % len(symbols)],
                                trade_id=uuid4().hex,
                                price=100,
                                quantity=1,
                                side="buy",
                            )
                            for i in range(batch)
                        ]
                        tick = monotonic()
                        await db.insert_batch(events)
                        seconds.append(monotonic() - tick)
                        count += batch
                    print(
                        json.dumps(
                            dict(
                                kind="writer",
                                version=label,
                                batch=batch,
                                late=late,
                                rows_s=count / (monotonic() - started),
                                batch_ms=sum(seconds) / len(seconds) * 1000,
                            )
                        ),
                        flush=True,
                    )
        timescale_client.invalidate = new_invalidate
        old_worker = original("backend/collector/completeness.py")["Completeness"]
        transaction = db.transaction
        timings = []

        class Connection:
            def __init__(self, conn):
                self.conn = conn
                self.locked = None

            def __getattr__(self, attr):
                return getattr(self.conn, attr)

            async def execute(self, sql, *args):
                result = await self.conn.execute(sql, *args)
                if "pg_advisory_xact_lock" in sql:
                    self.locked = monotonic()
                return result

        @asynccontextmanager
        async def measured():
            async with transaction() as conn:
                proxy = Connection(conn)
                yield proxy
            if proxy.locked:
                timings.append(monotonic() - proxy.locked)

        db.transaction = measured

        async def noop(*args):
            pass

        for label, cls in [
            ("before", old_worker),
            ("after", completeness.Completeness),
        ]:
            for count in [2000, 20000]:
                symbol = f"LOCK{uuid4().hex}-USDT-SWAP"
                await db.insert_batch(
                    [
                        Candle(
                            time=minute,
                            receipt_timestamp=now,
                            symbol=symbol,
                            open=100,
                            high=100,
                            low=100,
                            close=100,
                            volume=count,
                        ),
                        Trade(
                            time=minute,
                            receipt_timestamp=now,
                            symbol=symbol,
                            trade_id="0",
                            price=100,
                            quantity=1,
                            side="buy",
                        ),
                    ]
                )
                worker = cls(db, None, SimpleNamespace(issue=noop), lambda: {symbol})

                async def rows(*args):
                    return [
                        dict(
                            ts=str(int(minute.timestamp() * 1000)),
                            tradeId=str(i),
                            px="100",
                            sz="1",
                            side="buy",
                        )
                        for i in range(count)
                    ]

                worker.trade_minute = rows
                tick = monotonic()
                assert await worker.repair_trade(symbol, minute, Decimal(count))
                print(
                    json.dumps(
                        dict(
                            kind="repair",
                            version=label,
                            rows=count,
                            total_ms=(monotonic() - tick) * 1000,
                            lock_ms=timings[-1] * 1000,
                        )
                    ),
                    flush=True,
                )
    finally:
        timescale_client.invalidate = new_invalidate
        await db.close()


if __name__ == "__main__":
    asyncio.run(run())

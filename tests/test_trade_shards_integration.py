"""Compare the sharded and inline batch topologies with the real SQL writer."""

import asyncio
import os
from contextlib import AsyncExitStack
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_trade_batch_ingest_integration import RecordedRedis

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.collector.trades import shard_symbols
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Dedicated TimescaleDB required"
)

TABLES = (
    "trades",
    "trade_notional_1m",
    "open_interest",
    "funding_rates",
    "liquidations",
    "candles",
)


class ReplayRedis(RecordedRedis):
    def __init__(self):
        super().__init__()
        self.other_latest = {}

    async def set_latest(self, kind, event):
        if kind == "trade":
            await super().set_latest(kind, event)
        else:
            self.other_latest[kind, event.symbol] = event


async def test_two_shards_match_single_batch_replay():
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    liquidation_prefix = uuid4().hex
    common = {
        "_env_file": None,
        "database_url": os.environ["TEST_DATABASE_URL"],
        "trade_ingest_mode": "batch",
        "dedup_mode": "dual",
        "batch_size": 16,
        "batch_flush_seconds": 0.01,
        "db_pool_min_size": 1,
        "db_pool_size": 3,
    }

    async def replay(mode):
        settings = Settings(**common, trade_process=mode)
        redis = ReplayRedis()
        prefix = f"SHARD{uuid4().hex}"
        candidates = {f"{prefix}{i}-USDT-SWAP" for i in range(32)}
        symbols = [min(shard_symbols(candidates, index, 2)) for index in range(2)]

        async def open_wrapper(stack, *, trade_only=False):
            db = TimescaleClient(settings)
            stack.push_async_callback(db.close)
            await db.connect()
            quality = QualityMonitor(settings, db, redis)
            wrapper = CryptofeedWrapper(
                settings,
                db,
                redis,
                DeduplicationEngine(settings, redis),
                quality,
                trade_only=trade_only,
            )
            stack.push_async_callback(wrapper.close)
            return wrapper

        def normalize(event):
            return event.model_dump(exclude={"symbol"})

        async with AsyncExitStack() as stack:
            query_db = TimescaleClient(settings)
            stack.push_async_callback(query_db.close)
            await query_db.connect()

            async def clean():
                async with query_db.transaction() as conn:
                    for table in (*TABLES, "quality_logs"):
                        await conn.execute(
                            f"DELETE FROM {table} WHERE symbol=ANY($1::text[])",
                            symbols,
                        )

            stack.push_async_callback(clean)
            async with AsyncExitStack() as writers:
                main = await open_wrapper(writers)
                if mode == "separate":
                    owners = [
                        await open_wrapper(writers, trade_only=True) for _ in symbols
                    ]
                    for index, owner in enumerate(owners):
                        await owner._start_trade_batch(
                            shard_symbols(symbols, index, len(owners))
                        )
                else:
                    owners = [main] * len(symbols)
                    await main._start_trade_batch(symbols)

                for index, symbol in enumerate(symbols):
                    timestamp = minute.timestamp()
                    source = dict(symbol=symbol, timestamp=timestamp, raw={})
                    await main.on_open_interest(
                        SimpleNamespace(**source, open_interest=100), timestamp
                    )
                    await main.on_funding(
                        SimpleNamespace(**source, rate=Decimal(".0002")), timestamp
                    )
                    await main.on_liquidation(
                        SimpleNamespace(
                            **source,
                            id=f"{liquidation_prefix}-{index}",
                            side="buy",
                            quantity=1,
                            price=100,
                        ),
                        timestamp,
                    )
                    await main.on_candle(
                        SimpleNamespace(
                            **source,
                            start=timestamp,
                            interval="1m",
                            closed=True,
                            open=100,
                            high=101,
                            low=99,
                            close=101,
                            volume=40,
                        ),
                        timestamp,
                    )

                async def trade_callbacks(index):
                    for step in [*range(20), 10, 19]:
                        stamp = (minute + timedelta(milliseconds=step)).timestamp()
                        await owners[index].on_trade(
                            SimpleNamespace(
                                symbol=symbols[index],
                                id=str(step + 1),
                                timestamp=stamp,
                                price=Decimal("100.125"),
                                amount=Decimal("2"),
                                side="sell" if step % 2 else "buy",
                                raw={"count": 1},
                            ),
                            stamp + 0.25,
                        )

                # Process both partitions concurrently only when they have
                # independent writers. Per-symbol order stays the same.
                if mode == "separate":
                    await asyncio.gather(*(trade_callbacks(i) for i in range(2)))
                else:
                    for index in range(2):
                        await trade_callbacks(index)

            durable = {}
            async with query_db.transaction() as conn:
                for table in TABLES:
                    result = []
                    for index, symbol in enumerate(symbols):
                        rows = await conn.fetch(
                            f"SELECT * FROM {table} WHERE symbol=$1 ORDER BY time",
                            symbol,
                        )
                        assert len(rows) == (20 if table == "trades" else 1)
                        result.append([dict(row) | {"symbol": index} for row in rows])
                    durable[table] = result
            return (
                durable,
                [normalize(redis.latest[symbol]) for symbol in symbols],
                [[normalize(row) for row in redis.publications[s]] for s in symbols],
                {
                    (kind, symbols.index(symbol)): normalize(event)
                    for (kind, symbol), event in redis.other_latest.items()
                },
            )

    assert await replay("separate") == await replay("inline")

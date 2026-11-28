"""Measure collector CPU without database, Redis or exchange connections."""

import argparse
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from time import process_time, time
from types import SimpleNamespace

import uvloop

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

TRADE_COUNT = 50_000
SYMBOLS = [f"BENCH{i}-USDT-SWAP" for i in range(8)]
MINIMUM_SAVING = 0.15


class BenchDatabase(TimescaleClient):
    async def insert_batch(self, events):
        self.inserted_rows += len(events)
        return {(event.time, event.symbol, event.trade_id) for event in events}

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def execute(self, query):
        pass

    async def fetch(self, query, *args):
        return []


class BenchRedis:
    def __init__(self):
        self.keys = set()
        self.published = 0

    async def seen(self, token):
        return token in self.keys

    async def mark_seen(self, token, ttl):
        self.keys.add(token)

    async def set_latest(self, kind, event):
        self.published += 1


async def measure(mode, callbacks):
    settings = Settings(
        _env_file=None,
        trade_ingest_mode=mode,
        batch_flush_seconds=0.01,
        dedup_mode="dual",
    )
    db = BenchDatabase(settings)
    redis = BenchRedis()
    owner = CryptofeedWrapper(
        settings,
        db,
        redis,
        DeduplicationEngine(settings, redis),
        QualityMonitor(settings, db, redis),
    )
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())
    if mode == "batch":
        await owner._start_trade_batch(set(SYMBOLS))
    start = process_time()
    try:
        for event, receipt in callbacks:
            await owner.on_trade(event, receipt)
        await owner.close()
        seconds = process_time() - start
    finally:
        await db.close()
    if not db.inserted_rows == redis.published == len(callbacks):
        raise RuntimeError("Benchmark did not persist and publish every trade")
    return seconds * 1000 / len(callbacks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    start = time()
    callbacks = []
    for i in range(TRADE_COUNT):
        timestamp = start + i / 3000
        event = SimpleNamespace(
            symbol=SYMBOLS[i % len(SYMBOLS)],
            id=str(i // len(SYMBOLS)),
            timestamp=timestamp,
            price=100,
            amount=2,
            side="buy",
            raw={"count": 1},
        )
        callbacks.append((event, timestamp + 0.01))

    legacy = asyncio.run(measure("legacy", callbacks))
    batch = asyncio.run(measure("batch", callbacks))
    batch_uvloop = asyncio.run(
        measure("batch", callbacks), loop_factory=uvloop.new_event_loop
    )
    saving = 1 - batch / legacy
    result = {
        "scope": (
            "Legacy and batch on asyncio, plus batch on uvloop. "
            "Trade callback normalization, quality checks, admission, writer "
            "scheduling and post-commit handoff with in-process fakes. Excludes "
            "Redis batching and pipeline, SQL, WebSocket, TLS and cryptofeed parsing."
        ),
        "trades_per_mode": TRADE_COUNT,
        "cpu_seconds_per_1000_trades": {"legacy": legacy, "batch": batch},
        "batch_uvloop_ms_per_trade": batch_uvloop,
        "batch_saving_fraction": saving,
        "minimum_saving_fraction": MINIMUM_SAVING,
    }
    encoded = json.dumps(result, indent=2) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(encoded)
    print(encoded, end="")
    return int(saving < MINIMUM_SAVING)


if __name__ == "__main__":
    raise SystemExit(main())

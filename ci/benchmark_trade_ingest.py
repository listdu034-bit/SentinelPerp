"""Measure trade CPU and quality cache round trips with in-process fakes."""

import argparse
import asyncio
import json
from contextlib import asynccontextmanager
from math import ceil
from pathlib import Path
from time import process_time, time
from types import SimpleNamespace
from unittest.mock import patch

import uvloop

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient

TRADE_COUNT = 50_000
SYMBOLS = [f"BENCH{i}-USDT-SWAP" for i in range(8)]
MINIMUM_SAVING = 0.15
QUALITY_SYMBOL_COUNT = 289
MAX_QUALITY_ROUND_TRIPS = 2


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


class QualityRedis:
    def __init__(self):
        self.round_trips = 0

    async def set(self, key, value, *, ex):
        self.round_trips += 1

    @asynccontextmanager
    async def pipeline(self, *, transaction):
        yield SimpleNamespace(set=lambda *args, **kwargs: None, execute=self.execute)

    async def execute(self):
        self.round_trips += 1


async def measure_quality_cache():
    settings = Settings(
        _env_file=None,
        quality_check_seconds=Settings.model_fields["quality_check_seconds"].default,
        quality_cache_seconds=Settings.model_fields["quality_cache_seconds"].default,
    )
    redis = RedisClient(settings)
    redis.client = QualityRedis()
    quality = QualityMonitor(settings, None, redis)
    for i in range(QUALITY_SYMBOL_COUNT):
        quality.metrics[f"BENCH{i}-USDT-SWAP"]["received"] = i

    interval = settings.quality_check_seconds
    ticks = [i * interval for i in range(ceil(60 / interval))]
    for _ in ticks:
        for symbol, metrics in quality.metrics.items():
            await redis.set_quality(symbol, dict(metrics))
    old = redis.client.round_trips
    redis.client.round_trips = 0
    with patch("backend.collector.quality_monitor.monotonic", side_effect=iter(ticks)):
        for tick in ticks:
            await quality.check_silence(tick)
    return {"old": old, "new": redis.client.round_trips}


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
    quality_round_trips = asyncio.run(measure_quality_cache())
    result = {
        "scope": (
            "Legacy and batch on asyncio, plus batch on uvloop. "
            "Trade callback normalization, quality checks, admission, writer "
            "scheduling and post-commit handoff with in-process fakes. Excludes "
            "Redis batching and pipeline, SQL, WebSocket, TLS and cryptofeed parsing. "
            "The quality cache scenario counts Redis round trips over one simulated "
            "minute with metrics for 289 symbols."
        ),
        "trades_per_mode": TRADE_COUNT,
        "cpu_seconds_per_1000_trades": {"legacy": legacy, "batch": batch},
        "batch_uvloop_ms_per_trade": batch_uvloop,
        "batch_saving_fraction": saving,
        "minimum_saving_fraction": MINIMUM_SAVING,
        "quality_cache_round_trips_per_minute": quality_round_trips,
    }
    encoded = json.dumps(result, indent=2) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(encoded)
    print(encoded, end="")
    return int(
        saving < MINIMUM_SAVING
        or not 1 <= quality_round_trips["new"] <= MAX_QUALITY_ROUND_TRIPS
    )


if __name__ == "__main__":
    raise SystemExit(main())

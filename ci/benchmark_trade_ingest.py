"""Measure collector CPU without database, Redis or exchange connections."""

import argparse
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from time import process_time, time
from types import SimpleNamespace

import uvloop
from cryptofeed.symbols import Symbols

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

TRADE_COUNT = 50_000
SYMBOLS = [f"BENCH{i}-USDT-SWAP" for i in range(8)]
MINIMUM_SAVING = 0.15
MINIMUM_FAST_PATH_SAVING = 0.20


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


async def measure_frames(frames, *, fast_path):
    # Isolate frame handling and admission from writer and publication costs.
    async def check(kind, event):
        pass

    async def enqueue(event):
        admitted.append(event.trade_id)

    admitted = []
    settings = Settings(
        _env_file=None,
        trade_ingest_mode="batch",
        trade_fast_path=fast_path,
        dedup_mode="memory",
    )
    owner = CryptofeedWrapper(
        settings,
        SimpleNamespace(enqueue_trade=enqueue),
        SimpleNamespace(),
        DeduplicationEngine(settings),
        SimpleNamespace(check=check),
    )
    Symbols.set("OKX", {s.replace("-SWAP", "-PERP"): s for s in SYMBOLS}, {})
    owner.rest = object()  # Use the locally seeded symbol mapping.
    feed = owner._build_feed(set(SYMBOLS))
    start = process_time()
    for frame, receipt in frames:
        await feed.message_handler(frame, None, receipt)
    elapsed = process_time() - start
    if len(admitted) != len(frames):
        raise RuntimeError("Benchmark did not admit every trade frame")
    return elapsed * 1000 / len(frames)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    start = time()
    callbacks = []
    frames = []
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
        frame = {
            "arg": {"channel": "trades", "instId": event.symbol},
            "data": [
                {
                    "instId": event.symbol,
                    "tradeId": event.id,
                    "px": "100",
                    "sz": "2",
                    "side": event.side,
                    "ts": str(int(timestamp * 1000)),
                    "count": "1",
                }
            ],
        }
        frames.append((json.dumps(frame, separators=(",", ":")), timestamp + 0.01))

    legacy = asyncio.run(measure("legacy", callbacks))
    batch = asyncio.run(measure("batch", callbacks))
    batch_uvloop = asyncio.run(
        measure("batch", callbacks), loop_factory=uvloop.new_event_loop
    )
    saving = 1 - batch / legacy
    raw_batch = asyncio.run(measure_frames(frames, fast_path=False))
    raw_fast = asyncio.run(measure_frames(frames, fast_path=True))
    fast_saving = 1 - raw_fast / raw_batch
    result = {
        "scope": (
            "Legacy and batch on asyncio, plus batch on uvloop. "
            "Trade callback normalization, quality checks, admission, writer "
            "scheduling and post-commit handoff with in-process fakes. Excludes "
            "SQL, WebSocket, TLS and Redis I/O. The callback scenario starts after "
            "cryptofeed parsing. The raw OKX frame scenario includes JSON parsing "
            "and cryptofeed Trade creation when the fast path is off, through "
            "batch dedup with in-process quality and enqueue stubs."
        ),
        "trades_per_mode": TRADE_COUNT,
        "cpu_seconds_per_1000_trades": {"legacy": legacy, "batch": batch},
        "batch_uvloop_ms_per_trade": batch_uvloop,
        "batch_saving_fraction": saving,
        "minimum_saving_fraction": MINIMUM_SAVING,
        "raw_okx_cpu_ms_per_trade": {"batch": raw_batch, "batch_fast_path": raw_fast},
        "fast_path_saving_fraction": fast_saving,
        "minimum_fast_path_saving_fraction": MINIMUM_FAST_PATH_SAVING,
    }
    encoded = json.dumps(result, indent=2) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(encoded)
    print(encoded, end="")
    return int(saving < MINIMUM_SAVING or fast_saving < MINIMUM_FAST_PATH_SAVING)


if __name__ == "__main__":
    raise SystemExit(main())

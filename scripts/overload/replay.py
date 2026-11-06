"""Disposable-only replay: python -m scripts.overload.replay --seconds 180.

Requires TEST_DATABASE_URL/TEST_REDIS_URL; never reads production URLs.
Use --baseline to load the original writer/invalidation/repair code from git.
Metrics are emitted once a second as JSON; keep output for before/after comparison.
"""

import argparse
import asyncio
import json
import os
import resource
import subprocess
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from statistics import quantiles
from time import monotonic, time
from types import SimpleNamespace
from uuid import uuid4

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from backend.collector import completeness
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper, PublicOKX
from backend.collector.deduplication import DeduplicationEngine
from backend.config.settings import Settings
from backend.features.runtime import M2Runtime
from backend.storage import timescale_client
from backend.storage.models import Trade
from backend.storage.redis_client import RedisClient


def baseline():
    for path, module in [
        ("backend/features/invalidation.py", None),
        ("backend/storage/timescale_client.py", timescale_client),
        ("backend/collector/completeness.py", completeness),
    ]:
        code = subprocess.check_output(["git", "show", "45071e2:" + path], text=True)
        if module is None:
            namespace = {}
            exec(compile(code, path, "exec"), namespace)
            original_invalidate = namespace["invalidate"]
        else:
            exec(compile(code, path, "exec"), module.__dict__)
            module.invalidate = original_invalidate


async def run(args):
    if args.baseline:
        baseline()
    if args.writer_ref:
        for path, module in [
            ("backend/storage/timescale_client.py", timescale_client),
            ("backend/collector/completeness.py", completeness),
        ]:
            code = subprocess.check_output(
                ["git", "show", args.writer_ref + ":" + path], text=True
            )
            exec(compile(code, path, "exec"), module.__dict__)
    settings = Settings(
        _env_file=None,
        database_url=os.environ["TEST_DATABASE_URL"],
        redis_url=os.environ["TEST_REDIS_URL"],
        batch_size=100 if args.baseline else args.batch,
        db_pool_min_size=1,
        db_pool_size=3,
        trade_id_gap_detection=False,
    )
    db = timescale_client.TimescaleClient(settings)
    redis = RedisClient(settings)
    if args.stall_seconds:
        original_writer = db._writer

        async def stalled_writer():
            await asyncio.sleep(args.stall_seconds)
            await original_writer()

        db._writer = stalled_writer
    await db.connect()
    await redis.connect()
    if args.cvd_reset:
        async with db.transaction() as conn:
            await conn.execute(
                "TRUNCATE trades,trade_notional_1m,trade_repaired_minutes,candles,"
                "market_features_1m,feature_invalidations,orderbook_snapshots"
            )
            # Before arm uses an old writer. Keep feature recovery on raw scans
            # for both arms; CVD query/tick acceleration is measured separately.
            await conn.execute("DELETE FROM cvd_rollup_ready")
    symbols = [f"REPLAY{uuid4().hex[:10].upper()}{i}-USDT-SWAP" for i in range(289)]
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )

    async def noop(*args, **kwargs):
        pass

    quality = SimpleNamespace(check=noop, issue=noop)
    wrapper = CryptofeedWrapper(
        settings, db, redis, DeduplicationEngine(settings, redis), quality
    )
    worker = completeness.Completeness(db, None, quality, lambda: set(symbols))
    wrapper.completeness = worker
    # Existing final features, invalidation backlog and incomplete repair minutes.
    async with db.transaction() as conn:
        for symbol in symbols:
            await conn.execute(
                "INSERT INTO "
                "market_features_1m(time,symbol,coverage,quality,age_seconds,"
                "source_flags,is_final) "
                "VALUES($1,$2,1,1,0,1,true)",
                minute,
                symbol,
            )
            await conn.execute(
                "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
                "VALUES($1,$2,$2)",
                symbol,
                minute,
            )
            await conn.execute(
                "INSERT INTO "
                "candles(time,symbol,receipt_timestamp,interval,open,high,"
                "low,close,volume) "
                "VALUES($1,$2,$1,'1m',100,100,100,100,2000)",
                minute - timedelta(minutes=1),
                symbol,
            )
            await conn.execute(
                "INSERT INTO "
                "trades(time,symbol,receipt_timestamp,trade_id,price,quantity,side) "
                "VALUES($1,$2,$1,'floor',100,1,'buy')",
                minute - timedelta(minutes=2),
                symbol,
            )

    # Prime the actual persisted floor before live observe_trade callbacks can
    # populate the cache with a later minute in this synthetic startup sequence.
    async with db.transaction() as conn:
        await worker.floors.load(conn, "trades", set(symbols))

    async def rest_minute(symbol, minute):
        return [
            dict(
                ts=str(int(minute.timestamp() * 1000)),
                tradeId=str(i),
                px="100",
                sz="1",
                side="buy",
            )
            for i in range(2000)
        ]

    worker.trade_minute = rest_minute
    repair_times = []
    stop = asyncio.Event()

    async def repairs():
        for symbol in symbols[:32]:
            started = monotonic()
            await worker.repair_trade(
                symbol, minute - timedelta(minutes=1), Decimal(2000)
            )
            repair_times.append(monotonic() - started)
            await asyncio.sleep(
                args.seconds / 32
                if args.repair_spacing is None
                else args.repair_spacing
            )

    start = monotonic()
    burst_done = None
    produced = 0
    latencies = []
    commits = []
    last_commit = None
    original_insert = db.insert_batch

    async def measured_insert(events):
        nonlocal last_commit
        began = monotonic()
        await original_insert(events)
        commits.append(monotonic() - began)
        last_commit = monotonic()
        latencies.extend(
            time() - e.receipt_timestamp.timestamp()
            for e in events
            if isinstance(e, Trade)
        )

    db.insert_batch = measured_insert

    source_sent = 0
    recovered_at = None
    book_calls = 0
    book_seconds = 0.0

    async def source(socket):
        nonlocal burst_done, source_sent
        due = monotonic()
        while monotonic() - start < args.seconds + 30:
            elapsed = monotonic() - start
            count = (args.rate if elapsed < args.seconds else 400) // 10
            if elapsed >= args.seconds and burst_done is None:
                burst_done = monotonic()
            # Padding approximates raw WS payload memory, without unbounded tasks.
            await socket.send(
                json.dumps(
                    dict(
                        first=source_sent,
                        count=count,
                        receipt=time(),
                        padding="x" * (count * 160),
                    )
                )
            )
            source_sent += count
            due += 0.1
            await asyncio.sleep(max(0, due - monotonic()))
        # Let the consumer close only after reading the terminal frame. Otherwise
        # the server's close timeout could truncate a bounded, backlogged socket.
        await socket.send(json.dumps({"end": True}))
        await socket.wait_closed()

    server = await serve(source, "127.0.0.1", 0, compression=None, ping_timeout=None)
    port = server.sockets[0].getsockname()[1]

    async def producer():
        nonlocal produced
        options = dict(PublicOKX.websocket_endpoints[0].options)
        if args.baseline:
            options.update(max_queue=None, max_size=None)
        async with connect(f"ws://127.0.0.1:{port}", **options) as socket:
            async for message in socket:
                frame = json.loads(message)
                if frame.get("end"):
                    break
                for i in range(frame["first"], frame["first"] + frame["count"]):
                    symbol = symbols[i % len(symbols)]
                    obj = SimpleNamespace(
                        symbol=symbol,
                        timestamp=(
                            minute + timedelta(milliseconds=(i // len(symbols)) % 60000)
                        ).timestamp(),
                        id=str(i),
                        price=100,
                        amount=1,
                        side="buy",
                        raw={},
                    )
                    await wrapper.on_trade(obj, frame["receipt"])
                    produced += 1

    async def books():
        nonlocal book_calls, book_seconds
        # Exercise the real cryptofeed OKX._book, on this same event loop.
        feed = object.__new__(PublicOKX)
        feed._l2_book = {}
        feed.max_depth = 20
        feed.checksum_validation = False
        feed.exchange_symbol_to_std_symbol = lambda symbol: symbol

        async def callback(kind, book, receipt, **kwargs):
            book.timestamp = kwargs["timestamp"]
            await wrapper.on_book(book, receipt)

        feed.book_callback = callback
        feed.timestamp_normalize = lambda ts: ts / 1000
        packet = dict(
            action="snapshot",
            arg=dict(instId=symbols[0]),
            data=[
                dict(
                    bids=[[str(100 - i / 100), "10", "0", "1"] for i in range(20)],
                    asks=[[str(101 + i / 100), "10", "0", "1"] for i in range(20)],
                    ts=str(int(time() * 1000)),
                    checksum=0,
                )
            ],
        )
        await feed._book(packet, time())
        packet["action"] = "update"
        while not stop.is_set():
            slice_start = monotonic()
            while monotonic() - slice_start < 0.01 * args.book_share:
                packet["data"][0]["ts"] = str(int(time() * 1000))
                await feed._book(packet, time())
                book_calls += 1
            book_seconds += monotonic() - slice_start
            await asyncio.sleep(max(0, 0.01 - (monotonic() - slice_start)))

    producer_task = asyncio.create_task(producer())
    book_task = asyncio.create_task(books())
    repair_task = asyncio.create_task(repairs())
    previous_rows = 0
    try:
        while not producer_task.done() or wrapper.writes or db.queue.qsize():
            await asyncio.sleep(1)
            rows = db.inserted_rows
            samples, latencies[:] = sorted(latencies), []
            print(
                json.dumps(
                    dict(
                        second=round(monotonic() - start, 1),
                        produced=produced,
                        source_sent=source_sent,
                        book_calls=book_calls,
                        book_seconds=book_seconds,
                        rows_s=rows - previous_rows,
                        queue=db.queue.qsize(),
                        pending=len(wrapper.writes),
                        lag_p99=samples[int(0.99 * (len(samples) - 1))]
                        if samples
                        else None,
                        rss_mb=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                        / 1024,
                        dedup_pending=len(wrapper.dedup.pending),
                        publish_queue=len(redis.trade_publications),
                        publish_dropped=redis.trade_publish_dropped,
                        redis_batch_tasks=len(redis.batch_tasks),
                        redis_pending=sum(len(b) for b in redis.batches.values()),
                        trade_tails=len(wrapper.trade_publish_tails),
                        repair_completed=worker.counts["trade_minutes_repaired"],
                        background=db.background_status()
                        if hasattr(db, "background_status")
                        else {},
                    )
                ),
                flush=True,
            )
            previous_rows = rows
            if burst_done and recovered_at is None and samples and max(samples) < 2:
                recovered_at = monotonic()
            if wrapper.failure.done():
                raise wrapper.failure.result()
        drain_recovery_seconds = monotonic() - burst_done if burst_done else None
        await producer_task
        stop.set()
        await book_task
        await wrapper.close()
        await repair_task
        runtime = M2Runtime(db.pool, SimpleNamespace(), settings)

        async def catalog():
            return dict.fromkeys(symbols, 1)

        runtime.instruments = catalog
        try:
            for _ in range(10):
                await runtime.feature_tick()
                async with db.transaction() as conn:
                    pending = await conn.fetchval(
                        "SELECT count(*) FROM feature_invalidations "
                        "WHERE symbol=ANY($1::text[])",
                        symbols,
                    )
                if pending == 0:
                    break
            assert pending == 0, pending
        finally:
            await runtime.close()
        async with db.transaction() as conn:
            final_rows = await conn.fetchval(
                "SELECT count(*) FROM market_features_1m WHERE "
                "symbol=ANY($1::text[]) AND time=$2 AND is_final",
                symbols,
                minute,
            )
            assert final_rows == len(symbols), final_rows
            mismatches = await conn.fetchval(
                "SELECT count(*) FROM market_features_1m f LEFT JOIN LATERAL (SELECT "
                "coalesce(sum(trade_count),0) n FROM trades t WHERE "
                "t.symbol=f.symbol AND t.time>=f.time AND t.time<f.time+interval '1 "
                "minute') t ON true WHERE f.symbol=ANY($1::text[]) AND f.time=$2 AND "
                "f.is_final AND f.trade_count IS DISTINCT FROM t.n",
                symbols,
                minute,
            )
        assert redis.trade_publish_dropped == 0, redis.trade_publish_dropped
        assert wrapper.dedup.counts["redis_failures"] == 0, dict(wrapper.dedup.counts)
        assert mismatches == 0, mismatches
        assert worker.counts["trade_minutes_repaired"] == 32, dict(worker.counts)
        print(
            json.dumps(
                dict(
                    summary=True,
                    baseline=args.baseline,
                    produced=produced,
                    writer_ref=args.writer_ref,
                    rows_s=produced / (last_commit - start),
                    commit_p99_ms=quantiles(commits, n=100, method="inclusive")[98]
                    * 1000,
                    commit_batches=len(commits),
                    seconds=monotonic() - start,
                    drain_recovery_seconds=drain_recovery_seconds,
                    recovery_seconds=recovered_at - burst_done
                    if recovered_at
                    else None,
                    book_calls=book_calls,
                    book_seconds=book_seconds,
                    repair_seconds=repair_times,
                    mismatches=mismatches,
                    final_rows=final_rows,
                    feature_minute=minute.isoformat(),
                    symbols=symbols,
                    repair_counts=dict(worker.counts),
                    background=db.background_status()
                    if hasattr(db, "background_status")
                    else {},
                    redis=wrapper.dedup.statistics(),
                )
            ),
            flush=True,
        )
    finally:
        stop.set()
        server.close()
        await server.wait_closed()
        for task in [producer_task, repair_task, book_task]:
            task.cancel()
        await asyncio.gather(
            producer_task, repair_task, book_task, return_exceptions=True
        )
        await wrapper.close()
        await db.close()
        await redis.close()
        # Dedicated stack is discarded after both runs; retain rows for inspection.


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--rate", type=int, default=1200)
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument(
        "--writer-ref", help="CVD A/B only: load writer/repair from git"
    )
    parser.add_argument(
        "--cvd-reset",
        action="store_true",
        help="Empty the disposable stack for a comparable CVD A/B arm",
    )
    parser.add_argument("--book-share", type=float, default=0.45)
    parser.add_argument("--stall-seconds", type=float, default=0)
    parser.add_argument("--repair-spacing", type=float, default=None)
    asyncio.run(run(parser.parse_args()))

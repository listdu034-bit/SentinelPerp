"""Run the collector entry points together against disposable Redis/Timescale."""

import asyncio
import json
import os
from collections import Counter
from time import time
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest
from test_book_process import mock_okx_ws
from test_book_rest import BTC, book

from backend.collector import book_rest, books, main
from backend.collector.book_runtime import OWNER_KEY, SYMBOLS_KEY, BookOwner
from backend.collector.rest import RestClient
from backend.config.settings import Settings
from backend.storage.models import utc_timestamp
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not (os.getenv("TEST_DATABASE_URL") and os.getenv("TEST_REDIS_URL")),
    reason="Requires disposable TimescaleDB and Redis",
)


async def test_289_symbols_two_sweeps_across_lease_loss(monkeypatch):
    settings = Settings(
        _env_file=None,
        database_url=os.environ["TEST_DATABASE_URL"],
        redis_url=os.environ["TEST_REDIS_URL"],
        book_sampler_process="separate",
        orderbook_rest_enabled=True,
        db_pool_size=4,
        db_pool_min_size=1,
        long_short_enabled=False,
        mark_index_candles_enabled=False,
        book_full_enabled=False,
        book_hedge_enabled=False,
    )
    redis, database = RedisClient(settings), TimescaleClient(settings)
    prefix = "BOOKCI" + uuid4().hex.upper()[:8]
    symbols = {f"{prefix}{index}-USDT-SWAP" for index in range(288)} | {BTC}
    feed = mock_okx_ws(monkeypatch, symbols)
    monkeypatch.setattr(main, "get_settings", lambda: settings)
    monkeypatch.setattr(books, "get_settings", lambda: settings)

    loop = asyncio.get_running_loop()
    handlers = {}

    def add_handler(sig, callback):
        handlers[asyncio.current_task().get_name(), sig] = callback

    monkeypatch.setattr(loop, "add_signal_handler", add_handler)
    monkeypatch.setattr(loop, "remove_signal_handler", lambda _: None)

    original_refresh = BookOwner.refresh
    owners = {}
    frozen = set()

    async def refresh(owner):
        owners[owner.value] = owner
        if owner not in frozen:
            await original_refresh(owner)

    monkeypatch.setattr(BookOwner, "refresh", refresh)
    requests = Counter()

    async def get(client, path, priority=0):
        assert path.startswith("/api/v5/market/books?")
        await client.pacer.acquire(priority)
        client.pacer.mark_started()
        symbol = parse_qs(urlsplit(path).query)["instId"][0]
        now = book_rest.time()
        close = (int(now) // 60 + 1) * 60
        requests[symbol, close] += 1
        return [book(ts=str(int(now * 1000) - 1))]

    monkeypatch.setattr(RestClient, "get", get)

    async def wait_for(predicate, timeout):
        async with asyncio.timeout(timeout):
            while not await predicate():
                await asyncio.sleep(0.05)

    tasks = []
    await redis.connect()
    await database.connect()
    connection = redis.connection()
    keys = ["collector:status", "collector:books:status", OWNER_KEY, SYMBOLS_KEY]
    closes = ()
    try:
        # Drive the real 24-second dispatch and reservation schedule with a
        # constant epoch offset. No virtual-time jumps during active sweeps.
        now = time()
        origin = (int(now) // 60 + 2) * 60 + 30
        offset = origin - now
        monkeypatch.setattr(book_rest, "time", lambda: time() + offset)
        first_close = int(origin) + 30
        closes = (first_close, first_close + 60)
        keys += [f"collector:books:close:{close}" for close in closes]
        await connection.delete(*keys)

        tasks.append(asyncio.create_task(main.run(), name="main-under-test"))

        async def main_ready():
            status = await connection.get("collector:status")
            return status and json.loads(status)["orderbook_source"] == "rest-separate"

        await wait_for(main_ready, 5)
        assert json.loads(await connection.get(SYMBOLS_KEY))["symbols"] == sorted(
            symbols
        )
        assert "l2_book" not in feed.call_args.kwargs["subscription"]
        tasks.append(asyncio.create_task(books.run(), name="books-original"))

        async def first_request():
            return bool(requests)

        await wait_for(first_request, 15)
        original = owners[await connection.get(OWNER_KEY)]
        frozen.add(original)
        # Accelerate the lease expiry into the active sweep so both the Redis
        # ownership check and the per-close claim are exercised in this cycle.
        await connection.pexpire(OWNER_KEY, 500)

        async def lease_expired():
            return await connection.get(OWNER_KEY) is None

        await wait_for(lease_expired, 2)
        tasks.append(asyncio.create_task(books.run(), name="books-replacement"))

        async def replacement_owns():
            owner = await connection.get(OWNER_KEY)
            return owner and owner != original.value

        await wait_for(replacement_owns, 5)
        replacement = owners[await connection.get(OWNER_KEY)]
        assert not await replacement.claim_sweep(first_close)

        async def both_sweeps_committed():
            rows = await database.pool.fetch(
                "SELECT time, count(*) AS rows FROM orderbook_snapshots "
                "WHERE symbol = ANY($1::text[]) AND time = ANY($2::timestamptz[]) "
                "GROUP BY time ORDER BY time",
                sorted(symbols),
                [utc_timestamp(close - 0.000001) for close in closes],
            )
            return [row["rows"] for row in rows] == [289, 289]

        await wait_for(both_sweeps_committed, 100)
        assert requests == Counter(
            {(symbol, close): 1 for symbol in symbols for close in closes}
        )
    finally:
        for task in tasks:
            stop = handlers.get((task.get_name(), main.signal.SIGTERM))
            if stop:
                stop()
            else:
                task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await connection.delete(*keys)
            await database.pool.execute(
                "DELETE FROM orderbook_snapshots WHERE symbol = ANY($1::text[]) "
                "AND time = ANY($2::timestamptz[])",
                sorted(symbols),
                [utc_timestamp(close - 0.000001) for close in closes],
            )
        finally:
            await asyncio.gather(redis.close(), database.close())
        assert results == [None] * len(tasks)

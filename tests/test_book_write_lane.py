"""Offline trade-burst replay and REST-only write isolation; no services."""

import ast
import asyncio
import inspect
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from test_book_rest import (
    BTC,
    CLOSE,
    ETH,
    FakeClock,
    book,
    sampler,
    symbol_from,
)
from test_collector import trade

from backend.collector import book_rest
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.rest import RestClient
from backend.config.settings import Settings
from backend.storage.models import OrderBookSnapshot, utc_timestamp
from backend.storage.timescale_client import BOOK_WRITE_CAPACITY, TimescaleClient


def event():
    return OrderBookSnapshot(
        symbol=BTC,
        time=utc_timestamp(CLOSE - 0.000001),
        receipt_timestamp=utc_timestamp(CLOSE),
        book_timestamp=utc_timestamp(CLOSE - 1),
        bids=[(100, 2), (99, 2)],
        asks=[(100.02, 3), (101, 3)],
    )


def wrapper(db, *, quality=None, settings=None):
    if not hasattr(db, "book_queue"):
        db.book_queue = asyncio.Queue(BOOK_WRITE_CAPACITY)
    return CryptofeedWrapper(
        settings or Settings(_env_file=None, buffer_max_size=32, batch_size=32),
        db,
        SimpleNamespace(set_latest=AsyncMock()),
        SimpleNamespace(),
        quality or SimpleNamespace(check=AsyncMock()),
    )


def inline_admission_sampler():
    """Replay main's await-publish-inside-attempt mechanism without Git history.

    Only the handoff is replaced. Pacer, dispatcher, HTTP, phase capacities and
    validation are the exact same code, so this also works in shallow CI clones.
    """
    tree = ast.parse(Path(inspect.getfile(book_rest)).read_text())
    attempt = next(
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.AsyncFunctionDef) and n.name == "attempt"
    )
    index = next(
        i for i, n in enumerate(attempt.body) if ast.unparse(n) == "writing.add(symbol)"
    )
    attempt.body[index:] = ast.parse(
        "writing.add(symbol)\nawait deliver(symbol, event, observation)"
    ).body
    ast.fix_missing_locations(tree)
    module = ModuleType("inline_book_admission_replay")
    exec(compile(tree, "inline-admission-replay", "exec"), module.__dict__)
    return module


async def replay(*, inline=False, busy=False):
    symbols = [BTC, ETH, *(f"B{i:03}-USDT-SWAP" for i in range(287))]
    clock = FakeClock(CLOSE - 24)
    module = inline_admission_sampler() if inline else book_rest
    client = RestClient("https://invalid.local", module.BookPacer())
    starts, committed, admitted, durability = [], [], [], []
    resume = asyncio.Event()

    async def submit_book(row):
        future = asyncio.get_running_loop().create_future()
        admitted.append(row)
        durability.append((row, future))
        return future

    db = SimpleNamespace(submit_book=submit_book, book_queue=asyncio.Queue(578))
    writer = wrapper(
        db, settings=Settings(_env_file=None, buffer_max_size=32, batch_size=32)
    )
    for _ in range(32):
        await writer.slots.acquire()  # Trades hold the entire shared capacity.

    async def finish(row, durable):
        await asyncio.shield(durable)
        writer.slots.release()

    async def legacy_publish(row):
        await writer.slots.acquire()
        durable = await submit_book(row)
        task = asyncio.create_task(finish(row, durable))
        writer.writes.add(task)
        task.add_done_callback(writer.writes.discard)

    # Capture each request's own source timestamp before overlapping responses.
    async def read(address):
        stamp = clock.now
        starts.append((symbol_from(address), stamp))
        await clock.sleep(0.3 + len(starts) % 4 * 0.1)
        return json_response(stamp)

    client.http.read = read
    owner = module.BookRestSampler(
        client,
        lambda: set(symbols),
        legacy_publish if inline and not busy else writer.publish_rest_book,
        hedge_enabled=False,
    )
    writer.book_sampler = owner
    if busy:
        # Both paths get identical short synchronous loop stalls, below the
        # existing catch-up bound. There is no per-start handoff/joiner await.
        sleep = clock.sleep
        stalled = set()

        async def loaded_sleep(delay):
            if delay == 0 and len(starts) and len(starts) % 11 == 0:
                if len(starts) not in stalled:
                    stalled.add(len(starts))
                    clock.now += 0.02
            await sleep(delay)

        clock.sleep = loaded_sleep

    async def traffic():
        await clock.sleep(23)
        for _ in range(32):
            writer.slots.release()
        await clock.sleep(7)  # Commit after C+5; admitted writes must survive.
        for row, future in durability:
            committed.append(row)
            future.set_result(None)
        resume.set()

    async def scenario():
        burst = asyncio.create_task(traffic())
        await owner.sweep(CLOSE)
        before = dict(owner.counts)
        assert not committed
        await resume.wait()
        await owner.close()
        await asyncio.gather(*writer.writes)
        await burst
        return before

    try:
        with patch.object(module, "time", lambda: clock.now):
            before = await clock.run(scenario())
        return owner, starts, admitted, committed, before
    finally:
        await client.close()


def json_response(stamp):
    import json

    return json.dumps({"code": "0", "data": [book(ts=str(int((stamp - 0.01) * 1000)))]})


async def test_burst_replay_exposes_inline_main_loss_but_reserved_lane_keeps_289():
    old, _, _, _, _ = await replay(inline=True)
    assert old.counts["not_reached"] > 0
    owner, starts, admitted, committed, before = await replay()
    assert len(starts) == len(admitted) == len(committed) == 289
    assert len({r.symbol for r in committed}) == 289
    assert owner.counts["not_reached"] == owner.counts["failures"] == 0
    assert before["rows"] == before["rows_before_close"] == 289
    assert all(t < CLOSE for _, t in starts)
    assert all(r.time.timestamp() < CLOSE for r in committed)


async def test_busy_loop_start_rate_is_identical_to_inline_current_dispatcher():
    _, baseline, _, _, _ = await replay(inline=True, busy=True)
    _, fixed, _, _, _ = await replay(busy=True)
    assert len(fixed) == len(baseline) == 289
    assert [s for s, _ in fixed] == [s for s, _ in baseline]
    assert [t for _, t in fixed] == pytest.approx([t for _, t in baseline], abs=0.001)


async def test_pending_admissions_survive_sweep_end_and_count_only_after_admission():
    owner = sampler((BTC, ETH))
    gate = asyncio.Event()
    delivered = []

    async def publish(row):
        await gate.wait()
        delivered.append(row)

    owner.publish = publish
    with patch.object(book_rest, "time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    assert owner.status()["fetched_write_pending"] == 2
    assert owner.counts["rows"] == owner.counts["rows_before_close"] == 0
    assert owner.counts["failures"] == owner.counts["not_reached"] == 0
    gate.set()
    await owner.close()
    assert (
        len(delivered) == owner.counts["rows"] == owner.counts["rows_before_close"] == 2
    )
    assert owner.counts["failures"] == 0
    assert owner.status()["fetched_write_pending"] == 0
    assert sum(owner.last_depth_sources.values()) == 2


async def test_late_admission_failure_is_counted_once_and_sets_wrapper_failure():
    gate = asyncio.Event()
    error = RuntimeError("writer unavailable")

    async def fail(row):
        await gate.wait()
        raise error

    writer = wrapper(SimpleNamespace(submit_book=fail))
    owner = sampler((BTC,))
    owner.publish = writer.publish_rest_book
    writer.book_sampler = owner
    with patch.object(book_rest, "time", return_value=CLOSE - 1):
        await owner.sweep(CLOSE)
    assert owner.counts["failures"] == 0
    gate.set()
    await owner.close()
    assert writer.failure.result() is error
    assert owner.counts["rows"] == 0 and owner.counts["failures"] == 1
    assert owner.status()["fetched_write_pending"] == 0
    writer.redis.set_latest.assert_not_awaited()


async def start_lanes():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            buffer_max_size=1,
            batch_size=1,
            batch_flush_seconds=0.01,
        )
    )
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())
    db.book_worker = asyncio.create_task(db._writer(db.book_queue))
    return db


async def test_book_commits_while_shared_queue_worker_and_wrapper_slots_are_full():
    db = await start_lanes()
    trade_gate, entered, latest = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def insert(rows):
        if rows[0].__class__.__name__ == "Trade":
            entered.set()
            await trade_gate.wait()

    db.insert_batch = insert
    writer = wrapper(db, settings=db.settings)
    await writer.slots.acquire()  # All trade callback slots are held.
    writer.redis.set_latest = AsyncMock(side_effect=lambda *args: latest.set())
    first = await db.submit(trade(trade_id="1"))
    await entered.wait()
    second = await db.submit(trade(trade_id="2"))
    third = asyncio.create_task(db.submit(trade(trade_id="3")))
    try:
        assert db.queue.full()
        assert db.book_queue.maxsize == BOOK_WRITE_CAPACITY == 578
        await writer.publish_rest_book(event())
        await asyncio.wait_for(latest.wait(), 1)
        assert not first.done() and not third.done()
        assert writer.slots.locked()
        trade_gate.set()
        last = await third
        await asyncio.gather(first, second, last)
        await asyncio.gather(*writer.writes)
    finally:
        trade_gate.set()
        await db.close()


async def test_book_commit_failure_surfaces_and_both_workers_are_drained():
    db = await start_lanes()
    error = ValueError("book insert failure")
    gate = asyncio.Event()

    async def fail(rows):
        await gate.wait()
        raise error

    db.insert_batch = fail
    writer = wrapper(db)
    await writer.publish_rest_book(event())
    gate.set()
    await asyncio.gather(*writer.writes)
    assert writer.failure.result() is error
    writer.redis.set_latest.assert_not_awaited()
    with pytest.raises(ValueError, match="book insert failure"):
        await db.close()
    assert db.worker.done() and db.book_worker.done()


async def test_quality_alert_backlog_does_not_hold_reserved_slots_or_latest():
    gate = asyncio.Event()
    durable = asyncio.get_running_loop().create_future()
    quality = SimpleNamespace()

    async def check(*args):
        await gate.wait()

    quality.check = AsyncMock(side_effect=check)
    writer = wrapper(
        SimpleNamespace(submit_book=AsyncMock(return_value=durable)), quality=quality
    )
    await writer.publish_rest_book(event())
    writer.redis.set_latest.assert_not_awaited()
    durable.set_result(None)
    for _ in range(4):
        await asyncio.sleep(0)
    writer.redis.set_latest.assert_awaited_once()
    assert writer.book_slots._value == BOOK_WRITE_CAPACITY
    gate.set()
    await asyncio.gather(*writer.writes)


async def test_connect_and_close_own_both_workers_without_database_calls(monkeypatch):
    pool = SimpleNamespace(close=AsyncMock())
    create_pool = AsyncMock(return_value=pool)
    monkeypatch.setattr(
        "backend.storage.timescale_client.asyncpg.create_pool", create_pool
    )
    db = TimescaleClient(Settings(_env_file=None, buffer_max_size=32, batch_size=32))
    await db.connect()
    assert db.worker is not None and db.book_worker is not None
    assert db.worker is not db.book_worker
    await db.close()
    assert db.worker.done() and db.book_worker.done()
    assert db.queue.empty() and db.book_queue.empty()
    pool.close.assert_awaited_once()


async def test_c_plus_five_http_timeout_never_cancels_admitted_book():
    clock = FakeClock(CLOSE - 1)
    durable = asyncio.get_running_loop().create_future()
    writer = wrapper(SimpleNamespace(submit_book=AsyncMock(return_value=durable)))

    async def get(path):
        if BTC in path:
            return [book()]
        await asyncio.Event().wait()

    owner = sampler((BTC, ETH), get)
    owner.publish = writer.publish_rest_book
    writer.book_sampler = owner

    async def scenario():
        await owner.sweep(CLOSE)
        assert clock.now >= CLOSE + 5
        assert owner.counts["rows"] == 1 and owner.counts["failures"] == 1
        assert not durable.done() and not writer.failure.done()
        await clock.sleep(1)
        durable.set_result(None)
        await owner.close()
        await asyncio.gather(*writer.writes)
        writer.redis.set_latest.assert_awaited_once()

    await clock.run(scenario())

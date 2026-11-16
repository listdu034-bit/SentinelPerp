"""Writer overload invariants; SQL checks use the disposable database fixture."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from backend.collector.completeness import Completeness
from backend.collector.cryptofeed_wrapper import PublicOKX
from backend.config.settings import Settings
from backend.features.invalidation import invalidate
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient


def event(i=0):
    now = datetime.now(timezone.utc)
    return Trade(
        time=now - timedelta(minutes=5),
        receipt_timestamp=now,
        symbol=f"TEST{i % 10}-USDT-SWAP",
        trade_id=str(i),
        price=100,
        quantity=1,
        side="buy",
    )


async def test_invalidation_two_bounded_statements_many_symbols():
    conn = SimpleNamespace(execute=AsyncMock())
    await invalidate(conn, [event(i) for i in range(1000)])
    assert conn.execute.await_count == 2
    sql, symbols, starts, ends = conn.execute.call_args_list[0].args
    assert "unnest" in sql and "GROUP BY r.symbol" in sql
    assert len(symbols) == len(starts) == len(ends) == 10


async def test_background_hysteresis_and_prices_still_run():
    settings = Settings(_env_file=None, batch_size=2, buffer_max_size=10)
    db = TimescaleClient(settings)
    for _ in range(5):
        db.queue.put_nowait(object())
    assert db.background_status()["paused"]
    waiter = asyncio.create_task(db.wait_for_background())
    await asyncio.sleep(0)
    assert not waiter.done()
    db.queue.get_nowait()
    assert db.background_status()["paused"]
    while db.queue.qsize() > 2:
        db.queue.get_nowait()
    await asyncio.wait_for(waiter, 0.3)
    assert not db.background_status()["paused"]
    assert db.background_pause_count == 1
    worker = Completeness(
        db,
        SimpleNamespace(get=AsyncMock(return_value=[])),
        SimpleNamespace(),
        lambda: set(),
    )
    worker.wait_for_live = AsyncMock(side_effect=AssertionError("prices paused"))
    await worker.poll_prices()
    worker.wait_for_live.assert_not_awaited()


async def test_candle_and_repair_wait_before_rest():
    gate = asyncio.Event()
    db = SimpleNamespace(
        settings=Settings(_env_file=None), wait_for_background=gate.wait
    )
    rest = SimpleNamespace(get=AsyncMock(return_value=[]))
    worker = Completeness(db, rest, SimpleNamespace(), lambda: {"TEST"})
    task = asyncio.create_task(worker.candle_page("TEST", [event().time], 2))
    await asyncio.sleep(0)
    rest.get.assert_not_awaited()
    gate.set()
    await task
    rest.get.assert_awaited_once()


async def test_flush_deadline_with_new_default():
    settings = Settings(_env_file=None, batch_flush_seconds=0.03)
    assert settings.batch_size == 1000
    db = TimescaleClient(settings)
    db.insert_batch = AsyncMock()
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())
    start = asyncio.get_running_loop().time()
    future = await db.submit(event())
    await asyncio.wait_for(future, 0.3)
    assert asyncio.get_running_loop().time() - start < 0.3
    db.insert_batch.assert_awaited_once()
    await db.close()


async def test_insert_chunks_stay_under_asyncpg_bind_limit():
    db = TimescaleClient(Settings(_env_file=None))
    conn = AsyncMock()
    conn.fetch.return_value = []
    context = AsyncMock()
    context.__aenter__.return_value = conn
    db.transaction = lambda: context
    await db.insert_batch([event(i) for i in range(10000)])
    inserts = [
        c for c in conn.fetch.call_args_list if "INSERT INTO trades" in c.args[0]
    ]
    assert len(inserts) == 10
    assert all(len(c.args) - 1 <= 32767 for c in inserts)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, batch_size=10001, buffer_max_size=20000)
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None, background_pause_ratio=0.2, background_resume_ratio=0.3
        )


def test_socket_buffers_are_bounded():
    for endpoint in PublicOKX.websocket_endpoints:
        assert endpoint.options["max_queue"] == 4
        assert endpoint.options["max_size"] == 2**20


async def test_trade_repair_waits_before_database_and_rest():
    gate = asyncio.Event()
    db = SimpleNamespace(
        settings=Settings(_env_file=None),
        wait_for_background=gate.wait,
        transaction=lambda: (_ for _ in ()).throw(
            AssertionError("queried while paused")
        ),
    )
    worker = Completeness(db, None, SimpleNamespace(), lambda: set())
    task = asyncio.create_task(worker.repair_trade("TEST-USDT-SWAP", event().time, 1))
    await asyncio.sleep(0)
    assert not task.done()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

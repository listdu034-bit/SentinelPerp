"""Batch trade admission, lifecycle and writer behavior with in-process fakes."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from operator import attrgetter
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.trade_dedup import TradeDedup
from backend.config.settings import Settings
from backend.storage.collection_modes import index_by_symbol, reference
from backend.storage.models import OpenInterest, Trade
from backend.storage.timescale_client import TimescaleClient

SYMBOL = "TRADE-TEST-USDT-SWAP"
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def callback(identity):
    return SimpleNamespace(
        symbol=SYMBOL,
        timestamp=NOW.timestamp(),
        id=identity,
        price=100,
        amount=2,
        side="buy",
        raw={},
    )


def row(identity, time=NOW):
    return SimpleNamespace(symbol=SYMBOL, trade_id=identity, time=time)


def key(event):
    return event.time, event.symbol, event.trade_id


class SeedDatabase:
    def __init__(self, fetch):
        self.fetch = fetch
        self.execute = AsyncMock()

    @asynccontextmanager
    async def transaction(self):
        yield self


def test_dedup_classification_eviction_and_commit_attribution():
    dedup = TradeDedup(2)
    high, other, latest = row("12"), row("non-numeric"), row("13")
    assert dedup.admit(SYMBOL, high.trade_id)
    assert not dedup.admit(SYMBOL, high.trade_id)
    assert dedup.admit(SYMBOL, other.trade_id)
    assert dedup.admit(SYMBOL, latest.trade_id)
    assert list(dedup.symbols[SYMBOL].order) == [other.trade_id, latest.trade_id]
    assert not dedup.admit(SYMBOL, high.trade_id)  # Evicted, still in flight.
    dedup.commit_batch([high, other, latest], {key(high), key(other), key(latest)})
    assert dedup.admit(SYMBOL, high.trade_id)
    older = row("11", NOW + timedelta(seconds=1))
    assert dedup.admit(SYMBOL, older.trade_id)
    dedup.commit_batch([high, older], {key(older)})

    state = dedup.symbols[SYMBOL]
    assert state.admitted_max == state.durable_max == 13
    assert state.ids == {"12", "11"}
    assert dedup.status(0) == dict(
        mode="batch",
        recent_hits=2,
        below_max_to_pk=2,
        below_max_inserted=1,
        below_max_conflict=1,
        non_numeric=1,
        symbols=1,
        ids_held=2,
        seed_rows=0,
        seed_seconds=0.0,
        seed_failed=False,
        post_commit_queue_rows=0,
    )


def test_commit_rejects_out_of_order_admissions():
    dedup = TradeDedup(2)
    assert dedup.admit(SYMBOL, "12")
    assert dedup.admit(SYMBOL, "11")
    event = row("11")
    with pytest.raises(
        RuntimeError, match=rf"{SYMBOL}: expected trade ID '12', got '11'"
    ):
        dedup.commit_batch([event], {key(event)})


def test_forget_does_not_restore_pruned_state_on_commit():
    dedup = TradeDedup(3)
    event = row("99")
    assert dedup.admit(SYMBOL, event.trade_id)
    dedup.retain_symbols(set())
    assert not dedup.symbols
    dedup.commit_batch([event], {key(event)})
    assert not dedup.symbols
    assert dedup.admit(SYMBOL, "1")
    dedup.forget(SYMBOL)
    assert not dedup.symbols
    assert dedup.below_max_to_pk == 0


@pytest.mark.parametrize("outcome", ["success", "error", "timeout"])
async def test_seed_outcomes(outcome):
    dedup = TradeDedup(2)
    release = asyncio.Event()
    cancelling = asyncio.Event()
    timeout = 0.03

    async def fetch(*args):
        if outcome == "error":
            raise RuntimeError("DB error")
        if outcome == "timeout":
            try:
                await asyncio.Event().wait()
            finally:
                cancelling.set()
                await release.wait()
        return [dict(symbol=SYMBOL, trade_id=i) for i in ("8", "10")]

    database = SeedDatabase(AsyncMock(side_effect=fetch))
    try:
        # The fake holds query cancellation open until after startup returns.
        await asyncio.wait_for(dedup.seed(database, {SYMBOL}, 15, timeout), 0.25)
        database.execute.assert_awaited_once_with("SET LOCAL statement_timeout = 30")
        _, symbols, cutoff, limit = database.fetch.await_args.args
        assert symbols == [SYMBOL] and limit == 2
        assert abs((datetime.now(timezone.utc) - cutoff).total_seconds() - 900) < 1
        assert dedup.seed_failed == (outcome != "success")
        if outcome == "success":
            assert dedup.seed_rows == 2
            assert list(dedup.symbols[SYMBOL].order) == ["8", "10"]
            assert dedup.symbols[SYMBOL].admitted_max == 10
            assert not dedup.admit(SYMBOL, "8")
        else:
            assert dedup.seed_rows == 0 and not dedup.symbols
        if outcome == "timeout":
            await asyncio.wait_for(cancelling.wait(), 0.25)
            assert not dedup.seed_task.done()
            assert timeout <= dedup.seed_seconds < timeout + 0.1
    finally:
        release.set()
        if dedup.seed_task is not None:
            await asyncio.gather(dedup.seed_task, return_exceptions=True)


async def batch_wrapper(insert, *, size=1, capacity=2, publish=None):
    settings = Settings(
        _env_file=None,
        trade_ingest_mode="batch",
        dedup_mode="memory",
        batch_size=size,
        buffer_max_size=capacity,
    )
    db = TimescaleClient(settings)
    db.insert_batch = insert
    db.transaction = SeedDatabase(AsyncMock(return_value=[])).transaction
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())
    redis = SimpleNamespace(set_latest=publish or AsyncMock())
    owner = CryptofeedWrapper(
        settings,
        db,
        redis,
        DeduplicationEngine(settings),
        SimpleNamespace(check=AsyncMock()),
    )
    owner.completeness = SimpleNamespace(
        observe_trade=lambda event: None, counts={}, enabled_status=dict
    )
    await owner._start_trade_batch({SYMBOL})
    return owner


@pytest.mark.parametrize("failure_stage", ["writer", "post_commit"])
async def test_batch_failure_surfaces_and_never_publishes_failed_writes(failure_stage):
    async def insert(rows):
        if failure_stage == "writer":
            raise ValueError("writer failed")
        return {key(event) for event in rows}

    publish = AsyncMock(
        side_effect=ValueError("post_commit failed")
        if failure_stage == "post_commit"
        else None
    )
    owner = await batch_wrapper(insert, publish=publish)
    try:
        await owner.on_trade(callback("1"), NOW.timestamp())
        await owner.on_trade(callback("2"), NOW.timestamp())
        error = await asyncio.wait_for(asyncio.shield(owner.failure), 1)
        assert str(error) == f"{failure_stage} failed"
        if failure_stage == "writer":
            publish.assert_not_awaited()
            assert owner.database.uncommitted_trade_rows == 0
            assert owner.database.post_commit_queue_rows == 0
    finally:
        with pytest.raises(ValueError, match=f"{failure_stage} failed"):
            await owner.close()
        await asyncio.gather(owner.database.close(), return_exceptions=True)


async def test_full_queue_wait_raises_when_writer_dies():
    entered = asyncio.Event()
    fail = asyncio.Event()

    async def insert(rows):
        entered.set()
        await fail.wait()
        raise ValueError("commit failed")

    owner = await batch_wrapper(insert, capacity=1)
    try:
        await owner.on_trade(callback("1"), NOW.timestamp())
        await asyncio.wait_for(entered.wait(), 1)
        await owner.on_trade(callback("2"), NOW.timestamp())
        blocked = asyncio.create_task(owner.on_trade(callback("3"), NOW.timestamp()))
        await asyncio.sleep(0)
        assert not blocked.done()
        fail.set()
        with pytest.raises(ValueError, match="commit failed"):
            await asyncio.wait_for(blocked, 1)
        owner.redis.set_latest.assert_not_awaited()
    finally:
        fail.set()
        with pytest.raises(ValueError, match="commit failed"):
            await owner.close()
        await asyncio.gather(owner.database.close(), return_exceptions=True)


async def test_feed_cancellation_finishes_a_blocked_admission_in_order():
    writing = asyncio.Event()
    allow_write = asyncio.Event()
    published = []

    async def insert(rows):
        writing.set()
        await allow_write.wait()
        return {key(event) for event in rows}

    async def publish(kind, event):
        published.append(event.trade_id)

    owner = await batch_wrapper(insert, capacity=1, publish=publish)
    blocked = []
    try:
        await owner.on_trade(callback("1"), NOW.timestamp())
        await asyncio.wait_for(writing.wait(), 1)
        await owner.on_trade(callback("2"), NOW.timestamp())
        for identity in ("3", "4"):
            blocked.append(
                asyncio.create_task(owner.on_trade(callback(identity), NOW.timestamp()))
            )
            await asyncio.sleep(0)
        blocked[0].cancel()
        await asyncio.sleep(0)
        assert all(not task.done() for task in blocked)
        allow_write.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(blocked[0], 1)
        await asyncio.wait_for(blocked[1], 1)
    finally:
        allow_write.set()
        await asyncio.gather(*blocked, return_exceptions=True)
        await owner.close()
        await owner.database.close()
    assert published == ["1", "2", "3", "4"]


async def test_backpressure_counts_writer_and_post_commit_rows_through_close():
    writing = asyncio.Event()
    allow_write = asyncio.Event()
    publishing = asyncio.Event()
    publish_permits = asyncio.Semaphore(0)
    published = []

    async def insert(rows):
        writing.set()
        await allow_write.wait()
        return {key(event) for event in rows}

    async def publish(kind, event):
        publishing.set()
        await publish_permits.acquire()
        published.append(event.trade_id)

    owner = await batch_wrapper(insert, capacity=5, publish=publish)
    db = owner.database

    def pressure():
        status = db.background_status()
        assert owner.connection_status()["pending_writes"] == status["pending_writes"]
        return status["pending_writes"], status["paused"]

    try:
        assert pressure() == (0, False)
        await owner.on_trade(callback("1"), NOW.timestamp())
        await asyncio.wait_for(writing.wait(), 1)
        assert pressure() == (1, False)
        for identity in range(2, 7):
            await owner.on_trade(callback(str(identity)), NOW.timestamp())
        blocked = asyncio.create_task(owner.on_trade(callback("7"), NOW.timestamp()))
        await asyncio.sleep(0)
        assert not blocked.done()
        assert pressure() == (6, True)
        allow_write.set()
        await asyncio.wait_for(blocked, 1)
        await asyncio.wait_for(db.queue.join(), 1)
        await asyncio.wait_for(publishing.wait(), 1)
        assert owner.connection_status()["trade_dedup"]["post_commit_queue_rows"] == 7
        assert pressure() == (7, True)
        closing = asyncio.create_task(owner.close())
        await asyncio.sleep(0)
        assert not closing.done()
        for _ in range(5):
            publish_permits.release()
        await asyncio.sleep(0)
        assert pressure() == (2, True)
        publish_permits.release()
        await asyncio.sleep(0)
        assert pressure() == (1, False)
        publish_permits.release()
        await asyncio.wait_for(closing, 1)
        assert published == [str(i) for i in range(1, 8)]
        assert pressure() == (0, False)
        assert owner.connection_status()["dedup"]["accepted"] == 7
    finally:
        allow_write.set()
        for _ in range(7):
            publish_permits.release()
        if not owner.closing:
            await owner.close()
        await db.close()


@pytest.mark.parametrize("mode", ["legacy", "batch"])
async def test_writer_flushes_trickle_at_first_row_deadline_and_ready_rows_at_size(
    mode,
):
    flush = 0.25
    settings = Settings(
        _env_file=None, trade_ingest_mode=mode, batch_size=3, batch_flush_seconds=flush
    )
    db = TimescaleClient(settings)
    writes = []
    loop = asyncio.get_running_loop()

    async def insert(rows):
        writes.append((loop.time(), rows))
        return set()

    db.insert_batch = insert
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())

    def event(oi):
        return OpenInterest(
            time=NOW, symbol=SYMBOL, receipt_timestamp=NOW, open_interest=oi
        )

    try:
        start = loop.time()
        first = await db.submit(event(1))
        await asyncio.sleep(0.15)
        second = await db.submit(event(2))
        assert not first.done() and not second.done()
        await asyncio.wait_for(asyncio.gather(first, second), 1)
        assert [row.open_interest for row in writes[0][1]] == [1, 2]
        assert flush - 0.01 <= writes[0][0] - start < flush + 0.13

        futures = [loop.create_future() for _ in range(3)]
        start = loop.time()
        for i, future in enumerate(futures, 3):
            db.queue.put_nowait((event(i), future))
        assert await asyncio.wait_for(asyncio.gather(*futures), 1) == [None] * 3
        assert [row.open_interest for row in writes[1][1]] == [3, 4, 5]
        assert writes[1][0] - start < flush
    finally:
        await db.close()


def test_reference_index_matches_historical_scan():
    def minute(offset):
        return NOW + timedelta(minutes=offset)

    rows = [
        dict(symbol="A", valid_from=minute(4), valid_to=None),
        dict(symbol="B", valid_from=minute(1), valid_to=minute(4)),
        dict(symbol="A", valid_from=minute(0), valid_to=minute(2)),
    ]
    indexed = index_by_symbol(rows)
    for symbol in ("A", "B", "unknown"):
        for boundary in range(-1, 6):
            for delta in (-1, 0, 1):
                when = minute(boundary) + timedelta(microseconds=delta)
                assert reference(indexed, symbol, when) == reference(rows, symbol, when)


async def test_trade_insert_parameters_match_generic_serialization(monkeypatch):
    client = TimescaleClient(Settings(_env_file=None))
    connection = SimpleNamespace(execute=AsyncMock(), fetch=AsyncMock(return_value=[]))

    @asynccontextmanager
    async def transaction():
        yield connection

    monkeypatch.setattr(client, "transaction", transaction)
    rows = [
        Trade(
            time=NOW,
            receipt_timestamp=NOW + timedelta(milliseconds=125),
            symbol=symbol,
            trade_id=str(i + 1),
            trade_count=i + 1,
            price=Decimal("12345678901234567890.123456789"),
            quantity=Decimal("0.000000000123456789"),
            side=side,
        )
        for i, (symbol, side) in enumerate(
            zip(("BTC-USDT-SWAP", "ETH-USDT-SWAP"), ("buy", "sell"), strict=True)
        )
    ]
    trade_values = attrgetter(*Trade.model_fields)
    assert trade_values(rows[0]) == tuple(rows[0].model_dump().values())
    expected = [value for row in rows for value in tuple(row.model_dump().values())]
    await client.insert_batch(rows)
    _, *actual = connection.fetch.await_args_list[1].args
    assert actual == expected
    assert list(map(type, actual)) == list(map(type, expected))

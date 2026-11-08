"""No network: batching, cancellation, bounded memory and separated timings."""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest
from test_mark_index_candles import owner

from backend.collector import mark_index_candles as module
from backend.collector.mark_index_candles import ENDPOINTS, TIMING_WINDOW, parse_rows
from backend.collector.rest import RestClient


@pytest.fixture(autouse=True)
def fast_retry_clock(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_BACKOFF", (0, 0))
    monkeypatch.setattr(module, "WRITER_RESTART_BACKOFF", 0.001)


def events(n=1):
    now = datetime.now(timezone.utc)
    result = []
    for i in range(n):
        minute = now.replace(second=0, microsecond=0) - timedelta(minutes=i + 2)
        result.extend(
            parse_rows(
                [[str(int(minute.timestamp() * 1000)), "2", "3", "1", "2", "1"]],
                "BTC-USDT-SWAP",
                "mark",
                now,
            )[0]
        )
    return result


async def pass_and_shutdown(o):
    o.start_live_writer()
    try:
        await o.live_pass()
    finally:
        await o.stop_live_writer()


async def test_shutdown_flush_and_duplicate_keys_stay_sequential():
    o = owner()
    original = events()[0]
    revised = original.model_copy(update={"close": original.close + 1})
    batches = []

    async def persist(batch):
        batches.append(list(batch))
        await asyncio.sleep(0)

    o.persist = persist

    async def fetch():
        await o.enqueue_live([original])
        await o.enqueue_live([revised])

    o.fetch_live = fetch
    await pass_and_shutdown(o)
    assert batches == [[original], [revised]]
    assert o.live_queue.empty() and o.idle.is_set()
    assert o.writer_stats["batches"] == 2


async def test_periodic_flush_while_pass_still_fetching(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.02)
    o = owner()
    flushed, release = asyncio.Event(), asyncio.Event()

    async def persist(batch):
        flushed.set()

    async def fetch():
        await o.enqueue_live(events())
        await release.wait()

    o.persist, o.fetch_live = persist, fetch
    task = asyncio.create_task(pass_and_shutdown(o))
    try:
        await asyncio.wait_for(flushed.wait(), 2)
        assert not task.done()
    finally:
        release.set()
        await task


async def test_shutdown_during_commit_finishes_accepted_events(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    entered, release, accepted = asyncio.Event(), asyncio.Event(), []
    data = events(4)

    async def persist(batch):
        entered.set()
        await release.wait()
        accepted.extend(batch)

    async def fetch():
        await o.enqueue_live(data)
        await asyncio.Event().wait()

    o.persist, o.fetch_live = persist, fetch
    task = asyncio.create_task(pass_and_shutdown(o))
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()  # shutdown may be requested repeatedly
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert accepted == data and o.live_queue.empty()
    assert o.idle.is_set()


async def test_bounded_handoff_backpressure_and_cancel_flush(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    o.live_queue = asyncio.Queue(maxsize=1)
    data = events(4)
    entered, release = asyncio.Event(), asyncio.Event()
    accepted = []

    async def persist(batch):
        entered.set()
        await release.wait()
        accepted.extend(batch)

    async def fetch():
        await o.enqueue_live(data)

    o.persist, o.fetch_live = persist, fetch
    task = asyncio.create_task(pass_and_shutdown(o))
    await asyncio.wait_for(entered.wait(), 2)
    await asyncio.sleep(0.02)
    assert o.live_queue.qsize() == 1 and not task.done()
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert accepted == data
    assert o.writer_stats["queue_peak"] == 1


async def test_persistent_flush_failure_drops_three_attempts_and_unblocks(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    o.live_queue = asyncio.Queue(maxsize=1)
    data = events(20)
    calls = []
    stored = []

    async def persist(batch):
        calls.append(list(batch))
        if len(calls) <= 3:
            raise TimeoutError("commit timed out")
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live(data)

    o.persist, o.fetch_live = persist, fetch
    await asyncio.wait_for(pass_and_shutdown(o), 2)
    assert calls[:3] == [[data[0]]] * 3
    assert stored == data[1:]
    assert o.status()["writer_flush_failures"] == {"timeout": 3}
    assert o.status()["writer_dropped_rows"] == 1
    assert o.status()["writer_restarts"] == 0
    assert o.live_queue.empty() and o.idle.is_set()


async def test_status_timing_http_excludes_pacer_and_is_bounded(monkeypatch):
    o = owner()
    client = RestClient("https://invalid.local", module.CandlePacer(0))

    from backend.collector import rest as rest_module

    clock = [0.0]
    monkeypatch.setattr(rest_module, "monotonic", lambda: clock[0])

    async def acquire(priority):
        clock[0] += 0.04

    client.pacer.acquire = acquire

    async def read(address):
        clock[0] += 0.005
        return json.dumps({"code": "0", "data": []})

    client.http.read = read
    o.clients[ENDPOINTS["mark"]] = client
    try:
        await o.request("BTC-USDT-SWAP", "mark", limit=3)
        status = o.status()["timings_seconds"]["live"]
        assert status["pacer_wait"]["p50"] >= 0.035
        assert status["http"]["max"] < status["pacer_wait"]["max"]
        for metrics in o.timings.values():
            for window in metrics.values():
                window.extend(range(TIMING_WINDOW * 2))
        assert all(
            x["count"] == TIMING_WINDOW
            for lane in o.status()["timings_seconds"].values()
            for x in lane.values()
        )
        assert set(o.status()["timings_seconds"]) == {
            "live",
            "recent_repair",
            "history_repair",
        }
    finally:
        await client.close()


async def test_persist_clock_includes_transaction_exit_commit():
    from contextlib import asynccontextmanager

    o = owner()

    @asynccontextmanager
    async def transaction():
        yield None
        await asyncio.sleep(0.03)

    o.database.transaction = transaction
    async with o.timed_transaction(True, True):
        pass
    assert o.status()["timings_seconds"]["history_repair"]["persist"]["p50"] >= 0.025


async def test_cancelled_pacer_wait_is_not_http_time():
    o = owner()
    client = RestClient("https://invalid.local", module.CandlePacer(0))
    entered = asyncio.Event()

    async def acquire(priority):
        entered.set()
        await asyncio.Event().wait()

    client.pacer.acquire = acquire
    o.clients[ENDPOINTS["mark"]] = client
    try:
        task = asyncio.create_task(o.request("BTC-USDT-SWAP", "mark", limit=3))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        timing = o.status()["timings_seconds"]["live"]
        assert timing["http"]["count"] == 0
        assert timing["pacer_wait"]["count"] == 1
    finally:
        await client.close()


async def test_overdue_writer_drains_backlog_in_one_batch(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    first = asyncio.Event()
    data = events(6)
    batches = []

    async def persist(batch):
        batches.append(list(batch))
        if len(batches) == 1:
            first.set()
            await asyncio.sleep(0.03)

    async def fetch():
        await o.enqueue_live(data[:1])
        await first.wait()
        await o.enqueue_live(data[1:])

    o.persist, o.fetch_live = persist, fetch
    await asyncio.wait_for(pass_and_shutdown(o), 2)
    assert batches == [data[:1], data[1:]]


async def test_pass_returns_and_next_pass_fetches_while_writer_is_behind(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    entered, release = asyncio.Event(), asyncio.Event()
    accepted = []
    data = events(2)

    async def persist(batch):
        entered.set()
        await release.wait()
        accepted.extend(batch)

    async def fetch():
        await o.enqueue_live([data[len(calls)]])
        calls.append(True)

    calls = []
    o.persist, o.fetch_live = persist, fetch
    writer = o.start_live_writer()
    try:
        await asyncio.wait_for(o.live_pass(), 2)
        await entered.wait()
        assert o.idle.is_set() and not writer.done() and not accepted
        await asyncio.wait_for(o.live_pass(), 2)
        assert calls == [True, True] and not accepted
        assert o.live_writer_task is writer
        assert o.counts["last_pass_seconds"] == o.writer_stats["fetch_seconds"]
    finally:
        release.set()
        await o.stop_live_writer()
    assert accepted == data


def test_late_pass_and_skipped_slot_counters():
    o = owner()
    o.record_live_slot(65, 65.01)
    o.record_live_slot(125, 125.2)
    assert o.status()["skipped_slots"] == o.status()["late_passes"] == 0
    o.record_live_slot(245, 246.5)
    assert o.status()["skipped_slots"] == 1
    assert o.status()["late_passes"] == 1
    o.record_live_slot(305, 366)
    assert o.status()["skipped_slots"] == 2
    assert o.status()["late_passes"] == 2
    early = owner()
    early.record_live_slot(65, 64.999999)
    early.record_live_slot(125, 125)
    assert early.status()["skipped_slots"] == 0
    delayed = owner()
    delayed.record_live_slot(65, 186)
    assert delayed.status()["skipped_slots"] == 2
    assert delayed.status()["late_passes"] == 1


async def test_transient_flush_failure_retries_and_next_pass_runs(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    calls = []
    stored = []

    async def persist(batch):
        calls.append(list(batch))
        if len(calls) == 1:
            raise TimeoutError("commit timed out")
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live(events())

    o.persist, o.fetch_live = persist, fetch
    writer = o.start_live_writer()
    await o.live_pass()
    await o.live_pass()
    await o.stop_live_writer()
    assert len(stored) == 2
    assert calls[0] == calls[1]
    assert writer.done() and o.status()["writer_restarts"] == 0
    assert o.status()["writer_flush_failures"] == {"timeout": 1}
    assert o.status()["writer_dropped_rows"] == 0


async def test_run_shutdown_drains_writer_even_between_passes(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    entered, release = asyncio.Event(), asyncio.Event()
    data = events(3)
    accepted = []

    async def persist(batch):
        entered.set()
        await release.wait()
        accepted.extend(batch)

    async def live_loop():
        await o.live_pass()
        await asyncio.Event().wait()

    async def repair():
        await asyncio.Event().wait()

    async def fetch():
        await o.enqueue_live(data)

    o.persist, o.fetch_live, o.live_loop, o.repair_loop = (
        persist,
        fetch,
        live_loop,
        repair,
    )
    task = asyncio.create_task(o.run())
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert accepted == data and o.live_queue.empty()


async def test_run_restarts_writer_bug_without_cancelling_siblings(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    stored, repair_started, repair_cancelled = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    calls = 0

    async def persist(batch):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("unexpected bug")
        stored.set()

    async def live_loop():
        await o.live_pass()
        await asyncio.Event().wait()

    async def repair():
        repair_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            repair_cancelled.set()

    async def fetch():
        await o.enqueue_live(events())

    o.persist, o.fetch_live, o.live_loop, o.repair_loop = (
        persist,
        fetch,
        live_loop,
        repair,
    )
    task = asyncio.create_task(o.run())
    sibling = asyncio.create_task(asyncio.Event().wait())
    try:
        await asyncio.wait_for(stored.wait(), 2)
        await repair_started.wait()
        done, _ = await asyncio.wait(
            {task, sibling}, timeout=0.02, return_when=asyncio.FIRST_COMPLETED
        )
        assert not done and not repair_cancelled.is_set()
        assert o.status()["writer_restarts"] == 1
        assert o.status()["writer_flush_failures"] == {}
        assert o.status()["writer_dropped_rows"] == 0
    finally:
        task.cancel()
        sibling.cancel()
        await asyncio.gather(task, sibling, return_exceptions=True)


async def test_unexpected_writer_cancellation_restarts_in_place():
    o = owner()
    writer = o.start_live_writer()
    await asyncio.sleep(0)
    writer.cancel()
    await asyncio.sleep(0.02)
    assert not writer.done()
    assert o.status()["writer_restarts"] == 1
    await o.live_pass()
    await o.stop_live_writer()


async def test_bug_during_duplicate_flush_preserves_dequeued_event(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    o = owner()
    original = events()[0]
    revised = original.model_copy(update={"close": original.close + 1})
    calls = 0
    stored = []

    async def persist(batch):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("unexpected bug")
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live([original])
        await o.enqueue_live([revised])

    o.persist, o.fetch_live = persist, fetch
    await asyncio.wait_for(pass_and_shutdown(o), 2)
    assert stored == [original, revised]
    assert o.status()["writer_restarts"] == 1
    await o.live_queue.join()


async def test_writer_task_cancelled_before_entry_is_restarted():
    o = owner()
    stored = []

    async def persist(batch):
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live(events())

    o.persist, o.fetch_live = persist, fetch
    writer = o.start_live_writer()
    writer.cancel()
    await asyncio.sleep(0)
    await o.live_pass()
    await o.stop_live_writer()
    assert len(stored) == 1
    assert o.status()["writer_restarts"] == 1


async def test_shutdown_during_retry_finishes_accepted_batch(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 0.01)
    monkeypatch.setattr(module, "LIVE_FLUSH_BACKOFF", (0.03, 0.06))
    o = owner()
    failed = asyncio.Event()
    data = events(3)
    stored = []
    calls = 0

    async def persist(batch):
        nonlocal calls
        calls += 1
        if calls == 1:
            failed.set()
            raise TimeoutError("commit timed out")
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live(data)

    async def live_loop():
        await o.live_pass()
        await asyncio.Event().wait()

    async def repair():
        await asyncio.Event().wait()

    o.persist, o.fetch_live, o.live_loop, o.repair_loop = (
        persist,
        fetch,
        live_loop,
        repair,
    )
    task = asyncio.create_task(o.run())
    await asyncio.wait_for(failed.wait(), 2)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert stored == data
    assert o.status()["writer_flush_failures"] == {"timeout": 1}
    assert o.status()["writer_dropped_rows"] == 0
    await o.live_queue.join()


async def test_bug_during_final_shutdown_flush_preserves_stop_and_batch(monkeypatch):
    monkeypatch.setattr(module, "LIVE_FLUSH_SECONDS", 100)
    o = owner()
    data = events(3)
    calls = 0
    stored = []

    async def persist(batch):
        nonlocal calls
        calls += 1
        assert o.writer_stop_requested
        if calls == 1:
            raise ValueError("unexpected final flush bug")
        stored.extend(batch)

    async def fetch():
        await o.enqueue_live(data)

    o.persist, o.fetch_live = persist, fetch
    await asyncio.wait_for(pass_and_shutdown(o), 2)
    assert stored == data and o.status()["writer_restarts"] == 1
    assert o.status()["writer_dropped_rows"] == 0
    await o.live_queue.join()

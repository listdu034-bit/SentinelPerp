"""Local-only observations: clocks, HTTP headers/body, writes, bounded lifetime."""

import asyncio
import json
import time
from contextlib import asynccontextmanager, suppress
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import web
from test_book_rest import BTC, CLOSE, FakeClock, book, sampler

from backend.collector.book_rest import BookPacer, BookRestSampler
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.diagnostics import (
    BOOK_WRITE,
    LoopHealth,
    RequestTiming,
    Samples,
    SweepTimings,
)
from backend.collector.rest import RestClient
from backend.config.settings import Settings
from backend.storage.models import OrderBookSnapshot, utc_timestamp


async def test_loop_lag_idle_then_block_and_status_interval():
    health = LoopHealth()
    task = asyncio.create_task(health.run())
    try:
        await asyncio.sleep(0.35)
        health.snapshot_interval()
        assert health.status()["loop_lag"]["count"] >= 2
        assert health.status()["loop_lag"]["max_seconds"] < 0.1
        await asyncio.sleep(0.02)
        time.sleep(0.3)  # Deliberately block this event loop, no external load.
        await asyncio.sleep(0.12)
        health.snapshot_interval()
        status = health.status()
        assert status["loop_lag"]["max_seconds"] >= 0.2
        assert status["loop_lag"]["over_100ms"] >= 1
        assert status["process_cpu_percent"] >= 0
        health.snapshot_interval()
        assert health.status()["loop_lag"]["count"] == 0
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@asynccontextmanager
async def exchange(hung=False):
    release = asyncio.Event()

    async def handler(request):
        await asyncio.sleep(0.02)
        response = web.StreamResponse(headers={"Content-Type": "application/json"})
        await response.prepare(request)
        payload = json.dumps(
            {"code": "0", "data": [book(ts=str(int((time.time() - 1) * 1000)))]}
        ).encode()
        # Let the client observe headers before sending an incomplete JSON chunk.
        await asyncio.sleep(0.02)
        split = len(payload) // 2
        await response.write(payload[:split])
        if hung:
            await release.wait()
        else:
            await asyncio.sleep(0.2)
        with suppress(ConnectionResetError):
            await response.write(payload[split:])
            await response.write_eof()
        return response

    app = web.Application()
    app.router.add_get("/api/v5/market/{endpoint}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        release.set()
        await runner.cleanup()


@pytest.mark.parametrize("use_full", [False, True])
async def test_dispatch_headers_full_multichunk_body_by_endpoint(use_full):
    async with exchange() as address:
        normal = RestClient(address, BookPacer(), observe_http=True)
        full = RestClient(address, BookPacer(1.1), observe_http=True)
        close = time.time() + 0.5
        owner = BookRestSampler(normal, lambda: {BTC}, AsyncMock(), full_rest=full)
        if use_full:
            owner.full_choices[BTC] = {"size": 1000}
        try:
            await owner.sweep(close)
            name = "books-full" if use_full else "books"
            metrics = owner.status()["diagnostics"]["endpoints"][name]["timings"]
            assert metrics["dispatch_delay"]["count"] == 1
            assert metrics["dispatch_delay"]["max_seconds"] < 0.1
            assert metrics["headers"]["count"] == metrics["body"]["count"] == 1
            assert 0.018 <= metrics["headers"]["p50_seconds"] < 0.3
            assert (
                metrics["body"]["p50_seconds"] - metrics["headers"]["p50_seconds"]
                >= 0.2
            )
            assert all(
                not trace.on_response_chunk_received
                for trace in (full if use_full else normal).http.conn.trace_configs
            )
            owner.publish.assert_awaited_once()
        finally:
            await normal.close()
            await full.close()


async def test_body_stalled_after_first_chunk_ends_at_original_deadline():
    async with exchange(hung=True) as address:
        client = RestClient(address, BookPacer(), observe_http=True)
        # Late join: exercise the unchanged C+5 drain, rather than wait 29s.
        close = time.time() + 0.1
        owner = BookRestSampler(client, lambda: {BTC}, AsyncMock())
        try:
            with patch("backend.collector.book_rest.log.warning") as warning:
                await owner.sweep(close)
            status = owner.status()["diagnostics"]["endpoints"]["books"]
            assert status["reasons"]["deadline"] == 1
            assert status["timings"]["headers"]["count"] == 1
            assert status["timings"]["body"]["count"] == 0
            assert status["timings"]["http_incomplete"]["count"] == 1
            assert status["timings"]["http_incomplete"]["max_seconds"] >= 4.9
            assert warning.call_args.kwargs["failure_reasons"] == {"deadline": 1}
            assert "loop_lag_max_seconds" in warning.call_args.kwargs
            owner.publish.assert_not_awaited()
        finally:
            await client.close()


async def test_dispatch_delay_includes_scheduled_task_block():
    clock = FakeClock(CLOSE - 1)
    client = RestClient("https://invalid.local", BookPacer())

    async def read(address):
        await clock.sleep(0.01)
        return json.dumps({"code": "0", "data": [book()]})

    client.http.read = read
    owner = BookRestSampler(client, lambda: {BTC}, AsyncMock())
    original = client.pacer.acquire

    async def acquire(priority):
        await original(priority)
        # Simulate a late actual-send pacer consumer, after dispatcher chose it.
        from backend.collector.diagnostics import BOOK_REQUEST

        if BOOK_REQUEST.get() is not None:
            time.sleep(0.03)

    client.pacer.acquire = acquire
    try:
        await clock.run(owner.sweep(CLOSE))
        assert (
            owner.status()["diagnostics"]["endpoints"]["books"]["timings"][
                "dispatch_delay"
            ]["max_seconds"]
            >= 0.025
        )
    finally:
        await client.close()


async def test_write_observation_waits_behind_slots_and_excludes_redis():
    db = SimpleNamespace(submit_book=AsyncMock(), book_queue=asyncio.Queue(1))
    durable = asyncio.get_running_loop().create_future()
    db.submit_book.return_value = durable
    redis_gate = asyncio.Event()

    async def redis_write(*args):
        await redis_gate.wait()

    wrapper = CryptofeedWrapper(
        Settings(_env_file=None),
        db,
        SimpleNamespace(set_latest=redis_write),
        SimpleNamespace(),
        SimpleNamespace(check=AsyncMock()),
    )
    wrapper.book_slots = asyncio.Semaphore(0)
    metrics = SweepTimings(CLOSE)
    token = BOOK_WRITE.set(RequestTiming(metrics, "books", time.monotonic()))
    event = OrderBookSnapshot(
        time=utc_timestamp(CLOSE - 1),
        symbol=BTC,
        receipt_timestamp=utc_timestamp(CLOSE),
        bids=[(99, 1)],
        asks=[(101, 1)],
    )
    try:
        task = asyncio.create_task(wrapper.publish_rest_book(event))
        await asyncio.sleep(0.02)
        db.submit_book.assert_not_awaited()
        wrapper.book_slots.release()
        await task
        await asyncio.sleep(0.02)
        durable.set_result(None)
        await asyncio.sleep(0.01)
        timings = metrics.status()["endpoints"]["books"]
        assert timings["writes_waited_backpressure"] == 1
        assert timings["timings"]["admission_wait"]["max_seconds"] >= 0.018
        assert timings["timings"]["enqueue_to_commit"]["count"] == 1
        assert timings["timings"]["publish_to_commit"]["max_seconds"] >= 0.038
        assert wrapper.writes  # Redis is still waiting; commit metric is ready.
    finally:
        BOOK_WRITE.reset(token)
        redis_gate.set()
        await asyncio.gather(*wrapper.writes)


async def test_thousand_sweeps_do_not_accumulate_diagnostic_state():
    owner = sampler((BTC,))
    owner.rest.pacer.reserve = AsyncMock()
    shape = None
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        for _ in range(1000):
            await owner.sweep(CLOSE)
            metrics = owner.status()["diagnostics"]
            current = len(json.dumps(metrics))
            shape = current if shape is None else shape
            assert current == shape
            assert all(
                len(sample.values) <= 2048
                for endpoint in owner.last_diagnostics.endpoints.values()
                for sample in endpoint.values()
            )
    samples = Samples()
    for _ in range(10000):
        samples.add(0.001)
    assert len(samples.values) == 2048 and samples.status()["count"] == 10000


def test_late_write_summary_keeps_its_sweep_and_stays_bounded():
    from backend.collector.diagnostics import WriteTiming

    old, current = SweepTimings(CLOSE), SweepTimings(CLOSE + 60)
    write = WriteTiming(RequestTiming(old, "books", time.monotonic()))
    write.admitted()
    old.finished = True
    with patch("backend.collector.diagnostics.log.info") as output:
        write.committed()
        write.finish()
    assert output.call_count == 1
    assert output.call_args.kwargs["close"] == CLOSE
    assert output.call_args.kwargs["pending_writes"] == 0
    assert (
        output.call_args.kwargs["endpoints"]["books"]["timings"]["enqueue_to_commit"][
            "count"
        ]
        == 1
    )
    assert (
        current.status()["endpoints"]["books"]["timings"]["enqueue_to_commit"]["count"]
        == 0
    )


def test_threshold_counts_and_process_cpu_interval():
    health = LoopHealth()
    for seconds in (0.15, 0.6, 1.1):
        health.record(seconds)
    status = health.samples.status()
    assert (status["over_100ms"], status["over_500ms"], status["over_1s"]) == (3, 2, 1)
    health.wall, health.cpu = 10, 1
    with (
        patch("backend.collector.diagnostics.monotonic", return_value=20),
        patch("backend.collector.diagnostics.process_time", return_value=1.5),
    ):
        health.snapshot_interval()
    assert health.status()["process_cpu_percent"] == 5

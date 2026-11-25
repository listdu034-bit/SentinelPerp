"""Offline hedges: real pacing/HTTP timeout, simulated wire latency, no OKX."""

import asyncio
import json
import subprocess
import sys
import time
from collections import Counter
from contextlib import asynccontextmanager
from pathlib import Path
from types import ModuleType
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
from aiohttp import web
from test_book_rest import BTC, CLOSE, ETH, FakeClock, book, rolling_max

from backend.collector.book_rest import REQUEST_INTERVAL, BookPacer, BookRestSampler
from backend.collector.diagnostics import BOOK_REQUEST
from backend.collector.rest import RestClient
from backend.config.settings import Settings


class Exchange:
    def __init__(self, clock, delay, stamp=None, header_delay=None):
        self.clock, self.delay, self.stamp, self.header_delay = (
            clock,
            delay,
            stamp,
            header_delay,
        )
        self.starts = []
        self.counts = Counter()

    def read(self, lane):
        async def read(address):
            symbol = parse_qs(urlsplit(address).query)["instId"][0]
            self.counts[lane, symbol] += 1
            attempt = self.counts[lane, symbol]
            started = self.clock.now
            self.starts.append((lane, symbol, started))
            delay = self.delay(lane, symbol, attempt)
            observation = BOOK_REQUEST.get()
            if self.header_delay is not None:
                await self.clock.sleep(self.header_delay)
                observation.headers()
                await self.clock.sleep(delay - self.header_delay)
            else:
                await self.clock.sleep(delay)
                observation.headers()
            stamp = self.stamp(lane) if self.stamp else started - 0.01
            return json.dumps({"code": "0", "data": [book(ts=str(int(stamp * 1000)))]})

        return read


@asynccontextmanager
async def setup(
    clock,
    delay,
    *,
    symbols=(BTC,),
    full=False,
    stamp=None,
    header_delay=None,
    **options,
):
    exchange = Exchange(clock, delay, stamp, header_delay)
    normal_pacer, full_pacer = BookPacer(), BookPacer(1.1)
    normal = RestClient("https://invalid.local", normal_pacer)
    full_client = RestClient("https://invalid.local", full_pacer)
    hedge = RestClient("https://invalid.local", full_pacer if full else normal_pacer)
    normal.http.read = full_client.http.read = exchange.read("original")
    hedge.http.read = exchange.read("hedge")
    owner = BookRestSampler(
        normal,
        lambda: set(symbols),
        AsyncMock(),
        full_rest=full_client,
        hedge_rest=None if full else hedge,
        full_hedge_rest=hedge if full else None,
        **options,
    )
    if full:
        owner.full_choices = {s: {"size": 1000} for s in symbols}
    try:
        yield owner, exchange
    finally:
        await normal.close()
        await full_client.close()
        await hedge.close()


async def test_seven_second_original_hedge_wins_and_really_saves_row():
    clock = FakeClock(CLOSE - 1.8)
    async with setup(clock, lambda lane, s, n: 7 if lane == "original" else 0.2) as (
        o,
        x,
    ):
        await clock.run(o.sweep(CLOSE))
        o.publish.assert_awaited_once()
        assert [row[0] for row in x.starts] == ["original", "hedge"]
        assert x.starts[1][2] - x.starts[0][2] == pytest.approx(1, abs=0.001)
        assert o.status()["hedges"]["books"] == dict(
            started=1,
            won=1,
            original_won_after_hedge=0,
            failed=0,
            rows_saved=1,
            original_timeouts=0,
        )
        assert o.counts["rows"] == 1 and o.counts["failures"] == 0


@pytest.mark.parametrize(
    "original,hedge,winner", [(2, 0.2, "hedge"), (1.2, 0.5, "original")]
)
async def test_both_valid_only_first_wins(original, hedge, winner):
    clock = FakeClock(CLOSE - 3)
    async with setup(
        clock, lambda lane, s, n: original if lane == "original" else hedge
    ) as (o, x):
        await clock.run(o.sweep(CLOSE))
        o.publish.assert_awaited_once()
        counters = o.status()["hedges"]["books"]
        assert counters["started"] == 1
        assert counters["won"] == int(winner == "hedge")
        assert counters["original_won_after_hedge"] == int(winner == "original")
        assert counters["rows_saved"] == 0  # A valid original did finish before C+5.
        assert counters["failed"] == 0


async def test_postclose_hedge_is_rejected_original_can_still_win():
    clock = FakeClock(CLOSE - 3)
    async with setup(
        clock,
        lambda lane, s, n: 2 if lane == "original" else 0.2,
        stamp=lambda lane: CLOSE + 1 if lane == "hedge" else CLOSE - 2,
    ) as (o, x):
        await clock.run(o.sweep(CLOSE))
        o.publish.assert_awaited_once()
        assert o.publish.call_args.args[0].book_timestamp.timestamp() <= CLOSE
        assert o.counts["after_close"] == 1
        assert o.status()["hedges"]["books"]["failed"] == 1
        assert o.status()["endpoint_failures"]["books"] == {"after_close": 1}


async def test_received_headers_with_slow_body_does_not_hedge():
    clock = FakeClock(CLOSE - 2)
    async with setup(clock, lambda lane, s, n: 10, header_delay=0.2) as (o, x):
        await clock.run(o.sweep(CLOSE))
        assert o.status()["hedges"]["books"]["started"] == 0
        assert all(row[0] == "original" for row in x.starts)


@pytest.mark.parametrize("full,maximum", [(False, 3), (False, 30), (True, 2)])
async def test_all_stall_budget_pacing_and_no_postclose_start(full, maximum):
    clock = FakeClock(CLOSE - 24)
    symbols = [BTC, ETH, *[f"S{i}-USDT-SWAP" for i in range(38)]]
    async with setup(
        clock, lambda *args: 100, symbols=symbols, full=full, hedge_max=maximum
    ) as (o, x):
        await clock.run(o.sweep(CLOSE))
        name = "books-full" if full else "books"
        assert 0 < o.status()["hedges"][name]["started"] <= maximum
        assert sum(lane == "hedge" for lane, s, t in x.starts) <= maximum
        assert all(t < CLOSE for lane, s, t in x.starts)
        starts = sorted(t for lane, s, t in x.starts)
        assert rolling_max(starts) <= 32
        if full:
            assert all(b - a >= 1.1 - 0.2 - 0.0002 for a, b in zip(starts, starts[1:]))
        assert len({s for lane, s, t in x.starts if lane == "hedge"}) == sum(
            lane == "hedge" for lane, s, t in x.starts
        )


async def test_full_threshold_is_two_point_five_seconds():
    clock = FakeClock(CLOSE - 8)
    async with setup(
        clock, lambda lane, s, n: 13 if lane == "original" else 0.8, full=True
    ) as (o, x):
        await clock.run(o.sweep(CLOSE))
        assert x.starts[1][2] - x.starts[0][2] == pytest.approx(2.5, abs=0.001)
        assert o.status()["hedges"]["books-full"]["won"] == 1
        o.publish.assert_awaited_once()


async def test_fifteen_second_timeout_retry_cannot_hedge_twice():
    clock = FakeClock(CLOSE - 24)
    symbols = [BTC, ETH, *[f"S{i:02}-USDT-SWAP" for i in range(19)]]
    cold = sorted(symbols)[-1]  # reverse-ranked cold item is dispatched at C-24.

    def delay(lane, s, n):
        return 100 if s == cold and (lane == "hedge" or n == 1) else 0.2

    async with setup(clock, delay, symbols=symbols, hedge_max=1) as (o, x):
        await clock.run(o.sweep(CLOSE))
        counters = o.status()["hedges"]["books"]
        assert counters["original_timeouts"] == 1
        assert counters["started"] == counters["failed"] == 1
        assert x.counts["original", cold] == 2 and x.counts["hedge", cold] == 1
        assert o.status()["endpoint_failures"]["books"]["timeout"] == 2
        assert o.counts["rows"] == len(symbols)
        assert o.publish.await_count == len(symbols)


async def test_disabled_and_no_stalls_match_main_schedule_and_counters():
    module = ModuleType("legacy_book_hedge_test")
    sys.modules[module.__name__] = module
    source = subprocess.check_output(
        ["git", "show", "c99776f:backend/collector/book_rest.py"],
        cwd=Path(__file__).parents[1],
        text=True,
    )
    exec(compile(source, "main:book_rest.py", "exec"), module.__dict__)
    symbols = [BTC, ETH, *[f"S{i:02}-USDT-SWAP" for i in range(25)]]
    results = []
    for mode in ("main", "disabled", "enabled"):
        clock = FakeClock(CLOSE - 24)
        if mode == "main":
            client = RestClient("https://invalid.local", module.BookPacer())
            exchange = Exchange(clock, lambda *args: 0.2)
            client.http.read = exchange.read("original")
            owner = module.BookRestSampler(client, lambda: set(symbols), AsyncMock())
            try:
                with patch.object(module, "time", lambda: clock.now):
                    await clock.run(owner.sweep(CLOSE))
                results.append((exchange.starts, dict(owner.counts)))
            finally:
                await client.close()
        else:
            async with setup(
                clock,
                lambda *args: 0.2,
                symbols=symbols,
                hedge_enabled=mode == "enabled",
            ) as (o, x):
                await clock.run(o.sweep(CLOSE))
                assert o.status()["hedges"]["books"]["started"] == 0
                results.append((x.starts, dict(o.counts)))
    for starts, counts in results[1:]:
        assert [v[:2] for v in starts] == [v[:2] for v in results[0][0]]
        assert [v[2] for v in starts] == pytest.approx(
            [v[2] for v in results[0][0]], abs=0.001
        )
        expected = dict(results[0][1])
        expected.update(forgiven_count=0, forgiven_seconds=0.0)
        elapsed = counts.pop("last_sweep_seconds")
        assert elapsed == pytest.approx(
            expected.pop("last_sweep_seconds"), abs=REQUEST_INTERVAL
        )
        assert counts == expected


async def test_idle_gaps_between_cold_full_and_hot_forgive_no_debt():
    clock = FakeClock(CLOSE - 24)
    full_symbol = "FULL-USDT-SWAP"
    symbols = [BTC, ETH, full_symbol, *[f"S{i:02}-USDT-SWAP" for i in range(25)]]
    async with setup(clock, lambda *args: 0.01, symbols=symbols) as (owner, exchange):
        owner.full_choices[full_symbol] = {"size": 1000}
        await clock.run(owner.sweep(CLOSE))
        status = owner.status()["diagnostics"]
        assert all(
            status["max_in_flight"][phase] > 0 for phase in ("cold", "full", "hot")
        )
        starts = [started for _, _, started in exchange.starts]
        assert sum(b - a > 1 for a, b in zip(starts, starts[1:])) >= 2
        assert status["forgiven_count"] == 0
        assert status["forgiven_seconds"] == 0.0


async def test_cold_loop_stall_forgives_one_slot_debt():
    clock = FakeClock(CLOSE - 24)
    symbols = [BTC, ETH, *[f"S{i:02}-USDT-SWAP" for i in range(25)]]
    starts = 0

    def delay(*args):
        nonlocal starts
        starts += 1
        if starts == 3:
            # Block the loop partway through cold dispatch, before
            # dispatch can request the next slot.
            clock.now += 0.5
        return 0.01

    async with setup(clock, delay, symbols=symbols) as (owner, _):
        await clock.run(owner.sweep(CLOSE))
        status = owner.status()["diagnostics"]
        assert status["forgiven_count"] == 1
        assert status["forgiven_seconds"] == pytest.approx(
            0.5 - REQUEST_INTERVAL, abs=0.001
        )


async def test_retry_after_full_queue_empties_forgives_no_debt():
    clock = FakeClock(CLOSE - 24)
    async with setup(clock, lambda *args: 0.01, full=True, hedge_enabled=False) as (
        owner,
        _,
    ):
        read = owner.full_rest.http.read
        starts = []

        async def fail_once(address):
            starts.append(clock.now)
            if len(starts) == 1:
                # The only symbol has left the queue. Let its old slot expire
                # before the response failure makes the retry ready.
                await clock.sleep(1.5)
                raise TimeoutError
            return await read(address)

        owner.full_rest.http.read = fail_once
        await clock.run(owner.sweep(CLOSE))
        await owner.close()
        assert len(starts) == 2
        assert owner.counts["rows"] == 1
        assert owner.counts["forgiven_count"] == 0
        assert owner.counts["forgiven_seconds"] == 0.0


def test_default_settings_and_shared_pacer_guard():
    settings = Settings(_env_file=None)
    assert not settings.book_hedge_enabled and settings.book_hedge_after_seconds == 1
    assert (
        settings.book_hedge_max_per_sweep == 30
        and settings.book_full_hedge_after_seconds == 2.5
    )
    original = RestClient("https://invalid.local", BookPacer())
    other = RestClient("https://invalid.local", BookPacer())
    with pytest.raises(ValueError, match="share"):
        BookRestSampler(original, lambda: set(), AsyncMock(), hedge_rest=other)


async def test_hedges_use_a_separate_reusable_tcp_pool():
    connections = {"original": set(), "hedge": set()}

    async def handler(request):
        lane = request.match_info["lane"]
        connections[lane].add(request.transport)
        started = time.time()
        await asyncio.sleep(0.15 if lane == "original" else 0.01)
        return web.json_response(
            {"code": "0", "data": [book(ts=str(int((started - 0.01) * 1000)))]}
        )

    app = web.Application()
    app.router.add_get("/{lane}/api/v5/market/books", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    address = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"
    pacer = BookPacer()
    original = RestClient(address + "/original", pacer, observe_http=True)
    hedge = RestClient(
        address + "/hedge", pacer, observe_http=True, keepalive_seconds=180
    )
    owner = BookRestSampler(
        original, lambda: {BTC}, AsyncMock(), hedge_rest=hedge, hedge_after=0.03
    )
    try:
        for _ in range(3):
            await owner.sweep(time.time() + 0.5)
            assert owner.status()["hedges"]["books"]["won"] == 1
        assert owner.publish.await_count == 3
        assert len(connections["original"]) == len(connections["hedge"]) == 1
        assert not (connections["original"] & connections["hedge"])
        assert original.http.conn.connector is not hedge.http.conn.connector
        assert hedge.http.conn.connector._keepalive_timeout == 180
    finally:
        await original.close()
        await hedge.close()
        await runner.cleanup()


async def test_eager_original_is_drained_after_owner_cancel():
    from backend.collector.book_hedge import BookHedges
    from backend.collector.diagnostics import RequestTiming, SweepTimings

    hedges = BookHedges()
    observation = RequestTiming(SweepTimings(CLOSE), "books", time.monotonic())
    entered = asyncio.Event()
    never = asyncio.Event()

    async def fetch():
        observation.start()
        entered.set()
        await never.wait()

    class Group:
        def __init__(self):
            self.tasks = []

        def create_task(self, coroutine):
            task = asyncio.create_task(coroutine)
            self.tasks.append(task)
            return task

    group = Group()
    owner = asyncio.create_task(
        hedges.race(
            symbol=BTC,
            endpoint="books",
            group=group,
            observation=observation,
            fetch=fetch,
            hedge_fetch=AsyncMock(),
            threshold=100,
            maximum=1,
        )
    )
    await entered.wait()
    owner.cancel()
    await asyncio.gather(owner, return_exceptions=True)
    await hedges.close()
    await asyncio.gather(*group.tasks, return_exceptions=True)
    assert not any(not task.done() for task in hedges.originals)

"""Anchored slots, actual-send rolling budget and production-window busy loop."""

import asyncio
import json
import os
from pathlib import Path

import pytest
from test_book_hedge import setup
from test_book_hedge_busy import busy_sweep, revision_module
from test_book_rest import BTC, CLOSE, ETH, FakeClock, rolling_max

from backend.collector import book_rest
from backend.collector.book_rest import REQUEST_INTERVAL, BookPacer


async def test_busy_loop_production_window_289_both_hedge_modes():
    revision = os.environ.get("BOOK_PACER_TEST_REVISION")
    module = revision_module(revision) if revision else book_rest
    results = [
        await busy_sweep(
            module,
            enabled,
            lead_seconds=module.COLD_LEAD_SECONDS,
            hot_lead=module.HOT_LEAD_SECONDS,
        )
        for enabled in (False, True)
    ]
    out = Path(__file__).parents[1] / "data/book-pacer-drift"
    out.mkdir(parents=True, exist_ok=True)
    (out / ("busy-" + (revision or "fixed") + ".json")).write_text(
        json.dumps(results, indent=2)
    )
    assert all(r["starts"] == r["rows"] == 289 for r in results), results
    assert all(r["all_starts_preclose"] and r["hedge_starts"] == 0 for r in results), (
        results
    )


@pytest.mark.parametrize("stall", [0.5, 3.0])
@pytest.mark.parametrize("hedge", [False, True])
async def test_mid_sweep_stall_actual_starts_never_exceed_32(stall, hedge):
    clock = FakeClock(CLOSE - 24)
    symbols = [BTC, ETH, *[f"P{i:03}-USDT-SWAP" for i in range(287)]]
    delay = (lambda *args: 100) if hedge else (lambda *args: 0.2)
    async with setup(clock, delay, symbols=symbols, hedge_enabled=hedge) as (
        owner,
        exchange,
    ):
        old_sleep = clock.sleep
        injected = False

        async def sleep(seconds):
            nonlocal injected
            if seconds == 0 and len(exchange.starts) >= 10 and not injected:
                injected = True
                clock.now += stall
            await old_sleep(seconds)

        clock.sleep = sleep
        await clock.run(owner.sweep(CLOSE))
        starts = [t for lane, symbol, t in exchange.starts]
        assert injected
        assert rolling_max(starts) <= 32
        assert all(t < CLOSE for t in starts)
        assert owner.status()["hedges"]["books"]["started"] <= 30
        assert len(owner.rest.pacer.sent) <= 32


@pytest.mark.parametrize("stall", [0.5, 3.0])
@pytest.mark.parametrize("interval", [REQUEST_INTERVAL, 1.1])
async def test_long_stall_is_forgiven_then_resumes_nominal_slots(stall, interval):
    clock = FakeClock(CLOSE - 100)
    pacer = BookPacer(interval)
    starts = []

    async def run():
        for i in range(90):
            if i == 15:
                clock.now += stall
            await pacer.acquire()
            starts.append(clock.now)

    await clock.run(run())
    assert rolling_max(starts) <= 32
    after = starts[15:]
    assert after[1] - after[0] >= interval - 0.0001
    assert after[-1] - after[0] == pytest.approx((len(after) - 1) * interval, abs=0.001)


async def test_short_lateness_is_recovered_and_full_uses_same_rule():
    clock = FakeClock(CLOSE - 100)
    for interval in (REQUEST_INTERVAL, 1.1):
        pacer = BookPacer(interval)
        starts = []

        async def run():
            for i in range(20):
                if i == 5:
                    clock.now += interval + 0.1
                await pacer.acquire()
                starts.append(clock.now)

        await clock.run(run())
        # The .1s late wake doesn't permanently shift the next nominal slot.
        assert starts[8] - starts[0] == pytest.approx(8 * interval, abs=0.001)
        assert rolling_max(starts) <= 32


async def test_cooldown_discards_old_credit_for_all_prepaid_tickets():
    clock = FakeClock(CLOSE - 20)
    pacer = BookPacer()
    starts = []

    async def send():
        token = book_rest._PREPAID.set((pacer, CLOSE))
        try:
            await pacer.acquire()
            starts.append(clock.now)
        finally:
            book_rest._PREPAID.reset(token)

    async def run():
        await pacer.acquire()
        clock.now += 0.15  # There is catch-up credit before backoff.
        pacer.backoff()
        cooldown = pacer.cooldown_until
        await asyncio.gather(*(send() for _ in range(8)))
        assert starts[0] >= cooldown

    await clock.run(run())
    assert all(b - a >= REQUEST_INTERVAL - 0.0001 for a, b in zip(starts, starts[1:]))
    assert rolling_max(starts) <= 32


async def test_quiet_289_slots_finish_at_nominal_schedule():
    old = revision_module("413e398")
    measured = []
    for cls in (old.BookPacer, BookPacer):
        clock = FakeClock(CLOSE - 100)
        pacer = cls()
        starts = []

        async def run():
            for _ in range(289):
                await pacer.acquire()
                starts.append(clock.now)

        await clock.run(run())
        measured.append(starts[-1] - starts[0])
        assert rolling_max(starts) <= 32
    assert measured[1] == pytest.approx(288 * REQUEST_INTERVAL, abs=0.001)
    assert abs(measured[1] - measured[0]) <= REQUEST_INTERVAL


async def test_short_debt_that_would_make_33_starts_hits_the_hard_window():
    clock = FakeClock(CLOSE - 100)
    pacer = BookPacer()
    starts = []

    async def run():
        for i in range(90):
            if i == 10:
                clock.now += REQUEST_INTERVAL + 0.19
            await pacer.acquire()
            starts.append(clock.now)

    await clock.run(run())
    assert rolling_max(starts) == 32
    assert any(b - a < REQUEST_INTERVAL * 0.5 for a, b in zip(starts, starts[1:]))


@pytest.mark.parametrize("stall", [0.5, 3])
async def test_actual_http_entry_after_synchronous_post_grant_stall(stall):
    clock = FakeClock(CLOSE - 24)
    async with setup(
        clock,
        lambda *args: 0.2,
        symbols=[BTC, ETH, *[f"M{i:03}-USDT-SWAP" for i in range(287)]],
    ) as (owner, exchange):
        pacer = owner.rest.pacer
        acquire = pacer.acquire
        blocked = False

        async def delayed(priority=0):
            nonlocal blocked
            await acquire(priority)
            if len(exchange.starts) >= 10 and not blocked:
                blocked = True
                clock.now += stall

        pacer.acquire = delayed
        await clock.run(owner.sweep(CLOSE))
        assert blocked
        assert rolling_max([t for lane, s, t in exchange.starts]) <= 32
        assert all(t < CLOSE for lane, s, t in exchange.starts)


async def test_synchronous_post_grant_stall_cannot_start_after_close():
    clock = FakeClock(CLOSE - 0.05)
    async with setup(clock, lambda *args: 0.2, hedge_enabled=False) as (
        owner,
        exchange,
    ):
        pacer = owner.rest.pacer
        acquire = pacer.acquire

        async def delayed(priority=0):
            await acquire(priority)
            clock.now = CLOSE + 0.01

        pacer.acquire = delayed
        await clock.run(owner.sweep(CLOSE))
        assert exchange.starts == []
        assert owner.counts["not_reached"] == 1 and owner.counts["rows"] == 0
        assert not pacer.sent

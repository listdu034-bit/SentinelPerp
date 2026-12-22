"""Virtual-clock catch-up tests; all HTTP and storage are in-memory fakes."""

import asyncio
import json
import math
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest
from test_long_short import BTC, MemoryDB, make_rest

from backend.collector import long_short
from backend.collector.completeness import Completeness
from backend.collector.long_short import ENDPOINTS, LongShortCollector, LongShortPacer
from backend.collector.rest import OkxError, RestClient

BASE = datetime(2026, 11, 18, 4, 15, tzinfo=timezone.utc)


class VirtualClock:
    def __init__(self, base=BASE, offset=60):
        self.base, self.offset, self.initial = base, offset, offset
        self.started = asyncio.get_running_loop().time()
        self.sleeps = []

    def wall(self):
        return self.base.timestamp() + self.offset

    def mono(self):
        # Parenthesize (offset - initial) so mono(start) == started and
        # mono(stop_offset) == started + (stop_offset - initial) bit-for-bit
        # regardless of host monotonic uptime.
        return self.started + (self.offset - self.initial)

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        if seconds > 0:
            target = self.mono() + seconds
            self.offset += seconds
            if self.mono() < target:
                self.offset = self.initial + (target - self.started)
                if self.mono() < target:
                    self.offset = self.initial + (
                        math.nextafter(target, math.inf) - self.started
                    )
        await asyncio.sleep(0)


def install_clock(monkeypatch, clock):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromtimestamp(clock.wall(), tz)

    monkeypatch.setattr(long_short, "datetime", Clock)
    monkeypatch.setattr(long_short, "time", clock.wall)
    monkeypatch.setattr(long_short, "monotonic", clock.mono)
    # Do not replace asyncio.sleep globally: DB/HTTP clients keep their own clocks.
    proxy = SimpleNamespace(
        Lock=asyncio.Lock,
        Queue=asyncio.Queue,
        TaskGroup=asyncio.TaskGroup,
        timeout=asyncio.timeout,
        sleep=clock.sleep,
    )
    monkeypatch.setattr(long_short, "asyncio", proxy)


@pytest.fixture
async def clock(monkeypatch):
    value = VirtualClock()
    install_clock(monkeypatch, value)
    return value


def payload(stamp):
    return [[str(int(stamp.timestamp() * 1000)), "1.5"]]


def pair(path):
    url = urlsplit(path)
    metric = next(
        metric for metric, endpoint in ENDPOINTS.items() if url.path == endpoint
    )
    return parse_qs(url.query)["instId"][0], metric


class HTTPError(Exception):
    def __init__(self, status):
        self.status = status


@pytest.mark.parametrize(
    "offset,minutes", [(0, -5), (59, -5), (60, 0), (299, 0), (360, 5)]
)
def test_expected_bucket_follows_the_due_round_slot(offset, minutes):
    assert long_short.round_slot(BASE.timestamp() + offset) == BASE + timedelta(
        minutes=minutes
    )


async def test_late_bucket_real_receipt_second_batch_and_log(clock, monkeypatch):
    db, calls = MemoryDB(), Counter()
    logger = SimpleNamespace(info=Mock(), warning=Mock())
    monkeypatch.setattr(long_short, "log", logger)

    def respond(path):
        key = pair(path)
        calls[key] += 1
        late = key[1] == "all_accounts" and calls[key] == 1
        return payload(BASE - timedelta(minutes=5) if late else BASE)

    owner = LongShortCollector(db, make_rest(respond), lambda: {BTC})
    await owner.round()
    assert calls == {
        (BTC, "all_accounts"): 2,
        (BTC, "top_accounts"): 1,
        (BTC, "top_positions"): 1,
    }
    assert db.insert_calls == 2 and len(db.rows) == 4
    receipt = next(k[-1] for k in db.rows if k[0] == BASE and k[2] == "all_accounts")
    assert receipt == BASE + timedelta(seconds=150)
    status = owner.status()
    assert status["catchup_requests"] == status["catchup_recovered"] == 1
    assert status["catchup_still_missing"] == 0
    assert logger.info.call_args.args == ("long_short_round",)
    assert logger.info.call_args.kwargs == status


async def test_up_to_date_pairs_issue_no_catchup_and_do_not_wait(clock):
    rest = make_rest(lambda path: payload(BASE))
    owner = LongShortCollector(MemoryDB(), rest, lambda: {BTC})
    await owner.round()
    assert rest.get.await_count == 3 and clock.sleeps == []
    assert owner.status()["catchup_requests"] == 0
    assert owner.status()["catchup_recovered"] == 0
    assert owner.status()["catchup_still_missing"] == 0


@pytest.mark.parametrize("failure", [ConnectionError(), HTTPError(503), []])
async def test_transport_5xx_and_empty_main_pass_are_retried_once(clock, failure):
    calls = Counter()

    def respond(path):
        key = pair(path)
        calls[key] += 1
        if key[1] == "all_accounts" and calls[key] == 1:
            if isinstance(failure, Exception):
                raise failure
            return failure
        return payload(BASE)

    owner = LongShortCollector(MemoryDB(), make_rest(respond), lambda: {BTC})
    await owner.round()
    assert calls == {
        (BTC, "all_accounts"): 2,
        (BTC, "top_accounts"): 1,
        (BTC, "top_positions"): 1,
    }
    assert owner.status()["catchup_recovered"] == 1
    assert owner.status()["failures"] == 1


@pytest.mark.parametrize("failure", [HTTPError(429), OkxError("50011"), HTTPError(400)])
async def test_rate_limit_and_non_retryable_errors_are_never_refetched(clock, failure):
    def respond(path):
        raise failure

    rest = make_rest(respond)
    owner = LongShortCollector(MemoryDB(), rest, lambda: {BTC})
    await owner.round()
    assert rest.get.await_count == 3
    assert owner.status()["catchup_requests"] == 0 and clock.sleeps == []


async def test_one_attempt_per_missing_pair_and_still_missing_counts(clock):
    rest = make_rest(lambda path: [])
    owner = LongShortCollector(MemoryDB(), rest, lambda: {BTC})
    await owner.round()
    assert rest.get.await_count == 6
    assert Counter(pair(call.args[0]) for call in rest.get.call_args_list) == {
        (BTC, metric): 2 for metric in ENDPOINTS
    }
    assert owner.status()["catchup_requests"] == 3
    assert owner.status()["catchup_recovered"] == 0
    assert owner.status()["catchup_still_missing"] == 3
    await owner.round()
    assert rest.get.await_count == 12
    assert owner.status()["catchup_requests"] == 6
    assert owner.status()["catchup_recovered"] == 0
    assert owner.status()["catchup_still_missing"] == 6


async def test_main_overrun_stops_catchup_without_new_requests(clock):
    def respond(path):
        clock.offset = 280
        return payload(BASE - timedelta(minutes=5))

    rest = make_rest(respond)
    owner = LongShortCollector(MemoryDB(), rest, lambda: {BTC})
    await owner.round()
    assert rest.get.await_count == 3 and owner.status()["catchup_requests"] == 0
    assert owner.status()["catchup_still_missing"] == 3


async def test_no_sleep_when_main_pass_finishes_after_earliest_start(clock):
    calls = Counter()

    def respond(path):
        key = pair(path)
        calls[key] += 1
        if key[1] == "top_accounts":
            clock.offset = 200
        return payload(BASE - timedelta(minutes=5) if calls[key] == 1 else BASE)

    owner = LongShortCollector(MemoryDB(), make_rest(respond), lambda: {BTC})
    await owner.round()
    assert clock.sleeps == pytest.approx([0], abs=1e-6, rel=0)
    assert owner.status()["catchup_requests"] == 3


async def test_stops_issuing_requests_at_next_slot_minus_twenty_seconds(clock):
    starts, calls = [], Counter()

    def respond(path):
        key = pair(path)
        calls[key] += 1
        starts.append(clock.offset)
        if calls[key] == 2:
            clock.offset = 280
            return payload(BASE)
        return payload(BASE - timedelta(minutes=5))

    owner = LongShortCollector(
        MemoryDB(), make_rest(respond), lambda: {BTC, "ETH-USDT-SWAP"}
    )
    await owner.round()
    assert len(starts) == 7 and all(start < 280 for start in starts)
    assert owner.status()["catchup_requests"] == 1
    assert owner.status()["catchup_still_missing"] == 5


async def test_same_pacer_honors_main_pass_429_cooldown_for_other_pairs(clock):
    pacer = LongShortPacer()
    client = RestClient("https://invalid.local", pacer)
    calls, starts = Counter(), []

    async def read(address):
        key = pair(address)
        calls[key] += 1
        if key[1] == "top_accounts":
            clock.offset = 175
            starts.append((key, clock.offset))
            raise HTTPError(429)
        starts.append((key, clock.offset))
        stamp = BASE - timedelta(minutes=5) if calls[key] == 1 else BASE
        return json.dumps({"code": "0", "data": payload(stamp)})

    client.http.read = read
    owner = LongShortCollector(MemoryDB(), client, lambda: {BTC})
    try:
        await owner.round()
        assert calls == {
            (BTC, "all_accounts"): 2,
            (BTC, "top_accounts"): 1,
            (BTC, "top_positions"): 2,
        }
        assert starts[2][1] >= starts[1][1] + 2
        assert owner.status()["rate_limits"] == 1
        assert owner.status()["catchup_recovered"] == 2
    finally:
        await client.close()


async def test_deadline_cancels_pacer_wait_before_an_http_send(monkeypatch):
    value = VirtualClock(offset=279.9)
    install_clock(monkeypatch, value)
    attempts = 0

    async def acquire(priority):
        nonlocal attempts
        attempts += 1
        if attempts > len(ENDPOINTS):
            await asyncio.Event().wait()

    pacer = SimpleNamespace(acquire=acquire, counts=Counter(), backoff=Mock())
    client = RestClient("https://invalid.local", pacer)
    reads = 0

    async def read(address):
        nonlocal reads
        reads += 1
        late = pair(address)[1] == "all_accounts"
        stamp = BASE - timedelta(minutes=5) if late else BASE
        return json.dumps({"code": "0", "data": payload(stamp)})

    client.http.read = read
    owner = LongShortCollector(MemoryDB(), client, lambda: {BTC})
    try:
        value.started = asyncio.get_running_loop().time()
        await owner.round()
        assert attempts == 4 and reads == 3
        assert owner.status()["catchup_still_missing"] == 1
    finally:
        await client.close()


async def test_paused_background_still_fetches_and_catches_up_all_289_symbols(clock):
    db, calls = MemoryDB(), Counter()
    db.gate.clear()
    db.background_status = {"paused": True}

    def respond(path):
        key = pair(path)
        calls[key] += 1
        stamp = BASE - timedelta(minutes=5) if calls[key] == 1 else BASE
        return payload(stamp)

    symbols = {f"S{i}-USDT-SWAP" for i in range(289)}
    owner = LongShortCollector(db, make_rest(respond), lambda: symbols)
    # Main blocks on the permanently held gate; bound that regression in CI.
    async with asyncio.timeout(3):
        await owner.round()
    assert len(calls) == 867 and set(calls.values()) == {2}
    plan = [(symbol, metric) for metric in ENDPOINTS for symbol in sorted(symbols)]
    assert [pair(call.args[0]) for call in owner.rest.get.call_args_list] == plan * 2
    assert db.insert_calls == 2 and len(db.rows) == 1734
    assert not db.gate.is_set() and db.background_status["paused"]
    assert owner.status()["catchup_requests"] == 867
    assert owner.status()["catchup_recovered"] == 867
    assert owner.status()["catchup_still_missing"] == 0


async def test_overrun_replays_1335_to_1340_without_skipping(monkeypatch):
    base = datetime(2026, 11, 21, 13, 35, tzinfo=timezone.utc)
    clock = VirtualClock(base=base)
    install_clock(monkeypatch, clock)
    db, calls, starts, statuses = MemoryDB(), Counter(), [], []

    def respond(path):
        slot = long_short.round_slot(clock.wall())
        key = len(starts), pair(path)
        calls[key] += 1
        if len(starts) == 1:
            clock.offset = 370  # 13:41:10: next slot was due at 13:41:00.
            return payload(base)
        return payload(slot - timedelta(minutes=5) if calls[key] == 1 else slot)

    owner = LongShortCollector(db, make_rest(respond), lambda: {BTC})
    real_round = owner.round

    async def record_round():
        if len(starts) == 2:
            raise asyncio.CancelledError
        starts.append((clock.offset, long_short.round_slot(clock.wall())))
        await real_round()
        statuses.append(owner.status())

    owner.round = record_round
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(3):
            await owner.run()
    assert starts == [(60, base), (370, base + timedelta(minutes=5))]
    assert clock.sleeps == pytest.approx([80, 210], abs=1e-6, rel=0)
    assert statuses[0]["overrun"] is True
    # Tolerate subtraction rounding that depends on the host monotonic uptime.
    assert statuses[0]["round_seconds"] == pytest.approx(310, abs=1e-6, rel=0)
    assert statuses[0]["start_delay_seconds"] == 0
    assert statuses[1]["slot"] == (base + timedelta(minutes=5)).isoformat()
    assert statuses[1]["start_delay_seconds"] == 10
    assert statuses[1]["round_seconds"] == pytest.approx(80, abs=1e-6, rel=0)
    assert statuses[1]["overrun"] is False
    assert statuses[1]["slots_started_late"] == 1
    assert statuses[1]["catchup_recovered"] == 3
    assert any(k[0] == base + timedelta(minutes=5) for k in db.rows)


@pytest.mark.parametrize("offset,catchup_calls", [(200, 3), (279, 1), (280, 0)])
async def test_late_start_keeps_slot_relative_catchup_and_cutoff(
    monkeypatch, offset, catchup_calls
):
    clock = VirtualClock(offset=offset)
    install_clock(monkeypatch, clock)
    calls, catchup_starts = Counter(), []

    def respond(path):
        key = pair(path)
        calls[key] += 1
        if calls[key] > 1:
            catchup_starts.append(clock.offset)
            if offset == 279:
                clock.offset = 280  # Stop the next worker at the 04:19:40 cutoff.
            return payload(BASE)
        return payload(BASE - timedelta(minutes=5))

    owner = LongShortCollector(MemoryDB(), make_rest(respond), lambda: {BTC})
    await owner.round()
    assert len(catchup_starts) == catchup_calls
    assert all(start < 280 for start in catchup_starts)
    assert clock.sleeps == pytest.approx([0] if catchup_calls else [], abs=1e-6, rel=0)
    assert owner.status()["slot"] == BASE.isoformat()
    assert owner.status()["start_delay_seconds"] == offset - 60
    assert owner.status()["slots_started_late"] == 1
    assert owner.status()["catchup_still_missing"] == 3 - catchup_calls


async def test_early_wake_rechecks_due_time_without_repeating_slot(monkeypatch):
    clock = VirtualClock()
    install_clock(monkeypatch, clock)
    owner = LongShortCollector(None, None, lambda: set())
    starts, sleeps = [], []

    async def record_round():
        starts.append(clock.offset)
        if len(starts) == 2:
            raise asyncio.CancelledError
        clock.offset = 100

    async def early_sleep(seconds):
        sleeps.append(seconds)
        clock.offset += seconds - 1 if len(sleeps) == 1 else seconds
        await asyncio.sleep(0)

    monkeypatch.setattr(long_short.asyncio, "sleep", early_sleep)
    owner.round = record_round
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(1):
            await owner.run()
    assert starts == [60, 360] and sleeps == [260, 1]


async def test_completeness_background_work_still_waits_on_pressure():
    entered, release = asyncio.Event(), asyncio.Event()

    async def gate():
        entered.set()
        await release.wait()

    # Only exercise the real gate method, without settings, HTTP or a database.
    owner = object.__new__(Completeness)
    owner.database = SimpleNamespace(wait_for_background=gate)
    task = asyncio.create_task(owner.wait_for_live())
    try:
        async with asyncio.timeout(1):
            await entered.wait()
            assert not task.done()
            release.set()
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_due_boundary_crossed_at_round_start_does_not_repeat(monkeypatch):
    clock = VirtualClock()
    install_clock(monkeypatch, clock)
    owner = LongShortCollector(
        MemoryDB(),
        make_rest(lambda path: payload(BASE + timedelta(minutes=5))),
        lambda: {BTC},
    )
    real_round = owner.round
    starts, sleeps = [], []

    async def cross_boundary():
        starts.append(clock.offset)
        clock.offset = 360
        await real_round()

    async def stop_at_sleep(seconds):
        sleeps.append(seconds)
        raise asyncio.CancelledError

    owner.round = cross_boundary
    monkeypatch.setattr(long_short.asyncio, "sleep", stop_at_sleep)
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(1):
            await owner.run()
    assert starts == [60] and sleeps == [300]
    assert owner.status()["slot"] == (BASE + timedelta(minutes=5)).isoformat()


@pytest.mark.parametrize("delay,count", [(0.05, 0), (5, 0), (10, 1)])
async def test_late_start_counter_tolerates_jitter_but_keeps_raw_delay(
    monkeypatch, delay, count
):
    clock = VirtualClock(offset=60 + delay)
    install_clock(monkeypatch, clock)
    owner = LongShortCollector(
        MemoryDB(), make_rest(lambda path: payload(BASE)), lambda: {BTC}
    )
    await owner.round()
    status = owner.status()
    assert long_short.LATE_START_TOLERANCE_SECONDS == 5
    assert status["start_delay_seconds"] == pytest.approx(delay)
    assert status["slots_started_late"] == count


def test_main_pass_pacing_budget_leaves_time_for_catchup():
    assert long_short.REQUEST_INTERVAL == 0.21
    main_seconds = 289 * len(ENDPOINTS) * long_short.REQUEST_INTERVAL
    assert main_seconds == pytest.approx(182.07)
    assert long_short.POLL_OFFSET_SECONDS + main_seconds < (
        long_short.PERIOD_SECONDS - long_short.CATCHUP_STOP_MARGIN_SECONDS
    )


async def test_pacer_caps_rolling_window_on_late_small_round(clock):
    clock.offset = 200
    client = RestClient("https://invalid.local", LongShortPacer())
    starts = []

    async def read(address):
        starts.append(clock.offset)
        stamp = BASE if len(starts) > 3 else BASE - timedelta(minutes=5)
        return json.dumps({"code": "0", "data": payload(stamp)})

    client.http.read = read
    owner = LongShortCollector(MemoryDB(), client, lambda: {BTC})
    try:
        await owner.round()
        assert len(starts) == 6
        assert starts[4] - starts[0] == pytest.approx(0.84)
        assert starts[5] - starts[0] >= 2 - 1e-6
        assert owner.status()["catchup_recovered"] == 3
    finally:
        await client.close()


@pytest.mark.parametrize("started", [0.0, 250.48535571978033, 1_000_000.123456])
async def test_virtual_clock_cutoff_and_pacer_across_host_uptimes(monkeypatch, started):
    # Regressions for runs 50822424920 (cutoff ULP drift at started=250.485...)
    # and 50825747175 (pacer sleep ULP stall at started=0.0, offset=177.0 + 0.21).
    clock = VirtualClock()
    clock.started = started
    install_clock(monkeypatch, clock)
    starts, calls = [], Counter()

    def respond(path):
        key = pair(path)
        calls[key] += 1
        starts.append(clock.offset)
        if calls[key] == 2:
            clock.offset = 280
            return payload(BASE)
        return payload(BASE - timedelta(minutes=5))

    owner = LongShortCollector(
        MemoryDB(), make_rest(respond), lambda: {BTC, "ETH-USDT-SWAP"}
    )
    await owner.round()
    assert len(starts) == 7 and all(start < 280 for start in starts)
    assert owner.status()["catchup_requests"] == 1
    assert owner.status()["catchup_still_missing"] == 5

    clock2 = VirtualClock()
    clock2.started = started
    install_clock(monkeypatch, clock2)
    client = RestClient("https://invalid.local", LongShortPacer())
    pacer_calls, pacer_starts = Counter(), []

    async def read(address):
        key = pair(address)
        pacer_calls[key] += 1
        if key[1] == "top_accounts":
            clock2.offset = 175
            pacer_starts.append((key, clock2.offset))
            raise HTTPError(429)
        pacer_starts.append((key, clock2.offset))
        stamp = BASE - timedelta(minutes=5) if pacer_calls[key] == 1 else BASE
        return json.dumps({"code": "0", "data": payload(stamp)})

    client.http.read = read
    owner2 = LongShortCollector(MemoryDB(), client, lambda: {BTC})
    try:
        async with asyncio.timeout(2):
            await owner2.round()
        assert pacer_calls == {
            (BTC, "all_accounts"): 2,
            (BTC, "top_accounts"): 1,
            (BTC, "top_positions"): 2,
        }
        assert pacer_starts[2][1] >= pacer_starts[1][1] + 2
        assert owner2.status()["rate_limits"] == 1
        assert owner2.status()["catchup_recovered"] == 2
    finally:
        await client.close()

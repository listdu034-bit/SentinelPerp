"""Event-time validation, independent HTTP pacing and low-priority recovery."""

import asyncio
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest

from backend.collector import mark_index_candles as module
from backend.collector.mark_index_candles import (
    ENDPOINTS,
    HISTORY,
    CandlePacer,
    MarkIndexCandleCollector,
    RateLimitStop,
    parse_rows,
)
from backend.collector.rest import OkxError, RestClient
from backend.config.settings import Settings
from backend.features.invalidation import invalidate

BTC = "BTC-USDT-SWAP"
NOW = datetime.now(timezone.utc).replace(second=0, microsecond=0)
M = NOW - timedelta(minutes=10)


def row(stamp=M, confirm="1", close="2"):
    return [str(int(stamp.timestamp() * 1000)), "2", "3", "1", close, confirm]


def owner(callback=lambda path, priority: []):
    db = SimpleNamespace(wait_for_background=AsyncMock())
    clients = {
        ep: SimpleNamespace(
            get=AsyncMock(side_effect=callback), pacer=SimpleNamespace(counts=Counter())
        )
        for ep in [*ENDPOINTS.values(), *HISTORY.values()]
    }
    return MarkIndexCandleCollector(db, clients, lambda: {BTC})


def test_confirmed_only_no_lookahead_and_ohlc_validation():
    assert Settings(_env_file=None).mark_index_candles_enabled
    events, reasons = parse_rows(
        [row(confirm="0"), row(), row(close="0"), row(NOW)], BTC, "mark", NOW
    )
    assert len(events) == 1 and events[0].time == M
    assert reasons == {"invalid_row": 1, "future_close": 1}
    assert not parse_rows([row(confirm="2")], BTC, "mark", NOW)[0]
    assert parse_rows({}, BTC, "mark", NOW)[1] == {"shape": 1}
    assert parse_rows([row(M + timedelta(seconds=1))], BTC, "mark", NOW)[1] == {
        "invalid_row": 1
    }


async def test_backpressure_pauses_http_and_live_blocks_repair():
    o = owner()
    gate = asyncio.Event()
    o.database.wait_for_background = gate.wait
    task = asyncio.create_task(o.request(BTC, "mark", limit=3))
    await asyncio.sleep(0.01)
    assert o.clients[ENDPOINTS["mark"]].get.await_count == 0
    gate.set()
    await task
    o.idle.clear()
    task = asyncio.create_task(o.request(BTC, "index", repair=True, limit=100))
    await asyncio.sleep(0.01)
    assert o.clients[ENDPOINTS["index"]].get.await_count == 0
    o.idle.set()
    await task
    query = parse_qs(
        urlsplit(o.clients[ENDPOINTS["index"]].get.call_args.args[0]).query
    )
    assert query["instId"] == ["BTC-USDT"] and query["bar"] == ["1m"]


async def test_per_endpoint_real_http_pacing_and_no_catchup():
    a, b = CandlePacer(0.012), CandlePacer(0.012)
    clients = [RestClient("https://invalid.local", p) for p in [a, b]]
    starts = [[], []]
    for i, c in enumerate(clients):

        async def read(address, index=i):
            starts[index].append(module.monotonic())
            return json.dumps({"code": "0", "data": []})

        c.http.read = read
    try:
        await asyncio.gather(*(clients[i % 2].get("/test") for i in range(10)))
        for seq in starts:
            assert min(y - x for x, y in zip(seq, seq[1:])) >= 0.010
        assert abs(starts[0][0] - starts[1][0]) < 0.02
        await asyncio.sleep(0.03)
        await asyncio.gather(*(clients[0].get("/test") for _ in range(3)))
        assert starts[0][-1] - starts[0][-2] >= 0.010
    finally:
        for c in clients:
            await c.close()


async def test_rate_limit_stops_all_future_requests():
    o = owner(lambda *args: (_ for _ in ()).throw(OkxError("50011")))
    with pytest.raises(RateLimitStop):
        await o.request(BTC, "mark", limit=3)
    with pytest.raises(RateLimitStop):
        await o.request(BTC, "index", limit=3)
    assert o.clients[ENDPOINTS["index"]].get.await_count == 0
    assert o.status()["failures_by_reason"] == {"okx_50011": 1}


async def test_repair_paging_endpoint_choice_and_empty_floor(monkeypatch):
    monkeypatch.setattr(module, "minute_now", lambda: NOW)
    o = owner()
    o.persist = AsyncMock()
    missing = [M - timedelta(minutes=i) for i in range(120)]
    await o.repair_page(BTC, "mark", missing)
    call = o.clients[ENDPOINTS["mark"]].get.call_args
    params = parse_qs(urlsplit(call.args[0]).query)
    assert params["limit"] == ["100"] and params["after"] == [
        str(int((M + timedelta(minutes=1)).timestamp() * 1000))
    ]
    assert o.attempts["mark"].get((BTC, M)) == 1
    assert o.attempts["mark"].get((BTC, M - timedelta(minutes=100))) == 0
    await o.repair_page(BTC, "mark", missing)
    await o.repair_page(BTC, "mark", missing)
    assert o.attempts["mark"].get((BTC, M)) == 3
    # The exhausted slots are excluded; no fourth call for the same minute.
    await o.repair_page(BTC, "mark", [M])
    assert o.clients[ENDPOINTS["mark"]].get.await_count == 3
    old = NOW - timedelta(days=2)
    await o.repair_page(BTC, "index", [old])
    assert o.clients[HISTORY["index"]].get.await_count == 1
    assert not await o.repair_page(BTC, "index", [NOW - timedelta(days=8)])


async def test_failed_http_does_not_exhaust_empty_floor(monkeypatch):
    monkeypatch.setattr(module, "minute_now", lambda: NOW)
    o = owner(lambda *args: (_ for _ in ()).throw(OSError("network")))
    with pytest.raises(OSError):
        await o.repair_page(BTC, "mark", [M])
    assert o.attempts["mark"].get((BTC, M)) == 0


async def test_generic_invalidation_ignores_mark_index_candles():
    event = parse_rows([row()], BTC, "index", NOW)[0][0]
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, [event])
    db.execute.assert_not_awaited()


async def test_history_pacing_both_endpoints():
    clients = [
        RestClient("https://invalid.local", module.endpoint_pacer(ep))
        for ep in HISTORY.values()
    ]
    starts = [[], []]
    for i, client in enumerate(clients):
        assert client.pacer.interval == 0.5

        async def read(address, index=i):
            starts[index].append(module.monotonic())
            return json.dumps({"code": "0", "data": []})

        client.http.read = read
    try:
        await asyncio.gather(
            *(clients[i].get("/history") for i in range(2) for _ in range(3))
        )
        for seq in starts:
            assert min(b - a for a, b in zip(seq, seq[1:])) >= 0.49
        assert module.endpoint_pacer(ENDPOINTS["mark"]).interval == 1 / 6
    finally:
        for client in clients:
            await client.close()


async def test_clean_full_pass_slow_walk_and_recent_gap_resumes(monkeypatch):
    monkeypatch.setattr(module, "minute_now", lambda: NOW)
    clock = [1000.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    o = owner()
    o.repair_sweep = AsyncMock(return_value=False)
    # Visit every historical window to reach a genuinely clean complete pass.
    for _ in range(101):
        await o.repair_iteration()
        if o.repair_slow_walk:
            break
    assert o.repair_slow_walk and o.repair_passes == 1
    calls = o.repair_sweep.await_count
    await o.repair_iteration()
    assert o.repair_sweep.await_count == calls + 1  # recent only
    clock[0] += 300
    await o.repair_iteration()
    assert o.repair_sweep.await_count == calls + 3  # recent and one old window
    assert o.status()["repair_cursor"] and o.status()["repair_pass_floor"]
    o.repair_sweep.side_effect = [True, False]
    await o.repair_iteration()
    assert not o.repair_slow_walk and o.repair_history_due == clock[0]
    assert o.repair_pass_had_gaps
    restarted = owner()
    assert not restarted.repair_slow_walk and restarted.repair_history_due == 0


async def test_gap_in_full_pass_prevents_slow_walk(monkeypatch):
    monkeypatch.setattr(module, "minute_now", lambda: NOW)
    o = owner()
    o.repair_cursor = NOW - timedelta(days=7) + timedelta(minutes=1)
    o.repair_pass_floor = NOW - timedelta(days=7)
    o.repair_sweep = AsyncMock(side_effect=[False, True])
    await o.repair_iteration()
    assert o.repair_passes == 1 and not o.repair_slow_walk


async def test_history_repair_runs_during_live_but_recent_waits(monkeypatch):
    from contextlib import asynccontextmanager

    monkeypatch.setattr(module, "minute_now", lambda: NOW)
    release_live, started = asyncio.Event(), asyncio.Event()
    old = NOW - timedelta(days=2)

    async def response(path, priority):
        if priority == 0:
            started.set()
            await release_live.wait()
            return []
        return [row(old if "history-" in path else M)]

    class DB:
        async def wait_for_background(self):
            pass

        @asynccontextmanager
        async def transaction(self):
            yield self

        async def execute(self, sql, *args):
            return None

        async def fetch(self, sql, *args):
            if sql.startswith("INSERT"):
                return [dict(time=t, symbol=s, source=k) for t, s, k in zip(*args[:3])]
            return []

    o = owner(response)
    o.database = DB()
    o.start_live_writer()
    live = asyncio.create_task(o.live_pass())
    recent = None
    try:
        await asyncio.wait_for(started.wait(), 1)
        assert not o.idle.is_set()
        await asyncio.wait_for(o.repair_page(BTC, "index", [old]), 1)
        assert o.rows["index"] == 1  # HTTP and transaction both proceeded.
        recent = asyncio.create_task(o.repair_page(BTC, "mark", [M]))
        await asyncio.sleep(0.02)
        assert not recent.done()
        assert o.clients[ENDPOINTS["mark"]].get.await_count == 1  # live only
        release_live.set()
        await live
        await recent
        assert o.rows["mark"] == 1
    finally:
        release_live.set()
        for task in [live, recent]:
            if task:
                task.cancel()
        await asyncio.gather(*(t for t in [live, recent] if t), return_exceptions=True)
        await o.stop_live_writer()


async def test_history_still_waits_for_write_pressure():
    o = owner()
    pressure = asyncio.Event()
    o.database.wait_for_background = pressure.wait
    o.idle.clear()
    task = asyncio.create_task(o.wait_for_live(repair=True, history=True))
    await asyncio.sleep(0.01)
    assert not task.done()
    pressure.set()
    await asyncio.wait_for(task, 1)
    assert not o.idle.is_set()


async def test_history_lane_is_not_queued_behind_recent_lane():
    o = owner()
    history_started = asyncio.Event()
    blocked = asyncio.Event()
    o.recent_repair_iteration = blocked.wait

    async def history():
        history_started.set()

    o.history_repair_iteration = history
    task = asyncio.create_task(o.repair_loop())
    try:
        await asyncio.wait_for(history_started.wait(), 1)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

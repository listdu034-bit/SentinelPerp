"""Exact ratios, independent budget, live priority and bounded recovery."""

import asyncio
import json
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest
from pydantic import ValidationError

from backend.collector import long_short
from backend.collector.long_short import (
    ENDPOINTS,
    LongShortCollector,
    LongShortPacer,
    parse_rows,
)
from backend.collector.rest import OkxError, RestClient
from backend.config.settings import Settings
from backend.storage.models import LongShortRatio

BTC = "BTC-USDT-SWAP"
STAMP = datetime.fromtimestamp(
    int(datetime.now(timezone.utc).timestamp()) // 300 * 300, timezone.utc
)
TS = str(int(STAMP.timestamp() * 1000))


@pytest.fixture(autouse=True)
def fixed_round_slot(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return STAMP + timedelta(seconds=60)

    monkeypatch.setattr(long_short, "datetime", Clock)
    monkeypatch.setattr(long_short, "time", lambda: STAMP.timestamp() + 60)


def test_models_defaults_raw_decimal_and_all_endpoints():
    assert Settings(_env_file=None).long_short_enabled
    assert ENDPOINTS["top_accounts"].endswith("account-ratio-contract-top-trader")
    assert ENDPOINTS["top_positions"] == (
        "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader"
    )
    for metric in ENDPOINTS:
        rows, reasons = parse_rows(
            [[TS, "2.12345678901234567890123456789"]], BTC, metric, STAMP
        )
        assert not reasons and rows[0].ratio == Decimal(
            "2.12345678901234567890123456789"
        )
        assert rows[0].time == rows[0].receipt_timestamp == STAMP
        assert (rows[0].metric, rows[0].period) == (metric, "5m")
    with pytest.raises(ValidationError):
        LongShortRatio(
            time=STAMP,
            symbol=BTC,
            metric="position_value",
            ratio=1,
            receipt_timestamp=STAMP,
        )


@pytest.mark.parametrize(
    "value", ["0", "-1", "NaN", "Infinity", "-Infinity", None, "garbage", True]
)
def test_invalid_ratios_rejected_without_clamping(value):
    rows, reasons = parse_rows([[TS, value]], BTC, "all_accounts", STAMP)
    assert rows == [] and reasons == {"ratio": 1}


@pytest.mark.parametrize(
    "payload", [{}, "unknown", [{}], [[TS]], [[TS, "1", "extra"]], None]
)
def test_unknown_shape_counted(payload):
    assert parse_rows(payload, BTC, "all_accounts", STAMP)[1] == {"shape": 1}


@pytest.mark.parametrize(
    "stamp",
    ["0", "-1", "not-ts", str(int(TS) + 1), "9" * 400],
    ids=["zero", "negative", "not-ts", "unaligned-ms", "overflow"],
)
def test_timestamp_boundaries(stamp):
    assert parse_rows([[stamp, "1"]], BTC, "all_accounts", STAMP)[1] == {"timestamp": 1}


def test_bad_rows_do_not_discard_good_rows_and_future_rejected():
    rows, reasons = parse_rows(
        [[TS, "1"], [str(int(TS) + 300000), "2"], [TS, "0"]], BTC, "all_accounts", STAMP
    )
    assert len(rows) == 1 and reasons == {"future_ts": 1, "ratio": 1}


class MemoryDB:
    def __init__(self):
        self.execute = AsyncMock()
        self.rows = {}
        self.gate = asyncio.Event()
        self.gate.set()
        self.insert_calls = 0

    async def wait_for_background(self):
        await self.gate.wait()

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def fetch(self, sql, *args):
        if sql.startswith("SELECT s.symbol"):
            result = []
            for symbol in args[0]:
                for metric in args[1]:
                    stamps = [k[0] for k in self.rows if k[1:3] == (symbol, metric)]
                    result.append(
                        dict(
                            symbol=symbol,
                            metric=metric,
                            time=max(stamps) if stamps else None,
                        )
                    )
            return result
        assert "ON CONFLICT DO NOTHING" in sql
        self.insert_calls += 1
        inserted = []
        for t, s, m, p, r, receipt in zip(*args):
            key = t, s, m, p, receipt
            if key not in self.rows:
                self.rows[key] = (r, receipt)
                inserted.append(
                    dict(
                        time=t, symbol=s, metric=m, period=p, receipt_timestamp=receipt
                    )
                )
        return inserted


def make_rest(callback):
    return SimpleNamespace(
        get=AsyncMock(side_effect=callback), pacer=SimpleNamespace(counts=Counter())
    )


async def test_round_all_metrics_one_batch_idempotency_and_status():
    db = MemoryDB()
    rest = make_rest(lambda path: [[TS, "1.5"]])
    owner = LongShortCollector(db, rest, lambda: {BTC})
    await owner.round()
    await owner.round()
    assert len(db.rows) == 3 and db.insert_calls == 1
    assert {
        parse_qs(urlsplit(c.args[0]).query)["limit"][0]
        for c in rest.get.call_args_list[:3]
    } == {"12"}
    status = owner.status()
    assert status["rows"] == 3 and status["duplicates"] == 3 and status["requests"] == 6
    assert (
        status["failures"] == status["rate_limits"] == 0
        and status["last_round_seconds"] >= 0
    )
    assert status["failures_by_reason"] == {}


async def test_live_source_ignores_trade_background_pressure():
    db = MemoryDB()
    db.gate.clear()
    rest = make_rest(lambda path: [[TS, "1"]])
    owner = LongShortCollector(db, rest, lambda: {BTC})
    async with asyncio.timeout(1):
        await owner.round()
    assert rest.get.await_count == 3 and db.insert_calls == 1
    assert len(db.rows) == 3 and not db.gate.is_set()


async def test_failure_no_immediate_retry_and_unknown_shape_owner_survives():
    db = MemoryDB()
    rest = make_rest(lambda path: (_ for _ in ()).throw(OkxError("50011")))
    owner = LongShortCollector(db, rest, lambda: {BTC})
    await owner.round()
    assert rest.get.await_count == 3 and owner.status()["failures_by_reason"] == {
        "okx_50011": 3
    }
    rest.get.side_effect = lambda path: {"unknown": "shape"}
    await owner.round()
    assert rest.get.await_count == 6
    assert owner.status()["failures_by_reason"]["shape"] == 3
    rest.get.side_effect = lambda path: [[TS, "1"]]
    await owner.round()
    assert owner.status()["rows"] == 3


async def test_restart_recovers_gap_with_persisted_watermark_and_bounded_cost(
    monkeypatch,
):
    from backend.features import invalidation

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return STAMP + timedelta(seconds=1)

    # Collection can precede this test by >5m; keep the asserted gap fixed.
    monkeypatch.setattr(long_short, "datetime", Clock)
    monkeypatch.setattr(invalidation, "datetime", Clock)
    db = MemoryDB()
    old = STAMP - timedelta(hours=3)
    for metric in ENDPOINTS:
        db.rows[(old, BTC, metric, "5m", old)] = (Decimal(1), old)
    requested = []

    def response(path):
        limit = int(parse_qs(urlsplit(path).query)["limit"][0])
        requested.append(limit)
        return [
            [str(int((STAMP - timedelta(minutes=5 * i)).timestamp() * 1000)), "1"]
            for i in range(limit)
        ]

    owner = LongShortCollector(db, make_rest(response), lambda: {BTC})
    await owner.round()
    assert all(38 <= v <= 39 for v in requested)
    for metric in ENDPOINTS:
        assert all(
            (old + timedelta(minutes=5 * i), BTC, metric, "5m")
            in {k[:4] for k in db.rows}
            for i in range(37)
        )
    assert owner.request_limit(BTC, "all_accounts", STAMP + timedelta(days=2)) == 100
    fresh = LongShortCollector(MemoryDB(), None, lambda: {BTC})
    assert fresh.request_limit(BTC, "all_accounts", STAMP) == 12


async def test_product_rate_limit_backoff_is_shared_and_sends_do_not_bunch(monkeypatch):
    monkeypatch.setattr(long_short, "REQUEST_INTERVAL", 0.01)
    pacer = LongShortPacer()
    client = RestClient("https://invalid.local", pacer)
    starts = []

    async def read(address):
        starts.append(long_short.monotonic())
        return json.dumps({"code": "50011" if len(starts) == 1 else "0", "data": []})

    client.http.read = read
    try:
        with pytest.raises(OkxError):
            await client.get("/first")
        assert pacer.counts["rate_limits"] == 1
        assert pacer.next_request - starts[0] >= 1.99
        # Shorten only the observed wait after proving the product 2s deadline.
        pacer.next_request = long_short.monotonic() + 0.04
        await asyncio.gather(*(client.get("/next") for _ in range(3)))
        assert starts[1] - starts[0] >= 0.035
        assert min(b - a for a, b in zip(starts[1:], starts[2:])) >= 0.008
    finally:
        await client.close()


@pytest.mark.parametrize("offset,delay", [(0, 60), (59, 1), (61, 299), (695, 265)])
async def test_absolute_round_timing_waits_for_next_due_slot(
    monkeypatch, offset, delay
):
    owner = LongShortCollector(None, None, lambda: set())
    owner.round = AsyncMock()
    monkeypatch.setattr(long_short, "time", lambda: STAMP.timestamp() + offset)
    sleep = AsyncMock(side_effect=asyncio.CancelledError)
    monkeypatch.setattr(long_short.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await owner.run()
    owner.round.assert_awaited_once()
    sleep.assert_awaited_once_with(delay)


async def test_live_pressure_cannot_pause_the_final_batch():
    db = MemoryDB()
    calls = []

    def response(path):
        calls.append(path)
        if len(calls) == 3:
            db.gate.clear()
        return [[TS, "1"]]

    rest = make_rest(response)
    async with asyncio.timeout(1):
        await LongShortCollector(db, rest, lambda: {BTC}).round()
    assert len(calls) == 3 and db.insert_calls == 1
    assert len(db.rows) == 3 and not db.gate.is_set()


async def test_changed_unchanged_restart_and_cache_pruning():
    db = MemoryDB()
    owner = LongShortCollector(db, make_rest(lambda path: []), lambda: {BTC})

    def observation(ratio, seconds=0, stamp=STAMP):
        return LongShortRatio(
            time=stamp,
            symbol=BTC,
            metric="all_accounts",
            ratio=ratio,
            receipt_timestamp=STAMP + timedelta(seconds=seconds),
        )

    await owner.persist([observation("1")])
    await owner.persist([observation("1.0", 1)])
    assert len(db.rows) == 1 and db.insert_calls == 1
    await owner.persist([observation("2", 2)])
    await owner.persist([observation("1", 3)])
    assert len(db.rows) == 3 and owner.status()["rows"] == 3
    restarted = LongShortCollector(db, make_rest(lambda path: []), lambda: {BTC})
    await restarted.persist([observation("1", 4)])
    assert len(db.rows) == 4 and restarted.status()["rows"] == 1
    later = STAMP + timedelta(minutes=5)
    await owner.persist([observation("1", 301, later)])
    assert set(owner.values) == {(later, BTC, "all_accounts", "5m")}


async def test_failed_commit_does_not_suppress_next_observation():
    db = MemoryDB()
    owner = LongShortCollector(db, make_rest(lambda path: []), lambda: {BTC})
    row = LongShortRatio(
        time=STAMP,
        symbol=BTC,
        metric="all_accounts",
        ratio="1",
        receipt_timestamp=STAMP,
    )
    original = db.fetch
    db.fetch = AsyncMock(side_effect=RuntimeError("write failed"))
    with pytest.raises(RuntimeError):
        await owner.persist([row])
    assert not owner.values and not owner.latest and owner.status()["rows"] == 0
    db.fetch = original
    await owner.persist([row])
    assert len(db.rows) == 1 and owner.status()["rows"] == 1

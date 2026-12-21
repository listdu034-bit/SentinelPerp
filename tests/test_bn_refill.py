"""Unit tests for Step S2 Binance kline refill and settled funding pagination."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import asyncpg
import pytest

from backend.binance import refill as refill_mod
from backend.binance.refill import (
    FUNDING_PAGE_LIMIT,
    GAP_LOOKBACK,
    MINUTE,
    KlineRefiller,
    SettledFundingCollector,
    SymbolWindow,
    ceil_minute,
    floor_minute,
    group_missing_minutes,
    load_collector_state,
    save_collector_state,
    symbol_floor,
)
from backend.binance.rest import BinanceRestClient, RateLimitLatch, make_rest_clients
from tests.bn_http_fake import FakeHttpSession, json_response

T0 = datetime(2026, 12, 21, 6, 0, 10, tzinfo=timezone.utc)
END_MIN = floor_minute(T0)  # 2026-12-21 06:00:00Z

_json_resp = json_response


def _rest_kline(minute: datetime, *, close_ms: int | None = None) -> list[Any]:
    open_ms = int(minute.timestamp() * 1000)
    return [
        open_ms,
        "100.0",
        "105.0",
        "99.0",
        "102.0",
        "10.0",
        open_ms + 59_999 if close_ms is None else close_ms,
        "1020.0",
        42,
        "6.0",
        "610.0",
        "0",
    ]


class _FakePool:
    """In-memory asyncpg pool double for klines, funding max, and collector state."""

    def __init__(self) -> None:
        self.klines: dict[tuple[datetime, str], dict[str, Any]] = {}
        self.funding: dict[tuple[datetime, str, str], dict[str, Any]] = {}
        self.state: dict[str, Any] = {}
        self.events: list[tuple[Any, ...]] = []
        self.fetch_queries: list[tuple[str, tuple[Any, ...]]] = []
        self.state_fail_once: Exception | None = None

    def seed_kline(self, minute: datetime, symbol: str, *, source: str = "ws") -> None:
        key = (floor_minute(minute), symbol)
        self.klines[key] = {"time": key[0], "symbol": symbol, "source": source}

    def seed_funding(
        self,
        minute: datetime,
        symbol: str,
        rate: str = "0.0001",
        *,
        rate_type: str = "Regular",
    ) -> None:
        key = (floor_minute(minute), symbol, rate_type)
        self.funding[key] = {
            "time": key[0],
            "symbol": symbol,
            "funding_rate": Decimal(rate),
            "mark_price": Decimal("100.0"),
            "rate_type": rate_type,
        }

    def acquire(self):
        pool = self

        class _Conn:
            async def fetchval(self, sql: str, *args):
                if "FROM bn_collector_state" in sql:
                    if pool.state_fail_once is not None:
                        exc = pool.state_fail_once
                        pool.state_fail_once = None
                        raise exc
                    return pool.state.get(args[0])
                if "SELECT max(time) FROM bn_funding" in sql:
                    if not pool.funding:
                        return None
                    return max(row["time"] for row in pool.funding.values())
                raise AssertionError(f"Unexpected fetchval SQL: {sql}")

            async def execute(self, sql: str, *args):
                if "INSERT INTO bn_collector_state" in sql:
                    if pool.state_fail_once is not None:
                        exc = pool.state_fail_once
                        pool.state_fail_once = None
                        raise exc
                    key, payload, updated_at = args
                    pool.state[key] = payload
                    pool.events.append(
                        ("state_save", key, json.loads(payload), updated_at)
                    )
                    return "INSERT 0 1"
                raise AssertionError(f"Unexpected execute SQL: {sql}")

            async def fetch(self, sql: str, *args):
                pool.fetch_queries.append((sql, args))
                if "count(*)::int AS n" in sql and "FROM bn_kline_1m" in sql:
                    symbols, floors, end, min_floor = args
                    out = []
                    for sym, fl in zip(symbols, floors, strict=True):
                        n = sum(
                            1
                            for (ts, s) in pool.klines
                            if s == sym and ts >= min_floor and fl <= ts < end
                        )
                        if n > 0:
                            out.append({"symbol": sym, "n": n})
                    return out
                if "SELECT k.symbol, k.time" in sql and "FROM bn_kline_1m" in sql:
                    symbols, floors, end, min_floor = args
                    floor_map = dict(zip(symbols, floors, strict=True))
                    return [
                        {"symbol": s, "time": ts}
                        for (ts, s) in sorted(pool.klines)
                        if s in floor_map
                        and ts >= min_floor
                        and floor_map[s] <= ts < end
                    ]
                raise AssertionError(f"Unexpected fetch SQL: {sql}")

        class _Acq:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *args):
                return None

        return _Acq()


class _FakeWriter:
    """Minimal async writer matching cryptofeed 3 PostgresCallback `.write(row)`."""

    def __init__(self, pool: _FakePool, kind: str) -> None:
        self.pool = pool
        self.kind = kind
        self.rows: list[Any] = []
        self.fail_exc: Exception | None = None

    async def write(self, row: Any) -> None:
        if self.fail_exc is not None:
            raise self.fail_exc
        self.rows.append(row)
        if self.kind == "kline":
            key = (row.time, row.symbol)
            if key not in self.pool.klines:
                self.pool.klines[key] = {
                    "time": row.time,
                    "symbol": row.symbol,
                    "source": row.source,
                    "receipt_timestamp": row.receipt_timestamp,
                }
            self.pool.events.append(("kline_write", row.symbol, row.time))
        elif self.kind == "funding":
            key = (row.time, row.symbol, row.rate_type)
            if key not in self.pool.funding:
                self.pool.funding[key] = {
                    "time": row.time,
                    "symbol": row.symbol,
                    "funding_rate": row.funding_rate,
                    "mark_price": row.mark_price,
                    "rate_type": row.rate_type,
                    "receipt_timestamp": row.receipt_timestamp,
                }
            self.pool.events.append(("funding_write", row.symbol, row.time))


def _make_fake_sleep(clock: list[float], sleeps: list[float]):
    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    return _sleep


def _make_test_clients(
    live_handler,
    backfill_handler,
    *,
    clock: list[float],
    wall: datetime,
) -> tuple[BinanceRestClient, BinanceRestClient]:
    """Create (live, backfill) clients sharing a latch, without real throttle sleeps."""
    latch = RateLimitLatch(clock=lambda: clock[0], wall_clock=lambda: wall)
    live = BinanceRestClient(
        "https://fapi.binance.com",
        latch=latch,
        session=FakeHttpSession(live_handler),
        max_retries_on_failure=0,
        retry_delay_ms=1,
        clock=lambda: clock[0],
        wall_clock=lambda: wall,
    )
    backfill = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=250,
        latch=latch,
        session=FakeHttpSession(backfill_handler),
        max_retries_on_failure=0,
        retry_delay_ms=1,
        clock=lambda: clock[0],
        wall_clock=lambda: wall,
    )
    # Disable ccxt's real wall-clock throttler in unit tests so tests never sleep.
    live.exchange.enableRateLimit = False
    backfill.exchange.enableRateLimit = False
    return live, backfill


def test_symbol_floor_onboarding_fallback_and_lookback_cap():
    lookback = END_MIN - GAP_LOOKBACK  # 2026-12-20 06:00:00Z
    old_seen = lookback - timedelta(days=10)

    # Exact-minute onboard_at within 24h -> returned as-is
    exact_onboard = datetime(2026, 12, 21, 4, 15, 0, tzinfo=timezone.utc)
    assert symbol_floor(exact_onboard, old_seen, lookback) == exact_onboard

    # Mid-minute onboard_at -> ceiled to next minute (never fetches before onboarding)
    mid_onboard = datetime(2026, 12, 21, 4, 15, 30, tzinfo=timezone.utc)
    assert symbol_floor(mid_onboard, old_seen, lookback) == datetime(
        2026, 12, 21, 4, 16, 0, tzinfo=timezone.utc
    )
    subsec_onboard = datetime(2026, 12, 21, 4, 15, 0, 1, tzinfo=timezone.utc)
    assert ceil_minute(subsec_onboard) == datetime(
        2026, 12, 21, 4, 16, 0, tzinfo=timezone.utc
    )

    # onboard_at older than lookback -> capped at now - 24h (floored)
    ancient_onboard = lookback - timedelta(days=30)
    assert (
        symbol_floor(ancient_onboard, old_seen, lookback + timedelta(seconds=45))
        == lookback
    )

    # onboard_at is None -> falls back to first_seen_at (floored), still capped at 24h
    recent_seen = datetime(2026, 12, 21, 3, 20, 45, tzinfo=timezone.utc)
    assert symbol_floor(None, recent_seen, lookback) == datetime(
        2026, 12, 21, 3, 20, 0, tzinfo=timezone.utc
    )
    assert symbol_floor(None, old_seen, lookback) == lookback

    # Non-UTC timezone normalized to UTC
    tz_plus8 = timezone(timedelta(hours=8))
    non_utc_onboard = datetime(2026, 12, 21, 12, 15, 1, tzinfo=tz_plus8)
    assert symbol_floor(non_utc_onboard, old_seen, lookback) == datetime(
        2026, 12, 21, 4, 16, 0, tzinfo=timezone.utc
    )


def test_group_missing_minutes_contiguous_runs_max_limit_and_newest_first():
    base = datetime(2026, 12, 20, 6, 0, tzinfo=timezone.utc)

    assert group_missing_minutes([]) == []
    with pytest.raises(ValueError, match="max_limit"):
        group_missing_minutes([base], max_limit=0)

    # Unsorted, duplicate, and mid-minute timestamps -> single contiguous run
    contig = [
        base + 3 * MINUTE,
        base + 1 * MINUTE + timedelta(seconds=17),
        base + 2 * MINUTE,
        base + 1 * MINUTE,
        base,
    ]
    assert group_missing_minutes(contig) == [(base, base + 4 * MINUTE, 4)]

    # Non-contiguous nearby gaps are NOT merged; returned as separate runs newest-first
    gapped = [base, base + MINUTE, base + 5 * MINUTE, base + 20 * MINUTE]
    assert group_missing_minutes(gapped) == [
        (base + 20 * MINUTE, base + 21 * MINUTE, 1),
        (base + 5 * MINUTE, base + 6 * MINUTE, 1),
        (base, base + 2 * MINUTE, 2),
    ]

    # Full 24h (1440 contiguous minutes) respects max_limit=1000, ordered newest first
    full_24h = [base + i * MINUTE for i in range(1440)]
    assert group_missing_minutes(full_24h) == [
        (base + 1000 * MINUTE, base + 1440 * MINUTE, 440),
        (base, base + 1000 * MINUTE, 1000),
    ]

    # Custom max_limit splits cleanly and stays ordered newest first
    run_250 = [base + i * MINUTE for i in range(250)]
    assert group_missing_minutes(run_250, max_limit=100) == [
        (base + 200 * MINUTE, base + 250 * MINUTE, 50),
        (base + 100 * MINUTE, base + 200 * MINUTE, 100),
        (base, base + 100 * MINUTE, 100),
    ]


async def test_collector_state_round_trip_and_transient_io_retry():
    pool = _FakePool()
    clock = [100.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)

    assert await load_collector_state(pool, "missing", sleep=fake_sleep) is None

    # Transient DB error is retried via io_retry
    pool.state_fail_once = asyncpg.PostgresConnectionError("transient drop")
    await save_collector_state(
        pool, "daily_discovery", {"date": "2026-12-21"}, T0, sleep=fake_sleep
    )
    assert len(sleeps) == 1

    pool.state_fail_once = OSError("temporary reset")
    loaded = await load_collector_state(pool, "daily_discovery", sleep=fake_sleep)
    assert loaded == {"date": "2026-12-21"}
    assert len(sleeps) == 2

    # Non-transient error fails immediately without sleeping
    pool.state_fail_once = RuntimeError("bad sql")
    sleeps_before = len(sleeps)
    with pytest.raises(RuntimeError, match="bad sql"):
        await load_collector_state(pool, "daily_discovery", sleep=fake_sleep)
    assert len(sleeps) == sleeps_before

    # Supports pre-decoded dict values (e.g. custom asyncpg jsonb codec)
    pool.state["dict_key"] = {"date": "2026-12-21"}
    assert await load_collector_state(pool, "dict_key", sleep=fake_sleep) == {
        "date": "2026-12-21"
    }


async def test_make_rest_clients_wiring():
    live, backfill, data, book = make_rest_clients(
        backfill_rate_limit_ms=250, data_rate_limit_ms=100, book_rate_limit_ms=5
    )
    try:
        assert live.latch is backfill.latch is data.latch is book.latch
        assert live.exchange.enableRateLimit is True
        assert backfill.exchange.enableRateLimit is True
        assert backfill.exchange.rateLimit == 250
        assert data.exchange.enableRateLimit is True
        assert data.exchange.rateLimit == 100
        assert data.exchange.options["maxRetriesOnFailure"] == 0
        assert book.exchange.enableRateLimit is True
        assert book.exchange.rateLimit == 5
        assert book.exchange.options["maxRetriesOnFailure"] == 0
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book.close()


async def test_kline_refiller_refill_minute_last_10m_live_client_onboarding_open_bar():
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline")
    target_min = datetime(2026, 12, 21, 5, 59, tzinfo=timezone.utc)
    now = datetime(2026, 12, 21, 6, 0, 10, tzinfo=timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    old = target_min - timedelta(days=5)

    # Seed last 10 closed minutes [05:50..05:59]
    for i in range(10):
        ts = target_min - timedelta(minutes=i)
        pool.seed_kline(ts, "BTC-USDT-SWAP", source="ws")
        pool.seed_kline(ts, "OLDGAP-USDT-SWAP", source="ws")
        if i > 0:
            pool.seed_kline(ts, "ETH-USDT-SWAP", source="ws")
            pool.seed_kline(ts, "ERR-USDT-SWAP", source="ws")
            pool.seed_kline(ts, "OPEN-USDT-SWAP", source="ws")
        # SECONDCHANCE has 05:59, missing contiguous [05:55, 05:56] and isolated 05:52
        if i not in (3, 4, 7):
            pool.seed_kline(ts, "SECONDCHANCE-USDT-SWAP", source="ws")

    windows = [
        SymbolWindow("BTC-USDT-SWAP", "BTCUSDT", old, old),
        SymbolWindow("OLDGAP-USDT-SWAP", "OLDGAPUSDT", old, old),
        SymbolWindow("ETH-USDT-SWAP", "ETHUSDT", old, old),
        SymbolWindow("ERR-USDT-SWAP", "ERRUSDT", old, old),
        SymbolWindow("OPEN-USDT-SWAP", "OPENUSDT", old, old),
        SymbolWindow("SECONDCHANCE-USDT-SWAP", "SECONDCHANCEUSDT", old, old),
        # Onboarded at 05:57:30 -> floor 05:58 -> only [05:58, 06:00), never before
        SymbolWindow(
            "MIDONBOARD-USDT-SWAP",
            "MIDONBOARDUSDT",
            target_min - timedelta(minutes=1, seconds=30),
            target_min - timedelta(minutes=1, seconds=30),
        ),
        # Mid-minute onboarding inside target_min -> ceil 06:00 > 05:59 -> skip
        SymbolWindow(
            "NEW-USDT-SWAP",
            "NEWUSDT",
            target_min + timedelta(seconds=30),
            target_min + timedelta(seconds=30),
        ),
        # No onboard_at and first_seen_at after target_min -> skip
        SymbolWindow(
            "LATE-USDT-SWAP",
            "LATEUSDT",
            None,
            target_min + timedelta(minutes=2),
        ),
    ]

    live_requests: list[dict[str, str]] = []

    async def live_handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        live_requests.append(qs)
        sym = qs["symbol"]
        start_dt = datetime.fromtimestamp(int(qs["startTime"]) / 1000, tz=timezone.utc)
        limit = int(qs["limit"])
        if sym == "ETHUSDT":
            return _json_resp(
                200,
                [_rest_kline(target_min), _rest_kline(target_min - MINUTE)],
                headers={"X-MBX-USED-WEIGHT-1M": "10"},
            )
        if sym == "ERRUSDT":
            return _json_resp(
                400, {"code": -1121, "msg": "Invalid symbol"}, reason="Bad Request"
            )
        if sym == "OPENUSDT":
            return _json_resp(
                200,
                [_rest_kline(target_min, close_ms=now_ms + 5000)],
                headers={"X-MBX-USED-WEIGHT-1M": "12"},
            )
        if sym in ("MIDONBOARDUSDT", "SECONDCHANCEUSDT"):
            bars = [_rest_kline(start_dt + i * MINUTE) for i in range(limit)]
            return _json_resp(200, bars, headers={"X-MBX-USED-WEIGHT-1M": "14"})
        raise AssertionError(f"Unexpected live symbol: {sym}")

    async def backfill_handler(method: str, url: str, kwargs: dict[str, Any]):
        raise AssertionError("refill_minute must use live_client, not backfill_client")

    clock = [1000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(
        live_handler, backfill_handler, clock=clock, wall=now
    )
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: now,
        sleep=fake_sleep,
    )

    try:
        filled = await refiller.refill_minute(target_min, now=now)
        # ETH(1) + MIDONBOARD(2) + SECONDCHANCE(2 + 1) = 6 rows written
        assert filled == 6
        assert refiller.last_minute_checked == target_min
        # Only coins missing target_min itself: ERR, ETH, MIDONBOARD, OPEN = 4
        assert refiller.last_minute_missing == 4

        # SECONDCHANCE has two contiguous runs: [05:55..05:56] (2) and [05:52] (1)
        sc_reqs = [r for r in live_requests if r["symbol"] == "SECONDCHANCEUSDT"]
        assert [(int(r["startTime"]), r["limit"]) for r in sc_reqs] == [
            (int((target_min - timedelta(minutes=4)).timestamp() * 1000), "2"),
            (int((target_min - timedelta(minutes=7)).timestamp() * 1000), "1"),
        ]

        # MIDONBOARD only fetched from floor 05:58
        mid_req = next(r for r in live_requests if r["symbol"] == "MIDONBOARDUSDT")
        assert int(mid_req["startTime"]) == int(
            (target_min - MINUTE).timestamp() * 1000
        )
        assert mid_req["limit"] == "2"

        # ETH written with source='rest'; OPEN skipped; ERR recorded error + error_at
        assert pool.klines[(target_min, "ETH-USDT-SWAP")]["source"] == "rest"
        assert (target_min, "OPEN-USDT-SWAP") not in pool.klines
        assert refiller.stats["failures"] == 1
        assert refiller.last_error is not None
        assert refiller.last_error_at == now
    finally:
        await live.close()
        await backfill.close()


async def test_scan_and_refill_24h_newest_first_onboarding_and_backfill_client():
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline")
    lookback = END_MIN - GAP_LOOKBACK  # 2026-12-20 06:00Z
    old = lookback - timedelta(days=5)

    for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP", "COMPLETE-USDT-SWAP"):
        for i in range(1440):
            pool.seed_kline(lookback + i * MINUTE, sym, source="ws")

    # BTC missing [05:55..05:59] (end=06:00) and [07:00..07:04] (end=07:05)
    for m in range(1, 6):
        pool.klines.pop((END_MIN - timedelta(minutes=m), "BTC-USDT-SWAP"))
    for m in range(5):
        pool.klines.pop((lookback + timedelta(hours=1, minutes=m), "BTC-USDT-SWAP"))

    # ETH missing [05:50..05:54] (end=05:55)
    for m in range(6, 11):
        pool.klines.pop((END_MIN - timedelta(minutes=m), "ETH-USDT-SWAP"))

    windows = [
        SymbolWindow("BTC-USDT-SWAP", "BTCUSDT", old, old),
        SymbolWindow("ETH-USDT-SWAP", "ETHUSDT", old, old),
        SymbolWindow("COMPLETE-USDT-SWAP", "COMPLETEUSDT", old, old),
        SymbolWindow(
            "SOL-USDT-SWAP",
            "SOLUSDT",
            END_MIN - timedelta(minutes=2, seconds=30),
            END_MIN - timedelta(minutes=2, seconds=30),
        ),
        SymbolWindow(
            "FALLBACK-USDT-SWAP",
            "FALLBACKUSDT",
            None,
            END_MIN - timedelta(minutes=1, seconds=40),
        ),
        SymbolWindow(
            "BRANDNEW-USDT-SWAP",
            "BRANDNEWUSDT",
            END_MIN - timedelta(seconds=30),
            END_MIN - timedelta(seconds=30),
        ),
    ]

    seen_calls: list[tuple[str, int, int, int]] = []

    async def live_handler(method: str, url: str, kwargs: dict[str, Any]):
        raise AssertionError("scan_and_refill_24h must use backfill_client")

    async def backfill_handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym = qs["symbol"]
        start_ms = int(qs["startTime"])
        end_ms = int(qs["endTime"])
        limit = int(qs["limit"])
        seen_calls.append((sym, start_ms, end_ms, limit))
        start_dt = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
        bars = [_rest_kline(start_dt + i * MINUTE) for i in range(limit)]
        return _json_resp(200, bars, headers={"X-MBX-USED-WEIGHT-1M": "25"})

    clock = [2000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(
        live_handler, backfill_handler, clock=clock, wall=T0
    )
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )

    try:
        filled = await refiller.scan_and_refill_24h(now=T0)
        assert filled == 19

        called_syms = [c[0] for c in seen_calls]
        assert "COMPLETEUSDT" not in called_syms
        assert "BRANDNEWUSDT" not in called_syms

        # Strict newest-first order across all coins
        end_ms_order = [c[2] for c in seen_calls]
        assert end_ms_order == sorted(end_ms_order, reverse=True)
        assert called_syms == [
            "BTCUSDT",
            "FALLBACKUSDT",
            "SOLUSDT",
            "ETHUSDT",
            "BTCUSDT",
        ]

        # SOL and FALLBACK never fetched before their 05:58 floor
        floor_0558_ms = int((END_MIN - timedelta(minutes=2)).timestamp() * 1000)
        sol_call = next(c for c in seen_calls if c[0] == "SOLUSDT")
        assert sol_call[1] == floor_0558_ms and sol_call[3] == 2
        fb_call = next(c for c in seen_calls if c[0] == "FALLBACKUSDT")
        assert fb_call[1] == floor_0558_ms and fb_call[3] == 2

        # Immediate second scan finds zero gaps and makes zero REST calls
        count_before = len(seen_calls)
        assert await refiller.scan_and_refill_24h(now=T0) == 0
        assert len(seen_calls) == count_before
    finally:
        await live.close()
        await backfill.close()


async def test_scan_and_refill_24h_sleeps_on_rate_limited_and_shared_latch():
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline")
    old = END_MIN - timedelta(days=5)
    windows = [SymbolWindow(f"R{i}-USDT-SWAP", f"R{i}USDT", old, old) for i in range(4)]
    for w in windows:
        for m in range(1435):
            pool.seed_kline(END_MIN - GAP_LOOKBACK + m * MINUTE, w.symbol)

    calls: list[str] = []
    fail_once = [True]

    async def live_handler(method: str, url: str, kwargs: dict[str, Any]):
        return _json_resp(
            429,
            {"code": -1003},
            headers={"Retry-After": "15"},
            reason="Too Many Requests",
        )

    async def backfill_handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        calls.append(qs["symbol"])
        if qs["symbol"] == "R1USDT" and fail_once[0]:
            fail_once[0] = False
            return _json_resp(
                429,
                {"code": -1003, "msg": "Too many requests"},
                headers={"Retry-After": "45", "X-MBX-USED-WEIGHT-1M": "2401"},
                reason="Too Many Requests",
            )
        start_dt = datetime.fromtimestamp(int(qs["startTime"]) / 1000, tz=timezone.utc)
        bars = [_rest_kline(start_dt + i * MINUTE) for i in range(int(qs["limit"]))]
        return _json_resp(200, bars, headers={"X-MBX-USED-WEIGHT-1M": "50"})

    clock = [5000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(
        live_handler, backfill_handler, clock=clock, wall=T0
    )
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )

    try:
        # Trip the SHARED latch via live_client first -> backfill waits 15s before R0!
        with pytest.raises(refill_mod.RateLimited):
            await live.exchange_info()
        assert backfill.latched_until == 5015.0

        filled = await refiller.scan_and_refill_24h(now=T0)
        # Waited 15s for shared latch, R1 got 429 -> waited 45s -> retried -> finished
        assert calls == ["R0USDT", "R1USDT", "R1USDT", "R2USDT", "R3USDT"]
        assert filled == 20
        assert sleeps == [15.0, 45.0]
        assert refiller.stats["latch_stops"] == 2
        assert refiller.last_error is not None
        assert refiller.last_error_at == T0
    finally:
        await live.close()
        await backfill.close()


async def test_scan_and_refill_24h_bounded_retry_pass_on_ccxt_error_then_logs(
    monkeypatch,
):
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline")
    old = END_MIN - timedelta(days=5)
    windows = [
        SymbolWindow("BROKEN-USDT-SWAP", "BROKENUSDT", old, old),
        SymbolWindow("FLAKY-USDT-SWAP", "FLAKYUSDT", old, old),
        SymbolWindow("OK-USDT-SWAP", "OKUSDT", old, old),
    ]
    for w in windows:
        for m in range(1437):
            pool.seed_kline(END_MIN - GAP_LOOKBACK + m * MINUTE, w.symbol)

    attempts: dict[str, int] = {"BROKENUSDT": 0, "FLAKYUSDT": 0, "OKUSDT": 0}

    async def unused_live(method: str, url: str, kwargs: dict[str, Any]):
        raise AssertionError("unused")

    async def backfill_handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym = qs["symbol"]
        attempts[sym] += 1
        if sym == "BROKENUSDT":
            return _json_resp(
                400, {"code": -1121, "msg": "Invalid symbol"}, reason="Bad Request"
            )
        if sym == "FLAKYUSDT" and attempts[sym] == 1:
            return _json_resp(
                500, {"code": -1000, "msg": "Internal error"}, reason="Server Error"
            )
        start_dt = datetime.fromtimestamp(int(qs["startTime"]) / 1000, tz=timezone.utc)
        bars = [_rest_kline(start_dt + i * MINUTE) for i in range(int(qs["limit"]))]
        return _json_resp(200, bars, headers={"X-MBX-USED-WEIGHT-1M": "20"})

    fake_log = MagicMock()
    monkeypatch.setattr(refill_mod, "log", fake_log)

    clock = [5500.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(
        unused_live, backfill_handler, clock=clock, wall=T0
    )
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )

    try:
        filled = await refiller.scan_and_refill_24h(now=T0)
        # OK(3) + FLAKY(3 on retry) = 6; BROKEN tried initial + 1 retry then logged
        assert filled == 6
        assert attempts == {"OKUSDT": 1, "FLAKYUSDT": 2, "BROKENUSDT": 2}
        assert refiller.stats["failures"] == 3
        assert refiller.stats["skipped_ranges"] == 1
        assert refiller.last_error is not None
        assert refiller.last_error_at == T0
        fake_log.warning.assert_called_once()
        assert fake_log.warning.call_args.args == (
            "binance_kline_refill_range_skipped",
        )
        assert fake_log.warning.call_args.kwargs["symbol"] == "BROKEN-USDT-SWAP"
    finally:
        await live.close()
        await backfill.close()


async def test_settled_funding_initial_cursor_precedence():
    symbol_map = {"BTCUSDT": "BTC-USDT-SWAP"}
    now = datetime(2026, 12, 21, 8, 2, tzinfo=timezone.utc)

    async def _run_once(pool: _FakePool) -> dict[str, str]:
        seen: list[dict[str, str]] = []
        clock = [100.0]
        sleeps: list[float] = []
        fake_sleep = _make_fake_sleep(clock, sleeps)

        async def handler(method: str, url: str, kwargs: dict[str, Any]):
            qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
            seen.append(qs)
            return _json_resp(200, [])

        live, backfill = _make_test_clients(handler, handler, clock=clock, wall=now)
        writer = _FakeWriter(pool, "funding")
        collector = SettledFundingCollector(
            pool,
            live,
            writer,
            lambda: symbol_map,
            clock=lambda: clock[0],
            wall_clock=lambda: now,
            sleep=fake_sleep,
        )
        try:
            assert await collector.sync(now=now) == 0
        finally:
            await live.close()
            await backfill.close()
        assert len(seen) == 1
        return seen[0]

    # 1) Empty bn_funding -> starts at now - 24h, no symbol param
    p1 = _FakePool()
    q1 = await _run_once(p1)
    assert "symbol" not in q1
    assert q1["limit"] == str(FUNDING_PAGE_LIMIT)
    assert int(q1["startTime"]) == int((now - GAP_LOOKBACK).timestamp() * 1000)

    # 2) Recent row in bn_funding (< 24h old) -> min(max, now - 24h) == now - 24h
    p2 = _FakePool()
    db_recent = datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)
    p2.seed_funding(db_recent, "BTC-USDT-SWAP")
    q2 = await _run_once(p2)
    assert int(q2["startTime"]) == int((now - GAP_LOOKBACK).timestamp() * 1000)

    # 3) Stale row in bn_funding (> 24h old) -> min(max, now - 24h) == max(time)
    p3 = _FakePool()
    db_old = now - timedelta(hours=72)
    p3.seed_funding(db_old, "BTC-USDT-SWAP")
    q3 = await _run_once(p3)
    assert int(q3["startTime"]) == int(db_old.timestamp() * 1000)
    assert p3.state == {}


async def test_settled_funding_multipage_equal_boundary_rounding_unknown_and_order():
    pool = _FakePool()
    writer = _FakeWriter(pool, "funding")
    now = datetime(2026, 12, 21, 16, 2, tzinfo=timezone.utc)
    symbol_map = {f"SYM{i:03d}USDT": f"SYM{i:03d}-USDT-SWAP" for i in range(10)}

    t1_ms = int(
        datetime(2026, 12, 21, 0, 0, 0, 15_000, tzinfo=timezone.utc).timestamp() * 1000
    )
    t2_ms = int(
        datetime(2026, 12, 21, 8, 0, 0, 45_000, tzinfo=timezone.utc).timestamp() * 1000
    )
    t3_ms = int(
        datetime(2026, 12, 21, 16, 0, 59, 999_000, tzinfo=timezone.utc).timestamp()
        * 1000
    )

    page_1: list[dict[str, Any]] = (
        [
            {
                "symbol": f"SYM{i:03d}USDT",
                "fundingTime": t1_ms,
                "fundingRate": "0.0001",
                "markPrice": "50.0",
            }
            for i in range(3)
        ]
        + [
            {
                "symbol": f"UNK{i:04d}USDT",
                "fundingTime": t1_ms,
                "fundingRate": "0.0001",
                "markPrice": "1.0",
            }
            for i in range(992)
        ]
        + [
            {
                "symbol": f"SYM{i:03d}USDT",
                "fundingTime": t2_ms,
                "fundingRate": "0.0002",
                "markPrice": "51.0",
            }
            for i in range(5)
        ]
    )
    assert len(page_1) == FUNDING_PAGE_LIMIT

    page_2: list[dict[str, Any]] = [
        {
            "symbol": f"SYM{i:03d}USDT",
            "fundingTime": t2_ms,
            "fundingRate": "0.0002",
            "markPrice": "51.0",
        }
        for i in range(7)  # 0..4 overlap, 5..6 new at same t2_ms
    ] + [
        {
            "symbol": "UNKNOWNUSDT",
            "fundingTime": t2_ms,
            "fundingRate": "0.0002",
            "markPrice": "1.0",
        },
        {
            "symbol": "SYM000USDT",
            "fundingTime": t3_ms,
            "fundingRate": "-0.0003",
            "markPrice": "",
        },
    ]

    pages = [page_1, page_2]
    req_params: list[dict[str, str]] = []

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        req_params.append(qs)
        return _json_resp(200, pages.pop(0), headers={"X-MBX-USED-WEIGHT-1M": "15"})

    clock = [6000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(handler, handler, clock=clock, wall=now)
    collector = SettledFundingCollector(
        pool,
        live,
        writer,
        lambda: symbol_map,
        clock=lambda: clock[0],
        wall_clock=lambda: now,
        sleep=fake_sleep,
    )

    try:
        written = await collector.sync(now=now)
        # Page 1 parsed 8 known rows, Page 2 parsed 8 known (5 overlap + 2 new + 1 t3)
        assert written == 16
        assert len(req_params) == 2
        assert all("symbol" not in q for q in req_params)
        # Second page MUST start at exact max(fundingTime) = t2_ms (NOT +1)
        assert int(req_params[1]["startTime"]) == t2_ms
        assert req_params[1]["limit"] == str(FUNDING_PAGE_LIMIT)

        # Unknown symbols skipped and counted
        assert collector.stats["ignored_unknown"] == 993
        assert all(sym.startswith("SYM") for (_, sym, _) in pool.funding)

        # Every stored funding time rounded DOWN to exact minute; all 7 at t2 present
        t1_min = datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)
        t2_min = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)
        t3_min = datetime(2026, 12, 21, 16, 0, tzinfo=timezone.utc)
        assert len(pool.funding) == 11  # PK deduplicated the 5 overlapping rows
        for ts, _, _ in pool.funding:
            assert ts.second == 0 and ts.microsecond == 0
        for i in range(7):
            assert (t2_min, f"SYM{i:03d}-USDT-SWAP", "Regular") in pool.funding
        assert (t1_min, "SYM000-USDT-SWAP", "Regular") in pool.funding
        assert (
            pool.funding[(t3_min, "SYM000-USDT-SWAP", "Regular")]["mark_price"] is None
        )

        # Funding collector does NOT write cursor state to bn_collector_state
        assert pool.state == {}
        assert not any(ev[0] == "state_save" for ev in pool.events)
    finally:
        await live.close()
        await backfill.close()


async def test_settled_funding_single_timestamp_full_page_steps_plus_1ms_and_logs_error(
    monkeypatch,
):
    pool = _FakePool()
    writer = _FakeWriter(pool, "funding")
    now = datetime(2026, 12, 21, 8, 2, tzinfo=timezone.utc)
    symbol_map = {"BTCUSDT": "BTC-USDT-SWAP", "ETHUSDT": "ETH-USDT-SWAP"}

    same_ms = int(
        datetime(2026, 12, 21, 8, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000
    )
    full_single_ts_page = [
        {
            "symbol": "BTCUSDT" if i == 0 else f"UNK{i:04d}USDT",
            "fundingTime": same_ms,
            "fundingRate": "0.0001",
            "markPrice": "90000.0",
        }
        for i in range(FUNDING_PAGE_LIMIT)
    ]
    pages = [full_single_ts_page, []]
    req_starts: list[int] = []

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        req_starts.append(int(qs["startTime"]))
        return _json_resp(200, pages.pop(0), headers={"X-MBX-USED-WEIGHT-1M": "10"})

    fake_log = MagicMock()
    monkeypatch.setattr(refill_mod, "log", fake_log)

    clock = [7000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live, backfill = _make_test_clients(handler, handler, clock=clock, wall=now)
    collector = SettledFundingCollector(
        pool,
        live,
        writer,
        lambda: symbol_map,
        clock=lambda: clock[0],
        wall_clock=lambda: now,
        sleep=fake_sleep,
    )

    try:
        written = await collector.sync(now=now)
        assert written == 1
        assert len(req_starts) == 2
        assert req_starts[1] == same_ms + 1
        assert collector.stats["single_ts_steps"] == 1
        assert pool.state == {}
        fake_log.error.assert_called_once_with(
            "binance_funding_single_timestamp_page",
            funding_time_ms=same_ms,
            page_size=FUNDING_PAGE_LIMIT,
        )

        # Partial page (<1000) with all identical timestamps must NOT log error or +1
        fake_log.reset_mock()
        next_ms = same_ms + 8 * 3600 * 1000
        pages.append(
            [
                {
                    "symbol": "BTCUSDT",
                    "fundingTime": next_ms,
                    "fundingRate": "0.0001",
                    "markPrice": "91000.0",
                },
                {
                    "symbol": "ETHUSDT",
                    "fundingTime": next_ms,
                    "fundingRate": "0.0002",
                    "markPrice": "3100.0",
                },
            ]
        )
        assert await collector.sync(now=now + timedelta(hours=8)) == 2
        fake_log.error.assert_not_called()
        assert pool.state == {}
    finally:
        await live.close()
        await backfill.close()


async def test_settled_funding_waits_on_rate_limit_and_no_state_on_write_error():
    now = datetime(2026, 12, 21, 8, 2, tzinfo=timezone.utc)
    symbol_map = {"BTCUSDT": "BTC-USDT-SWAP"}
    t_ms = int(datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc).timestamp() * 1000)

    # 1) Writer failure -> raises and state NOT persisted
    pool_err = _FakePool()
    writer_err = _FakeWriter(pool_err, "funding")
    writer_err.fail_exc = RuntimeError("writer failed")

    async def ok_handler(method: str, url: str, kwargs: dict[str, Any]):
        return _json_resp(
            200,
            [
                {
                    "symbol": "BTCUSDT",
                    "fundingTime": t_ms,
                    "fundingRate": "0.0001",
                    "markPrice": "90000.0",
                }
            ],
        )

    clock_e = [100.0]
    sleeps_e: list[float] = []
    fake_sleep_e = _make_fake_sleep(clock_e, sleeps_e)
    live_e, bf_e = _make_test_clients(ok_handler, ok_handler, clock=clock_e, wall=now)
    collector_err = SettledFundingCollector(
        pool_err,
        live_e,
        writer_err,
        lambda: symbol_map,
        clock=lambda: clock_e[0],
        wall_clock=lambda: now,
        sleep=fake_sleep_e,
    )
    try:
        with pytest.raises(RuntimeError, match="writer failed"):
            await collector_err.sync(now=now)
        assert pool_err.state == {}
    finally:
        await live_e.close()
        await bf_e.close()

    # 2) HTTP 429 latches -> sleeps Retry-After, retries page, succeeds & persists state
    pool_rl = _FakePool()
    writer_rl = _FakeWriter(pool_rl, "funding")
    rl_calls = [0]

    async def rl_handler(method: str, url: str, kwargs: dict[str, Any]):
        rl_calls[0] += 1
        if rl_calls[0] == 1:
            return _json_resp(
                429,
                {"code": -1003},
                headers={"Retry-After": "60", "X-MBX-USED-WEIGHT-1M": "2401"},
                reason="Too Many Requests",
            )
        return _json_resp(
            200,
            [
                {
                    "symbol": "BTCUSDT",
                    "fundingTime": t_ms,
                    "fundingRate": "0.0001",
                    "markPrice": "90000.0",
                }
            ],
            headers={"X-MBX-USED-WEIGHT-1M": "10"},
        )

    clock = [8000.0]
    sleeps: list[float] = []
    fake_sleep = _make_fake_sleep(clock, sleeps)
    live_rl, bf_rl = _make_test_clients(rl_handler, rl_handler, clock=clock, wall=now)
    collector_rl = SettledFundingCollector(
        pool_rl,
        live_rl,
        writer_rl,
        lambda: symbol_map,
        clock=lambda: clock[0],
        wall_clock=lambda: now,
        sleep=fake_sleep,
    )
    try:
        assert await collector_rl.sync(now=now) == 1
        assert rl_calls[0] == 2
        assert sleeps == [60.0]
        assert collector_rl.stats["latch_stops"] == 1
        assert collector_rl.last_error is not None
        assert collector_rl.last_error_at == now
        assert pool_rl.state == {}
    finally:
        await live_rl.close()
        await bf_rl.close()


async def test_scan_and_refill_24h_waits_when_kline_queue_above_half_max_depth():
    from types import SimpleNamespace

    pool = _FakePool()
    win = SymbolWindow(
        symbol="BTC-USDT-SWAP",
        binance_symbol="BTCUSDT",
        onboard_at=END_MIN - timedelta(minutes=2),
        first_seen_at=END_MIN - timedelta(days=2),
    )

    class _BackpressureWriter(_FakeWriter):
        def __init__(self, pool, qsize: int, max_depth: int = 100):
            super().__init__(pool, "kline_1m")
            self.max_depth = max_depth
            self._qsize = qsize

        @property
        def stats(self):
            return SimpleNamespace(qsize=self._qsize)

    writer = _BackpressureWriter(pool, qsize=51, max_depth=100)
    clock = [100.0]
    sleeps: list[float] = []
    qsize_at_request: list[int] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds
        # First poll: still above half (51); second poll: drains to exact half (50)
        if len(sleeps) >= 2:
            writer._qsize = 50

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qsize_at_request.append(writer._qsize)
        return _json_resp(
            200,
            [
                _rest_kline(END_MIN - timedelta(minutes=2)),
                _rest_kline(END_MIN - MINUTE),
            ],
        )

    live, backfill = _make_test_clients(handler, handler, clock=clock, wall=T0)
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: [win],
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )
    try:
        filled = await refiller.scan_and_refill_24h(now=T0)
        assert filled == 2
        assert sleeps == [0.5, 0.5]
        assert refiller.stats["queue_waits"] == 2
        assert qsize_at_request == [50]

        # refill_minute does NOT pause on 24h backpressure
        pool.klines.clear()
        writer._qsize = 90
        sleeps.clear()
        filled_min = await refiller.refill_minute(END_MIN - MINUTE, now=T0)
        assert filled_min == 2
        assert sleeps == []
    finally:
        await live.close()
        await backfill.close()


async def test_refill_minute_missing_count_preserved_on_total_outage_and_rest_failure():
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline_1m")
    windows = [
        SymbolWindow(
            symbol=f"SYM{i:02d}-USDT-SWAP",
            binance_symbol=f"SYM{i:02d}USDT",
            onboard_at=END_MIN - timedelta(days=2),
            first_seen_at=END_MIN - timedelta(days=2),
        )
        for i in range(4)
    ]

    async def fail_handler(method: str, url: str, kwargs: dict[str, Any]):
        return _json_resp(500, {"code": -1000}, reason="Internal Server Error")

    clock = [100.0]
    sleeps: list[float] = []
    live, backfill = _make_test_clients(
        fail_handler, fail_handler, clock=clock, wall=T0
    )
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=_make_fake_sleep(clock, sleeps),
    )
    try:
        target = END_MIN - MINUTE
        filled = await refiller.refill_minute(target, now=T0)
        assert filled == 0
        assert refiller.last_minute_checked == target
        assert refiller.last_minute_missing == 4
        assert refiller.stats["failures"] == 4
    finally:
        await live.close()
        await backfill.close()


async def test_find_missing_ranges_passes_scalar_min_floor_bound():
    pool = _FakePool()
    writer = _FakeWriter(pool, "kline")
    window_start = END_MIN - timedelta(minutes=10)
    new_floor = END_MIN - timedelta(minutes=3)

    # OLD-USDT-SWAP has complete 10m coverage; NEW-USDT-SWAP only has its first minute
    for i in range(10):
        pool.seed_kline(window_start + i * MINUTE, "OLD-USDT-SWAP")
    pool.seed_kline(new_floor, "NEW-USDT-SWAP")

    windows = [
        SymbolWindow(
            "OLD-USDT-SWAP",
            "OLDUSDT",
            END_MIN - timedelta(days=5),
            END_MIN - timedelta(days=5),
        ),
        SymbolWindow("NEW-USDT-SWAP", "NEWUSDT", new_floor, new_floor),
    ]

    async def unused(method: str, url: str, kwargs: dict[str, Any]):
        raise AssertionError("REST should not be called")

    clock = [100.0]
    sleeps: list[float] = []
    live, backfill = _make_test_clients(unused, unused, clock=clock, wall=T0)
    refiller = KlineRefiller(
        pool,
        live,
        backfill,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: T0,
        sleep=_make_fake_sleep(clock, sleeps),
    )
    try:
        ranges, present = await refiller._find_missing_ranges(window_start, END_MIN)
        assert len(pool.fetch_queries) == 2

        counts_sql, counts_args = pool.fetch_queries[0]
        assert (
            "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3" in counts_sql
        )
        assert counts_args == (
            ["NEW-USDT-SWAP", "OLD-USDT-SWAP"],
            [new_floor, window_start],
            END_MIN,
            window_start,
        )

        times_sql, times_args = pool.fetch_queries[1]
        assert (
            "WHERE k.time >= $4 AND k.time >= f.floor_at AND k.time < $3" in times_sql
        )
        assert times_args == (
            ["NEW-USDT-SWAP"],
            [new_floor],
            END_MIN,
            new_floor,
        )

        assert present == {"NEW-USDT-SWAP": {new_floor}}
        assert ranges == [(new_floor + MINUTE, END_MIN, 2, windows[1])]
    finally:
        await live.close()
        await backfill.close()

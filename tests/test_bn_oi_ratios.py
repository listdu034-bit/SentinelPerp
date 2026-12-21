"""Unit tests for Step S3 Binance 1m open interest and 5m long/short ratios."""

from __future__ import annotations

import asyncio
import zlib
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import ccxt.async_support as ccxt
import pytest

from backend.binance import oi_ratios as oi_mod
from backend.binance.ingest import (
    OpenInterestRow,
    Ratio5mRow,
    parse_open_interest,
    parse_ratio_5m,
)
from backend.binance.main import BinanceCollector
from backend.binance.oi_ratios import (
    RATIO_HARD_STOP_SECONDS,
    RATIO_MAX_LIMIT,
    RATIO_MAX_REQUESTS,
    RATIO_STEADY_LIMIT,
    OpenInterestCollector,
    Ratio5mCollector,
    floor_5m,
    seconds_until_5m_offset,
)
from backend.binance.refill import SymbolWindow
from backend.binance.rest import BinanceRestClient, RateLimited, make_rest_clients
from backend.config.settings import Settings
from tests.bn_http_fake import FakeHttpSession, json_response

T0 = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)
T0_MS = int(T0.timestamp() * 1000)


class _MemWriter:
    def __init__(self, *, max_depth: int = 10_000, qsize: int = 0):
        self.rows: list[Any] = []
        self.max_depth = max_depth
        self._qsize = qsize

    @property
    def stats(self):
        return SimpleNamespace(
            qsize=self._qsize,
            written=len(self.rows),
            conflicts=0,
            dropped_overflow=0,
            dropped_failed=0,
            last_error=None,
        )

    async def write(self, row: Any) -> None:
        self.rows.append(row)


class _RatioPool:
    def __init__(self, latest: dict[tuple[str, str], datetime] | None = None):
        self.latest = dict(latest or {})
        self.queries: list[tuple[str, tuple[Any, ...]]] = []

    @asynccontextmanager
    async def acquire(self):
        pool = self

        class _Conn:
            async def fetch(self, sql: str, *args: Any):
                pool.queries.append((sql, args))
                symbols, metrics, since = args
                return [
                    {
                        "symbol": sym,
                        "metric": metric,
                        "time": (
                            ts
                            if (ts := pool.latest.get((sym, metric))) is not None
                            and ts >= since
                            else None
                        ),
                    }
                    for sym in symbols
                    for metric in metrics
                ]

        yield _Conn()


def _win(
    symbol: str, binance_symbol: str | None = None, tier: str = "fast"
) -> SymbolWindow:
    bn = binance_symbol or symbol.replace("-USDT-SWAP", "USDT")
    return SymbolWindow(
        symbol=symbol,
        binance_symbol=bn,
        onboard_at=T0 - timedelta(days=30),
        first_seen_at=T0 - timedelta(days=30),
        ratio_tier=tier,
    )


async def test_ccxt_open_interest_no_retry_and_data_endpoints():
    calls: list[str] = []
    outcomes: list[Any] = []

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        calls.append(url)
        nxt = outcomes.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    live, backfill, data, book = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        backfill_rate_limit_ms=250,
        data_rate_limit_ms=100,
        book_rate_limit_ms=5,
    )
    live.exchange.enableRateLimit = False
    backfill.exchange.enableRateLimit = False
    data.exchange.enableRateLimit = False
    book.exchange.enableRateLimit = False
    try:
        # Four clients share one latch; data=100ms, book=5ms, both maxRetries=0
        assert live.latch is backfill.latch is data.latch is book.latch
        assert backfill.exchange.rateLimit == 250
        assert data.exchange.rateLimit == 100
        assert data.exchange.options["maxRetriesOnFailure"] == 0

        # OI call must NOT retry on TimeoutError and must NOT leak maxRetriesOnFailure
        outcomes.append(asyncio.TimeoutError())
        with pytest.raises(ccxt.BaseError):
            await live.open_interest("BTCUSDT")
        assert len(calls) == 1
        assert "/fapi/v1/openInterest" in calls[0]
        assert "maxRetriesOnFailure" not in calls[0]

        # Data endpoints hit /futures/data/* and do not retry on TimeoutError
        outcomes.append(json_response(200, []))
        assert await data.global_long_short_account_ratio("BTCUSDT", limit=12) == []
        assert "/futures/data/globalLongShortAccountRatio" in calls[-1]
        assert "period=5m" in calls[-1] and "limit=12" in calls[-1]

        outcomes.append(asyncio.TimeoutError())
        with pytest.raises(ccxt.BaseError):
            await data.top_long_short_position_ratio("BTCUSDT", limit=12)
        assert "/futures/data/topLongShortPositionRatio" in calls[-1]

        # Tripping latch on live latches backfill AND data
        outcomes.append(
            json_response(
                429,
                {"code": -1003},
                headers={"Retry-After": "30"},
                reason="Too Many Requests",
            )
        )
        with pytest.raises(RateLimited):
            await live.exchange_info()
        with pytest.raises(RateLimited) as bf_exc:
            await backfill.klines("BTCUSDT", limit=1)
        assert bf_exc.value.latched is True
        with pytest.raises(RateLimited) as data_exc:
            await data.global_long_short_account_ratio("BTCUSDT")
        assert data_exc.value.latched is True
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book.close()


def test_parse_open_interest_valid_chinese_zero_and_rejects():
    stats: Counter[str] = Counter()
    row_time = T0
    receipt = T0 + timedelta(seconds=25)

    # Normal + quiet coin with old event_time + Chinese canonical symbol
    ok = parse_open_interest(
        {
            "symbol": "币安人生USDT",
            "openInterest": "12345.6789",
            "time": T0_MS - 120_000,
        },
        "BIANRENSHENG-USDT-SWAP",
        row_time,
        receipt,
        stats=stats,
    )
    assert ok == OpenInterestRow(
        time=row_time,
        symbol="BIANRENSHENG-USDT-SWAP",
        open_interest=Decimal("12345.6789"),
        event_time=T0 - timedelta(minutes=2),
        receipt_timestamp=receipt,
    )

    # Zero OI is valid
    zero = parse_open_interest(
        {"symbol": "BTCUSDT", "openInterest": "0", "time": T0_MS + 10_000},
        "BTC-USDT-SWAP",
        row_time,
        receipt,
        stats=stats,
    )
    assert zero is not None and zero.open_interest == Decimal("0")
    assert not stats

    # Look-ahead event_time >= row_time + 1 min is dropped
    assert (
        parse_open_interest(
            {"symbol": "BTCUSDT", "openInterest": "10", "time": T0_MS + 60_000},
            "BTC-USDT-SWAP",
            row_time,
            receipt,
            stats=stats,
        )
        is None
    )
    assert stats["future_dropped"] == 1

    # Malformed / negative / NaN / Inf / missing time -> parse_errors
    for bad in (
        None,
        "bad",
        {"openInterest": "-1", "time": T0_MS},
        {"openInterest": "NaN", "time": T0_MS},
        {"openInterest": "Infinity", "time": T0_MS},
        {"openInterest": "10", "time": 0},
        {"openInterest": "10"},
    ):
        assert (
            parse_open_interest(bad, "BTC-USDT-SWAP", row_time, receipt, stats=stats)
            is None
        )
    assert stats["parse_errors"] == 7


def test_parse_ratio_5m_valid_chinese_and_rejects_without_clamping():
    stats: Counter[str] = Counter()
    receipt = T0 + timedelta(seconds=190)

    ok = parse_ratio_5m(
        {
            "symbol": "币安人生USDT",
            "longShortRatio": "1.8105",
            "longAccount": "0.6442",
            "shortAccount": "0.3558",
            "timestamp": T0_MS,
        },
        "BIANRENSHENG-USDT-SWAP",
        "global_account",
        receipt,
        stats=stats,
    )
    assert ok == Ratio5mRow(
        time=T0,
        symbol="BIANRENSHENG-USDT-SWAP",
        metric="global_account",
        ratio=Decimal("1.8105"),
        long_share=Decimal("0.6442"),
        short_share=Decimal("0.3558"),
        receipt_timestamp=receipt,
    )
    assert not stats

    # Rejects bad ratio (<=0, NaN, Inf), shares outside [0,1] (never clamped),
    # unaligned 5m timestamp, future timestamp, bad metric
    bad_cases = [
        (
            {
                "longShortRatio": "0",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS,
            },
            "global_account",
        ),
        (
            {
                "longShortRatio": "-1.2",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS,
            },
            "global_account",
        ),
        (
            {
                "longShortRatio": "NaN",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS,
            },
            "global_account",
        ),
        (
            {
                "longShortRatio": "1.5",
                "longAccount": "1.0001",
                "shortAccount": "0.0",
                "timestamp": T0_MS,
            },
            "top_position",
        ),
        (
            {
                "longShortRatio": "1.5",
                "longAccount": "0.5",
                "shortAccount": "-0.01",
                "timestamp": T0_MS,
            },
            "top_position",
        ),
        (
            {
                "longShortRatio": "1.5",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS + 60_000,  # 1m aligned, NOT 5m aligned
            },
            "global_account",
        ),
        (
            {
                "longShortRatio": "1.5",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS + 300_000,  # future (> receipt)
            },
            "global_account",
        ),
        (
            {
                "longShortRatio": "1.5",
                "longAccount": "0.5",
                "shortAccount": "0.5",
                "timestamp": T0_MS,
            },
            "unknown_metric",
        ),
    ]
    for payload, metric in bad_cases:
        assert (
            parse_ratio_5m(payload, "BTC-USDT-SWAP", metric, receipt, stats=stats)
            is None
        )
    assert stats["parse_errors"] == len(bad_cases)


def test_seconds_until_5m_offset_and_early_wake_guard():
    # Post-restart at 05:00:05 -> waits 180s until 05:03:05 (no immediate round)
    assert seconds_until_5m_offset(
        datetime(2026, 12, 21, 5, 0, 5, tzinfo=timezone.utc), 185.0
    ) == pytest.approx(180.0)
    # Post-restart after mark+185s (05:03:10) -> waits until 05:08:05
    assert seconds_until_5m_offset(
        datetime(2026, 12, 21, 5, 3, 10, tzinfo=timezone.utc), 185.0
    ) == pytest.approx(295.0)
    # 1 ms early wake (05:03:04.999) -> advances to next 5m slot (300.001s)
    assert seconds_until_5m_offset(
        datetime(2026, 12, 21, 5, 3, 4, 999_000, tzinfo=timezone.utc), 185.0
    ) == pytest.approx(300.001)
    assert floor_5m(
        datetime(2026, 12, 21, 5, 3, 4, 999_000, tzinfo=timezone.utc)
    ) == datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)


async def test_oi_round_overlap_guard_single_fail_latch_skip_and_age():
    windows = [
        _win("BTC-USDT-SWAP"),
        _win("ETH-USDT-SWAP"),
        _win("SOL-USDT-SWAP"),
    ]
    clock = [1000.0]
    now = T0 + timedelta(seconds=20)
    mode = ["normal"]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        if mode[0] == "one_fail" and sym == "ETHUSDT":
            return json_response(500, {"code": -1000}, reason="Internal Server Error")
        if mode[0] == "overlap" and sym == "BTCUSDT":
            # Advance clock past +55s hard stop during first coin
            clock[0] += 40.0
        age_ms = {"BTCUSDT": 5_000, "ETHUSDT": 15_000, "SOLUSDT": 45_000}[sym]
        return json_response(
            200,
            {
                "symbol": sym,
                "openInterest": "100.5",
                "time": int(now.timestamp() * 1000) - age_ms,
            },
        )

    live = BinanceRestClient(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    live.exchange.enableRateLimit = False
    writer = _MemWriter()
    oi = OpenInterestCollector(
        live,
        writer,
        lambda: windows,
        clock=lambda: clock[0],
        wall_clock=lambda: now,
        concurrency=1,
    )
    try:
        # 1) Normal round: all 3 written, age quantiles populated
        assert await oi.poll_round(now=now) == 3
        assert oi.missing_last_round == 0
        assert oi.value_age_seconds == {"p50": 15.0, "p95": 15.0, "max": 45.0}
        assert all(r.time == T0 for r in writer.rows)

        # 2) One coin failing does not stop the round
        writer.rows.clear()
        mode[0] = "one_fail"
        assert await oi.poll_round(now=now) == 2
        assert oi.missing_last_round == 1
        assert oi.stats["failures"] == 1
        assert {r.symbol for r in writer.rows} == {"BTC-USDT-SWAP", "SOL-USDT-SWAP"}

        # 3) Hard stop at +55s stops issuing new requests; undone coins counted missing
        writer.rows.clear()
        mode[0] = "overlap"
        assert await oi.poll_round(now=now) == 1
        assert oi.missing_last_round == 2

        # 4) Active latch skips round and counts skipped_rounds
        live.latch.latched_until = clock[0] + 60.0
        assert await oi.poll_round(now=now) == 0
        assert oi.stats["skipped_rounds"] == 1
    finally:
        await live.close()


async def test_ratio_round_tier_split_cap_950_late_skip_and_db_first_limit(monkeypatch):
    # 2 fast + 6 slow coins -> every slow coin covered once per two 5m marks
    fast_wins = [_win("AAA-USDT-SWAP", tier="fast"), _win("BBB-USDT-SWAP", tier="fast")]
    slow_wins = [_win(f"SLOW{i:02d}-USDT-SWAP", tier="slow") for i in range(6)]
    all_wins = [*fast_wins, *slow_wins]

    # Seed DB watermark for AAA global_account (20 min ago -> 4 points -> limit=6)
    mark0 = T0
    mark1 = T0 + timedelta(minutes=5)
    pool = _RatioPool(
        latest={("AAA-USDT-SWAP", "global_account"): mark0 - timedelta(minutes=20)}
    )

    seen_reqs: list[tuple[str, str, int]] = []
    fail_once = {("BBB-USDT-SWAP", "top_position")}
    omit_current_mark = {"AAA-USDT-SWAP"}

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        metric = (
            "global_account" if "globalLongShortAccountRatio" in url else "top_position"
        )
        sym = qs["symbol"]
        limit = int(qs["limit"])
        seen_reqs.append((sym, metric, limit))
        canon = sym.removesuffix("USDT") + "-USDT-SWAP"
        if (canon, metric) in fail_once:
            fail_once.remove((canon, metric))
            return json_response(500, {"code": -1000}, reason="Server Error")
        ts_ms = (
            int((cur_mark[0] - timedelta(minutes=5)).timestamp() * 1000)
            if canon in omit_current_mark
            else int(cur_mark[0].timestamp() * 1000)
        )
        return json_response(
            200,
            [
                {
                    "symbol": sym,
                    "longShortRatio": "1.2",
                    "longAccount": "0.55",
                    "shortAccount": "0.45",
                    "timestamp": ts_ms,
                }
            ],
        )

    clock = [1000.0]
    cur_mark = [mark0]
    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=100,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    data.exchange.enableRateLimit = False
    writer = _MemWriter()
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        clock[0] += sec

    collector = Ratio5mCollector(
        pool,
        data,
        writer,
        lambda: all_wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_mark[0] + timedelta(seconds=185),
        sleep=fake_sleep,
        concurrency=1,
    )
    try:
        # 1) Late start (> 10s past mark + 185s) skips round
        assert await collector.poll_round(now=mark0 + timedelta(seconds=196)) == 0
        assert collector.stats["skipped_rounds"] == 1
        assert seen_reqs == []

        # 2) Mark 0 round: all fast first, then parity-0 slow; DB limits applied
        await collector.poll_round(now=mark0 + timedelta(seconds=185))
        p0 = (int(mark0.timestamp()) // 300) % 2
        expected_slow_0 = [
            w.binance_symbol
            for w in slow_wins
            if (zlib.crc32(w.symbol.encode()) % 2) == p0
        ]
        # Fast coins came strictly before slow coins
        first_slow_idx = next(
            i for i, (s, _, _) in enumerate(seen_reqs) if s.startswith("SLOW")
        )
        assert all(
            s in ("AAAUSDT", "BBBUSDT") for s, _, _ in seen_reqs[:first_slow_idx]
        )
        assert {s for s, _, _ in seen_reqs if s.startswith("SLOW")} == set(
            expected_slow_0
        )

        # First-request limits: AAA global=6 (DB 20m ago + 2), AAA top=500 (empty DB)
        limits_r0 = {(s, m): lim for s, m, lim in seen_reqs}
        assert limits_r0[("AAAUSDT", "global_account")] == 6
        assert limits_r0[("AAAUSDT", "top_position")] == RATIO_MAX_LIMIT
        assert limits_r0[("BBBUSDT", "top_position")] == RATIO_MAX_LIMIT
        assert collector.failed_last_round == 1
        # Both AAA (missing mark0) and BBB (failed top_position) lacked full mark0
        assert collector.missing_current_mark_last_round == 2

        # 3) Mark 1 round: parity-1 slow covers remaining slow coins; initialized->12,
        # failed BBB top_position still uninitialized->500!
        seen_reqs.clear()
        cur_mark[0] = mark1
        await collector.poll_round(now=mark1 + timedelta(seconds=185))
        slow_1 = {s for s, _, _ in seen_reqs if s.startswith("SLOW")}
        assert set(expected_slow_0).isdisjoint(slow_1)
        assert set(expected_slow_0) | slow_1 == {w.binance_symbol for w in slow_wins}
        limits_r1 = {(s, m): lim for s, m, lim in seen_reqs}
        assert limits_r1[("AAAUSDT", "global_account")] == RATIO_STEADY_LIMIT
        assert limits_r1[("AAAUSDT", "top_position")] == RATIO_STEADY_LIMIT
        assert limits_r1[("BBBUSDT", "global_account")] == RATIO_STEADY_LIMIT
        assert limits_r1[("BBBUSDT", "top_position")] == RATIO_MAX_LIMIT

        # 4) Cap 950 leaves out slow coins and logs a warning
        fake_log = MagicMock()
        monkeypatch.setattr(oi_mod, "log", fake_log)
        many_fast = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(400)]
        # Build 200 slow coins so ~100 match parity -> 400 + ~100 > 475 max coins
        many_slow = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(200)]
        cap_wins = [*many_fast, *many_slow]
        cap_collector = Ratio5mCollector(
            pool,
            data,
            writer,
            lambda: cap_wins,
            clock=lambda: clock[0],
            wall_clock=lambda: mark0 + timedelta(seconds=185),
            sleep=fake_sleep,
            concurrency=4,
        )
        seen_reqs.clear()
        cur_mark[0] = mark0
        await cap_collector.poll_round(now=mark0 + timedelta(seconds=185))
        assert cap_collector.requests_last_round == RATIO_MAX_REQUESTS
        assert cap_collector.left_out_last_round > 0
        fake_log.warning.assert_any_call(
            "binance_ratio_round_capped",
            mark=mark0.isoformat(),
            cap=RATIO_MAX_REQUESTS,
            left_out=cap_collector.left_out_last_round,
        )

        # 5) Backpressure wait hitting hard stop leaves coin uninitialized; latch skips
        bp_writer = _MemWriter(max_depth=10, qsize=6)
        bp_collector = Ratio5mCollector(
            pool,
            data,
            bp_writer,
            lambda: [_win("NEW-USDT-SWAP", tier="fast")],
            clock=lambda: clock[0],
            wall_clock=lambda: mark0 + timedelta(seconds=289),
            sleep=fake_sleep,
            concurrency=1,
        )
        seen_reqs.clear()
        # Start at mark0 + 190s (within 10s), clock jumps past hard stop in sleep
        bp_sleeps: list[float] = []

        async def _bp_sleep(sec: float) -> None:
            bp_sleeps.append(sec)
            clock[0] += 120.0

        bp_collector._sleep = _bp_sleep
        assert await bp_collector.poll_round(now=mark0 + timedelta(seconds=190)) == 0
        assert bp_sleeps != []
        assert bp_collector.stats["queue_waits"] >= 1
        assert ("NEW-USDT-SWAP", "global_account") not in bp_collector._initialized

        data.latch.latched_until = clock[0] + 60.0
        assert await bp_collector.poll_round(now=mark0 + timedelta(seconds=185)) == 0
        assert bp_collector.stats["skipped_rounds"] == 1
    finally:
        await data.close()


async def test_oi_and_ratio_loops_cancelled_cleanly_by_stop():
    from tests.test_bn_main import (
        _fake_writers,
        _FakeFeedManager,
        _FakePool,
        _FakeRedisClient,
    )

    redis = _FakeRedisClient()
    pool = _FakePool(
        [
            {
                "symbol": "BTC-USDT-SWAP",
                "binance_symbol": "BTCUSDT",
                "onboard_at": T0 - timedelta(days=10),
                "first_seen_at": T0 - timedelta(days=10),
                "ratio_tier": "fast",
            }
        ]
    )
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=0, latched_until=0.0)
    stop_event = asyncio.Event()
    oi_entered = asyncio.Event()
    ratio_entered = asyncio.Event()

    async def fake_sleep(sec: float) -> None:
        task_name = asyncio.current_task().get_name()
        if task_name == "binance-oi":
            assert sec == pytest.approx(20.0)
            oi_entered.set()
        elif task_name == "binance-ratios":
            assert sec == pytest.approx(185.0)
            ratio_entered.set()
        if oi_entered.is_set() and ratio_entered.is_set():
            stop_event.set()
        await asyncio.sleep(10)

    async def ok_discovery(*args: Any, **kwargs: Any):
        return SimpleNamespace(active_count=1)

    writers = _fake_writers()
    collector = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        data_client=client,
        writers=writers,
        feed_manager=_FakeFeedManager(),
        discovery_fn=ok_discovery,
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )
    await asyncio.wait_for(collector.run(stop_event), timeout=2.0)
    assert oi_entered.is_set()
    assert ratio_entered.is_set()
    assert all(w.signalled for w in writers.values())


async def test_ratio_deadline_anchored_before_load_latest_and_rechecks():
    assert RATIO_HARD_STOP_SECONDS == 280.0
    wins = [_win("AAA-USDT-SWAP", tier="fast"), _win("BBB-USDT-SWAP", tier="fast")]
    clock = [1000.0]
    load_delay = [15.0]
    trip_latch_in_load = [False]
    reqs: list[str] = []

    class _SlowLatestPool:
        @asynccontextmanager
        async def acquire(self):
            class _Conn:
                async def fetch(self, sql: str, *args: Any):
                    clock[0] += load_delay[0]
                    if trip_latch_in_load[0]:
                        data.latch.latched_until = clock[0] + 60.0
                    return []

            yield _Conn()

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        reqs.append(sym)
        # Advance clock by 91s on first request: with 5s _load_latest and 280s stop
        # anchored at t0 (95s total), t0 + 96s >= deadline so remaining calls stop!
        clock[0] += 91.0
        return json_response(200, [])

    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=100,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    data.exchange.enableRateLimit = False
    writer = _MemWriter()
    mark0 = T0
    try:
        # 1) 15s _load_latest makes post-query lateness 15s > 10s -> skipped
        c1 = Ratio5mCollector(
            _SlowLatestPool(),
            data,
            writer,
            lambda: wins,
            clock=lambda: clock[0],
            wall_clock=lambda: mark0 + timedelta(seconds=185),
            concurrency=1,
        )
        assert await c1.poll_round(now=mark0 + timedelta(seconds=185)) == 0
        assert c1.stats["skipped_rounds"] == 1
        assert c1.left_out_last_round == 2
        assert reqs == []

        # 2) Latch tripped during _load_latest -> skipped after _load_latest
        load_delay[0] = 2.0
        trip_latch_in_load[0] = True
        c2 = Ratio5mCollector(
            _SlowLatestPool(),
            data,
            writer,
            lambda: wins,
            clock=lambda: clock[0],
            wall_clock=lambda: mark0 + timedelta(seconds=185),
            concurrency=1,
        )
        assert await c2.poll_round(now=mark0 + timedelta(seconds=185)) == 0
        assert c2.stats["skipped_rounds"] == 1
        assert reqs == []

        # 3) 5s _load_latest runs, but deadline stays anchored to t0 (95s, not 100s)
        data.latch.latched_until = 0.0
        trip_latch_in_load[0] = False
        load_delay[0] = 5.0
        c3 = Ratio5mCollector(
            _SlowLatestPool(),
            data,
            writer,
            lambda: wins,
            clock=lambda: clock[0],
            wall_clock=lambda: mark0 + timedelta(seconds=185),
            concurrency=1,
        )
        await c3.poll_round(now=mark0 + timedelta(seconds=185))
        # First req ran at t0+5s and pushed clock to t0+96s >= deadline (t0+95s)
        assert len(reqs) == 1
        assert c3.left_out_last_round == 1  # BBB never polled
    finally:
        await data.close()


async def test_skipped_and_aborted_rounds_reset_counters_and_count_unpolled():
    wins = [_win("AAA-USDT-SWAP", tier="fast"), _win("BBB-USDT-SWAP", tier="fast")]
    clock = [1000.0]
    oi_now = T0 + timedelta(seconds=20)
    ratio_now = T0 + timedelta(seconds=185)
    abort_after_first = [False]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        if "openInterest" in url:
            return json_response(
                200,
                {
                    "symbol": sym,
                    "openInterest": "50",
                    "time": int(oi_now.timestamp() * 1000) - 5_000,
                },
            )
        if abort_after_first[0]:
            clock[0] += 100.0
        return json_response(
            200,
            [
                {
                    "symbol": sym,
                    "longShortRatio": "1.1",
                    "longAccount": "0.52",
                    "shortAccount": "0.48",
                    "timestamp": T0_MS,
                }
            ],
        )

    live, backfill, data, book = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    live.exchange.enableRateLimit = False
    data.exchange.enableRateLimit = False
    oi_writer, r_writer = _MemWriter(), _MemWriter()
    oi = OpenInterestCollector(
        live,
        oi_writer,
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: oi_now,
        concurrency=1,
    )
    rc = Ratio5mCollector(
        _RatioPool(),
        data,
        r_writer,
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: ratio_now,
        concurrency=1,
    )
    try:
        # Healthy OI round followed by latch-skipped OI round resets counters
        assert await oi.poll_round(now=oi_now) == 2
        assert oi.missing_last_round == 0
        assert oi.value_age_seconds["max"] == 5.0
        live.latch.latched_until = clock[0] + 60.0
        assert await oi.poll_round(now=oi_now) == 0
        assert oi.missing_last_round == 2
        assert oi.value_age_seconds == {"p50": None, "p95": None, "max": None}

        # Healthy ratio round -> aborted round counts unpolled -> skipped resets all
        live.latch.latched_until = 0.0
        await rc.poll_round(now=ratio_now)
        assert rc.requests_last_round == 4
        assert rc.left_out_last_round == 0
        assert rc.missing_current_mark_last_round == 0

        abort_after_first[0] = True
        await rc.poll_round(now=ratio_now)
        assert rc.requests_last_round == 1
        assert rc.left_out_last_round == 1  # BBB unpolled
        assert rc.missing_current_mark_last_round == 1  # AAA missing top_position

        # Skipped ratio round resets requests/failed/missing_mark and sets left_out
        assert await rc.poll_round(now=T0 + timedelta(seconds=200)) == 0
        assert rc.requests_last_round == 0
        assert rc.failed_last_round == 0
        assert rc.left_out_last_round == 2
        assert rc.missing_current_mark_last_round == 0
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book.close()


async def test_unexpected_exception_counts_failure_logs_once_and_finishes_siblings(
    monkeypatch,
):
    wins = [
        _win("BAD1-USDT-SWAP", tier="fast"),
        _win("BAD2-USDT-SWAP", tier="fast"),
        _win("GOOD-USDT-SWAP", tier="fast"),
    ]
    oi_now = T0 + timedelta(seconds=20)
    ratio_now = T0 + timedelta(seconds=185)

    class _ExplodingWriter(_MemWriter):
        async def write(self, row: Any) -> None:
            if row.symbol.startswith("BAD"):
                raise RuntimeError(f"unexpected bug on {row.symbol}")
            await super().write(row)

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        if "openInterest" in url:
            return json_response(
                200,
                {
                    "symbol": sym,
                    "openInterest": "10",
                    "time": int(oi_now.timestamp() * 1000) - 1000,
                },
            )
        return json_response(
            200,
            [
                {
                    "symbol": sym,
                    "longShortRatio": "1.1",
                    "longAccount": "0.52",
                    "shortAccount": "0.48",
                    "timestamp": T0_MS,
                }
            ],
        )

    fake_log = MagicMock()
    monkeypatch.setattr(oi_mod, "log", fake_log)
    live, backfill, data, book = make_rest_clients(
        "https://fapi.binance.com", session=FakeHttpSession(handler)
    )
    live.exchange.enableRateLimit = False
    data.exchange.enableRateLimit = False
    oi_w, r_w = _ExplodingWriter(), _ExplodingWriter()
    oi = OpenInterestCollector(
        live, oi_w, lambda: wins, wall_clock=lambda: oi_now, concurrency=3
    )
    rc = Ratio5mCollector(
        _RatioPool(),
        data,
        r_w,
        lambda: wins,
        wall_clock=lambda: ratio_now,
        concurrency=3,
    )
    try:
        # OI: 2 unexpected errors logged ONCE; GOOD sibling still completes
        assert await oi.poll_round(now=oi_now) == 1
        assert oi.stats["failures"] == 2
        assert oi.missing_last_round == 2
        assert [r.symbol for r in oi_w.rows] == ["GOOD-USDT-SWAP"]
        oi_warns = [
            c
            for c in fake_log.warning.call_args_list
            if c.args == ("binance_oi_unexpected_error",)
        ]
        assert len(oi_warns) == 1

        # Ratios: 4 unexpected errors (2 coins x 2 metrics) logged ONCE; GOOD completes
        assert await rc.poll_round(now=ratio_now) == 2
        assert rc.failed_last_round == 4
        assert {r.symbol for r in r_w.rows} == {"GOOD-USDT-SWAP"}
        assert ("BAD1-USDT-SWAP", "global_account") not in rc._initialized
        assert ("GOOD-USDT-SWAP", "global_account") in rc._initialized
        ratio_warns = [
            c
            for c in fake_log.warning.call_args_list
            if c.args == ("binance_ratio_unexpected_error",)
        ]
        assert len(ratio_warns) == 1
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book.close()


async def test_ratio_load_latest_bounds_lateral_query_and_preserves_limit():
    mark0 = T0
    expected_since = mark0 - timedelta(minutes=5 * RATIO_MAX_LIMIT)
    pool = _RatioPool(
        latest={
            ("RECENT-USDT-SWAP", "global_account"): mark0 - timedelta(minutes=20),
            # Strictly older than mark - 5m * 500 -> excluded by time >= $3,
            # which produces the exact same RATIO_MAX_LIMIT (500) cap as NULL.
            ("STALE-USDT-SWAP", "global_account"): expected_since
            - timedelta(minutes=5),
        }
    )
    wins = [
        _win("RECENT-USDT-SWAP", tier="fast"),
        _win("STALE-USDT-SWAP", tier="fast"),
    ]
    seen_limits: dict[tuple[str, str], int] = {}

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        metric = (
            "global_account" if "globalLongShortAccountRatio" in url else "top_position"
        )
        seen_limits[(qs["symbol"], metric)] = int(qs["limit"])
        return json_response(200, [])

    ratio_now = mark0 + timedelta(seconds=185)
    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=100,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
    )
    data.exchange.enableRateLimit = False
    rc = Ratio5mCollector(
        pool,
        data,
        _MemWriter(),
        lambda: wins,
        wall_clock=lambda: ratio_now,
        concurrency=1,
    )
    try:
        await rc.poll_round(now=ratio_now)
        assert len(pool.queries) == 1
        sql, args = pool.queries[0]
        assert "AND time >= $3" in sql
        assert args[0] == ["RECENT-USDT-SWAP", "STALE-USDT-SWAP"]
        assert args[2] == expected_since
        assert seen_limits[("RECENTUSDT", "global_account")] == 6
        assert seen_limits[("STALEUSDT", "global_account")] == RATIO_MAX_LIMIT
        assert seen_limits[("STALEUSDT", "top_position")] == RATIO_MAX_LIMIT

        # Direct _load_latest caller without `since` still passes a bounded cutoff
        await rc._load_latest(["EXTRA-USDT-SWAP"])
        assert len(pool.queries) == 2
        direct_sql, direct_args = pool.queries[1]
        assert "AND time >= $3" in direct_sql
        assert direct_args[0] == ["EXTRA-USDT-SWAP"]
        assert direct_args[2] == ratio_now - timedelta(minutes=5 * RATIO_MAX_LIMIT)
    finally:
        await data.close()

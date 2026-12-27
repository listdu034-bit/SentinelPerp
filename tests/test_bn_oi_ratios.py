"""Unit tests for Step S3 Binance 1m open interest and 5m long/short ratios."""

from __future__ import annotations

import asyncio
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
    RATIO_METRICS,
    OpenInterestRow,
    Ratio5mRow,
    parse_open_interest,
    parse_ratio_5m,
)
from backend.binance.main import BinanceCollector
from backend.binance.oi_ratios import (
    FAST_CADENCE,
    HOT_LANE_LIMIT,
    HOT_LANE_REFRESH_SECONDS,
    LAST_POLL_SEED_LOOKBACK,
    RATIO_CONCURRENCY,
    RATIO_HARD_STOP_SECONDS,
    RATIO_MAX_LIMIT,
    RATIO_MAX_REQUESTS,
    RATIO_STEADY_LIMIT,
    SLOW_CADENCE,
    OpenInterestCollector,
    Ratio5mCollector,
    floor_5m,
    plan_ratio_slot,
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
    def __init__(
        self,
        latest: dict[tuple[str, str], datetime] | None = None,
        hot_symbols: list[str] | None = None,
        last_receipts: dict[str, datetime] | None = None,
    ):
        self.latest = dict(latest or {})
        self.hot_symbols = list(hot_symbols or [])
        self.last_receipts = dict(last_receipts or {})
        self.queries: list[tuple[str, tuple[Any, ...]]] = []

    @asynccontextmanager
    async def acquire(self):
        pool = self

        class _Conn:
            async def fetch(self, sql: str, *args: Any):
                pool.queries.append((sql, args))
                if "bn.shadow_signal_events" in sql:
                    return [{"symbol": sym} for sym in pool.hot_symbols]
                if "max(receipt_timestamp)" in sql:
                    (since,) = args
                    return [
                        {"symbol": sym, "last_receipt": ts}
                        for sym, ts in sorted(pool.last_receipts.items())
                        if ts >= since
                    ]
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

        outcomes.append(json_response(200, []))
        assert await data.top_long_short_account_ratio("BTCUSDT", limit=12) == []
        assert "/futures/data/topLongShortAccountRatio" in calls[-1]
        assert "period=5m" in calls[-1] and "limit=12" in calls[-1]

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


async def test_ratio_round_tier_split_cap_900_late_skip_and_db_first_limit(monkeypatch):
    assert RATIO_METRICS == ("global_account", "top_position", "top_account")
    assert RATIO_MAX_REQUESTS == 900
    assert RATIO_CONCURRENCY == 8
    assert RATIO_STEADY_LIMIT == 12

    # 2 hot/fast coins + 2 base fast + 8 slow coins
    hot_wins = [_win("AAA-USDT-SWAP", tier="fast"), _win("BBB-USDT-SWAP", tier="fast")]
    base_fast = [_win("CCC-USDT-SWAP", tier="fast"), _win("DDD-USDT-SWAP", tier="fast")]
    slow_wins = [_win(f"SLOW{i:02d}-USDT-SWAP", tier="slow") for i in range(8)]
    all_wins = [*hot_wins, *base_fast, *slow_wins]

    # Seed DB watermark for AAA global_account (20 min ago -> 4 points -> limit=6)
    mark0 = T0
    pool = _RatioPool(
        latest={("AAA-USDT-SWAP", "global_account"): mark0 - timedelta(minutes=20)},
        hot_symbols=["AAA-USDT-SWAP", "BBB-USDT-SWAP"],
    )

    seen_reqs: list[tuple[str, str, int]] = []
    fail_once = {("BBB-USDT-SWAP", "top_position")}
    omit_current_mark = {"AAA-USDT-SWAP"}

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        if "globalLongShortAccountRatio" in url:
            metric = "global_account"
        elif "topLongShortPositionRatio" in url:
            metric = "top_position"
        elif "topLongShortAccountRatio" in url:
            metric = "top_account"
        else:
            raise AssertionError(f"Unexpected ratio url: {url}")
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

        # 2) Mark 0 round: hot first (deduped from base), then due-by-age base fast
        # (ceil(n/2)+ceil(0.05n)) and slow (ceil(n/4)+ceil(0.05n)), all 3 metrics each.
        await collector.poll_round(now=mark0 + timedelta(seconds=185))
        expected_slow_0 = [
            w.binance_symbol for w in sorted(slow_wins, key=lambda w: w.symbol)[:3]
        ]
        assert len(expected_slow_0) == 3
        # Hot coins came strictly before slow coins, and each polled 3 metrics
        first_slow_idx = next(
            i for i, (s, _, _) in enumerate(seen_reqs) if s.startswith("SLOW")
        )
        assert seen_reqs[:6] == [
            ("AAAUSDT", "global_account", 6),
            ("AAAUSDT", "top_position", RATIO_MAX_LIMIT),
            ("AAAUSDT", "top_account", RATIO_MAX_LIMIT),
            ("BBBUSDT", "global_account", RATIO_MAX_LIMIT),
            ("BBBUSDT", "top_position", RATIO_MAX_LIMIT),
            ("BBBUSDT", "top_account", RATIO_MAX_LIMIT),
        ]
        assert first_slow_idx >= 6
        assert {s for s, _, _ in seen_reqs if s.startswith("SLOW")} == set(
            expected_slow_0
        )

        assert collector.failed_last_round == 1
        assert collector.hot_last_round == 2
        assert collector.capped_last_round == 0
        # Both AAA (missing mark0) and BBB (failed top_position) lacked full mark0
        assert collector.missing_current_mark_last_round == 2

        # 3) Over 4 consecutive slots, all 8 slow coins covered (<=3 per slot with 5%
        # slack); initialized pairs use RATIO_STEADY_LIMIT (12), failed BBB -> 500
        seen_slow_slots = [set(expected_slow_0)]
        for step in range(1, 4):
            seen_reqs.clear()
            cur_mark[0] = mark0 + timedelta(minutes=5 * step)
            clock[0] += 300.0
            await collector.poll_round(now=cur_mark[0] + timedelta(seconds=185))
            slot_slow = {s for s, _, _ in seen_reqs if s.startswith("SLOW")}
            assert len(slot_slow) <= 3
            seen_slow_slots.append(slot_slow)
            if step == 1:
                limits_r1 = {(s, m): lim for s, m, lim in seen_reqs}
                assert limits_r1[("AAAUSDT", "global_account")] == RATIO_STEADY_LIMIT
                assert limits_r1[("AAAUSDT", "top_position")] == RATIO_STEADY_LIMIT
                assert limits_r1[("AAAUSDT", "top_account")] == RATIO_STEADY_LIMIT
                assert limits_r1[("BBBUSDT", "global_account")] == RATIO_STEADY_LIMIT
                assert limits_r1[("BBBUSDT", "top_position")] == RATIO_MAX_LIMIT
                assert limits_r1[("BBBUSDT", "top_account")] == RATIO_STEADY_LIMIT
        assert set().union(*seen_slow_slots) == {w.binance_symbol for w in slow_wins}
        assert sum(len(s) for s in seen_slow_slots) == len(slow_wins)

        # 4) Cap 900 leaves out lowest-priority base coins and logs a warning
        fake_log = MagicMock()
        monkeypatch.setattr(oi_mod, "log", fake_log)
        # 50 hot + 600 base fast (~300 due) + 200 slow (50 due) > 300 coin cap (900 req)
        many_fast = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(600)]
        many_slow = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(200)]
        cap_wins = [*many_fast, *many_slow]
        hot_50 = [f"F{i:03d}-USDT-SWAP" for i in range(50)]
        cap_collector = Ratio5mCollector(
            _RatioPool(hot_symbols=hot_50),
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
        assert cap_collector.planned_last_round == RATIO_MAX_REQUESTS
        assert cap_collector.requests_last_round == RATIO_MAX_REQUESTS
        assert cap_collector.hot_last_round == 50
        assert cap_collector.left_out_last_round > 0
        assert (
            cap_collector.capped_last_round
            == cap_collector.left_out_last_round * len(RATIO_METRICS)
        )
        fake_log.warning.assert_any_call(
            "binance_ratio_round_capped",
            mark=mark0.isoformat(),
            cap=RATIO_MAX_REQUESTS,
            left_out=cap_collector.left_out_last_round,
            capped_requests=cap_collector.capped_last_round,
        )

        # 5) Backpressure wait hitting hard stop leaves coin uninitialized; latch skips
        bp_writer = _MemWriter(max_depth=10, qsize=6)
        bp_collector = Ratio5mCollector(
            _RatioPool(hot_symbols=["NEW-USDT-SWAP"]),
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


def test_plan_ratio_slot_round_robin_even_split_dedupe_and_cap_900():
    fast = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(101)]
    slow = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(43)]
    windows = [*fast, *slow]

    # 1) Base fast covers every coin across 2 consecutive 5m slots (10m cadence)
    f_slots = []
    polled_f: dict[str, datetime] = {}
    fast_cap = (len(fast) + 1) // 2 + (len(fast) + 19) // 20
    for k in range(2):
        m = T0 + timedelta(minutes=5 * k)
        p = plan_ratio_slot(windows, mark=m, last_polled=polled_f)
        f_slots.append([w.symbol for w in p.fast])
        for w in p.selected:
            polled_f[w.symbol] = m
    assert len(f_slots[0]) == fast_cap
    assert set(f_slots[0]).isdisjoint(f_slots[1])
    assert set(f_slots[0]) | set(f_slots[1]) == {w.symbol for w in fast}

    # 2) Base slow covers every coin across 4 consecutive 5m slots (20m cadence)
    s_slots = []
    polled_s: dict[str, datetime] = {}
    slow_cap = (len(slow) + 3) // 4 + (len(slow) + 19) // 20
    for k in range(4):
        m = T0 + timedelta(minutes=5 * k)
        p = plan_ratio_slot(windows, mark=m, last_polled=polled_s)
        s_slots.append([w.symbol for w in p.slow])
        for w in p.selected:
            polled_s[w.symbol] = m
    counts = [len(s) for s in s_slots]
    assert max(counts) <= slow_cap
    assert sum(counts) == len(slow)
    assert set().union(*s_slots) == {w.symbol for w in slow}

    # 3) Hot lane <= 50 deduplicates hot ∩ base without shifting due base coins
    hot_syms = [
        "F000-USDT-SWAP",
        "F001-USDT-SWAP",
        "S000-USDT-SWAP",
        "F000-USDT-SWAP",  # duplicate ignored
        "UNKNOWN-USDT-SWAP",  # unknown ignored
    ]
    # Seed steady-state marks: even fast due at T0, odd fast polled 5m ago
    steady_polled = {
        w.symbol: T0 - timedelta(minutes=10 if idx % 2 == 0 else 5)
        for idx, w in enumerate(fast)
    }
    steady_polled.update(
        {
            w.symbol: T0 - timedelta(minutes=20 if idx % 4 == 0 else 5 * (idx % 4))
            for idx, w in enumerate(slow)
        }
    )
    base_only = plan_ratio_slot(windows, mark=T0, last_polled=steady_polled)
    with_hot = plan_ratio_slot(
        windows, mark=T0, hot_symbols=hot_syms, last_polled=steady_polled
    )
    assert [w.symbol for w in with_hot.hot] == [
        "F000-USDT-SWAP",
        "F001-USDT-SWAP",
        "S000-USDT-SWAP",
    ]
    selected_syms = [w.symbol for w in with_hot.selected]
    assert len(selected_syms) == len(set(selected_syms))  # zero duplicates
    assert [w.symbol for w in with_hot.fast] == [
        w.symbol for w in base_only.fast if w.symbol not in set(hot_syms)
    ]
    assert [w.symbol for w in with_hot.slow] == [
        w.symbol for w in base_only.slow if w.symbol not in set(hot_syms)
    ]

    # Hot lane capped at HOT_LANE_LIMIT (50) even when 80 symbols supplied
    too_many_hot = [f"F{i:03d}-USDT-SWAP" for i in range(80)]
    hot_capped = plan_ratio_slot(windows, mark=T0, hot_symbols=too_many_hot)
    assert len(hot_capped.hot) == HOT_LANE_LIMIT

    # 4) Hard budget cap 900 drops lowest-priority slow coins first & defers to next
    big_fast = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(480)]
    big_slow = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(200)]
    big_wins = [*big_fast, *big_slow]
    hot_50 = [f"F{i:03d}-USDT-SWAP" for i in range(50)]
    p0 = plan_ratio_slot(big_wins, mark=T0, hot_symbols=hot_50)
    assert p0.planned_requests <= RATIO_MAX_REQUESTS
    assert p0.planned_requests == 900
    assert len(p0.hot) == 50
    assert p0.capped_coins > 0
    assert p0.capped_requests == p0.capped_coins * len(RATIO_METRICS)
    # Slow coins are dropped before fast coins
    assert all(s.startswith("S") for s in p0.deferred_next[: len(p0.deferred_next)])

    # Next slot prioritizes deferred coins ahead of newly due slow coins, never > 900
    p1 = plan_ratio_slot(
        big_wins,
        mark=T0 + timedelta(minutes=5),
        hot_symbols=hot_50,
        deferred_symbols=p0.deferred_next,
    )
    assert p1.planned_requests <= RATIO_MAX_REQUESTS
    assert p0.deferred_next[0] in {w.symbol for w in p1.selected}


async def test_ratio_hot_lane_cache_and_status_summary():
    from tests.test_bn_main import (
        _fake_writers,
        _FakeFeedManager,
        _FakePool,
        _FakeRedisClient,
    )

    clock = [1000.0]
    hot_pool = _RatioPool(hot_symbols=["AAA-USDT-SWAP"])
    wins = [_win("AAA-USDT-SWAP", tier="fast"), _win("BBB-USDT-SWAP", tier="slow")]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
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

    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=100,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    data.exchange.enableRateLimit = False
    rc = Ratio5mCollector(
        hot_pool,
        data,
        _MemWriter(),
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: T0 + timedelta(seconds=185),
        concurrency=2,
    )
    try:
        # First round queries hot lane once
        await rc.poll_round(now=T0 + timedelta(seconds=185))
        hot_queries = [q for q in hot_pool.queries if "bn.shadow_signal_events" in q[0]]
        assert len(hot_queries) == 1
        assert rc.hot_last_round == 1
        assert rc.capped_last_round == 0
        assert rc.planned_last_round == rc.requests_last_round

        # Within 5m cache TTL -> hot query is NOT re-run
        clock[0] += HOT_LANE_REFRESH_SECONDS - 10.0
        await rc.poll_round(now=T0 + timedelta(seconds=185))
        hot_queries = [q for q in hot_pool.queries if "bn.shadow_signal_events" in q[0]]
        assert len(hot_queries) == 1

        # After 5m cache TTL -> hot query refreshes
        clock[0] += 15.0
        hot_pool.hot_symbols = ["AAA-USDT-SWAP", "BBB-USDT-SWAP"]
        await rc.poll_round(now=T0 + timedelta(seconds=185))
        hot_queries = [q for q in hot_pool.queries if "bn.shadow_signal_events" in q[0]]
        assert len(hot_queries) == 2
        assert rc.hot_last_round == 2
        assert rc.planned_last_round == 6
        assert rc.requests_last_round == 6

        # Status + binance_status summary expose requests/planned/hot/capped
        client = SimpleNamespace(used_weight_1m=0, latched_until=0.0)
        collector = BinanceCollector(
            Settings(_env_file=None),
            _FakePool([]),
            _FakeRedisClient(),
            client,
            client,
            None,
            data_client=data,
            writers=_fake_writers(),
            feed_manager=_FakeFeedManager(),
            ratio_collector=rc,
            wall_clock=lambda: T0,
        )
        status = collector.build_status()
        ds_ratios = status["datasets"]["ratios"]
        assert ds_ratios["requests_last_round"] == 6
        assert ds_ratios["planned_last_round"] == 6
        assert ds_ratios["hot_last_round"] == 2
        assert ds_ratios["capped_last_round"] == 0
        summary = collector.build_status_summary(status)
        s_ratios = summary["datasets"]["ratios"]
        assert s_ratios["requests"] == 6
        assert s_ratios["planned"] == 6
        assert s_ratios["hot"] == 2
        assert s_ratios["capped"] == 0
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
            hot_symbols_provider=lambda: ("AAA-USDT-SWAP", "BBB-USDT-SWAP"),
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
            hot_symbols_provider=lambda: ("AAA-USDT-SWAP", "BBB-USDT-SWAP"),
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
            hot_symbols_provider=lambda: ("AAA-USDT-SWAP", "BBB-USDT-SWAP"),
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
        _RatioPool(hot_symbols=["AAA-USDT-SWAP", "BBB-USDT-SWAP"]),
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
        assert rc.requests_last_round == 6
        assert rc.left_out_last_round == 0
        assert rc.missing_current_mark_last_round == 0

        abort_after_first[0] = True
        await rc.poll_round(now=ratio_now)
        assert rc.requests_last_round == 1
        assert rc.left_out_last_round == 1  # BBB unpolled
        assert rc.missing_current_mark_last_round == 1  # AAA missing other metrics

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
        _RatioPool(hot_symbols=["BAD1-USDT-SWAP", "BAD2-USDT-SWAP", "GOOD-USDT-SWAP"]),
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

        # Ratios: 6 unexpected errors (2 coins x 3 metrics) logged ONCE; GOOD completes
        assert await rc.poll_round(now=ratio_now) == 3
        assert rc.failed_last_round == 6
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
        },
        hot_symbols=["RECENT-USDT-SWAP", "STALE-USDT-SWAP"],
    )
    wins = [
        _win("RECENT-USDT-SWAP", tier="fast"),
        _win("STALE-USDT-SWAP", tier="fast"),
    ]
    seen_limits: dict[tuple[str, str], int] = {}

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        if "globalLongShortAccountRatio" in url:
            metric = "global_account"
        elif "topLongShortPositionRatio" in url:
            metric = "top_position"
        else:
            metric = "top_account"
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
        seed_queries = [q for q in pool.queries if "max(receipt_timestamp)" in q[0]]
        assert len(seed_queries) == 1
        assert seed_queries[0][1] == (mark0 - LAST_POLL_SEED_LOOKBACK,)
        latest_queries = [q for q in pool.queries if "LATERAL" in q[0]]
        assert len(latest_queries) == 1
        sql, args = latest_queries[0]
        assert "AND time >= $3" in sql
        assert args[0] == ["RECENT-USDT-SWAP", "STALE-USDT-SWAP"]
        assert args[2] == expected_since
        assert seen_limits[("RECENTUSDT", "global_account")] == 6
        assert seen_limits[("STALEUSDT", "global_account")] == RATIO_MAX_LIMIT
        assert seen_limits[("STALEUSDT", "top_position")] == RATIO_MAX_LIMIT
        assert seen_limits[("STALEUSDT", "top_account")] == RATIO_MAX_LIMIT

        # Direct _load_latest caller without `since` still passes a bounded cutoff
        await rc._load_latest(["EXTRA-USDT-SWAP"])
        latest_queries = [q for q in pool.queries if "LATERAL" in q[0]]
        assert len(latest_queries) == 2
        direct_sql, direct_args = latest_queries[1]
        assert "AND time >= $3" in direct_sql
        assert direct_args[0] == ["EXTRA-USDT-SWAP"]
        assert direct_args[2] == ratio_now - timedelta(minutes=5 * RATIO_MAX_LIMIT)
    finally:
        await data.close()


def test_plan_ratio_slot_full_coverage_372_fast_140_slow_realistic_marks():
    """Over 4 consecutive slots (+185s marks), every slow >=1x and every fast >=2x."""
    fast = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(372)]
    slow = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(140)]
    windows = [*fast, *slow]
    base_mark = datetime(2026, 12, 27, 9, 55, 0, tzinfo=timezone.utc)

    hot_scenarios: list[tuple[str, list[list[str]]]] = [
        ("no_hot", [[], [], [], []]),
        (
            "static_hot_50",
            [
                [
                    *[f"F{i:03d}-USDT-SWAP" for i in range(45)],
                    *[f"S{i:03d}-USDT-SWAP" for i in range(5)],
                ]
            ]
            * 4,
        ),
        (
            "shifting_hot_50",
            [
                [
                    *[f"F{(i + 11 * k) % 372:03d}-USDT-SWAP" for i in range(45)],
                    *[f"S{(i + 7 * k) % 140:03d}-USDT-SWAP" for i in range(5)],
                ]
                for k in range(8)
            ],
        ),
    ]

    for label, hot_per_slot in hot_scenarios:
        counts: Counter[str] = Counter()
        deferred: tuple[str, ...] = ()
        last_polled: dict[str, datetime] = {}
        max_fast_gap = timedelta(0)
        max_slow_gap = timedelta(0)
        slots = len(hot_per_slot)
        for k in range(slots):
            # Realistic wake time: mark + 185s offset passed through floor_5m
            wake = base_mark + timedelta(minutes=5 * k, seconds=185)
            mark = floor_5m(wake)
            plan = plan_ratio_slot(
                windows,
                mark=mark,
                hot_symbols=hot_per_slot[k],
                deferred_symbols=deferred,
                last_polled=last_polled,
            )
            deferred = plan.deferred_next
            assert plan.planned_requests <= RATIO_MAX_REQUESTS, label
            assert plan.capped_requests == 0, label
            sel_syms = [w.symbol for w in plan.selected]
            assert len(sel_syms) == len(set(sel_syms)), label
            for w in plan.selected:
                if w.symbol in last_polled:
                    gap = mark - last_polled[w.symbol]
                    if w.ratio_tier == "fast":
                        max_fast_gap = max(max_fast_gap, gap)
                    else:
                        max_slow_gap = max(max_slow_gap, gap)
                counts[w.symbol] += 1
                last_polled[w.symbol] = mark
            for h in hot_per_slot[k]:
                assert h in sel_syms, (label, k, h)

        assert max_fast_gap <= FAST_CADENCE + timedelta(minutes=5), (
            label,
            max_fast_gap,
        )
        assert max_slow_gap <= SLOW_CADENCE + timedelta(minutes=5), (
            label,
            max_slow_gap,
        )
        if label != "shifting_hot_50":
            missed_fast = [w.symbol for w in fast if counts[w.symbol] < 2]
            missed_slow = [w.symbol for w in slow if counts[w.symbol] < 1]
            assert missed_fast == [], (label, len(missed_fast))
            assert missed_slow == [], (label, len(missed_slow))
        else:
            # Shifting hot moves 11 fast + 5 slow/slot; every coin stays <= cadence+5m
            missed_fast = [w.symbol for w in fast if counts[w.symbol] < 3]
            missed_slow = [w.symbol for w in slow if counts[w.symbol] < 1]
            assert missed_fast == [], (label, len(missed_fast))
            assert missed_slow == [], (label, len(missed_slow))
            end_mark = floor_5m(
                base_mark + timedelta(minutes=5 * (slots - 1), seconds=185)
            )
            for w in windows:
                cad = FAST_CADENCE if w.ratio_tier == "fast" else SLOW_CADENCE
                assert (end_mark - last_polled[w.symbol]) <= cad + timedelta(minutes=5)


async def test_deadline_truncated_slow_tail_deferred_and_polled_next_slot(monkeypatch):
    """Slow-lane coins cut off by the 280s deadline must run immediately next slot."""
    # Default data_rate_limit_ms=50 gives 20 req/s ceiling (fits 900 req in 95s)
    live, backfill, default_data, book = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(lambda m, u, kw: json_response(200, [])),
    )
    try:
        assert default_data.exchange.rateLimit == 50
    finally:
        await live.close()
        await backfill.close()
        await default_data.close()
        await book.close()

    tail_names = [
        "IOST",
        "LAYER",
        "MASK",
        "MERL",
        "NAORIS",
        "NXPC",
        "OPEN",
        "PUNDIX",
        "RIF",
        "RSR",
        "SKR",
        "SPELL",
        "STBL",
        "TAG",
        "TRIA",
        "UB",
        "WAXP",
        "XPIN",
    ]
    # Build 140 slow coins where 17 head (A00..A16) + 18 IOST..XPIN tail are due
    # at mark0 (last polled 20m ago) while the other 105 slow coins were polled
    # 5m/10m/15m ago.
    due_head = [_win(f"A{i:02d}-USDT-SWAP", tier="slow") for i in range(17)]
    due_tail = [_win(f"{name}-USDT-SWAP", tier="slow") for name in tail_names]
    fresh_slow = [_win(f"Z{i:03d}-USDT-SWAP", tier="slow") for i in range(105)]
    fast_wins = [_win(f"FAST{i:02d}-USDT-SWAP", tier="fast") for i in range(10)]
    all_wins = [*fast_wins, *due_head, *due_tail, *fresh_slow]

    clock = [1000.0]
    mark0 = datetime(2026, 12, 27, 10, 0, 0, tzinfo=timezone.utc)
    mark1 = mark0 + timedelta(minutes=5)

    last_receipts: dict[str, datetime] = {}
    for w in [*due_head, *due_tail]:
        last_receipts[w.symbol] = mark0 - SLOW_CADENCE + timedelta(seconds=185)
    for idx, w in enumerate(fresh_slow):
        age_slots = (idx % 3) + 1  # 5m, 10m, 15m ago -> not due at mark0
        last_receipts[w.symbol] = (
            mark0 - timedelta(minutes=5 * age_slots) + timedelta(seconds=185)
        )

    cur_mark = [mark0]
    req_order: list[str] = []
    truncate_at = [True]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        canon = sym.removesuffix("USDT") + "-USDT-SWAP"
        req_order.append(canon)
        # Simulate hitting the 95s hard-stop right before the IOST..XPIN slow tail
        if truncate_at[0] and canon == "A16-USDT-SWAP":
            clock[0] += 100.0
        return json_response(
            200,
            [
                {
                    "symbol": sym,
                    "longShortRatio": "1.2",
                    "longAccount": "0.55",
                    "shortAccount": "0.45",
                    "timestamp": int(cur_mark[0].timestamp() * 1000),
                }
            ],
        )

    fake_log = MagicMock()
    monkeypatch.setattr(oi_mod, "log", fake_log)
    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=50,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    data.exchange.enableRateLimit = False
    hot_syms = ["FAST00-USDT-SWAP", "FAST01-USDT-SWAP"]
    rc = Ratio5mCollector(
        _RatioPool(hot_symbols=hot_syms, last_receipts=last_receipts),
        data,
        _MemWriter(),
        lambda: all_wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_mark[0] + timedelta(seconds=185),
        concurrency=1,
    )
    try:
        # Slot 0: hits deadline right before the 18 tail coins -> all 18 deferred!
        await rc.poll_round(now=mark0 + timedelta(seconds=185))
        tail_set = {f"{n}-USDT-SWAP" for n in tail_names}
        assert tail_set.issubset(set(rc._deferred_symbols))
        assert rc.left_out_last_round >= len(tail_names)
        assert any(
            c.args == ("binance_ratio_round_incomplete",)
            for c in fake_log.warning.call_args_list
        )

        # Slot 1 (+5 min later): all 18 deferred slow coins run IMMEDIATELY after hot
        # and BEFORE fast/slow base coins!
        truncate_at[0] = False
        req_order.clear()
        cur_mark[0] = mark1
        clock[0] += 300.0
        await rc.poll_round(now=mark1 + timedelta(seconds=185))
        assert tail_set.issubset(set(req_order))
        # Deferred coins ran strictly after hot (6 reqs) and before base fast
        first_base_fast_idx = next(
            i
            for i, s in enumerate(req_order)
            if s.startswith("FAST") and s not in hot_syms
        )
        assert tail_set.issubset(set(req_order[6:first_base_fast_idx]))
        assert rc._deferred_symbols == ()
        assert rc.left_out_last_round == 0
    finally:
        await data.close()


def test_single_promotion_mid_run_no_coin_gap_exceeds_cadence():
    """One promotion mid-run must NEVER push any coin past its cadence (zero STALE)."""
    base_mark = datetime(2026, 12, 27, 10, 0, 0, tzinfo=timezone.utc)

    for label, use_hot in [("no_hot", False), ("static_hot_50", True)]:
        fast_wins = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(377)]
        slow_wins = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(140)]
        wins = [*fast_wins, *slow_wins]
        hot_syms = (
            [
                *[f"F{i:03d}-USDT-SWAP" for i in range(45)],
                *[f"S{i:03d}-USDT-SWAP" for i in range(5)],
            ]
            if use_hot
            else []
        )
        hot_set = set(hot_syms)
        # Seed realistic steady-state 50/50 fast and 25/25/25/25 slow marks
        last_polled: dict[str, datetime] = {}
        last_tier: dict[str, str] = {}
        for idx, w in enumerate(fast_wins):
            last_polled[w.symbol] = base_mark - timedelta(
                minutes=10 if idx % 2 == 0 else 5
            )
            last_tier[w.symbol] = "fast"
        for idx, w in enumerate(slow_wins):
            last_polled[w.symbol] = base_mark - timedelta(
                minutes=20 if idx % 4 == 0 else 5 * (idx % 4)
            )
            last_tier[w.symbol] = "slow"

        deferred: tuple[str, ...] = ()
        for k in range(16):
            mark = base_mark + timedelta(minutes=5 * k)
            # Slot 4: exact live incident (+1 promotion, fast 377 -> 378)
            if k == 4:
                wins = [
                    _win(w.symbol, tier="fast") if w.symbol == "S010-USDT-SWAP" else w
                    for w in wins
                ]
            plan = plan_ratio_slot(
                wins,
                mark=mark,
                hot_symbols=hot_syms,
                deferred_symbols=deferred,
                last_polled=last_polled,
            )
            deferred = plan.deferred_next
            assert plan.planned_requests <= RATIO_MAX_REQUESTS, (label, k)
            assert plan.capped_requests == 0, (label, k)
            n_fast = sum(
                1 for w in wins if w.ratio_tier == "fast" and w.symbol not in hot_set
            )
            n_slow = sum(
                1 for w in wins if w.ratio_tier != "fast" and w.symbol not in hot_set
            )
            base_total = len(plan.hot) + (n_fast + 1) // 2 + (n_slow + 3) // 4
            assert abs(len(plan.selected) - base_total) <= base_total * 0.05, (
                label,
                k,
                len(plan.selected),
                base_total,
            )
            for w in plan.selected:
                prev = last_polled[w.symbol]
                gap = mark - prev
                prev_t = last_tier[w.symbol]
                if prev_t == "fast" and w.ratio_tier == "fast":
                    assert gap <= FAST_CADENCE, (label, k, w.symbol, gap)
                elif prev_t == "slow" and w.ratio_tier == "slow":
                    assert gap <= SLOW_CADENCE, (label, k, w.symbol, gap)
                last_polled[w.symbol] = mark
                last_tier[w.symbol] = w.ratio_tier

            # Also verify no unpolled coin is sitting overdue past cadence
            for w in wins:
                if last_tier[w.symbol] == w.ratio_tier:
                    cad = FAST_CADENCE if w.ratio_tier == "fast" else SLOW_CADENCE
                    assert (mark - last_polled[w.symbol]) < cad, (
                        label,
                        k,
                        w.symbol,
                        mark - last_polled[w.symbol],
                    )


def test_due_by_age_tier_churn_no_parity_flip_and_balanced_load():
    """Promotions/demotions/new listings never flip parity or exceed cadence."""
    base_mark = datetime(2026, 12, 27, 10, 0, 0, tzinfo=timezone.utc)

    for label, use_hot in [("no_hot", False), ("static_hot_50", True)]:
        fast_wins = [_win(f"F{i:03d}-USDT-SWAP", tier="fast") for i in range(377)]
        slow_wins = [_win(f"S{i:03d}-USDT-SWAP", tier="slow") for i in range(140)]
        wins = [*fast_wins, *slow_wins]
        hot_syms = (
            [
                *[f"F{i:03d}-USDT-SWAP" for i in range(45)],
                *[f"S{i:03d}-USDT-SWAP" for i in range(5)],
            ]
            if use_hot
            else []
        )
        hot_set = set(hot_syms)
        # Seed steady-state 50/50 fast and 25/25/25/25 slow marks
        last_polled: dict[str, datetime] = {}
        last_tier: dict[str, str] = {}
        for idx, w in enumerate(fast_wins):
            last_polled[w.symbol] = base_mark - timedelta(
                minutes=10 if idx % 2 == 0 else 5
            )
            last_tier[w.symbol] = "fast"
        for idx, w in enumerate(slow_wins):
            last_polled[w.symbol] = base_mark - timedelta(
                minutes=20 if idx % 4 == 0 else 5 * (idx % 4)
            )
            last_tier[w.symbol] = "slow"

        deferred: tuple[str, ...] = ()
        listed_at: dict[str, datetime] = {}

        for k in range(32):
            mark = base_mark + timedelta(minutes=5 * k)
            # Slot 8: exact live incident (+1 promotion, fast 377 -> 378)
            if k == 8:
                wins = [
                    _win(w.symbol, tier="fast") if w.symbol == "S010-USDT-SWAP" else w
                    for w in wins
                ]
            # Slot 12: burst promotion of 5 slow coins
            elif k == 12:
                promo_syms = {f"S{i:03d}-USDT-SWAP" for i in range(20, 25)}
                wins = [
                    _win(w.symbol, tier="fast") if w.symbol in promo_syms else w
                    for w in wins
                ]
            # Slot 16: burst demotion of 5 non-hot fast coins
            elif k == 16:
                demote_syms = {f"F{i:03d}-USDT-SWAP" for i in range(60, 65)}
                wins = [
                    _win(w.symbol, tier="slow") if w.symbol in demote_syms else w
                    for w in wins
                ]
            # Slot 20: 5 new listings (3 fast including ALLO, 2 slow)
            elif k == 20:
                new_wins = [
                    _win("ALLO-USDT-SWAP", tier="fast"),
                    _win("NEWF1-USDT-SWAP", tier="fast"),
                    _win("NEWF2-USDT-SWAP", tier="fast"),
                    _win("NEWS1-USDT-SWAP", tier="slow"),
                    _win("NEWS2-USDT-SWAP", tier="slow"),
                ]
                for nw in new_wins:
                    listed_at[nw.symbol] = mark
                wins = [*wins, *new_wins]

            plan = plan_ratio_slot(
                wins,
                mark=mark,
                hot_symbols=hot_syms,
                deferred_symbols=deferred,
                last_polled=last_polled,
            )
            deferred = plan.deferred_next
            assert plan.planned_requests <= RATIO_MAX_REQUESTS, (label, k)
            assert plan.capped_requests == 0, (label, k)

            # Load stays within +/-5% of base steady-state quota (and <= slack cap)
            n_fast = sum(
                1 for w in wins if w.ratio_tier == "fast" and w.symbol not in hot_set
            )
            n_slow = sum(
                1 for w in wins if w.ratio_tier != "fast" and w.symbol not in hot_set
            )
            fast_base_q = (n_fast + 1) // 2
            slow_base_q = (n_slow + 3) // 4
            total_base_q = len(plan.hot) + fast_base_q + slow_base_q
            assert abs(len(plan.selected) - total_base_q) <= total_base_q * 0.05, (
                label,
                k,
                len(plan.selected),
                total_base_q,
            )
            assert abs(len(plan.fast) - fast_base_q) <= fast_base_q * 0.05, (
                label,
                k,
                len(plan.fast),
                fast_base_q,
            )

            for w in plan.selected:
                prev = last_polled.get(w.symbol)
                if prev is not None:
                    gap = mark - prev
                    prev_t = last_tier.get(w.symbol, w.ratio_tier)
                    if prev_t == "fast" and w.ratio_tier == "fast":
                        assert gap <= FAST_CADENCE, (label, k, w.symbol, gap)
                    elif prev_t == "slow" and w.ratio_tier == "slow":
                        assert gap <= SLOW_CADENCE, (label, k, w.symbol, gap)
                elif w.symbol in listed_at:
                    # Newly listed coin polled immediately (within <= 5m)
                    assert (mark - listed_at[w.symbol]) <= timedelta(minutes=5), (
                        label,
                        w.symbol,
                    )
                last_polled[w.symbol] = mark
                last_tier[w.symbol] = w.ratio_tier

        # Every coin (including newly listed ALLO) was polled within cadence of end
        end_mark = base_mark + timedelta(minutes=5 * 31)
        for w in wins:
            assert w.symbol in last_polled, (label, w.symbol)
            cadence = FAST_CADENCE if w.ratio_tier == "fast" else SLOW_CADENCE
            assert (end_mark - last_polled[w.symbol]) < cadence, (
                label,
                w.symbol,
                end_mark - last_polled[w.symbol],
            )


async def test_ratio_restart_seeding_from_bn_ratios_5m_max_receipt():
    """Startup seeds _last_polled once from bounded 2h max(receipt_timestamp)."""
    mark0 = datetime(2026, 12, 27, 10, 35, 0, tzinfo=timezone.utc)
    mark1 = mark0 + timedelta(minutes=5)

    fast_due_syms = [f"F{i:02d}-USDT-SWAP" for i in range(10)]
    fast_fresh_syms = [f"F{i:02d}-USDT-SWAP" for i in range(10, 20)]
    slow_due_syms = [f"S{i:02d}-USDT-SWAP" for i in range(4)]
    slow_fresh_syms = [f"S{i:02d}-USDT-SWAP" for i in range(4, 16)]
    stale_sym = "OLD-USDT-SWAP"  # last receipt > 2h ago -> outside bounded window

    wins = [
        *[_win(s, tier="fast") for s in fast_due_syms],
        *[_win(s, tier="fast") for s in fast_fresh_syms],
        *[_win(s, tier="slow") for s in slow_due_syms],
        *[_win(s, tier="slow") for s in slow_fresh_syms],
        _win(stale_sym, tier="slow"),
    ]
    last_receipts: dict[str, datetime] = {}
    for s in fast_due_syms:
        last_receipts[s] = mark0 - timedelta(minutes=10) + timedelta(seconds=185)
    for s in fast_fresh_syms:
        last_receipts[s] = mark0 - timedelta(minutes=5) + timedelta(seconds=185)
    for s in slow_due_syms:
        last_receipts[s] = mark0 - timedelta(minutes=20) + timedelta(seconds=185)
    for idx, s in enumerate(slow_fresh_syms):
        age_slots = (idx % 3) + 1  # 5m, 10m, 15m ago -> not due at mark0
        last_receipts[s] = (
            mark0 - timedelta(minutes=5 * age_slots) + timedelta(seconds=185)
        )
    last_receipts[stale_sym] = mark0 - timedelta(hours=3)

    pool = _RatioPool(last_receipts=last_receipts)
    fail_once = {("F00-USDT-SWAP", "top_account")}
    polled_by_round: list[set[str]] = []
    cur_polled: set[str] = set()
    cur_mark = [mark0]
    clock = [1000.0]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        canon = sym.removesuffix("USDT") + "-USDT-SWAP"
        if "globalLongShortAccountRatio" in url:
            metric = "global_account"
        elif "topLongShortPositionRatio" in url:
            metric = "top_position"
        else:
            metric = "top_account"
        cur_polled.add(canon)
        if (canon, metric) in fail_once:
            fail_once.remove((canon, metric))
            return json_response(500, {"code": -1000}, reason="Server Error")
        return json_response(
            200,
            [
                {
                    "symbol": sym,
                    "longShortRatio": "1.1",
                    "longAccount": "0.52",
                    "shortAccount": "0.48",
                    "timestamp": int(cur_mark[0].timestamp() * 1000),
                }
            ],
        )

    data = BinanceRestClient(
        "https://fapi.binance.com",
        rate_limit_ms=50,
        max_retries_on_failure=0,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
    )
    data.exchange.enableRateLimit = False
    rc = Ratio5mCollector(
        pool,
        data,
        _MemWriter(),
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_mark[0] + timedelta(seconds=185),
        concurrency=2,
    )
    try:
        # Round 0 right after restart: seeds once from last 2h max(receipt_timestamp)
        await rc.poll_round(now=mark0 + timedelta(seconds=185))
        polled_by_round.append(set(cur_polled))

        seed_queries = [q for q in pool.queries if "max(receipt_timestamp)" in q[0]]
        assert len(seed_queries) == 1
        assert "time >= $1" in seed_queries[0][0]
        assert "receipt_timestamp >= $1" in seed_queries[0][0]
        assert seed_queries[0][1] == (mark0 - LAST_POLL_SEED_LOOKBACK,)
        # Stale (>2h) symbol was excluded from seed, so it polled first as oldest
        assert stale_sym in polled_by_round[0]
        # Fast due group polled, fast fresh group skipped (keeps pre-restart phase)
        assert set(fast_due_syms).issubset(polled_by_round[0])
        assert set(fast_fresh_syms).isdisjoint(polled_by_round[0])
        assert set(slow_fresh_syms).isdisjoint(polled_by_round[0])
        # F00 failed one metric -> its _last_polled was NOT advanced to mark0
        assert rc._last_polled["F00-USDT-SWAP"] == mark0 - timedelta(minutes=10)
        assert rc._last_polled["F01-USDT-SWAP"] == mark0

        # Round 1 (+5 min): seed query is NOT re-run; F00 retries (oldest due)
        # alongside fast_fresh_syms while F01..F09 stay quiet!
        cur_polled.clear()
        cur_mark[0] = mark1
        clock[0] += 300.0
        await rc.poll_round(now=mark1 + timedelta(seconds=185))
        polled_by_round.append(set(cur_polled))
        seed_queries = [q for q in pool.queries if "max(receipt_timestamp)" in q[0]]
        assert len(seed_queries) == 1
        assert "F00-USDT-SWAP" in polled_by_round[1]
        assert rc._last_polled["F00-USDT-SWAP"] == mark1
        assert set(fast_due_syms[1:]).isdisjoint(polled_by_round[1])
        assert len(set(fast_fresh_syms) & polled_by_round[1]) >= 9
    finally:
        await data.close()

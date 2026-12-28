"""Unit tests for Step S4 Binance 1m order book sweep and band depth."""

from __future__ import annotations

import asyncio
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import pytest

from backend.binance import book as book_mod
from backend.binance.book import (
    BOOK_BUDGET_SKIP_WEIGHT,
    BOOK_OFFSET_SECONDS,
    BookCollector,
    next_book_level,
)
from backend.binance.ingest import Book1mRow, parse_book_snapshot
from backend.binance.main import BinanceCollector
from backend.binance.refill import SymbolWindow
from backend.binance.rest import BurstTokenBucket, RateLimited, make_rest_clients
from backend.collector.book_depth import BandDepth, book_band_depth
from backend.config.settings import Settings
from tests.bn_http_fake import FakeHttpSession, json_response

T0 = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)
T0_MS = int(T0.timestamp() * 1000)


class _MemWriter:
    def __init__(self) -> None:
        self.rows: list[Book1mRow] = []

    @property
    def stats(self):
        return SimpleNamespace(
            qsize=0,
            written=len(self.rows),
            conflicts=0,
            dropped_overflow=0,
            dropped_failed=0,
            last_error=None,
        )

    async def write(self, row: Book1mRow) -> None:
        self.rows.append(row)


def _win(symbol: str, binance_symbol: str | None = None) -> SymbolWindow:
    bn = binance_symbol or symbol.replace("-USDT-SWAP", "USDT")
    return SymbolWindow(
        symbol=symbol,
        binance_symbol=bn,
        onboard_at=T0 - timedelta(days=30),
        first_seen_at=T0 - timedelta(days=30),
        ratio_tier="fast",
    )


def _make_depth(
    *,
    e_ms: int,
    t_ms: int | None = None,
    levels: int = 50,
    step: Decimal = Decimal("0.01"),
    mid_base: Decimal = Decimal("100"),
) -> dict[str, Any]:
    bids = [[str(mid_base - step * (i + 1)), "2.0"] for i in range(levels)]
    asks = [[str(mid_base + step * (i + 1)), "2.0"] for i in range(levels)]
    return {
        "lastUpdateId": 1,
        "E": e_ms,
        "T": e_ms if t_ms is None else t_ms,
        "bids": bids,
        "asks": asks,
    }


def test_book_depth_import_pulls_no_okx_or_cryptofeed2_modules():
    for forbidden in (
        "backend.collector.cryptofeed_wrapper",
        "backend.collector.rest",
        "backend.collector.books",
        "backend.collector.main",
    ):
        assert forbidden not in sys.modules


def test_parse_book_snapshot_fresh_E_old_T_late_dropped_and_invalid_reasons():
    stats: Counter[str] = Counter()
    row_time = T0
    receipt = T0 + timedelta(seconds=51)

    # T is 16s old, E is fresh (+50s): MUST be accepted using E as event_time
    raw = _make_depth(
        e_ms=T0_MS + 50_000,
        t_ms=T0_MS + 34_000,
        levels=20,
        step=Decimal("0.05"),
    )
    row, band = parse_book_snapshot(
        raw, "BTC-USDT-SWAP", row_time, 50, receipt, stats=stats
    )
    assert row is not None and band is not None
    expected_band = book_band_depth(raw, 50)
    assert expected_band == band
    assert row.time == row_time
    assert row.event_time == T0 + timedelta(seconds=50)
    assert row.mid == expected_band.values["mid"]
    assert row.bid_qty_px_10bps == expected_band.values["bid_qty_px_10bps"]
    assert row.bid_exhausted is True  # 20 < 50 requested
    assert row.depth_source == "rest_depth"
    assert row.requested_levels == 50
    assert len(row.bids) == 10 and len(row.asks) == 10
    assert all(isinstance(p, str) and isinstance(q, str) for p, q in row.bids)
    assert not stats

    # Late snapshot (E >= row_time + 1 min) -> dropped, counted as late_dropped
    late_raw = _make_depth(e_ms=T0_MS + 60_000, levels=5)
    assert parse_book_snapshot(
        late_raw, "BTC-USDT-SWAP", row_time, 50, receipt, stats=stats
    ) == (None, None)
    assert stats["late_dropped"] == 1

    # Crossed book -> rejected, counted under invalid:crossed
    crossed = {
        "E": T0_MS + 50_000,
        "bids": [["101.0", "1"]],
        "asks": [["100.0", "1"]],
    }
    assert parse_book_snapshot(
        crossed, "BTC-USDT-SWAP", row_time, 50, receipt, stats=stats
    ) == (None, None)
    assert stats["invalid:crossed"] == 1

    # One-sided book -> rejected, counted under invalid:one_sided
    one_sided = {"E": T0_MS + 50_000, "bids": [["99.0", "1"]], "asks": []}
    assert parse_book_snapshot(
        one_sided, "BTC-USDT-SWAP", row_time, 50, receipt, stats=stats
    ) == (None, None)
    assert stats["invalid:one_sided"] == 1
    assert stats["invalid"] == 2


def test_next_book_level_steps_up_and_down():
    uncovered = BandDepth(
        {"bid_qty_px_10bps": None, "ask_qty_px_10bps": Decimal("10")}, required_10=50
    )
    assert next_book_level(50, uncovered) == 100
    assert next_book_level(100, uncovered) == 500
    assert next_book_level(500, uncovered) == 1000
    assert next_book_level(1000, uncovered) == 1000

    def _cov(req: int) -> BandDepth:
        return BandDepth(
            {"bid_qty_px_10bps": Decimal("10"), "ask_qty_px_10bps": Decimal("10")},
            required_10=req,
        )

    assert next_book_level(50, _cov(4)) == 50
    assert next_book_level(50, _cov(40)) == 100  # 40 * 1.5 = 60 -> 100
    assert next_book_level(100, _cov(20)) == 50  # 20 * 1.5 = 30 -> steps back down
    assert next_book_level(500, _cov(60)) == 100  # 60 * 1.5 = 90 -> steps down
    assert next_book_level(100, _cov(80)) == 500  # 80 * 1.5 = 120 -> steps up

    # Both sides exhausted -> NEVER steps above current level (can still step down)
    both_ex_high = BandDepth(
        {
            "bid_qty_px_10bps": Decimal("10"),
            "ask_qty_px_10bps": Decimal("10"),
            "bid_exhausted": True,
            "ask_exhausted": True,
        },
        required_10=40,  # 40 * 1.5 = 60 would otherwise step 50 -> 100
    )
    assert next_book_level(50, both_ex_high) == 50
    both_ex_low = BandDepth(
        {
            "bid_qty_px_10bps": Decimal("10"),
            "ask_qty_px_10bps": Decimal("10"),
            "bid_exhausted": True,
            "ask_exhausted": True,
        },
        required_10=15,
    )
    assert next_book_level(100, both_ex_low) == 50


async def test_weight_max_date_header_inflight_and_ccxt_depth_by_limit():
    # 1) record_weight takes max within the same UTC minute (from Date header)
    #    and ignores a late response from an older minute
    wall = [T0 + timedelta(minutes=1, seconds=1)]
    live, backfill, data, book_client = make_rest_clients(
        "https://fapi.binance.com",
        book_rate_limit_ms=5,
        session=FakeHttpSession(lambda m, u, kw: json_response(200, {})),
        wall_clock=lambda: wall[0],
    )
    try:
        latch = book_client.latch
        date_m0 = "Mon, 21 Dec 2026 05:00:59 GMT"
        date_m1 = "Mon, 21 Dec 2026 05:01:01 GMT"
        latch.record_weight({"X-MBX-USED-WEIGHT-1M": "2210", "Date": date_m1})
        # Out-of-order lower weight in same minute must NOT clobber 2210
        latch.record_weight({"X-MBX-USED-WEIGHT-1M": "1400", "Date": date_m1})
        assert latch.current_minute_weight(wall[0]) == 2210
        # Late response from previous minute (:59) must NOT poison minute 05:01
        latch.record_weight({"X-MBX-USED-WEIGHT-1M": "2399", "Date": date_m0})
        assert latch.current_minute_weight(wall[0]) == 2210

        # 2) Verify ccxt paces fapiPublicGetDepth by limit (2/5/10/20)
        recorded_costs: list[float] = []

        async def _fake_throttle(cost: float = 1.0):
            recorded_costs.append(cost)

        book_client.exchange.throttler = _fake_throttle
        for lim in (50, 100, 500, 1000):
            await book_client.depth("BTCUSDT", limit=lim)
        assert recorded_costs == [2, 5, 10, 20]
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book_client.close()

    # 3) In-flight cost accounting stops concurrent launches past 2200
    clock = [1000.0]
    now = T0 + timedelta(seconds=49)
    gate = asyncio.Event()
    started: list[str] = []

    async def bump_handler(method: str, url: str, kwargs: dict[str, Any]):
        sym = parse_qs(urlparse(url).query)["symbol"][0]
        started.append(sym)
        # First coin holds slot while another client bumps used_weight to 2197
        bk2.latch.record_weight({"X-MBX-USED-WEIGHT-1M": "2197"})
        await gate.wait()
        return json_response(
            200,
            _make_depth(
                e_ms=int(now.timestamp() * 1000), levels=50, step=Decimal("0.05")
            ),
        )

    l2, b2, d2, bk2 = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(bump_handler),
        clock=lambda: clock[0],
        wall_clock=lambda: now,
    )
    bk2.exchange.enableRateLimit = False
    try:
        bk2.latch.record_weight({"X-MBX-USED-WEIGHT-1M": "1990"})
        col2 = BookCollector(
            bk2,
            _MemWriter(),
            lambda: [
                _win("AAA-USDT-SWAP"),
                _win("BBB-USDT-SWAP"),
                _win("CCC-USDT-SWAP"),
            ],
            clock=lambda: clock[0],
            wall_clock=lambda: now,
            concurrency=2,
        )
        task = asyncio.create_task(col2.poll_round(now=now))
        await asyncio.sleep(0.02)
        gate.set()
        await task
        # AAA started at 1990 (inflight=2); BBB saw 2197+2+2=2201>2200 -> skipped!
        assert started == ["AAAUSDT"]
        assert col2.missing_last_round == 2
    finally:
        await l2.close()
        await b2.close()
        await d2.close()
        await bk2.close()


async def test_book_round_levels_budget_stale_weight_latch_hard_stop_and_fail(
    monkeypatch,
):
    wins = [_win("AAA-USDT-SWAP"), _win("BBB-USDT-SWAP"), _win("CCC-USDT-SWAP")]
    clock = [1000.0]
    cur_wall = [T0 + timedelta(seconds=49)]
    seen_reqs: list[tuple[str, int]] = []
    mode = ["step_up"]
    resp_weight = ["100"]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym, lim = qs["symbol"], int(qs["limit"])
        seen_reqs.append((sym, lim))
        e_ms = int(cur_wall[0].timestamp() * 1000)
        hdrs = {"X-MBX-USED-WEIGHT-1M": resp_weight[0]}

        if mode[0] == "one_fail" and sym == "BBBUSDT":
            return json_response(500, {"code": -1000}, headers=hdrs, reason="Error")
        if mode[0] == "hard_stop" and len(seen_reqs) == 1:
            clock[0] += 10.0  # past :58 hard stop (9s budget from :49)
        if mode[0] == "mid_weight" and len(seen_reqs) == 1:
            hdrs = {"X-MBX-USED-WEIGHT-1M": "2250"}
        if mode[0] == "step_up" and sym == "CCCUSDT":
            # 50 levels with tiny 0.001 step on mid=100 covers only 5 bps (< 10 bps!)
            return json_response(
                200,
                _make_depth(e_ms=e_ms, levels=lim, step=Decimal("0.001")),
                headers=hdrs,
            )
        # Tight book: 0.05 step on mid=100 covers 10 bps in 2 levels
        return json_response(
            200,
            _make_depth(e_ms=e_ms, levels=lim, step=Decimal("0.05")),
            headers=hdrs,
        )

    live, backfill, data, book_client = make_rest_clients(
        "https://fapi.binance.com",
        book_rate_limit_ms=5,
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
    )
    book_client.exchange.enableRateLimit = False
    writer = _MemWriter()
    collector = BookCollector(
        book_client,
        writer,
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
        concurrency=1,
    )
    try:
        # Verify 4th book client settings & shared latch
        assert book_client.exchange.rateLimit == 5
        assert book_client.exchange.options["maxRetriesOnFailure"] == 0
        assert live.latch is backfill.latch is data.latch is book_client.latch

        # 1) Round 1: CCC uncovered at 50 -> steps up to 100; weight = 3 * 2 = 6
        assert await collector.poll_round(now=cur_wall[0]) == 3
        assert collector.missing_last_round == 0
        assert collector.uncovered_10bps_last_round == 1
        assert collector.deep_coins == 1
        assert collector.weight_last_round == 6
        assert collector._levels["CCC-USDT-SWAP"] == 100

        # 2) Round 2: deeper coin CCC requested FIRST with limit=100, then steps down
        seen_reqs.clear()
        mode[0] = "tight"
        cur_wall[0] = T0 + timedelta(minutes=1, seconds=49)
        assert await collector.poll_round(now=cur_wall[0]) == 3
        assert seen_reqs[0] == ("CCCUSDT", 100)
        assert collector.weight_last_round == 5 + 2 + 2
        assert collector._levels["CCC-USDT-SWAP"] == 50
        assert collector.deep_coins == 0

        # 3) Budget skip in CURRENT minute (used 1996 + expected 6 > 2000)
        fake_log = MagicMock()
        monkeypatch.setattr(book_mod, "log", fake_log)
        book_client.latch.record_weight({"X-MBX-USED-WEIGHT-1M": "1996"})
        seen_reqs.clear()
        assert await collector.poll_round(now=cur_wall[0]) == 0
        assert seen_reqs == []
        assert collector.stats["skipped_weight"] == 1
        assert collector.stats["skipped_rounds"] == 1
        assert collector.missing_last_round == 3
        assert collector.weight_last_round == 0
        fake_log.warning.assert_any_call(
            "binance_book_round_skipped_weight",
            used_weight_1m=1996,
            expected_weight=6,
            limit=BOOK_BUDGET_SKIP_WEIGHT,
        )

        # 4) Stale weight from PREVIOUS minute must NOT cause a budget skip!
        cur_wall[0] = T0 + timedelta(minutes=2, seconds=49)
        assert book_client.current_minute_weight(cur_wall[0]) == 0
        assert await collector.poll_round(now=cur_wall[0]) == 3
        assert len(seen_reqs) == 3

        # 5) Mid-round weight > 2200 stops sending remaining coins
        seen_reqs.clear()
        mode[0] = "mid_weight"
        cur_wall[0] = T0 + timedelta(minutes=3, seconds=49)
        assert await collector.poll_round(now=cur_wall[0]) == 1
        assert len(seen_reqs) == 1
        assert collector.missing_last_round == 2

        # 6) Hard stop at :58 stops sending remaining coins
        seen_reqs.clear()
        mode[0] = "hard_stop"
        cur_wall[0] = T0 + timedelta(minutes=4, seconds=49)
        assert await collector.poll_round(now=cur_wall[0]) == 1
        assert len(seen_reqs) == 1
        assert collector.missing_last_round == 2

        # 7) Single coin failing does not stop siblings
        seen_reqs.clear()
        mode[0] = "one_fail"
        cur_wall[0] = T0 + timedelta(minutes=5, seconds=49)
        assert await collector.poll_round(now=cur_wall[0]) == 2
        assert collector.missing_last_round == 1
        assert collector.stats["failures"] == 1

        # 8) Active latch skips round and resets counters
        seen_reqs.clear()
        live.latch.latched_until = clock[0] + 60.0
        cur_wall[0] = T0 + timedelta(minutes=6, seconds=49)
        assert await collector.poll_round(now=cur_wall[0]) == 0
        assert seen_reqs == []
        assert collector.missing_last_round == 3
        assert collector.weight_last_round == 0
        with pytest.raises(RateLimited):
            await book_client.depth("BTCUSDT")
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book_client.close()


async def test_book_loop_cancelled_cleanly_by_stop():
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
    client = SimpleNamespace(
        used_weight_1m=0, latched_until=0.0, current_minute_weight=lambda now=None: 0
    )
    stop_event = asyncio.Event()
    book_entered = asyncio.Event()

    async def fake_sleep(sec: float) -> None:
        if asyncio.current_task().get_name() == "binance-book":
            assert BOOK_OFFSET_SECONDS == 45.0
            assert sec == pytest.approx(45.0)
            book_entered.set()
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
        book_client=client,
        writers=writers,
        feed_manager=_FakeFeedManager(),
        discovery_fn=ok_discovery,
        wall_clock=lambda: T0,
        sleep=fake_sleep,
    )
    await asyncio.wait_for(collector.run(stop_event), timeout=2.0)
    assert book_entered.is_set()
    assert all(w.signalled for w in writers.values())


async def test_book_round_prioritizes_deeper_then_missed_last_round_then_rest():
    wins = [
        _win("AAA-USDT-SWAP"),
        _win("BBB-USDT-SWAP"),
        _win("CCC-USDT-SWAP"),
        _win("DDD-USDT-SWAP"),
    ]
    clock = [1000.0]
    cur_wall = [T0 + timedelta(seconds=45)]
    seen_reqs: list[tuple[str, int]] = []
    cut_after: list[int | None] = [None]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym, lim = qs["symbol"], int(qs["limit"])
        seen_reqs.append((sym, lim))
        if cut_after[0] is not None and len(seen_reqs) == cut_after[0]:
            clock[0] += 15.0  # past :58 hard stop (13s budget from :45)
        e_ms = int(cur_wall[0].timestamp() * 1000)
        # DDD needs 40 levels to cover 10 bps -> stays at level 100 once promoted
        step = Decimal("0.0025") if sym == "DDDUSDT" else Decimal("0.05")
        return json_response(
            200,
            _make_depth(e_ms=e_ms, levels=lim, step=step),
            headers={"X-MBX-USED-WEIGHT-1M": "50"},
        )

    live, backfill, data, book_client = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
    )
    book_client.exchange.enableRateLimit = False
    collector = BookCollector(
        book_client,
        _MemWriter(),
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
        concurrency=1,
    )
    try:
        # Round 1: DDD covers 10 bps at 40 levels (40*1.5=60 -> promoted to 100)
        assert await collector.poll_round(now=cur_wall[0]) == 4
        assert collector._levels["DDD-USDT-SWAP"] == 100

        # Round 2: cut after 2 coins (DDD deep + AAA) -> BBB, CCC missed
        seen_reqs.clear()
        cut_after[0] = 2
        cur_wall[0] = T0 + timedelta(minutes=1, seconds=45)
        assert await collector.poll_round(now=cur_wall[0]) == 2
        assert seen_reqs == [("DDDUSDT", 100), ("AAAUSDT", 50)]
        assert collector.missing_last_round == 2

        # Round 3: deeper (DDD), then missed last round (BBB, CCC), then rest (AAA)
        seen_reqs.clear()
        cut_after[0] = None
        cur_wall[0] = T0 + timedelta(minutes=2, seconds=45)
        assert await collector.poll_round(now=cur_wall[0]) == 4
        assert seen_reqs == [
            ("DDDUSDT", 100),
            ("BBBUSDT", 50),
            ("CCCUSDT", 50),
            ("AAAUSDT", 50),
        ]
        assert collector.missing_last_round == 0

        # Round 4: clean round clears missed set -> deeper first, then alphabetical
        seen_reqs.clear()
        cur_wall[0] = T0 + timedelta(minutes=3, seconds=45)
        assert await collector.poll_round(now=cur_wall[0]) == 4
        assert seen_reqs == [
            ("DDDUSDT", 100),
            ("AAAUSDT", 50),
            ("BBBUSDT", 50),
            ("CCCUSDT", 50),
        ]
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book_client.close()


async def test_book_round_logs_one_warning_on_early_stop_deadline_or_weight(
    monkeypatch,
):
    wins = [
        _win("AAA-USDT-SWAP"),
        _win("BBB-USDT-SWAP"),
        _win("CCC-USDT-SWAP"),
        _win("DDD-USDT-SWAP"),
    ]
    clock = [1000.0]
    cur_wall = [T0 + timedelta(seconds=45)]
    mode = ["deadline"]
    calls = [0]

    async def handler(method: str, url: str, kwargs: dict[str, Any]):
        calls[0] += 1
        e_ms = int(cur_wall[0].timestamp() * 1000)
        hdrs = {"X-MBX-USED-WEIGHT-1M": "100"}
        if mode[0] == "deadline" and calls[0] == 1:
            clock[0] += 15.0  # past :58 hard stop
        elif mode[0] == "weight" and calls[0] == 1:
            hdrs = {"X-MBX-USED-WEIGHT-1M": "2250"}
        elif mode[0] == "http_error" and calls[0] == 2:
            return json_response(500, {"code": -1000}, headers=hdrs, reason="Error")
        return json_response(
            200,
            _make_depth(e_ms=e_ms, levels=50, step=Decimal("0.05")),
            headers=hdrs,
        )

    live, backfill, data, book_client = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
    )
    book_client.exchange.enableRateLimit = False
    collector = BookCollector(
        book_client,
        _MemWriter(),
        lambda: wins,
        clock=lambda: clock[0],
        wall_clock=lambda: cur_wall[0],
        concurrency=1,
    )
    fake_log = MagicMock()
    monkeypatch.setattr(book_mod, "log", fake_log)
    try:
        # 1) Deadline early stop: 3 coins left out -> exactly ONE warning
        assert await collector.poll_round(now=cur_wall[0]) == 1
        early_calls = [
            c
            for c in fake_log.warning.call_args_list
            if c.args and c.args[0] == "binance_book_round_stopped_early"
        ]
        assert len(early_calls) == 1
        assert early_calls[0].kwargs["reason"] == "deadline"
        assert early_calls[0].kwargs["left_out"] == 3
        assert early_calls[0].kwargs["total"] == 4
        assert early_calls[0].kwargs["written"] == 1

        # 2) Weight early stop: 3 coins left out -> exactly ONE warning
        fake_log.reset_mock()
        calls[0] = 0
        mode[0] = "weight"
        cur_wall[0] = T0 + timedelta(minutes=1, seconds=45)
        assert await collector.poll_round(now=cur_wall[0]) == 1
        early_calls = [
            c
            for c in fake_log.warning.call_args_list
            if c.args and c.args[0] == "binance_book_round_stopped_early"
        ]
        assert len(early_calls) == 1
        assert early_calls[0].kwargs["reason"] == "weight"
        assert early_calls[0].kwargs["left_out"] == 3
        assert early_calls[0].kwargs["used_weight_1m"] == 2250

        # 3) Normal round (even with an HTTP error) does NOT log early-stop warning
        fake_log.reset_mock()
        calls[0] = 0
        mode[0] = "http_error"
        cur_wall[0] = T0 + timedelta(minutes=2, seconds=45)
        assert await collector.poll_round(now=cur_wall[0]) == 3
        early_calls = [
            c
            for c in fake_log.warning.call_args_list
            if c.args and c.args[0] == "binance_book_round_stopped_early"
        ]
        assert early_calls == []
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book_client.close()


async def test_burst_token_bucket_throttler_config_freeze_recovery_and_oi_book_pacing():
    from backend.binance.oi_ratios import OI_OFFSET_SECONDS, OpenInterestCollector

    # 1) Default make_rest_clients wiring: BurstTokenBucket on live & book only
    clock = [1000.0]
    sleeps: list[float] = []

    async def _rec_sleep(sec: float) -> None:
        sleeps.append(sec)
        clock[0] += sec

    live, backfill, data, book_client = make_rest_clients(
        "https://fapi.binance.com",
        clock=lambda: clock[0],
        sleep=_rec_sleep,
    )
    try:
        assert live.exchange.enableRateLimit is True
        assert live.exchange.rateLimit == 20
        assert isinstance(live.exchange.throttler, BurstTokenBucket)
        assert live.exchange.throttler.capacity == 16.0
        assert live.exchange.throttler.refill_rate == pytest.approx(50.0)

        assert book_client.exchange.enableRateLimit is True
        assert book_client.exchange.rateLimit == 5
        assert isinstance(book_client.exchange.throttler, BurstTokenBucket)
        assert book_client.exchange.throttler.capacity == 64.0
        assert book_client.exchange.throttler.refill_rate == pytest.approx(200.0)

        assert not isinstance(backfill.exchange.throttler, BurstTokenBucket)
        assert backfill.exchange.rateLimit == 250
        assert not isinstance(data.exchange.throttler, BurstTokenBucket)
        assert data.exchange.rateLimit == 50

        # 2) Burst + freeze recovery + exact-deficit sleep (no 1ms busy loop)
        bucket = book_client.exchange.throttler
        for _ in range(32):  # 32 concurrent depth-50 calls (cost=2 -> 64 tokens)
            await bucket(2)
        assert sleeps == []

        # 300ms host freeze refills 60 tokens (<= 64 capacity) -> 30 calls burst free
        clock[0] += 0.300
        for _ in range(30):
            await bucket(2)
        assert sleeps == []

        # Next depth-50 call hits -2 tokens -> single exact 10ms sleep (not 1ms loop)
        await bucket(2)
        assert len(sleeps) == 1
        assert sleeps[0] == pytest.approx(0.010)

        # Cost larger than capacity never deadlocks and sleeps exact deficit
        sleeps.clear()
        live_bucket = live.exchange.throttler
        await live_bucket(40)  # (40 - 16) / 50 = 0.48s
        assert len(sleeps) == 1
        assert sleeps[0] == pytest.approx(0.48)

        # Cancellation during sleep refunds the reserved tokens
        cancel_clock = [0.0]

        async def _cancel_sleep(_sec: float) -> None:
            raise asyncio.CancelledError

        cb = BurstTokenBucket(
            rate_limit_ms=20,
            capacity=2.0,
            clock=lambda: cancel_clock[0],
            sleep=_cancel_sleep,
        )
        await cb(2.0)  # drains to 0
        with pytest.raises(asyncio.CancelledError):
            await cb(1.0)
        assert cb._tokens == pytest.approx(0.0)
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book_client.close()

    # 3) Full 508-symbol OI + Book rounds under simulated 250ms host freezes
    sim_clock = [2000.0]
    oi_start = T0 + timedelta(seconds=OI_OFFSET_SECONDS)
    book_start = T0 + timedelta(seconds=45)
    wins = [_win(f"COIN{i:03d}-USDT-SWAP") for i in range(508)]
    oi_calls = [0]
    book_calls = [0]

    async def _sim_sleep(sec: float) -> None:
        target = sim_clock[0] + sec
        await asyncio.sleep(0)
        if target > sim_clock[0]:
            sim_clock[0] = target

    async def _sim_handler(method: str, url: str, kwargs: dict[str, Any]):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym = qs["symbol"]
        if "openInterest" in url:
            oi_calls[0] += 1
            if oi_calls[0] % 80 == 0:
                sim_clock[0] += 0.250  # 250ms host freeze
            used = oi_calls[0] + book_calls[0] * 2
            return json_response(
                200,
                {
                    "symbol": sym,
                    "openInterest": "123.4",
                    "time": int(oi_start.timestamp() * 1000) - 500,
                },
                headers={"X-MBX-USED-WEIGHT-1M": str(used)},
            )
        book_calls[0] += 1
        if book_calls[0] % 80 == 0:
            sim_clock[0] += 0.250  # 250ms host freeze
        used = oi_calls[0] + book_calls[0] * 2
        return json_response(
            200,
            _make_depth(
                e_ms=int(book_start.timestamp() * 1000),
                levels=50,
                step=Decimal("0.05"),
            ),
            headers={"X-MBX-USED-WEIGHT-1M": str(used)},
        )

    sim_live, sim_bf, sim_data, sim_book = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(_sim_handler),
        clock=lambda: sim_clock[0],
        wall_clock=lambda: oi_start,
        sleep=_sim_sleep,
    )
    try:
        # OI round: starts at :20, finishes all 508 by ~:31 (zero overlap w/ :45)
        oi_writer = _MemWriter()
        oi_col = OpenInterestCollector(
            sim_live,
            oi_writer,
            lambda: wins,
            clock=lambda: sim_clock[0],
            wall_clock=lambda: oi_start,
        )
        t0 = sim_clock[0]
        assert await oi_col.poll_round(now=oi_start) == 508
        oi_elapsed = sim_clock[0] - t0
        assert oi_col.missing_last_round == 0
        assert oi_elapsed < 13.0  # finishes by :33, well before :45 book window

        # Book round: starts at :45, completes all 508 before :58, same weight
        book_writer = _MemWriter()
        book_col = BookCollector(
            sim_book,
            book_writer,
            lambda: wins,
            clock=lambda: sim_clock[0],
            wall_clock=lambda: book_start,
        )
        t1 = sim_clock[0]
        assert await book_col.poll_round(now=book_start) == 508
        book_elapsed = sim_clock[0] - t1
        assert book_col.missing_last_round == 0
        assert book_col.weight_last_round == 1016
        assert sim_book.used_weight_1m == 1524
        assert book_elapsed < 8.0
    finally:
        await sim_live.close()
        await sim_bf.close()
        await sim_data.close()
        await sim_book.close()

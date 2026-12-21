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
    BookCollector,
    next_book_level,
)
from backend.binance.ingest import Book1mRow, parse_book_snapshot
from backend.binance.main import BinanceCollector
from backend.binance.refill import SymbolWindow
from backend.binance.rest import RateLimited, make_rest_clients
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
            assert sec == pytest.approx(49.0)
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

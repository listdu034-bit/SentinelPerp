"""Pure unit tests for Step S5 Binance feature loop (no DB, no network, no skips)."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from backend.api import quality_overview as quality_overview_mod
from backend.binance import features_main as main_mod
from backend.binance.features import (
    BN_FEATURES_LOCK,
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
)
from backend.binance.features_main import (
    CATCHUP_PER_TICK,
    INTEGRITY_SCHEDULE_MINUTES,
    LATE_MINUTES_PER_TICK,
    LATE_SCAN_LOOKBACK,
    STATUS_KEY,
    STATUS_TTL,
    TICK_BUDGET_SECONDS,
    WATERMARK_KEY,
    WATERMARK_OVERLAP,
    BinanceFeaturesRunner,
    find_catchup_minutes,
    late_kline_recompute_plan,
    recompute_final_minutes,
    run_hourly,
    seconds_until_minute_offset,
    should_run_integrity,
    status_summary,
)
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.features.quality_state import QUEUE_QUERIES
from tests.test_bn_features_proof import _FakeConn as _AuditConn
from tests.test_bn_features_proof import _FakePool as _AuditPool
from tests.test_bn_features_proof import _sample_row as _full_row

T0 = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)


class _FakeRedis:
    def __init__(self, *, fail: bool = False):
        self.writes: list[tuple[str, str, int | None]] = []
        self.fail = fail

    def connection(self):
        parent = self

        class _Conn:
            async def set(self, key: str, val: str, ex: int | None = None):
                if parent.fail:
                    raise RuntimeError("redis down")
                parent.writes.append((key, val, ex))

        return _Conn()


def _fake_row(symbol: str, *, trade: str = "VALID") -> dict[str, Any]:
    return {
        "symbol": symbol,
        "trade_status": trade,
        "oi_status": "VALID",
        "top_account_ls_status": "NOT_COLLECTED",
    }


def _fake_src(
    minute: datetime, *, oi_age_s: float = 10.0, candles_only: bool = False
) -> dict[str, Any]:
    end = minute + timedelta(minutes=1)
    return {
        "candles_only": candles_only,
        "oi_event_time": end - timedelta(seconds=oi_age_s),
    }


def test_no_binance_image_only_imports():
    forbidden = (
        "backend.binance.main",
        "backend.binance.refill",
        "backend.binance.ingest",
        "backend.binance.rest",
        "backend.binance.feeds",
    )
    code = (
        "import sys, backend.binance.features_main; "
        f"bad = [m for m in {forbidden!r} if m in sys.modules]; "
        "assert not bad, bad"
    )
    res = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr


def test_seconds_until_minute_offset():
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 6, 0, 5, tzinfo=timezone.utc), 12.0
    ) == pytest.approx(7.0)
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 6, 0, 11, 500_000, tzinfo=timezone.utc), 12.0
    ) == pytest.approx(60.5)
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 6, 0, 20, tzinfo=timezone.utc), 12.0
    ) == pytest.approx(52.0)


def test_late_kline_recompute_plan_affected_symbols_midday_and_midnight_crossing():
    # 1) Midday late kline: rest of UTC day capped at max_minute, affected coin only
    t_mid = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)
    cap_mid = datetime(2026, 12, 21, 10, 3, tzinfo=timezone.utc)
    assert late_kline_recompute_plan(
        [("BTC-USDT-SWAP", t_mid)], max_minute=cap_mid
    ) == [
        (datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
        (datetime(2026, 12, 21, 10, 1, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
        (datetime(2026, 12, 21, 10, 2, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
        (datetime(2026, 12, 21, 10, 3, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
    ]

    # 2) Midday late kline with cap next day stops at 23:59 UTC of that day
    t_afternoon = datetime(2026, 12, 22, 22, 0, tzinfo=timezone.utc)
    # 3) Near-midnight late kline (23:30) crosses into next day up to 00:29 (+59m vol)
    t_night = datetime(2026, 12, 22, 23, 30, tzinfo=timezone.utc)
    # 4) Kline after cap is ignored
    t_future = datetime(2026, 12, 23, 1, 5, tzinfo=timezone.utc)
    cap_next = datetime(2026, 12, 23, 1, 0, tzinfo=timezone.utc)
    plan = late_kline_recompute_plan(
        [
            ("BTC-USDT-SWAP", t_night),
            ("ETH-USDT-SWAP", t_afternoon),
            ("SOL-USDT-SWAP", t_future),
        ],
        max_minute=cap_next,
    )
    by_min = dict(plan)
    assert by_min[datetime(2026, 12, 22, 22, 0, tzinfo=timezone.utc)] == (
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 22, 23, 29, tzinfo=timezone.utc)] == (
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 22, 23, 30, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 22, 23, 59, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 23, 0, 0, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 23, 0, 29, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
    )
    assert datetime(2026, 12, 23, 0, 30, tzinfo=timezone.utc) not in by_min
    assert all("SOL-USDT-SWAP" not in syms for _, syms in plan)

    # 5) Ownership guard: never touches minutes before LIVE_MINUTE_START (08:42 UTC)
    pre_live = datetime(2026, 12, 21, 8, 30, tzinfo=timezone.utc)
    plan_guard = late_kline_recompute_plan(
        [("BTC-USDT-SWAP", pre_live)],
        max_minute=datetime(2026, 12, 21, 8, 45, tzinfo=timezone.utc),
    )
    assert [m for m, _ in plan_guard] == [
        LIVE_MINUTE_START + timedelta(minutes=i) for i in range(4)
    ]
    assert (
        late_kline_recompute_plan(
            [("BTC-USDT-SWAP", datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc))],
            max_minute=datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc),
        )
        == []
    )


def test_status_summary_counts_and_oi_stale_event_threshold():
    end = T0 + timedelta(minutes=1)
    rows = [_fake_row("BTC-USDT-SWAP"), _fake_row("ETH-USDT-SWAP", trade="ZERO")]
    sources = {
        "BTC-USDT-SWAP": _fake_src(T0, oi_age_s=301.0),  # stale (> 300s)
        "ETH-USDT-SWAP": _fake_src(T0, oi_age_s=300.0),  # boundary (not > 300s)
        "SOL-USDT-SWAP": _fake_src(T0, oi_age_s=900.0, candles_only=True),  # ignored
        "XRP-USDT-SWAP": {"candles_only": False, "oi_event_time": None},  # ignored
    }
    counts, stale = status_summary(rows, sources, end)
    assert counts["trade"] == {"VALID": 1, "ZERO": 1}
    assert counts["oi"] == {"VALID": 2}
    assert counts["top_account_ls"] == {"NOT_COLLECTED": 2}
    assert stale == 1


async def test_find_catchup_minutes_queries_24h_oldest_first():
    captured: list[tuple[str, tuple[Any, ...]]] = []
    m1 = datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc)
    m2 = datetime(2026, 12, 22, 10, 1, tzinfo=timezone.utc)

    class _Conn:
        async def fetch(self, sql: str, *args: Any):
            captured.append((sql, args))
            return [{"time": m1}, {"time": m2}]

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _Conn()

    # After LIVE_MINUTE_START + 24h: full 24h window
    now = datetime(2026, 12, 22, 12, 15, 12, tzinfo=timezone.utc)
    res = await find_catchup_minutes(_Pool(), now)
    assert res == [m1, m2]
    sql, args = captured[0]
    assert "public.bn_kline_1m" in sql
    assert "bn.market_features_1m" in sql
    assert "f.time >= $1 AND f.time <= $2" in sql
    assert "ORDER BY k.time ASC" in sql
    assert args == (
        datetime(2026, 12, 21, 12, 15, tzinfo=timezone.utc),
        datetime(2026, 12, 22, 12, 8, tzinfo=timezone.utc),
    )

    # Near LIVE_MINUTE_START: start is clamped to LIVE_MINUTE_START (08:42 UTC)
    captured.clear()
    early_now = datetime(2026, 12, 21, 9, 15, 12, tzinfo=timezone.utc)
    await find_catchup_minutes(_Pool(), early_now)
    assert captured[0][1] == (
        LIVE_MINUTE_START,
        datetime(2026, 12, 21, 9, 8, tzinfo=timezone.utc),
    )

    # Before LIVE_MINUTE_START + 7m: returns [] without querying DB
    captured.clear()
    assert (
        await find_catchup_minutes(
            _Pool(), datetime(2026, 12, 21, 8, 45, 12, tzinfo=timezone.utc)
        )
        == []
    )
    assert captured == []


async def test_tick_order_live_first_m7_oldest_catchup_hourly_and_redis_status(
    monkeypatch,
):
    now = datetime(2026, 12, 21, 6, 12, 12, tzinfo=timezone.utc)
    live_min = datetime(2026, 12, 21, 6, 11, 0, tzinfo=timezone.utc)
    final_min = datetime(2026, 12, 21, 6, 5, 0, tzinfo=timezone.utc)
    # Include final_min inside catchup list to ensure it is deduplicated
    catchup_mins = [
        datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc) + timedelta(minutes=i)
        for i in range(7)
    ] + [final_min]
    call_order: list[tuple[datetime, tuple[str, ...] | None]] = []

    async def fake_compute(pool, minute, *, now, symbols=None):
        call_order.append((minute, tuple(symbols) if symbols else None))
        rows = [_fake_row("BTC-USDT-SWAP"), _fake_row("ETH-USDT-SWAP")]
        srcs = {
            "BTC-USDT-SWAP": _fake_src(minute, oi_age_s=400.0),
            "ETH-USDT-SWAP": _fake_src(minute, oi_age_s=10.0),
        }
        return rows, srcs

    async def fake_catchup(pool, now_dt):
        return catchup_mins

    async def fake_scan(self, now_utc, max_minute):
        return None

    hourly_calls: list[datetime] = []

    async def fake_hourly(pool, now_dt):
        hourly_calls.append(now_dt)
        return {"hours": 24, "rows": 2, "rows_written": 2, "rows_unchanged": 0}

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)

    redis = _FakeRedis()
    clock_val = [100.0]

    async def fake_compute_adv(pool, minute, *, now: datetime, symbols=None):
        res = await fake_compute(pool, minute, now=now, symbols=symbols)
        clock_val[0] = 102.25
        return res

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute_adv)
    runner = BinanceFeaturesRunner(
        None, redis, clock=lambda: clock_val[0], wall_clock=lambda: now
    )
    status = await runner.tick_once(now=now)

    assert call_order == [
        (live_min, None),
        (final_min, None),
        *[(m, None) for m in catchup_mins[:CATCHUP_PER_TICK]],
    ]
    assert status["last_minute"] == live_min.isoformat()
    assert status["final_minute"] == final_min.isoformat()
    assert status["coins"] == 2
    assert status["seconds_per_tick"] == 2.25
    assert status["backlog_minutes"] == 2
    assert status["oi_stale_event_coins"] == 1
    assert status["status_counts"]["trade"] == {"VALID": 2}
    assert status["status_counts"]["top_account_ls"] == {"NOT_COLLECTED": 2}
    assert status["last_error"] is None
    assert hourly_calls == [now]

    assert len(redis.writes) == 1
    key, raw, ttl = redis.writes[0]
    assert key == STATUS_KEY
    assert ttl == STATUS_TTL
    assert json.loads(raw) == status

    # Next minute in same UTC hour (:13) must NOT re-run hourly
    await runner.tick_once(now=now + timedelta(minutes=1))
    assert len(hourly_calls) == 1


async def test_late_kline_watermark_overlap_dedup_drain_and_error_recovery(monkeypatch):
    # State store simulating public.bn_collector_state + public.bn_kline_1m late rows
    wm_init = datetime(2026, 12, 21, 10, 10, 0, tzinfo=timezone.utc)
    state: dict[str, str] = {
        WATERMARK_KEY: json.dumps({"receipt_timestamp": wm_init.isoformat()})
    }
    saved_watermarks: list[datetime] = []
    scan_queries: list[tuple[str, tuple[Any, ...]]] = []
    final_queries: list[tuple[str, tuple[Any, ...]]] = []

    late_rt = datetime(2026, 12, 21, 10, 14, 30, tzinfo=timezone.utc)
    # 20 minutes before live_min - 1m (10:13) => 09:54..10:13; mark 09:54..10:12 final
    # and leave 10:13 non-final (point 3: non-final minutes must be skipped!)
    late_min = datetime(2026, 12, 21, 9, 54, 0, tzinfo=timezone.utc)
    final_minutes = {late_min + timedelta(minutes=i) for i in range(19)}
    late_table = [
        {"symbol": "BTC-USDT-SWAP", "time": late_min, "receipt_timestamp": late_rt}
    ]

    class _Conn:
        async def fetchval(self, sql: str, *args: Any):
            if "bn_collector_state" in sql:
                return state.get(args[0])
            return None

        async def execute(self, sql: str, *args: Any):
            if "bn_collector_state" in sql:
                state[args[0]] = args[1]
                saved_watermarks.append(
                    datetime.fromisoformat(json.loads(args[1])["receipt_timestamp"])
                )

        async def fetch(self, sql: str, *args: Any):
            if "bn.market_features_1m" in sql:
                final_queries.append((sql, args))
                plan_times, lo, hi = args
                return [
                    {"time": m}
                    for m in plan_times
                    if lo <= m <= hi and m in final_minutes
                ]
            scan_queries.append((sql, args))
            scan_from, upper, min_delay, lookback = args
            return [
                r
                for r in late_table
                if r["receipt_timestamp"] > scan_from
                and r["receipt_timestamp"] <= upper
                and r["receipt_timestamp"] > r["time"] + min_delay
                and r["time"] >= lookback
            ]

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _Conn()

    recomputed_late: list[tuple[datetime, tuple[str, ...]]] = []
    fail_on_call: list[int] = []

    async def fake_compute(pool, minute, *, now, symbols=None):
        if symbols is not None:
            if fail_on_call and len(recomputed_late) == fail_on_call[0]:
                fail_on_call.clear()
                raise RuntimeError("transient db error")
            recomputed_late.append((minute, tuple(symbols)))
        return [_fake_row("BTC-USDT-SWAP")], {"BTC-USDT-SWAP": _fake_src(minute)}

    async def fake_catchup(pool, now_dt):
        return []

    async def fake_hourly(pool, now_dt):
        return None

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)

    async def noop_integrity(pool, redis_arg, *, now=None):
        return None

    redis = _FakeRedis()
    runner = BinanceFeaturesRunner(_Pool(), redis, integrity_runner=noop_integrity)

    # Tick 1 at 10:15:12 -> 19 final minutes (10:13 skipped!) -> 15 drained, 4 remain
    t1 = datetime(2026, 12, 21, 10, 15, 12, tzinfo=timezone.utc)
    st1 = await runner.tick_once(now=t1)
    assert len(recomputed_late) == LATE_MINUTES_PER_TICK
    assert all(syms == ("BTC-USDT-SWAP",) for _, syms in recomputed_late)
    assert st1["backlog_minutes"] == 4
    # Watermark MUST NOT be saved while 4 late minutes remain!
    assert saved_watermarks == []
    # Verify scan query used 2m overlap, 7m delay, and 48h lookback
    assert LATE_SCAN_LOOKBACK == timedelta(hours=48)
    _, q_args = scan_queries[0]
    assert q_args == (
        wm_init - WATERMARK_OVERLAP,
        t1,
        timedelta(minutes=1) + FEATURE_FINAL_DELAY,
        t1 - LATE_SCAN_LOOKBACK,
    )
    # Verify final-minute filter query passes scalar time bounds (min, max)
    assert len(final_queries) == 1
    fq_sql, fq_args = final_queries[0]
    assert "AND time >= $2 AND time <= $3" in fq_sql
    expected_plan_times = [late_min + timedelta(minutes=i) for i in range(20)]
    assert fq_args == (
        expected_plan_times,
        expected_plan_times[0],
        expected_plan_times[-1],
    )

    # Tick 2 at 10:16:12: inject transient failure on 3rd remaining minute (index 17)
    fail_on_call.append(17)
    t2 = datetime(2026, 12, 21, 10, 16, 12, tzinfo=timezone.utc)
    st2 = await runner.tick_once(now=t2)
    assert "RuntimeError: transient db error" in (st2["last_error"] or "")
    assert len(recomputed_late) == 17  # 2 succeeded, 2 remain pending
    assert st2["backlog_minutes"] == 2
    assert saved_watermarks == []  # watermark still NOT saved!

    # Tick 3 at 10:17:12: finishes the remaining 2 minutes and saves watermark = t1
    t3 = datetime(2026, 12, 21, 10, 17, 12, tzinfo=timezone.utc)
    st3 = await runner.tick_once(now=t3)
    assert len(recomputed_late) == 19
    assert st3["backlog_minutes"] == 0
    assert saved_watermarks == [t1]
    assert [m for m, _ in recomputed_late] == [
        late_min + timedelta(minutes=i) for i in range(19)
    ]

    # Tick 4 at 10:18:12: 2m overlap behind t1 still sees late_rt,
    # MUST deduplicate via _seen_late (no re-recompute!) and advance watermark to t4.
    t4 = datetime(2026, 12, 21, 10, 18, 12, tzinfo=timezone.utc)
    st4 = await runner.tick_once(now=t4)
    assert len(recomputed_late) == 19  # unchanged — no infinite loop!
    assert st4["backlog_minutes"] == 0
    assert saved_watermarks == [t1, t4]


async def test_first_start_without_watermark_saves_now_without_scanning_24h(
    monkeypatch,
):
    saved: list[datetime] = []
    scanned: list[str] = []

    class _Conn:
        async def fetchval(self, sql: str, *args: Any):
            return None  # no stored watermark

        async def execute(self, sql: str, *args: Any):
            if "bn_collector_state" in sql:
                saved.append(
                    datetime.fromisoformat(json.loads(args[1])["receipt_timestamp"])
                )

        async def fetch(self, sql: str, *args: Any):
            scanned.append(sql)
            return []

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _Conn()

    async def fake_compute(pool, minute, *, now, symbols=None):
        return [], {}

    async def fake_catchup(pool, now_dt):
        return []

    async def fake_hourly(pool, now_dt):
        return None

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)

    now = datetime(2026, 12, 21, 10, 15, 12, tzinfo=timezone.utc)
    runner = BinanceFeaturesRunner(_Pool(), _FakeRedis())
    st = await runner.tick_once(now=now)
    assert saved == [now]
    assert scanned == []  # initial 24h REST refill was NOT scanned!
    assert st["backlog_minutes"] == 0


async def test_tick_35s_budget_never_skips_live_or_final_and_stops_catchup_and_late(
    monkeypatch,
):
    now = datetime(2026, 12, 22, 10, 15, 12, tzinfo=timezone.utc)
    live_min = datetime(2026, 12, 22, 10, 14, 0, tzinfo=timezone.utc)
    final_min = datetime(2026, 12, 22, 10, 8, 0, tzinfo=timezone.utc)
    catchup_mins = [
        datetime(2026, 12, 22, 9, 0, 0, tzinfo=timezone.utc) + timedelta(minutes=i)
        for i in range(4)
    ]
    late_mins = [
        (datetime(2026, 12, 22, 8, 0, 0, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
        (datetime(2026, 12, 22, 8, 1, 0, tzinfo=timezone.utc), ("BTC-USDT-SWAP",)),
    ]

    clock_now = [1000.0]
    computed: list[tuple[datetime, tuple[str, ...] | None]] = []

    async def fake_compute(pool, minute, *, now, symbols=None):
        computed.append((minute, tuple(symbols) if symbols else None))
        # Live=20s, final=10s (30s total -> 1 catchup fits, 2nd hits 40s >= 35s)
        clock_now[0] += 20.0 if minute == live_min else 10.0
        return [_fake_row("BTC-USDT-SWAP")], {"BTC-USDT-SWAP": _fake_src(minute)}

    async def fake_catchup(pool, now_dt):
        return catchup_mins

    async def fake_scan(self, now_utc, max_minute):
        return None

    async def fake_hourly(pool, now_dt):
        return None

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)

    assert TICK_BUDGET_SECONDS == 35.0
    runner = BinanceFeaturesRunner(None, _FakeRedis(), clock=lambda: clock_now[0])
    runner._pending_late = list(late_mins)
    st = await runner.tick_once(now=now)

    # Live (20s) + Final (30s) + 1 catch-up (40s >= 35s) stops remaining work
    assert computed == [
        (live_min, None),
        (final_min, None),
        (catchup_mins[0], None),
    ]
    assert st["backlog_minutes"] == 3 + 2
    assert len(runner._pending_late) == 2

    # Even if live alone takes 40s (> 35s), final M-7 is STILL never skipped
    computed.clear()
    clock_now[0] = 2000.0

    async def slow_live(pool, minute, *, now, symbols=None):
        computed.append((minute, tuple(symbols) if symbols else None))
        clock_now[0] += 40.0 if minute == live_min else 5.0
        return [], {}

    monkeypatch.setattr(main_mod, "compute_and_store_minute", slow_live)
    st2 = await runner.tick_once(now=now)
    assert computed == [(live_min, None), (final_min, None)]
    assert st2["backlog_minutes"] == 4 + 2


async def test_run_hourly_refuses_missing_bn_schema_lock_busy_and_chunks(monkeypatch):
    executed: list[tuple[str, tuple[Any, ...]]] = []
    chunks: list[tuple[datetime, datetime]] = []

    class _Conn:
        def __init__(self, *, has_bn: bool, lock_ok: bool = True):
            self.has_bn = has_bn
            self.lock_ok = lock_ok

        def is_in_transaction(self):
            return True

        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql: str, *args: Any):
            executed.append((sql, args))
            if "pg_try_advisory_xact_lock" in sql:
                assert args == (BN_HOURLY_LOCK,)
                return self.lock_ok
            if "to_regclass" in sql:
                return "bn.table" if self.has_bn else None
            return None

        async def execute(self, sql: str, *args: Any):
            executed.append((sql, args))

    class _Pool:
        def __init__(self, *, has_bn: bool, lock_ok: bool = True):
            self.conn = _Conn(has_bn=has_bn, lock_ok=lock_ok)

        @asynccontextmanager
        async def acquire(self):
            yield self.conn

    async def fake_upsert_hours(conn, start, end):
        chunks.append((start, end))
        return {"hours": 4, "rows": 10, "rows_written": 3, "rows_unchanged": 7}

    monkeypatch.setattr(main_mod, "upsert_hours", fake_upsert_hours)
    # Full 24h window after LIVE_HOURLY_START (2026-12-21 12:00..22 12:00)
    now = datetime(2026, 12, 22, 12, 15, tzinfo=timezone.utc)

    # 1) Lock busy -> returns None without running upsert_hours
    assert await run_hourly(_Pool(has_bn=True, lock_ok=False), now) is None
    assert chunks == []

    # 2) Missing bn schema -> raises RuntimeError, never touches search_path/public
    executed.clear()
    with pytest.raises(RuntimeError, match="Missing bn schema tables"):
        await run_hourly(_Pool(has_bn=False), now)
    assert chunks == []
    assert not any("search_path" in sql for sql, _ in executed)

    # 3) Present bn schema -> sets LOCAL search_path = bn, public and runs 6 x 4h chunks
    executed.clear()
    res = await run_hourly(_Pool(has_bn=True), now)
    assert ("SET LOCAL search_path TO bn, public", ()) in executed
    assert len(chunks) == 6
    assert chunks[0] == (
        datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 16, 0, tzinfo=timezone.utc),
    )
    assert chunks[-1] == (
        datetime(2026, 12, 22, 8, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc),
    )
    assert res == {"hours": 24, "rows": 60, "rows_written": 18, "rows_unchanged": 42}

    # 4) Ownership guard: start clamped to LIVE_HOURLY_START (2026-12-21 09:00 UTC)
    chunks.clear()
    await run_hourly(
        _Pool(has_bn=True), datetime(2026, 12, 21, 12, 15, tzinfo=timezone.utc)
    )
    assert chunks == [
        (LIVE_HOURLY_START, datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc))
    ]

    # 5) Ownership guard: end <= LIVE_HOURLY_START -> no-op, never touches DB
    chunks.clear()
    executed.clear()
    noop = await run_hourly(
        _Pool(has_bn=True), datetime(2026, 12, 21, 9, 15, tzinfo=timezone.utc)
    )
    assert noop == {"hours": 0, "rows": 0, "rows_written": 0, "rows_unchanged": 0}
    assert chunks == []
    assert executed == []


async def test_runner_advisory_lock_wait_acquire_tick_and_clean_stop(monkeypatch):
    lock_attempts = [False, True]
    events: list[str] = []

    class _LockConn:
        def __init__(self, *, closed_after_tick: bool = False):
            self.closed = False
            self.closed_after_tick = closed_after_tick

        def is_closed(self):
            return self.closed

        async def fetchval(self, sql: str, *args: Any):
            if "to_regclass" in sql:
                return "bn.table"
            if "pg_try_advisory_lock" in sql:
                assert args == (BN_FEATURES_LOCK,)
                acquired = lock_attempts.pop(0) if lock_attempts else False
                events.append(f"try_lock:{acquired}")
                return acquired
            if "pg_locks" in sql:
                assert args == (BN_FEATURES_LOCK,)
                events.append("check_lock:True")
                return True
            if "pg_advisory_unlock" in sql:
                assert args == (BN_FEATURES_LOCK,)
                events.append("unlock")
                return True
            return None

    class _Pool:
        def __init__(self, conn: _LockConn):
            self.conn = conn

        @asynccontextmanager
        async def acquire(self):
            yield self.conn

    stop = asyncio.Event()
    tick_count = 0

    async def fake_tick(self, *, now=None):
        nonlocal tick_count
        tick_count += 1
        events.append("tick")
        stop.set()
        return {}

    async def fake_sleep(seconds: float):
        events.append(f"sleep:{seconds:.1f}")

    monkeypatch.setattr(BinanceFeaturesRunner, "tick_once", fake_tick)

    now = datetime(2026, 12, 21, 6, 0, 5, tzinfo=timezone.utc)
    runner = BinanceFeaturesRunner(
        _Pool(_LockConn()),
        _FakeRedis(),
        wall_clock=lambda: now,
        sleep=fake_sleep,
    )
    await runner.run(stop)

    assert tick_count == 1
    assert events == [
        "try_lock:False",
        "sleep:5.0",
        "try_lock:True",
        "sleep:7.0",
        "check_lock:True",
        "tick",
        "unlock",
    ]


async def test_runner_stops_cleanly_while_waiting_for_lock_without_unlock():
    events: list[str] = []

    class _Conn:
        async def fetchval(self, sql: str, *args: Any):
            if "to_regclass" in sql:
                return "bn.table"
            if "pg_try_advisory_lock" in sql:
                events.append("try_lock:False")
                return False
            if "pg_advisory_unlock" in sql:
                events.append("unlock")
                return True
            return None

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _Conn()

    stop = asyncio.Event()

    async def fake_sleep(seconds: float):
        events.append("sleep")
        stop.set()

    runner = BinanceFeaturesRunner(_Pool(), _FakeRedis(), sleep=fake_sleep)
    await runner.run(stop)
    assert events == ["try_lock:False", "sleep"]


async def test_runner_raises_when_lock_connection_closes_or_lock_lost_on_server():
    events: list[str] = []

    class _Conn:
        def __init__(self, *, lock_held: bool = True):
            self.closed = False
            self.lock_held = lock_held

        def is_closed(self):
            return self.closed

        async def fetchval(self, sql: str, *args: Any):
            if "to_regclass" in sql:
                return "bn.table"
            if "pg_try_advisory_lock" in sql:
                return True
            if "pg_locks" in sql:
                events.append(f"check_lock:{self.lock_held}")
                return self.lock_held
            if "pg_advisory_unlock" in sql:
                events.append("unlock")
                return True
            return None

    # 1) Local connection closes
    conn = _Conn()

    class _Pool:
        def __init__(self, c):
            self.c = c

        @asynccontextmanager
        async def acquire(self):
            yield self.c

    async def fake_sleep_close(seconds: float):
        conn.closed = True

    runner = BinanceFeaturesRunner(_Pool(conn), _FakeRedis(), sleep=fake_sleep_close)
    with pytest.raises(RuntimeError, match="advisory lock lost"):
        await runner.run(asyncio.Event())
    assert events == ["unlock"]

    # 2) Server dropped advisory lock while client socket still thinks is_closed=False
    events.clear()
    conn2 = _Conn(lock_held=False)

    async def fake_sleep_noop(seconds: float):
        return None

    runner2 = BinanceFeaturesRunner(_Pool(conn2), _FakeRedis(), sleep=fake_sleep_noop)
    with pytest.raises(RuntimeError, match="advisory lock lost"):
        await runner2.run(asyncio.Event())
    assert events == ["check_lock:False", "unlock"]


async def test_tick_survives_redis_failure(monkeypatch):
    async def fake_compute(pool, minute, *, now, symbols=None):
        return [_fake_row("BTC-USDT-SWAP")], {"BTC-USDT-SWAP": _fake_src(minute)}

    async def fake_catchup(pool, now_dt):
        return []

    async def fake_scan(self, now_utc, max_minute):
        return None

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)

    runner = BinanceFeaturesRunner(None, _FakeRedis(fail=True))
    status = await runner.tick_once(
        now=datetime(2026, 12, 21, 6, 5, 12, tzinfo=timezone.utc)
    )
    assert status["coins"] == 1
    assert status["last_error"] is None


def test_cli_audit_exit_codes_and_no_compare_okx(monkeypatch, capsys):
    class _FakePool:
        async def close(self):
            pass

    async def fake_make_pool(settings):
        return _FakePool()

    monkeypatch.setattr(main_mod, "_make_pool", fake_make_pool)
    monkeypatch.setattr(main_mod, "configure_logging", lambda level: None)

    async def fake_audit_ok(pool, n, *, seed=None):
        assert n == 3 and seed == 7
        return {"minutes_checked": 3, "rows_checked": 10, "differences": {}}

    monkeypatch.setattr(main_mod, "audit_final_minutes", fake_audit_ok)
    with pytest.raises(SystemExit) as exc_ok:
        main_mod.main(["--audit", "3", "--seed", "7"])
    assert exc_ok.value.code == 0
    assert json.loads(capsys.readouterr().out)["differences"] == {}

    async def fake_audit_diff(pool, n, *, seed=None):
        return {"minutes_checked": 1, "rows_checked": 1, "differences": {"cvd": 1}}

    monkeypatch.setattr(main_mod, "audit_final_minutes", fake_audit_diff)
    with pytest.raises(SystemExit) as exc_bad:
        main_mod.main(["--audit", "1"])
    assert exc_bad.value.code == 1

    # --compare-okx removed per user decision
    with pytest.raises(SystemExit) as exc_removed:
        main_mod.main(["--compare-okx"])
    assert exc_removed.value.code == 2


async def test_recompute_final_minutes_reuses_audit_skips_pre_live_counts_changed(
    monkeypatch,
):
    pre_live = LIVE_MINUTE_START - timedelta(minutes=2)
    m0 = LIVE_MINUTE_START
    m1 = LIVE_MINUTE_START + timedelta(minutes=1)
    m2 = LIVE_MINUTE_START + timedelta(minutes=2)  # == end, excluded

    stored_by_minute = {
        pre_live: [_full_row("BTC-USDT-SWAP", pre_live)],
        m0: [
            _full_row("BTC-USDT-SWAP", m0, account_ls_status="STALE"),
            _full_row("ETH-USDT-SWAP", m0, account_ls_status="VALID"),
        ],
        m1: [
            _full_row("BTC-USDT-SWAP", m1, account_ls_status="VALID"),
        ],
        m2: [_full_row("BTC-USDT-SWAP", m2, account_ls_status="STALE")],
    }
    conn = _AuditConn(
        raw_min=pre_live,
        feat_min=pre_live,
        candidates=[pre_live, m0, m1, m2],
        stored_by_minute=stored_by_minute,
    )
    pool = _AuditPool(conn)
    calls: list[tuple[datetime, bool | None]] = []

    async def fake_compute(pool_arg, minute, *, now=None, final=None, symbols=None):
        assert pool_arg is pool
        assert now is None
        assert symbols is None
        calls.append((minute, final))
        if minute == m0:
            # BTC changes (STALE -> VALID), ETH unchanged (revision_count ignored)
            return [
                _full_row(
                    "BTC-USDT-SWAP",
                    m0,
                    account_ls_status="VALID",
                    revision_count=1,
                ),
                _full_row(
                    "ETH-USDT-SWAP",
                    m0,
                    account_ls_status="VALID",
                    revision_count=9,
                ),
            ], {}
        # m1: unchanged
        return [_full_row("BTC-USDT-SWAP", m1, account_ls_status="VALID")], {}

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)

    report = await recompute_final_minutes(pool, pre_live - timedelta(minutes=5), m2)
    assert calls == [(m0, True), (m1, True)]
    assert report == {
        "minutes_recomputed": 2,
        "rows_checked": 3,
        "rows_changed": 1,
    }
    # Reused the exact audit minute-list SQL (no new SQL statements).
    assert any(
        "DISTINCT time FROM bn.market_features_1m" in sql for sql, _ in conn.queries
    )

    # Empty / inverted range is a no-op.
    calls.clear()
    empty = await recompute_final_minutes(pool, m2, m0)
    assert empty == {"minutes_recomputed": 0, "rows_checked": 0, "rows_changed": 0}
    assert calls == []


def test_cli_recompute_parses_utc_prints_summary_and_validates(monkeypatch, capsys):
    class _FakePool:
        async def close(self):
            pass

    async def fake_make_pool(settings):
        return _FakePool()

    monkeypatch.setattr(main_mod, "_make_pool", fake_make_pool)
    monkeypatch.setattr(main_mod, "configure_logging", lambda level: None)

    seen: list[tuple[datetime, datetime]] = []

    async def fake_recompute(pool, start, end):
        seen.append((start, end))
        return {"minutes_recomputed": 2, "rows_checked": 10, "rows_changed": 4}

    monkeypatch.setattr(main_mod, "recompute_final_minutes", fake_recompute)
    with pytest.raises(SystemExit) as exc_ok:
        main_mod.main(
            ["--recompute", "2026-12-21T09:00:00Z", "2026-12-21T11:00:00+00:00"]
        )
    assert exc_ok.value.code == 0
    assert seen == [
        (
            datetime(2026, 12, 21, 9, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 12, 21, 11, 0, 0, tzinfo=timezone.utc),
        )
    ]
    out = json.loads(capsys.readouterr().out)
    assert out == {"minutes_recomputed": 2, "rows_checked": 10, "rows_changed": 4}

    # Naive timestamps rejected
    with pytest.raises(SystemExit) as exc_naive:
        main_mod.main(["--recompute", "2026-12-21T09:00:00", "2026-12-21T11:00:00Z"])
    assert exc_naive.value.code == 2

    # Mutually exclusive with --audit
    with pytest.raises(SystemExit) as exc_both:
        main_mod.main(
            [
                "--audit",
                "1",
                "--recompute",
                "2026-12-21T09:00:00Z",
                "2026-12-21T11:00:00Z",
            ]
        )
    assert exc_both.value.code == 2


def _stub_clean_tick(monkeypatch, *, catchup: list[datetime] | None = None) -> None:
    async def fake_compute(pool, minute, *, now, symbols=None):
        return [_fake_row("BTC-USDT-SWAP")], {"BTC-USDT-SWAP": _fake_src(minute)}

    async def fake_catchup(pool, now_dt):
        return list(catchup or [])

    async def fake_scan(self, now_utc, max_minute):
        return None

    async def fake_hourly(pool, now_dt):
        return None

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)


async def test_integrity_triggers_only_on_scheduled_minutes_and_once_per_minute(
    monkeypatch,
):
    assert INTEGRITY_SCHEDULE_MINUTES == frozenset({2, 17, 32, 47})
    _stub_clean_tick(monkeypatch)
    calls: list[datetime] = []

    async def fake_integrity(pool, redis, *, now=None):
        calls.append(now)
        return {"ok": True}

    runner = BinanceFeaturesRunner(
        "pool", _FakeRedis(), integrity_runner=fake_integrity
    )

    # Non-scheduled minutes (1, 16, 31, 46) must NOT trigger.
    for minute in (1, 16, 31, 46):
        ts = datetime(2026, 12, 21, 10, minute, 12, tzinfo=timezone.utc)
        st = await runner.tick_once(now=ts)
        assert st["backlog_minutes"] == 0
        await asyncio.sleep(0)
    assert calls == []

    # Scheduled minutes (2, 17, 32, 47) MUST trigger once each.
    expected: list[datetime] = []
    for minute in (2, 17, 32, 47):
        ts = datetime(2026, 12, 21, 10, minute, 12, tzinfo=timezone.utc)
        expected.append(ts)
        st = await runner.tick_once(now=ts)
        assert st["backlog_minutes"] == 0
        assert runner._integrity_task is not None
        await runner._integrity_task
        # Calling tick_once again in the same minute must NOT re-trigger.
        await runner.tick_once(now=ts + timedelta(seconds=5))
        await asyncio.sleep(0)

    assert calls == expected


async def test_integrity_skips_when_backlog_from_catchup_or_late_klines(monkeypatch):
    # 1) Catch-up backlog > 0 (more than CATCHUP_PER_TICK=5 pending)
    catchup = [
        datetime(2026, 12, 21, 9, i, 0, tzinfo=timezone.utc)
        for i in range(CATCHUP_PER_TICK + 2)
    ]
    _stub_clean_tick(monkeypatch, catchup=catchup)
    calls: list[datetime] = []

    async def fake_integrity(pool, redis, *, now=None):
        calls.append(now)

    runner = BinanceFeaturesRunner(
        "pool", _FakeRedis(), integrity_runner=fake_integrity
    )
    t_sched = datetime(2026, 12, 21, 10, 17, 12, tzinfo=timezone.utc)
    st_catchup = await runner.tick_once(now=t_sched)
    assert st_catchup["backlog_minutes"] == 2
    await asyncio.sleep(0)
    assert calls == []
    assert runner._integrity_task is None

    # 2) Pending late klines backlog > 0 (more than LATE_MINUTES_PER_TICK=15 pending)
    _stub_clean_tick(monkeypatch, catchup=[])
    runner._pending_late = [
        (datetime(2026, 12, 21, 9, i, 0, tzinfo=timezone.utc), ("BTC-USDT-SWAP",))
        for i in range(LATE_MINUTES_PER_TICK + 1)
    ]
    st_late = await runner.tick_once(now=t_sched)
    assert st_late["backlog_minutes"] == 1
    await asyncio.sleep(0)
    assert calls == []
    assert runner._integrity_task is None

    # Unit check on helper directly
    assert not should_run_integrity(
        t_sched.replace(second=0), 1, last_minute=None, running=False
    )
    assert should_run_integrity(
        t_sched.replace(second=0), 0, last_minute=None, running=False
    )
    assert not should_run_integrity(
        t_sched.replace(second=0),
        0,
        last_minute=None,
        running=False,
        tick_failed=True,
    )


async def test_integrity_skips_when_tick_failed_even_with_zero_backlog(monkeypatch):
    calls: list[datetime] = []
    should_fail = [True]

    async def flaky_compute(pool, minute, *, now, symbols=None):
        if should_fail[0]:
            raise RuntimeError("db blip")
        return [_fake_row("BTC-USDT-SWAP")], {"BTC-USDT-SWAP": _fake_src(minute)}

    async def fake_catchup(pool, now_dt):
        return []

    async def fake_scan(self, now_utc, max_minute):
        return None

    async def fake_hourly(pool, now_dt):
        return None

    async def fake_integrity(pool, redis, *, now=None):
        calls.append(now)

    monkeypatch.setattr(main_mod, "compute_and_store_minute", flaky_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)
    monkeypatch.setattr(main_mod, "run_hourly", fake_hourly)

    runner = BinanceFeaturesRunner(
        "pool", _FakeRedis(), integrity_runner=fake_integrity
    )

    # Scheduled minute where tick_once fails with backlog_minutes == 0: MUST NOT launch
    t_fail = datetime(2026, 12, 21, 10, 17, 12, tzinfo=timezone.utc)
    st_fail = await runner.tick_once(now=t_fail)
    assert st_fail["backlog_minutes"] == 0
    assert "RuntimeError: db blip" in (st_fail["last_error"] or "")
    await asyncio.sleep(0)
    assert calls == []
    assert runner._integrity_task is None
    assert runner._last_integrity_minute is None

    # Subsequent healthy scheduled minute MUST still launch even though historical
    # runner.last_error remains populated from the earlier failed tick.
    should_fail[0] = False
    t_ok = datetime(2026, 12, 21, 10, 32, 12, tzinfo=timezone.utc)
    st_ok = await runner.tick_once(now=t_ok)
    assert st_ok["backlog_minutes"] == 0
    assert st_ok["last_error"] is not None
    assert runner._integrity_task is not None
    await runner._integrity_task
    assert calls == [t_ok]


async def test_integrity_overlap_guard_does_not_delay_tick_and_cancels_on_shutdown(
    monkeypatch,
):
    _stub_clean_tick(monkeypatch)
    started = asyncio.Event()
    release = asyncio.Event()
    calls: list[datetime] = []

    async def slow_integrity(pool, redis, *, now=None):
        calls.append(now)
        started.set()
        await release.wait()

    runner = BinanceFeaturesRunner(
        "pool", _FakeRedis(), integrity_runner=slow_integrity
    )

    t1 = datetime(2026, 12, 21, 10, 2, 12, tzinfo=timezone.utc)
    st1 = await runner.tick_once(now=t1)
    assert st1["backlog_minutes"] == 0
    first_task = runner._integrity_task
    assert first_task is not None and not first_task.done()
    await asyncio.wait_for(started.wait(), timeout=1.0)

    # Next scheduled minute while first check is still running: skips without waiting!
    t2 = datetime(2026, 12, 21, 10, 17, 12, tzinfo=timezone.utc)
    st2 = await asyncio.wait_for(runner.tick_once(now=t2), timeout=1.0)
    assert st2["backlog_minutes"] == 0
    assert calls == [t1]
    assert runner._integrity_task is first_task

    # Release first task; subsequent scheduled minute launches cleanly.
    release.set()
    await first_task
    t3 = datetime(2026, 12, 21, 10, 32, 12, tzinfo=timezone.utc)
    await runner.tick_once(now=t3)
    assert runner._integrity_task is not None
    await runner._integrity_task
    assert calls == [t1, t3]

    # Shutdown in run() cancels an in-flight integrity task before unlocking.
    events: list[str] = []
    hang_started = asyncio.Event()
    block = asyncio.Event()
    cancelled = asyncio.Event()

    async def hang_integrity(pool, redis, *, now=None):
        hang_started.set()
        try:
            await block.wait()
        except asyncio.CancelledError:
            cancelled.set()
            events.append("integrity_cancelled")
            raise

    class _LockConn:
        def is_closed(self):
            return False

        async def fetchval(self, sql: str, *args: Any):
            if "to_regclass" in sql:
                return "bn.table"
            if "pg_try_advisory_lock" in sql or "pg_locks" in sql:
                return True
            if "pg_advisory_unlock" in sql:
                events.append("unlock")
                return True
            return None

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _LockConn()

    stop = asyncio.Event()
    t_run = datetime(2026, 12, 21, 10, 47, 12, tzinfo=timezone.utc)
    runner_stop = BinanceFeaturesRunner(
        _Pool(),
        _FakeRedis(),
        wall_clock=lambda: t_run,
        sleep=lambda _s: asyncio.sleep(0),
        integrity_runner=hang_integrity,
    )
    orig_tick = runner_stop.tick_once

    async def tick_and_stop(*, now=None):
        res = await orig_tick(now=now)
        await asyncio.wait_for(hang_started.wait(), timeout=1.0)
        stop.set()
        return res

    monkeypatch.setattr(runner_stop, "tick_once", tick_and_stop)
    await runner_stop.run(stop)
    assert cancelled.is_set()
    assert events == ["integrity_cancelled", "unlock"]


async def test_integrity_failure_never_breaks_tick_or_future_ticks(monkeypatch):
    _stub_clean_tick(monkeypatch)
    attempts: list[datetime] = []

    async def flaky_integrity(pool, redis, *, now=None):
        attempts.append(now)
        if len(attempts) == 1:
            raise RuntimeError("integrity boom")

    runner = BinanceFeaturesRunner(
        "pool", _FakeRedis(), integrity_runner=flaky_integrity
    )

    t1 = datetime(2026, 12, 21, 10, 2, 12, tzinfo=timezone.utc)
    st1 = await runner.tick_once(now=t1)
    assert st1["last_error"] is None
    assert runner._integrity_task is not None
    # Background wrapper catches the exception without propagating it.
    await runner._integrity_task
    assert runner._integrity_task.done()
    assert runner._integrity_task.exception() is None
    assert runner.last_error is None

    # Next regular tick and next scheduled integrity tick both work cleanly.
    t2 = datetime(2026, 12, 21, 10, 3, 12, tzinfo=timezone.utc)
    st2 = await runner.tick_once(now=t2)
    assert st2["coins"] == 1
    assert st2["last_error"] is None

    t3 = datetime(2026, 12, 21, 10, 17, 12, tzinfo=timezone.utc)
    st3 = await runner.tick_once(now=t3)
    assert st3["last_error"] is None
    await runner._integrity_task
    assert attempts == [t1, t3]


async def test_quality_overview_reads_venue_prefixed_integrity_runs():
    now = datetime(2026, 12, 21, 12, 20, 0, tzinfo=timezone.utc)
    bn_run = {
        "time": (now - timedelta(minutes=3)).isoformat(),
        "finished": (now - timedelta(minutes=2, seconds=58)).isoformat(),
        "failures": {
            "missing_oi": {
                "count": 2,
                "symbols": ["BTC-USDT-SWAP"],
                "minutes": [(now - timedelta(minutes=15)).isoformat()],
            }
        },
        "errors": {},
        "durations_ms": {"missing_candles": 120.5, "missing_oi": 45.0},
        "checks": ["missing_candles", "missing_oi"],
        "queue": None,
    }
    okx_run = {
        "time": (now - timedelta(minutes=5)).isoformat(),
        "finished": (now - timedelta(minutes=4, seconds=59)).isoformat(),
        "failures": {},
        "errors": {},
        "durations_ms": {"missing_candles": 80.0},
        "checks": ["missing_candles"],
        "queue": None,
    }

    empty_queue = {
        "feature": {
            "symbols": 0,
            "minutes": 0,
            "oldest_minute": None,
            "oldest_pending_since": None,
        },
        "basis": {"rows": 0, "oldest": None},
        "cvd": {"rows": 0, "oldest_day": None},
        "liquidation": {"rows": 0, "oldest_pending_since": None},
    }

    async def _fetchrow(sql, *, timeout):
        key = next(k for k, q in QUEUE_QUERIES.items() if sql == q)
        return empty_queue[key]

    db = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=_fetchrow),
        fetchval=AsyncMock(return_value=0),
        fetch=AsyncMock(return_value=[]),
    )

    class _OverviewRedis:
        def __init__(self, lists: dict[str, list[str]]):
            self.lists = lists
            self.lrange_calls: list[tuple[str, int, int]] = []
            self.values: dict[str, str] = {}

        async def get(self, key: str):
            return self.values.get(key)

        async def set(self, key: str, value: str, *, ex: int | None = None):
            self.values[key] = value

        async def lrange(self, key: str, start: int, end: int):
            self.lrange_calls.append((key, start, end))
            return list(self.lists.get(key, []))

    redis = _OverviewRedis(
        {
            "binance:integrity:runs": [json.dumps(bn_run)],
            "integrity:runs": [json.dumps(okx_run)],
        }
    )

    bn_res = await quality_overview_mod.quality_overview(
        db, redis, now, venue="binance"
    )
    assert bn_res.degraded is False
    assert ("binance:integrity:runs", 0, 95) in redis.lrange_calls
    assert bn_res.integrity.runs is not None
    assert len(bn_res.integrity.runs) == 1
    assert bn_res.integrity.latest == bn_res.integrity.runs[0]
    assert bn_res.integrity.latest.failures == bn_run["failures"]
    assert bn_res.integrity.latest.queue is None

    okx_res = await quality_overview_mod.quality_overview(db, redis, now, venue="okx")
    assert okx_res.degraded is False
    assert ("integrity:runs", 0, 95) in redis.lrange_calls
    assert okx_res.integrity.runs is not None
    assert len(okx_res.integrity.runs) == 1
    assert okx_res.integrity.latest is not None
    assert okx_res.integrity.latest.failures == {}

    # Empty binance list returns empty runs and latest=None (not degraded)
    empty_redis = _OverviewRedis({})
    empty_res = await quality_overview_mod.quality_overview(
        db, empty_redis, now, venue="binance"
    )
    assert empty_res.degraded is False
    assert empty_redis.lrange_calls == [("binance:integrity:runs", 0, 95)]
    assert empty_res.integrity.runs == []
    assert empty_res.integrity.latest is None

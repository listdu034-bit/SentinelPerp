"""Pure unit tests for Step S5 Binance feature loop (no DB, no network, no skips)."""

from __future__ import annotations

import asyncio
import json
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from backend.binance import features_main as main_mod
from backend.binance.features import BN_FEATURES_LOCK, BN_HOURLY_LOCK
from backend.binance.features_main import (
    CATCHUP_PER_TICK,
    LATE_MINUTES_PER_TICK,
    LATE_SCAN_LOOKBACK,
    STATUS_KEY,
    STATUS_TTL,
    WATERMARK_KEY,
    WATERMARK_OVERLAP,
    BinanceFeaturesRunner,
    find_catchup_minutes,
    late_kline_recompute_plan,
    run_hourly,
    seconds_until_minute_offset,
    status_summary,
)
from backend.features.invalidation import FEATURE_FINAL_DELAY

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
    forbidden = {
        "backend.binance.main",
        "backend.binance.refill",
        "backend.binance.ingest",
        "backend.binance.rest",
        "backend.binance.feeds",
    }
    assert forbidden.isdisjoint(sys.modules)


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
    t_afternoon = datetime(2026, 12, 20, 22, 0, tzinfo=timezone.utc)
    # 3) Near-midnight late kline (23:30) crosses into next day up to 00:29 (+59m vol)
    t_night = datetime(2026, 12, 20, 23, 30, tzinfo=timezone.utc)
    # 4) Kline after cap is ignored
    t_future = datetime(2026, 12, 21, 1, 5, tzinfo=timezone.utc)
    cap_next = datetime(2026, 12, 21, 1, 0, tzinfo=timezone.utc)
    plan = late_kline_recompute_plan(
        [
            ("BTC-USDT-SWAP", t_night),
            ("ETH-USDT-SWAP", t_afternoon),
            ("SOL-USDT-SWAP", t_future),
        ],
        max_minute=cap_next,
    )
    by_min = dict(plan)
    assert by_min[datetime(2026, 12, 20, 22, 0, tzinfo=timezone.utc)] == (
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 20, 23, 29, tzinfo=timezone.utc)] == (
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 20, 23, 30, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 20, 23, 59, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
    )
    assert by_min[datetime(2026, 12, 21, 0, 29, tzinfo=timezone.utc)] == (
        "BTC-USDT-SWAP",
    )
    assert datetime(2026, 12, 21, 0, 30, tzinfo=timezone.utc) not in by_min
    assert all("SOL-USDT-SWAP" not in syms for _, syms in plan)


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
    m1 = datetime(2026, 12, 21, 4, 0, tzinfo=timezone.utc)
    m2 = datetime(2026, 12, 21, 4, 1, tzinfo=timezone.utc)

    class _Conn:
        async def fetch(self, sql: str, *args: Any):
            captured.append((sql, args))
            return [{"time": m1}, {"time": m2}]

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield _Conn()

    now = datetime(2026, 12, 21, 6, 15, 12, tzinfo=timezone.utc)
    res = await find_catchup_minutes(_Pool(), now)
    assert res == [m1, m2]
    sql, args = captured[0]
    assert "public.bn_kline_1m" in sql
    assert "bn.market_features_1m" in sql
    assert "ORDER BY k.time ASC" in sql
    assert args == (
        datetime(2026, 12, 20, 6, 15, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 6, 8, tzinfo=timezone.utc),
    )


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

    ticks = iter([100.0, 102.25, 200.0, 200.5])
    redis = _FakeRedis()
    runner = BinanceFeaturesRunner(
        None, redis, clock=lambda: next(ticks), wall_clock=lambda: now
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
    wm_init = datetime(2026, 12, 21, 6, 10, 0, tzinfo=timezone.utc)
    state: dict[str, str] = {
        WATERMARK_KEY: json.dumps({"receipt_timestamp": wm_init.isoformat()})
    }
    saved_watermarks: list[datetime] = []
    scan_queries: list[tuple[str, tuple[Any, ...]]] = []

    late_rt = datetime(2026, 12, 21, 6, 14, 30, tzinfo=timezone.utc)
    # 20 minutes before live_min - 1m => 20 affected minutes => 2 ticks (15 + 5)
    late_min = datetime(2026, 12, 21, 5, 54, 0, tzinfo=timezone.utc)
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

    redis = _FakeRedis()
    runner = BinanceFeaturesRunner(_Pool(), redis)

    # Tick 1 at 06:15:12 -> live_min=06:14, max_minute=06:13 -> 05:54..06:13 (20 mins)
    t1 = datetime(2026, 12, 21, 6, 15, 12, tzinfo=timezone.utc)
    st1 = await runner.tick_once(now=t1)
    assert len(recomputed_late) == LATE_MINUTES_PER_TICK
    assert all(syms == ("BTC-USDT-SWAP",) for _, syms in recomputed_late)
    assert st1["backlog_minutes"] == 5
    # Watermark MUST NOT be saved while 5 late minutes remain!
    assert saved_watermarks == []
    # Verify scan query used 2m overlap, 7m delay, and 25h lookback
    _, q_args = scan_queries[0]
    assert q_args == (
        wm_init - WATERMARK_OVERLAP,
        t1,
        timedelta(minutes=1) + FEATURE_FINAL_DELAY,
        t1 - LATE_SCAN_LOOKBACK,
    )

    # Tick 2 at 06:16:12: inject transient failure on 3rd remaining minute (index 17)
    fail_on_call.append(17)
    t2 = datetime(2026, 12, 21, 6, 16, 12, tzinfo=timezone.utc)
    st2 = await runner.tick_once(now=t2)
    assert "RuntimeError: transient db error" in (st2["last_error"] or "")
    assert len(recomputed_late) == 17  # 2 succeeded, 3 remain pending
    assert st2["backlog_minutes"] == 3
    assert saved_watermarks == []  # watermark still NOT saved!

    # Tick 3 at 06:17:12: finishes the remaining 3 minutes and saves watermark = t1
    t3 = datetime(2026, 12, 21, 6, 17, 12, tzinfo=timezone.utc)
    st3 = await runner.tick_once(now=t3)
    assert len(recomputed_late) == 20
    assert st3["backlog_minutes"] == 0
    assert saved_watermarks == [t1]
    assert [m for m, _ in recomputed_late] == [
        late_min + timedelta(minutes=i) for i in range(20)
    ]

    # Tick 4 at 06:18:12: 2m overlap behind t1 (06:13:12) still sees late_rt (06:14:30),
    # MUST deduplicate via _seen_late (no re-recompute!) and advance watermark to t4.
    t4 = datetime(2026, 12, 21, 6, 18, 12, tzinfo=timezone.utc)
    st4 = await runner.tick_once(now=t4)
    assert len(recomputed_late) == 20  # unchanged — no infinite loop!
    assert st4["backlog_minutes"] == 0
    assert saved_watermarks == [t1, t4]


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
    now = datetime(2026, 12, 21, 12, 15, tzinfo=timezone.utc)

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
        datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc),
    )
    assert chunks[-1] == (
        datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc),
    )
    assert res == {"hours": 24, "rows": 60, "rows_written": 18, "rows_unchanged": 42}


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


async def test_runner_raises_when_lock_connection_closes_and_unlocks():
    events: list[str] = []

    class _Conn:
        def __init__(self):
            self.closed = False

        def is_closed(self):
            return self.closed

        async def fetchval(self, sql: str, *args: Any):
            if "to_regclass" in sql:
                return "bn.table"
            if "pg_try_advisory_lock" in sql:
                return True
            if "pg_advisory_unlock" in sql:
                events.append("unlock")
                return True
            return None

    conn = _Conn()

    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield conn

    async def fake_sleep(seconds: float):
        conn.closed = True

    runner = BinanceFeaturesRunner(_Pool(), _FakeRedis(), sleep=fake_sleep)
    with pytest.raises(RuntimeError, match="advisory lock lost"):
        await runner.run(asyncio.Event())
    assert events == ["unlock"]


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

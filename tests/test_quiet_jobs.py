"""Tests for retired job flags, API log noise filters, and collector status throttle."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.collector import books
from backend.config.settings import Settings
from backend.features import runtime as rt_mod
from backend.features.runtime import (
    FEATURE_SUMMARY_LOG_INTERVAL_SECONDS,
    M2Runtime,
    _feature_tick_has_anomaly,
)
from backend.utils.logger import (
    QUIET_APSCHEDULER_LOGGERS,
    PollingAccessLogFilter,
    StatusLogThrottle,
    configure_api_logging,
)


def _access_record(method: str, path: str, status: int, *, as_msg: bool = False):
    if as_msg:
        return logging.LogRecord(
            name="uvicorn.access",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg=f'127.0.0.1:1234 - "{method} {path} HTTP/1.1" {status}',
            args=(),
            exc_info=None,
        )
    return logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg='%s - "%s %s HTTP/%s" %d',
        args=("127.0.0.1:1234", method, path, "1.1", status),
        exc_info=None,
    )


def test_polling_access_log_filter_drops_routine_gets_and_keeps_errors_and_writes():
    flt = PollingAccessLogFilter()

    dropped = [
        ("GET", "/api/desk", 200),
        ("GET", "/api/desk", 304),
        ("GET", "/api/desk/live/BTC-USDT-SWAP", 200),
        ("GET", "/api/desk/chart/ETH-USDT-SWAP?bar=1H", 200),
        ("GET", "/api/picks/slots", 200),
        ("GET", "/api/picks/history?days=14&track=r1", 200),
        ("GET", "/api/picks/case-signals", 200),
        ("GET", "/api/exchanges/okx/bot/jev?env=demo", 200),
        ("GET", "/api/v1/market", 200),
        ("GET", "/api/status", 200),
        ("GET", "/api/status/pipeline", 200),
        ("GET", "/api/v1/status", 200),
        ("GET", "/api/v1/status/pipeline", 200),
        ("GET", "/health", 200),
    ]
    for method, path, status in dropped:
        assert flt.filter(_access_record(method, path, status)) is False
        assert flt.filter(_access_record(method, path, status, as_msg=True)) is False

    kept = [
        ("GET", "/api/desk", 500),
        ("GET", "/api/desk/live/BTC-USDT-SWAP", 503),
        ("GET", "/api/picks/slots", 401),
        ("GET", "/api/exchanges/okx/bot/jev?env=demo", 404),
        ("GET", "/health", 503),
        ("PUT", "/api/exchanges/okx/bot/jev?env=demo", 200),
        ("POST", "/api/exchanges/okx/bot/jev/stop?env=demo", 200),
        ("POST", "/api/settings/jev-config", 200),
        ("DELETE", "/api/settings/jev-config", 204),
        ("GET", "/api/library/cycles", 200),
        ("GET", "/users/me", 200),
        ("GET", "/api/desk", 302),
    ]
    for method, path, status in kept:
        assert flt.filter(_access_record(method, path, status)) is True
        assert flt.filter(_access_record(method, path, status, as_msg=True)) is True


def test_configure_api_logging_quiets_apscheduler_and_adds_single_access_filter():
    access_logger = logging.getLogger("uvicorn.access")
    orig_filters = list(access_logger.filters)
    orig_levels = {n: logging.getLogger(n).level for n in QUIET_APSCHEDULER_LOGGERS}
    try:
        access_logger.filters = [
            f
            for f in access_logger.filters
            if not isinstance(f, PollingAccessLogFilter)
        ]
        configure_api_logging("INFO")
        configure_api_logging("INFO")  # idempotent
        for name in QUIET_APSCHEDULER_LOGGERS:
            assert logging.getLogger(name).level == logging.WARNING
        matching = [
            f for f in access_logger.filters if isinstance(f, PollingAccessLogFilter)
        ]
        assert len(matching) == 1
    finally:
        access_logger.filters = orig_filters
        for name, level in orig_levels.items():
            logging.getLogger(name).setLevel(level)


def test_feature_tick_anomaly_detection():
    clean = dict(
        scheduled=5,
        completed_count=5,
        exhausted=False,
        dirty_rows={"recent": 0, "history": 0},
        liquidation_dirty_rows=0,
        basis_backlog={
            "queue_size": 0,
            "oldest_pending_since": None,
            "cleanup_deleted": 0,
            "no_feature": 0,
            "not_in_catalog": 0,
        },
        liquidation_backlog={
            "queue_size": 0,
            "oldest_pending_since": None,
            "cleanup_deleted": 0,
            "no_feature": 0,
            "not_in_catalog": 0,
        },
        cvd_stats={
            "markers": 0,
            "rows": 0,
            "remaining": 0,
            "oldest_day": None,
            "newest_day_remaining": 0,
        },
    )
    assert _feature_tick_has_anomaly(**clean) is False
    assert _feature_tick_has_anomaly(**{**clean, "exhausted": True}) is True
    assert _feature_tick_has_anomaly(**{**clean, "completed_count": 4}) is True
    dirty_case = {**clean, "dirty_rows": {"recent": 1, "history": 0}}
    assert _feature_tick_has_anomaly(**dirty_case) is True
    assert _feature_tick_has_anomaly(**{**clean, "liquidation_dirty_rows": 2}) is True
    assert (
        _feature_tick_has_anomaly(
            **{
                **clean,
                "basis_backlog": {
                    **clean["basis_backlog"],
                    "oldest_pending_since": datetime(2026, 12, 18, tzinfo=timezone.utc),
                },
            }
        )
        is True
    )
    assert (
        _feature_tick_has_anomaly(
            **{**clean, "cvd_stats": {**clean["cvd_stats"], "remaining": 3}}
        )
        is True
    )


@pytest.mark.asyncio
async def test_feature_tick_summary_throttle_and_anomaly_passthrough(
    monkeypatch, caplog
):
    now_clock = [1000.0]
    monkeypatch.setattr(rt_mod, "monotonic", lambda: now_clock[0])

    runtime = M2Runtime(None, None, Settings(_env_file=None))

    async def noop_job(name, callback, *, with_connection=False):
        return None

    monkeypatch.setattr(runtime, "_job", noop_job)

    with caplog.at_level(logging.INFO, logger=rt_mod.log.name):
        # First tick logs immediately.
        await runtime.feature_tick()
        assert sum("feature_tick_summary" in r.message for r in caplog.records) == 1

        # Second normal tick 60s later is suppressed.
        now_clock[0] += 60.0
        await runtime.feature_tick()
        assert sum("feature_tick_summary" in r.message for r in caplog.records) == 1

        # Anomaly (basis backlog > 0) logs immediately even 10s later.
        now_clock[0] += 10.0
        runtime.basis_backlog = {"queue_size": 3, "oldest_pending_since": None}
        await runtime.feature_tick()
        assert sum("feature_tick_summary" in r.message for r in caplog.records) == 2

        # Clear anomaly -> normal tick 60s later is suppressed again.
        runtime.basis_backlog = {"queue_size": 0, "oldest_pending_since": None}
        now_clock[0] += 60.0
        await runtime.feature_tick()
        assert sum("feature_tick_summary" in r.message for r in caplog.records) == 2

        # After 15 minutes (900s), normal tick logs again.
        now_clock[0] += FEATURE_SUMMARY_LOG_INTERVAL_SECONDS
        await runtime.feature_tick()
        assert sum("feature_tick_summary" in r.message for r in caplog.records) == 3


@pytest.mark.asyncio
async def test_pipeline_hours_quiet_when_nothing_refreshed_and_logs_on_work_or_error(
    monkeypatch, caplog
):
    class FakeConn:
        async def fetchrow(self, sql, *args, **kwargs):
            ts = datetime(2026, 12, 18, 7, 0, tzinfo=timezone.utc)
            return {"latest_minute": ts, "latest_final_minute": ts}

    runtime = M2Runtime(None, None, Settings(_env_file=None), redis=object())

    async def fake_job(name, callback, *, with_connection=False):
        await callback(FakeConn())

    monkeypatch.setattr(runtime, "_job", fake_job)

    # Case 1: refreshed == 0, failed == 0 -> quiet (no INFO log).
    async def warm_noop(db, redis, result, stats):
        stats["skipped"] = 24

    monkeypatch.setattr(rt_mod, "warm_hours", warm_noop)
    with caplog.at_level(logging.INFO, logger=rt_mod.log.name):
        await runtime.pipeline_hours_tick()
    assert not any("pipeline_hours_warm" in r.message for r in caplog.records)

    # Case 2: refreshed > 0 -> logs INFO.
    caplog.clear()

    async def warm_one(db, redis, result, stats):
        stats["refreshed"] = 1
        stats["skipped"] = 23

    monkeypatch.setattr(rt_mod, "warm_hours", warm_one)
    with caplog.at_level(logging.INFO, logger=rt_mod.log.name):
        await runtime.pipeline_hours_tick()
    warm_hits = [
        r for r in caplog.records if "pipeline_hours_warm refreshed=1" in r.message
    ]
    assert len(warm_hits) == 1

    # Case 3: failed > 0 -> logs warning AND INFO summary.
    caplog.clear()

    async def warm_fail(db, redis, result, stats):
        raise RuntimeError("redis down")

    monkeypatch.setattr(rt_mod, "warm_hours", warm_fail)
    with caplog.at_level(logging.INFO, logger=rt_mod.log.name):
        await runtime.pipeline_hours_tick()
    assert any("pipeline_hours_warm_failed" in r.message for r in caplog.records)
    assert any("pipeline_hours_warm refreshed=0" in r.message for r in caplog.records)


def test_collector_status_log_throttle_interval_and_meaningful_changes():
    throttle = StatusLogThrottle(interval_seconds=60.0)
    base = {
        "owner": True,
        "owner_holder": "books-1",
        "symbols_state": "ok",
        "symbols_count": 280,
        "open_connections": 4,
        "connections": 4,
        "source_rows_inserted": 100,
        "last_message": {"trade": 1000.0},
        "loop_health": {"lag_max_seconds": 0.01},
        "book_rest": {"state": "ok", "errors": 0, "last_sweep_seconds": 0.5},
    }
    assert throttle.should_log(base, now=100.0) is True
    # Volatile fields (row counts, timestamps, latency) change at +5s -> suppressed.
    noisy = {
        **base,
        "source_rows_inserted": 250,
        "last_message": {"trade": 1005.0},
        "loop_health": {"lag_max_seconds": 0.02},
        "book_rest": {"state": "ok", "errors": 0, "last_sweep_seconds": 0.8},
    }
    assert throttle.should_log(noisy, now=105.0) is False
    # Meaningful error/state change at +10s -> logs immediately!
    err = {
        **noisy,
        "book_rest": {"state": "ok", "errors": 1, "last_sweep_seconds": 0.9},
    }
    assert throttle.should_log(err, now=110.0) is True
    # Steady at +30s -> suppressed.
    assert throttle.should_log(err, now=140.0) is False
    # After 60s elapsed -> logs periodic heartbeat.
    assert throttle.should_log(err, now=170.0) is True


@pytest.mark.asyncio
async def test_books_heartbeat_writes_redis_every_tick_but_throttles_info_log(
    monkeypatch,
):
    redis_writes: list[tuple] = []
    logged: list[tuple] = []

    class FakeRedisConn:
        async def set(self, key, value, ex=None):
            redis_writes.append((key, value, ex))

    class FakeRedis:
        def connection(self):
            return FakeRedisConn()

    class FakeLog:
        def info(self, event, **kwargs):
            logged.append((event, kwargs))

        def warning(self, event, **kwargs):
            return None

    sleep_calls = 0

    async def stop_after_three(_delay):
        nonlocal sleep_calls
        sleep_calls += 1
        if sleep_calls >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(books, "log", FakeLog())
    monkeypatch.setattr(books.asyncio, "sleep", stop_after_three)

    sampler = SimpleNamespace(status=lambda: {"state": "ok", "errors": 0})
    publisher = SimpleNamespace(last_message={"orderbook": 1234.0})
    diagnostics = SimpleNamespace(
        snapshot_interval=lambda: None, status=lambda: {"lag_max_seconds": 0.01}
    )
    owner = SimpleNamespace(
        owner=True, holder="books-1", identity={"started_at": 1000.0}
    )
    symbols = SimpleNamespace(state="ok", symbols={"BTC-USDT-SWAP"}, updated_at=1200.0)

    with pytest.raises(asyncio.CancelledError):
        await books.heartbeat(
            FakeRedis(), sampler, publisher, diagnostics, owner, symbols
        )

    assert len(redis_writes) == 3
    assert len(logged) == 1
    assert logged[0][0] == "books_status"

"""Unit tests for backend.binance.main (CollectorLease, writers, daily, status)."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from cryptofeed.backends.backend import BackendStats

from backend.binance.main import (
    DAILY_STATE_KEY,
    LOOP_LAG_INTERVAL_SECONDS,
    OWNER_KEY,
    QUOTES_PUBLISH_TIMEOUT_SECONDS,
    STATUS_KEY,
    STATUS_PUBLISH_TIMEOUT_SECONDS,
    STATUS_TTL,
    BinanceCollector,
    BinanceOwner,
    EventLoopLagTracker,
    seconds_until_hour_offset,
    seconds_until_minute_offset,
    should_run_daily,
)
from backend.config.settings import Settings
from backend.storage.lease import CollectorLease

T0 = datetime(2026, 12, 21, 0, 5, 0, tzinfo=timezone.utc)


class _FakeRedisConn:
    def __init__(self):
        self.store: dict[str, str] = {}
        self.ttls: dict[str, int | None] = {}

    async def get(self, key: str):
        return self.store.get(key)

    async def set(
        self, key: str, value: str, *, nx: bool = False, ex: int | None = None
    ):
        if nx and key in self.store:
            return False
        self.store[key] = value
        self.ttls[key] = ex
        return True

    async def eval(self, script: str, numkeys: int, key: str, expected: str, *rest):
        if self.store.get(key) != expected:
            return 0
        if "EXPIRE" in script:
            self.ttls[key] = int(rest[0])
            return 1
        if "DEL" in script:
            self.store.pop(key, None)
            self.ttls.pop(key, None)
            return 1
        return 0


class _FakeRedisClient:
    def __init__(self):
        self.conn = _FakeRedisConn()

    def connection(self):
        return self.conn


class _FakePool:
    def __init__(
        self,
        active_rows: list[dict],
        state: dict[str, dict] | None = None,
        modes: list[dict] | None = None,
    ):
        self.active_rows = active_rows
        self.state: dict[str, dict] = dict(state or {})
        self.modes: list[dict] = list(modes or [])
        self.fail_modes = False
        self.fail_modes_times = 0
        self.modes_attempts = 0

    @asynccontextmanager
    async def acquire(self):
        pool = self

        class _Conn:
            async def fetch(self, sql, *args):
                if "FROM bn_symbols" in sql:
                    return list(pool.active_rows)
                if "FROM collection_modes" in sql:
                    pool.modes_attempts += 1
                    if pool.fail_modes:
                        raise OSError("modes db unreachable")
                    if pool.fail_modes_times > 0:
                        pool.fail_modes_times -= 1
                        raise OSError("modes db transient blip")
                    return list(pool.modes)
                return []

            async def fetchval(self, sql, *args):
                if "FROM bn_collector_state" in sql:
                    val = pool.state.get(args[0])
                    return json.dumps(val) if val is not None else None
                return None

            async def execute(self, sql, *args):
                if "INTO bn_collector_state" in sql:
                    pool.state[args[0]] = json.loads(args[1])
                return "OK"

            @asynccontextmanager
            async def transaction(self):
                yield self

        yield _Conn()


class _FakeWriter:
    def __init__(
        self,
        *,
        written: int = 0,
        dropped_failed: int = 0,
        last_error: str | None = None,
        fail_on_run: Exception | None = None,
    ):
        self.rows: list = []
        self.last_minute: datetime | None = None
        self.last_error_at: datetime | None = None
        self._written = written
        self._dropped_failed = dropped_failed
        self._last_error = last_error
        self._fail_on_run = fail_on_run
        self._stop = asyncio.Event()
        self.worker: asyncio.Task | None = None
        self.signalled = False

    @property
    def stats(self) -> BackendStats:
        return BackendStats(
            qsize=0,
            written=self._written,
            batches=1 if self._written else 0,
            dropped_overflow=0,
            dropped_failed=self._dropped_failed,
            conflicts=0,
            retries=0,
            last_error=self._last_error,
            last_write_ts=None,
        )

    def start_writer(self, tg, name, owner=None, shared=False):
        async def _worker():
            if self._fail_on_run is not None:
                raise self._fail_on_run
            await self._stop.wait()

        self.worker = tg.create_task(_worker(), name=name)
        return self.worker

    def release_owner(self) -> bool:
        return True

    async def signal(self) -> None:
        self.signalled = True
        self._stop.set()

    async def write(self, row) -> None:
        self.rows.append(row)
        self._written += 1


def _fake_writers(**overrides) -> dict[str, _FakeWriter]:
    out = {
        "kline_1m": _FakeWriter(),
        "mark_1m": _FakeWriter(),
        "liquidations": _FakeWriter(),
        "funding": _FakeWriter(),
        "open_interest": _FakeWriter(),
        "ratios": _FakeWriter(),
        "book": _FakeWriter(),
    }
    out.update(overrides)
    return out


class _FakeFeedManager:
    def __init__(self):
        self.started: list[list[str]] = []
        self.replaced: list[list[str]] = []
        self.stopped = 0

    async def start(self, symbols):
        self.started.append(list(symbols))

    async def replace_universe(self, symbols):
        self.replaced.append(list(symbols))
        return True

    async def stop(self):
        self.stopped += 1

    def status(self):
        return {
            "connections": {
                "klines-0": {
                    "state": "connected",
                    "streams": 2,
                    "last_data_age_seconds": 1.2,
                    "reconnects": 0,
                }
            },
            "liquidation_silence_warning": False,
            "last_error": None,
        }


def test_should_run_daily_and_schedule_helpers():
    assert (
        should_run_daily(datetime(2026, 12, 21, 0, 4, 59, tzinfo=timezone.utc), None)
        is False
    )
    assert should_run_daily(T0, None) is True
    assert (
        should_run_daily(
            datetime(2026, 12, 21, 0, 6, 0, tzinfo=timezone.utc), "2026-12-21"
        )
        is False
    )
    assert (
        should_run_daily(
            datetime(2026, 12, 21, 0, 10, 0, tzinfo=timezone.utc), "2026-12-20"
        )
        is True
    )
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 5, 0, 2, tzinfo=timezone.utc), 10.0
    ) == pytest.approx(8.0)
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 5, 0, 12, tzinfo=timezone.utc), 10.0
    ) == pytest.approx(58.0)
    # Waking < 1s early skips to the next slot so the same slot never runs twice
    assert seconds_until_minute_offset(
        datetime(2026, 12, 21, 5, 0, 9, 999_000, tzinfo=timezone.utc), 10.0
    ) == pytest.approx(60.001)
    assert seconds_until_hour_offset(
        datetime(2026, 12, 21, 5, 1, 0, tzinfo=timezone.utc), 2
    ) == pytest.approx(60.0)
    assert seconds_until_hour_offset(
        datetime(2026, 12, 21, 5, 5, 0, tzinfo=timezone.utc), 2
    ) == pytest.approx(57 * 60.0)
    assert seconds_until_hour_offset(
        datetime(2026, 12, 21, 5, 1, 59, 999_000, tzinfo=timezone.utc), 2
    ) == pytest.approx(3600.001)


async def test_binance_owner_reuses_collector_lease():
    redis = _FakeRedisClient()
    now = [100.0]

    async def fake_sleep(sec):
        now[0] += sec

    lease1 = BinanceOwner(redis, clock=lambda: now[0], sleep=fake_sleep)
    lease2 = BinanceOwner(redis, clock=lambda: now[0], sleep=fake_sleep)
    assert isinstance(lease1, CollectorLease)
    assert lease1.key == OWNER_KEY
    lease2.identity = {**lease2.identity, "pid": lease1.identity["pid"] + 1}
    lease2.value = json.dumps(lease2.identity)

    await lease1.acquire_or_wait()
    assert lease1.holds_lease() is True
    await lease2.refresh(reacquire=True)
    assert lease2.owner is False
    assert lease2.holder == lease1.identity

    # Stolen key causes lease1.run() to fail loudly
    redis.conn.store[OWNER_KEY] = lease2.value
    with pytest.raises(RuntimeError, match="lease lost"):
        await lease1.run(renew_seconds=0.01)

    await lease1.close()
    assert redis.conn.store[OWNER_KEY] == lease2.value

    await lease2.refresh(reacquire=True)
    assert lease2.owner is True
    await lease2.close()
    assert OWNER_KEY not in redis.conn.store

    # Transient Redis error during acquire_or_wait is logged and retried after poll
    flaky_calls = [0]
    sleeps: list[float] = []
    orig_set = redis.conn.set

    async def flaky_set(*args, **kwargs):
        flaky_calls[0] += 1
        if flaky_calls[0] == 1:
            raise OSError("redis transiently unreachable")
        return await orig_set(*args, **kwargs)

    redis.conn.set = flaky_set

    async def record_sleep(sec):
        sleeps.append(sec)
        now[0] += sec

    lease3 = BinanceOwner(redis, clock=lambda: now[0], sleep=record_sleep)
    assert await lease3.acquire_or_wait(poll_seconds=5.0) is True
    assert flaky_calls[0] == 2
    assert sleeps == [5.0]
    assert lease3.holds_lease() is True
    await lease3.close()


async def test_collector_daily_failure_status_dropped_failed_and_db_hiccup():
    redis = _FakeRedisClient()
    now_wall = [datetime(2026, 12, 21, 0, 5, 0, tzinfo=timezone.utc)]
    now_mono = [1000.0]
    active_rows = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
            "first_seen_at": T0,
        },
        {
            "symbol": "BIANRENSHENG-USDT-SWAP",
            "binance_symbol": "币安人生USDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
            "first_seen_at": T0,
        },
    ]
    pool = _FakePool(active_rows)
    discovery_calls: list[bool] = []
    fail_discovery = [False]

    async def fake_discovery(db_pool, client, okx_src, *, now, daily, **kw):
        discovery_calls.append(daily)
        if fail_discovery[0]:
            raise RuntimeError("transient 500")
        return SimpleNamespace(active_count=len(active_rows))

    feeds = _FakeFeedManager()
    live_client = SimpleNamespace(used_weight_1m=125, latched_until=0.0)
    backfill_client = SimpleNamespace(used_weight_1m=125, latched_until=0.0)
    settings = Settings(_env_file=None)
    writers = _fake_writers()

    collector = BinanceCollector(
        settings,
        pool,
        redis,
        live_client,
        backfill_client,
        None,
        writers=writers,
        feed_manager=feeds,
        discovery_fn=fake_discovery,
        clock=lambda: now_mono[0],
        wall_clock=lambda: now_wall[0],
    )

    assert await collector.run_discovery_once() is True
    assert discovery_calls == [True]
    assert pool.state[DAILY_STATE_KEY]["date"] == "2026-12-21"
    await collector.sync_universe(start=True)
    assert feeds.started == [["BTCUSDT", "币安人生USDT"]]

    now_wall[0] = datetime(2026, 12, 21, 0, 6, 0, tzinfo=timezone.utc)
    assert await collector.run_discovery_once() is True
    assert discovery_calls == [True, False]

    fail_discovery[0] = True
    assert await collector.run_discovery_once() is False
    assert set(collector._symbol_map) == {"BTCUSDT", "币安人生USDT"}
    assert "discovery: RuntimeError" in (collector.last_error or "")

    fail_discovery[0] = False
    pool.active_rows.append(
        {
            "symbol": "ETH-USDT-SWAP",
            "binance_symbol": "ETHUSDT",
            "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
            "first_seen_at": T0,
        }
    )
    assert await collector.run_discovery_once() is True
    await collector.sync_universe(start=False)
    assert feeds.replaced == [["BTCUSDT", "币安人生USDT", "ETHUSDT"]]

    await collector.lease.refresh(reacquire=True)
    status = await collector.publish_status_once()
    assert STATUS_KEY in redis.conn.store
    assert redis.conn.ttls[STATUS_KEY] == STATUS_TTL
    stored = json.loads(redis.conn.store[STATUS_KEY])
    assert stored == status
    assert stored["owner"] is True
    assert stored["active_symbols"] == 3
    assert stored["used_weight_1m"] == 125
    assert stored["last_error_at"] == now_wall[0].isoformat()
    assert set(stored["datasets"]) == {
        "kline_1m",
        "mark_1m",
        "liquidations",
        "funding",
        "open_interest",
        "ratios",
        "book",
    }

    # dropped_failed > 0 surfaces as an error in status
    writers["liquidations"]._dropped_failed = 4
    writers["liquidations"]._last_error = "db down"
    writers["liquidations"].last_error_at = datetime(
        2026, 12, 21, 0, 7, 0, tzinfo=timezone.utc
    )
    st_drop = collector.build_status()
    assert "dropped_failed=4" in (st_drop["last_error"] or "")
    assert st_drop["datasets"]["liquidations"]["dropped_failed"] == 4

    # ISO string last_error_at from feed_manager.status() compares cleanly with datetime
    feeds.status = lambda: {
        "connections": {},
        "liquidation_silence_warning": False,
        "last_error": "klines callback: ValueError: bad",
        "last_error_at": "2026-12-21T00:08:00+00:00",
    }
    st_feed = collector.build_status()
    assert st_feed["last_error"] == "klines callback: ValueError: bad"
    assert st_feed["last_error_at"] == "2026-12-21T00:08:00+00:00"

    # DB hiccup inside load_collector_state / _load_active_symbols keeps symbols
    class _FlakyPool(_FakePool):
        def __init__(self, rows, fail_on: str):
            super().__init__(rows)
            self.fail_on = fail_on

        @asynccontextmanager
        async def acquire(self):
            fail_on = self.fail_on
            active = self.active_rows

            class _Conn:
                async def fetch(self, sql, *args):
                    if fail_on == "symbols" and "FROM bn_symbols" in sql:
                        raise OSError("db hiccup symbols")
                    return list(active)

                async def fetchval(self, sql, *args):
                    if fail_on == "state" and "FROM bn_collector_state" in sql:
                        raise OSError("db hiccup state")
                    return None

                async def execute(self, sql, *args):
                    return "OK"

            yield _Conn()

    before_map = dict(collector._symbol_map)
    collector.pool = _FlakyPool(pool.active_rows, "state")
    assert await collector.run_discovery_once() is False
    assert collector._symbol_map == before_map

    collector.pool = _FlakyPool(pool.active_rows, "symbols")
    assert await collector.run_discovery_once() is False
    assert collector._symbol_map == before_map


async def test_collector_sigterm_startup_lease_loss_and_hourly_gap_scan():
    redis = _FakeRedisClient()
    pool = _FakePool(
        [
            {
                "symbol": "BTC-USDT-SWAP",
                "binance_symbol": "BTCUSDT",
                "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                "first_seen_at": T0,
            }
        ]
    )
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=0, latched_until=0.0)

    # 1) SIGTERM while waiting for a held lease exits cleanly
    redis.conn.store[OWNER_KEY] = json.dumps({"process": "other", "pid": 99999})
    stop1 = asyncio.Event()

    async def wait_and_stop(_):
        stop1.set()
        await asyncio.sleep(0)

    c1 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=_FakeFeedManager(),
        sleep=wait_and_stop,
    )
    await c1.run(stop1)

    # 2) SIGTERM during slow startup exits cleanly and stops writers
    redis.conn.store.clear()
    stop2 = asyncio.Event()
    startup_started = asyncio.Event()
    w2 = _fake_writers()

    async def slow_discovery(*args, **kwargs):
        startup_started.set()
        await asyncio.sleep(10)

    c2 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=w2,
        feed_manager=_FakeFeedManager(),
        discovery_fn=slow_discovery,
    )

    async def trigger_stop():
        await startup_started.wait()
        stop2.set()

    await asyncio.gather(c2.run(stop2), trigger_stop())
    assert all(w.signalled for w in w2.values())

    # 3) Lease lost during slow startup aborts startup with RuntimeError
    redis.conn.store.clear()
    stop3 = asyncio.Event()
    now3 = [100.0]

    async def fake_sleep3(sec):
        now3[0] += sec
        await asyncio.sleep(0)

    async def slow_discovery3(*args, **kwargs):
        redis.conn.store[OWNER_KEY] = json.dumps({"process": "other", "pid": 88888})
        await asyncio.sleep(10)

    c3 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=_FakeFeedManager(),
        discovery_fn=slow_discovery3,
        clock=lambda: now3[0],
        sleep=fake_sleep3,
    )
    with pytest.raises(RuntimeError, match="lease lost"):
        await c3.run(stop3)

    # 4) Writer failure in TaskGroup fails loudly
    redis.conn.store.clear()
    stop4 = asyncio.Event()
    feeds4 = _FakeFeedManager()

    async def ok_discovery(*args, **kwargs):
        return SimpleNamespace(active_count=1)

    c4 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(kline_1m=_FakeWriter(fail_on_run=OSError("db lost"))),
        feed_manager=feeds4,
        discovery_fn=ok_discovery,
    )
    with pytest.raises((OSError, ExceptionGroup)):
        await c4.run(stop4)
    assert feeds4.stopped == 1

    # 5) _refill_gap_loop runs hourly without a reconnect event
    scans = [0]
    sleeps_seen: list[float] = []

    class _CountingRefiller:
        last_error = None
        last_error_at = None
        last_minute_missing = 0
        stats = {}

        async def scan_and_refill_24h(self):
            scans[0] += 1
            if scans[0] >= 2:
                raise asyncio.CancelledError

    async def hourly_sleep(sec):
        sleeps_seen.append(sec)
        await asyncio.sleep(0)

    c5 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=_FakeFeedManager(),
        refiller=_CountingRefiller(),
        sleep=hourly_sleep,
    )
    with pytest.raises(asyncio.CancelledError):
        await c5._refill_gap_loop()
    assert scans[0] == 2
    assert 3600.0 in sleeps_seen

    # 6) FeedHandler task ending normally without stop() raises in _heartbeat_loop
    feeds6 = _FakeFeedManager()

    async def _normal_exit():
        return None

    feeds6.task = asyncio.create_task(_normal_exit())
    await feeds6.task
    c6 = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=feeds6,
    )
    with pytest.raises(RuntimeError, match="exited unexpectedly"):
        await c6._heartbeat_loop()

    # FeedHandler task ending with an exception propagates that exception
    async def _boom():
        raise OSError("feed died")

    feeds6.task = asyncio.create_task(_boom())
    with pytest.raises(OSError):
        await feeds6.task
    with pytest.raises(OSError, match="feed died"):
        await c6._heartbeat_loop()


async def test_status_logs_short_summary_once_per_minute_while_redis_updates_every_5s(
    monkeypatch,
):
    from unittest.mock import MagicMock

    from backend.binance import main as main_mod

    redis = _FakeRedisClient()
    pool = _FakePool([])
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=42, latched_until=0.0)
    now_mono = [1000.0]
    tick = [0]

    class _VolatileFeeds(_FakeFeedManager):
        def status(self):
            return {
                "connections": {
                    "klines-0": {
                        "group": "klines",
                        "open": True,
                        "received": tick[0] * 100,
                        "last_message": 1700000000.0 + tick[0],
                    },
                    "mark-0": {
                        "group": "mark",
                        "open": False,
                        "received": tick[0] * 50,
                        "last_message": 1700000000.0 + tick[0],
                    },
                },
                "liquidation_silence_warning": False,
                "last_error": None,
                "last_error_at": None,
            }

    fake_log = MagicMock()
    monkeypatch.setattr(main_mod, "log", fake_log)
    collector = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=_VolatileFeeds(),
        clock=lambda: now_mono[0],
    )

    # Every 5s for 55s: Redis gets updated full status every time, log only fires once
    for i in range(12):
        tick[0] = i
        await collector.publish_status_once()
        stored = json.loads(redis.conn.store[STATUS_KEY])
        assert stored["connections"]["klines-0"]["received"] == i * 100
        now_mono[0] += 5.0

    assert fake_log.info.call_count == 1
    assert fake_log.info.call_args.args == ("binance_status",)
    summary = fake_log.info.call_args.kwargs
    assert summary["connections"] == "1/2"
    assert summary["used_weight_1m"] == 42
    assert summary["last_error"] is None
    assert set(summary["datasets"]) == {
        "kline_1m",
        "mark_1m",
        "liquidations",
        "funding",
        "open_interest",
        "ratios",
        "book",
    }
    assert set(summary["datasets"]["kline_1m"]) == {
        "last_minute",
        "missing",
        "dropped",
        "dropped_failed",
        "refill_requests",
        "refill_rows",
    }

    # At +60s, a second summary line is logged
    tick[0] = 12
    await collector.publish_status_once()
    assert fake_log.info.call_count == 2


async def test_feed_manager_stop_error_still_runs_finish_writers():
    redis = _FakeRedisClient()
    pool = _FakePool(
        [
            {
                "symbol": "BTC-USDT-SWAP",
                "binance_symbol": "BTCUSDT",
                "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                "first_seen_at": T0,
            }
        ]
    )
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=0, latched_until=0.0)
    writers = _fake_writers()
    stop_event = asyncio.Event()

    class _ExplodingStopFeeds(_FakeFeedManager):
        async def start(self, symbols):
            await super().start(symbols)
            stop_event.set()

        async def stop(self):
            raise RuntimeError("ws close exploded")

    async def ok_discovery(*args, **kwargs):
        return SimpleNamespace(active_count=1)

    collector = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=writers,
        feed_manager=_ExplodingStopFeeds(),
        discovery_fn=ok_discovery,
    )
    with pytest.raises(RuntimeError, match="ws close exploded"):
        await asyncio.wait_for(collector.run(stop_event), timeout=2.0)
    # finish_writers MUST run despite feed_manager.stop() failing (no TaskGroup hang)
    assert all(w.signalled for w in writers.values())


async def test_collection_modes_candles_only_switch_resume_klines_and_query_failure():
    from datetime import timedelta
    from urllib.parse import parse_qs, urlparse

    from backend.binance.rest import make_rest_clients
    from tests.bn_http_fake import FakeHttpSession, json_response

    m_prev = datetime(2026, 12, 21, 5, 4, 0, tzinfo=timezone.utc)
    m_start = datetime(2026, 12, 21, 5, 5, 0, tzinfo=timezone.utc)
    m_resume = datetime(2026, 12, 21, 5, 10, 0, tzinfo=timezone.utc)
    now_wall = [m_prev + timedelta(seconds=30)]

    modes_rows = [
        {
            "symbol": "BTC-USDT-SWAP",
            "mode": "candles_only",
            "valid_from": m_start,
            "valid_to": m_resume,
            "created_at": T0,
            "note": "obs",
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "mode": "reference",
            "valid_from": m_start,
            "valid_to": None,
            "created_at": T0,
            "note": "ref",
        },
    ]
    active_rows = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": T0 - timedelta(days=30),
            "first_seen_at": T0 - timedelta(days=30),
            "ratio_tier": "fast",
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "binance_symbol": "ETHUSDT",
            "onboard_at": T0 - timedelta(days=30),
            "first_seen_at": T0 - timedelta(days=30),
            "ratio_tier": "fast",
        },
    ]
    pool = _FakePool(active_rows, modes=modes_rows)
    redis = _FakeRedisClient()
    http_seen: list[tuple[str, str]] = []

    async def handler(method, url, kwargs):
        qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        sym = qs.get("symbol", "")
        if "openInterest" in url:
            http_seen.append(("oi", sym))
            return json_response(
                200,
                {
                    "symbol": sym,
                    "openInterest": "10",
                    "time": int(now_wall[0].timestamp() * 1000) - 1000,
                },
            )
        if "depth" in url:
            http_seen.append(("book", sym))
            return json_response(
                200,
                {
                    "E": int(now_wall[0].timestamp() * 1000),
                    "bids": [["99.95", "2"], ["99.80", "2"]],
                    "asks": [["100.05", "2"], ["100.20", "2"]],
                },
            )
        if "LongShort" in url:
            http_seen.append(("ratio", sym))
            return json_response(
                200,
                [
                    {
                        "symbol": sym,
                        "longShortRatio": "1.2",
                        "longAccount": "0.55",
                        "shortAccount": "0.45",
                        "timestamp": int(m_start.timestamp() * 1000),
                    },
                    {
                        "symbol": sym,
                        "longShortRatio": "1.3",
                        "longAccount": "0.56",
                        "shortAccount": "0.44",
                        "timestamp": int(m_resume.timestamp() * 1000),
                    },
                ],
            )
        if "fundingRate" in url:
            http_seen.append(("funding", sym))
            return json_response(
                200,
                [
                    {
                        "symbol": "BTCUSDT",
                        "fundingTime": int(m_prev.timestamp() * 1000),
                        "fundingRate": "0.0001",
                        "markPrice": "90000",
                    },
                    {
                        "symbol": "BTCUSDT",
                        "fundingTime": int(m_start.timestamp() * 1000),
                        "fundingRate": "0.0002",
                        "markPrice": "90000",
                    },
                    {
                        "symbol": "BTCUSDT",
                        "fundingTime": int(m_resume.timestamp() * 1000),
                        "fundingRate": "0.0003",
                        "markPrice": "90000",
                    },
                    {
                        "symbol": "ETHUSDT",
                        "fundingTime": int(m_start.timestamp() * 1000),
                        "fundingRate": "0.0004",
                        "markPrice": "3000",
                    },
                ],
            )
        raise AssertionError(f"Unexpected URL {url}")

    live, backfill, data, book = make_rest_clients(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        wall_clock=lambda: now_wall[0],
    )
    for c in (live, backfill, data, book):
        c.exchange.enableRateLimit = False

    async def _noop_sleep(_sec: float) -> None:
        return None

    writers = _fake_writers()
    collector = BinanceCollector(
        Settings(_env_file=None),
        pool,
        redis,
        live,
        backfill,
        None,
        data_client=data,
        book_client=book,
        writers=writers,
        feed_manager=_FakeFeedManager(),
        wall_clock=lambda: now_wall[0],
        sleep=_noop_sleep,
    )
    try:
        # Transient DB blip at startup is retried via _with_conn and succeeds
        pool.fail_modes_times = 1
        assert await collector.refresh_collection_modes() is True
        assert pool.modes_attempts == 2
        collector._symbol_windows = await collector._load_active_symbols()
        collector._symbol_map = {
            w.binance_symbol: w.symbol for w in collector._symbol_windows
        }
        # Pin both coins in the hot lane so ratio polling exercises candles_only
        # exclusion even on hot coins at both 05:05 and 05:10 slots.
        collector.ratio_collector._hot_symbols_provider = lambda: (
            "BTC-USDT-SWAP",
            "ETH-USDT-SWAP",
        )

        def _kline(sym: str, minute: datetime):
            t_ms = int(minute.timestamp() * 1000)
            return {
                "e": "kline",
                "s": sym,
                "k": {
                    "t": t_ms,
                    "T": t_ms + 59_999,
                    "s": sym,
                    "i": "1m",
                    "o": "100",
                    "h": "101",
                    "l": "99",
                    "c": "100.5",
                    "v": "10",
                    "q": "1005",
                    "n": 5,
                    "V": "5",
                    "Q": "502",
                    "x": True,
                },
            }

        def _mark(sym: str, ts: datetime):
            return {
                "e": "markPriceUpdate",
                "E": int(ts.timestamp() * 1000),
                "s": sym,
                "p": "100",
                "i": "100",
                "r": "0.0001",
                "T": int((ts + timedelta(hours=3)).timestamp() * 1000),
            }

        def _liq(sym: str, ts: datetime):
            return {
                "e": "forceOrder",
                "o": {
                    "s": sym,
                    "S": "SELL",
                    "z": "1",
                    "ap": "100",
                    "T": int(ts.timestamp() * 1000),
                },
            }

        # 1) Minute M-1 (05:04): BTC & ETH both collected across all datasets
        now_wall[0] = m_prev + timedelta(seconds=49)
        assert collector.build_status()["observation_symbols"] == []
        for s in ("BTCUSDT", "ETHUSDT"):
            await collector.on_kline(_kline(s, m_prev), now_wall[0].timestamp())
            await collector.on_mark(
                _mark(s, m_prev + timedelta(seconds=30)), now_wall[0].timestamp()
            )
            await collector.on_liquidation(
                _liq(s, m_prev + timedelta(seconds=30)), now_wall[0].timestamp()
            )
        assert await collector.flush_due_marks(now=m_start + timedelta(seconds=3)) == 2
        assert (
            await collector.oi_collector.poll_round(now=m_prev + timedelta(seconds=20))
            == 2
        )
        assert (
            await collector.book_collector.poll_round(
                now=m_prev + timedelta(seconds=49)
            )
            == 2
        )
        assert ("oi", "BTCUSDT") in http_seen and ("book", "BTCUSDT") in http_seen
        assert (
            collector.build_status()["datasets"]["mark_1m"]["missing_last_minute"] == 0
        )

        # 2) Minute M (05:05): BTC in candles_only, ETH in reference (same as full)
        http_seen.clear()
        for w in writers.values():
            w.rows.clear()
        now_wall[0] = m_start + timedelta(seconds=49)
        assert collector.build_status()["observation_symbols"] == ["BTC-USDT-SWAP"]

        # Klines NEVER stop for BTC
        for s in ("BTCUSDT", "ETHUSDT"):
            await collector.on_kline(_kline(s, m_start), now_wall[0].timestamp())
            await collector.on_mark(
                _mark(s, m_start + timedelta(seconds=30)), now_wall[0].timestamp()
            )
            await collector.on_liquidation(
                _liq(s, m_start + timedelta(seconds=30)), now_wall[0].timestamp()
            )
        assert {r.symbol for r in writers["kline_1m"].rows} == {
            "BTC-USDT-SWAP",
            "ETH-USDT-SWAP",
        }
        assert (
            await collector.flush_due_marks(
                now=m_start + timedelta(minutes=1, seconds=3)
            )
            == 1
        )
        assert [r.symbol for r in writers["mark_1m"].rows] == ["ETH-USDT-SWAP"]
        assert [r.symbol for r in writers["liquidations"].rows] == ["ETH-USDT-SWAP"]
        assert (
            collector.build_status()["datasets"]["mark_1m"]["missing_last_minute"] == 0
        )

        # OI, ratios, book do NOT request BTC; missing/left_out stay 0
        assert (
            await collector.oi_collector.poll_round(now=m_start + timedelta(seconds=20))
            == 1
        )
        assert collector.oi_collector.missing_last_round == 0
        assert (
            await collector.book_collector.poll_round(
                now=m_start + timedelta(seconds=49)
            )
            == 1
        )
        assert collector.book_collector.missing_last_round == 0
        now_wall[0] = m_start + timedelta(seconds=185)
        await collector.ratio_collector.poll_round(now=now_wall[0])
        assert collector.ratio_collector.left_out_last_round == 0
        assert not any(sym == "BTCUSDT" for _, sym in http_seen)
        assert ("oi", "ETHUSDT") in http_seen
        assert ("book", "ETHUSDT") in http_seen
        assert ("ratio", "ETHUSDT") in http_seen

        # Funding sync keeps BTC at M-1 & M_resume, drops BTC at M, keeps ETH at M
        await collector.funding_collector.sync(now=m_resume + timedelta(minutes=2))
        btc_funding_times = {
            r.time for r in writers["funding"].rows if r.symbol == "BTC-USDT-SWAP"
        }
        assert btc_funding_times == {m_prev, m_resume}
        assert any(
            r.symbol == "ETH-USDT-SWAP" and r.time == m_start
            for r in writers["funding"].rows
        )

        # 3) Switching back at 05:10 resumes BTC (and drops 05:05 ratio row)
        http_seen.clear()
        writers["ratios"].rows.clear()
        now_wall[0] = m_resume + timedelta(seconds=49)
        assert collector.build_status()["observation_symbols"] == []
        assert (
            await collector.oi_collector.poll_round(
                now=m_resume + timedelta(seconds=20)
            )
            == 2
        )
        assert (
            await collector.book_collector.poll_round(
                now=m_resume + timedelta(seconds=49)
            )
            == 2
        )
        now_wall[0] = m_resume + timedelta(seconds=185)
        await collector.ratio_collector.poll_round(now=now_wall[0])
        assert ("oi", "BTCUSDT") in http_seen and ("book", "BTCUSDT") in http_seen
        assert ("ratio", "BTCUSDT") in http_seen
        btc_ratio_times = {
            r.time for r in writers["ratios"].rows if r.symbol == "BTC-USDT-SWAP"
        }
        assert btc_ratio_times == {m_resume}

        # 4) Query failure keeps old modes and records last_error
        now_wall[0] = m_start + timedelta(seconds=10)
        pool.fail_modes = True
        assert await collector.refresh_collection_modes() is False
        assert collector.build_status()["observation_symbols"] == ["BTC-USDT-SWAP"]
        assert "collection_modes: OSError" in (collector.last_error or "")
    finally:
        await live.close()
        await backfill.close()
        await data.close()
        await book.close()


async def test_event_loop_lag_telemetry_and_redis_publish_timeouts(monkeypatch):
    from unittest.mock import MagicMock

    from backend.binance import main as main_mod

    # 1) EventLoopLagTracker rolling 1-minute max and p95
    now_mono = [1000.0]
    tracker = EventLoopLagTracker(clock=lambda: now_mono[0])
    assert tracker.stats() == (None, None)

    samples = [0.5] * 18 + [120.0, 350.0]
    for val in samples:
        now_mono[0] += 1.0
        tracker.record(val)
    assert tracker.stats() == (350.0, 120.0)

    # Aging past 60s evicts old spikes
    now_mono[0] += 61.0
    tracker.record(1.2)
    assert tracker.stats() == (1.2, 1.2)

    # 2) BinanceCollector 1s heartbeat records freeze lag in status & summary
    redis = _FakeRedisClient()
    pool = _FakePool([])
    settings = Settings(_env_file=None)
    client = SimpleNamespace(used_weight_1m=77, latched_until=0.0)
    lag_clock = [500.0]
    extra_lags = iter([0.002, 0.004, 0.250])

    async def _lag_sleep(sec: float) -> None:
        assert sec == LOOP_LAG_INTERVAL_SECONDS
        lag_clock[0] += sec + next(extra_lags)

    fake_log = MagicMock()
    monkeypatch.setattr(main_mod, "log", fake_log)
    collector = BinanceCollector(
        settings,
        pool,
        redis,
        client,
        client,
        None,
        writers=_fake_writers(),
        feed_manager=_FakeFeedManager(),
        clock=lambda: lag_clock[0],
        wall_clock=lambda: T0,
        sleep=_lag_sleep,
    )

    assert await collector.sample_loop_lag_once() == pytest.approx(2.0)
    assert await collector.sample_loop_lag_once() == pytest.approx(4.0)
    assert await collector.sample_loop_lag_once() == pytest.approx(250.0)

    # 3) Both Redis publish paths use 3s timeout and emit loop_lag_* in status & summary
    assert STATUS_PUBLISH_TIMEOUT_SECONDS == 3.0
    assert QUOTES_PUBLISH_TIMEOUT_SECONDS == 3.0
    timeouts_seen: list[float | None] = []
    real_timeout = asyncio.timeout

    def _recording_timeout(delay: float | None):
        timeouts_seen.append(delay)
        return real_timeout(delay)

    monkeypatch.setattr(main_mod.asyncio, "timeout", _recording_timeout)

    status = await collector.publish_status_once()
    assert status["loop_lag_max_ms"] == 250.0
    assert status["loop_lag_p95_ms"] == 4.0
    stored = json.loads(redis.conn.store[STATUS_KEY])
    assert stored["loop_lag_max_ms"] == 250.0
    assert stored["loop_lag_p95_ms"] == 4.0

    summary = fake_log.info.call_args.kwargs
    assert summary["loop_lag_max_ms"] == 250.0
    assert summary["loop_lag_p95_ms"] == 4.0

    collector._quotes["BTC-USDT-SWAP"] = (90000.0, T0.isoformat())
    assert await collector.publish_quotes_once() is True
    assert timeouts_seen == [3.0, 3.0]

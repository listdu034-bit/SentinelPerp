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
    OWNER_KEY,
    STATUS_KEY,
    STATUS_TTL,
    BinanceCollector,
    BinanceOwner,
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
    def __init__(self, active_rows: list[dict], state: dict[str, dict] | None = None):
        self.active_rows = active_rows
        self.state: dict[str, dict] = dict(state or {})

    @asynccontextmanager
    async def acquire(self):
        pool = self

        class _Conn:
            async def fetch(self, sql, *args):
                if "FROM bn_symbols" in sql:
                    return list(pool.active_rows)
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

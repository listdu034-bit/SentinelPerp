"""Completeness owners remain independent of each other and live collection."""

import asyncio
from itertools import product
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.collector.completeness import Completeness
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient


@pytest.mark.parametrize(
    "trade,recent,history,prices", list(product([False, True], repeat=4))
)
async def test_only_enabled_owners_are_scheduled(trade, recent, history, prices):
    settings = Settings(
        _env_file=None,
        trade_repair_enabled=trade,
        candle_repair_enabled=recent,
        candle_backfill_enabled=history,
        mark_index_enabled=prices,
    )
    owner = Completeness(SimpleNamespace(settings=settings), None, None, lambda: set())

    async def block():
        await asyncio.Event().wait()

    owner.prices_loop = AsyncMock(side_effect=block)
    owner.trades_loop = AsyncMock(side_effect=block)
    owner.candles_loop = AsyncMock(side_effect=block)
    tasks = owner.start_tasks()
    try:
        await asyncio.sleep(0)
        assert owner.prices_loop.await_count == int(prices)
        assert owner.trades_loop.await_count == int(trade)
        assert owner.candles_loop.await_count == int(recent or history)
        assert owner.enabled_status() == dict(
            trade_repair=trade,
            candle_repair=recent,
            candle_backfill=history,
            mark_index=prices,
        )
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_recent_off_still_runs_history_only():
    owner = Completeness(
        SimpleNamespace(settings=Settings(_env_file=None, candle_repair_enabled=False)),
        None,
        None,
        lambda: set(),
    )
    priorities = []

    async def sweep(start, stop, priority):
        priorities.append(priority)
        assert (stop - start).total_seconds() == 6000
        raise asyncio.CancelledError

    owner.candle_sweep = sweep
    with pytest.raises(asyncio.CancelledError):
        await owner.candles_loop()
    assert priorities == [3]


async def test_disabled_loops_do_no_work_even_when_called_directly():
    owner = Completeness(
        SimpleNamespace(
            settings=Settings(
                _env_file=None,
                trade_repair_enabled=False,
                candle_repair_enabled=False,
                candle_backfill_enabled=False,
                mark_index_enabled=False,
            )
        ),
        None,
        None,
        lambda: set(),
    )
    owner.poll_prices = AsyncMock()
    owner.candle_sweep = AsyncMock()
    owner.trade_sweep = AsyncMock()
    await owner.prices_loop()
    await owner.candles_loop()
    await owner.trades_loop()
    owner.poll_prices.assert_not_awaited()
    owner.candle_sweep.assert_not_awaited()
    owner.trade_sweep.assert_not_awaited()


async def test_pending_writes_alone_pause_and_resume_with_hysteresis():
    db = TimescaleClient(Settings(_env_file=None))
    pending = 10000
    db.pending_writes = lambda: pending
    status = db.background_status()
    assert status["queue_size"] == 0 and status["pressure"] == 10000
    assert status["paused"]
    task = asyncio.create_task(db.wait_for_background())
    await asyncio.sleep(0)
    assert not task.done()
    pending = 3000
    assert db.background_status()["paused"]
    pending = 2000
    await asyncio.wait_for(task, 0.3)
    assert not db.background_status()["paused"]


def test_live_only_collector_process_keeps_discovery_and_liquidation():
    import json
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent("""
        import asyncio, json, os, signal, time
        from types import SimpleNamespace
        from backend.collector import main
        from backend.collector.cryptofeed_wrapper import CryptofeedWrapper, PublicOKX
        from backend.config.settings import Settings

        counts = dict(discovery=0, liquidation=0, live=0, completeness=0, locks=0)
        liquidation_seen = asyncio.Event()
        async def noop(*args, **kwargs): pass
        settings = Settings(_env_file=None, trade_repair_enabled=False,
            candle_repair_enabled=False, candle_backfill_enabled=False,
            mark_index_enabled=False, dedup_mode="memory",
            orderbook_rest_enabled=False, long_short_enabled=False,
            mark_index_candles_enabled=False)
        main.get_settings = lambda: settings
        class Database:
            def __init__(self, settings):
                self.settings = settings
                self.book_queue = asyncio.Queue(578)
            async def connect(self):
                self.worker = asyncio.create_task(asyncio.Event().wait())
                self.book_worker = asyncio.create_task(asyncio.Event().wait())
            async def close(self):
                self.worker.cancel()
                self.book_worker.cancel()
                await asyncio.gather(
                    self.worker, self.book_worker, return_exceptions=True)
            def transaction(self):
                counts["locks"] += 1
                raise AssertionError("completeness DB access in live-only process")
            async def submit(self, event):
                counts["live"] += 1
                result = asyncio.get_running_loop().create_future()
                result.set_result(None)
                return result
            async def submit_book(self, event):
                raise AssertionError("REST book writes in live-only process")
        class Redis:
            def __init__(self, settings): pass
            connect = close = set_latest = noop
        class Rest:
            def __init__(self, *args): self.pacer = SimpleNamespace(counts={})
            close = noop
            async def get(self, *args):
                counts["completeness"] += 1
                raise AssertionError("completeness REST in live-only process")
        class LiquidationRest:
            async def get(self, *args):
                counts["liquidation"] += 1
                liquidation_seen.set()
                return []
        class Wrapper(CryptofeedWrapper):
            async def setup_feeds(self, symbols):
                self.symbols = symbols
                feed = object.__new__(PublicOKX)
                feed.sandbox = False
                feed.collection_rest = LiquidationRest()
                feed._emit_liquidations = noop
                self.liquidation = asyncio.create_task(
                    feed._liquidations(list(symbols)))
            async def monitor(self):
                await asyncio.wait_for(liquidation_seen.wait(), 2)
                await self.on_trade(SimpleNamespace(symbol="LIVE-USDT-SWAP",
                    timestamp=time.time(), id="1", price=100, amount=1,
                    side="buy", raw={}), time.time())
                await asyncio.gather(*self.writes)
                enabled = self.connection_status()["completeness_enabled"]
                assert not any(enabled.values())
                assert any(t.get_name()=="discovery" for t in asyncio.all_tasks())
                os.kill(os.getpid(), signal.SIGTERM)
                await asyncio.Event().wait()
            async def close(self):
                self.liquidation.cancel()
                await asyncio.gather(self.liquidation, return_exceptions=True)
                await super().close()
        class Discovery:
            listing_times = {}
            def status(self, subscribed): return {"subscribed": len(subscribed)}
            def __init__(self, settings, callback, pacer): self.callback=callback
            async def refresh_subscriptions(self):
                counts["discovery"] += 1
                await self.callback({"LIVE-USDT-SWAP"})
            async def run(self): await asyncio.Event().wait()
            close = noop
        main.TimescaleClient, main.RedisClient = Database, Redis
        main.RestClient, main.CryptofeedWrapper = Rest, Wrapper
        main.InstrumentDiscovery = Discovery
        main.QualityMonitor = lambda *args: SimpleNamespace(
            check=noop, check_silence=noop)
        asyncio.run(main.run())
        print(json.dumps(counts))
    """)
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=20
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout.splitlines()[-1]) == dict(
        discovery=1, liquidation=1, live=1, completeness=0, locks=0
    )


@pytest.mark.parametrize(
    "key,field",
    [
        ("TRADE_REPAIR_ENABLED", "trade_repair_enabled"),
        ("CANDLE_REPAIR_ENABLED", "candle_repair_enabled"),
        ("MARK_INDEX_ENABLED", "mark_index_enabled"),
    ],
)
def test_switch_environment_defaults_and_independence(monkeypatch, key, field):
    fields = ["trade_repair_enabled", "candle_repair_enabled", "mark_index_enabled"]
    for name in fields:
        monkeypatch.delenv(name.upper(), raising=False)
    assert all(getattr(Settings(_env_file=None), name) for name in fields)
    monkeypatch.setenv(key, "false")
    settings = Settings(_env_file=None)
    assert not getattr(settings, field)
    assert all(getattr(settings, name) for name in fields if name != field)

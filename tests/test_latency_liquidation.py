"""Regression tests for batched hot paths, liquidation transport and late features."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from cryptofeed.defines import LIQUIDATIONS
from cryptofeed.symbols import Symbols

from backend.collector.cryptofeed_wrapper import PublicOKX
from backend.collector.deduplication import DeduplicationEngine
from backend.config.settings import Settings
from backend.features.invalidation import affected_range, invalidate
from backend.features.runtime import NONFINAL_LOOKBACK, M2Runtime
from backend.storage.redis_client import RedisClient
from tests.test_collector import make_wrapper, trade


def cache(settings):
    client = RedisClient(settings)
    pipe = MagicMock()
    pipe.execute = AsyncMock(return_value=[])
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=pipe)
    context.__aexit__ = AsyncMock(return_value=False)
    client.client = SimpleNamespace(
        pipeline=MagicMock(return_value=context), aclose=AsyncMock()
    )
    return client, pipe


async def test_latest_coalesces_orders_and_flushes_shutdown():
    settings = Settings(_env_file=None)
    client, pipe = cache(settings)
    await client.set_latest("trade", trade())
    await client.set_latest("trade", trade(ts=1700000002))
    await client.set_latest("trade", trade(ts=1700000001))
    pipe.execute.assert_not_awaited()
    await client.close()
    assert pipe.execute.await_count == 2  # full trade stream and latest cache
    assert pipe.publish.call_count == 3
    assert pipe.eval.call_count == 1
    payload = json.loads(pipe.eval.call_args.args[4])
    assert payload["time"].startswith("2023-11-14T22:13:22")
    assert not client.latest


async def test_latest_failure_and_concurrent_newer_value_retained():
    client, pipe = cache(Settings(_env_file=None, write_retry_attempts=1))
    await client.set_latest("trade", trade())
    pipe.execute.side_effect = ValueError("offline")
    try:
        await client.flush_latest()
    except ValueError:
        pass
    assert len(client.latest) == 1

    async def newer():
        await client.set_latest("trade", trade(ts=1700000003))
        return []

    pipe.execute.side_effect = newer
    await client.flush_latest()
    assert next(iter(client.latest.values())).time.timestamp() == 1700000003
    pipe.execute.side_effect = None
    await client.close()


async def test_dedup_pipelines_memory_first_and_durable_marks():
    settings = Settings(_env_file=None)
    client, pipe = cache(settings)
    pipe.execute.return_value = [0] * 20
    engine = DeduplicationEngine(settings, client)
    tokens = await asyncio.gather(
        *(engine.reserve("trade", str(i), 1) for i in range(20))
    )
    assert len(set(tokens)) == 20
    assert pipe.exists.call_count == 20
    assert pipe.execute.await_count == 1
    pipe.set.assert_not_called()
    assert await engine.reserve("trade", "0", 1) is None
    assert pipe.execute.await_count == 1
    pipe.execute.return_value = [True] * 20
    await asyncio.gather(*(engine.commit(token) for token in tokens))
    assert pipe.execute.await_count == 2
    assert pipe.set.call_count == 20
    await client.close()


async def test_slow_redis_bounds_admitted_events_and_preserves_trades():
    settings = Settings(
        _env_file=None,
        dedup_mode="dual",
        buffer_max_size=2,
        batch_size=2,
        batch_flush_seconds=0.01,
    )
    wrapper, db, redis = await make_wrapper(
        settings.model_copy(update={"dedup_mode": "memory"})
    )
    gate = asyncio.Event()

    async def seen(key):
        await gate.wait()
        raise ConnectionError("offline")

    wrapper.dedup = DeduplicationEngine(
        settings, SimpleNamespace(seen=seen, mark_seen=AsyncMock())
    )

    # Use direct admission to isolate the backpressure/durability path.
    async def submit(i):
        await wrapper.slots.acquire()
        task = asyncio.create_task(
            wrapper._admit("trade", trade(trade_id=str(i)), str(i))
        )
        wrapper.writes.add(task)
        task.add_done_callback(wrapper.writes.discard)

    jobs = [asyncio.create_task(submit(i)) for i in range(5)]
    await asyncio.sleep(0.02)
    assert len(wrapper.writes) == 2
    gate.set()
    await asyncio.gather(*jobs)
    await wrapper.close()
    await db.close()
    assert sum(len(c.args[0]) for c in db.insert_batch.call_args_list) == 5
    assert not wrapper.dedup.pending


async def test_ws_rest_liquidations_share_identity_and_filter_symbols():
    settings = Settings(_env_file=None, dedup_mode="memory", batch_flush_seconds=0.01)
    wrapper, db, _ = await make_wrapper(settings)
    wrapper.symbols = {"BTC-USDT-SWAP"}
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[LIQUIDATIONS])

    async def callback(kind, event, receipt):
        await wrapper.on_liquidation(event, receipt)

    feed.callback = callback
    row = {
        "instId": "BTC-USDT-SWAP",
        "instType": "SWAP",
        "instFamily": "BTC-USDT",
        "details": [
            {"side": "sell", "sz": "2.00", "bkPx": "100.0", "ts": "1700000000123"}
        ],
    }
    wrapper.quality.check = AsyncMock()
    await feed._emit_liquidations([row], 1700000300, backfill=True)
    wrapper.quality.check.assert_not_awaited()
    ws = {"arg": {"channel": "liquidation-orders", "instType": "SWAP"}, "data": [row]}
    await feed.message_handler(json.dumps(ws), None, 1700000000.2)
    await feed._emit_liquidations([{**row, "instId": "GOLD-USDT-SWAP"}], 1700000000.2)
    await wrapper.close()
    await db.close()
    rows = [r for c in db.insert_batch.call_args_list for r in c.args[0]]
    assert len(rows) == 1
    assert rows[0].quantity == Decimal(2)
    assert rows[0].price == Decimal(100)
    assert rows[0].side == "sell"
    assert rows[0].time.timestamp() == 1700000000.123
    assert wrapper.dedup.statistics()["duplicates"] == 1

    async def poll(pairs):
        await asyncio.sleep(100)

    feed._liquidations = poll
    conn = SimpleNamespace(
        subscription={LIQUIDATIONS: ["BTC-USDT-SWAP"]}, write=AsyncMock()
    )
    await feed.subscribe(conn)
    assert json.loads(conn.write.call_args.args[0])["args"] == [
        {"channel": "liquidation-orders", "instType": "SWAP"}
    ]
    await feed.shutdown()


async def test_invalidation_dependency_ranges_and_transaction_merge():
    event = trade()
    now = event.time + timedelta(minutes=10)
    first, last = affected_range(event, now)
    assert first == event.time.replace(second=0, microsecond=0)
    assert last == first
    assert affected_range(event, event.time) is None
    conn = SimpleNamespace(execute=AsyncMock())
    await invalidate(conn, [event, event])
    assert conn.execute.await_count == 2
    assert len(conn.execute.call_args_list[0].args[1]) == 1
    assert "generation+1" in conn.execute.call_args.args[0]


async def test_feature_tick_revisits_finalizes_and_acknowledges_dirty_generation():
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    symbol = "BTC-USDT-SWAP"
    dirty = {
        "symbol": symbol,
        "first_minute": now - timedelta(minutes=20),
        "last_minute": now - timedelta(minutes=19),
        "generation": 5,
    }

    async def fetch(sql, *args):
        if "FROM collection_modes" in sql or "FROM candles c" in sql:
            return []
        if "AND NOT is_final" in sql:
            return [{"symbol": symbol, "time": now - timedelta(minutes=7)}]
        if "FROM liquidation_feature_invalidations" in sql:
            return []
        if "FROM basis_feature_invalidations" in sql:
            return []
        if "FROM feature_invalidations_recent " in sql:
            return [dirty]
        if "FROM feature_invalidations " in sql:
            return []
        if "FROM market_features_1m WHERE symbol=$1" in sql:
            return [{"symbol": symbol, "time": dirty["first_minute"]}]
        raise AssertionError(f"Unexpected feature-tick query: {sql}")

    conn = SimpleNamespace(
        fetch=AsyncMock(side_effect=fetch),
        execute=AsyncMock(),
        fetchrow=AsyncMock(
            side_effect=[
                dict(
                    scanned=0,
                    deleted=0,
                    no_feature=0,
                    not_in_catalog=0,
                    cursor_time=None,
                    cursor_symbol=None,
                ),
                dict(queue_size=0, oldest_pending_since=None),
                dict(
                    scanned=0,
                    deleted=0,
                    no_feature=0,
                    not_in_catalog=0,
                    cursor_time=None,
                    cursor_symbol=None,
                ),
                dict(queue_size=0, oldest_pending_since=None),
            ]
        ),
    )
    context = AsyncMock()
    context.__aenter__.return_value = conn
    runtime = object.__new__(M2Runtime)
    runtime.settings = Settings(_env_file=None)
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.calculator = SimpleNamespace(calculate=AsyncMock())
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    runtime._refresh_cvd_queue = AsyncMock()

    async def job(name, callback):
        await callback()

    runtime._job = job
    from backend.storage.collection_floors import CollectionFloors

    runtime.floors = CollectionFloors()
    for source in ["trades", "market_features_1m"]:
        runtime.floors.observe(source, symbol, now - timedelta(days=1))
    runtime.startup_cursor = now - timedelta(minutes=60)
    runtime.startup_end = runtime.startup_cursor
    await runtime.feature_tick()
    assert runtime.calculator.collection_modes == []
    mode_reads = [
        c for c in conn.fetch.call_args_list if "FROM collection_modes" in c.args[0]
    ]
    assert len(mode_reads) == 1
    hole_reads = [c for c in conn.fetch.call_args_list if "FROM candles c" in c.args[0]]
    assert hole_reads[0].args[1:3] == (
        now - timedelta(minutes=60),
        now - timedelta(minutes=1),
    )
    minutes = {c.args[1] for c in runtime.calculator.calculate.call_args_list}
    assert now - timedelta(minutes=7) in minutes
    assert dirty["first_minute"] in minutes
    assert dirty["last_minute"] not in minutes  # a hole is never synthesized
    conn.execute.assert_awaited_once()
    assert conn.execute.call_args.args[1:] == (
        symbol,
        dirty["first_minute"],
        dirty["first_minute"],
        5,
    )


async def test_feature_tick_bounds_nonfinal_query_by_lookback():
    assert NONFINAL_LOOKBACK == timedelta(hours=24)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    symbol = "BTC-USDT-SWAP"
    stale = now - NONFINAL_LOOKBACK - timedelta(minutes=5)
    recent = now - timedelta(hours=1)
    nonfinal_rows = [
        {"symbol": symbol, "time": stale},
        {"symbol": symbol, "time": recent},
    ]
    nonfinal_queries = []

    async def fetch(sql, *args):
        if "FROM collection_modes" in sql or "FROM candles c" in sql:
            return []
        if "AND NOT is_final" in sql:
            nonfinal_queries.append((sql, args))
            _, upper, limit, lower = args
            return [r for r in nonfinal_rows if lower <= r["time"] <= upper][:limit]
        if (
            "FROM liquidation_feature_invalidations" in sql
            or "FROM basis_feature_invalidations" in sql
            or "FROM feature_invalidations_recent " in sql
            or "FROM feature_invalidations " in sql
        ):
            return []
        raise AssertionError(f"Unexpected feature-tick query: {sql}")

    conn = SimpleNamespace(
        fetch=AsyncMock(side_effect=fetch),
        execute=AsyncMock(),
        fetchrow=AsyncMock(
            side_effect=[
                dict(
                    scanned=0,
                    deleted=0,
                    no_feature=0,
                    not_in_catalog=0,
                    cursor_time=None,
                    cursor_symbol=None,
                ),
                dict(queue_size=0, oldest_pending_since=None),
                dict(
                    scanned=0,
                    deleted=0,
                    no_feature=0,
                    not_in_catalog=0,
                    cursor_time=None,
                    cursor_symbol=None,
                ),
                dict(queue_size=0, oldest_pending_since=None),
            ]
        ),
    )
    context = AsyncMock()
    context.__aenter__.return_value = conn
    runtime = object.__new__(M2Runtime)
    runtime.settings = Settings(_env_file=None)
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.calculator = SimpleNamespace(calculate=AsyncMock())
    runtime.instruments = AsyncMock(return_value={symbol: 1})
    runtime._refresh_cvd_queue = AsyncMock()

    async def job(name, callback):
        await callback()

    runtime._job = job
    from backend.storage.collection_floors import CollectionFloors

    runtime.floors = CollectionFloors()
    for source in ["trades", "market_features_1m"]:
        runtime.floors.observe(source, symbol, now - timedelta(days=2))
    runtime.startup_cursor = now - timedelta(minutes=60)
    runtime.startup_end = runtime.startup_cursor
    await runtime.feature_tick()
    assert len(nonfinal_queries) == 1
    sql, args = nonfinal_queries[0]
    assert "AND time <= $2" in sql
    assert "AND time >= $4" in sql
    assert "ORDER BY time,symbol LIMIT $3" in sql
    assert len(args) == 4
    assert args[1] - args[3] == NONFINAL_LOOKBACK - timedelta(minutes=7)
    assert abs((args[3] - (now - NONFINAL_LOOKBACK)).total_seconds()) <= 60
    scheduled = {c.args[1] for c in runtime.calculator.calculate.call_args_list}
    assert recent in scheduled
    assert stale not in scheduled


async def test_dual_dedup_not_marked_before_durability_and_rollback_on_failure():
    settings = Settings(_env_file=None, dedup_mode="memory", batch_flush_seconds=0.01)
    wrapper, db, _ = await make_wrapper(settings)
    markers = SimpleNamespace(seen=AsyncMock(return_value=False), mark_seen=AsyncMock())
    wrapper.dedup = DeduplicationEngine(
        settings.model_copy(update={"dedup_mode": "dual"}), markers
    )
    durability = asyncio.get_running_loop().create_future()
    db.submit = AsyncMock(return_value=durability)
    await wrapper.slots.acquire()
    task = asyncio.create_task(wrapper._admit("trade", trade(), "one"))
    await asyncio.sleep(0.01)
    markers.mark_seen.assert_not_awaited()
    assert wrapper.dedup.pending
    durability.set_exception(ValueError("write failed"))
    await task
    markers.mark_seen.assert_not_awaited()
    assert not wrapper.dedup.pending
    assert not wrapper.dedup.committed
    await db.close()


@pytest.mark.parametrize("rollup_ready", [False, True])
async def test_calculator_watermark_and_revision_upsert(rollup_ready):
    from backend.features.calculator import MarketFeatureCalculator

    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)

    async def fetchval(sql, *args):
        if "cvd_rollup_ready" in sql:
            return now.replace(hour=0, minute=0) if rollup_ready else None
        return 0

    db = SimpleNamespace(
        transaction=MagicMock(return_value=AsyncMock()),
        fetch=AsyncMock(return_value=[]),
        fetchrow=AsyncMock(
            side_effect=[{"trade_count": 0}, None, {"liq_count": 0}] * 2
        ),
        fetchval=AsyncMock(side_effect=fetchval),
        execute=AsyncMock(),
    )
    context = AsyncMock()
    context.__aenter__.return_value = db
    calculator = MarketFeatureCalculator(SimpleNamespace(acquire=lambda: context))
    provisional = await calculator.calculate(
        "BTC-USDT-SWAP", now - timedelta(minutes=2), 1
    )
    final = await calculator.calculate("BTC-USDT-SWAP", now - timedelta(minutes=7), 1)
    assert not provisional.is_final
    assert final.is_final
    assert (
        "revision_count=market_features_1m.revision_count+1"
        in db.execute.call_args.args[0]
    )


async def test_redis_timeout_falls_back_to_pk_and_memory_cache_is_bounded():
    settings = Settings(
        _env_file=None,
        buffer_max_size=2,
        batch_size=2,
        redis_dedup_timeout_seconds=0.05,
    )
    client, pipe = cache(settings)

    async def stalled():
        await asyncio.Event().wait()

    pipe.execute.side_effect = stalled
    engine = DeduplicationEngine(settings, client)
    token = await asyncio.wait_for(engine.reserve("trade", "a", 1), 1)
    assert token is not None
    await engine.commit(token)
    assert engine.counts["redis_failures"] == 2
    for key in ("b", "c", "d"):
        engine._remember(key)
    assert len(engine.committed) == 2
    assert not engine.pending
    await client.close()


async def test_rest_catchup_uses_filled_and_low_rate():
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[LIQUIDATIONS])
    data = [{"instId": "BTC-USDT-SWAP", "details": []}]
    feed.http_conn.read = AsyncMock(return_value=json.dumps({"data": data}))
    feed._emit_liquidations = AsyncMock()
    pauses = []

    async def sleep(seconds):
        pauses.append(seconds)
        if seconds == 300:
            raise asyncio.CancelledError

    with patch("backend.collector.cryptofeed_wrapper.asyncio.sleep", side_effect=sleep):
        try:
            await feed._liquidations(["BTC-USDT-SWAP"])
        except asyncio.CancelledError:
            pass
    assert pauses == [0.5, 300]
    assert "state=filled" in feed.http_conn.read.call_args.args[0]
    feed._emit_liquidations.assert_awaited_once()
    assert feed._emit_liquidations.call_args.kwargs == {"backfill": True}
    await feed.shutdown()


async def test_trade_stream_publishes_every_trade_in_order_and_one_latest_write():
    client, pipe = cache(Settings(_env_file=None))
    published = asyncio.Event()

    async def executed():
        if pipe.publish.call_count == 20:
            published.set()
        return []

    pipe.execute.side_effect = executed
    for i in range(20):
        await client.set_latest("trade", trade(trade_id=str(i)))
    # Live publication runs independently of the 1s cache timer.
    await asyncio.wait_for(published.wait(), 0.25)
    assert [json.loads(c.args[1])["trade_id"] for c in pipe.publish.call_args_list] == [
        str(i) for i in range(20)
    ]
    pipe.eval.assert_not_called()
    await client.close()
    assert pipe.eval.call_count == 1
    assert pipe.eval.call_args.args[-1] == "0"  # no extra coalesced trade PUBLISH
    assert pipe.publish.call_count == 20
    assert client.trade_publish_dropped == 0


async def test_trade_publication_failure_overflow_and_shutdown_are_counted():
    client, pipe = cache(Settings(_env_file=None, buffer_max_size=2, batch_size=2))
    for i in range(3):
        await client.set_latest("trade", trade(trade_id=str(i)))
    assert len(client.trade_publications) == 2
    assert client.trade_publish_dropped == 1
    pipe.execute.side_effect = ConnectionError("Redis down")
    await client.flush_trades()
    assert not client.trade_publications
    assert client.trade_publish_dropped == 3
    assert client.trade_publish_failures == 1
    pipe.execute.side_effect = None
    await client.set_latest("trade", trade(trade_id="recovered"))
    await client.close()
    assert json.loads(pipe.publish.call_args.args[1])["trade_id"] == "recovered"
    assert client.trade_publish_dropped == 3


async def test_trade_admission_preserves_stream_order_across_durability_reordering():
    settings = Settings(_env_file=None, dedup_mode="memory", batch_flush_seconds=0.01)
    wrapper, db, redis = await make_wrapper(settings)
    futures = [asyncio.get_running_loop().create_future() for _ in range(2)]
    db.submit = AsyncMock(side_effect=futures)
    wrapper.quality.check = AsyncMock()
    obj = SimpleNamespace(symbol="BTC-USDT-SWAP")
    for i in range(2):
        await wrapper._handle(
            "trade", obj, 1700000000, lambda i=i: trade(trade_id=str(i))
        )
    await asyncio.sleep(0.01)
    futures[1].set_result(None)
    await asyncio.sleep(0.01)
    redis.set_latest.assert_not_awaited()
    futures[0].set_result(None)
    await wrapper.close()
    await db.close()
    assert [c.args[1].trade_id for c in redis.set_latest.call_args_list] == ["0", "1"]
    assert not wrapper.trade_publish_tails


async def test_rest_high_watermark_consumes_newest_first_then_skips_replay():
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[LIQUIDATIONS])
    feed.callback = AsyncMock()

    def row(timestamps):
        return {
            "instId": "BTC-USDT-SWAP",
            "details": [
                {"side": "sell", "sz": "2", "bkPx": str(price), "ts": str(ts)}
                for ts, price in timestamps
            ],
        }

    data = [row([(3000, 100), (2000, 100)]), row([(1000, 100)])]
    await feed._emit_liquidations(data, 4, backfill=True)
    assert feed.callback.await_count == 3  # all rows, not only the newest detail
    await feed._emit_liquidations(data, 5, backfill=True)
    assert feed.callback.await_count == 3
    await feed._emit_liquidations(
        [row([(4000, 100), (3000, 101), (3000, 100)])], 6, backfill=True
    )
    assert feed.callback.await_count == 5  # new timestamp and unseen tie at boundary
    await feed.shutdown()

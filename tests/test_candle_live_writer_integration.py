"""Disposable SQL equivalence including first revision and late insert queues."""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from test_basis_feature_integration import clear, database, event
from test_candle_live_writer import pass_and_shutdown

from backend.collector.mark_index_candles import MarkIndexCandleCollector
from backend.features.calculator import MarketFeatureCalculator

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


async def test_writer_same_rows_revisions_invalidations_and_transaction_timing():
    db = await database()
    symbols = ["WRITER" + uuid4().hex.upper() + "-USDT-SWAP" for _ in range(2)]
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=20
    )
    try:
        for batched, symbol in enumerate(symbols):
            o = MarkIndexCandleCollector(db, {}, lambda: {symbol})
            # An opted-in MISSING row must be queued by late accepted inserts.
            await MarketFeatureCalculator(db.pool).calculate(symbol, minute, 1)
            data = [
                event(symbol, minute, "mark", 100),
                event(symbol, minute, "index", 100),
            ]
            if batched:

                async def fetch():
                    await o.enqueue_live(data)

                o.fetch_live = fetch
                await pass_and_shutdown(o)
            else:
                for e in data:
                    await o.persist([e])
            assert await db.pool.fetchval(
                "SELECT 1 FROM basis_feature_invalidations WHERE symbol=$1", symbol
            )
            await db.pool.execute(
                "DELETE FROM basis_feature_invalidations WHERE symbol=$1", symbol
            )
            assert (
                await MarketFeatureCalculator(db.pool).calculate(symbol, minute, 1)
            ).basis_status == "VALID"
            revised = event(symbol, minute, "mark", 101)
            if batched:

                async def fetch_revision():
                    await o.enqueue_live([revised])
                    await o.enqueue_live([revised])

                o.fetch_live = fetch_revision
                await pass_and_shutdown(o)
            else:
                await o.persist([revised])
                await o.persist([revised])
            assert o.status()["timings_seconds"]["live"]["persist"]["count"] > 0

        async def rows(table, columns):
            result = []
            for symbol in symbols:
                result.append(
                    [
                        tuple(r)
                        for r in await db.pool.fetch(
                            f"SELECT {columns} FROM {table} WHERE symbol=$1 "
                            "ORDER BY time",
                            symbol,
                        )
                    ]
                )
            assert result[0] == result[1]

        await rows("mark_index_candles", "time,source,open,high,low,close")
        await rows("mark_index_candle_revisions", "time,source")
        await rows("basis_feature_invalidations", "time,generation")
        await rows("quality_logs", "data_type,issue_type,severity")
    finally:
        await clear(db, symbols)
        await db.close()


@pytest.mark.parametrize("failure_point", ["rollback", "lost_ack"])
async def test_retry_is_idempotent_for_rows_revision_and_invalidation(
    monkeypatch,
    failure_point,
):
    from contextlib import asynccontextmanager

    from backend.collector import mark_index_candles as module

    monkeypatch.setattr(module, "LIVE_FLUSH_BACKOFF", (0, 0))
    db = await database()
    symbol = "RETRY" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=20
    )

    class FaultDB:
        fail_next = True

        async def wait_for_background(self):
            await db.wait_for_background()

        @asynccontextmanager
        async def transaction(self):
            async with db.transaction() as conn:
                yield conn
                if self.fail_next and failure_point == "rollback":
                    self.fail_next = False
                    raise TimeoutError("before commit")
            if self.fail_next:
                self.fail_next = False
                raise TimeoutError("commit acknowledgement lost")

    fault = FaultDB()
    o = MarkIndexCandleCollector(fault, {}, lambda: {symbol})
    try:
        await MarketFeatureCalculator(db.pool).calculate(symbol, minute, 1)

        async def fetch():
            await o.enqueue_live(
                [
                    event(symbol, minute, "mark", 100),
                    event(symbol, minute, "index", 100),
                ]
            )

        o.fetch_live = fetch
        o.start_live_writer()
        await o.live_pass()
        await o.live_queue.join()
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM mark_index_candles WHERE symbol=$1", symbol
            )
            == 2
        )
        assert (
            await db.pool.fetchval(
                "SELECT generation FROM basis_feature_invalidations WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        await db.pool.execute(
            "DELETE FROM basis_feature_invalidations WHERE symbol=$1", symbol
        )
        assert (
            await MarketFeatureCalculator(db.pool).calculate(symbol, minute, 1)
        ).basis_status == "VALID"
        fault.fail_next = True

        async def revision():
            await o.enqueue_live([event(symbol, minute, "mark", 101)])

        o.fetch_live = revision
        await o.live_pass()
        await o.live_queue.join()
        # A subsequent pass repeats the revision without another claim or queue bump.
        await o.live_pass()
        await o.stop_live_writer()
        for table in ("mark_index_candle_revisions", "quality_logs"):
            assert (
                await db.pool.fetchval(
                    f"SELECT count(*) FROM {table} WHERE symbol=$1", symbol
                )
                == 1
            )
        assert (
            await db.pool.fetchval(
                "SELECT generation FROM basis_feature_invalidations WHERE symbol=$1",
                symbol,
            )
            == 0
        )
        assert o.status()["writer_flush_failures"] == {"timeout": 2}
        assert o.status()["writer_dropped_rows"] == o.status()["writer_restarts"] == 0
    finally:
        if o.live_writer_task is not None:
            await o.stop_live_writer()
        await clear(db, [symbol])
        await db.close()

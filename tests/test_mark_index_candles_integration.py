"""Disposable migration, revision storage and no feature invalidation."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from backend.collector.mark_index_candles import MarkIndexCandleCollector, parse_rows
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)


async def test_online_migration_revision_and_no_invalidation():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    await db.connect()
    symbol = "CANDLE" + uuid4().hex.upper() + "-USDT-SWAP"
    now = datetime.now(timezone.utc)
    minute = now.replace(second=0, microsecond=0) - timedelta(minutes=10)
    payload = [[str(int(minute.timestamp() * 1000)), "2", "3", "1", "2", "1"]]
    owner = MarkIndexCandleCollector(db, {}, lambda: {symbol})
    sql = Path("scripts/migrate_mark_index_candles.sql").read_text()
    try:
        # The database worker stays connected/running across both applications.
        async with db.pool.acquire() as conn:
            await conn.execute(sql)
            await conn.execute(sql)
        assert not db.worker.done()
        await db.pool.execute(
            "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
            "age_seconds,source_flags) VALUES ($1,$2,1,1,0,0)",
            minute,
            symbol,
        )
        unconfirmed = [[*payload[0][:-1], "0"]]
        await owner.persist(parse_rows(unconfirmed, symbol, "mark", now)[0])
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM mark_index_candles WHERE symbol=$1", symbol
            )
            == 0
        )
        for source in ["mark", "index"]:
            await owner.persist(parse_rows(payload, symbol, source, now)[0])
        await owner.persist(parse_rows(payload, symbol, "mark", now)[0])
        assert not await db.pool.fetchval(
            "SELECT 1 FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        payload[0][4] = "2.5"
        await owner.persist(parse_rows(payload, symbol, "mark", now)[0])
        restarted = MarkIndexCandleCollector(db, {}, lambda: {symbol})
        await restarted.persist(parse_rows(payload, symbol, "mark", now)[0])
        assert owner.status()["revisions"] == restarted.status()["revisions"] == 1
        assert (
            await db.pool.fetchval(
                "SELECT close FROM mark_index_candles WHERE symbol=$1 AND"
                " source='mark'",
                symbol,
            )
            == 2
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM quality_logs WHERE symbol=$1 AND"
                " issue_type='confirmed_revision'",
                symbol,
            )
            == 1
        )
        assert (
            await db.pool.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs WHERE"
                " hypertable_schema='public' AND"
                " hypertable_name='mark_index_candles' AND proc_name='policy_retention'"
            )
            == 1
        )
        # Even with an already calculated minute, neither live nor repair inserts
        # may enqueue recomputation in this collection-only step.
        extra = minute - timedelta(minutes=1)
        await db.pool.execute(
            "INSERT INTO market_features_1m(time,symbol,coverage,quality,"
            "age_seconds,source_flags) VALUES ($1,$2,1,1,0,0)",
            extra,
            symbol,
        )
        payload[0][0] = str(int(extra.timestamp() * 1000))
        await owner.persist(parse_rows(payload, symbol, "index", now)[0], repair=True)
        assert not await db.pool.fetchval(
            "SELECT 1 FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )

    finally:
        for table in [
            "mark_index_candles",
            "mark_index_candle_revisions",
            "quality_logs",
            "feature_invalidations",
            "feature_invalidations_recent",
            "market_features_1m",
        ]:
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()


async def test_gap_query_listing_floor_and_empty_exclusion():
    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    await db.connect()
    symbol = "GAP" + uuid4().hex.upper() + "-USDT-SWAP"
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=3
    )
    listed = end - timedelta(minutes=3, seconds=20)
    o = MarkIndexCandleCollector(
        db, {}, lambda: {symbol}, listing_times=lambda: {symbol: listed}
    )
    try:
        rows = await o.gaps(end - timedelta(hours=1), end)
        assert len(rows) == 6 and min(r["time"] for r in rows) == end - timedelta(
            minutes=3
        )
        for _ in range(3):
            o.attempts["index"].increment(symbol, end - timedelta(minutes=1))
        assert len(await o.gaps(end - timedelta(hours=1), end)) == 5
    finally:
        await db.close()


OLD_GAP_QUERY = (
    "SELECT s.symbol,k.source,m AS time FROM "
    "unnest($1::text[],$2::timestamptz[]) s(symbol,first_minute) "
    "CROSS JOIN unnest($3::text[]) k(source) CROSS JOIN LATERAL "
    "generate_series(s.first_minute,$4::timestamptz-interval '1 minute',"
    "interval '1 minute') m WHERE NOT EXISTS "
    "(SELECT 1 FROM mark_index_candles c WHERE c.symbol=s.symbol "
    "AND c.source=k.source AND c.time=m AND c.time >= $5 AND c.time<$4) "
    "ORDER BY m DESC,s.symbol,k.source"
)


async def test_count_first_gaps_equal_old_query_across_boundaries():
    from contextlib import asynccontextmanager

    db = TimescaleClient(
        Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            db_pool_min_size=1,
            db_pool_size=3,
        )
    )
    await db.connect()
    symbols = sorted("SCAN" + uuid4().hex.upper() + "-USDT-SWAP" for _ in range(3))
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=3
    )
    start = end - timedelta(minutes=10)
    floors = {}
    o = MarkIndexCandleCollector(db, {}, lambda: set(symbols), lambda: floors)
    original_transaction = db.transaction
    calls = []

    class Proxy:
        def __init__(self, conn):
            self.conn = conn

        async def fetch(self, sql, *args):
            calls.append((sql, args))
            return await self.conn.fetch(sql, *args)

    @asynccontextmanager
    async def transaction():
        async with original_transaction() as conn:
            yield Proxy(conn)

    db.transaction = transaction

    async def compare(complete=False):
        begins = []
        for symbol in symbols:
            listed = floors.get(symbol, start)
            if listed.second or listed.microsecond:
                listed = listed.replace(second=0, microsecond=0) + timedelta(minutes=1)
            begins.append(max(start, listed))
        old = await db.pool.fetch(
            OLD_GAP_QUERY, symbols, begins, ["mark", "index"], end, start
        )
        wanted = [
            dict(r)
            for r in old
            if o.attempts[r["source"]].get((r["symbol"], r["time"])) < 3
        ]
        calls.clear()
        actual = await o.gaps(start, end)
        assert [dict(r) for r in actual] == wanted
        if complete:
            assert len(calls) == 1 and "generate_series" not in calls[0][0]

    try:
        await db.pool.execute(
            "INSERT INTO mark_index_candles(time,symbol,source,open,high,low,close,"
            "receipt_timestamp) SELECT t,s,k,2,3,1,2,now() FROM "
            "unnest($1::text[]) s CROSS JOIN unnest(ARRAY['mark','index']) k "
            "CROSS JOIN generate_series($2::timestamptz,"
            "$3::timestamptz-interval '1 minute',interval '1 minute') t",
            symbols,
            start,
            end,
        )
        await compare(complete=True)
        for symbol, source, minute in [
            (symbols[0], "mark", end - timedelta(minutes=2)),
            (symbols[0], "mark", end - timedelta(minutes=3)),
            (symbols[1], "index", end - timedelta(minutes=5)),
        ]:
            await db.pool.execute(
                "DELETE FROM mark_index_candles WHERE symbol=$1 "
                "AND source=$2 AND time=$3",
                symbol,
                source,
                minute,
            )
        await compare()
        assert len(calls) == 2 and len(calls[1][1][0]) == 2  # only two short groups
        await db.pool.execute(
            "DELETE FROM mark_index_candles WHERE symbol=$1 AND source='mark'",
            symbols[2],
        )
        await compare()
        floors[symbols[0]] = end - timedelta(minutes=7, seconds=20)
        await compare()  # pre-listing rows must not hide post-listing gaps
        for _ in range(3):
            o.attempts["mark"].increment(symbols[0], end - timedelta(minutes=2))
            # This exhausted slot exists in DB; exclude it from both counts.
            o.attempts["mark"].increment(symbols[0], end - timedelta(minutes=1))
        await compare()
        assert any(
            r["time"] == end - timedelta(minutes=3) and r["symbol"] == symbols[0]
            for r in await o.gaps(start, end)
        )
    finally:
        await db.pool.execute(
            "DELETE FROM mark_index_candles WHERE symbol=ANY($1::text[])", symbols
        )
        await db.close()

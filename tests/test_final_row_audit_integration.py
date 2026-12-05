"""Synthetic disposable DB only; every late injection bypasses invalidation."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import asyncpg
import pytest
from test_basis_feature_integration import clear, database

from backend.features.audit import Queries, run_audit
from backend.features.calculator import MarketFeatureCalculator

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Disposable DB required",
)


@pytest.fixture
async def dataset():
    db = await database()
    await db.pool.execute(Path("scripts/migrate_collection_modes.sql").read_text())
    symbol = "AUDIT" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        hours=2
    )
    try:
        for offset in range(4):
            stamp = minute + timedelta(minutes=offset)
            await db.pool.execute(
                "INSERT INTO candles(time,symbol,receipt_timestamp,interval,"
                "open,high,low,close,volume) VALUES($1,$2,$1,'1m',100,101,99,100,1)",
                stamp,
                symbol,
            )
            await MarketFeatureCalculator(db.pool).calculate(symbol, stamp, 0.1)
        yield db, symbol, minute
    finally:
        for table in ["trades", "candles", "orderbook_snapshots", "long_short_ratios"]:
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await clear(db, [symbol])
        await db.close()


async def audit(dataset, **kwargs):
    db, symbol, minute = dataset
    async with db.pool.acquire() as conn:
        return await run_audit(
            conn,
            {symbol: 0.1},
            since=minute,
            until=minute + timedelta(minutes=4),
            symbols=[symbol],
            sample=4,
            seed=32,
            pause=0,
            **kwargs,
        )


async def test_deterministic_read_split_and_no_writes(dataset):
    db, symbol, minute = dataset
    before = [
        dict(r)
        for r in await db.pool.fetch(
            "SELECT * FROM market_features_1m WHERE symbol=$1 ORDER BY time",
            symbol,
        )
    ]
    report = await audit(dataset)
    assert report["checked"] == report["identical"] == 4
    assert report["different"] == 0
    # Each audit row owns its MVCC snapshot, including collection intent.
    assert report["queries_per_row"] == [15] * 4
    again = await audit(dataset)
    assert again["checked"] == 4 and again["different"] == 0
    assert again["sample_keys"] == report["sample_keys"]
    after = [
        dict(r)
        for r in await db.pool.fetch(
            "SELECT * FROM market_features_1m WHERE symbol=$1 ORDER BY time",
            symbol,
        )
    ]
    assert before == after

    # Attempt a write from inside the actual audit read interface.
    async def attempt_write(self, conn, *args, **kwargs):
        await conn.db.execute("DELETE FROM market_features_1m WHERE symbol=$1", symbol)

    with patch.object(MarketFeatureCalculator, "read_feature", attempt_write):
        with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
            await audit(dataset)
    assert (
        await db.pool.fetchval(
            "SELECT count(*) FROM market_features_1m WHERE symbol=$1",
            symbol,
        )
        == 4
    )


@pytest.mark.parametrize(
    "cause,column",
    [
        ("trades", "trade_count"),
        ("book", "book_status"),
        ("long_short", "account_ls_status"),
        ("mark_index", "basis_status"),
        ("quality_logs", "quality"),
    ],
)
async def test_injected_late_source_classification(dataset, cause, column):
    db, symbol, minute = dataset
    end = minute + timedelta(minutes=1)
    now = datetime.now(timezone.utc)
    assert await db.pool.fetchval("SHOW track_commit_timestamp") == "on"
    if cause == "trades":
        await db.pool.execute(
            "INSERT INTO trades(time,symbol,receipt_timestamp,trade_id,price,"
            "quantity,side) VALUES($1,$2,$3,'audit',100,1,'buy')",
            minute,
            symbol,
            now,
        )
    elif cause == "book":
        await db.pool.execute(
            "INSERT INTO orderbook_snapshots(time,symbol,receipt_timestamp,"
            "book_timestamp,bids,asks) VALUES($1,$2,$3,$4,'[[99,1]]','[[101,1]]')",
            end - timedelta(seconds=5),
            symbol,
            now,
            end - timedelta(seconds=5),
        )
    elif cause == "long_short":
        await db.pool.execute(
            "INSERT INTO long_short_ratios(time,symbol,metric,period,ratio,"
            "receipt_timestamp) VALUES($1,$2,'all_accounts','5m',1,$3)",
            minute,
            symbol,
            end,
        )
    elif cause == "mark_index":
        await db.pool.execute(
            "INSERT INTO mark_index_candles(time,symbol,source,open,high,low,"
            "close,receipt_timestamp) SELECT $1,$2,s,100,100,100,100,$3 "
            "FROM unnest(ARRAY['mark','index']) s",
            minute,
            symbol,
            now,
        )
    else:
        await db.pool.execute(
            "INSERT INTO quality_logs(time,event_id,data_type,symbol,issue_type,"
            "severity,details) VALUES($1,$2,'trades',$3,'audit','error','{}')",
            minute,
            uuid4(),
            symbol,
        )
    report = await audit(dataset)
    assert report["different"] >= 1
    change = report["columns"][column]["examples"][0]
    assert change["causes"] == [cause]
    assert change["evidence"][cause]["late_count"] > 0
    assert report["causes"][cause] >= 1
    # Commit evidence is essential for receipt<=end and quality_logs.
    if cause in {"long_short", "quality_logs"}:
        assert change["evidence"][cause]["latest_commit"] > end + timedelta(minutes=6)


async def test_skips_pending_nonfinal_and_retention(dataset):
    db, symbol, minute = dataset
    await db.pool.execute(
        "UPDATE market_features_1m SET is_final=false WHERE symbol=$1 AND time=$2",
        symbol,
        minute,
    )
    await db.pool.execute(
        "INSERT INTO feature_invalidations(symbol,first_minute,last_minute) "
        "VALUES($1,$2,$2)",
        symbol,
        minute + timedelta(minutes=1),
    )
    await db.pool.execute(
        "INSERT INTO basis_feature_invalidations(time,symbol) VALUES($1,$2)",
        minute + timedelta(minutes=2),
        symbol,
    )
    await db.pool.execute(
        "INSERT INTO liquidation_feature_invalidations(time,symbol) VALUES($1,$2)",
        minute + timedelta(minutes=3),
        symbol,
    )
    old = minute - timedelta(days=8)
    await db.pool.execute(
        "INSERT INTO market_features_1m(time,symbol,coverage,quality,age_seconds,"
        "source_flags,is_final) VALUES($1,$2,0,0,600,0,true)",
        old,
        symbol,
    )
    report = await audit(dataset)
    assert report["checked"] == report["identical"] == 0
    assert report["skips"] == {
        "not_final": 1,
        "feature_pending": 1,
        "basis_pending": 1,
        "liquidation_pending": 1,
    }
    async with db.pool.acquire() as conn:
        report = await run_audit(
            conn,
            {symbol: 0.1},
            since=old,
            until=minute + timedelta(minutes=4),
            symbols=[symbol],
            pause=0,
        )
    # Bounded random draws may miss the sole eligible row in this sparse window.
    assert report["checked"] == report["identical"] <= 1
    assert report["different"] == 0
    assert report["since"] > old
    assert all(k["time"] >= report["since"] for k in report["sample_keys"])
    assert report["sampled"] <= report["draw_limit"]
    assert sum(report["skips"].values()) + report["checked"] == report["sampled"]


async def test_budget_partial_report(dataset):
    # A pause much longer than the wall budget ends after one completed row.
    db, symbol, minute = dataset
    async with db.pool.acquire() as conn:
        report = await run_audit(
            conn,
            {symbol: 0.1},
            since=minute,
            until=minute + timedelta(minutes=4),
            sample=4,
            symbols=[symbol],
            max_seconds=1,
            pause=10,
        )
    assert report["stopped"] == "max_seconds"
    assert report["checked"] == report["identical"] == 1
    assert report["different"] == 0
    assert report["wall_seconds"] < 2


async def test_unknown_when_insert_timestamp_unavailable(dataset):
    db, symbol, minute = dataset
    await db.pool.execute(
        "INSERT INTO long_short_ratios(time,symbol,metric,period,ratio,"
        "receipt_timestamp) VALUES($1,$2,'all_accounts','5m',1,$3)",
        minute,
        symbol,
        minute + timedelta(minutes=1),
    )
    original = Queries.fetchval

    async def no_commit_tracking(self, query, *args):
        if query == "SHOW track_commit_timestamp":
            return "off"
        return await original(self, query, *args)

    with patch.object(Queries, "fetchval", no_commit_tracking):
        report = await audit(dataset)
    assert report["columns"]["account_ls_status"]["examples"][0]["causes"] == [
        "unknown"
    ]


async def test_statement_timeout_is_clean_partial_stop(dataset):
    original = Queries.fetchval

    async def slow(self, query, *args):
        if query.startswith("SELECT ready_from"):
            return await original(self, "SELECT pg_sleep(1)")
        return await original(self, query, *args)

    with patch.object(Queries, "fetchval", slow):
        report = await audit(dataset, statement_timeout=0.02)
    assert report["stopped"] == "complete"
    assert report["skips"]["row_timeout"] == 4
    assert report["checked"] == report["identical"] == report["different"] == 0


async def test_evidence_timeout_isolated_and_day_only_for_cvd(dataset):
    from backend.features.audit import evidence

    db, symbol, minute = dataset
    queries = []
    original = Queries.fetchrow

    async def timeout_trade(self, query, *args):
        queries.append((query, args))
        if "FROM trades WHERE" in query and query.startswith("SELECT count(*)"):
            await self.db.execute("SELECT set_config('statement_timeout','10ms',true)")
            await self.db.execute("SELECT pg_sleep(0.1)")
        return await original(self, query, *args)

    await db.pool.execute(
        "INSERT INTO mark_index_candles(time,symbol,source,open,high,low,close,"
        "receipt_timestamp) SELECT $1,$2,s,100,100,100,100,now() "
        "FROM unnest(ARRAY['mark','index']) s",
        minute,
        symbol,
    )
    await db.pool.execute(
        "UPDATE market_features_1m SET trade_count=99 WHERE symbol=$1",
        symbol,
    )
    with patch.object(Queries, "fetchrow", timeout_trade):
        report = await audit(dataset)
    assert report["stopped"] == "complete"
    assert report["checked"] == 4
    proof = report["columns"]["trade_count"]["examples"][0]["evidence"]
    assert proof["trades"]["evidence_timeout"]
    assert report["columns"]["basis_status"]["examples"][0]["evidence"]["mark_index"]
    assert any(args[1] == minute for q, args in queries if "FROM trades WHERE" in q)
    async with db.pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            with patch.object(Queries, "fetchrow", timeout_trade):
                day = await evidence(Queries(conn), symbol, minute, False, {"cvd"}, 2)
    assert day["trades"]["window"] == "day"
    assert queries[-1][1][1] == minute.replace(hour=0, minute=0)


async def test_sampled_absent_and_missing_sizes_only(dataset):
    db, symbol, minute = dataset
    async with db.pool.acquire() as conn:
        report = await run_audit(
            conn,
            {symbol: 0.1},
            since=minute,
            until=minute + timedelta(minutes=8),
            sample=8,
            symbols=[symbol],
            pause=0,
        )
        assert report["checked"] == 4 and report["skips"] == {"row_absent": 4}
        report = await run_audit(
            conn,
            {},
            since=minute,
            until=minute + timedelta(minutes=4),
            sample=4,
            symbols=[symbol],
            pause=0,
        )
        assert report["checked"] == 0 and report["skips"] == {
            "missing_contract_size": 4
        }

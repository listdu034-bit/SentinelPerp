"""Real SQL parity, guarded concurrent updates and transaction-level retries."""

import json
import os
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from backend.features.calculator import (
    BASIS_QUERY,
    MarketFeatureCalculator,
    basis_features,
)
from scripts.backfill_basis_obi import COLUMNS, OBI_START, backfill, basis_batch_sources
from tests.db_cleanup import drop_test_schema

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
M = OBI_START


@pytest_asyncio.fixture
async def store():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "backfill_" + uuid4().hex
    await admin.execute(f"CREATE SCHEMA {schema}")
    for table in (
        "market_features_1m",
        "mark_index_candles",
        "mark_index_candle_revisions",
        "orderbook_snapshots",
    ):
        await admin.execute(
            f"CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL)"
        )
    db = await asyncpg.connect(dsn, server_settings={"search_path": schema + ",public"})
    other = await asyncpg.connect(
        dsn, server_settings={"search_path": schema + ",public"}
    )
    try:
        yield SimpleNamespace(db=db, other=other)
    finally:
        await other.close()
        await db.close()
        await drop_test_schema(admin, schema)
        await admin.close()


async def seed_feature(db, symbol, offset=0, **extra):
    columns = {
        "time": M + timedelta(minutes=offset),
        "symbol": symbol,
        "coverage": 0.6,
        "quality": 0.6,
        "age_seconds": 42,
        "source_flags": 3,
        "is_final": offset % 2 == 0,
        "revision_count": 5,
        "price_close": 123,
        **extra,
    }
    await db.execute(
        "INSERT INTO market_features_1m ("
        + ",".join(columns)
        + ") VALUES ("
        + ",".join(f"${i + 1}" for i in range(len(columns)))
        + ")",
        *columns.values(),
    )


async def snapshot(db):
    return [
        dict(r)
        for r in await db.fetch("SELECT * FROM market_features_1m ORDER BY time,symbol")
    ]


def quiet(*args, **kwargs):
    pass


async def test_basis_batch_parity_dry_run_guards_and_idempotence(store):
    db = store.db
    for i, state in enumerate(
        ("BOTH", "ONE", "REVISED", "NONE", "ZERO", "KNOWN", "DIFFERENT")
    ):
        offset = i // 2
        symbol = (
            "BFPAIR" if state in ("BOTH", "ZERO") else "BF" + state
        ) + "-USDT-SWAP"
        await seed_feature(db, symbol, offset)
        if state != "NONE":
            for source in ("mark",) if state == "ONE" else ("mark", "index"):
                close = 100 if state == "ZERO" or source == "index" else 101
                await db.execute(
                    "INSERT INTO mark_index_candles(time,symbol,source,"
                    "open,high,low,close,"
                    "receipt_timestamp) "
                    "VALUES($1,$2,$3,$4,$4,$4,$4,$1::timestamptz+interval '1 day')",
                    M + timedelta(minutes=offset),
                    symbol,
                    source,
                    close,
                )
            if state == "REVISED":
                await db.execute(
                    "INSERT INTO mark_index_candle_revisions(time,symbol,source) "
                    "VALUES($1,$2,'mark')",
                    M + timedelta(minutes=offset),
                    symbol,
                )
    stop = M + timedelta(minutes=7)
    sources = await basis_batch_sources(db, M, stop)
    calc = MarketFeatureCalculator(None)
    for row in await snapshot(db):
        per_row = {
            r["source"]: dict(r)
            for r in await db.fetch(BASIS_QUERY, row["time"], row["symbol"])
        }
        batched = sources.get((row["time"], row["symbol"]), {})
        assert {
            k: {c: v[c] for c in ("source", "close", "revised")}
            for k, v in batched.items()
        } == per_row
        live = await calc.read_feature(db, row["symbol"], row["time"], 1, None)
        assert live.model_dump(include=set(COLUMNS["basis"])) == basis_features(batched)
    await db.execute(
        "UPDATE market_features_1m SET mark_close=101,index_close=100,"
        "basis_mark_index_bps=100,basis_status='VALID' "
        "WHERE symbol='BFKNOWN-USDT-SWAP'"
    )
    await db.execute(
        "UPDATE market_features_1m SET mark_close=999,basis_status='INVALID' "
        "WHERE symbol='BFDIFFERENT-USDT-SWAP'"
    )
    original = await snapshot(db)
    report = await backfill(db, "basis", M, stop, emit=quiet, sleep_seconds=0)
    assert await snapshot(db) == original
    assert (
        report["null_status_rows"] == 5
        and report["identical"] == report["different"] == 1
    )
    assert report["statuses"] == {"VALID": 2, "MISSING": 2, "INVALID": 1}
    report = await backfill(
        db, "basis", M, stop, apply=True, emit=quiet, sleep_seconds=0
    )
    assert report["rows_updated"] == 5
    for before, after in zip(original, await snapshot(db)):
        if before["basis_status"] is not None:
            assert after == before
        else:
            assert after["revision_count"] == before["revision_count"] + 1
            assert {
                k: v
                for k, v in after.items()
                if k not in (*COLUMNS["basis"], "revision_count")
            } == {
                k: v
                for k, v in before.items()
                if k not in (*COLUMNS["basis"], "revision_count")
            }
    rerun = await backfill(
        db, "basis", M, stop, apply=True, emit=quiet, sleep_seconds=0
    )
    assert rerun["rows_updated"] == 0 and rerun["different"] == 1


async def test_obi_matches_live_selection_and_leaves_earlier_rows_unassessed(store):
    db = store.db
    sizes, expected = {}, {}
    for i, state in enumerate(("MISSING", "STALE", "NO_BAND", "UNCOVERED", "VALID")):
        symbol = "OBIBF" + state.replace("_", "") + "-USDT-SWAP"
        sizes[symbol] = 0.01
        await seed_feature(db, symbol)
        if state != "MISSING":
            await db.execute(
                "INSERT INTO orderbook_snapshots(time,symbol,receipt_timestamp,"
                "book_timestamp,bids,asks,"
                "depth_source,mid,bid_qty_px_10bps,ask_qty_px_10bps) "
                "VALUES($1,$2,$1,$3,'[[99,1]]','[[101,2]]',$4,100,$5,200)",
                M + timedelta(seconds=59),
                symbol,
                M + timedelta(seconds=29 if state == "STALE" else 59),
                None if state == "NO_BAND" else "books:400",
                None if state == "UNCOVERED" else 100,
            )
        live = await MarketFeatureCalculator(None).read_feature(
            db, symbol, M, sizes[symbol], None
        )
        expected[symbol] = live.model_dump(include=set(COLUMNS["obi"]))
        assert expected[symbol]["obi_10bps_status"] == state
    sizes["KNOWNOBI-USDT-SWAP"] = 0.01
    await seed_feature(
        db,
        "KNOWNOBI-USDT-SWAP",
        obi_10bps_status="VALID",
        bid_depth_10bps_usd=900,
        ask_depth_10bps_usd=300,
        obi_10bps=0.5,
    )
    await seed_feature(db, "EARLIER-USDT-SWAP", -1)
    before = await snapshot(db)
    dry = await backfill(
        db, "obi", M, M + timedelta(minutes=1), contract_sizes=sizes, emit=quiet
    )
    assert dry["rows_updated"] == 0 and await snapshot(db) == before
    result = await backfill(
        db,
        "obi",
        M,
        M + timedelta(minutes=1),
        apply=True,
        contract_sizes=sizes,
        emit=quiet,
    )
    assert result["rows_updated"] == 5 and result["different"] == 1
    for old, row in zip(before, await snapshot(db)):
        if row["time"] < M or old["obi_10bps_status"] is not None:
            assert row == old
        else:
            assert {k: row[k] for k in COLUMNS["obi"]} == expected[row["symbol"]]
            assert row["revision_count"] == 6
            assert {
                k: v
                for k, v in row.items()
                if k not in (*COLUMNS["obi"], "revision_count")
            } == {
                k: v
                for k, v in old.items()
                if k not in (*COLUMNS["obi"], "revision_count")
            }
    assert (
        await backfill(
            db,
            "obi",
            M,
            M + timedelta(minutes=1),
            apply=True,
            contract_sizes=sizes,
            emit=quiet,
        )
    )["rows_updated"] == 0


async def test_concurrent_live_winner_is_never_overwritten(store):
    await seed_feature(store.db, "RACE-USDT-SWAP")
    live = None

    class Race:
        def transaction(self, **kwargs):
            return store.db.transaction(**kwargs)

        async def fetch(self, *args):
            return await store.db.fetch(*args)

        async def execute(self, sql, *args):
            nonlocal live
            if sql.startswith("UPDATE market_features_1m"):
                await store.other.execute(
                    "UPDATE market_features_1m SET basis_status='VALID',"
                    "mark_close=777,revision_count=6,price_close=888"
                )
                live = await snapshot(store.other)
            return await store.db.execute(sql, *args)

    result = await backfill(
        Race(), "basis", M, M + timedelta(minutes=1), apply=True, emit=quiet
    )
    assert result["rows_updated"] == 0
    assert await snapshot(store.db) == live


async def test_held_lock_retries_three_times_then_rolls_back_whole_batch(store):
    await seed_feature(store.db, "A-USDT-SWAP")
    await seed_feature(store.db, "B-USDT-SWAP")
    before = await snapshot(store.db)
    events = []
    async with store.other.transaction():
        await store.other.execute(
            "SELECT * FROM market_features_1m WHERE symbol='B-USDT-SWAP' FOR UPDATE"
        )
        with pytest.raises(asyncpg.LockNotAvailableError):
            await backfill(
                store.db,
                "basis",
                M,
                M + timedelta(minutes=1),
                apply=True,
                sleep_seconds=0,
                emit=lambda value, **kw: events.append(json.loads(value)),
            )
    assert len(events) == 4 and [e["attempt"] for e in events] == [1, 2, 3, 4]
    assert await snapshot(store.db) == before


async def test_later_obi_dry_run_reports_populated_rows_identical(store):
    db = store.db
    start = M + timedelta(hours=3)  # 15:33, after the apply window.
    for i in range(12):
        symbol = f"OBILATER{i}-USDT-SWAP"
        await seed_feature(db, symbol, 180 + i)
        await db.execute(
            "INSERT INTO orderbook_snapshots(time,symbol,receipt_timestamp,"
            "book_timestamp,bids,asks,depth_source,mid,bid_qty_px_10bps,"
            "ask_qty_px_10bps) VALUES($1,$2,$1,$1,'[[99,1]]','[[101,2]]',"
            "'books:400',100,100,200)",
            start + timedelta(minutes=i, seconds=59),
            symbol,
        )
        live = await MarketFeatureCalculator(None).read_feature(
            db, symbol, start + timedelta(minutes=i), 0.01, None
        )
        values = live.model_dump()
        await db.execute(
            "UPDATE market_features_1m SET bid_depth_10bps_usd=$3,"
            "ask_depth_10bps_usd=$4,obi_10bps=$5,obi_10bps_status=$6 "
            "WHERE time=$1 AND symbol=$2",
            start + timedelta(minutes=i),
            symbol,
            *(values[c] for c in COLUMNS["obi"]),
        )
    before = await snapshot(db)
    report = await backfill(
        db,
        "obi",
        start,
        start + timedelta(minutes=12),
        sleep_seconds=0,
        contract_sizes={r["symbol"]: 0.01 for r in before},
        emit=quiet,
    )
    assert report["rows_read"] == report["identical"] == 12
    assert (
        report["different"] == report["null_status_rows"] == report["rows_updated"] == 0
    )
    assert await snapshot(db) == before
    with pytest.raises(ValueError, match="--apply is restricted"):
        await backfill(db, "obi", start, start + timedelta(minutes=12), apply=True)

"""Exact-minute queue for late liquidations."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from backend.config.settings import Settings
from backend.features import invalidation
from backend.features.invalidation import invalidate
from backend.features.runtime import BASIS_CLEANUP_BATCH, M2Runtime
from backend.storage.models import Candle, Liquidation, Trade

ROOT = Path(__file__).parents[1]
TABLE = """CREATE TABLE IF NOT EXISTS liquidation_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);"""


def test_liquidation_queue_sql_matches_init_and_follows_ci_order():
    migration = (ROOT / "scripts/migrate_liquidation_row_queue.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_liquidation_row_queue.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert TABLE in migration
    assert TABLE in init
    assert "lock_timeout = '2s'" in migration
    assert "lock_timeout = '2s'" in rollback
    assert "ALTER TABLE" not in migration
    assert "UPDATE " not in migration
    assert rollback.count("DROP TABLE IF EXISTS") == 1
    assert "DROP TABLE IF EXISTS liquidation_feature_invalidations;" in rollback
    ordered = ci.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert ordered.index("migrate_liquidation_row_queue") == ordered.index(
        "migrate_case_analysis"
    ) + 1
    assert ordered[ordered.index("migrate_retire_oi_direction") :][:3] == [
        "migrate_retire_oi_direction",
        "migrate_case_library",
        "migrate_collection_modes",
    ]


NOW = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"


def liquidation(minute, symbol=BTC, liquidation_id="1"):
    return Liquidation(
        time=minute + timedelta(seconds=3),
        receipt_timestamp=NOW,
        symbol=symbol,
        liquidation_id=liquidation_id,
        side="sell",
        quantity="2",
        price="100",
    )


def candle(minute, symbol=ETH):
    return Candle(
        time=minute,
        receipt_timestamp=NOW,
        symbol=symbol,
        open=1,
        high=1,
        low=1,
        close=1,
        volume=1,
    )


def trade(minute, symbol=BTC):
    return Trade(
        time=minute,
        receipt_timestamp=NOW,
        symbol=symbol,
        trade_id="t",
        price="100",
        quantity="1",
        side="buy",
    )


async def test_late_liquidation_is_one_exact_row_and_not_a_range(monkeypatch):
    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: NOW))
    minute = NOW - 30 * MINUTE
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, [liquidation(minute), liquidation(minute, liquidation_id="2")])
    assert db.execute.await_count == 1
    sql, times, symbols = db.execute.call_args.args
    assert "INSERT INTO liquidation_feature_invalidations" in sql
    assert "JOIN market_features_1m f" in sql
    assert "generation=liquidation_feature_invalidations.generation+1" in sql
    assert "feature_invalidations" not in sql.replace(
        "liquidation_feature_invalidations", ""
    )
    assert times == [minute] and symbols == [BTC]
    db.execute.reset_mock()
    await invalidate(db, [liquidation(minute, liquidation_id="3")])
    assert db.execute.await_count == 1
    assert db.execute.call_args.args[1:] == ([minute], [BTC])


async def test_fresh_liquidation_is_not_queued_and_other_events_still_range(
    monkeypatch,
):
    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: NOW))
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, [liquidation(NOW - MINUTE)])
    db.execute.assert_not_awaited()
    await invalidate(db, [trade(NOW - 30 * MINUTE), candle(NOW - 30 * MINUTE)])
    sqls = [call.args[0] for call in db.execute.call_args_list]
    assert not any("liquidation_feature_invalidations" in sql for sql in sqls)
    assert any("INSERT INTO feature_invalidations" in sql for sql in sqls)


async def test_mixed_batch_splits_liquidations_from_ranges(monkeypatch):
    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: NOW))
    minute = NOW - timedelta(hours=8)
    older = minute - timedelta(hours=3)
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(
        db,
        [
            liquidation(older),
            candle(minute, BTC),
            liquidation(minute, ETH, "eth"),
        ],
    )
    calls = {call.args[0]: call.args[1:] for call in db.execute.call_args_list}
    liquidation_sql = next(
        sql for sql in calls if "liquidation_feature_invalidations" in sql
    )
    assert calls[liquidation_sql] == ([older, minute], [BTC, ETH])
    range_sql = next(
        sql for sql in calls if sql.startswith("INSERT INTO feature_invalidations ")
    )
    assert calls[range_sql] == ([BTC], [minute], [minute + 59 * MINUTE])
    assert not any("feature_invalidations_recent" in sql for sql in calls)


def queued(minute, symbol=BTC, generation=4):
    return {"time": minute, "symbol": symbol, "generation": generation}


async def run_lane(cap, rows, *, ranges=None, fail=None, chunk=60):
    ranges = ranges or {}
    queries = []

    async def fetch(sql, *args):
        queries.append((sql, args))
        if "FROM liquidation_feature_invalidations" in sql:
            return list(rows[: args[-1]])
        if "SELECT * FROM feature_invalidations_recent " in sql:
            return ranges.get("recent", [])
        if "SELECT * FROM feature_invalidations " in sql:
            return ranges.get("history", [])
        if "WHERE symbol=$1 AND time >= $2" in sql:
            return [{"symbol": args[0], "time": args[1]}]
        return []

    db = SimpleNamespace(fetch=AsyncMock(side_effect=fetch), execute=AsyncMock())
    context = AsyncMock()
    context.__aenter__.return_value = db
    runtime = object.__new__(M2Runtime)
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.settings = Settings(
        _env_file=None,
        feature_max_calculations_per_tick=cap,
        feature_concurrency=1,
        feature_invalidation_chunk_minutes=chunk,
    )
    runtime.startup_cursor = NOW
    runtime.startup_end = NOW
    runtime.instruments = AsyncMock(return_value={BTC: 1, ETH: 1})
    runtime.maintain_basis_queue = AsyncMock()
    runtime.maintain_liquidation_queue = AsyncMock()
    runtime._refresh_cvd_queue = AsyncMock()
    runtime._feature_holes = AsyncMock(return_value=[])
    runtime.floors = SimpleNamespace(
        load=AsyncMock(return_value={}), observe=lambda *_args: None
    )
    runtime.liquidation_backlog = {
        "queue_size": len(rows),
        "oldest_pending_since": NOW - 30 * MINUTE,
        "cleanup_deleted": 0,
        "no_feature": 0,
        "not_in_catalog": 0,
    }

    async def calculate(symbol, minute, _size):
        if fail == (symbol, minute):
            raise ValueError("source unavailable")

    runtime.calculator = SimpleNamespace(calculate=AsyncMock(side_effect=calculate))

    async def job(_name, callback):
        await callback()

    runtime._job = job
    await runtime.feature_tick()
    return runtime, db, queries


async def test_lane_recomputes_exact_rows_before_ranges_and_uses_generation_cas(
    caplog,
):
    caplog.set_level("INFO", logger="backend.features.runtime")
    minute = NOW - 30 * MINUTE
    recent_minute = NOW - 10 * MINUTE
    runtime, db, queries = await run_lane(
        2,
        [queued(minute, generation=4)],
        ranges={
            "recent": [
                {
                    "symbol": ETH,
                    "first_minute": recent_minute,
                    "last_minute": recent_minute,
                    "generation": 2,
                }
            ]
        },
    )
    called = [call.args[:2] for call in runtime.calculator.calculate.call_args_list]
    assert called == [(BTC, minute), (ETH, recent_minute)]
    liquidation_at = next(
        index
        for index, (sql, _args) in enumerate(queries)
        if "FROM liquidation_feature_invalidations" in sql
    )
    recent_at = next(
        index
        for index, (sql, _args) in enumerate(queries)
        if "SELECT * FROM feature_invalidations_recent " in sql
    )
    assert liquidation_at < recent_at
    executed = [call.args[0] for call in db.execute.call_args_list]
    assert "DELETE FROM liquidation_feature_invalidations " in executed[0]
    assert "AND generation=$3" in executed[0]
    assert "DELETE FROM feature_invalidations_recent " in executed[1]
    assert db.execute.call_args_list[0].args[1:] == (minute, BTC, 4)
    assert "liquidation_dirty_rows=1" in caplog.text
    assert "liquidation_queue_size=1" in caplog.text


async def test_lane_respects_remaining_cap_and_does_not_open_ranges():
    rows = [
        queued(NOW - timedelta(minutes=40 - index), generation=index)
        for index in range(5)
    ]
    runtime, db, queries = await run_lane(
        2,
        rows,
        ranges={
            "history": [
                {
                    "symbol": ETH,
                    "first_minute": NOW - timedelta(days=1),
                    "last_minute": NOW - timedelta(days=1),
                    "generation": 1,
                }
            ]
        },
    )
    assert [call.args[1] for call in runtime.calculator.calculate.call_args_list] == [
        NOW - timedelta(minutes=40),
        NOW - timedelta(minutes=39),
    ]
    limit = next(
        args[-1]
        for sql, args in queries
        if "FROM liquidation_feature_invalidations" in sql
    )
    assert limit == 2
    assert not any("SELECT * FROM feature_invalidations " in sql for sql, _ in queries)
    assert db.execute.await_count == 2
    assert db.execute.call_args_list[1].args[1:] == (
        NOW - timedelta(minutes=39),
        BTC,
        1,
    )


async def test_failed_liquidation_minute_is_not_deleted():
    minute = NOW - 30 * MINUTE
    runtime, db, _queries = await run_lane(1, [queued(minute)], fail=(BTC, minute))
    runtime.calculator.calculate.assert_awaited_once()
    db.execute.assert_not_awaited()


async def test_empty_catalog_maintains_exact_queues_before_ranges():
    runtime = object.__new__(M2Runtime)
    db = SimpleNamespace(fetch=AsyncMock(return_value=[]))
    context = AsyncMock()
    context.__aenter__.return_value = db
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    runtime.settings = Settings(_env_file=None)
    runtime.instruments = AsyncMock(return_value={})
    runtime.calculator = SimpleNamespace()
    runtime.startup_cursor = None
    runtime._refresh_cvd_queue = AsyncMock()
    order = []

    async def basis(catalog, limit=BASIS_CLEANUP_BATCH):
        order.append(("basis", catalog, limit))

    async def liquidation(catalog, limit=BASIS_CLEANUP_BATCH):
        order.append(("liquidation", catalog, limit))

    runtime.maintain_basis_queue = basis
    runtime.maintain_liquidation_queue = liquidation

    async def job(_name, callback):
        await callback()

    runtime._job = job
    await runtime.feature_tick()
    assert order == [
        ("basis", {}, BASIS_CLEANUP_BATCH),
        ("liquidation", {}, BASIS_CLEANUP_BATCH),
    ]
    runtime._refresh_cvd_queue.assert_not_awaited()


async def test_exact_queue_cleanup_is_shared_whitelisted_and_rotates():
    runtime = object.__new__(M2Runtime)
    calls = []

    async def fetchrow(sql, *args):
        calls.append((sql, args))
        if "AS scanned" in sql:
            return {
                "scanned": 1,
                "deleted": 0,
                "no_feature": 0,
                "not_in_catalog": 0,
                "cursor_time": NOW,
                "cursor_symbol": BTC,
            }
        return {"queue_size": 3, "oldest_pending_since": NOW}

    db = SimpleNamespace(fetchrow=AsyncMock(side_effect=fetchrow))
    context = AsyncMock()
    context.__aenter__.return_value = db
    runtime.pool = SimpleNamespace(acquire=lambda: context)
    await runtime.maintain_liquidation_queue({ETH: 1}, limit=7)
    sql, args = calls[0]
    assert "FROM liquidation_feature_invalidations" in sql
    assert "basis_feature_invalidations" not in sql
    assert "THEN 'no_feature'" in sql
    assert "THEN 'not_in_catalog'" in sql
    assert "interval '24 hours'" in sql
    assert "cardinality($2::text[])>0" in sql
    assert args == (7, [ETH])
    assert runtime.liquidation_cleanup_cursor == (NOW, BTC)
    assert runtime.liquidation_backlog["queue_size"] == 3
    calls.clear()
    await runtime.maintain_liquidation_queue({ETH: 1}, limit=7)
    sql, args = calls[0]
    assert "(time,symbol)>($1::timestamptz,$2::text)" in sql
    assert "LIMIT $3" in sql and "cardinality($4::text[])>0" in sql
    assert args == (NOW, BTC, 7, [ETH])
    calls.clear()
    await runtime.maintain_basis_queue({ETH: 1}, limit=7)
    sql, args = calls[0]
    assert "FROM basis_feature_invalidations" in sql
    assert "liquidation_feature_invalidations" not in sql
    assert args == (7, [ETH])
    assert runtime.basis_cleanup_cursor == (NOW, BTC)
    assert runtime.liquidation_cleanup_cursor == (NOW, BTC)
    with pytest.raises(ValueError, match="Unknown exact feature invalidation table"):
        await runtime.maintain_exact_queue("trades; DROP TABLE trades", {ETH: 1})


def test_chunk_minutes_defaults_to_60_and_rejects_out_of_bounds():
    assert Settings(_env_file=None).feature_invalidation_chunk_minutes == 60
    for accepted in (15, 360):
        value = Settings(
            _env_file=None, feature_invalidation_chunk_minutes=accepted
        ).feature_invalidation_chunk_minutes
        assert value == accepted
    for rejected in (14, 361):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, feature_invalidation_chunk_minutes=rejected)


async def test_generation_fence_uses_the_chunk_setting(monkeypatch):
    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: NOW))
    minute = NOW - timedelta(hours=8)
    db = SimpleNamespace(execute=AsyncMock())
    monkeypatch.setattr(
        invalidation, "get_settings", lambda: Settings(_env_file=None)
    )
    await invalidate(db, [candle(minute, BTC)])
    assert "interval '59 minutes'" in db.execute.call_args.args[0]
    db.execute.reset_mock()
    monkeypatch.setattr(
        invalidation,
        "get_settings",
        lambda: Settings(_env_file=None, feature_invalidation_chunk_minutes=15),
    )
    await invalidate(db, [candle(minute, BTC)])
    sql = db.execute.call_args.args[0]
    assert "interval '14 minutes'" in sql
    assert "interval '59 minutes'" not in sql


async def test_add_dirty_stops_a_wide_range_at_the_configured_chunk():
    first = NOW - timedelta(days=2)
    wide = {
        "symbol": BTC,
        "first_minute": first,
        "last_minute": first + timedelta(hours=5),
        "generation": 1,
    }

    def stop_for(queries):
        return next(
            args[2]
            for sql, args in queries
            if "time >= $2 AND time <= $3" in sql
        )

    _, _, narrow = await run_lane(5, [], ranges={"history": [wide]}, chunk=15)
    assert stop_for(narrow) == first + timedelta(minutes=14)
    _, _, default = await run_lane(5, [], ranges={"history": [wide]}, chunk=60)
    assert stop_for(default) == first + timedelta(minutes=59)

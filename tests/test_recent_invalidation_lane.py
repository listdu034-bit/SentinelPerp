"""Recent priority is safe because full minute formulas read source tables only."""

import inspect
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.config.settings import Settings
from backend.features import invalidation
from backend.features.audit import PENDING
from backend.features.calculator import (
    BASIS_QUERY,
    MarketFeatureCalculator,
    _read_collected_sources,
    read_book_source,
)
from backend.features.integrity import CHECKS, INVALIDATION_QUEUES
from backend.features.invalidation import acknowledge_range, invalidate, split_ranges
from backend.features.quality_state import QUEUE_QUERIES, queue_snapshot
from backend.features.runtime import M2Runtime
from backend.storage.models import Candle

NOW = datetime(2026, 11, 17, 12, tzinfo=timezone.utc)
B = NOW - timedelta(hours=6)
MINUTE = timedelta(minutes=1)
SYMBOL = "BTC-USDT-SWAP"


@pytest.mark.parametrize(
    "first,last,history,recent",
    [
        (B, B + MINUTE, None, (B, B + MINUTE)),
        (B - 2 * MINUTE, B - MINUTE, (B - 2 * MINUTE, B - MINUTE), None),
        (B - MINUTE, B + MINUTE, (B - MINUTE, B - MINUTE), (B, B + MINUTE)),
    ],
)
def test_inclusive_split_assigns_boundary_only_to_recent(first, last, history, recent):
    old, new = split_ranges({SYMBOL: (first, last)}, B)
    assert old == ({SYMBOL: history} if history else {})
    assert new == ({SYMBOL: recent} if recent else {})


async def test_invalidate_splits_one_bulk_upsert_per_table_and_keeps_intersection(
    monkeypatch,
):
    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: NOW))
    monkeypatch.setattr(invalidation, "get_settings", lambda: Settings(_env_file=None))
    event = Candle(
        time=B - MINUTE,
        receipt_timestamp=NOW,
        symbol=SYMBOL,
        open=1,
        high=1,
        low=1,
        close=1,
        volume=1,
    )
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, [event, event])
    assert db.execute.await_count == 2
    history, recent = [call.args for call in db.execute.call_args_list]
    assert history[1:] == ([SYMBOL], [B - MINUTE], [B - MINUTE])
    assert recent[1:] == ([SYMBOL], [B], [B + 58 * MINUTE])
    for table, call in zip(
        ["feature_invalidations", "feature_invalidations_recent"], [history, recent]
    ):
        sql = call[0]
        assert f"INSERT INTO {table} " in sql
        assert "JOIN market_features_1m f" in sql
        assert "min(f.time), max(f.time)" in sql
        assert "f.time >= r.first_minute AND f.time <= r.last_minute" in sql
        assert f"least({table}.first_minute,EXCLUDED.first_minute)" in sql
        assert f"greatest({table}.last_minute,EXCLUDED.last_minute)" in sql
        assert f"THEN {table}.generation+1 ELSE {table}.generation END" in sql
        assert "interval '59 minutes'" in sql


@pytest.mark.parametrize("table", sorted(invalidation.INVALIDATION_TABLES))
async def test_acknowledgement_is_whitelisted_and_lane_specific(table):
    row = dict(symbol=SYMBOL, first_minute=B, generation=7)
    db = SimpleNamespace(execute=AsyncMock())
    await acknowledge_range(db, row, B + MINUTE, table)
    sql = db.execute.call_args.args[0]
    assert f"DELETE FROM {table} " in sql and f"UPDATE {table} SET" in sql
    assert "first_minute=$2" in sql and "generation=$4" in sql
    assert db.execute.call_args.args[1:] == (SYMBOL, B, B + MINUTE, 7)
    with pytest.raises(ValueError, match="Unknown feature invalidation table"):
        await acknowledge_range(db, row, B, "anything; DROP TABLE trades")
    assert db.execute.await_count == 1


async def tick_fixture(cap, fail=None):
    recent = NOW - 10 * MINUTE
    history = NOW - timedelta(days=1)
    queries = []

    def row(minute):
        return dict(
            symbol=SYMBOL, first_minute=minute, last_minute=minute, generation=4
        )

    async def fetch(sql, *args):
        queries.append(sql)
        if "SELECT * FROM feature_invalidations_recent " in sql:
            return [row(recent)]
        if "SELECT * FROM feature_invalidations " in sql:
            return [row(history)]
        if "WHERE symbol=$1 AND time >= $2" in sql:
            return [dict(symbol=SYMBOL, time=args[1])]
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
    )
    runtime.startup_cursor = history
    runtime.startup_end = history + MINUTE
    runtime.instruments = AsyncMock(return_value={SYMBOL: 1})
    runtime.maintain_basis_queue = AsyncMock()
    runtime.maintain_liquidation_queue = AsyncMock()
    runtime._refresh_cvd_queue = AsyncMock()
    runtime.floors = SimpleNamespace(
        load=AsyncMock(return_value={}), observe=lambda *args: None
    )

    async def holes(db, catalog, start, end, limit):
        queries.append("holes:" + start.isoformat())
        return [dict(symbol=SYMBOL, time=history)] if start == history else []

    runtime._feature_holes = holes

    async def calculate(symbol, minute, size):
        if minute == fail:
            raise ValueError("source unavailable")

    runtime.calculator = SimpleNamespace(calculate=AsyncMock(side_effect=calculate))

    async def job(name, callback):
        await callback()

    runtime._job = job
    await runtime.feature_tick()
    return runtime, db, queries, recent, history


async def test_recent_lane_wins_over_startup_and_history_with_a_tight_cap(caplog):
    caplog.set_level("INFO", logger="backend.features.runtime")
    runtime, db, queries, recent, history = await tick_fixture(1)
    assert runtime.calculator.calculate.call_args_list[0].args[1] == recent
    assert len(runtime.calculator.calculate.call_args_list) == 1
    assert "holes:" + history.isoformat() not in queries
    assert not any("SELECT * FROM feature_invalidations " in sql for sql in queries)
    assert "feature_invalidations_recent" in db.execute.call_args.args[0]
    assert "dirty_recent_rows=1 dirty_history_rows=0" in caplog.text


async def test_both_lanes_ack_their_own_tables_and_failed_work_is_not_acked():
    runtime, db, _, recent, history = await tick_fixture(3)
    called = [call.args[1] for call in runtime.calculator.calculate.call_args_list]
    assert called == [recent, history]
    assert len(db.execute.call_args_list) == 2
    sql = db.execute.call_args_list[0].args[0]
    assert "DELETE FROM feature_invalidations_recent " in sql
    assert "DELETE FROM feature_invalidations " in db.execute.call_args_list[1].args[0]
    _, failed_db, _, _, _ = await tick_fixture(1, fail=recent)
    failed_db.execute.assert_not_awaited()


async def test_queue_readers_include_both_lanes_and_decode_recent_json():
    assert "feature_invalidations_recent" in CHECKS["oldest_invalidation"]
    assert "liquidation_feature_invalidations" in CHECKS["oldest_invalidation"]
    assert INVALIDATION_QUEUES in CHECKS["oldest_invalidation"]
    assert "feature_invalidations_recent" in PENDING
    assert "liquidation_pending" in PENDING
    assert "feature_invalidations UNION ALL" in QUEUE_QUERIES["feature"]
    assert "count(DISTINCT symbol)" in QUEUE_QUERIES["feature"]
    responses = iter(
        [
            dict(
                symbols=1,
                minutes=4,
                oldest_minute=B - MINUTE,
                oldest_pending_since=B,
                recent='{"symbols":1,"minutes":3,"oldest_minute":null}',
            ),
            dict(rows=0, oldest=None),
            dict(rows=0, oldest_day=None),
            dict(rows=0, oldest_pending_since=None),
        ]
    )
    db = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=lambda *a, **kw: next(responses))
    )
    result = await queue_snapshot(db)
    assert result["feature"]["recent"] == {
        "symbols": 1,
        "minutes": 3,
        "oldest_minute": None,
    }
    assert db.fetchrow.await_count == 4
    assert result["liquidation"] == {"rows": 0, "oldest_pending_since": None}


def test_old_integrity_run_without_recent_queue_still_validates():
    from backend.api.schemas import IntegrityRun

    run = IntegrityRun.model_validate(
        dict(
            time=NOW,
            finished=NOW,
            failures={},
            errors={},
            durations_ms={},
            checks=[],
            queue=dict(
                feature=dict(
                    symbols=0,
                    minutes=0,
                    oldest_minute=None,
                    oldest_pending_since=None,
                ),
                basis=dict(rows=0, oldest=None),
                cvd=dict(rows=0, oldest_day=None),
            ),
        )
    )
    assert run.queue.feature.recent is None
    assert run.queue.liquidation.rows == 0
    assert run.queue.liquidation.oldest_pending_since is None


def test_minute_read_feature_has_no_other_feature_row_dependency():
    # Runtime scheduling, row revisions, and CVD target enumeration are not inputs.
    # The source reader itself must never select a stored feature value.
    source = inspect.getsource(MarketFeatureCalculator.read_feature)
    collected = inspect.getsource(_read_collected_sources)
    assert "market_features_1m" not in source
    assert "market_features_1m" not in collected
    assert "market_features_1m" not in inspect.getsource(read_book_source)
    assert "market_features_1m" not in BASIS_QUERY
    assert "FROM trade_notional_1m" in source and "FROM trades" in source
    assert "FROM candles" in source and "FROM long_short_ratios" in collected

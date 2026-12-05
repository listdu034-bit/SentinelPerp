"""Exact-minute queue for late liquidations."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from backend.features import invalidation
from backend.features.invalidation import invalidate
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

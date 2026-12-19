"""Consensus scan tables and read SQL against the disposable M2 database."""

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pandas as pd
import pytest

from backend.library import consensus_scan
from backend.library.consensus_scan import ScanPlan, prepare, scan
from backend.library.consensus_signals import read_signals
from backend.opportunities.live import SIGNAL_OUTCOME_SQL, fill_trades
from backend.trading import executor
from backend.trading.executor import SETTINGS_ENV, AutoTrader

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
UTC = timezone.utc
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
CLAUSES = [{"feature": "oi6", "op": ">=", "value": 0.2}]


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    connection = await asyncpg.connect(dsn)
    schema = "scan_" + uuid4().hex
    try:
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        await connection.execute(f'SET search_path TO "{schema}"')
        await connection.execute(
            "CREATE TABLE market_features_1m (LIKE public.market_features_1m "
            "INCLUDING DEFAULTS INCLUDING INDEXES)"
        )
        await connection.execute(
            "CREATE TABLE candles (LIKE public.candles INCLUDING ALL)"
        )
        for name in ("migrate_case_library.sql", "migrate_feature_hourly.sql"):
            await connection.execute((SCRIPTS / name).read_text())
        await connection.execute(
            """
            CREATE TABLE collection_modes (
                symbol TEXT NOT NULL,
                mode TEXT NOT NULL,
                valid_from TIMESTAMPTZ NOT NULL,
                valid_to TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                note TEXT
            )
            """
        )
        for name in (
            "migrate_opportunity_score",
            "migrate_consensus",
            "migrate_consensus_signals",
            "migrate_consensus_bracket",
            "migrate_trade_bot",
            "migrate_demo_real_compare",
        ):
            text = (SCRIPTS / f"{name}.sql").read_text()
            await connection.execute(text)
            await connection.execute(text)
        yield connection
    finally:
        if connection.is_in_transaction():
            await connection.execute("ROLLBACK")
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await connection.close()


async def seed_run(db, enabled=True):
    run_id, condition_id = uuid4(), uuid4()
    await db.execute(
        "INSERT INTO consensus_runs (id, status, trigger, is_current, "
        "prompt_version) VALUES ($1, 'completed', 'manual', true, 'consensus-v2')",
        run_id,
    )
    stats = {"n": 12, "up20": 0.4, "down20": 0.1, "base": {"up20": 0.1, "down20": 0.1}}
    await db.execute(
        "INSERT INTO consensus_conditions (id, run_id, ordinal, name, side, "
        "clauses, rationale, stats, verdict, enabled) VALUES "
        "($1, $2, 0, '持仓暴增', 'long', $3::jsonb, '理由', $4::jsonb, '偏多', $5)",
        condition_id,
        run_id,
        json.dumps(CLAUSES),
        json.dumps(stats),
        enabled,
    )
    return run_id, condition_id


def frame_at(hour, level):
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp(hour), "AAA-USDT-SWAP")], names=["hour", "symbol"]
    )
    return pd.DataFrame({"oi6": [level], "eligible": [True]}, index=index)


def full_frame(levels):
    hours = [HOUR - timedelta(hours=n) for n in range(24, -1, -1)]
    return pd.concat([frame_at(h, levels.get(h, 0.0)) for h in hours])


async def test_migration_round_trip(db):
    for table in ("consensus_scans", "consensus_signals"):
        assert await db.fetchval("SELECT to_regclass($1)", table) is not None
    assert await db.fetchval(
        "SELECT to_regclass('idx_consensus_signals_trade_pending')"
    )
    await db.execute((SCRIPTS / "rollback_consensus_bracket.sql").read_text())
    assert (
        await db.fetchval("SELECT to_regclass('idx_consensus_signals_trade_pending')")
        is None
    )
    await db.execute((SCRIPTS / "migrate_consensus_bracket.sql").read_text())
    assert await db.fetchval(
        "SELECT to_regclass('idx_consensus_signals_trade_pending')"
    )
    await db.execute((SCRIPTS / "rollback_consensus_signals.sql").read_text())
    assert await db.fetchval("SELECT to_regclass('consensus_signals')") is None
    assert await db.fetchval("SELECT to_regclass('consensus_runs')") is not None
    await db.execute((SCRIPTS / "migrate_consensus_signals.sql").read_text())
    await db.execute((SCRIPTS / "migrate_consensus_bracket.sql").read_text())
    assert await db.fetchval("SELECT to_regclass('consensus_scans')") is not None


async def test_trade_bot_migration_round_trip(db):
    assert await db.fetchval("SELECT to_regclass('idx_trade_bot_trades_active')")
    await db.execute((SCRIPTS / "rollback_trade_bot.sql").read_text())
    assert await db.fetchval("SELECT to_regclass('trade_bot_settings')") is None
    assert await db.fetchval("SELECT to_regclass('trade_bot_trades')") is None
    await db.execute((SCRIPTS / "migrate_trade_bot.sql").read_text())
    await db.execute(
        "INSERT INTO trade_bot_settings (exchange, env) VALUES ('okx', 'live')"
    )
    settings = await db.fetchrow(SETTINGS_ENV, "live")
    assert not settings["enabled"]
    assert settings["pct"] == Decimal("0.10")
    assert settings["max_positions"] == 5
    assert settings["daily_loss_pct"] == Decimal("0.03")


async def test_scan_seeds_then_writes_and_rescan_keeps_outcomes(db):
    run_id, condition_id = await seed_run(db)
    plan = await prepare(db)
    assert plan.seed is True and plan.run_id == run_id
    levels = {HOUR - timedelta(hours=1): 0.3, HOUR: 0.35}
    frame = full_frame(levels)
    summary = await scan(db, plan, frame, HOUR)
    assert summary == {"hits": 1, "new": 0, "seeded": True}
    assert await db.fetchval("SELECT count(*) FROM consensus_scans") == 25
    assert (
        await db.fetchval("SELECT count(*) FROM consensus_scans WHERE backfill") == 24
    )
    row = await db.fetchrow(
        "SELECT streak_hours, episode_start, backfill, enabled FROM "
        "consensus_signals WHERE hour = $1",
        HOUR,
    )
    assert row["streak_hours"] == 2 and row["episode_start"] is False
    assert row["backfill"] is False and row["enabled"] is True
    assert (await prepare(db)).seed is False
    await db.execute(
        SIGNAL_OUTCOME_SQL,
        [HOUR],
        ["AAA-USDT-SWAP"],
        [0.25],
        [-0.02],
        [True],
        [False],
    )
    again = await scan(db, ScanPlan(run_id, plan.conditions, False), frame, HOUR)
    assert again["hits"] == 1
    kept = await db.fetchrow(
        "SELECT max_up, up20, outcome_at FROM consensus_signals WHERE hour = $1",
        HOUR,
    )
    assert kept["max_up"] == 0.25 and kept["up20"] is True
    assert kept["outcome_at"] is not None
    assert condition_id is not None


async def test_fill_trades_waits_for_due_windows_and_retires_old_gaps(db):
    run_id, condition_id = await seed_run(db)
    due = HOUR - timedelta(hours=49)
    await db.executemany(
        """
        INSERT INTO consensus_signals (
            hour, symbol, condition_id, run_id, side, enabled, actual,
            episode_start, streak_hours, backfill
        ) VALUES ($1, $2, $3, $4, 'long', true, '{}'::jsonb, $5, 1, false)
        """,
        [
            (due, "TP", condition_id, run_id, True),
            (due, "TIME", condition_id, run_id, True),
            (due, "RETRY", condition_id, run_id, True),
            (HOUR - timedelta(days=8), "EXPIRED", condition_id, run_id, True),
            (due + timedelta(hours=1), "EARLY", condition_id, run_id, True),
            (due - timedelta(days=8), "STREAK", condition_id, run_id, False),
        ],
    )
    await db.executemany(
        """
        INSERT INTO feature_hourly (
            hour, symbol, close, high, low, long_liq_usd, short_liq_usd,
            minutes, final_minutes, trade_minutes, oi_minutes, funding_minutes,
            basis_minutes, obi_minutes
        ) VALUES ($1, $2, $3, $4, $5, 0, 0, 60, 60, 60, 60, 60, 60, 60)
        """,
        [
            (due, "TP", 100, 100, 100),
            (due + timedelta(hours=2), "TP", 111, 111, 100),
            (due, "TIME", 100, 100, 100),
            (due + timedelta(hours=48), "TIME", 102, 103, 100),
        ],
    )
    await fill_trades(db, HOUR)
    rows = {
        row["symbol"]: row
        for row in await db.fetch(
            "SELECT symbol, trade_kind, trade_ret, trade_at FROM consensus_signals"
        )
    }
    assert rows["TP"]["trade_at"] is not None
    assert rows["TP"]["trade_kind"] == "tp"
    assert rows["TP"]["trade_ret"] == pytest.approx(0.097)
    assert rows["TIME"]["trade_kind"] == "time"
    assert rows["TIME"]["trade_ret"] == pytest.approx(0.017)
    assert rows["EXPIRED"]["trade_at"] is not None
    assert (
        rows["EXPIRED"]["trade_kind"] is None and rows["EXPIRED"]["trade_ret"] is None
    )
    assert all(
        rows[symbol]["trade_at"] is None for symbol in ("RETRY", "EARLY", "STREAK")
    )

    await fill_trades(db, HOUR)
    assert (
        await db.fetchval("SELECT trade_at FROM consensus_signals WHERE symbol = 'TP'")
        == rows["TP"]["trade_at"]
    )


async def test_read_view_orders_and_computes_live_rates(db):
    run_id, condition_id = await seed_run(db)
    await db.execute(
        "INSERT INTO consensus_scans (hour, run_id, conditions, hits) "
        "VALUES ($1, $2, 1, 1)",
        HOUR,
        run_id,
    )
    for symbol, hour, episode, backfill, up in (
        ("AAA-USDT-SWAP", HOUR, True, False, True),
        ("OLD-USDT-SWAP", HOUR - timedelta(hours=30), True, False, False),
        ("BKF-USDT-SWAP", HOUR - timedelta(hours=40), True, True, True),
    ):
        await db.execute(
            "INSERT INTO consensus_signals (hour, symbol, condition_id, run_id, "
            "side, enabled, actual, episode_start, streak_hours, backfill, "
            "up20, down20, outcome_at) VALUES ($1,$2,$3,$4,'long',true,"
            "'{\"oi6\": 0.3}'::jsonb,$5,1,$6,$7,false,now())",
            hour,
            symbol,
            condition_id,
            run_id,
            episode,
            backfill,
            up,
        )
    await db.execute(
        "INSERT INTO opportunity_models ("
        "version, kind, label, features, weights, intercept, mean, sd, "
        "trained_from, trained_until, calibration, metrics, active, created_at"
        ") VALUES ("
        "'up-v1', 'up', 'up_first', '[]'::jsonb, '[]'::jsonb, 0, '[]'::jsonb, "
        "'[]'::jsonb, $1, $1, '{}'::jsonb, '{}'::jsonb, true, $1)",
        HOUR,
    )
    await db.execute(
        "INSERT INTO opportunity_predictions (hour, symbol, model_version, kind, "
        "score, rank, eligible, already_moving) VALUES "
        "($1, 'AAA-USDT-SWAP', 'up-v1', 'up', 0.5, 5, true, false)",
        HOUR,
    )
    view = await read_signals(db, None)
    assert view.hour == HOUR and view.scanned and view.condition_count == 1
    assert [item.symbol for item in view.signals] == ["AAA-USDT-SWAP"]
    item = view.signals[0]
    assert item.live.n == 0 and item.live.outcome_n == 2
    assert item.live.up20 == 0.5 and item.live.down20 == 0.0
    assert item.rank.kind == "up" and item.rank.rank == 5
    assert item.history.n == 12 and item.agrees is False
    assert item.outcome.up20 is True
    assert item.clauses[0].actual == pytest.approx(0.3)
    assert view.base.up20 == pytest.approx(0.1)
    assert consensus_scan.SEED_HOURS == 24


async def seed_comparison_trade(db, symbol="AAA-USDT-SWAP", opened=HOUR):
    return await db.fetchval(
        """INSERT INTO trade_bot_trades
           (exchange, env, signal_hour, symbol, condition_id, side, cl_ord_id, status,
            opened_at, entry_px, tp_px, sl_px, closed_at, exit_reason)
           VALUES ('okx', 'live', $1, $2, $3, 'long', $4, 'closed',
                   $5, 100, 110, 95, $5::timestamptz + interval '1 hour', 'sl')
           RETURNING id""",
        HOUR,
        symbol,
        uuid4(),
        uuid4().hex,
        opened,
    )


async def test_trigger_backfill_limits_queries_and_continues_after_okx_error(db):
    ids = [await seed_comparison_trade(db, f"PAIR{i}-USDT-SWAP") for i in range(7)]
    now = HOUR + timedelta(hours=2)
    calls = []

    async def history(symbol):
        calls.append(symbol)
        if symbol == "PAIR6-USDT-SWAP":
            raise executor.OkxUnavailable("mock timeout")
        return [
            {
                "instId": symbol,
                "actualSide": "tp",
                "tpTriggerPx": "110",
                "slTriggerPx": "95",
                "uTime": str(int((HOUR + timedelta(hours=1)).timestamp() * 1000)),
            }
        ]

    async def order(*args):
        return None

    trader = AutoTrader(None)

    async def positions_history(symbol):
        return [
            {
                "instId": symbol,
                "direction": "long",
                "posSide": "net",
                "mgnMode": "isolated",
                "type": "2",
                "uTime": str(int((HOUR + timedelta(hours=1)).timestamp() * 1000)),
                "fundingFee": "-2.917",
            }
        ]

    client = SimpleNamespace(
        algo_history=history, order=order, positions_history=positions_history
    )
    await trader._backfill_triggers(db, client, now, "test-uid")
    assert len(calls) == 5
    rows = await db.fetch(
        "SELECT id, exit_reason, funding_usdt FROM trade_bot_trades "
        "WHERE trigger_checked_at = $1 ORDER BY id",
        now,
    )
    assert [tuple(row) for row in rows] == [
        (trade_id, "tp", Decimal("-2.917")) for trade_id in ids[2:6]
    ]

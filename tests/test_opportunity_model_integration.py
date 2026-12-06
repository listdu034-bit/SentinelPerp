"""Live opportunity-model SQL against Postgres, with jsonb left as text.

Skipped unless TEST_DATABASE_URL is set. The partial unique index allows one
active row per kind; this test drops it so two active up models can prove
newest-first ordering.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities.report import read_live, read_models

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
ROOT = Path(__file__).parents[1]
UTC = timezone.utc
NOW = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
START = datetime(2026, 11, 29, 13, tzinfo=UTC)
UP = "up-v1-test"
UP_OLD = "up-v1-old"
MOVE = "move-v1-test"
RETIRED = "up-retired"
SOL = "SOL-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
BTC = "BTC-USDT-SWAP"


def outcome(up20, down20, up_first, max_up, max_down):
    return {
        "up20": up20,
        "down20": down20,
        "up_first": up_first,
        "max_up": max_up,
        "max_down": max_down,
        "outcome_at": NOW,
    }


def pending():
    return {
        "up20": None,
        "down20": None,
        "up_first": None,
        "max_up": None,
        "max_down": None,
        "outcome_at": None,
    }


def prediction(hour, symbol, version, kind, rank, **fields):
    row = {
        "hour": hour,
        "symbol": symbol,
        "model_version": version,
        "kind": kind,
        "rank": rank,
    }
    row.update(fields)
    return row


def predictions():
    """Outcome rows for the bands, plus recall rows that must not enter them."""
    filled = outcome
    blank = pending()
    up = UP
    return [
        prediction(START, SOL, up, "up", 1, **filled(True, False, True, 0.30, -0.05)),
        prediction(START, ETH, up, "up", 2, **filled(False, True, False, 0.10, -0.25)),
        prediction(START, BTC, up, "up", 5, **filled(True, False, True, 0.40, -0.02)),
        prediction(
            START,
            "BNB-USDT-SWAP",
            up,
            "up",
            15,
            **filled(False, False, False, 0.05, -0.05),
        ),
        prediction(
            START,
            "DOT-USDT-SWAP",
            up,
            "up",
            40,
            **filled(False, True, False, 0.01, -0.30),
        ),
        prediction(
            START,
            "XRP-USDT-SWAP",
            up,
            "up",
            None,
            **filled(True, False, True, 0.99, -0.99),
        ),
        prediction(
            START + timedelta(days=1),
            SOL,
            up,
            "up",
            1,
            **filled(False, False, False, 0.02, -0.02),
        ),
        prediction(
            START + timedelta(days=1),
            ETH,
            up,
            "up",
            8,
            **filled(True, True, True, 0.50, -0.40),
        ),
        prediction(START + timedelta(days=2), SOL, up, "up", 1, **blank),
        # One hour before the recall window of the 16:00 event. Lead stays 24h.
        prediction(datetime(2026, 11, 30, 15, tzinfo=UTC), SOL, up, "up", 1, **blank),
        prediction(datetime(2026, 11, 30, 16, tzinfo=UTC), SOL, up, "up", 8, **blank),
        # Equal to opened_at, so it is outside [opened-24h, opened-1h].
        prediction(datetime(2026, 12, 1, 16, tzinfo=UTC), SOL, up, "up", 1, **blank),
        prediction(datetime(2026, 12, 1, 13, tzinfo=UTC), ETH, up, "up", 11, **blank),
        # Flooring opened_at would treat 16:00 as the first hour. It is not.
        prediction(
            datetime(2026, 12, 2, 16, tzinfo=UTC),
            "DOGE-USDT-SWAP",
            up,
            "up",
            1,
            **blank,
        ),
        prediction(
            datetime(2026, 12, 2, 17, tzinfo=UTC),
            "DOGE-USDT-SWAP",
            up,
            "up",
            4,
            **blank,
        ),
        prediction(
            datetime(2026, 12, 4, 10, tzinfo=UTC),
            "ATOM-USDT-SWAP",
            up,
            "up",
            1,
            **blank,
        ),
        prediction(
            datetime(2026, 12, 4, 17, tzinfo=UTC),
            "APT-USDT-SWAP",
            up,
            "up",
            2,
            **blank,
        ),
        prediction(
            datetime(2026, 12, 6, 11, tzinfo=UTC),
            "LINK-USDT-SWAP",
            up,
            "up",
            1,
            **blank,
        ),
        # Outside the half-open window. 9.9 would move the 1-3 median.
        prediction(
            START - timedelta(hours=1),
            SOL,
            up,
            "up",
            1,
            **filled(True, False, True, 9.9, -0.5),
        ),
        prediction(
            datetime(2026, 12, 6, 14, tzinfo=UTC),
            SOL,
            up,
            "up",
            1,
            **filled(True, False, True, 8.8, -0.5),
        ),
        prediction(
            START, SOL, MOVE, "move", 1, **filled(True, False, False, 0.22, -0.04)
        ),
        prediction(
            START, ETH, MOVE, "move", 2, **filled(False, False, False, 0.04, -0.08)
        ),
        prediction(
            START,
            "WILD-USDT-SWAP",
            RETIRED,
            "up",
            1,
            **filled(True, True, True, 9.9, -0.9),
        ),
    ]


def events():
    return [
        (SOL, datetime(2026, 12, 1, 16, tzinfo=UTC)),
        (SOL, START),
        ("DOGE-USDT-SWAP", datetime(2026, 12, 3, 16, 40, tzinfo=UTC)),
        (ETH, datetime(2026, 12, 2, 13, tzinfo=UTC)),
        ("ATOM-USDT-SWAP", datetime(2026, 12, 4, 10, tzinfo=UTC)),
        ("APT-USDT-SWAP", datetime(2026, 12, 4, 18, tzinfo=UTC)),
        ("ADA-USDT-SWAP", START - timedelta(minutes=1)),
        ("LINK-USDT-SWAP", NOW),
    ]


def _up_calibration():
    return {
        "bands": [
            {
                "band": "1-3",
                "count": 4,
                "up20": 0.5,
                "down20": 0.25,
                "up_first": 0.125,
                "median_max_up": 0.2,
                "median_max_down": -0.1,
            }
        ],
        "base": {"count": 9, "up20": 0.1, "down20": None, "up_first": 0.05},
    }


def _up_metrics():
    return {
        "auc": 0.774,
        "folds": [
            {
                "start": "2026-11-01T00:00:00+00:00",
                "end": "2026-11-08T00:00:00+00:00",
                "auc": 0.71,
                "test": 12,
            }
        ],
        "precision": {"1": {"rate": 0.4, "base": 0.1, "count": 8}},
        "mover_recall": {
            "events": 2,
            "hits": 1,
            "share": 0.5,
            "median_lead_hours": 6.5,
        },
        "distinct_symbols_per_day": 3.5,
    }


async def _insert_model(
    conn, version, kind, label, created_at, active, calibration, metrics
):
    await conn.execute(
        "INSERT INTO opportunity_models ("
        "version, kind, label, features, weights, intercept, mean, sd, "
        "trained_from, trained_until, calibration, metrics, active, created_at"
        ") VALUES ("
        "$1, $2, $3, '[]'::jsonb, '[]'::jsonb, 0, '[]'::jsonb, '[]'::jsonb, "
        "$4, $5, $6::jsonb, $7::jsonb, $8, $9)",
        version,
        kind,
        label,
        START,
        NOW,
        json.dumps(calibration),
        json.dumps(metrics),
        active,
        created_at,
    )


async def _insert_predictions(conn, rows):
    await conn.executemany(
        "INSERT INTO opportunity_predictions ("
        "hour, symbol, model_version, kind, score, rank, eligible, "
        "already_moving, max_up, max_down, up20, down20, up_first, outcome_at"
        ") VALUES ($1,$2,$3,$4,0.5,$5,TRUE,FALSE,$6,$7,$8,$9,$10,$11)",
        [
            (
                row["hour"],
                row["symbol"],
                row["model_version"],
                row["kind"],
                row["rank"],
                row["max_up"],
                row["max_down"],
                row["up20"],
                row["down20"],
                row["up_first"],
                row["outcome_at"],
            )
            for row in rows
        ],
    )


async def _insert_events(conn, rows):
    await conn.executemany(
        "INSERT INTO mover_events ("
        "symbol, opened_at, last_trigger_at, max_change_24h, low_at, low_price, "
        "peak_at, peak_price, last_at, last_price, status, ended_at"
        ") VALUES ($1,$2,$2,0.25,$2,1,$2,2,$2,1.5,'ended',$2)",
        rows,
    )


async def database():
    schema = "opp_model_" + uuid4().hex
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}", public')
        await conn.execute(
            "CREATE TABLE market_features_1m ("
            "time TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, "
            "PRIMARY KEY (symbol, time))"
        )
        for name in (
            "migrate_case_library.sql",
            "migrate_mover_events.sql",
            "migrate_opportunity_score.sql",
        ):
            await conn.execute((ROOT / "scripts" / name).read_text())
        await conn.execute("DROP INDEX IF EXISTS idx_opportunity_models_one_active")
        yield conn
    finally:
        if not conn.is_closed():
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()


def _by_version(report):
    return {model.version: model for model in report.models}


def _band(model, name):
    return next(band for band in model.bands if band.band == name)


async def test_live_sql_bands_precision_daily_and_recall_respect_the_window():
    rows = predictions()
    async for conn in database():
        stored = await conn.fetchval("SELECT 1")
        assert stored == 1
        raw = await conn.fetchrow("SELECT calibration FROM opportunity_models LIMIT 1")
        assert raw is None
        await _insert_model(
            conn,
            MOVE,
            "move",
            "up20_or_down20",
            datetime(2026, 12, 2, tzinfo=UTC),
            True,
            {},
            {},
        )
        await _insert_model(
            conn,
            UP,
            "up",
            "up_first",
            datetime(2026, 12, 6, tzinfo=UTC),
            True,
            _up_calibration(),
            _up_metrics(),
        )
        await _insert_model(
            conn,
            UP_OLD,
            "up",
            "up_first",
            datetime(2026, 12, 1, tzinfo=UTC),
            True,
            {},
            {},
        )
        await _insert_model(
            conn,
            RETIRED,
            "up",
            "up_first",
            datetime(2026, 11, 1, tzinfo=UTC),
            False,
            {},
            {"auc": 0.1},
        )
        text = await conn.fetchval(
            "SELECT calibration FROM opportunity_models WHERE version = $1",
            UP,
        )
        assert isinstance(text, str)
        models = await read_models(conn)
        assert [model.version for model in models] == [MOVE, UP, UP_OLD]
        up_model = next(model for model in models if model.version == UP)
        assert up_model.backtest.auc == pytest.approx(0.774)
        assert up_model.backtest.fold_auc[0].test == 12
        assert up_model.backtest.fold_auc[0].start == datetime(2026, 11, 1, tzinfo=UTC)
        assert up_model.backtest.bands[0].up_first == pytest.approx(0.125)
        assert up_model.backtest.bands[1].count is None
        assert up_model.backtest.precision.top10.rate is None
        assert up_model.backtest.symbols_per_day == pytest.approx(3.5)
        assert up_model.backtest.mover_recall.hits == 1
        empty = next(model for model in models if model.version == UP_OLD)
        assert empty.backtest.auc is None
        assert empty.backtest.base.count is None

        await _insert_predictions(conn, rows)
        await _insert_events(conn, events())
        report = await read_live(conn, now=NOW, days=7)
        assert report.start == START
        assert report.as_of == NOW
        found = _by_version(report)
        assert list(found) == [MOVE, UP, UP_OLD]

        inside = [
            row
            for row in rows
            if row["model_version"] == UP and START <= row["hour"] < NOW
        ]
        up = found[UP]
        assert up.scored_hours == len({row["hour"] for row in inside})
        assert up.pending_rows == sum(row["outcome_at"] is None for row in inside)
        assert up.labelled_hours == 2
        assert up.last_scored_hour == datetime(2026, 12, 6, 11, tzinfo=UTC)

        band = _band(up, "1-3")
        assert band.count == 3
        assert band.up20 == pytest.approx(1 / 3)
        assert band.down20 == pytest.approx(1 / 3)
        assert band.up_first == pytest.approx(1 / 3)
        assert band.either20 == pytest.approx(2 / 3)
        assert band.median_max_up == pytest.approx(0.10)
        assert band.median_max_down == pytest.approx(-0.05)
        wider = _band(up, "4-10")
        assert wider.count == 2
        assert wider.up_first == pytest.approx(1)
        assert wider.down20 == pytest.approx(0.5)
        assert wider.either20 == pytest.approx(1)
        assert wider.median_max_up == pytest.approx(0.45)
        assert wider.median_max_down == pytest.approx(-0.21)
        assert _band(up, "11-30").count == 1
        assert _band(up, "11-30").up20 == pytest.approx(0)
        assert _band(up, "31+").down20 == pytest.approx(1)
        assert _band(up, "31+").median_max_down == pytest.approx(-0.30)
        assert up.base.count == 7
        assert up.base.up_first == pytest.approx(3 / 7)
        assert up.base.up20 == pytest.approx(3 / 7)
        assert up.base.down20 == pytest.approx(3 / 7)
        assert up.base.either20 == pytest.approx(5 / 7)
        assert up.base.median_max_up == pytest.approx(0.10)
        assert up.base.median_max_down == pytest.approx(-0.05)

        assert up.precision.top1.rate == pytest.approx(0.5)
        assert up.precision.top1.hours == 2
        assert up.precision.top1.count == 2
        assert up.precision.top3.rate == pytest.approx(0.25)
        assert up.precision.top3.count == 3
        assert up.precision.top10.rate == pytest.approx(7 / 12)
        assert up.precision.top10.hours == 2
        assert up.precision.top10.count == 5
        assert up.precision.top1.base == pytest.approx(3 / 7)
        assert up.precision.top10.base == up.precision.top1.base

        assert [point.day for point in up.daily] == ["2026-11-29", "2026-11-30"]
        first, second = up.daily
        assert first.labelled_rows == 6
        assert first.top10_count == 3
        assert first.base_count == 5
        assert first.top10_rate == pytest.approx(2 / 3)
        assert first.base_rate == pytest.approx(2 / 5)
        assert second.labelled_rows == 2
        assert second.top10_rate == pytest.approx(0.5)
        assert second.base_rate == pytest.approx(0.5)

        # Four hits: 24h, 1h, 23h40m, 1h. The median is the middle pair.
        assert up.mover_recall.events == 6
        assert up.mover_recall.hits == 4
        assert up.mover_recall.share == pytest.approx(4 / 6)
        assert up.mover_recall.median_lead_hours == pytest.approx(
            (1 + (23 + 40 / 60)) / 2
        )

        move = found[MOVE]
        assert move.scored_hours == 1
        assert move.labelled_hours == 1
        assert move.pending_rows == 0
        assert _band(move, "1-3").count == 2
        assert _band(move, "1-3").either20 == pytest.approx(0.5)
        assert _band(move, "1-3").up_first == pytest.approx(0)
        assert _band(move, "1-3").median_max_up == pytest.approx(0.13)
        assert _band(move, "4-10").count == 0
        assert move.base.either20 == pytest.approx(0.5)
        assert move.precision.top1.rate == pytest.approx(1)
        assert move.precision.top1.hours == 1
        assert move.precision.top3.rate == pytest.approx(0.5)
        assert move.precision.top3.base == pytest.approx(0.5)
        assert move.daily[0].day == "2026-11-29"
        assert move.daily[0].labelled_rows == 2
        assert move.daily[0].top10_rate == pytest.approx(0.5)
        assert move.mover_recall.events == 6
        assert move.mover_recall.hits == 0
        assert move.mover_recall.share == pytest.approx(0)
        assert move.mover_recall.median_lead_hours is None

        old = found[UP_OLD]
        assert old.scored_hours == 0
        assert old.labelled_hours == 0
        assert old.last_scored_hour is None
        assert old.base.count == 0
        assert old.daily == []
        assert old.mover_recall.events == 6
        assert old.mover_recall.hits == 0
        break

"""Live opportunity_score job: skip, ranks, outcomes, and scorer parity."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from backend.features.hourly import floor_hour
from backend.opportunities.features import BTC_SYMBOL, FEATURE_NAMES, HOURLY_COLUMNS
from backend.opportunities.labels import window_complete
from backend.opportunities.live import (
    HOURLY_SQL,
    INSERT_SQL,
    LOCK_TIMEOUT_SQL,
    MODELS_SQL,
    OPPORTUNITY_SCORE_LOCK,
    OUTCOME_SQL,
    PENDING_SIGNALS_SQL,
    PENDING_SQL,
    PENDING_TRADES_SQL,
    STATEMENT_TIMEOUT_SQL,
    run,
)
from backend.opportunities.model import design, predict
from backend.storage.collection_modes import QUERY as MODES_QUERY

UTC = timezone.utc
NOW = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
READY = datetime(2026, 12, 5, 12, tzinfo=UTC)
ROOT = Path(__file__).parents[1]


def _row(hour, symbol, **values):
    row = {
        "hour": hour,
        "symbol": symbol,
        "close": 100.0,
        "high": 101.0,
        "low": 99.0,
        "volume_usd": 10.0,
        "trade_volume_usd": 8.0,
        "delta_usd": 1.0,
        "oi_usd": 1000.0,
        "funding_avg": 0.001,
        "basis_avg": 1.0,
        "obi_10bps_avg": 0.1,
        "long_liq_usd": 1.0,
        "short_liq_usd": 1.0,
        "account_ls_last": 1.0,
        "top_account_ls_last": 1.0,
    }
    row.update(values)
    return row


def _series(start, count, symbol, close=100.0):
    return [
        _row(start + timedelta(hours=offset), symbol, close=close)
        for offset in range(count)
    ]


def _stored(kind):
    width = 2 * len(FEATURE_NAMES)
    return {
        "version": f"{kind}-v1-20261206",
        "kind": kind,
        "label": "up20_or_down20" if kind == "move" else "up_first",
        "features": list(FEATURE_NAMES),
        "weights": [0.0] * width,
        "intercept": 0.25,
        "mean": [0.0] * width,
        "sd": [1.0] * width,
    }


def _score_rows():
    origin = HOUR - timedelta(hours=40)
    rows = []
    for symbol in ("ETH-USDT-SWAP", "SOL-USDT-SWAP", BTC_SYMBOL):
        rows.extend(_series(origin, 41, symbol))
    hot = _series(origin, 41, "HOT-USDT-SWAP")
    hot[-1]["close"] = 130.0
    hot[-1]["high"] = 131.0
    rows.extend(hot)
    return rows


def _label_rows():
    return _series(READY, 25, "SOL-USDT-SWAP")


class _DB:
    def __init__(self, models, score_rows, label_rows, pending):
        self.models = models
        self.score_rows = score_rows
        self.label_rows = label_rows
        self.pending = pending
        self.pending_signals = []
        self.calls = []

    async def execute(self, sql, *args):
        self.calls.append(("execute", sql, args))

    async def fetch(self, sql, *args):
        self.calls.append(("fetch", sql, args))
        if sql == MODELS_SQL:
            return self.models
        if sql == MODES_QUERY:
            return [
                {
                    "symbol": BTC_SYMBOL,
                    "mode": "reference",
                    "valid_from": datetime(2020, 1, 1, tzinfo=UTC),
                    "valid_to": None,
                }
            ]
        if sql == PENDING_SQL:
            return self.pending
        if sql == PENDING_SIGNALS_SQL:
            return self.pending_signals
        if sql == PENDING_TRADES_SQL:
            return []
        if sql == HOURLY_SQL:
            if args[0] == HOUR - timedelta(hours=168):
                return self.score_rows
            return self.label_rows
        raise AssertionError(sql)

    async def fetchrow(self, sql, *args):
        self.calls.append(("fetchrow", sql, args))
        return None

    def transaction(self):
        return _Savepoint()


class _Savepoint:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _messages(logger_name):
    found = []
    handler = logging.Handler()
    handler.emit = lambda record: found.append(record.getMessage())
    logger = logging.getLogger(logger_name)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return found, handler, logger


def test_rescore_keeps_outcomes_and_the_window_matches_the_example():
    update = INSERT_SQL.split("DO UPDATE SET", 1)[1]
    for column in (
        "max_up",
        "max_down",
        "up20",
        "down20",
        "up_first",
        "outcome_at",
        "created_at",
    ):
        assert column not in update
    assert "outcome_at IS NULL" in OUTCOME_SQL
    assert "interval '25 hours'" in PENDING_SQL
    assert HOURLY_SQL.startswith("SELECT " + ", ".join(HOURLY_COLUMNS))
    boundary = floor_hour(NOW)
    assert boundary == datetime(2026, 12, 6, 13, tzinfo=UTC)
    assert window_complete(READY, boundary)
    assert not window_complete(datetime(2026, 12, 5, 13, tzinfo=UTC), boundary)
    source = (ROOT / "backend/features/runtime.py").read_text()
    assert '"opportunity_score": OPPORTUNITY_SCORE_LOCK' in source
    assert OPPORTUNITY_SCORE_LOCK == 420216


def test_no_model_skips_without_filling_outcomes():
    asyncio.run(_no_model())


async def _no_model():
    db = _DB([], [], [], [{"hour": READY, "symbol": "SOL-USDT-SWAP"}])
    found, handler, logger = _messages("backend.opportunities.live")
    try:
        result = await run(db, now=NOW)
    finally:
        logger.removeHandler(handler)
    assert result == {"skipped": True}
    assert found == [
        "opportunity_score skipped=no_model",
        "consensus_scan skipped=no_conditions",
    ]
    sqls = [sql for _kind, sql, _args in db.calls]
    assert LOCK_TIMEOUT_SQL in sqls and STATEMENT_TIMEOUT_SQL in sqls
    assert HOURLY_SQL not in sqls
    assert PENDING_SQL not in sqls
    assert INSERT_SQL not in sqls
    assert OUTCOME_SQL not in sqls


def _text_model(kind):
    row = _stored(kind)
    for key in ("features", "weights", "mean", "sd"):
        row[key] = json.dumps(row[key])
    return row


def test_json_text_models_score_the_same_rows_as_lists():
    asyncio.run(_json_text_models())


async def _json_text_models():
    from backend.opportunities.live import model_from_row

    listed = model_from_row(_stored("move"))
    decoded = model_from_row(_text_model("move"))
    assert decoded["features"] == list(FEATURE_NAMES)
    assert np.array_equal(decoded["weights"], listed["weights"])
    assert np.array_equal(decoded["mean"], listed["mean"])
    assert np.array_equal(decoded["sd"], listed["sd"])
    lists = _DB([_stored("move"), _stored("up")], _score_rows(), [], [])
    texts = _DB([_text_model("move"), _text_model("up")], _score_rows(), [], [])
    left = await run(lists, now=NOW)
    right = await run(texts, now=NOW)
    assert left["symbols"] == right["symbols"] == 4
    assert left["eligible"] == right["eligible"] == 3
    left_insert = next(call[2] for call in lists.calls if call[1] == INSERT_SQL)
    right_insert = next(call[2] for call in texts.calls if call[1] == INSERT_SQL)
    assert left_insert[4] == right_insert[4]
    assert left_insert[5] == right_insert[5]
    assert left_insert[8] == right_insert[8]


def test_scores_the_last_complete_hour_and_fills_a_closed_window():
    asyncio.run(_score())


async def _score():
    pending = [
        {"hour": READY, "symbol": "SOL-USDT-SWAP"},
        {"hour": READY, "symbol": "GHOST-USDT-SWAP"},
    ]
    db = _DB(
        [_stored("move"), _stored("up")],
        _score_rows(),
        _label_rows(),
        pending,
    )
    result = await run(db, now=NOW)
    assert result["skipped"] is False
    assert result["hour"] == HOUR
    assert result["models"] == ["move-v1-20261206", "up-v1-20261206"]
    assert result["symbols"] == 4
    assert result["eligible"] == 3
    assert result["filled"] == 1
    fetches = [call for call in db.calls if call[0] == "fetch"]
    assert (HOUR - timedelta(hours=168), HOUR + timedelta(hours=1)) in [
        call[2] for call in fetches if call[1] == HOURLY_SQL
    ]
    assert (floor_hour(NOW),) in [call[2] for call in fetches if call[1] == PENDING_SQL]
    inserts = [call[2] for call in db.calls if call[1] == INSERT_SQL]
    assert len(inserts) == 1
    hours, symbols, versions, kinds, scores, ranks, eligible, moving, notes = inserts[0]
    assert set(hours) == {HOUR}
    got = {
        (symbol, version): (score, rank, flag, moved, note, kind)
        for symbol, version, kind, score, rank, flag, moved, note in zip(
            symbols, versions, kinds, scores, ranks, eligible, moving, notes
        )
    }
    assert len(got) == 8
    for kind in ("move", "up"):
        version = f"{kind}-v1-20261206"
        eth = got[("ETH-USDT-SWAP", version)]
        sol = got[("SOL-USDT-SWAP", version)]
        hot = got[("HOT-USDT-SWAP", version)]
        btc = got[(BTC_SYMBOL, version)]
        assert eth[0] == pytest.approx(0.25) and eth[1] == 1 and eth[2] is True
        assert sol[0] == pytest.approx(0.25) and sol[1] == 2 and sol[2] is True
        assert eth[3] is False and sol[3] is False
        assert "weight_times_value" in eth[4]
        assert '"value"' in eth[4]
        assert hot[0] is None and hot[1] is None and hot[2] is True and hot[3] is True
        assert hot[4] is None
        assert btc[0] is None and btc[1] is None and btc[2] is False and btc[4] is None
        assert eth[5] == kind and btc[5] == kind
    updates = [call[2] for call in db.calls if call[1] == OUTCOME_SQL]
    assert len(updates) == 1
    out_hours, out_symbols, max_up, max_down, up20, down20, up_first = updates[0]
    assert out_hours == [READY]
    assert out_symbols == ["SOL-USDT-SWAP"]
    assert max_up == pytest.approx([0.01])
    assert max_down == pytest.approx([-0.01])
    assert up20 == [False] and down20 == [False] and up_first == [False]


def test_a_short_label_window_stays_pending():
    asyncio.run(_short_labels())


async def _short_labels():
    db = _DB(
        [_stored("move")],
        _score_rows(),
        _series(READY, 10, "SOL-USDT-SWAP"),
        [{"hour": READY, "symbol": "SOL-USDT-SWAP"}],
    )
    result = await run(db, now=NOW)
    assert result["filled"] == 0
    assert not any(call[1] == OUTCOME_SQL for call in db.calls)


def test_tick_logs_a_summary_and_stays_up_when_the_lock_or_the_db_fails():
    asyncio.run(_tick())


async def _tick():
    from backend.features import runtime as runtime_module

    runtime = runtime_module.M2Runtime.__new__(runtime_module.M2Runtime)
    found, handler, logger = _messages("backend.features.runtime")
    original = runtime_module.score_hour

    runtime.settings = SimpleNamespace(legacy_library_enabled=False)

    async def score(db, *, scan_consensus):
        assert scan_consensus is False
        return {
            "skipped": False,
            "hour": HOUR,
            "models": ["move-v1-20261206", "up-v1-20261206"],
            "symbols": 4,
            "eligible": 3,
            "filled": 1,
            "cpu_seconds": 0.25,
        }

    async def called(name, callback, *, with_connection):
        assert name == "opportunity_score" and with_connection
        await callback(object())

    async def missed(name, callback, *, with_connection):
        return None

    async def broken(name, callback, *, with_connection):
        raise RuntimeError("db down")

    runtime_module.score_hour = score
    try:
        runtime._job = called
        await runtime.opportunity_score_tick()
        summary = next(line for line in found if line.startswith("opportunity_score "))
        assert summary.startswith(
            "opportunity_score hour=2026-12-06T12:00:00+00:00 "
            "models=move-v1-20261206,up-v1-20261206 "
            "symbols=4 eligible=3 filled=1 "
        )
        assert "duration_seconds=" in summary
        assert "cpu_seconds=0.250" in summary
        found.clear()
        runtime._job = missed
        await runtime.opportunity_score_tick()
        assert found == []
        runtime._job = broken
        await runtime.opportunity_score_tick()
        assert any(line == "opportunity_score failed" for line in found)
        assert not any("symbols=" in line for line in found)
    finally:
        runtime_module.score_hour = original
        logger.removeHandler(handler)


def test_scoring_and_labels_leave_the_event_loop():
    asyncio.run(_off_loop())


async def _off_loop():
    from backend.opportunities import live

    seen = []

    async def spy(func, /, *args, **kwargs):
        seen.append(func.__name__)
        return func(*args, **kwargs)

    original = live.to_thread
    live.to_thread = spy
    try:
        db = _DB(
            [_stored("move")],
            _score_rows(),
            _label_rows(),
            [{"hour": READY, "symbol": "SOL-USDT-SWAP"}],
        )
        result = await live.run(db, now=NOW)
    finally:
        live.to_thread = original
    assert seen == ["_score_loaded", "_pack_outcomes"]
    assert result["cpu_seconds"] >= 0
    assert result["filled"] == 1
    assert result["symbols"] == 4


def test_live_and_the_fit_script_share_one_scorer():
    from backend.opportunities import live
    from scripts import fit_opportunity_models as fit

    assert live.predictions_at is fit.predictions_at
    hour = pd.Timestamp(HOUR)
    index = pd.MultiIndex.from_product([[hour], ["B", "A"]], names=["hour", "symbol"])
    frame = pd.DataFrame(index=index)
    frame["eligible"] = True
    frame["already_moving"] = False
    for name in FEATURE_NAMES:
        frame[f"rank_{name}"] = [0.2, 0.9]
    width = 2 * len(FEATURE_NAMES)
    weights = np.zeros(width)
    weights[0] = 1.0
    model = {
        "features": list(FEATURE_NAMES),
        "weights": weights,
        "mean": np.zeros(width),
        "sd": np.ones(width),
        "intercept": 0.0,
        "kind": "move",
        "version": "move-v1-20261206",
    }
    left = live.predictions_at(frame, model)
    right = fit.score_hour(frame, model)
    assert np.allclose(left["score"], right["score"], equal_nan=True)
    manual = predict(design(np.full((1, len(FEATURE_NAMES)), 0.9)), model)
    assert left.loc[(hour, "A"), "score"] == pytest.approx(float(np.asarray(manual)[0]))
    assert left.loc[(hour, "A"), "rank"] == 1
    assert left.loc[(hour, "B"), "rank"] == 2

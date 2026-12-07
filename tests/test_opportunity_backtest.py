"""Walk-forward fit: label gap, out-of-sample calibration, and the fit CLI."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from backend.opportunities.backtest import assemble, evaluate, predictions_at
from backend.opportunities.features import BTC_SYMBOL, FEATURE_NAMES, HOURLY_COLUMNS
from backend.opportunities.model import contributions, design, predict
from scripts.fit_opportunity_models import (
    DEACTIVATE_SQL,
    HOURLY_SQL,
    INSERT_SQL,
    arguments,
    format_report,
    json_text,
    persist,
    read_window,
)

ROOT = Path(__file__).parents[1]
UTC = timezone.utc
START = datetime(2026, 11, 1, tzinfo=UTC)


def _ranked(days, symbols, start=START):
    hours = pd.date_range(start, periods=days * 24, freq="h", tz="UTC")
    index = pd.MultiIndex.from_product([hours, list(symbols)], names=["hour", "symbol"])
    frame = pd.DataFrame(index=index)
    frame["eligible"] = True
    frame["already_moving"] = False
    frame["up20"] = 0.0
    frame["down20"] = 0.0
    frame["up_first"] = 0.0
    frame["max_up"] = 0.0
    frame["max_down"] = 0.0
    for name in FEATURE_NAMES:
        frame[f"rank_{name}"] = 0.5
    return frame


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


def _model():
    return {
        "version": "move-v1-20261115",
        "kind": "move",
        "label": "up20_or_down20",
        "features": ["r1"],
        "weights": np.array([1.0, np.nan]),
        "intercept": 0.1,
        "mean": np.zeros(2),
        "sd": np.ones(2),
        "trained_from": START,
        "trained_until": datetime(2026, 11, 15, tzinfo=UTC),
        "calibration": {"base": {"up20": None}},
        "metrics": {"auc": float("nan"), "folds": []},
    }


class _DB:
    def __init__(self):
        self.calls = []
        self.transactions = 0

    def transaction(self):
        return self

    async def __aenter__(self):
        self.transactions += 1
        return self

    async def __aexit__(self, *args):
        return False

    async def execute(self, sql, *args):
        self.calls.append((sql, args))


def test_ci_exempts_the_opportunity_fit_script():
    ci = (ROOT / "ci/backend.sh").read_text()
    assert "opportunity_score fit script is operational, not a schema backfill" in ci
    assert "feature_hourly python backfill is operational, not a schema backfill" in ci
    assert "mover_events python replay is operational, not a schema backfill" in ci
    assert HOURLY_SQL.startswith("SELECT " + ", ".join(HOURLY_COLUMNS))
    assert "ON CONFLICT" not in INSERT_SQL


def test_read_window_covers_lookback_and_the_label_horizon():
    start = datetime(2026, 11, 15, tzinfo=UTC)
    end = datetime(2026, 11, 22, tzinfo=UTC)
    assert read_window(start, end) == (
        start - timedelta(hours=168),
        end + timedelta(hours=24),
    )
    assert read_window(None, None) == (None, None)


def test_arguments_reject_activate_without_apply_and_partial_hours():
    args = arguments([])
    assert args.apply is False and args.activate is False
    with pytest.raises(SystemExit):
        arguments(["--activate"])
    with pytest.raises(SystemExit):
        arguments(["--start", "2026-11-01T00:00:00"])
    with pytest.raises(SystemExit):
        arguments(["--start", "2026-11-01T00:30:00+00:00"])
    with pytest.raises(SystemExit):
        arguments(
            [
                "--start",
                "2026-11-08T00:00:00+00:00",
                "--end",
                "2026-11-01T00:00:00+00:00",
            ]
        )
    chosen = arguments(
        [
            "--apply",
            "--start",
            "2026-11-01T00:00:00+00:00",
            "--end",
            "2026-11-08T00:00:00+00:00",
        ]
    )
    assert chosen.apply is True and chosen.activate is False
    assert chosen.start == START
    assert chosen.end == datetime(2026, 11, 8, tzinfo=UTC)


def test_persist_dry_run_writes_nothing_and_activate_deactivates_first():
    asyncio.run(_persist())


async def _persist():
    db = _DB()
    model = _model()
    assert await persist(db, [model], apply=False, activate=False) == 0
    assert db.calls == [] and db.transactions == 0
    await persist(db, [model], apply=True, activate=False)
    assert db.transactions == 1
    sqls = [sql for sql, _args in db.calls]
    assert DEACTIVATE_SQL not in sqls
    payload = db.calls[-1][1]
    assert payload[0] == "move-v1-20261115"
    assert payload[-1] is False
    assert json.loads(payload[4]) == [1.0, None]
    assert "NaN" not in payload[11]
    assert json.loads(payload[11])["auc"] is None
    db.calls.clear()
    await persist(db, [model], apply=True, activate=True)
    sqls = [sql for sql, _args in db.calls]
    assert sqls.index(DEACTIVATE_SQL) < sqls.index(INSERT_SQL)
    assert db.calls[-1][1][-1] is True
    assert db.calls[-1][1][1] == "move"


def test_walk_forward_holds_out_the_label_window_and_calibrates_on_oos_only():
    frame = _ranked(20, ["A", "B"])
    fold_start = pd.Timestamp(START) + pd.Timedelta(days=14)
    before = frame.index.get_level_values("hour") < fold_start
    frame.loc[before, "up20"] = 1.0
    frame.loc[before, "max_up"] = 0.5
    symbol = frame.index.get_level_values("symbol").to_numpy()
    ranks = np.where(symbol == "A", 0.9, 0.2)
    for name in FEATURE_NAMES:
        frame[f"rank_{name}"] = ranks
    opened = datetime(2026, 11, 16, 12, 30, tzinfo=UTC)
    events = (
        {"symbol": "A", "opened_at": opened},
        {"symbol": "Z", "opened_at": opened},
    )
    end = START + timedelta(days=20)
    models = evaluate(frame, events, end=end)
    assert [model["kind"] for model in models] == ["move", "up"]
    assert json.loads(json_text(models[0]["weights"]))
    for model in models:
        metrics = model["metrics"]
        assert metrics["samples"] == 20 * 24 * 2
        assert metrics["auc"] is None
        assert len(metrics["folds"]) == 1
        fold = metrics["folds"][0]
        assert fold["train"] == 13 * 24 * 2
        assert fold["test"] == 6 * 24 * 2
        assert fold["train_max_hour"] + timedelta(hours=24) < fold["start"]
        base = metrics["calibration"]["base"]
        assert base["count"] == 6 * 24 * 2
        assert base["up20"] == 0
        assert base["median_max_up"] == 0
        assert metrics["precision"]["1"] == {
            "rate": 0.0,
            "base": 0.0,
            "count": 6 * 24,
        }
        assert metrics["precision"]["10"]["count"] == 6 * 24 * 2
        assert metrics["precision"]["10"]["rate"] == 0
        recall = metrics["mover_recall"]
        assert recall["events"] == 2 and recall["hits"] == 1
        assert recall["share"] == 0.5
        assert recall["median_lead_hours"] == pytest.approx(24.5)
        assert metrics["distinct_symbols_per_day"] == pytest.approx(2)
        assert model["version"] == f"{model['kind']}-v1-202611210000"
        assert len(model["weights"]) == 2 * len(FEATURE_NAMES)
        assert "NaN" not in json_text(metrics)


def test_short_history_fits_without_folds():
    frame = _ranked(10, ["A"])
    models = evaluate(frame, ())
    assert models[0]["metrics"]["folds"] == []
    assert models[0]["metrics"]["auc"] is None
    assert models[0]["metrics"]["calibration"]["base"]["count"] == 0
    assert models[0]["trained_from"] == START
    assert models[0]["trained_until"] == START + timedelta(days=10)
    assert models[0]["version"] == "move-v1-202611110000"
    assert len(models[0]["weights"]) == 2 * len(FEATURE_NAMES)
    report = format_report(models)
    assert "folds=0" in report
    assert "samples=240" in report


def test_same_day_ends_do_not_share_a_version():
    frame = _ranked(10, ["A"])
    morning = START + timedelta(days=10)
    evening = morning + timedelta(hours=15)
    first = evaluate(frame, (), end=morning)[0]
    second = evaluate(frame, (), end=evening)[0]
    assert first["trained_until"].date() == second["trained_until"].date()
    assert first["version"] == "move-v1-202611110000"
    assert second["version"] == "move-v1-202611111500"


def test_assemble_labels_the_one_hour_whose_forward_window_is_complete():
    rows = []
    for offset in range(49):
        hour = START + timedelta(hours=offset)
        rows.append(_row(hour, "SOL-USDT-SWAP"))
        rows.append(_row(hour, BTC_SYMBOL, close=50.0, high=51.0, low=49.0))
    start = START + timedelta(hours=24)
    end = start + timedelta(hours=1)
    frame = assemble(rows, [], start=start, end=end)
    assert set(frame.index.get_level_values("hour")) == {pd.Timestamp(start)}
    assert int(frame["up20"].notna().sum()) == 2
    models = evaluate(frame, (), end=end)
    assert models[0]["metrics"]["folds"] == []
    assert models[0]["metrics"]["samples"] == 2
    assert [model["kind"] for model in models] == ["move", "up"]
    assert len(models[0]["weights"]) == 2 * len(FEATURE_NAMES)


def _hand_model(intercept=0.0, first_weight=0.0):
    width = 2 * len(FEATURE_NAMES)
    weights = np.zeros(width)
    weights[0] = first_weight
    return {
        "features": list(FEATURE_NAMES),
        "weights": weights,
        "mean": np.zeros(width),
        "sd": np.ones(width),
        "intercept": intercept,
        "kind": "move",
        "version": "move-v1-20261101",
    }


def _one_hour(symbols, ranks):
    hour = pd.Timestamp(START)
    index = pd.MultiIndex.from_product([[hour], symbols], names=["hour", "symbol"])
    frame = pd.DataFrame(index=index)
    frame["eligible"] = True
    frame["already_moving"] = False
    for name in FEATURE_NAMES:
        frame[f"rank_{name}"] = [ranks[symbol] for symbol in symbols]
    return hour, frame


def test_higher_score_ranks_first_and_symbol_breaks_a_tie():
    hour, frame = _one_hour(["B", "A"], {"A": 0.9, "B": 0.2})
    model = _hand_model(first_weight=1.0)
    scored = predictions_at(frame, model)
    assert scored.loc[(hour, "A"), "rank"] == 1
    assert scored.loc[(hour, "B"), "rank"] == 2
    assert scored.loc[(hour, "A"), "score"] > scored.loc[(hour, "B"), "score"]
    manual = predict(design(np.array([[0.9] * len(FEATURE_NAMES)])), model)
    assert scored.loc[(hour, "A"), "score"] == pytest.approx(float(manual[0]))
    _hour, tied_frame = _one_hour(["B", "A"], {"A": 0.5, "B": 0.5})
    tied = predictions_at(tied_frame, _hand_model(intercept=1.0))
    assert tied.loc[(hour, "A"), "score"] == pytest.approx(1)
    assert tied.loc[(hour, "A"), "rank"] == 1
    assert tied.loc[(hour, "B"), "rank"] == 2
    tied_frame.loc[(hour, "B"), "eligible"] = False
    held = predictions_at(tied_frame, _hand_model(intercept=1.0))
    assert held.loc[(hour, "A"), "rank"] == 1
    assert np.isnan(held.loc[(hour, "B"), "score"])
    assert np.isnan(held.loc[(hour, "B"), "rank"])
    assert held.loc[(hour, "B"), "contributions"] is None


def test_contributions_are_omitted_after_rank_30():
    symbols = [f"S{index:02d}" for index in range(31)]
    hour, frame = _one_hour(symbols, {symbol: 0.5 for symbol in symbols})
    scored = predictions_at(frame, _hand_model(intercept=1.0))
    best = scored.loc[(hour, "S00"), "contributions"]
    assert scored.loc[(hour, "S00"), "rank"] == 1
    assert len(best) == 5
    assert set(best[0]) == {"feature", "rank", "weight_times_value", "value"}
    assert best[0]["value"] is None
    assert scored.loc[(hour, "S30"), "rank"] == 31
    assert scored.loc[(hour, "S30"), "contributions"] is None


def test_raw_value_does_not_change_scores_ranks_or_terms():
    symbols = ["B", "A"]
    hour, frame = _one_hour(symbols, {"A": 0.8, "B": 0.3})
    model = _hand_model(first_weight=1.0)
    bare = predictions_at(frame, model)
    for name in FEATURE_NAMES:
        frame[name] = 0.0
    frame.loc[(hour, "A"), "r24"] = 0.516
    frame.loc[(hour, "A"), "range24"] = np.nan
    frame.loc[(hour, "B"), "r24"] = -0.02
    scored = predictions_at(frame, model)
    assert list(scored["score"]) == list(bare["score"])
    assert list(scored["rank"]) == list(bare["rank"])
    for symbol in symbols:
        left = scored.loc[(hour, symbol), "contributions"]
        right = bare.loc[(hour, symbol), "contributions"]
        assert [
            (item["feature"], item["rank"], item["weight_times_value"])
            for item in left
        ] == [
            (item["feature"], item["rank"], item["weight_times_value"])
            for item in right
        ]
        assert all(item["value"] is None for item in right)
        for item in left:
            feature = item["feature"]
            base = feature[1:-1] if feature.startswith("|") else feature
            raw = frame.loc[(hour, symbol), base]
            if not np.isfinite(raw):
                assert item["value"] is None
            else:
                assert item["value"] == float(raw)


def test_absolute_term_carries_the_base_value_and_nan_is_null():
    ranks = {name: 0.2 for name in FEATURE_NAMES}
    values = {name: 1.25 for name in FEATURE_NAMES}
    values["r24"] = 0.516
    values["range24"] = float("nan")
    model = _hand_model()
    width = len(FEATURE_NAMES)
    r24 = FEATURE_NAMES.index("r24")
    missing = FEATURE_NAMES.index("range24")
    model["weights"][r24] = -0.4
    model["weights"][width + r24] = 2.0
    model["weights"][width + missing] = 3.0
    terms = contributions(ranks, model, values=values)
    plain = next(item for item in terms if item["feature"] == "r24")
    absolute = next(item for item in terms if item["feature"] == "|r24|")
    blank = next(item for item in terms if item["feature"] == "|range24|")
    assert plain["value"] == 0.516
    assert absolute["value"] == plain["value"]
    assert blank["value"] is None
    bare = contributions(ranks, model)
    assert [
        (item["feature"], item["rank"], item["weight_times_value"]) for item in terms
    ] == [
        (item["feature"], item["rank"], item["weight_times_value"]) for item in bare
    ]

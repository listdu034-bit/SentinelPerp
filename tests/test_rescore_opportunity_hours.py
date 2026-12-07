"""Dry-run rescore keeps ranks and reports rows whose contributions change."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from backend.opportunities.features import BTC_SYMBOL, FEATURE_NAMES, HISTORY
from backend.opportunities.live import HOURLY_SQL, INSERT_SQL, _score_loaded
from backend.storage.collection_modes import QUERY as MODES_QUERY
from scripts.rescore_opportunity_hours import VERSIONS_SQL, rescore

UTC = timezone.utc
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
END = HOUR + timedelta(hours=1)
OLD = "up-v1-old"
DECOY = "up-v1-new"


def _row(hour, symbol, close):
    return {
        "hour": hour,
        "symbol": symbol,
        "close": close,
        "high": close * 1.01,
        "low": close * 0.99,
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


def _model(version, intercept):
    width = 2 * len(FEATURE_NAMES)
    return {
        "version": version,
        "kind": "up",
        "label": "up_first",
        "features": list(FEATURE_NAMES),
        "weights": [0.0] * width,
        "intercept": intercept,
        "mean": [0.0] * width,
        "sd": [1.0] * width,
    }


def _hourly():
    origin = HOUR - timedelta(hours=40)
    rows = []
    for symbol, close in (
        ("ETH-USDT-SWAP", 100.0),
        ("SOL-USDT-SWAP", 80.0),
        (BTC_SYMBOL, 50.0),
    ):
        for offset in range(41):
            rows.append(_row(origin + timedelta(hours=offset), symbol, close))
    return rows


def _modes():
    return [
        {
            "symbol": BTC_SYMBOL,
            "mode": "reference",
            "valid_from": datetime(2020, 1, 1, tzinfo=UTC),
            "valid_to": None,
            "created_at": datetime(2020, 1, 1, tzinfo=UTC),
            "note": None,
        }
    ]


def _strip_value(note):
    if note is None:
        return None
    parsed = json.loads(note)
    for item in parsed:
        item.pop("value")
    return json.dumps(parsed, allow_nan=False)


def _stored(records):
    rows = []
    for item in records:
        rows.append(
            {
                "hour": item["hour"],
                "symbol": item["symbol"],
                "model_version": item["model_version"],
                "score": item["score"],
                "rank": item["rank"],
                "eligible": item["eligible"],
                "already_moving": item["already_moving"],
                "contributions": _strip_value(item["contributions"]),
                "max_up": 0.42,
                "outcome_at": HOUR,
            }
        )
    return rows


class _DB:
    def __init__(self, stored, models, hourly, modes):
        self.stored = stored
        self.models = {row["version"]: row for row in models}
        self.hourly = hourly
        self.modes = modes
        self.calls = []

    async def execute(self, sql, *args):
        self.calls.append(("execute", sql, args))

    async def fetch(self, sql, *args):
        self.calls.append(("fetch", sql, args))
        if "opportunity_predictions" in sql:
            return self.stored
        if sql == VERSIONS_SQL:
            return [self.models[version] for version in args[0]]
        if sql == HOURLY_SQL:
            return self.hourly
        if sql == MODES_QUERY:
            return self.modes
        raise AssertionError(sql)


def _fixture():
    hourly = _hourly()
    modes = _modes()
    model = _model(OLD, 0.25)
    records = _score_loaded(hourly, modes, [model], HOUR)
    stored = _stored(records)
    models = [model, _model(DECOY, 9.0)]
    return stored, models, hourly, modes, records


async def test_dry_run_reports_zero_rank_changes(capsys):
    stored, models, hourly, modes, records = _fixture()
    db = _DB(stored, models, hourly, modes)
    summaries = await rescore(db, HOUR, END, apply=False)
    assert len(summaries) == 1
    assert summaries[0]["rows"] == len(records)
    assert summaries[0]["rank_changes"] == 0
    assert summaries[0]["changed"] == sum(
        item["contributions"] is not None for item in records
    )
    assert summaries[0]["changed"] > 0
    line = capsys.readouterr().out
    assert "rank_changes=0" in line
    assert f"rows={len(records)}" in line
    version_args = [call[2] for call in db.calls if call[1] == VERSIONS_SQL]
    assert version_args == [([OLD],)]
    hourly_args = [call[2] for call in db.calls if call[1] == HOURLY_SQL]
    assert hourly_args == [(HOUR - HISTORY, END)]
    assert "WHERE active" not in VERSIONS_SQL
    assert all(call[1] != INSERT_SQL for call in db.calls)
    assert "max_up" not in INSERT_SQL
    assert "outcome_at" not in INSERT_SQL


async def test_apply_writes_values_through_the_live_insert():
    stored, models, hourly, modes, _records = _fixture()
    db = _DB(stored, models, hourly, modes)
    await rescore(db, HOUR, END, apply=True)
    inserts = [call for call in db.calls if call[1] == INSERT_SQL]
    assert len(inserts) == 1
    notes = inserts[0][2][8]
    ranked = [note for note in notes if note is not None]
    assert ranked
    for note in ranked:
        parsed = json.loads(note)
        assert "value" in parsed[0]
    assert "max_up" not in INSERT_SQL


async def test_rank_change_stops_before_the_insert(capsys):
    stored, models, hourly, modes, _records = _fixture()
    ranked = next(row for row in stored if row["rank"] is not None)
    ranked["rank"] = ranked["rank"] + 5
    db = _DB(stored, models, hourly, modes)
    with pytest.raises(ValueError, match="rank changes must be 0"):
        await rescore(db, HOUR, END, apply=True)
    assert "rank_changes=1" in capsys.readouterr().out
    assert all(call[1] != INSERT_SQL for call in db.calls)

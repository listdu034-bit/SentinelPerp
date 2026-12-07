"""Filling contribution values leaves scores, ranks, and terms unchanged."""

import io
import json
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone

import pandas as pd

from backend.opportunities.features import (
    BTC_SYMBOL,
    FEATURE_NAMES,
    HISTORY,
    build,
)
from backend.opportunities.live import HOURLY_SQL
from backend.opportunities.model import _raw_value
from backend.storage.collection_modes import QUERY as MODES_QUERY
from scripts.fill_contribution_values import UPDATE_SQL, fill_values

UTC = timezone.utc
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
LATER = HOUR + timedelta(hours=1)
END = LATER + timedelta(hours=1)
OLD = "up-v1-old"
ETH = "ETH-USDT-SWAP"
GONE = "GONE-USDT-SWAP"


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


def _hourly():
    origin = HOUR - timedelta(hours=40)
    rows = []
    for symbol, close in ((ETH, 100.0), (BTC_SYMBOL, 50.0)):
        for offset in range(42):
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


def _terms():
    return [
        {"feature": "r24", "rank": 0.2, "weight_times_value": 0.1},
        {"feature": "|r24|", "rank": 0.2, "weight_times_value": -0.4},
        {"feature": "range24", "rank": 0.5, "weight_times_value": 0.05},
    ]


def _stored():
    return [
        {
            "hour": HOUR,
            "symbol": ETH,
            "model_version": OLD,
            "score": 0.8,
            "rank": 1,
            "eligible": True,
            "already_moving": False,
            "contributions": json.dumps(_terms(), allow_nan=False),
            "max_up": 0.42,
            "outcome_at": HOUR,
        },
        {
            "hour": HOUR,
            "symbol": GONE,
            "model_version": OLD,
            "score": 0.2,
            "rank": 3,
            "eligible": False,
            "already_moving": False,
            "contributions": json.dumps(_terms(), allow_nan=False),
            "max_up": None,
            "outcome_at": None,
        },
        {
            "hour": HOUR,
            "symbol": "DONE-USDT-SWAP",
            "model_version": OLD,
            "score": 0.1,
            "rank": 2,
            "eligible": True,
            "already_moving": False,
            "contributions": json.dumps(
                [
                    {
                        "feature": "oi24",
                        "rank": 0.3,
                        "weight_times_value": 0.2,
                        "value": 0.516,
                    }
                ],
                allow_nan=False,
            ),
            "max_up": 0.1,
            "outcome_at": HOUR,
        },
        {
            "hour": HOUR,
            "symbol": "EMPTY-USDT-SWAP",
            "model_version": OLD,
            "score": None,
            "rank": None,
            "eligible": False,
            "already_moving": True,
            "contributions": "[]",
            "max_up": None,
            "outcome_at": None,
        },
        {
            "hour": HOUR,
            "symbol": "BARE-USDT-SWAP",
            "model_version": OLD,
            "score": None,
            "rank": None,
            "eligible": False,
            "already_moving": False,
            "contributions": None,
            "max_up": None,
            "outcome_at": None,
        },
        {
            "hour": LATER,
            "symbol": ETH,
            "model_version": OLD,
            "score": 0.7,
            "rank": 4,
            "eligible": True,
            "already_moving": False,
            "contributions": json.dumps(
                [{"feature": "r24", "rank": 0.9, "weight_times_value": 0.3}],
                allow_nan=False,
            ),
            "max_up": 0.2,
            "outcome_at": None,
        },
    ]


def _identity(terms):
    return [
        (item["feature"], item["rank"], item["weight_times_value"]) for item in terms
    ]


def _expected(hourly, modes, hour, symbol, feature):
    frame = build(hourly, modes)
    stamp = pd.Timestamp(hour)
    if (stamp, symbol) not in frame.index:
        return None
    values = {name: frame.loc[(stamp, symbol)][name] for name in FEATURE_NAMES}
    return _raw_value(values, feature)


class _DB:
    def __init__(self, stored, hourly, modes):
        self.stored = stored
        self.hourly = hourly
        self.modes = modes
        self.calls = []

    async def execute(self, sql, *args):
        self.calls.append(("execute", sql, args))
        if sql != UPDATE_SQL:
            return
        hours, symbols, versions, notes = args
        index = {
            (row["hour"], row["symbol"], row["model_version"]): row
            for row in self.stored
        }
        for hour, symbol, version, note in zip(
            hours, symbols, versions, notes, strict=True
        ):
            row = index[(hour, symbol, version)]
            before = json.loads(row["contributions"])
            after = json.loads(note)
            assert _identity(before) == _identity(after)
            row["contributions"] = note

    async def fetch(self, sql, *args):
        self.calls.append(("fetch", sql, args))
        if "opportunity_predictions" in sql:
            return self.stored
        if sql == HOURLY_SQL:
            return self.hourly
        if sql == MODES_QUERY:
            return self.modes
        raise AssertionError(sql)


def _updates(db):
    return [call for call in db.calls if call[1] == UPDATE_SQL]


def _hourly_calls(db):
    return [call for call in db.calls if call[1] == HOURLY_SQL]


async def test_apply_adds_value_and_keeps_terms():
    stored = _stored()
    snapshot = [
        (
            row["score"],
            row["rank"],
            row["eligible"],
            row["already_moving"],
            row["max_up"],
            row["outcome_at"],
            row["contributions"],
        )
        for row in stored
    ]
    hourly = _hourly()
    modes = _modes()
    db = _DB(stored, hourly, modes)
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        summaries = await fill_values(db, HOUR, END, apply=True)
    assert [item["hour"] for item in summaries] == [HOUR, LATER]
    assert summaries[0]["rows"] == 4
    assert summaries[0]["update"] == 2
    assert summaries[1]["rows"] == 1
    assert summaries[1]["update"] == 1
    text = buffer.getvalue()
    assert f"{HOUR.isoformat()} rows=4 update=2" in text
    assert f"{LATER.isoformat()} rows=1 update=1" in text
    updates = _updates(db)
    assert len(updates) == 1
    hours, symbols, versions, notes = updates[0][2]
    assert list(zip(hours, symbols, versions, strict=True)) == [
        (HOUR, ETH, OLD),
        (HOUR, GONE, OLD),
        (LATER, ETH, OLD),
    ]
    for column in (
        "score",
        "rank",
        "eligible",
        "already_moving",
        "max_up",
        "outcome_at",
    ):
        assert column not in UPDATE_SQL
    eth = json.loads(stored[0]["contributions"])
    assert _identity(eth) == _identity(_terms())
    assert eth[0]["value"] == _expected(hourly, modes, HOUR, ETH, "r24")
    assert eth[1]["value"] == eth[0]["value"]
    assert eth[2]["value"] == _expected(hourly, modes, HOUR, ETH, "range24")
    gone = json.loads(stored[1]["contributions"])
    assert [item["value"] for item in gone] == [None, None, None]
    assert stored[2]["contributions"] == snapshot[2][6]
    assert stored[3]["contributions"] == "[]"
    assert stored[4]["contributions"] is None
    later = json.loads(stored[5]["contributions"])
    assert later[0]["value"] == _expected(hourly, modes, LATER, ETH, "r24")
    assert [(row["score"], row["rank"]) for row in stored] == [
        (item[0], item[1]) for item in snapshot
    ]
    assert _hourly_calls(db)[0][2] == (HOUR - HISTORY, LATER + timedelta(hours=1))
    db.calls.clear()
    with redirect_stdout(io.StringIO()):
        again = await fill_values(db, HOUR, END, apply=True)
    assert [item["update"] for item in again] == [0, 0]
    assert _updates(db) == []
    assert _hourly_calls(db) == []


async def test_dry_run_counts_without_writing():
    db = _DB(_stored(), _hourly(), _modes())
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        summaries = await fill_values(db, HOUR, END, apply=False)
    assert summaries[0]["update"] == 2
    assert "update=2" in buffer.getvalue()
    assert _updates(db) == []
    assert _hourly_calls(db) == []


async def test_empty_window_fetches_nothing():
    db = _DB([], [], [])
    with redirect_stdout(io.StringIO()):
        assert await fill_values(db, HOUR, END, apply=True) == []
    assert _updates(db) == []
    assert _hourly_calls(db) == []

"""Consensus scan: hits, streaks, episodes, seeding, savepoint, outcomes."""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import numpy as np
import pandas as pd
import pytest

from backend.library import consensus_scan
from backend.library.consensus_scan import (
    ScanPlan,
    annotate,
    hits_at,
    live_rates,
    scan,
    seed_hours,
)
from backend.opportunities import live
from backend.opportunities.live import (
    HOURLY_SQL,
    INSERT_SQL,
    OUTCOME_SQL,
    PENDING_SIGNALS_SQL,
    PENDING_SQL,
    SIGNAL_OUTCOME_SQL,
    fill_outcomes,
)

UTC = timezone.utc
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
CID = uuid4()
CONDITION = {
    "id": CID,
    "side": "long",
    "clauses": [{"feature": "oi6", "op": ">=", "value": 0.2}],
}


def _frame(rows, hour=HOUR):
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp(hour), symbol) for symbol, *_ in rows],
        names=["hour", "symbol"],
    )
    return pd.DataFrame(
        {
            "oi6": [row[1] for row in rows],
            "r24": [0.0] * len(rows),
            "eligible": [row[2] for row in rows],
        },
        index=index,
    )


def test_hits_use_eligible_rows_and_python_floats():
    frame = _frame(
        [("A", 0.25, True), ("B", 0.1, True), ("C", 0.5, False), ("D", np.nan, True)]
    )
    hits = hits_at(frame, [CONDITION])
    assert [hit["symbol"] for hit in hits] == ["A"]
    assert hits[0]["actual"] == {"oi6": 0.25}
    assert type(hits[0]["actual"]["oi6"]) is float
    assert hits[0]["condition_id"] == CID and hits[0]["side"] == "long"


def test_hits_empty_frame():
    assert hits_at(_frame([]), [CONDITION]) == []


def test_four_clause_condition_needs_every_clause_and_reports_each_actual():
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp(HOUR), symbol) for symbol in ("A", "B")],
        names=["hour", "symbol"],
    )
    frame = pd.DataFrame(
        {
            "oi24": [0.3, 0.3],
            "r24": [0.01, 0.01],
            "fund24": [0.0002, 0.0002],
            "vratio6": [3.0, 0.5],
            "eligible": [True, True],
        },
        index=index,
    )
    condition = {
        "id": CID,
        "side": "long",
        "clauses": [
            {"feature": "oi24", "op": ">=", "value": 0.2},
            {"feature": "r24", "op": "<=", "value": 0.05},
            {"feature": "fund24", "op": ">=", "value": 0.0001},
            {"feature": "vratio6", "op": ">=", "value": 2.0},
        ],
    }
    hits = hits_at(frame, [condition])
    assert [hit["symbol"] for hit in hits] == ["A"]
    assert hits[0]["actual"] == {
        "oi24": 0.3,
        "r24": 0.01,
        "fund24": 0.0002,
        "vratio6": 3.0,
    }


def test_streak_and_episode_follow_stored_rows():
    hits = [
        {"symbol": s, "condition_id": CID, "side": "long", "actual": {}}
        for s in ("A", "B", "C")
    ]
    previous = {(CID, "A"): 4, (CID, "B"): 1}
    started = {(CID, "A")}
    items = {item["symbol"]: item for item in annotate(hits, previous, started)}
    assert items["A"]["streak_hours"] == 5 and not items["A"]["episode_start"]
    assert items["B"]["streak_hours"] == 2 and items["B"]["episode_start"]
    assert items["C"]["streak_hours"] == 1 and items["C"]["episode_start"]


def test_seed_hours_are_oldest_first_and_exclude_the_hour():
    hours = seed_hours(HOUR)
    assert len(hours) == 24
    assert hours[0] == HOUR - timedelta(hours=24)
    assert hours[-1] == HOUR - timedelta(hours=1)
    assert hours == sorted(hours)


def test_live_rates_count_only_finished_new_live_episodes():
    def row(**changes):
        base = {
            "episode_start": True,
            "backfill": False,
            "outcome_at": HOUR,
            "up20": False,
            "down20": False,
        }
        return base | changes

    rows = [
        row(up20=True, trade_kind="tp", trade_ret=0.097, trade_at=HOUR),
        row(down20=True, trade_kind="sl", trade_ret=-0.053, trade_at=HOUR),
        row(trade_kind=None, trade_at=HOUR),
        row(),
        row(episode_start=False, up20=True),
        row(backfill=True, up20=True, trade_kind="tp", trade_ret=0.097, trade_at=HOUR),
        row(outcome_at=None),
    ]
    found = live_rates(rows)
    assert found == {
        "n": 2,
        "outcome_n": 4,
        "up20": 0.25,
        "down20": 0.25,
        "tp_rate": 0.5,
        "sl_rate": 0.5,
        "ev": pytest.approx(0.022),
    }
    assert live_rates([])["ev"] is None


class _Store:
    """Just enough database to replay the scan's reads and writes."""

    def __init__(self):
        self.signals = {}
        self.scans = {}

    async def fetch(self, sql, *args):
        if sql == consensus_scan.PRIOR_SQL:
            run_id, hour = args
            found = {}
            for (cid, symbol, at), row in self.signals.items():
                if not hour - timedelta(hours=23) <= at < hour:
                    continue
                item = found.setdefault(
                    (cid, symbol), {"previous": None, "started": False}
                )
                if at == hour - timedelta(hours=1):
                    item["previous"] = row["streak_hours"]
                item["started"] = item["started"] or row["episode_start"]
            return [
                {"condition_id": c, "symbol": s, **item}
                for (c, s), item in found.items()
            ]
        raise AssertionError(sql)

    async def execute(self, sql, *args):
        if sql == consensus_scan.UPSERT_SIGNALS_SQL:
            _run, backfill, hours, symbols, cids, _sides, _on, _act, eps, streaks = args
            for item in zip(hours, symbols, cids, eps, streaks):
                hour, symbol, cid, episode, streak = item
                self.signals[(cid, symbol, hour)] = {
                    "episode_start": episode,
                    "streak_hours": streak,
                    "backfill": backfill,
                }
        elif sql == consensus_scan.UPSERT_SCAN_SQL:
            hour, run_id, conditions, hits, backfill = args
            self.scans[(run_id, hour)] = (conditions, hits, backfill)
        else:
            raise AssertionError(sql)


def _history_frame(hours_with_hits):
    frames = []
    for hour in seed_hours(HOUR) + [HOUR]:
        level = 0.3 if hour in hours_with_hits else 0.0
        frames.append(_frame([("A", level, True)], hour))
    return pd.concat(frames)


def test_seeding_runs_oldest_first_with_backfill_flags_and_streaks():
    run_id = uuid4()
    plan = ScanPlan(run_id, [{**CONDITION, "enabled": True}], True)
    start = HOUR - timedelta(hours=3)
    hits = {start + timedelta(hours=n) for n in range(4)}
    store = _Store()
    summary = asyncio.run(scan(store, plan, _history_frame(hits), HOUR))
    assert summary == {"hits": 1, "new": 0, "seeded": True}
    assert len(store.scans) == 25
    flags = {hour: backfill for (_run, hour), (_c, _h, backfill) in store.scans.items()}
    assert flags[HOUR] is False
    assert all(flags[hour] for hour in seed_hours(HOUR))
    streaks = [store.signals[(CID, "A", start + timedelta(hours=n))] for n in range(4)]
    assert [row["streak_hours"] for row in streaks] == [1, 2, 3, 4]
    assert [row["episode_start"] for row in streaks] == [True, False, False, False]
    assert streaks[-1]["backfill"] is False and streaks[0]["backfill"] is True


def test_a_hit_exactly_24h_after_the_last_start_is_a_new_episode():
    plan = ScanPlan(uuid4(), [{**CONDITION, "enabled": True}], False)
    store = _Store()
    first = HOUR - timedelta(hours=24)
    for hour in (first, HOUR):
        frame = _frame([("A", 0.3, True)], hour)
        asyncio.run(scan(store, plan, frame, hour))
    assert store.signals[(CID, "A", HOUR)]["episode_start"] is True
    assert store.signals[(CID, "A", HOUR)]["streak_hours"] == 1
    inside = HOUR - timedelta(hours=23)
    store = _Store()
    for hour in (inside, HOUR):
        frame = _frame([("A", 0.3, True)], hour)
        asyncio.run(scan(store, plan, frame, hour))
    assert store.signals[(CID, "A", HOUR)]["episode_start"] is False


def test_scan_logs_the_summary_line(caplog):
    plan = ScanPlan(uuid4(), [{**CONDITION, "enabled": True}], False)
    with caplog.at_level(logging.INFO, logger="backend.library.consensus_scan"):
        asyncio.run(scan(_Store(), plan, _frame([("A", 0.3, True)]), HOUR))
    line = next(r.getMessage() for r in caplog.records if "consensus_scan" in r.msg)
    assert f"hour={HOUR.isoformat()} " in line
    assert "conditions=1 hits=1 new=1 seeded=false duration_seconds=" in line


class _Savepoint:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        self.db.depth += 1

    async def __aexit__(self, *exc):
        self.db.depth -= 1
        return False


class _JobDB:
    def __init__(self, plan):
        self.plan = plan
        self.depth = 0
        self.calls = []
        self.pending_signals = []

    def transaction(self):
        return _Savepoint(self)

    async def execute(self, sql, *args):
        self.calls.append((sql, args, self.depth))

    async def fetch(self, sql, *args):
        self.calls.append((sql, args, self.depth))
        if sql == live.MODELS_SQL:
            return [_model_row()]
        if sql == live.MODES_QUERY:
            return []
        if sql in (PENDING_SQL, live.PENDING_TRADES_SQL):
            return []
        if sql == PENDING_SIGNALS_SQL:
            return self.pending_signals
        if sql == HOURLY_SQL:
            return []
        raise AssertionError(sql)


def _model_row():
    from backend.opportunities.features import FEATURE_NAMES

    width = 2 * len(FEATURE_NAMES)
    return {
        "version": "up-v1",
        "kind": "up",
        "label": "up_first",
        "features": list(FEATURE_NAMES),
        "weights": [0.0] * width,
        "intercept": 0.0,
        "mean": [0.0] * width,
        "sd": [1.0] * width,
    }


def test_short_drawdown_condition_hits_on_the_live_frame():
    rows = [
        {
            "hour": HOUR - timedelta(hours=back),
            "symbol": "A",
            "close": 80 if back == 0 else 100,
            "high": 100,
            "oi_usd": 130 if back == 0 else 100,
            "volume_usd": 100,
        }
        for back in range(24, -1, -1)
    ]
    _, frame = live._score_loaded(rows, [], [], HOUR)
    condition = {
        "id": CID,
        "side": "short",
        "clauses": [
            {"feature": "dd_high24", "op": "<=", "value": -0.1},
            {"feature": "oi24", "op": ">=", "value": 0.2},
        ],
    }
    [hit] = hits_at(frame.loc[[HOUR]], [condition])
    assert hit["symbol"] == "A" and hit["side"] == "short"
    assert hit["actual"] == pytest.approx({"dd_high24": -0.2, "oi24": 0.3})


def test_a_failing_scan_is_swallowed_and_scores_still_commit(monkeypatch, caplog):
    plan = ScanPlan(uuid4(), [{**CONDITION, "enabled": True}], False)
    db = _JobDB(plan)

    async def prepare(_db):
        return plan

    async def boom(*_args):
        raise RuntimeError("scan broke")

    scored = []

    def score_loaded(rows, modes, models, hour):
        scored.append(hour)
        return [{"symbol": "A", "eligible": True}], _frame([])

    monkeypatch.setattr(consensus_scan, "prepare", prepare)
    monkeypatch.setattr(consensus_scan, "scan", boom)
    monkeypatch.setattr(live, "_score_loaded", score_loaded)
    monkeypatch.setattr(live, "_columns", lambda records: (1,))
    now = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
    with caplog.at_level(logging.ERROR, logger="backend.opportunities.live"):
        result = asyncio.run(live.run(db, now=now))
    assert result["skipped"] is False and result["scan"] is None
    assert scored == [HOUR]
    assert any(call[0] == INSERT_SQL for call in db.calls)
    assert any(r.getMessage() == "consensus_scan failed" for r in caplog.records)
    assert db.depth == 0


def test_the_scan_runs_without_a_model_and_seeding_extends_the_load(monkeypatch):
    plan = ScanPlan(uuid4(), [{**CONDITION, "enabled": True}], True)
    db = _JobDB(plan)

    async def fetch(sql, *args):
        db.calls.append((sql, args, db.depth))
        if sql == live.MODELS_SQL:
            return []
        if sql in (
            live.MODES_QUERY,
            PENDING_SQL,
            PENDING_SIGNALS_SQL,
            HOURLY_SQL,
            live.PENDING_TRADES_SQL,
        ):
            return []
        raise AssertionError(sql)

    db.fetch = fetch
    seen = []

    async def prepare(_db):
        return plan

    async def scanned(_db, got, frame, hour):
        seen.append((got, hour, db.depth))
        return {"hits": 0, "new": 0, "seeded": True}

    monkeypatch.setattr(consensus_scan, "prepare", prepare)
    monkeypatch.setattr(consensus_scan, "scan", scanned)
    now = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
    result = asyncio.run(live.run(db, now=now))
    assert result["skipped"] is False and result["models"] == []
    assert seen == [(plan, HOUR, 1)]
    loads = [call[1] for call in db.calls if call[0] == HOURLY_SQL and call[1]]
    assert loads[0][0] == HOUR - live.HISTORY - timedelta(hours=24)


def _rows(start, count, symbol, close):
    return [
        {
            "hour": start + timedelta(hours=n),
            "symbol": symbol,
            "close": close,
            "high": close * 1.3 if n == 3 else close,
            "low": close,
            **{
                key: 1.0
                for key in (
                    "volume_usd",
                    "trade_volume_usd",
                    "delta_usd",
                    "oi_usd",
                    "funding_avg",
                    "basis_avg",
                    "obi_10bps_avg",
                    "long_liq_usd",
                    "short_liq_usd",
                    "account_ls_last",
                    "top_account_ls_last",
                )
            },
        }
        for n in range(count)
    ]


def test_outcomes_fill_signals_in_the_same_pass():
    ready = datetime(2026, 12, 5, 12, tzinfo=UTC)

    class DB:
        def __init__(self):
            self.executed = []

        async def fetch(self, sql, *args):
            if sql == PENDING_SQL:
                return []
            if sql == PENDING_SIGNALS_SQL:
                return [{"hour": ready, "symbol": "SOL-USDT-SWAP"}]
            if sql == HOURLY_SQL:
                return _rows(ready, 26, "SOL-USDT-SWAP", 100.0)
            raise AssertionError(sql)

        async def execute(self, sql, *args):
            self.executed.append((sql, args))

    db = DB()
    now = datetime(2026, 12, 6, 13, tzinfo=UTC)
    predictions, signals, cpu = asyncio.run(fill_outcomes(db, now))
    assert (predictions, signals) == (0, 1) and cpu >= 0
    assert [sql for sql, _args in db.executed] == [SIGNAL_OUTCOME_SQL]
    hours, symbols, max_up, max_down, up20, down20 = db.executed[0][1]
    assert hours == [ready] and symbols == ["SOL-USDT-SWAP"]
    assert max_up == pytest.approx([0.3]) and max_down == pytest.approx([0.0])
    assert up20 == [True] and down20 == [False]
    assert "outcome_at IS NULL" in SIGNAL_OUTCOME_SQL
    assert OUTCOME_SQL not in [sql for sql, _args in db.executed]

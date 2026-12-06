"""HTTP contract for the opportunity-model backtest and live routes.

Jsonb is text, the same shape asyncpg returns when no codec is registered.
Query days arrive as strings.
"""

import json
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import RedisError

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.config.settings import Settings
from backend.opportunities.backtest import BANDS
from backend.opportunities.report import (
    BAND_NAMES,
    BANDS_SQL,
    MODELS_SQL,
    RECALL_SQL,
    present_model,
    window_start,
)

UTC = timezone.utc
WHEN = datetime(2026, 12, 6, 6, tzinfo=UTC)


def _clear_inprogress():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


class FakeRedis:
    def __init__(self):
        self.store = {}
        self.gets = 0
        self.sets = 0

    async def get(self, key):
        self.gets += 1
        return self.store.get(key)

    async def set(self, key, value, ex=None):
        self.sets += 1
        self.store[key] = value
        self.ttl = ex


class BoomRedis:
    async def get(self, key):
        raise RedisError("down")

    async def set(self, key, value, ex=None):
        raise RedisError("down")


class FakeDB:
    def __init__(self, models=None):
        self.models = models or []
        self.coverage = []
        self.bands = []
        self.precision = []
        self.daily = []
        self.recall = []
        self.log = []

    def transaction(self, **kwargs):
        self.log.append(("BEGIN", kwargs))
        return self._Txn()

    class _Txn:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def execute(self, sql, *args):
        self.log.append((sql, args))
        return "OK"

    async def fetch(self, sql, *args):
        self.log.append((sql, args))
        if "calibration" in sql:
            return self.models
        if "scored_hours" in sql:
            return self.coverage
        if "GROUPING SETS" in sql:
            return self.bands
        if "top1_rate" in sql:
            return self.precision
        if "labelled_rows" in sql:
            return self.daily
        if "mover_events" in sql:
            return self.recall
        if "opportunity_models" in sql:
            return self.models
        return []


def _client(db, redis, *, anonymous=False):
    _clear_inprogress()
    limiter.reset()
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    if not anonymous:
        app.dependency_overrides[current_user] = lambda: {"sub": "operator"}

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_redis] = lambda: redis
    return TestClient(app), db


def _model(**changes):
    row = {
        "version": "up-v1-202612060600",
        "kind": "up",
        "label": "up_first",
        "trained_from": WHEN,
        "trained_until": WHEN,
        "created_at": WHEN,
        "calibration": "{}",
        "metrics": "{}",
    }
    row.update(changes)
    return row


def test_band_names_and_recall_window_follow_the_backtest_edges():
    assert BAND_NAMES == tuple(name for name, _low, _high in BANDS)
    for name in BAND_NAMES:
        assert name in BANDS_SQL
    assert "interval '24 hours'" in RECALL_SQL
    assert "interval '1 hour'" in RECALL_SQL
    assert "p.rank <= 10" in RECALL_SQL
    assert "ORDER BY kind, created_at DESC" in MODELS_SQL
    assert "WHERE active" in MODELS_SQL


def test_window_start_is_the_utc_hour_of_now_minus_days():
    now = datetime(2026, 12, 6, 13, 30, tzinfo=UTC)
    assert window_start(now, 7) == datetime(2026, 11, 29, 13, tzinfo=UTC)
    rolled = datetime(2026, 12, 6, 0, 5, tzinfo=timezone(timedelta(hours=8)))
    assert window_start(rolled, 14) == datetime(2026, 11, 21, 16, tzinfo=UTC)
    with pytest.raises(ValueError):
        window_start(datetime(2026, 12, 6, 13, 30), 7)


def test_present_model_turns_garbage_json_into_nulls():
    view = present_model(
        _model(calibration="not-json", metrics='{"folds":[null,{"auc":"nope"}]}')
    )
    assert view.backtest.auc is None
    assert view.backtest.fold_auc[0].auc is None
    assert view.backtest.fold_auc[0].test is None
    assert view.backtest.precision.top1.rate is None
    assert all(band.count is None for band in view.backtest.bands)
    assert view.backtest.mover_recall.events is None
    assert view.backtest.symbols_per_day is None


def test_models_require_a_user():
    client, _db = _client(FakeDB(), FakeRedis(), anonymous=True)
    response = client.get("/api/opportunity-model/models")
    assert response.status_code == 401
    live = client.get("/api/opportunity-model/live?days=7")
    assert live.status_code == 401


def test_models_decode_jsonb_text_and_fill_missing_keys_with_null():
    calibration = {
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
        "base": {
            "count": 9,
            "up20": 0.1,
            "down20": None,
            "up_first": 0.05,
        },
    }
    metrics = {
        "auc": 0.774,
        "folds": [
            {
                "start": "2026-11-01T00:00:00+00:00",
                "end": "2026-11-08T00:00:00+00:00",
                "auc": 0.71,
                "test": 12,
                "train": 99,
            },
            {"auc": None},
        ],
        "precision": {
            "1": {"rate": 0.4, "base": 0.1, "count": 8},
            "3": {"rate": None, "base": 0.1, "count": 0},
        },
        "mover_recall": {
            "events": 2,
            "hits": 1,
            "share": 0.5,
            "median_lead_hours": 6.5,
        },
        "distinct_symbols_per_day": 3.5,
    }
    db = FakeDB(
        [
            _model(
                calibration=json.dumps(calibration),
                metrics=json.dumps(metrics),
            ),
            _model(
                version="move-v1-202612060600",
                kind="move",
                label="up20_or_down20",
                calibration="not-json",
                metrics="{}",
            ),
        ]
    )
    client, db = _client(db, FakeRedis())
    response = client.get("/api/opportunity-model/models")
    assert response.status_code == 200, response.text
    body = response.json()
    assert [row["version"] for row in body] == [
        "up-v1-202612060600",
        "move-v1-202612060600",
    ]
    up = body[0]["backtest"]
    assert up["auc"] == pytest.approx(0.774)
    assert up["fold_auc"][0]["test"] == 12
    assert up["fold_auc"][0]["auc"] == pytest.approx(0.71)
    assert up["fold_auc"][1]["start"] is None
    assert up["fold_auc"][1]["auc"] is None
    assert up["precision"]["top1"] == {
        "rate": 0.4,
        "base": 0.1,
        "count": 8,
        "hours": None,
    }
    assert up["precision"]["top10"]["rate"] is None
    assert up["precision"]["top10"]["count"] is None
    assert up["bands"][0]["band"] == "1-3"
    assert up["bands"][0]["up_first"] == pytest.approx(0.125)
    assert up["bands"][0]["either20"] is None
    assert up["bands"][1]["band"] == "4-10"
    assert up["bands"][1]["count"] is None
    assert up["base"]["count"] == 9
    assert up["base"]["down20"] is None
    assert up["base"]["median_max_up"] is None
    assert up["mover_recall"]["median_lead_hours"] == pytest.approx(6.5)
    assert up["symbols_per_day"] == pytest.approx(3.5)
    move = body[1]["backtest"]
    assert move["auc"] is None
    assert move["fold_auc"] == []
    assert move["mover_recall"]["events"] is None
    assert move["symbols_per_day"] is None
    assert any("statement_timeout" in sql for sql, _args in db.log)


def test_empty_tables_return_empty_lists():
    client, db = _client(FakeDB(), FakeRedis())
    models = client.get("/api/opportunity-model/models")
    assert models.status_code == 200
    assert models.json() == []
    live = client.get("/api/opportunity-model/live")
    assert live.status_code == 200, live.text
    assert live.json()["days"] == 7
    assert live.json()["models"] == []
    assert db.log


def test_days_query_accepts_the_string_form_and_rejects_the_rest():
    db = FakeDB([_model()])
    client, db = _client(db, FakeRedis())
    ok = client.get("/api/opportunity-model/live?days=7")
    assert ok.status_code == 200, ok.text
    body = ok.json()
    assert body["days"] == 7
    assert body["models"][0]["version"] == "up-v1-202612060600"
    assert body["models"][0]["scored_hours"] == 0
    assert body["models"][0]["last_scored_hour"] is None
    assert body["models"][0]["labelled_hours"] == 0
    assert body["models"][0]["pending_rows"] == 0
    assert [band["band"] for band in body["models"][0]["bands"]] == list(BAND_NAMES)
    assert body["models"][0]["bands"][0]["count"] == 0
    assert body["models"][0]["base"]["count"] == 0
    assert body["models"][0]["precision"]["top1"]["hours"] == 0
    assert body["models"][0]["precision"]["top1"]["rate"] is None
    assert body["models"][0]["daily"] == []
    assert body["models"][0]["mover_recall"]["events"] == 0
    assert body["models"][0]["mover_recall"]["share"] is None
    bounded = next(args for sql, args in db.log if "scored_hours" in sql)
    start, as_of = bounded
    assert start.minute == start.second == start.microsecond == 0
    assert timedelta(days=7) <= as_of - start < timedelta(days=7, hours=1)
    assert start == window_start(as_of, 7)

    for days in ("14", "30", " 14 "):
        response = client.get("/api/opportunity-model/live", params={"days": days})
        assert response.status_code == 200, response.text
        assert response.json()["days"] == int(days)

    before = len(db.log)
    for days in ("5", "abc", "7.5", ""):
        rejected = client.get("/api/opportunity-model/live", params={"days": days})
        assert rejected.status_code == 422, rejected.text
        assert rejected.json()["error"]["message"] == "天数只接受 7、14 或 30。"
    assert len(db.log) == before


def test_live_response_is_cached_for_sixty_seconds_per_days():
    db = FakeDB([_model()])
    redis = FakeRedis()
    client, db = _client(db, redis)
    first = client.get("/api/opportunity-model/live?days=7")
    assert first.status_code == 200
    logged = len(db.log)
    second = client.get("/api/opportunity-model/live?days=7")
    assert second.status_code == 200
    assert second.json() == first.json()
    assert len(db.log) == logged
    assert redis.gets == 2
    assert redis.sets == 1
    assert redis.ttl == 60
    other = client.get("/api/opportunity-model/live?days=14")
    assert other.status_code == 200
    assert len(db.log) > logged


def test_a_redis_outage_still_returns_the_live_window():
    client, _db = _client(FakeDB([_model()]), BoomRedis())
    response = client.get("/api/opportunity-model/live?days=7")
    assert response.status_code == 200, response.text
    assert response.json()["models"][0]["scored_hours"] == 0


def test_invalid_cache_json_is_a_miss():
    redis = FakeRedis()
    redis.store["api:opportunity-model:live:v1:7"] = "{not-json"
    client, _db = _client(FakeDB([_model()]), redis)
    response = client.get("/api/opportunity-model/live?days=7")
    assert response.status_code == 200, response.text
    assert response.json()["models"][0]["labelled_hours"] == 0
    assert redis.sets == 1

"""HTTP contract for the opportunity ranking, symbol, and lookback routes.

Jsonb contributions arrive as text. Query kind, hour, and limit arrive as
strings and are rejected with 422 when they are not the documented values.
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
from backend.api.routes.opportunity_model import (
    HOUR_MESSAGE,
    KIND_MESSAGE,
    LIMIT_MESSAGE,
    MISSING_SYMBOL,
)
from backend.config.settings import Settings
from backend.opportunities.ranking import (
    BARS_SQL,
    LOOKBACK_MOVERS_SQL,
    LOOKBACK_ROWS_SQL,
    NAV_SQL,
    ROWS_SQL,
    SYMBOL_MOVERS_SQL,
    cache_ttl,
    next_score_at,
    present_contributions,
)

UTC = timezone.utc
HOUR = datetime(2026, 12, 7, 14, tzinfo=UTC)
SOL = "SOL-USDT-SWAP"


def _clear_inprogress():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


class FakeRedis:
    def __init__(self):
        self.store = {}
        self.sets = []

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, ex=None):
        self.store[key] = value
        self.sets.append((key, ex))


class BoomRedis:
    async def get(self, key):
        raise RedisError("down")

    async def set(self, key, value, ex=None):
        raise RedisError("down")


class _Txn:
    async def __aenter__(self):
        return None

    async def __aexit__(self, exc_type, exc, tb):
        return False


class RankingDB:
    def __init__(self):
        self.models = {}
        self.latest = HOUR
        self.nav = {"prev_hour": None, "next_hour": None}
        self.ranked = 1
        self.moving = [{"symbol": "HOT-USDT-SWAP"}]
        self.rows = []
        self.symbol = None
        self.bars = []
        self.symbol_movers = []
        self.lookback_rows = []
        self.lookback_movers = []
        self.log = []

    def transaction(self, **kwargs):
        self.log.append(("BEGIN", kwargs))
        return _Txn()

    async def execute(self, sql, *args):
        self.log.append((sql, args))

    async def fetchrow(self, sql, *args):
        self.log.append((sql, args))
        if "Active opportunity model" in sql:
            return self.models.get(args[0])
        if "Latest scored hour" in sql:
            return {"hour": self.latest}
        if "Previous and next scored hour" in sql:
            return self.nav
        if "Ranked row count" in sql:
            return {"ranked": self.ranked}
        if "One symbol at one hour" in sql:
            return self.symbol
        raise AssertionError(sql)

    async def fetch(self, sql, *args):
        self.log.append((sql, args))
        if "Ranked hour rows" in sql:
            return self.rows
        if "Already-moving symbols" in sql:
            return self.moving
        if "Symbol bars" in sql:
            _, hour, future_hours = args
            end = hour + timedelta(hours=future_hours)
            return [bar for bar in self.bars if bar["hour"] <= end]
        if "Lookback mover lead" in sql:
            return self.lookback_movers
        if "Lookback top 10" in sql:
            return self.lookback_rows
        if "Symbol mover events" in sql:
            return self.symbol_movers
        raise AssertionError(sql)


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
    return TestClient(app)


def _model(kind="up", version="up-v1"):
    return {
        "version": version,
        "kind": kind,
        "trained_from": HOUR,
        "trained_until": HOUR,
        "calibration": json.dumps(
            {
                "bands": [
                    {
                        "band": "1-3",
                        "count": 4,
                        "up20": 0.176,
                        "down20": 0.134,
                        "up_first": 0.145,
                    }
                ],
                "base": {"count": 20, "up20": 0.04, "down20": 0.03, "up_first": 0.021},
            }
        ),
        "metrics": json.dumps(
            {
                "folds": [
                    {
                        "start": "2026-02-01T00:00:00+00:00",
                        "end": "2026-11-01T00:00:00+00:00",
                    }
                ]
            }
        ),
    }


def _row():
    return {
        "rank": 1,
        "symbol": SOL,
        "score": 0.2,
        "contributions": json.dumps(
            [{"feature": "r24", "rank": 0.9, "weight_times_value": 0.1}]
        ),
        "other_rank": 4,
        "r24": 0.195,
        "range24": 0.46,
        "closes": [None] * 23 + [1.5],
        "rank_hist": [None] * 23 + [1],
        "mover_id": 7,
        "mover_opened_at": HOUR,
        "mover_status": "rising",
    }


def test_next_score_and_cache_ttl_follow_the_clock():
    assert next_score_at(datetime(2026, 12, 7, 13, 13, 29, tzinfo=UTC)) == datetime(
        2026, 12, 7, 13, 13, 30, tzinfo=UTC
    )
    assert next_score_at(datetime(2026, 12, 7, 13, 13, 30, tzinfo=UTC)) == datetime(
        2026, 12, 7, 14, 13, 30, tzinfo=UTC
    )
    assert next_score_at(datetime(2026, 12, 7, 13, 29, 59, tzinfo=UTC)) == datetime(
        2026, 12, 7, 14, 13, 30, tzinfo=UTC
    )
    assert next_score_at(datetime(2026, 12, 7, 13, 30, tzinfo=UTC)) == datetime(
        2026, 12, 7, 14, 13, 30, tzinfo=UTC
    )
    shifted = datetime(2026, 12, 7, 21, 30, tzinfo=timezone(timedelta(hours=8)))
    assert next_score_at(shifted) == datetime(2026, 12, 7, 14, 13, 30, tzinfo=UTC)
    assert cache_ttl(HOUR, HOUR) == 60
    assert cache_ttl(HOUR - timedelta(hours=1), HOUR) == 3600
    assert cache_ttl(None, HOUR) == 60
    assert cache_ttl(HOUR, None) == 60


def test_old_contribution_text_gets_a_null_value():
    missing = present_contributions(
        '[{"feature":"r24","rank":0.2,"weight_times_value":0.1}]'
    )
    present = present_contributions(
        '[{"feature":"|r24|","rank":0.2,"weight_times_value":-0.1,"value":0.516}]'
    )
    assert missing[0].value is None
    assert present[0].value == pytest.approx(0.516)
    assert present[0].feature == "|r24|"


def test_nav_looks_up_the_neighbouring_hours():
    assert "SELECT DISTINCT" not in NAV_SQL
    assert "max(hour) FROM opportunity_predictions" in NAV_SQL
    assert "min(hour) FROM opportunity_predictions" in NAV_SQL
    assert "hour < $2" in NAV_SQL
    assert "hour > $2" in NAV_SQL
    assert "-- Previous and next scored hour" in NAV_SQL


def test_windows_are_the_ones_the_page_describes():
    assert "interval '23 hours'" in ROWS_SQL
    assert "interval '24 hours'" in ROWS_SQL
    assert "f.hour > $2::timestamptz - interval '24 hours'" in ROWS_SQL
    assert "AND f.hour <= $2::timestamptz" in ROWS_SQL
    assert "interval '7 days'" in ROWS_SQL
    assert "+ interval '1 hour'" in ROWS_SQL
    assert "interval '47 hours'" in BARS_SQL
    assert "interval '24 hours'" in SYMBOL_MOVERS_SQL
    assert "interval '7 days'" in SYMBOL_MOVERS_SQL
    assert "p.rank <= 10" in LOOKBACK_ROWS_SQL
    assert "interval '24 hours'" in LOOKBACK_MOVERS_SQL
    assert "interval '1 hour'" in LOOKBACK_MOVERS_SQL
    assert "NULLS LAST" in LOOKBACK_MOVERS_SQL


def test_ranking_routes_require_a_user():
    client = _client(RankingDB(), FakeRedis(), anonymous=True)
    for path in (
        "/api/opportunity-model/ranking?kind=up",
        f"/api/opportunity-model/symbols/{SOL}?kind=up",
        "/api/opportunity-model/lookback?kind=up",
    ):
        response = client.get(path)
        assert response.status_code == 401


def test_kind_hour_and_limit_reject_bad_strings():
    client = _client(RankingDB(), FakeRedis())
    bad_kind = client.get("/api/opportunity-model/ranking?kind=UP")
    assert bad_kind.status_code == 422
    assert bad_kind.json()["error"]["message"] == KIND_MESSAGE
    bad_hour = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": "2026-12-07T14:30:00+00:00"},
    )
    assert bad_hour.status_code == 422
    assert bad_hour.json()["error"]["message"] == HOUR_MESSAGE
    naive = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "move", "hour": "2026-12-07T14:00:00"},
    )
    assert naive.status_code == 422
    for limit in ("31", "ALL", "", "30.0"):
        rejected = client.get(
            "/api/opportunity-model/ranking", params={"kind": "up", "limit": limit}
        )
        assert rejected.status_code == 422
        assert rejected.json()["error"]["message"] == LIMIT_MESSAGE


def test_empty_tables_have_no_model_and_no_rows():
    client = _client(RankingDB(), FakeRedis())
    body = client.get("/api/opportunity-model/ranking?kind=up").json()
    assert body["model"] is None
    assert body["hour"] is None
    assert body["rows"] == []
    assert body["ranked"] == 0
    assert body["already_moving"] == []
    assert body["bands"] == []
    assert body["base"] is None
    assert body["next_score_at"]
    lookback = client.get("/api/opportunity-model/lookback?kind=move").json()
    assert lookback["rows"] == []
    assert lookback["movers"] == []
    assert lookback["counts"] == {
        "total": 0,
        "best_le_10": 0,
        "best_11_30": 0,
        "worse_or_never": 0,
    }


def test_latest_hour_default_prev_next_and_old_contributions():
    db = RankingDB()
    db.models = {"up": _model(), "move": _model("move", "move-v1")}
    db.rows = [_row()]
    db.nav = {"prev_hour": None, "next_hour": None}
    client = _client(db, FakeRedis())
    response = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": "2026-12-07T14:00:00Z", "limit": "30"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["hour"].startswith("2026-12-07T14:00:00")
    assert body["prev_hour"] is None
    assert body["next_hour"] is None
    assert body["model"]["version"] == "up-v1"
    assert body["model"]["fold_start"].startswith("2026-02-01")
    assert body["ranked"] == 1
    assert body["already_moving"] == ["HOT-USDT-SWAP"]
    assert body["bands"][0]["band"] == "1-3"
    assert body["bands"][0]["up_first"] == pytest.approx(0.145)
    assert body["base"]["up_first"] == pytest.approx(0.021)
    row = body["rows"][0]
    assert row["symbol"] == SOL
    assert row["other_rank"] == 4
    assert row["contributions"][0]["value"] is None
    assert row["contributions"][0]["feature"] == "r24"
    assert row["mover"]["status"] == "rising"
    assert len(row["closes"]) == 24
    assert len(row["rank_hist"]) == 24
    omitted = client.get("/api/opportunity-model/ranking?kind=up&limit=all")
    assert omitted.status_code == 200, omitted.text
    row_calls = [args for sql, args in db.log if "Ranked hour rows" in sql]
    assert row_calls[0][1] == HOUR
    assert row_calls[0][3] == 30
    assert row_calls[1][3] is None


def test_past_hour_is_cached_longer_than_the_latest_hour():
    db = RankingDB()
    db.models = {"up": _model()}
    db.rows = [_row()]
    db.latest = HOUR
    redis = FakeRedis()
    client = _client(db, redis)
    past = HOUR - timedelta(hours=2)
    first = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": past.isoformat(), "limit": "30"},
    )
    assert first.status_code == 200, first.text
    assert redis.sets[-1][1] == 3600
    fetches = len([sql for sql, _args in db.log if "Ranked hour rows" in sql])
    second = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": past.isoformat(), "limit": "30"},
    )
    assert second.status_code == 200
    assert second.json()["rows"][0]["symbol"] == SOL
    assert len([sql for sql, _args in db.log if "Ranked hour rows" in sql]) == fetches
    latest = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": HOUR.isoformat(), "limit": "30"},
    )
    assert latest.status_code == 200
    assert redis.sets[-1][1] == 60


def test_ranking_still_responds_when_redis_is_down():
    db = RankingDB()
    db.models = {"up": _model()}
    db.rows = [_row()]
    client = _client(db, BoomRedis())
    response = client.get(
        "/api/opportunity-model/ranking",
        params={"kind": "up", "hour": HOUR.isoformat()},
    )
    assert response.status_code == 200, response.text
    assert response.json()["rows"][0]["symbol"] == SOL


def test_unknown_symbol_is_404_and_a_bad_symbol_is_422():
    db = RankingDB()
    db.models = {"up": _model(), "move": _model("move", "move-v1")}
    client = _client(db, FakeRedis())
    missing = client.get(f"/api/opportunity-model/symbols/{SOL}?kind=up")
    assert missing.status_code == 404
    assert missing.json()["error"]["message"] == MISSING_SYMBOL
    invalid = client.get("/api/opportunity-model/symbols/btc?kind=up")
    assert invalid.status_code == 422
    db.symbol = {
        "rank": 1,
        "score": 0.2,
        "contributions": json.dumps(
            [
                {
                    "feature": "range24",
                    "rank": 0.1,
                    "weight_times_value": 0.2,
                    "value": 0.46,
                }
            ]
        ),
        "other_rank": None,
        "max_up": 0.3,
        "max_down": -0.1,
        "up20": True,
        "down20": False,
        "up_first": True,
        "filled_at": HOUR,
        "up_hist": [5] + [None] * 22 + [1],
        "move_hist": [None] * 23 + [4],
    }
    db.bars = [{"hour": HOUR, "close": 1.5, "high": 1.6, "low": 1.4}]
    db.symbol_movers = [{"id": 3, "opened_at": HOUR, "status": "ended"}]
    found = client.get(
        f"/api/opportunity-model/symbols/{SOL}",
        params={"kind": "up", "hour": "2026-12-07T22:00:00+08:00"},
    )
    assert found.status_code == 200, found.text
    body = found.json()
    assert body["hour"].startswith("2026-12-07T14:00:00")
    assert body["band"]["band"] == "1-3"
    assert body["outcome"]["filled_at"].startswith("2026-12-07T14:00:00")
    assert body["outcome"]["up_first"] is True
    assert body["rank_hist"]["up"][0] == 5
    assert body["rank_hist"]["move"][-1] == 4
    assert body["contributions"][0]["value"] == pytest.approx(0.46)
    assert body["bars"][0]["close"] == pytest.approx(1.5)
    assert body["movers"][0]["id"] == 3


@pytest.mark.parametrize(
    "param, expected",
    [(None, 24), ("24", 24), ("48", 48), ("25", None), ("bad", None)],
)
def test_symbol_detail_parses_future_hours_and_limits_bars(param, expected):
    db = RankingDB()
    db.models = {"up": _model()}
    db.symbol = {"rank": 1}
    db.bars = [
        {"hour": HOUR + timedelta(hours=offset), "close": 1.0}
        for offset in (0, 24, 25, 48, 49)
    ]
    params = {} if param is None else {"future_hours": param}
    response = _client(db, FakeRedis()).get(
        f"/api/opportunity-model/symbols/{SOL}", params=params
    )
    calls = [args for sql, args in db.log if sql == BARS_SQL]
    if expected is None:
        assert response.status_code == 422
        assert calls == []
    else:
        assert response.status_code == 200, response.text
        assert calls == [(SOL, HOUR, expected)]
        hours = [bar["hour"] for bar in response.json()["bars"]]
        assert len(hours) == (2 if expected == 24 else 4)
        assert hours[-1].startswith(
            (HOUR + timedelta(hours=expected)).strftime("%Y-%m-%dT%H:%M:%S")
        )


def test_lookback_defaults_to_latest_minus_24h_and_keeps_pending():
    db = RankingDB()
    db.models = {"up": _model()}
    db.latest = HOUR
    db.lookback_rows = [
        {
            "rank": 1,
            "symbol": SOL,
            "max_up": None,
            "max_down": None,
            "up20": None,
            "down20": None,
            "up_first": None,
            "change_24h": None,
            "hit": None,
            "pending": True,
        }
    ]
    client = _client(db, FakeRedis())
    response = client.get("/api/opportunity-model/lookback?kind=up")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["rows"][0]["pending"] is True
    assert body["rows"][0]["hit"] is None
    assert body["rows"][0]["max_up"] is None
    calls = [args for sql, args in db.log if "Lookback top 10" in sql]
    assert calls[0][1] == HOUR - timedelta(hours=24)
    assert calls[0][2] == "up"


def test_top_warnings_auth_and_live_cache(monkeypatch):
    from unittest.mock import AsyncMock

    from backend.api.routes import opportunity_model
    from backend.opportunities.top_warning_read import Run, TopWarnings

    path = "/api/opportunity-model/top-warnings"
    payload = TopWarnings(
        bar_open=None,
        bar_close=None,
        run=Run(status="waiting", finished_at=None, next_at=HOUR),
        lit=[],
        watch=[],
        history=[],
    )
    read = AsyncMock(return_value=payload)
    monkeypatch.setattr(opportunity_model, "read_top_warnings", read)
    redis = FakeRedis()
    assert _client(RankingDB(), redis, anonymous=True).get(path).status_code == 401
    read.assert_not_awaited()

    client = _client(RankingDB(), redis)
    for _ in range(2):
        response = client.get(path)
        assert response.status_code == 200
        assert response.json() == payload.model_dump(mode="json")
    read.assert_awaited_once()
    assert redis.sets == [("api:opportunity-model:top-warnings:v3", 30)]


def test_top_watch_http_contract_and_cache():
    class DB:
        reads = 0

        async def fetch(self, sql, start, now):
            self.reads += 1
            assert "ORDER BY signal_at DESC" in sql
            assert now - start == timedelta(days=30)
            return [
                dict(
                    id=1,
                    symbol=SOL,
                    signal_at=now - timedelta(days=1),
                    price=120,
                    climax_at=now - timedelta(days=1, minutes=5),
                    rise=1.2,
                    vol_x=30,
                    sl60=120,
                    ll60=20,
                    buy5=5,
                    sell5=10,
                    obi5=-0.2,
                    long5=10,
                    short5=5,
                    high_since_start=125,
                    resolved_at=now,
                    result="win",
                    ret_24h=-0.1,
                    max_up=0.02,
                    max_down=-0.12,
                ),
            ]

    db, redis = DB(), FakeRedis()
    client = _client(db, redis)
    url = "/api/opportunity-model/top-watch"
    response = client.get(url)
    assert response.status_code == 200
    body = response.json()
    assert body["signals"][0]["symbol"] == SOL
    assert body["tally"] == {
        "n": 1,
        "resolved": 1,
        "win": 1,
        "lose": 0,
        "neither": 0,
        "mean_short_return_24h": 0.1,
    }
    assert redis.sets == [("api:opportunity-model:top-watch:v1", 60)]
    assert client.get(url).json() == body
    assert db.reads == 1

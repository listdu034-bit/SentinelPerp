"""Slow-request log, untouched sockets, and pipeline status counters."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from pydantic import ValidationError

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.api.observe import METRICS
from backend.config.settings import Settings

FIELDS = {
    "event",
    "method",
    "path",
    "status",
    "duration_seconds",
    "query",
    "pool_size",
    "pool_idle",
}


@pytest.fixture(autouse=True)
def clean_inprogress_metric():
    """Instrumentator uses a process-global in-progress Gauge."""
    yield
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def _events(monkeypatch):
    seen = []

    def info(event, **fields):
        seen.append({"event": event, **fields})

    monkeypatch.setattr("backend.api.observe.log.info", info)
    return seen


def _app():
    limiter.reset()
    METRICS.reset()
    app = create_app(Settings(_env_file=None, api_slow_request_seconds=0.4))

    @app.get("/slow/{name}")
    async def slow(name: str):
        await asyncio.sleep(0.7)
        return {"name": name}

    @app.get("/fast")
    async def fast():
        return {"ok": True}

    app.state.database = SimpleNamespace(
        pool=SimpleNamespace(get_size=lambda: 7, get_idle_size=lambda: 3)
    )
    redis = SimpleNamespace(
        get=AsyncMock(return_value=None),
        set=AsyncMock(),
        pttl=AsyncMock(return_value=-2),
    )

    async def database():
        yield SimpleNamespace(
            fetchrow=AsyncMock(side_effect=TimeoutError),
            fetch=AsyncMock(side_effect=TimeoutError),
        )

    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_redis] = lambda: redis
    return app


def test_slow_request_threshold_must_be_positive():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, api_slow_request_seconds=0)


def test_slow_request_log_fields_fast_route_and_websocket(monkeypatch):
    events = _events(monkeypatch)
    app = _app()
    client = TestClient(app)
    query = "q=" + ("a" * 300)
    before = METRICS.requests_total
    with client.websocket_connect("/ws/market") as ws:
        ws.close()
    assert METRICS.requests_total == before
    assert events == []

    assert client.get("/fast").status_code == 200
    assert events == []

    response = client.get(
        "/slow/btc?" + query,
        headers={"Authorization": "Bearer secret-token"},
    )
    assert response.status_code == 200
    assert [event["event"] for event in events] == ["api_slow_request"]
    event = events[0]
    assert set(event) == FIELDS
    assert event["method"] == "GET"
    assert event["path"] == "/slow/{name}"
    assert event["status"] == 200
    assert event["duration_seconds"] >= 0.4
    assert event["query"] == query[:200]
    assert len(event["query"]) == 200
    assert "secret-token" not in str(event)
    assert event["pool_size"] == 7
    assert event["pool_idle"] == 3

    status = client.get("/api/v1/status/pipeline")
    assert status.status_code == 200, status.text
    assert [event["event"] for event in events] == ["api_slow_request"]
    api = status.json()["api"]
    logged = api["slow_requests"]
    assert api["requests_total"] == 2
    assert api["slow_total"] == 1
    assert len(logged) == 1
    assert logged[0]["method"] == "GET"
    assert logged[0]["path"] == "/slow/{name}"
    assert logged[0]["status"] == 200
    assert logged[0]["query"] == query[:200]
    assert logged[0]["pool_size"] == 7
    assert logged[0]["pool_idle"] == 3
    assert logged[0]["duration_seconds"] >= 0.4
    assert METRICS.requests_total == 3


def test_slow_history_keeps_the_last_20():
    METRICS.reset()
    for index in range(21):
        METRICS.record_request(
            {
                "method": "GET",
                "path": "/slow/{name}",
                "status": 200,
                "duration_seconds": index,
                "query": "",
                "pool_size": None,
                "pool_idle": None,
            },
            True,
        )
    assert METRICS.slow_total == 21
    assert [entry["duration_seconds"] for entry in METRICS.slow_requests] == list(
        range(1, 21)
    )

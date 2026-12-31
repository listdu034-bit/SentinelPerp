"""Smoke tests verifying app startup, kept routes (200), and removed routes (404)."""

from __future__ import annotations

from contextlib import asynccontextmanager

import httpx
import pytest
from fastapi.routing import APIRoute
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.main import app as module_app
from backend.api.main import create_app
from backend.config.settings import Settings


class _StubDB:
    @asynccontextmanager
    async def transaction(self, **kwargs):
        yield self

    async def execute(self, sql, *args, **kwargs):
        return None

    async def fetch(self, sql, *args, **kwargs):
        return []

    async def fetchrow(self, sql, *args, **kwargs):
        if "latest_final_minute" in sql:
            return {
                "latest_minute": None,
                "latest_final_minute": None,
                "provisional_rows": 0,
            }
        return None

    async def fetchval(self, sql, *args, **kwargs):
        return None


class _StubRedis:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str):
        return self.store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None):
        self.store[key] = value
        return True

    async def pttl(self, key: str):
        return 60_000 if key in self.store else -2

    async def delete(self, *keys: str):
        for key in keys:
            self.store.pop(key, None)
        return 0

    async def lrange(self, key: str, start: int, end: int):
        return []


def _clear_inprogress_collector() -> None:
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


@pytest.fixture
async def app_client(tmp_path):
    _clear_inprogress_collector()
    app = create_app(
        Settings(
            _env_file=None,
            m2_scheduler_enabled=False,
            ai_settings_dir=str(tmp_path),
        )
    )
    db = _StubDB()
    redis = _StubRedis()
    app.dependency_overrides[current_user] = lambda: {"username": "operator"}
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_redis] = lambda: redis
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            yield client, app
    finally:
        _clear_inprogress_collector()


def test_app_imports_and_registers_kept_routes_only():
    paths = {route.path for route in module_app.routes if isinstance(route, APIRoute)}
    for kept in (
        "/api/desk",
        "/api/desk/live/{symbol}",
        "/api/desk/chart/{symbol}",
        "/api/library/cycles",
        "/api/library/cycles/stats",
        "/api/library/cycles/open",
        "/api/library/cycles/{cycle_id}",
        "/api/v1/status/pipeline",
        "/api/exchanges",
        "/api/settings/ai-config/status",
        "/api/features/{symbol}",
        "/api/features/{symbol}/rolling",
    ):
        assert kept in paths
    assert "/api/library/cycles/rules" not in paths
    for removed_prefix in (
        "/api/picks/",
        "/api/analysis",
        "/api/cases",
        "/api/containers",
        "/api/opportunity-model/",
        "/api/settings/jev-config",
    ):
        assert not any(p.startswith(removed_prefix) for p in paths), removed_prefix


@pytest.mark.parametrize(
    "path",
    [
        "/api/picks/slots",
        "/api/analysis/rules",
        "/api/opportunity-model/phases/BTC-USDT-SWAP",
        "/api/settings/jev-config/status",
    ],
)
async def test_removed_old_rule_routes_return_404(app_client, path):
    client, _ = app_client
    resp = await client.get(path)
    assert resp.status_code == 404


async def test_removed_library_rules_route_no_longer_registered(app_client):
    client, _ = app_client
    resp = await client.get("/api/library/cycles/rules")
    assert resp.status_code == 422


async def test_kept_desk_status_account_and_settings_routes_answer_200(app_client):
    client, _ = app_client

    desk_resp = await client.get("/api/desk")
    assert desk_resp.status_code == 200
    desk_body = desk_resp.json()
    assert "header" in desk_body
    assert "stars" in desk_body
    assert "feed" not in desk_body
    assert "paper" not in desk_body
    assert "signals" not in desk_body

    pipe_resp = await client.get("/api/v1/status/pipeline")
    assert pipe_resp.status_code == 200
    assert "venue" in pipe_resp.json()

    exch_resp = await client.get("/api/exchanges")
    assert exch_resp.status_code == 200
    assert isinstance(exch_resp.json(), list)
    assert any(item["id"] == "okx" for item in exch_resp.json())

    settings_resp = await client.get("/api/settings/ai-config/status")
    assert settings_resp.status_code == 200
    assert settings_resp.json()["configured"] is False

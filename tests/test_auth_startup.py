"""Authentication initialized through the production application lifespan."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from fastapi.testclient import TestClient
from jose import jwt
from prometheus_client import REGISTRY

from backend.api import main
from backend.api.auth import AuthService
from backend.api.limiter import limiter
from backend.config.settings import Settings


def test_production_startup_initializes_auth_and_login(monkeypatch):
    settings = Settings(
        _env_file=None,
        api_auth_username="admin",
        api_auth_password="startup-test-password",
        api_jwt_secret="startup-test-signing-key-" * 4,
        m2_scheduler_enabled=False,
    )
    database = SimpleNamespace(connect=AsyncMock(), close=AsyncMock(), pool=Mock())
    redis = SimpleNamespace(set=AsyncMock())
    redis_client = SimpleNamespace(
        connect=AsyncMock(), close=AsyncMock(), connection=lambda: redis
    )
    discovery = SimpleNamespace(close=AsyncMock())
    runtime = SimpleNamespace(start=Mock(), close=AsyncMock())
    monkeypatch.setattr(main, "TimescaleClient", lambda _: database)
    monkeypatch.setattr(main, "RedisClient", lambda _: redis_client)
    monkeypatch.setattr(main, "InstrumentDiscovery", lambda *_: discovery)
    monkeypatch.setattr(main, "M2Runtime", lambda *_, **kwargs: runtime)

    async def publisher(_):
        await asyncio.Event().wait()

    monkeypatch.setattr(main.websocket, "market_publisher", publisher)
    limiter.reset()
    app = main.create_app(settings)
    try:
        with TestClient(app) as client:
            assert isinstance(app.state.auth, AuthService)
            assert app.state.database is database
            database.connect.assert_awaited_once()
            redis_client.connect.assert_awaited_once()
            response = client.post(
                "/auth/jwt/login",
                data={"username": "admin", "password": "startup-test-password"},
            )
            assert response.status_code == 200, response.text
            result = response.json()
            assert result["token_type"] == "bearer"
            assert response.headers["cache-control"] == "no-store"
            claims = jwt.get_unverified_claims(result["access_token"])
            assert claims["sub"] == "admin"
            redis.set.assert_awaited_once_with(
                f"auth:session:{claims['jti']}",
                "admin",
                ex=settings.api_jwt_ttl_seconds,
            )
        database.close.assert_awaited_once()
        redis_client.close.assert_awaited_once()
    finally:
        limiter.reset()
        collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
        if collector is not None:
            REGISTRY.unregister(collector)

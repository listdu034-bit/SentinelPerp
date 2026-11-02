"""Key lifecycle and restart behavior without storing real credentials."""

from unittest.mock import AsyncMock, patch

import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.analysis.service import FeatureExtractionService
from backend.api.auth import current_user
from backend.api.main import create_app
from backend.cases.service import EmbeddingService
from backend.config.key_store import KeyStore, load_openai_key
from backend.config.settings import Settings

KEY = "sk-" + "a" * 40


@pytest.fixture
def api(tmp_path):
    settings = Settings(
        _env_file=None,
        openai_key_file=str(tmp_path / "key.enc"),
        settings_encryption_key=Fernet.generate_key().decode(),
        openai_api_key="",
        m2_scheduler_enabled=False,
    )
    app = create_app(settings)
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    yield TestClient(app), app, settings
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def test_save_status_restart_delete(api):
    client, _, settings = api
    path = "/api/settings/openai-key"
    assert not client.get(path + "/status").json()["configured"]
    result = client.post(path, json={"key": KEY})
    assert result.status_code == 200
    assert KEY not in result.text
    assert result.json()["restart_required"]
    store = KeyStore(settings)
    assert KEY.encode() not in store.path.read_bytes()
    assert store.path.stat().st_mode & 0o777 == 0o600
    # New settings/process restores the encrypted override before AI construction.
    restarted = settings.model_copy(deep=True)
    load_openai_key(restarted)
    assert restarted.openai_api_key.get_secret_value() == KEY
    assert FeatureExtractionService(None, restarted).configured()
    assert EmbeddingService(restarted).configured()
    assert client.delete(path).status_code == 200
    load_openai_key(restarted)
    assert not FeatureExtractionService(None, restarted).configured()
    assert not client.get(path + "/status").json()["configured"]


@pytest.mark.parametrize(
    "key", ["", "abc", "sk-short", "sk-" + "a" * 20 + " ", "sk-" + "a" * 251]
)
def test_format_rejected_without_echo(api, key):
    result = api[0].post("/api/settings/openai-key", json={"key": key})
    assert result.status_code == 422
    assert '"input"' not in result.text


def test_auth_required(api):
    client, app, _ = api
    app.dependency_overrides.clear()
    for method, path in [
        ("get", "/status"),
        ("post", ""),
        ("delete", ""),
        ("post", "/test"),
    ]:
        assert (
            getattr(client, method)("/api/settings/openai-key" + path).status_code
            == 401
        )


def test_connection_uses_saved_key(api):
    client, _, _ = api
    client.post("/api/settings/openai-key", json={"key": KEY})
    provider = AsyncMock()
    provider.models.retrieve = AsyncMock()
    context = AsyncMock()
    context.__aenter__.return_value = provider
    with patch(
        "backend.api.routes.settings.AsyncOpenAI", return_value=context
    ) as factory:
        response = client.post("/api/settings/openai-key/test")
        assert response.json()["valid"]
        assert factory.call_args.kwargs["api_key"] == KEY
        provider.models.retrieve.assert_awaited_once()


def test_missing_encryption_key_fails_safely(api):
    from pydantic import SecretStr

    client, _, settings = api
    settings.settings_encryption_key = SecretStr("")
    response = client.post("/api/settings/openai-key", json={"key": KEY})
    assert response.status_code == 503
    assert KEY not in response.text


def test_wrong_master_key_fails_closed(api):
    from pydantic import SecretStr

    client, _, settings = api
    client.post("/api/settings/openai-key", json={"key": KEY})
    settings.settings_encryption_key = SecretStr(Fernet.generate_key().decode())
    assert client.get("/api/settings/openai-key/status").status_code == 503
    with pytest.raises(ValueError, match="无法解密"):
        load_openai_key(settings)


def test_failed_connection_does_not_leak_provider_error(api):
    from openai import OpenAIError

    client, _, _ = api
    provider = AsyncMock()
    provider.models.retrieve.side_effect = OpenAIError("invalid credential " + KEY)
    context = AsyncMock()
    context.__aenter__.return_value = provider
    with patch("backend.api.routes.settings.AsyncOpenAI", return_value=context):
        response = client.post("/api/settings/openai-key/test", json={"key": KEY})
        assert response.status_code == 400
        assert KEY not in response.text


def test_login_then_save_settings(api):
    from backend.api.dependencies import get_redis

    client, app, settings = api
    app.dependency_overrides.clear()
    sessions = {}
    redis = AsyncMock()

    async def put(name, value, **kwargs):
        sessions[name] = value

    async def get(name):
        return sessions.get(name)

    redis.set.side_effect = put
    redis.get.side_effect = get
    app.dependency_overrides[get_redis] = lambda: redis
    login = client.post(
        "/auth/jwt/login",
        data={
            "username": settings.api_auth_username,
            "password": settings.api_auth_password.get_secret_value(),
        },
    )
    assert login.status_code == 200
    headers = {"Authorization": "Bearer " + login.json()["access_token"]}
    saved = client.post("/api/settings/openai-key", json={"key": KEY}, headers=headers)
    assert saved.status_code == 200
    assert saved.json()["configured"]
    assert client.get("/api/settings/openai-key/status", headers=headers).json()[
        "configured"
    ]

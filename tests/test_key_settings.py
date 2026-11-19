"""AI settings tests use temporary storage and mock provider transports only."""

import json
from unittest.mock import patch

import httpx
import pytest
from fastapi import FastAPI
from pydantic import ValidationError

from backend.api.auth import current_user
from backend.api.routes.settings import router
from backend.config.key_store import DEFAULT_URLS, MODELS, AIConfig, KeyStore
from backend.config.settings import Settings


def config(provider="openai", **kwargs):
    return AIConfig(
        provider=provider, api_key="sk-test-secret-key", model="custom-model", **kwargs
    )


@pytest.fixture
async def client(tmp_path):
    app = FastAPI()
    app.state.settings = Settings(_env_file=None, ai_settings_dir=str(tmp_path))
    app.include_router(router, prefix="/api")

    async def authenticated_user():
        return {"sub": "admin"}

    app.dependency_overrides[current_user] = authenticated_user
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client


@pytest.mark.parametrize("provider", ["openai", "claude", "deepseek"])
def test_encrypted_roundtrip(tmp_path, provider):
    store = KeyStore(tmp_path)
    value = config(provider, base_url="https://gateway.example/api/")
    store.save(value)
    assert store.load() == value
    assert b"sk-test" not in store.path.read_bytes()
    assert b"custom-model" not in store.path.read_bytes()
    assert store.path.stat().st_mode & 0o777 == 0o600
    payload = json.loads(store._cipher().decrypt(store.path.read_bytes()))
    assert payload["provider"] == provider
    assert payload["base_url"] == "https://gateway.example/api"


def test_migration_and_delete(tmp_path):
    store = KeyStore(tmp_path)
    store.legacy_path.write_bytes(store._cipher().encrypt(b"sk-legacy-secret"))
    assert store.load().api_key.get_secret_value() == "sk-legacy-secret"
    assert not store.legacy_path.exists()
    store.delete()
    settings = Settings(
        _env_file=None, ai_settings_dir=str(tmp_path), openai_api_key="sk-env-secret"
    )
    assert settings.ai_config() is None
    store.save(config("claude"))
    assert settings.ai_config().provider == "claude"


@pytest.mark.parametrize(
    "url",
    [
        "ftp://example.com",
        "https://user:pass@example.com",
        "https://example.com?key=secret",
        "https://example.com#frag",
        "https://example.com:bad",
        "https://bad host.example",
    ],
)
def test_invalid_url(url):
    with pytest.raises(ValidationError):
        config(base_url=url)


@pytest.mark.parametrize(
    "key", ["", "short", "sk-secret\nkey", "sk secret-key", "sk-密钥-12345678"]
)
def test_invalid_key(key):
    with pytest.raises(ValidationError):
        AIConfig(api_key=key, model="gpt-4o")


async def test_save_status_switch_delete(client):
    root = "/api/settings/ai-config"
    assert not (await client.get(root + "/status")).json()["configured"]
    for provider in ("openai", "claude", "deepseek", "openai"):
        data = {"provider": provider, "api_key": "sk-secret-value", "model": "custom"}
        assert (await client.post(root, json=data)).status_code == 200
        response = await client.get(root + "/status")
        status = response.json()
        assert status["provider"] == provider
        assert status["base_url"] == DEFAULT_URLS[provider]
        assert status["model"] == "custom"
        assert status["embeddings_enabled"] == (provider == "openai")
        assert "sk-secret-value" not in response.text
        assert status["masked_api_key"].endswith("alue")
        assert response.headers["cache-control"] == "no-store"
    assert (await client.delete(root)).status_code == 204
    assert not (await client.get(root + "/status")).json()["configured"]


def transport_client(handler):
    original = httpx.AsyncClient
    return patch(
        "backend.api.routes.settings.httpx.AsyncClient",
        side_effect=lambda **kwargs: original(
            transport=httpx.MockTransport(handler), **kwargs
        ),
    )


async def test_models_api_and_fallback(client):
    root = "/api/settings/ai-config"
    body = {
        "provider": "openai",
        "api_key": "sk-test-secret-key",
        "base_url": "https://custom.example/v1",
        "model": "custom",
    }
    await client.post(root, json=body)

    def handler(request):
        assert str(request.url) == "https://custom.example/v1/models"
        assert request.headers["authorization"] == "Bearer sk-test-secret-key"
        return httpx.Response(
            200, json={"data": [{"id": "z-model"}, {"id": "a-model"}]}
        )

    with transport_client(handler):
        assert (await client.get(root + "/models")).json()["models"] == [
            "a-model",
            "z-model",
        ]
        assert (await client.post(root + "/models", json=body)).json()[
            "source"
        ] == "api"
    with transport_client(lambda request: httpx.Response(401)):
        data = (await client.get(root + "/models")).json()
        assert data["source"] == "fallback"
        assert "gpt-4o" in data["models"]
    body["provider"] = "claude"
    assert (await client.post(root + "/models", json=body)).json()[
        "source"
    ] == "predefined"


@pytest.mark.parametrize(
    "provider,path,header",
    [
        ("openai", "/v1/chat/completions", "authorization"),
        ("claude", "/v1/messages", "x-api-key"),
        ("deepseek", "/v1/chat/completions", "authorization"),
    ],
)
async def test_connection(client, provider, path, header):
    def handler(request):
        assert request.url.path == path
        assert "sk-test-secret-key" in request.headers[header]
        body = json.loads(request.content)
        assert body["model"] == "custom-model"
        if provider == "deepseek":
            assert body["thinking"] == {"type": "disabled"}
        else:
            assert "thinking" not in body
        return httpx.Response(200, json={})

    value = config(provider)
    data = value.model_dump()
    data["api_key"] = value.api_key.get_secret_value()
    with transport_client(handler):
        assert (await client.post("/api/settings/ai-config/test", json=data)).json()[
            "success"
        ]
    with transport_client(
        lambda request: httpx.Response(401, text="sk-test-secret-key")
    ):
        response = await client.post("/api/settings/ai-config/test", json=data)
        assert response.status_code == 502
        assert "sk-test-secret-key" not in response.text


async def test_requires_authentication():
    app = FastAPI()
    app.include_router(router, prefix="/api")
    # Bearer dependency rejects missing authorization before touching any provider.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for method, path in [
            ("get", "/status"),
            ("get", "/models"),
            ("post", ""),
            ("delete", ""),
            ("post", "/test"),
        ]:
            assert (
                await getattr(client, method)("/api/settings/ai-config" + path)
            ).status_code == 401


async def test_claude_analysis_uses_saved_protocol():
    from backend.analysis.service import claude_analysis

    def handler(request):
        assert str(request.url) == "https://gateway.example/v1/messages"
        body = json.loads(request.content)
        assert body["model"] == "custom-model"
        assert body["tool_choice"]["name"] == "analysis_result"
        assert body["messages"][0]["role"] == "user"
        return httpx.Response(
            200,
            json={
                "content": [
                    {
                        "type": "tool_use",
                        "name": "analysis_result",
                        "input": {
                            "summary": "Test",
                            "stages": [
                                {
                                    "stage": "unknown",
                                    "start_time": "2026-01-01T00:00:00Z",
                                    "end_time": "2026-01-02T00:00:00Z",
                                    "confidence": 0.5,
                                    "evidence": "Mock data",
                                }
                            ],
                            "turning_points": [],
                        },
                    }
                ]
            },
        )

    with transport_client(handler):
        result = await claude_analysis(
            config("claude", base_url="https://gateway.example"),
            {
                "symbol": "BTC-USDT-SWAP",
                "start": "2026-01-01",
                "end": "2026-01-02",
                "observations": "[]",
            },
            15,
        )
        assert result.summary == "Test"


@pytest.mark.parametrize("legacy_name", ["openai-key.enc", "openai_key.enc"])
def test_production_environment_key_migration(tmp_path, legacy_name):
    from cryptography.fernet import Fernet

    secret = Fernet.generate_key()
    legacy = tmp_path / legacy_name
    legacy.write_bytes(Fernet(secret).encrypt(b"sk-production-legacy-key"))
    settings = Settings(
        _env_file=None,
        ai_settings_dir=str(tmp_path),
        settings_encryption_key=secret.decode(),
        openai_key_file=str(legacy),
        openai_analysis_model="custom-old-model",
    )
    config = settings.ai_config()
    assert config.api_key.get_secret_value() == "sk-production-legacy-key"
    assert config.model == "custom-old-model"
    assert not legacy.exists()
    assert not (tmp_path / "fernet.key").exists()
    assert settings.ai_config() == config
    assert (
        AIConfig.model_validate_json(
            Fernet(secret).decrypt((tmp_path / "ai_config.enc").read_bytes())
        )
        == config
    )


def test_legacy_empty_key_stays_disabled_after_restart(tmp_path):
    from cryptography.fernet import Fernet

    secret = Fernet.generate_key()
    legacy = tmp_path / "openai-key.enc"
    legacy.write_bytes(Fernet(secret).encrypt(b""))
    args = dict(
        _env_file=None,
        ai_settings_dir=str(tmp_path),
        settings_encryption_key=secret.decode(),
        openai_key_file=str(legacy),
        openai_api_key="sk-environment-fallback",
    )
    assert Settings(**args).ai_config() is None
    assert Settings(**args).ai_config() is None
    assert not legacy.exists()


def test_failed_legacy_migration_preserves_file(tmp_path):
    from cryptography.fernet import Fernet, InvalidToken

    legacy = tmp_path / "openai-key.enc"
    encrypted = Fernet(Fernet.generate_key()).encrypt(b"sk-production-key")
    legacy.write_bytes(encrypted)
    settings = Settings(
        _env_file=None,
        ai_settings_dir=str(tmp_path),
        settings_encryption_key=Fernet.generate_key().decode(),
        openai_key_file=str(legacy),
    )
    with pytest.raises(InvalidToken):
        settings.ai_config()
    assert legacy.read_bytes() == encrypted
    assert not (tmp_path / "ai_config.enc").exists()


def test_legacy_loader_accepts_both_new_protocols(tmp_path):
    from backend.config.key_store import load_openai_key

    settings = Settings(_env_file=None, ai_settings_dir=str(tmp_path))
    for provider in ("openai", "claude"):
        settings.ai_store().save(config(provider))
        load_openai_key(settings)
        assert bool(settings.openai_api_key.get_secret_value()) == (
            provider == "openai"
        )
        assert settings.ai_config().provider == provider


async def test_deepseek_models_api_and_provider_specific_fallbacks(client):
    root = "/api/settings/ai-config"
    body = {
        "provider": "deepseek",
        "api_key": "test-only-not-a-real-key",
        "model": "deepseek-v4-pro",
    }
    assert (await client.post(root, json=body)).status_code == 200
    status = (await client.get(root + "/status")).json()
    assert status["provider"] == "deepseek" and not status["embeddings_enabled"]

    def handler(request):
        assert str(request.url) == "https://api.deepseek.com/v1/models"
        assert request.headers["authorization"] == "Bearer " + body["api_key"]
        return httpx.Response(
            200, json={"data": [{"id": "deepseek-flash"}, {"id": "deepseek-v4-pro"}]}
        )

    with transport_client(handler):
        for response in (
            await client.get(root + "/models"),
            await client.post(root + "/models", json=body),
        ):
            assert response.json() == {
                "models": ["deepseek-flash", "deepseek-v4-pro"],
                "source": "api",
            }
    with transport_client(lambda request: httpx.Response(503)):
        fallback = (await client.get(root + "/models")).json()
        assert fallback["models"] == MODELS["deepseek"]
        assert fallback["source"] == "fallback"
        assert "失败" in fallback["warning"]

    def timeout(request):
        raise TimeoutError("Mock upstream deadline")

    with transport_client(timeout):
        fallback = (await client.post(root + "/models", json=body)).json()
        assert fallback["models"] == ["deepseek-v4-pro", "deepseek-flash"]
        assert fallback["source"] == "fallback"
        assert "超时" in fallback["warning"]
